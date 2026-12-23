use std::{
    collections::VecDeque,
    pin::{Pin, pin},
    task::{Context, Poll, Waker},
};

use eyre::eyre;
use http_body::Body as _;
use prost::Message;
use tonic::codec::{EncodeBody, SingleMessageCompressionOverride};
use tonic::codegen::tokio_stream::Stream;

use super::{
    BATCH_BYTES, BlockId, BlockRange, BoundedChunkRetention, Bytes, COPIED_PIECE_BYTES,
    CompactBlock, EnabledCompressionEncodings, EncodedBlock, EncodedBlockBatcher, EncodedBlockBody,
    EncodedBlockCodec, EncodedBlockFrame, EncodedBlockFrameStream, EncodedBlockRange,
    EncodedBlockRangeStream, EncodedFrameBody, EncodedUnaryBlock, EncodedUnaryBlockCodec,
    EncodedUnaryBlocks, FIRST_BATCH_BYTES, Grpc, InvalidEncodedBlock, Request, Response, Status,
    UnaryBlockConfig, UnaryBlockMethod, http, server_streaming, unary_block,
};

/// A message stream that reports `Pending` once wherever the script has `None`.
struct Scripted(VecDeque<Option<Result<EncodedBlock, Status>>>);

impl Stream for Scripted {
    type Item = Result<EncodedBlock, Status>;

    fn poll_next(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        match self.get_mut().0.pop_front() {
            Some(Some(message)) => Poll::Ready(Some(message)),
            Some(None) => {
                cx.waker().wake_by_ref();
                Poll::Pending
            }
            None => Poll::Ready(None),
        }
    }
}

#[derive(Debug, Default, Eq, PartialEq)]
struct Sent {
    frames: Vec<Bytes>,
    trailers: Option<http::HeaderMap>,
}

impl Sent {
    fn bytes(&self) -> Vec<u8> {
        self.frames.concat()
    }
}

/// Polls `body` as hyper does: until it ends or sends its trailers.
fn drain<B>(body: B) -> eyre::Result<Sent>
where
    B: http_body::Body<Data = Bytes, Error = Status>,
{
    let mut body = pin!(body);
    let mut sent = Sent::default();
    let mut cx = Context::from_waker(Waker::noop());
    loop {
        let frame = match body.as_mut().poll_frame(&mut cx) {
            Poll::Pending => continue,
            Poll::Ready(None) => return Ok(sent),
            Poll::Ready(Some(frame)) => frame?,
        };
        match frame.into_data() {
            Ok(frame) => sent.frames.push(frame),
            Err(frame) => {
                sent.trailers = Some(
                    frame
                        .into_trailers()
                        .map_err(|_| eyre!("unexpected body frame"))?,
                );
                return Ok(sent);
            }
        }
    }
}

fn framed(payload: &[u8]) -> eyre::Result<EncodedBlock> {
    let mut message = vec![0];
    message.extend_from_slice(&u32::try_from(payload.len())?.to_be_bytes());
    message.extend_from_slice(payload);
    let allocation = message.capacity();
    Ok(EncodedBlock::from_length_prefixed_in(
        message.into(),
        allocation,
    )?)
}

fn payload(len: usize, tag: u8) -> Vec<u8> {
    (0..len)
        .map(|offset| tag.wrapping_add(offset.to_le_bytes()[0]))
        .collect()
}

/// Sends `script` through the encoded body and through tonic's encoder.
fn both(
    script: &[Option<Result<EncodedBlock, Status>>],
    max_message_size: Option<usize>,
) -> eyre::Result<(Sent, Sent)> {
    let source = || Box::pin(Scripted(script.iter().cloned().collect()));
    let encoded = drain(EncodedBlockBody::new(source(), max_message_size))?;
    let tonic = drain(EncodeBody::new_server(
        EncodedBlockCodec,
        source(),
        None,
        SingleMessageCompressionOverride::default(),
        max_message_size,
    ))?;
    Ok((encoded, tonic))
}

fn grpc_status(sent: &Sent) -> Option<Status> {
    sent.trailers.as_ref().and_then(Status::from_header_map)
}

#[test]
fn mixed_payload_sizes_send_the_same_bytes_and_trailers_as_tonic() -> eyre::Result<()> {
    let at_batch = BATCH_BYTES - EncodedBlock::PREFIX_LEN;
    let sizes = [
        0,
        1,
        300,
        at_batch - 1,
        at_batch,
        2,
        97_000,
        20_000,
        20_000,
        at_batch + 1,
        0,
    ];
    let mut script = Vec::new();
    for (tag, len) in sizes.into_iter().enumerate() {
        script.push(Some(Ok(framed(&payload(len, u8::try_from(tag)?))?)));
        if tag % 3 == 2 {
            script.push(None);
        }
    }
    let (encoded, tonic) = both(&script, None)?;
    assert_eq!(encoded.bytes(), tonic.bytes());
    assert_eq!(encoded.trailers, tonic.trailers);
    assert_eq!(
        grpc_status(&encoded).map(|status| status.code()),
        Some(tonic::Code::Ok)
    );
    Ok(())
}

#[test]
fn the_body_returns_messages_of_a_batch_or_more_without_a_copy() -> eyre::Result<()> {
    let large = framed(&payload(97_000, 7))?;
    let small = framed(&payload(10, 1))?;
    let script = [Some(Ok(small)), Some(Ok(large.clone()))];
    let (encoded, _) = both(&script, None)?;
    assert_eq!(encoded.frames.len(), 2);
    assert_eq!(encoded.frames[1].as_ptr(), large.message.as_ptr());
    assert_eq!(encoded.frames[1], large.message);
    Ok(())
}

#[test]
fn a_mid_stream_error_ends_with_its_status_after_earlier_messages() -> eyre::Result<()> {
    let script = [
        Some(Ok(framed(&payload(97_000, 1))?)),
        Some(Ok(framed(&payload(300, 2))?)),
        Some(Err(Status::data_loss("damaged segment"))),
        Some(Ok(framed(&payload(300, 3))?)),
    ];
    let (encoded, tonic) = both(&script, None)?;
    assert_eq!(encoded.bytes(), tonic.bytes());
    assert_eq!(encoded.trailers, tonic.trailers);
    let status = grpc_status(&encoded).ok_or_else(|| eyre!("missing status"))?;
    assert_eq!(status.code(), tonic::Code::DataLoss);
    assert_eq!(status.message(), "damaged segment");
    assert_eq!(
        encoded.bytes().len(),
        2 * EncodedBlock::PREFIX_LEN + 97_000 + 300
    );
    Ok(())
}

#[test]
fn the_message_size_limit_admits_its_exact_size_and_refuses_one_more_byte() -> eyre::Result<()> {
    let limit = 40_000;
    let script = [
        Some(Ok(framed(&payload(limit, 1))?)),
        Some(Ok(framed(&payload(limit + 1, 2))?)),
        Some(Ok(framed(&payload(10, 3))?)),
    ];
    let (encoded, tonic) = both(&script, Some(limit))?;
    assert_eq!(encoded.bytes(), tonic.bytes());
    assert_eq!(encoded.trailers, tonic.trailers);
    let status = grpc_status(&encoded).ok_or_else(|| eyre!("missing status"))?;
    assert_eq!(status.code(), tonic::Code::OutOfRange);
    assert_eq!(encoded.bytes().len(), EncodedBlock::PREFIX_LEN + limit);
    Ok(())
}

#[test]
fn a_refused_message_drops_the_unsent_batch_as_tonic_does() -> eyre::Result<()> {
    let script = [
        Some(Ok(framed(&payload(300, 1))?)),
        Some(Ok(framed(&payload(500, 2))?)),
    ];
    let (encoded, tonic) = both(&script, Some(400))?;
    assert_eq!(encoded, tonic);
    assert_eq!(encoded.frames, Vec::<Bytes>::new());
    assert_eq!(
        grpc_status(&encoded).map(|status| status.code()),
        Some(tonic::Code::OutOfRange)
    );
    Ok(())
}

#[test]
fn a_refused_message_after_the_capped_first_frame_keeps_only_that_frame() -> eyre::Result<()> {
    let limit = 1_000;
    let mut script = Vec::new();
    for tag in 0..50_u8 {
        script.push(Some(Ok(framed(&payload(400, tag))?)));
    }
    script.push(Some(Ok(framed(&payload(limit + 1, 50))?)));
    let (encoded, tonic) = both(&script, Some(limit))?;
    // tonic drops its whole unsent batch; this body has already sent the
    // first 41 messages (16,605 bytes) and drops only the 9 after them.
    assert_eq!(tonic.frames, Vec::<Bytes>::new());
    assert_eq!(encoded.frames.len(), 1);
    assert_eq!(
        encoded.frames[0].len(),
        41 * (400 + EncodedBlock::PREFIX_LEN)
    );
    assert_eq!(encoded.trailers, tonic.trailers);
    assert_eq!(
        grpc_status(&encoded).map(|status| status.code()),
        Some(tonic::Code::OutOfRange)
    );
    Ok(())
}

#[test]
fn encoding_keeps_compact_block_bytes_including_unknown_fields() -> eyre::Result<()> {
    // Height 42 followed by an unknown field, which decoding and re-encoding would discard.
    let stored: &'static [u8] = &[0x10, 42, 0x78, 1];
    let block = framed(stored)?;
    assert_eq!(block.payload(), Bytes::from_static(stored));
    let (encoded, _) = both(&[Some(Ok(block))], None)?;
    assert_eq!(encoded.bytes(), [0, 0, 0, 0, 4, 0x10, 42, 0x78, 1]);
    assert_eq!(CompactBlock::decode(&encoded.bytes()[5..])?.height, 42);

    let block = CompactBlock {
        height: 7,
        ..CompactBlock::default()
    };
    let encoded = EncodedBlock::encode(&block)?;
    assert_eq!(encoded.payload(), block.encode_to_vec());
    assert_eq!(
        EncodedBlock::from_length_prefixed(encoded.message.clone()),
        Ok(encoded)
    );
    Ok(())
}

#[test]
fn length_prefixed_messages_must_be_uncompressed_and_exactly_as_long_as_stated() {
    let refused = |message: &'static [u8]| {
        EncodedBlock::from_length_prefixed(Bytes::from_static(message)) == Err(InvalidEncodedBlock)
    };
    assert!(refused(&[]));
    assert!(refused(&[0, 0, 0, 0]));
    assert!(refused(&[1, 0, 0, 0, 1, 9]));
    assert!(refused(&[0, 0, 0, 0, 2, 9]));
    assert!(refused(&[0, 0, 0, 0, 0, 9]));
    assert!(!refused(&[0, 0, 0, 0, 0]));
    assert!(!refused(&[0, 0, 0, 0, 1, 9]));
}

#[test]
fn a_slow_reader_pins_only_the_message_it_was_handed() -> eyre::Result<()> {
    let first = framed(&payload(97_000, 1))?;
    let sent = first.as_length_prefixed().clone();
    let script = [Some(Ok(first)), Some(Ok(framed(&payload(97_000, 2))?))];
    let mut body = pin!(EncodedBlockBody::new(
        Box::pin(Scripted(script.into_iter().collect())),
        None
    ));
    let Poll::Ready(Some(frame)) = body
        .as_mut()
        .poll_frame(&mut Context::from_waker(Waker::noop()))
    else {
        return Err(eyre!("expected the first message"));
    };
    let frame = frame?
        .into_data()
        .map_err(|_| eyre!("expected message bytes"))?;
    assert_eq!(frame.as_ptr(), sent.as_ptr());
    assert!(!sent.is_unique());
    drop(frame);
    assert!(sent.is_unique(), "the body must not keep a sent message");
    Ok(())
}

/// Checks that `encoded` sends tonic's bytes and trailers, and that its frames
/// differ from tonic's only where the first batch was sent at the cap.
fn assert_tonic_chunks_after_the_first_frame(encoded: &Sent, tonic: &Sent) {
    assert_eq!(encoded.bytes(), tonic.bytes());
    assert_eq!(encoded.trailers, tonic.trailers);
    if encoded.frames == tonic.frames {
        return;
    }
    assert!(encoded.frames[0].len() >= FIRST_BATCH_BYTES);
    assert_eq!(
        [encoded.frames[0].clone(), encoded.frames[1].clone()].concat(),
        tonic.frames[0]
    );
    assert_eq!(encoded.frames[2..], tonic.frames[1..]);
}

#[test]
fn the_body_returns_small_messages_in_tonics_chunks_after_the_first_frame() -> eyre::Result<()> {
    let mut script = Vec::new();
    for tag in 0..200_u8 {
        script.push(Some(Ok(framed(&payload(
            1_500 + usize::from(tag) * 7,
            tag,
        ))?)));
        if tag % 37 == 0 {
            script.push(None);
        }
    }
    let (encoded, tonic) = both(&script, None)?;
    assert_tonic_chunks_after_the_first_frame(&encoded, &tonic);
    assert!(
        encoded
            .frames
            .iter()
            .all(|frame| frame.len() < 2 * BATCH_BYTES)
    );
    Ok(())
}

#[test]
fn the_first_frame_holds_the_first_batch_cap_plus_at_most_one_message() -> eyre::Result<()> {
    let message_len = 600 + EncodedBlock::PREFIX_LEN;
    // Whether or not the source pauses, as tokio-stream's iterator does every
    // 32 items without its `rt` feature.
    for pause_every in [None, Some(32)] {
        let mut script = Vec::new();
        for tag in 0..100_u8 {
            if pause_every.is_some_and(|every| tag > 0 && usize::from(tag) % every == 0) {
                script.push(None);
            }
            script.push(Some(Ok(framed(&payload(600, tag))?)));
        }
        let (encoded, tonic) = both(&script, None)?;
        let first = encoded.frames[0].len();
        assert!(first >= FIRST_BATCH_BYTES && first < FIRST_BATCH_BYTES + message_len);
        assert_tonic_chunks_after_the_first_frame(&encoded, &tonic);
    }
    Ok(())
}

#[test]
fn a_first_message_over_the_cap_is_the_first_frame() -> eyre::Result<()> {
    let first = framed(&payload(FIRST_BATCH_BYTES + 1, 1))?;
    let script = [Some(Ok(first.clone())), Some(Ok(framed(&payload(300, 2))?))];
    let (encoded, _) = both(&script, None)?;
    assert_eq!(encoded.frames[0], first.message);
    assert_eq!(encoded.frames.len(), 2);
    Ok(())
}

#[test]
fn a_pause_right_after_the_capped_first_frame_starts_a_full_batch() -> eyre::Result<()> {
    // 41 messages of 405 framed bytes reach the 16 KiB cap right at the pause.
    let mut script = Vec::new();
    for tag in 0..41_u8 {
        script.push(Some(Ok(framed(&payload(400, tag))?)));
    }
    script.push(None);
    for tag in 41..140_u8 {
        script.push(Some(Ok(framed(&payload(400, tag))?)));
    }
    let (encoded, tonic) = both(&script, None)?;
    assert_eq!(encoded, tonic);
    Ok(())
}

#[test]
fn sparse_range_under_sixteen_kib_emits_single_frame() -> eyre::Result<()> {
    // 29 messages of 400-byte payload (405 framed bytes) total 11,745 bytes,
    // representing a ~11.4 KiB sparse range response that must stay in one frame.
    let count = 29_u8;
    let expected_len = usize::from(count) * (400 + EncodedBlock::PREFIX_LEN);
    assert!((11 * 1024..12 * 1024).contains(&expected_len));

    let mut script = Vec::new();
    let mut batcher = EncodedBlockBatcher::new(true);
    for tag in 0..count {
        let raw = payload(400, tag);
        batcher.push_payload(&raw)?;
        script.push(Some(Ok(framed(&raw)?)));
    }

    let (body_sent, tonic_sent) = both(&script, None)?;
    assert_eq!(body_sent.frames.len(), 1);
    assert_eq!(body_sent.frames[0].len(), expected_len);
    assert_eq!(body_sent.bytes(), tonic_sent.bytes());

    let batched_sent = drain_frames(batcher.finish(), None)?;
    assert_eq!(batched_sent.frames.len(), 1);
    assert_eq!(batched_sent.frames[0].len(), expected_len);
    assert_eq!(batched_sent.bytes(), tonic_sent.bytes());
    Ok(())
}

#[test]
fn only_messages_of_at_least_the_batch_size_are_sent_alone() -> eyre::Result<()> {
    let below = framed(&payload(BATCH_BYTES - EncodedBlock::PREFIX_LEN - 1, 1))?;
    let at = framed(&payload(BATCH_BYTES - EncodedBlock::PREFIX_LEN, 2))?;
    let small = framed(&payload(10, 3))?;
    let script = [
        Some(Ok(small.clone())),
        Some(Ok(below)),
        Some(Ok(small.clone())),
        Some(Ok(at.clone())),
    ];
    let (encoded, _) = both(&script, None)?;
    let lengths: Vec<_> = encoded.frames.iter().map(Bytes::len).collect();
    let small_len = small.as_length_prefixed().len();
    assert_eq!(
        lengths,
        [small_len + (BATCH_BYTES - 1), small_len, BATCH_BYTES]
    );
    assert_eq!(encoded.frames[2].as_ptr(), at.as_length_prefixed().as_ptr());
    Ok(())
}

const CAP: usize = BoundedChunkRetention::MAX_ALLOCATION_BYTES;

/// The frames the body sends for one large message.
fn large_message_frames(block: EncodedBlock) -> eyre::Result<Vec<Bytes>> {
    let (encoded, tonic) = both(&[Some(Ok(block))], None)?;
    assert_eq!(encoded.bytes(), tonic.bytes());
    assert_eq!(encoded.trailers, tonic.trailers);
    Ok(encoded.frames)
}

fn in_allocation(payload: &[u8], allocation: usize) -> eyre::Result<EncodedBlock> {
    let block = framed(payload)?;
    Ok(EncodedBlock::from_length_prefixed_in(
        block.as_length_prefixed().clone(),
        allocation,
    )?)
}

#[test]
fn a_large_message_in_an_allocation_at_the_bounds_is_sent_as_itself() -> eyre::Result<()> {
    let at_cap = in_allocation(&payload(CAP / 2, 1), CAP)?;
    let at_twice = in_allocation(&payload(40_000, 2), 2 * (40_000 + EncodedBlock::PREFIX_LEN))?;
    for block in [at_cap, at_twice] {
        let frames = large_message_frames(block.clone())?;
        assert_eq!(frames.len(), 1);
        assert_eq!(frames[0].as_ptr(), block.as_length_prefixed().as_ptr());
    }
    Ok(())
}

#[test]
fn a_large_message_over_the_bound_or_of_unknown_allocation_is_sent_as_copied_pieces()
-> eyre::Result<()> {
    let over = in_allocation(&payload(97_000, 2), CAP + 1)?;
    let unknown = EncodedBlock::from_length_prefixed(over.as_length_prefixed().clone())?;
    let oversized = framed(&payload(CAP + 1, 3))?;
    let sparse_len = 40_000;
    let sparse = in_allocation(
        &payload(sparse_len, 4),
        2 * (sparse_len + EncodedBlock::PREFIX_LEN) + 1,
    )?;
    for block in [over, unknown, oversized, sparse] {
        let frames = large_message_frames(block.clone())?;
        let message = block.as_length_prefixed();
        assert_eq!(frames.concat(), message.as_ref());
        assert_eq!(
            frames.len(),
            message.len().div_ceil(COPIED_PIECE_BYTES),
            "pieces of at most 64 KiB"
        );
        assert!(frames.iter().all(|frame| {
            let range = message.as_ptr_range();
            frame.len() <= COPIED_PIECE_BYTES && !range.contains(&frame.as_ptr())
        }));
    }
    Ok(())
}

#[test]
fn a_sent_batch_owns_an_allocation_of_its_length() -> eyre::Result<()> {
    // A capped first batch, the rest of tonic's first batch, then one sent
    // early while the source waits.
    let script = [
        Some(Ok(framed(&payload(20_000, 1))?)),
        Some(Ok(framed(&payload(20_000, 2))?)),
        Some(Ok(framed(&payload(300, 3))?)),
        None,
    ];
    let mut body = pin!(EncodedBlockBody::new(
        Box::pin(Scripted(script.into_iter().collect())),
        None
    ));
    for expected_len in [
        20_000 + EncodedBlock::PREFIX_LEN,
        20_000 + EncodedBlock::PREFIX_LEN,
        300 + EncodedBlock::PREFIX_LEN,
    ] {
        let Poll::Ready(Some(frame)) = body
            .as_mut()
            .poll_frame(&mut Context::from_waker(Waker::noop()))
        else {
            return Err(eyre!("expected a batch"));
        };
        let batch = frame?
            .into_data()
            .map_err(|_| eyre!("expected message bytes"))?;
        assert_eq!(batch.len(), expected_len);
        let owned = batch
            .try_into_mut()
            .map_err(|_| eyre!("the body kept a handle on the batch"))?;
        assert_eq!(owned.capacity(), expected_len);
    }
    Ok(())
}

/// A request body holding one gRPC message.
struct OneMessage(Option<Bytes>);

impl http_body::Body for OneMessage {
    type Data = Bytes;
    type Error = std::convert::Infallible;

    fn poll_frame(
        self: Pin<&mut Self>,
        _cx: &mut Context<'_>,
    ) -> Poll<Option<Result<http_body::Frame<Bytes>, Self::Error>>> {
        Poll::Ready(
            self.get_mut()
                .0
                .take()
                .map(|message| Ok(http_body::Frame::data(message))),
        )
    }
}

/// Serves one empty block, or refuses the call.
struct OneBlock(bool);

#[tonic::async_trait]
impl EncodedBlockRange for OneBlock {
    async fn get_encoded_block_range(
        &self,
        _request: Request<BlockRange>,
    ) -> Result<Response<EncodedBlockRangeStream>, Status> {
        if !self.0 {
            return Err(Status::out_of_range("above the tip"));
        }
        let block = EncodedBlock::encode(&CompactBlock::default())
            .map_err(|error| Status::internal(error.to_string()))?;
        Ok(Response::new(Box::pin(tonic::codegen::tokio_stream::once(
            Ok(block),
        ))))
    }
}

fn served(range: &dyn EncodedBlockRange) -> eyre::Result<http::Response<tonic::body::Body>> {
    let request = BlockRange::default().encode_to_vec();
    let mut message = vec![0];
    message.extend_from_slice(&u32::try_from(request.len())?.to_be_bytes());
    message.extend_from_slice(&request);
    let request = http::Request::builder()
        .header(http::header::CONTENT_TYPE, "application/grpc")
        .body(OneMessage(Some(message.into())))?;
    let mut grpc = Grpc::new(EncodedBlockCodec);
    let mut call = pin!(server_streaming(
        &mut grpc,
        range,
        request,
        EnabledCompressionEncodings::default(),
        None,
    ));
    match call.as_mut().poll(&mut Context::from_waker(Waker::noop())) {
        Poll::Ready(response) => Ok(response),
        Poll::Pending => Err(eyre!("the call did not complete")),
    }
}

#[test]
fn only_the_uncompressed_range_body_carries_the_retention_marker() -> eyre::Result<()> {
    let marked = |response: &http::Response<tonic::body::Body>| {
        response
            .extensions()
            .get::<BoundedChunkRetention>()
            .is_some()
    };
    assert!(marked(&served(&OneBlock(true))?));
    assert!(!marked(&served(&OneBlock(false))?));
    Ok(())
}

struct ScriptedFrames(VecDeque<Result<EncodedBlockFrame, Status>>);

impl Stream for ScriptedFrames {
    type Item = Result<EncodedBlockFrame, Status>;

    fn poll_next(self: Pin<&mut Self>, _cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        Poll::Ready(self.get_mut().0.pop_front())
    }
}

fn drain_frames(
    frames: Vec<EncodedBlockFrame>,
    max_message_size: Option<usize>,
) -> eyre::Result<Sent> {
    let stream: EncodedBlockFrameStream =
        Box::pin(ScriptedFrames(frames.into_iter().map(Ok).collect()));
    drain(EncodedFrameBody::new(stream, max_message_size))
}

#[test]
fn prebatched_frames_match_tonic_bytes_and_preserve_zero_copy_large_blocks() -> eyre::Result<()> {
    let at_batch = BATCH_BYTES - EncodedBlock::PREFIX_LEN;
    let sizes = [
        0,
        1,
        400,
        3_900,
        4_200,
        at_batch - 1,
        at_batch,
        97_000,
        CAP + 1,
        12,
    ];
    let mut batcher = EncodedBlockBatcher::new(true);
    let mut script = Vec::new();
    let mut zero_copy_ptr = None;
    for (tag, len) in sizes.into_iter().enumerate() {
        let raw = payload(len, u8::try_from(tag)?);
        let block = framed(&raw)?;
        if len == 97_000 {
            zero_copy_ptr = Some(block.as_length_prefixed().as_ptr());
            batcher.push_block(block.clone());
        } else {
            batcher.push_payload(&raw)?;
        }
        script.push(Some(Ok(block)));
    }
    let sent_frames = drain_frames(batcher.finish(), None)?;
    let (_, tonic_sent) = both(&script, None)?;
    assert_eq!(sent_frames.bytes(), tonic_sent.bytes());
    assert_eq!(sent_frames.trailers, tonic_sent.trailers);
    assert!(sent_frames.frames[0].len() >= FIRST_BATCH_BYTES);
    assert!(
        sent_frames
            .frames
            .iter()
            .any(|frame| Some(frame.as_ptr()) == zero_copy_ptr),
        "97 KiB sliceable block must pass through without copying"
    );
    Ok(())
}

#[test]
fn prebatched_frames_enforce_message_size_limits_across_open_and_closed_batches() -> eyre::Result<()>
{
    let mut open = EncodedBlockBatcher::new(false);
    open.push_payload(&payload(300, 1))?;
    open.push_payload(&payload(45_000, 2))?;
    let dropped = drain_frames(open.finish(), Some(40_000))?;
    assert_eq!(dropped.frames, Vec::<Bytes>::new());
    assert_eq!(
        grpc_status(&dropped).map(|status| status.code()),
        Some(tonic::Code::OutOfRange)
    );

    let mut after_first = EncodedBlockBatcher::new(true);
    for tag in 0..50_u8 {
        after_first.push_payload(&payload(400, tag))?;
    }
    after_first.push_payload(&payload(1_001, 50))?;
    let kept_first = drain_frames(after_first.finish(), Some(1_000))?;
    assert_eq!(kept_first.frames.len(), 1);
    assert_eq!(
        kept_first.frames[0].len(),
        41 * (400 + EncodedBlock::PREFIX_LEN)
    );
    assert_eq!(
        grpc_status(&kept_first).map(|status| status.code()),
        Some(tonic::Code::OutOfRange)
    );
    Ok(())
}

struct BatchedOneBlock {
    use_frames: bool,
    succeed: bool,
}

#[tonic::async_trait]
impl EncodedBlockRange for BatchedOneBlock {
    fn supports_encoded_frames(&self) -> bool {
        self.use_frames
    }

    async fn get_encoded_block_range(
        &self,
        _request: Request<BlockRange>,
    ) -> Result<Response<EncodedBlockRangeStream>, Status> {
        let block = EncodedBlock::encode(&CompactBlock {
            height: 9,
            ..CompactBlock::default()
        })
        .map_err(|error| Status::internal(error.to_string()))?;
        Ok(Response::new(Box::pin(tonic::codegen::tokio_stream::once(
            Ok(block),
        ))))
    }

    async fn get_encoded_block_range_frames(
        &self,
        _request: Request<BlockRange>,
    ) -> Result<Response<EncodedBlockFrameStream>, Status> {
        if !self.succeed {
            return Err(Status::out_of_range("above tip"));
        }
        let mut batcher = EncodedBlockBatcher::new(true);
        let raw = CompactBlock {
            height: 7,
            ..CompactBlock::default()
        }
        .encode_to_vec();
        batcher
            .push_payload(&raw)
            .map_err(|error| Status::internal(error.to_string()))?;
        Ok(Response::new(Box::pin(ScriptedFrames(
            batcher.finish().into_iter().map(Ok).collect(),
        ))))
    }
}

#[test]
fn prebatched_server_streaming_routes_when_enabled_and_marks_only_ok_streams() -> eyre::Result<()> {
    let via_frames = served(&BatchedOneBlock {
        use_frames: true,
        succeed: true,
    })?;
    assert!(
        via_frames
            .extensions()
            .get::<BoundedChunkRetention>()
            .is_some()
    );
    let sent_frames = drain(via_frames.into_body())?;
    assert_eq!(CompactBlock::decode(&sent_frames.bytes()[5..])?.height, 7);

    let via_blocks = served(&BatchedOneBlock {
        use_frames: false,
        succeed: true,
    })?;
    let sent_blocks = drain(via_blocks.into_body())?;
    assert_eq!(CompactBlock::decode(&sent_blocks.bytes()[5..])?.height, 9);

    let refused = served(&BatchedOneBlock {
        use_frames: true,
        succeed: false,
    })?;
    assert!(
        refused
            .extensions()
            .get::<BoundedChunkRetention>()
            .is_none()
    );
    Ok(())
}

#[test]
fn push_preframed_batch_is_zero_copy_within_retention_and_copies_when_slack_exceeds_bound()
-> eyre::Result<()> {
    let mut slab = Vec::new();
    for tag in 0..8_u8 {
        let block = framed(&payload(4_096, tag))?;
        slab.extend_from_slice(block.as_length_prefixed());
    }
    let alloc_len = slab.capacity();
    let slab_bytes = Bytes::from(slab);
    let slab_ptr = slab_bytes.as_ptr();

    // Whole slab satisfies `allocation_len <= 512 KiB` and `allocation_len <= 2 * len`.
    let mut batcher = EncodedBlockBatcher::new(false);
    batcher.push_preframed_batch(slab_bytes.clone(), alloc_len, 4_096)?;
    let frames = batcher.finish();
    assert_eq!(frames.len(), 1);
    assert_eq!(frames[0].as_bytes().as_ptr(), slab_ptr);
    assert_eq!(frames[0].as_bytes().len(), slab_bytes.len());

    // A short slice (< half of `alloc_len`) must copy to uphold `BoundedChunkRetention`.
    let short_slice = slab_bytes.slice(0..EncodedBlock::PREFIX_LEN + 4_096);
    let mut copying = EncodedBlockBatcher::new(false);
    copying.push_preframed_batch(short_slice.clone(), alloc_len, 4_096)?;
    let copied_frames = copying.finish();
    assert_eq!(copied_frames.len(), 1);
    assert_ne!(copied_frames[0].as_bytes().as_ptr(), short_slice.as_ptr());
    assert_eq!(copied_frames[0].as_bytes(), &short_slice);

    // Invalid bounds are rejected.
    let mut invalid = EncodedBlockBatcher::new(false);
    assert_eq!(
        invalid.push_preframed_batch(slab_bytes.clone(), slab_bytes.len() - 1, 4_096),
        Err(InvalidEncodedBlock)
    );
    let oversized = Bytes::from(vec![0_u8; BoundedChunkRetention::MAX_ALLOCATION_BYTES + 1]);
    assert_eq!(
        invalid.push_preframed_batch(oversized.clone(), oversized.len(), 1),
        Err(InvalidEncodedBlock)
    );

    // `max_message_size` is still enforced on preframed batches.
    let mut limited = EncodedBlockBatcher::new(false);
    limited.push_preframed_batch(slab_bytes, alloc_len, 4_096)?;
    let refused = drain_frames(limited.finish(), Some(4_095))?;
    assert_eq!(refused.frames, Vec::<Bytes>::new());
    assert_eq!(
        grpc_status(&refused).map(|status| status.code()),
        Some(tonic::Code::OutOfRange)
    );
    Ok(())
}

#[test]
fn batcher_post_opening_frame_avoids_secondary_copy() -> eyre::Result<()> {
    let first_payload = payload(24_000, 1);
    let second_payload = payload(8_800, 2);
    let mut batcher = EncodedBlockBatcher::new(true);
    batcher.push_payload(&first_payload)?;
    batcher.push_payload(&second_payload)?;
    let frames = batcher.finish();
    assert_eq!(frames.len(), 2);
    assert_eq!(frames[0].as_bytes().len(), 24_005);
    assert_eq!(frames[1].as_bytes().len(), 8_805);

    // If `reserve_staged` over-allocated `BATCH_BYTES + 4 KiB` (36 KiB),
    // `flush_staged` would copy the 8,805-byte frame into an exact allocation.
    let mut frames_iter = frames.into_iter();
    let _first = frames_iter.next();
    let second = frames_iter
        .next()
        .ok_or_else(|| eyre!("expected a second frame"))?;
    let super::FrameKind::Batch {
        bytes: second_bytes,
        ..
    } = second.kind
    else {
        return Err(eyre!("expected a batched second frame"));
    };
    let owned = second_bytes
        .try_into_mut()
        .map_err(|_| eyre!("batcher kept an extra handle on the second frame"))?;
    assert!(owned.capacity() > 8_805);
    assert!(owned.capacity() <= 8_805 * 2);

    let script = [
        Some(Ok(framed(&first_payload)?)),
        Some(Ok(framed(&second_payload)?)),
        None,
    ];
    let (encoded, tonic) = both(&script, None)?;
    assert_eq!(encoded.bytes(), tonic.bytes());
    Ok(())
}

#[test]
fn push_preframed_batch_slack_violation_stages_without_premature_flush() -> eyre::Result<()> {
    let prefix = payload(3_000, 1);
    let middle_raw = payload(4_096, 2);
    let middle_block = framed(&middle_raw)?;
    let suffix = payload(2_000, 3);
    let mut backing = Vec::with_capacity(CAP);
    backing.extend_from_slice(middle_block.as_length_prefixed());
    let backing_cap = backing.capacity();
    let middle_slice = Bytes::from(backing).slice(0..middle_block.as_length_prefixed().len());

    let mut batcher = EncodedBlockBatcher::new(true);
    batcher.push_payload(&prefix)?;
    batcher.push_preframed_batch(middle_slice.clone(), backing_cap, middle_raw.len())?;
    assert!(batcher.is_opening_frame());
    assert!(batcher.has_staged_bytes());

    batcher.push_payload(&suffix)?;
    let frames = batcher.finish();
    assert_eq!(frames.len(), 1);
    assert_eq!(
        frames[0].as_bytes().len(),
        3_005 + middle_slice.len() + 2_005
    );
    assert_ne!(frames[0].as_bytes().as_ptr(), middle_slice.as_ptr());

    let mut limited = EncodedBlockBatcher::new(true);
    limited.push_payload(&prefix)?;
    limited.push_preframed_batch(middle_slice, backing_cap, middle_raw.len())?;
    limited.push_payload(&suffix)?;
    let refused = drain_frames(limited.finish(), Some(4_095))?;
    assert_eq!(refused.frames, Vec::<Bytes>::new());
    assert_eq!(
        grpc_status(&refused).map(|status| status.code()),
        Some(tonic::Code::OutOfRange)
    );
    Ok(())
}

#[test]
fn push_block_emits_due_sliceable_sub_batch_block_zero_copy() -> eyre::Result<()> {
    let opening = in_allocation(&payload(18_000, 1), 24_000)?;
    let opening_ptr = opening.as_length_prefixed().as_ptr();
    let second = in_allocation(&payload(15_000, 2), 20_000)?;
    let second_ptr = second.as_length_prefixed().as_ptr();

    let mut batcher = EncodedBlockBatcher::new(true);
    batcher.push_block(opening.clone());
    batcher.push_block(second.clone());
    let frames = batcher.finish();
    assert_eq!(frames.len(), 2);
    assert_eq!(frames[0].as_bytes().as_ptr(), opening_ptr);
    assert_eq!(frames[1].as_bytes().as_ptr(), second_ptr);

    let script = [Some(Ok(opening)), Some(Ok(second.clone())), None];
    let (encoded, tonic) = both(&script, None)?;
    assert_eq!(
        [frames[0].as_bytes().as_ref(), frames[1].as_bytes().as_ref()].concat(),
        tonic.bytes()
    );
    assert_eq!(encoded.bytes(), tonic.bytes());

    let mut limited = EncodedBlockBatcher::new(true);
    limited.push_block(second);
    let refused = drain_frames(limited.finish(), Some(14_999))?;
    assert_eq!(refused.frames, Vec::<Bytes>::new());
    assert_eq!(
        grpc_status(&refused).map(|status| status.code()),
        Some(tonic::Code::OutOfRange)
    );
    Ok(())
}

struct ScriptedUnaryBlocks {
    full: Option<EncodedBlock>,
    nullifiers: Option<EncodedBlock>,
    error: Option<Status>,
    response_header: Option<(&'static str, &'static str)>,
    required_request_header: Option<(&'static str, &'static str)>,
}

impl ScriptedUnaryBlocks {
    fn respond(
        &self,
        request: &Request<BlockId>,
        block: Option<&EncodedBlock>,
    ) -> Result<Response<EncodedBlock>, Status> {
        if let Some((name, expected)) = self.required_request_header {
            let actual = request.metadata().get(name).and_then(|v| v.to_str().ok());
            if actual != Some(expected) {
                return Err(Status::invalid_argument(format!(
                    "expected request header {name}={expected}, got {actual:?}"
                )));
            }
        }
        if let Some(status) = &self.error {
            return Err(status.clone());
        }
        let block = block
            .cloned()
            .ok_or_else(|| Status::not_found("missing block"))?;
        let mut response = Response::new(block);
        if let Some((name, header_value)) = self.response_header {
            let header = tonic::metadata::MetadataValue::from_static(header_value);
            response.metadata_mut().insert(name, header);
        }
        Ok(response)
    }
}

#[tonic::async_trait]
impl EncodedUnaryBlocks for ScriptedUnaryBlocks {
    async fn get_encoded_block(
        &self,
        request: Request<BlockId>,
    ) -> Result<Response<EncodedBlock>, Status> {
        self.respond(&request, self.full.as_ref())
    }

    async fn get_encoded_block_nullifiers(
        &self,
        request: Request<BlockId>,
    ) -> Result<Response<EncodedBlock>, Status> {
        self.respond(&request, self.nullifiers.as_ref())
    }
}

fn unary_request(
    block_id: &BlockId,
    headers: &[(&str, &str)],
) -> eyre::Result<http::Request<OneMessage>> {
    let encoded = block_id.encode_to_vec();
    let mut message = vec![0];
    message.extend_from_slice(&u32::try_from(encoded.len())?.to_be_bytes());
    message.extend_from_slice(&encoded);
    let mut builder =
        http::Request::builder().header(http::header::CONTENT_TYPE, "application/grpc");
    for (name, header_value) in headers {
        builder = builder.header(*name, *header_value);
    }
    Ok(builder.body(OneMessage(Some(message.into())))?)
}

fn serve_unary(
    service: &dyn EncodedUnaryBlocks,
    method: UnaryBlockMethod,
    request: http::Request<OneMessage>,
    accept_compression: EnabledCompressionEncodings,
    config: UnaryBlockConfig,
) -> eyre::Result<http::Response<tonic::body::Body>> {
    let mut grpc = Grpc::new(EncodedUnaryBlockCodec)
        .apply_compression_config(accept_compression, config.send_compression)
        .apply_max_message_size_config(
            config.max_decoding_message_size,
            config.max_encoding_message_size,
        );
    let mut call = pin!(unary_block(&mut grpc, service, method, request, config));
    match call.as_mut().poll(&mut Context::from_waker(Waker::noop())) {
        Poll::Ready(response) => Ok(response),
        Poll::Pending => Err(eyre!("unary call did not complete")),
    }
}

fn default_unary_config() -> UnaryBlockConfig {
    UnaryBlockConfig {
        send_compression: EnabledCompressionEncodings::default(),
        max_decoding_message_size: None,
        max_encoding_message_size: None,
    }
}

#[test]
fn unary_block_uncompressed_emits_zero_copy_bytes_and_metadata() -> eyre::Result<()> {
    let full = framed(&payload(12_345, 7))?;
    let service = ScriptedUnaryBlocks {
        full: Some(full.clone()),
        nullifiers: None,
        error: None,
        response_header: Some(("x-zinder-test", "ok")),
        required_request_header: Some(("x-req-trace", "abc123")),
    };

    // Client advertises gzip while server compression is disabled (#733/#836).
    let req = unary_request(
        &BlockId {
            height: 42,
            hash: Vec::new(),
        },
        &[
            ("x-req-trace", "abc123"),
            ("grpc-accept-encoding", "gzip,identity"),
            ("grpc-encoding", "identity"),
        ],
    )?;
    let response = serve_unary(
        &service,
        UnaryBlockMethod::Full,
        req,
        EnabledCompressionEncodings::default(),
        default_unary_config(),
    )?;
    assert_eq!(
        response.headers().get(http::header::CONTENT_TYPE),
        Some(&tonic::metadata::GRPC_CONTENT_TYPE)
    );
    assert_eq!(
        response
            .headers()
            .get("x-zinder-test")
            .and_then(|v| v.to_str().ok()),
        Some("ok")
    );
    assert!(response.headers().get("grpc-encoding").is_none());
    assert!(
        response
            .extensions()
            .get::<BoundedChunkRetention>()
            .is_some()
    );
    let sent = drain(response.into_body())?;
    assert_eq!(sent.frames.len(), 1);
    assert_eq!(sent.frames[0].as_ptr(), full.as_length_prefixed().as_ptr());
    assert_eq!(sent.bytes(), full.as_length_prefixed().as_ref());
    assert_eq!(
        grpc_status(&sent).map(|status| status.code()),
        Some(tonic::Code::Ok)
    );
    Ok(())
}

#[test]
fn unary_block_routes_nullifiers_and_propagates_status_errors() -> eyre::Result<()> {
    let nullifiers = framed(&payload(1_024, 9))?;
    let service = ScriptedUnaryBlocks {
        full: None,
        nullifiers: Some(nullifiers.clone()),
        error: None,
        response_header: None,
        required_request_header: Some(("x-req-trace", "abc123")),
    };
    let req = unary_request(&BlockId::default(), &[("x-req-trace", "abc123")])?;
    let response = serve_unary(
        &service,
        UnaryBlockMethod::Nullifiers,
        req,
        EnabledCompressionEncodings::default(),
        default_unary_config(),
    )?;
    let sent = drain(response.into_body())?;
    assert_eq!(
        sent.frames[0].as_ptr(),
        nullifiers.as_length_prefixed().as_ptr()
    );
    assert_eq!(sent.bytes(), nullifiers.as_length_prefixed().as_ref());
    assert_eq!(
        grpc_status(&sent).map(|status| status.code()),
        Some(tonic::Code::Ok)
    );

    let failing = ScriptedUnaryBlocks {
        full: None,
        nullifiers: None,
        error: Some(Status::not_found("block not found")),
        response_header: None,
        required_request_header: None,
    };
    let response = serve_unary(
        &failing,
        UnaryBlockMethod::Full,
        unary_request(&BlockId::default(), &[])?,
        EnabledCompressionEncodings::default(),
        default_unary_config(),
    )?;
    assert!(
        response
            .extensions()
            .get::<BoundedChunkRetention>()
            .is_none()
    );
    let status = Status::from_header_map(response.headers())
        .ok_or_else(|| eyre!("missing error grpc-status header"))?;
    assert_eq!(status.code(), tonic::Code::NotFound);
    assert_eq!(status.message(), "block not found");
    Ok(())
}

#[test]
fn unary_block_retention_marker_matches_allocation_bounds() -> eyre::Result<()> {
    let at_cap = in_allocation(&payload(CAP / 2, 1), CAP)?;
    let at_twice = in_allocation(&payload(40_000, 2), 2 * (40_000 + EncodedBlock::PREFIX_LEN))?;
    let over_cap = in_allocation(&payload(CAP / 2, 3), CAP + 1)?;
    let over_slack = in_allocation(
        &payload(40_000, 4),
        2 * (40_000 + EncodedBlock::PREFIX_LEN) + 1,
    )?;
    let unknown = EncodedBlock::from_length_prefixed(at_twice.as_length_prefixed().clone())?;

    for (block, expect_marked) in [
        (at_cap, true),
        (at_twice, true),
        (over_cap, false),
        (over_slack, false),
        (unknown, false),
    ] {
        let service = ScriptedUnaryBlocks {
            full: Some(block.clone()),
            nullifiers: None,
            error: None,
            response_header: None,
            required_request_header: None,
        };
        let response = serve_unary(
            &service,
            UnaryBlockMethod::Full,
            unary_request(&BlockId::default(), &[])?,
            EnabledCompressionEncodings::default(),
            default_unary_config(),
        )?;
        assert_eq!(
            response
                .extensions()
                .get::<BoundedChunkRetention>()
                .is_some(),
            expect_marked
        );
        let sent = drain(response.into_body())?;
        assert_eq!(sent.frames.len(), 1);
        assert_eq!(sent.frames[0].as_ptr(), block.as_length_prefixed().as_ptr());
        assert_eq!(
            grpc_status(&sent).map(|status| status.code()),
            Some(tonic::Code::Ok)
        );
    }
    Ok(())
}

#[test]
fn unary_block_enforces_message_size_limits() -> eyre::Result<()> {
    let limit = 4_096;
    let at_limit = framed(&payload(limit, 1))?;
    let over_limit = framed(&payload(limit + 1, 2))?;
    let encode_cfg = || UnaryBlockConfig {
        max_encoding_message_size: Some(limit),
        ..default_unary_config()
    };
    let ok_service = ScriptedUnaryBlocks {
        full: Some(at_limit.clone()),
        nullifiers: None,
        error: None,
        response_header: None,
        required_request_header: None,
    };
    let ok_response = serve_unary(
        &ok_service,
        UnaryBlockMethod::Full,
        unary_request(&BlockId::default(), &[])?,
        EnabledCompressionEncodings::default(),
        encode_cfg(),
    )?;
    assert!(
        ok_response
            .extensions()
            .get::<BoundedChunkRetention>()
            .is_some()
    );
    let ok_sent = drain(ok_response.into_body())?;
    assert_eq!(ok_sent.bytes(), at_limit.as_length_prefixed().as_ref());
    assert_eq!(
        grpc_status(&ok_sent).map(|status| status.code()),
        Some(tonic::Code::Ok)
    );

    let big_service = ScriptedUnaryBlocks {
        full: Some(over_limit),
        ..ScriptedUnaryBlocks {
            full: None,
            nullifiers: None,
            error: None,
            response_header: None,
            required_request_header: None,
        }
    };
    let refused = serve_unary(
        &big_service,
        UnaryBlockMethod::Full,
        unary_request(&BlockId::default(), &[])?,
        EnabledCompressionEncodings::default(),
        encode_cfg(),
    )?;
    assert!(
        refused
            .extensions()
            .get::<BoundedChunkRetention>()
            .is_none()
    );
    let refused_sent = drain(refused.into_body())?;
    assert_eq!(refused_sent.frames, Vec::<Bytes>::new());
    assert_eq!(
        grpc_status(&refused_sent).map(|status| status.code()),
        Some(tonic::Code::OutOfRange)
    );
    Ok(())
}

#[test]
fn unary_block_enforces_decoding_message_size_limit() -> eyre::Result<()> {
    let service = ScriptedUnaryBlocks {
        full: Some(framed(&payload(32, 1))?),
        nullifiers: None,
        error: None,
        response_header: None,
        required_request_header: None,
    };
    let large_request = unary_request(
        &BlockId {
            height: 1,
            hash: vec![0xAB; 64],
        },
        &[],
    )?;
    let decode_refused = serve_unary(
        &service,
        UnaryBlockMethod::Full,
        large_request,
        EnabledCompressionEncodings::default(),
        UnaryBlockConfig {
            max_decoding_message_size: Some(16),
            ..default_unary_config()
        },
    )?;
    let status = Status::from_header_map(decode_refused.headers())
        .ok_or_else(|| eyre!("missing decode error grpc-status header"))?;
    assert_eq!(status.code(), tonic::Code::OutOfRange);
    Ok(())
}

#[test]
fn unary_block_delegates_gzip_negotiation_and_request_compression() -> eyre::Result<()> {
    let block = framed(&payload(8_192, 5))?;
    let service = ScriptedUnaryBlocks {
        full: Some(block),
        nullifiers: None,
        error: None,
        response_header: None,
        required_request_header: None,
    };
    let mut gzip = EnabledCompressionEncodings::default();
    gzip.enable(tonic::codec::CompressionEncoding::Gzip);

    let req = unary_request(&BlockId::default(), &[("grpc-accept-encoding", "gzip")])?;
    let actual = serve_unary(
        &service,
        UnaryBlockMethod::Full,
        req,
        EnabledCompressionEncodings::default(),
        UnaryBlockConfig {
            send_compression: gzip,
            ..default_unary_config()
        },
    )?;
    let mut grpc = Grpc::new(EncodedUnaryBlockCodec)
        .apply_compression_config(EnabledCompressionEncodings::default(), gzip);
    let mut expected_call = pin!(grpc.unary(
        EncodedUnaryBlock(&service, UnaryBlockMethod::Full),
        unary_request(&BlockId::default(), &[("grpc-accept-encoding", "gzip")])?,
    ));
    let Poll::Ready(expected) = expected_call
        .as_mut()
        .poll(&mut Context::from_waker(Waker::noop()))
    else {
        return Err(eyre!("tonic unary call did not complete"));
    };

    assert_eq!(
        actual
            .headers()
            .get("grpc-encoding")
            .and_then(|v| v.to_str().ok()),
        Some("gzip")
    );
    assert!(actual.extensions().get::<BoundedChunkRetention>().is_none());
    let actual_sent = drain(actual.into_body())?;
    let expected_sent = drain(expected.into_body())?;
    assert_eq!(actual_sent.bytes(), expected_sent.bytes());
    assert_eq!(actual_sent.bytes().first(), Some(&1));
    assert_eq!(actual_sent.bytes().get(5..7), Some(&[0x1f, 0x8b][..]));
    assert_eq!(
        grpc_status(&actual_sent).map(|status| status.code()),
        Some(tonic::Code::Ok)
    );

    // Unsupported request compression delegates to `grpc.unary`.
    let req = unary_request(&BlockId::default(), &[("grpc-encoding", "gzip")])?;
    let response = serve_unary(
        &service,
        UnaryBlockMethod::Full,
        req,
        EnabledCompressionEncodings::default(),
        default_unary_config(),
    )?;
    assert!(
        response
            .extensions()
            .get::<BoundedChunkRetention>()
            .is_none()
    );
    let status = Status::from_header_map(response.headers())
        .ok_or_else(|| eyre!("missing unimplemented grpc-status header"))?;
    assert_eq!(status.code(), tonic::Code::Unimplemented);
    Ok(())
}
