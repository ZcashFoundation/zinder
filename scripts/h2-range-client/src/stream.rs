//! The slow tonic reader shared by the workspace and standalone h2 clients.

use std::{
    net::SocketAddr,
    pin::Pin,
    sync::{
        Arc,
        atomic::{AtomicBool, AtomicUsize, Ordering::Relaxed},
    },
    task::{Context, Poll, ready},
    time::{Duration, Instant},
};

use eyre::{Result, bail, ensure, eyre};
use http_body::Frame;
use http_body_util::BodyExt as _;
use prost::Message as _;
use tokio::{
    io::{AsyncRead, AsyncWrite, ReadBuf},
    net::TcpStream,
    time::MissedTickBehavior,
};
use tonic::{body::Body, codec::CompressionEncoding, codegen::Bytes};
use zinder_proto::compat::lightwalletd::{
    BlockId, BlockRange, ChainSpec, PoolType, compact_tx_streamer_client::CompactTxStreamerClient,
};

pub(crate) const BLOCKS: u32 = 10_000;
/// Every block at a multiple of this height carries a transaction.
pub(crate) const SPEND_INTERVAL: u32 = 100;
const PEER_WINDOW: u32 = 1024 * 1024;
/// The listener resets a stream whose data waits this long to be written, so a
/// range drained sooner fails only on its frames, never on the stall rule.
const SEND_STALL_DEADLINE: Duration = Duration::from_secs(60);

#[derive(Clone, Copy, Debug)]
pub(crate) struct RangeCase {
    pub(crate) encoding: Option<CompressionEncoding>,
    pub(crate) transparent: bool,
    pub(crate) descending: bool,
}

#[derive(Default)]
struct FrameCounts {
    total: AtomicUsize,
    bytes: AtomicUsize,
    small: AtomicUsize,
    single_byte: AtomicUsize,
    padded: AtomicUsize,
    compressed_messages: AtomicUsize,
    uncompressed_messages: AtomicUsize,
    goaway: AtomicBool,
}

/// Splits the range's DATA payload into gRPC messages by their 5-byte prefix,
/// whose first byte flags a compressed message.
#[derive(Default)]
struct MessagePrefixes {
    prefix: [u8; 5],
    prefix_len: usize,
    remaining: usize,
}

impl MessagePrefixes {
    fn record(&mut self, mut bytes: &[u8], counts: &FrameCounts) {
        while !bytes.is_empty() {
            if self.remaining > 0 {
                let consumed = bytes.len().min(self.remaining);
                self.remaining -= consumed;
                bytes = &bytes[consumed..];
                continue;
            }
            let consumed = bytes.len().min(self.prefix.len() - self.prefix_len);
            self.prefix[self.prefix_len..self.prefix_len + consumed]
                .copy_from_slice(&bytes[..consumed]);
            self.prefix_len += consumed;
            bytes = &bytes[consumed..];
            if self.prefix_len != self.prefix.len() {
                continue;
            }
            let [compressed, len @ ..] = self.prefix;
            self.remaining = u32::from_be_bytes(len) as usize;
            self.prefix_len = 0;
            if compressed == 1 {
                counts.compressed_messages.fetch_add(1, Relaxed);
            } else {
                counts.uncompressed_messages.fetch_add(1, Relaxed);
            }
        }
    }
}

// h2 discards empty non-final DATA frames before exposing its RecvStream.
struct FrameReader {
    socket: TcpStream,
    counts: Arc<FrameCounts>,
    header: [u8; 9],
    header_len: usize,
    remaining: usize,
    in_range_data: bool,
    messages: MessagePrefixes,
}

impl FrameReader {
    fn record(&mut self, mut bytes: &[u8]) {
        while !bytes.is_empty() {
            if self.remaining > 0 {
                let consumed = bytes.len().min(self.remaining);
                if self.in_range_data {
                    self.messages.record(&bytes[..consumed], &self.counts);
                }
                self.remaining -= consumed;
                bytes = &bytes[consumed..];
                continue;
            }
            let consumed = bytes.len().min(self.header.len() - self.header_len);
            self.header[self.header_len..self.header_len + consumed]
                .copy_from_slice(&bytes[..consumed]);
            self.header_len += consumed;
            bytes = &bytes[consumed..];
            if self.header_len != self.header.len() {
                continue;
            }
            let [
                high,
                middle,
                low,
                kind,
                flags,
                stream_high,
                stream_middle,
                stream_low,
                stream_last,
            ] = self.header;
            let len = u32::from_be_bytes([0, high, middle, low]) as usize;
            let stream =
                u32::from_be_bytes([stream_high & 0x7f, stream_middle, stream_low, stream_last]);
            self.remaining = len;
            self.header_len = 0;
            self.in_range_data = kind == 0 && stream == 1;
            if kind == 7 {
                self.counts.goaway.store(true, Relaxed);
            }
            if self.in_range_data {
                // The prefix parser would read padding as message bytes.
                if flags & 0x8 != 0 {
                    self.counts.padded.fetch_add(1, Relaxed);
                }
                self.counts.total.fetch_add(1, Relaxed);
                self.counts.bytes.fetch_add(len, Relaxed);
                if len < 256 {
                    self.counts.small.fetch_add(1, Relaxed);
                }
                if len == 1 {
                    self.counts.single_byte.fetch_add(1, Relaxed);
                }
            }
        }
    }
}

impl AsyncRead for FrameReader {
    fn poll_read(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buffer: &mut ReadBuf<'_>,
    ) -> Poll<std::io::Result<()>> {
        let start = buffer.filled().len();
        ready!(Pin::new(&mut self.socket).poll_read(cx, buffer))?;
        self.record(&buffer.filled()[start..]);
        Poll::Ready(Ok(()))
    }
}

impl AsyncWrite for FrameReader {
    fn poll_write(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        bytes: &[u8],
    ) -> Poll<std::io::Result<usize>> {
        Pin::new(&mut self.socket).poll_write(cx, bytes)
    }

    fn poll_flush(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<std::io::Result<()>> {
        Pin::new(&mut self.socket).poll_flush(cx)
    }

    fn poll_shutdown(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<std::io::Result<()>> {
        Pin::new(&mut self.socket).poll_shutdown(cx)
    }
}

struct RangeBody {
    recv: h2::RecvStream,
    ok_trailers: Option<Arc<AtomicBool>>,
}

impl http_body::Body for RangeBody {
    type Data = Bytes;
    type Error = h2::Error;

    fn poll_frame(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
    ) -> Poll<Option<Result<Frame<Bytes>, h2::Error>>> {
        if let Some(chunk) = ready!(self.recv.poll_data(cx)) {
            let chunk = chunk?;
            self.recv.flow_control().release_capacity(chunk.len())?;
            return Poll::Ready(Some(Ok(Frame::data(chunk))));
        }
        let trailers = ready!(self.recv.poll_trailers(cx))?;
        if let Some(ok_trailers) = &self.ok_trailers {
            let status = trailers
                .as_ref()
                .and_then(|headers| headers.get("grpc-status"));
            ok_trailers.store(status.is_some_and(|status| status == "0"), Relaxed);
        }
        Poll::Ready(trailers.map(|headers| Ok(Frame::trailers(headers))))
    }
}

pub(crate) async fn check_range(
    address: SocketAddr,
    builder: &mut h2::client::Builder,
    case: RangeCase,
) -> Result<String> {
    let counts = Arc::new(FrameCounts::default());
    let socket = FrameReader {
        socket: TcpStream::connect(address).await?,
        counts: Arc::clone(&counts),
        header: [0; 9],
        header_len: 0,
        remaining: 0,
        in_range_data: false,
        messages: MessagePrefixes::default(),
    };
    let (sender, connection) = builder
        .initial_window_size(PEER_WINDOW)
        .initial_connection_window_size(PEER_WINDOW)
        .handshake(socket)
        .await?;
    let ok_trailers = Arc::new(AtomicBool::new(false));
    let capture = Arc::clone(&ok_trailers);
    let transport = tower::service_fn(move |request: http::Request<Body>| {
        let sender = sender.clone();
        let capture = Arc::clone(&capture);
        async move {
            let (parts, body) = request.into_parts();
            let is_range = parts.uri.path().ends_with("/GetBlockRange");
            let message = body.collect().await?.to_bytes();
            let (response, mut stream) = sender
                .ready()
                .await?
                .send_request(http::Request::from_parts(parts, ()), message.is_empty())?;
            if !message.is_empty() {
                stream.send_data(message, true)?;
            }
            Ok::<_, eyre::Report>(response.await?.map(|recv| RangeBody {
                recv,
                ok_trailers: is_range.then_some(capture),
            }))
        }
    });
    let mut client =
        CompactTxStreamerClient::with_origin(transport, format!("http://{address}").parse()?);
    if let Some(encoding) = case.encoding {
        client = client.accept_compressed(encoding);
    }
    let started = Instant::now();
    tokio::select! {
        biased;
        closed = connection => bail!("HTTP/2 connection closed during {case:?}: {closed:?}"),
        checked = async {
            let response = client.get_block_range(case.request()).await?;
            drain_range(case, response).await?;
            ensure!(ok_trailers.load(Relaxed), "missing OK trailers");
            // A second RPC on the same connection must still be admitted.
            client.get_latest_block(ChainSpec {}).await?;
            Ok::<_, eyre::Report>(())
        } => checked?,
    }

    report_frames(case, &counts, started.elapsed())
}

/// Checks the range's wire frames and describes them.
fn report_frames(case: RangeCase, counts: &FrameCounts, elapsed: Duration) -> Result<String> {
    ensure!(
        !counts.goaway.load(Relaxed),
        "peer sent GOAWAY for {case:?}"
    );
    let total = counts.total.load(Relaxed);
    let small = counts.small.load(Relaxed);
    let single_byte = counts.single_byte.load(Relaxed);
    let wire_bytes = counts.bytes.load(Relaxed);
    ensure!(total > 0, "no DATA frames recorded");
    ensure!(
        elapsed < SEND_STALL_DEADLINE,
        "the range took {elapsed:?}, past the send-stall deadline"
    );
    let compressed = counts.compressed_messages.load(Relaxed);
    let uncompressed = counts.uncompressed_messages.load(Relaxed);
    ensure!(
        counts.padded.load(Relaxed) == 0,
        "padded DATA frames hide message prefixes"
    );
    let expected = if case.encoding.is_some() {
        (BLOCKS as usize, 0)
    } else {
        (0, BLOCKS as usize)
    };
    ensure!(
        (compressed, uncompressed) == expected,
        "{compressed} compressed and {uncompressed} uncompressed messages for {case:?}"
    );
    ensure!(
        case.encoding.is_some() || small <= 100,
        "identity sent {small} DATA frames under 256 bytes"
    );
    Ok(format!(
        "{case:?}: {wire_bytes} bytes in {elapsed:?}, {total} DATA frames, {small} under 256 bytes, {single_byte} one-byte"
    ))
}

impl RangeCase {
    fn request(self) -> BlockRange {
        let block = |height| {
            Some(BlockId {
                height,
                hash: Vec::new(),
            })
        };
        let (first, last) = if self.descending {
            (u64::from(BLOCKS), 1)
        } else {
            (1, u64::from(BLOCKS))
        };
        BlockRange {
            start: block(first),
            end: block(last),
            pool_types: if self.transparent {
                vec![
                    PoolType::Transparent as i32,
                    PoolType::Sapling as i32,
                    PoolType::Orchard as i32,
                    PoolType::Ironwood as i32,
                ]
            } else {
                Vec::new()
            },
        }
    }
}

async fn drain_range(
    case: RangeCase,
    response: tonic::Response<tonic::Streaming<zinder_proto::compat::lightwalletd::CompactBlock>>,
) -> Result<()> {
    let expected_encoding = match case.encoding {
        Some(CompressionEncoding::Gzip) => Some("gzip"),
        Some(CompressionEncoding::Zstd) => Some("zstd"),
        Some(other) => bail!("unsupported fixture encoding {other:?}"),
        None => None,
    };
    ensure!(
        response
            .metadata()
            .get("grpc-encoding")
            .and_then(|header| header.to_str().ok())
            == expected_encoding,
        "unexpected response encoding for {case:?}"
    );
    let mut stream = response.into_inner();
    // Let the connection receive ahead of the application before reading.
    tokio::time::sleep(Duration::from_millis(200)).await;
    // One block per millisecond drains the range in seconds, well within the
    // send-stall deadline, while h2 buffers frames ahead of the reader.
    let mut cadence = tokio::time::interval(Duration::from_millis(1));
    cadence.set_missed_tick_behavior(MissedTickBehavior::Delay);
    let mut empty = 0;
    let mut small_with_transactions = 0;
    for offset in 0..BLOCKS {
        cadence.tick().await;
        let block = stream
            .message()
            .await?
            .ok_or_else(|| eyre!("range ended at offset {offset}"))?;
        let height = if case.descending {
            BLOCKS - offset
        } else {
            offset + 1
        };
        ensure!(
            block.height == u64::from(height),
            "expected height {height}, got {}",
            block.height
        );
        if let Some(transaction) = block.vtx.first() {
            ensure!(
                transaction.vout.is_empty() != case.transparent,
                "block {height} has {} transparent outputs",
                transaction.vout.len()
            );
        }
        if block.vtx.is_empty() {
            empty += 1;
        } else if block.encoded_len() < 256 {
            small_with_transactions += 1;
        }
    }
    ensure!(
        empty == BLOCKS - BLOCKS / SPEND_INTERVAL && small_with_transactions > 0,
        "{empty} empty blocks and {small_with_transactions} small blocks with transactions"
    );
    ensure!(
        stream.message().await?.is_none(),
        "extra block after the requested range"
    );
    Ok(())
}
