//! A later chunk whose read finds the tip lowered after a byte-limited chunk
//! left checked heights unsent.
//!
//! The stream is served over the wire, so its chunks take the canonical
//! encoded read, and each read waits on the recorder's per-read gate. The
//! test releases the reads one at a time and checks the heights each was
//! offered.

use std::{num::NonZeroU32, pin::pin, time::Duration};

use eyre::{Result, eyre};
use metrics_exporter_prometheus::{PrometheusBuilder, PrometheusHandle};
use tokio::{sync::mpsc, task::JoinHandle};
use tonic::{Code, Streaming, transport::Server};
use zinder_core::{BlockHeight, BlockHeightRange};
use zinder_lightwalletd::LightwalletdGrpcAdapter;
use zinder_proto::compat::lightwalletd;
use zinder_query::WalletServingQuery;
use zinder_store::CanonicalReorgPolicy;
use zinder_testkit::{CanonicalBaseline, CanonicalWriterFixture, ChainFixture};

use super::{
    CHUNK_END, Endpoint, EpochPinRecorder, ReaderFixture, assert_branch, assert_stream_ended_with,
    block_range_request, dense_history, direct_recorder, drain_slowly,
    sample_regtest_upgrade_activations,
};
use crate::integration::lightwalletd_grpc::{DrainedBlockRange, GatedChunkRead};

/// The original chain's tip, past the heights the second chunk is offered.
const ORIGINAL_TIP: u32 = CHUNK_END + 20;
/// The lowered tip: past every height the second chunk is offered, and
/// below the heights the third is offered.
const LOWERED_TIP: u32 = CHUNK_END + 4;
/// Bounds each test below the test runner's own timeout, so a read that
/// never reaches its gate fails with this test's error.
const TEST_TIMEOUT: Duration = Duration::from_secs(15);

type Recorder = EpochPinRecorder<WalletServingQuery<()>>;
type Reads = mpsc::UnboundedReceiver<GatedChunkRead>;

/// A dense chain through [`ORIGINAL_TIP`], and the same chain lowered to
/// [`LOWERED_TIP`], each in its own store.
struct LoweredDenseRange {
    original: ChainFixture,
    before: ReaderFixture,
    after: ReaderFixture,
}

impl LoweredDenseRange {
    fn new() -> Result<Self> {
        let dense = dense_history()?;
        let dense_tip = dense
            .tip_height()
            .ok_or_else(|| eyre!("dense fixture is empty"))?;
        let original = dense.extend_blocks(ORIGINAL_TIP - dense_tip.value());
        // The dense blocks stay in the live tail, as in the dense prefix
        // test.
        let reader = |tip: u32| {
            ReaderFixture::new(
                CanonicalWriterFixture::publish(
                    &CanonicalBaseline::new(&original)
                        .through(BlockHeight::new(tip))
                        .with_settled_tip(BlockHeight::new(1))
                        .with_reorg_policy(CanonicalReorgPolicy::new(ORIGINAL_TIP)?),
                    &sample_regtest_upgrade_activations(),
                )?
                .into_serving_store_fixture()?,
            )
        };
        Ok(Self {
            before: reader(ORIGINAL_TIP)?,
            after: reader(LOWERED_TIP)?,
            original,
        })
    }

    /// Serves one stream at a time over the wire, with every chunk read
    /// waiting for the test to release it.
    ///
    /// The first chunk and the next one read the original chain; every read
    /// after them reads the lowered one.
    #[allow(
        clippy::disallowed_methods,
        reason = "test harness drives deterministic in-memory channel events without backpressure"
    )]
    async fn gated_endpoint(&self) -> Result<(Endpoint, Recorder, Reads)> {
        let (gates, reads) = mpsc::unbounded_channel();
        let mut recorder = direct_recorder(self.before.query.clone())
            .with_later_views(vec![self.before.query.clone(), self.after.query.clone()]);
        recorder.gated_chunk_reads = Some(gates);
        let adapter = LightwalletdGrpcAdapter::new(recorder.clone())
            .with_max_concurrent_block_range_streams(NonZeroU32::MIN);
        let endpoint =
            Endpoint::start(Server::builder().add_service(adapter.into_server())).await?;
        Ok((endpoint, recorder, reads))
    }
}

fn heights(start: u32, end: u32) -> BlockHeightRange {
    BlockHeightRange::inclusive(BlockHeight::new(start), BlockHeight::new(end))
}

async fn next_read(reads: &mut Reads) -> Result<GatedChunkRead> {
    reads.recv().await.ok_or_else(|| eyre!("read gate closed"))
}

fn release(read: GatedChunkRead) -> Result<()> {
    read.release
        .send(())
        .map_err(|()| eyre!("chunk read stopped waiting on its gate"))
}

/// Opens `request` and releases its first chunk read, which runs before the
/// response opens.
async fn open_range(
    endpoint: &mut Endpoint,
    reads: &mut Reads,
    request: lightwalletd::BlockRange,
    first_chunk: BlockHeightRange,
) -> Result<Streaming<lightwalletd::CompactBlock>> {
    let mut call = pin!(endpoint.client.get_block_range(request));
    let first = tokio::select! {
        read = next_read(reads) => read?,
        response = &mut call => {
            return Err(eyre!("range answered before its first read: {:?}", response.err()));
        }
    };
    assert_eq!(first.range, first_chunk);
    release(first)?;
    Ok(call.await?.into_inner())
}

/// Opens the original range and releases its first two chunk reads. The
/// second keeps fewer heights than it was offered, so heights it checked
/// stay unsent.
///
/// Returns the stream and the last height the second read was offered,
/// which every later read below it checked.
async fn open_past_a_byte_limited_chunk(
    endpoint: &mut Endpoint,
    reads: &mut Reads,
) -> Result<(Streaming<lightwalletd::CompactBlock>, u32)> {
    let request = block_range_request(1, u64::from(ORIGINAL_TIP));
    let stream = open_range(endpoint, reads, request, heights(1, CHUNK_END)).await?;
    let second = next_read(reads).await?;
    let first_chunk_end = second.range.start.value() - 1;
    let checked_end = first_chunk_end + CHUNK_END;
    assert!(
        checked_end <= LOWERED_TIP,
        "the dense first chunk must stop on its byte budget early enough that the lowered tip \
         still reaches every height the second chunk is offered: {:?}",
        second.range
    );
    assert_eq!(second.range, heights(first_chunk_end + 1, checked_end));
    release(second)?;
    Ok((stream, checked_end))
}

/// Takes the third chunk read, the first at the lowered tip, and checks
/// that it is offered heights the second read checked and did not keep,
/// and heights past the lowered tip.
async fn lowered_tip_read(reads: &mut Reads, checked_end: u32) -> Result<GatedChunkRead> {
    let read = next_read(reads).await?;
    assert!(
        read.range.start.value() <= checked_end,
        "the second chunk must stop on its byte budget with checked heights unsent: {:?}",
        read.range
    );
    assert!(
        read.range.end.value() > LOWERED_TIP,
        "the third chunk must reach past the lowered tip: {:?}",
        read.range
    );
    Ok(read)
}

/// Takes the next chunk read, or fails once the stream `drain` reads ends
/// without one.
async fn next_read_before_end(
    reads: &mut Reads,
    drain: &mut JoinHandle<DrainedBlockRange>,
) -> Result<GatedChunkRead> {
    tokio::select! {
        read = next_read(reads) => read,
        drained = drain => Err(eyre!(
            "stream ended before its next read: {:?}",
            drained?.ending
        )),
    }
}

/// Returns `zinder_lightwalletd_block_range_reorg_endings_total{cause="tip_lowered"}`.
fn tip_lowered_endings(handle: &PrometheusHandle) -> u64 {
    handle
        .render()
        .lines()
        .find_map(|line| {
            line.strip_prefix(
                "zinder_lightwalletd_block_range_reorg_endings_total{cause=\"tip_lowered\"} ",
            )
        })
        .and_then(|count| count.trim().parse().ok())
        .unwrap_or(0)
}

/// A tip lowered after a byte-limited chunk leaves the checked heights sent.
///
/// The later chunk that finds the lowered tip is cut to it, so the stream
/// sends the heights the byte-limited chunk checked and did not send, then
/// ends `OUT_OF_RANGE` at the lowered tip and records that ending once. The
/// checked-prefix retry still covers a tip lowered below the cut chunk.
#[tokio::test]
async fn range_sends_checked_heights_and_records_one_tip_lowered_ending_after_a_byte_limited_chunk()
-> Result<()> {
    let metrics = PrometheusBuilder::new().build_recorder();
    let handle = metrics.handle();
    let _local = metrics::set_default_local_recorder(&metrics);
    let fixture = LoweredDenseRange::new()?;
    let (mut endpoint, recorder, mut reads) = fixture.gated_endpoint().await?;
    let (drained, checked_end, retry_reads) = tokio::time::timeout(TEST_TIMEOUT, async {
        let (stream, checked_end) =
            open_past_a_byte_limited_chunk(&mut endpoint, &mut reads).await?;
        let mut drain = tokio::spawn(drain_slowly(stream));

        // The third read finds the lowered tip, so the ascending read clamps to
        // `checked_end` and sends every checked height in byte-bounded chunks,
        // then reads the heights past `checked_end`, which the lowered tip no
        // longer reaches.
        let lowered = lowered_tip_read(&mut reads, checked_end).await?;
        let mut total_reads = 3_usize;
        release(lowered)?;
        let mut next = next_read_before_end(&mut reads, &mut drain).await?;
        let mut clamped_reads = 0_usize;
        while next.range.start.value() <= checked_end {
            assert!(
                next.range.end.value() == checked_end || next.range.end.value() == ORIGINAL_TIP,
                "unexpected range before ending: {:?}",
                next.range
            );
            if next.range.end.value() == checked_end {
                clamped_reads += 1;
            }
            total_reads += 1;
            release(next)?;
            next = next_read_before_end(&mut reads, &mut drain).await?;
        }
        assert!(clamped_reads >= 1);
        assert_eq!(next.range, heights(checked_end + 1, ORIGINAL_TIP));
        total_reads += 1;
        release(next)?;
        Ok::<_, eyre::Report>((drain.await?, checked_end, total_reads))
    })
    .await??;

    assert_stream_ended_with(drained.ending.as_ref(), Code::OutOfRange);
    let message = drained
        .ending
        .as_ref()
        .map_or_else(String::new, |status| status.message().to_owned());
    assert!(
        message.contains(&format!(
            "block {ORIGINAL_TIP} is newer than latest block {LOWERED_TIP}"
        )),
        "{message}"
    );
    assert_branch(&drained.blocks, &fixture.original, 1, checked_end)?;
    assert_eq!(tip_lowered_endings(&handle), 1);
    assert_eq!(recorder.recorded_encoded_ranges.lock().len(), retry_reads);
    assert!(reads.try_recv().is_err(), "the ended stream read again");
    Ok(())
}

/// Waits until the server sees that the client dropped the response of the
/// stream whose read is `read`.
async fn cancelled(read: &GatedChunkRead) {
    while !read.is_cancelled() {
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
}

/// A client that drops the response while a later chunk finds the tip
/// lowered gets no read of the checked heights: the stream ends and frees
/// its slot instead.
#[tokio::test]
async fn range_reads_no_checked_heights_after_the_client_drops_the_response() -> Result<()> {
    let fixture = LoweredDenseRange::new()?;
    let (mut endpoint, recorder, mut reads) = fixture.gated_endpoint().await?;
    tokio::time::timeout(TEST_TIMEOUT, async {
        let (mut stream, checked_end) =
            open_past_a_byte_limited_chunk(&mut endpoint, &mut reads).await?;
        let first_chunk_end = checked_end - CHUNK_END;
        // The stream reads its third chunk once the response has taken the
        // second, which it does once the client has asked for the first
        // block of the second chunk.
        for height in 1..=first_chunk_end + 1 {
            let block = stream
                .message()
                .await?
                .ok_or_else(|| eyre!("range ended before height {height}"))?;
            assert_eq!(block.height, u64::from(height));
        }
        let lowered = lowered_tip_read(&mut reads, checked_end).await?;
        let checked = heights(lowered.range.start.value(), checked_end);
        assert!(!lowered.is_cancelled());
        drop(stream);
        cancelled(&lowered).await;
        release(lowered)?;

        // The server serves one stream at a time, so the next read is the
        // first chunk of a new stream only once the dropped stream has
        // ended; a read of the checked heights would come first.
        let next = open_range(
            &mut endpoint,
            &mut reads,
            block_range_request(1, 1),
            heights(1, 1),
        );
        drop(next.await?);
        assert!(
            !recorder.recorded_encoded_ranges.lock().contains(&checked),
            "the stream read the checked heights {checked:?} after its client dropped the response"
        );
        Ok::<_, eyre::Report>(())
    })
    .await?
}
