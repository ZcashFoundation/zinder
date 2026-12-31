use std::{
    sync::Arc,
    task::{Context, Poll, Wake, Waker},
    time::Duration,
};

use eyre::{Result, eyre};
use tokio::sync::mpsc;
use tokio_stream::StreamExt as _;
use tonic::{Code, Request};
use zinder_core::BlockHeight;
use zinder_lightwalletd::LightwalletdGrpcAdapter;
use zinder_proto::compat::lightwalletd::{self, EncodedBlockRange as _};
use zinder_query::WalletServingQuery;
use zinder_testkit::{
    CanonicalBaseline, CanonicalWriterFixture, sample_regtest_upgrade_activations,
};

use super::{EpochPinRecorder, ReaderFixture, block_range_request, wallet_chain, writer};
use crate::integration::lightwalletd_grpc::GatedChunkRead;

type Adapter = LightwalletdGrpcAdapter<EpochPinRecorder<WalletServingQuery<()>>>;

#[allow(
    clippy::disallowed_methods,
    reason = "test harness drives deterministic in-memory channel events without backpressure"
)]
fn gated_adapter(
    store: &ReaderFixture,
    later_views: Vec<WalletServingQuery<()>>,
    local_memory_budget: Option<u64>,
) -> (Adapter, mpsc::UnboundedReceiver<GatedChunkRead>) {
    let (gates, reads) = mpsc::unbounded_channel();
    let mut recorder = EpochPinRecorder::new(store.query.clone()).with_later_views(later_views);
    recorder.expose_encoded_range = true;
    recorder.gated_chunk_reads = Some(gates);
    // Keep requests eligible for direct canonical reads. A failed initial block hash
    // check sends them to the observable canonical fallback read after admission.
    recorder.refuse_block_header_reads = true;
    let adapter =
        LightwalletdGrpcAdapter::new(recorder).with_local_range_memory_budget(local_memory_budget);
    (adapter, reads)
}

fn gated_range(start: u64, end: u64) -> Request<lightwalletd::BlockRange> {
    Request::new(block_range_request(start, end))
}

fn poll_once<F: Future + Unpin>(call: &mut F) -> Poll<F::Output> {
    std::pin::Pin::new(call).poll(&mut Context::from_waker(Waker::noop()))
}

#[derive(Default)]
struct AdmissionWake(tokio::sync::Notify);

impl Wake for AdmissionWake {
    fn wake(self: Arc<Self>) {
        self.0.notify_one();
    }
}

fn queue<F: Future + Unpin>(call: &mut F) -> impl Future<Output = ()> + Unpin + use<F> {
    let wake = Arc::new(AdmissionWake::default());
    let waker = Waker::from(wake.clone());
    assert!(
        std::pin::Pin::new(call)
            .poll(&mut Context::from_waker(&waker))
            .is_pending()
    );
    Box::pin(async move { wake.0.notified().await })
}

async fn next_read(reads: &mut mpsc::UnboundedReceiver<GatedChunkRead>) -> Result<GatedChunkRead> {
    reads.recv().await.ok_or_else(|| eyre!("read gate closed"))
}

#[tokio::test(flavor = "current_thread")]
async fn canonical_encoded_reads_keep_fifo_order_and_capacity_across_cancellation() -> Result<()> {
    let chain = wallet_chain(10_000)?;
    let store = ReaderFixture::new(writer(&chain)?.into_serving_store_fixture()?)?;
    let shorter = CanonicalWriterFixture::publish(
        &CanonicalBaseline::new(&chain).through(BlockHeight::new(3)),
        &sample_regtest_upgrade_activations(),
    )?;
    let shorter = ReaderFixture::new(shorter.into_serving_store_fixture()?)?;
    let (adapter, mut reads) = gated_adapter(&store, vec![shorter.query.clone()], None);
    tokio::time::timeout(
        Duration::from_secs(10),
        check_read_admission(&adapter, &mut reads),
    )
    .await?
}

async fn check_read_admission(
    adapter: &Adapter,
    reads: &mut mpsc::UnboundedReceiver<GatedChunkRead>,
) -> Result<()> {
    let mut running = Vec::new();
    for _ in 0..32 {
        let mut call = adapter.get_encoded_block_range(gated_range(1, 1));
        assert!(poll_once(&mut call).is_pending());
        running.push((call, next_read(reads).await?));
    }

    let mut future_height = adapter.get_encoded_block_range(gated_range(7, 7));
    assert!(
        matches!(poll_once(&mut future_height), Poll::Ready(Err(status)) if status.code() == Code::OutOfRange)
    );

    // A chunk that can read the catalog waits, then rechecks its first height against the tip.
    let mut displaced = adapter.get_encoded_block_range(gated_range(4, 6));
    let mut admission = queue(&mut displaced);
    let mut oldest = adapter.get_encoded_block_range(gated_range(1, 3));
    let mut cancelled = adapter.get_encoded_block_range(gated_range(2, 2));
    let mut youngest = adapter.get_encoded_block_range(gated_range(3, 3));
    assert!(poll_once(&mut oldest).is_pending());
    assert!(poll_once(&mut cancelled).is_pending());
    assert!(poll_once(&mut youngest).is_pending());
    drop(cancelled);

    let (call, blocked) = running.pop().ok_or_else(|| eyre!("no active read"))?;
    assert!(!blocked.is_cancelled());
    drop(call);
    assert!(blocked.is_cancelled());
    assert!(poll_once(&mut admission).is_pending());
    assert!(blocked.release.send(()).is_ok());
    admission.await;
    // The completing read installs the shorter view while the other reads wait.
    assert_eq!(
        displaced.await.err().map(|status| status.code()),
        Some(Code::OutOfRange)
    );

    // Poll in reverse order with only one permit available on the opening lane.
    assert!(poll_once(&mut youngest).is_pending());
    assert!(poll_once(&mut oldest).is_pending());
    let first = next_read(reads).await?;
    assert_eq!((first.range.start.value(), first.range.end.value()), (1, 3));
    assert!(first.release.send(()).is_ok());
    let mut stream = oldest.await?.into_inner();

    // `oldest` kept only block 1 against the opening budget. Pull past block 1
    // so its dense later chunk `(2, 3)` starts in the local dense lane without
    // blocking `youngest` on the opening lane.
    assert!(stream.next().await.is_some());
    let mut second = std::pin::pin!(stream.next());
    assert!(poll_once(&mut second).is_pending());
    let later = next_read(reads).await?;
    assert_eq!((later.range.start.value(), later.range.end.value()), (2, 3));
    assert!(poll_once(&mut youngest).is_pending());
    let next = next_read(reads).await?;
    assert_eq!((next.range.start.value(), next.range.end.value()), (3, 3));
    assert!(next.release.send(()).is_ok());
    drop(youngest.await?);

    assert!(!later.is_cancelled());
    drop(stream);
    assert!(later.is_cancelled());
    assert!(later.release.send(()).is_ok());
    let mut after_disconnect = adapter.get_encoded_block_range(gated_range(1, 1));
    assert!(poll_once(&mut after_disconnect).is_pending());
    assert!(next_read(reads).await?.release.send(()).is_ok());
    drop(after_disconnect.await?);
    Ok(())
}

#[tokio::test]
async fn canonical_encoded_first_and_later_reads_share_the_byte_budget_across_open_streams()
-> Result<()> {
    let store = ReaderFixture::new(writer(&wallet_chain(10_000)?)?.into_serving_store_fixture()?)?;
    let (adapter, mut reads) = gated_adapter(&store, Vec::new(), None);
    let mut held = Vec::new();
    for (streams, later_budget) in [(32, 1024 * 1024), (64, 512 * 1024)] {
        while held.len() < streams - 1 {
            let mut call = adapter.get_encoded_block_range(gated_range(1, 1));
            assert!(poll_once(&mut call).is_pending());
            assert!(next_read(&mut reads).await?.release.send(()).is_ok());
            held.push(call.await?);
        }
        tokio::time::timeout(Duration::from_secs(10), async {
            let mut call = adapter.get_encoded_block_range(gated_range(1, 3));
            assert!(poll_once(&mut call).is_pending());
            let first = next_read(&mut reads).await?;
            assert_eq!(first.max_bytes, 256 * 1024);
            assert!(first.release.send(()).is_ok());
            let mut stream = call.await?.into_inner();
            // Drain block 1 and poll once more to start the pull-driven later chunk.
            stream
                .next()
                .await
                .ok_or_else(|| eyre!("range ended early"))??;
            let mut second = std::pin::pin!(stream.next());
            assert!(poll_once(&mut second).is_pending());
            let later = next_read(&mut reads).await?;
            assert_eq!(later.max_bytes, later_budget);
            assert!(later.release.send(()).is_ok());
            // Block 2 (~340 KiB) and block 3 (~100 B) both fit inside both
            // 1 MiB (32 streams) and 512 KiB (64 streams) budgets.
            second.await.ok_or_else(|| eyre!("range ended early"))??;
            stream
                .next()
                .await
                .ok_or_else(|| eyre!("range ended early"))??;
            assert!(stream.next().await.is_none());
            Ok::<_, eyre::Report>(())
        })
        .await??;
    }
    Ok(())
}

#[tokio::test(flavor = "current_thread")]
async fn canonical_encoded_reads_enforce_constrained_memory_limits() -> Result<()> {
    const CONSTRAINED_BUDGET_BYTES: u64 = 8 * 1024 * 1024 * 1024;
    let store = ReaderFixture::new(writer(&wallet_chain(10_000)?)?.into_serving_store_fixture()?)?;
    let (adapter, mut reads) = gated_adapter(&store, Vec::new(), Some(CONSTRAINED_BUDGET_BYTES));
    tokio::time::timeout(Duration::from_secs(10), async {
        // Under the <= 8 GiB policy, the opening lane holds at most 12 permits.
        let mut running = Vec::new();
        for _ in 0..12 {
            let mut call = adapter.get_encoded_block_range(gated_range(1, 1));
            assert!(poll_once(&mut call).is_pending());
            running.push((call, next_read(&mut reads).await?));
        }

        let mut queued = adapter.get_encoded_block_range(gated_range(1, 1));
        let mut admission = queue(&mut queued);
        assert!(poll_once(&mut admission).is_pending());

        let (call, blocked) = running.pop().ok_or_else(|| eyre!("no active read"))?;
        drop(call);
        assert!(blocked.release.send(()).is_ok());
        admission.await;
        assert!(poll_once(&mut queued).is_pending());
        assert!(next_read(&mut reads).await?.release.send(()).is_ok());
        drop(queued.await?);
        for (call, read) in running {
            assert!(read.release.send(()).is_ok());
            drop(call.await?);
        }

        // The continuation budget scales from 1 MiB at 12 streams down to the
        // 512 KiB floor at 24 and 32 streams.
        let mut held = Vec::new();
        for (streams, later_budget) in [(12, 1024 * 1024), (24, 512 * 1024), (32, 512 * 1024)] {
            while held.len() < streams - 1 {
                let mut call = adapter.get_encoded_block_range(gated_range(1, 1));
                assert!(poll_once(&mut call).is_pending());
                assert!(next_read(&mut reads).await?.release.send(()).is_ok());
                held.push(call.await?);
            }
            let mut call = adapter.get_encoded_block_range(gated_range(1, 3));
            assert!(poll_once(&mut call).is_pending());
            let first = next_read(&mut reads).await?;
            assert_eq!(first.max_bytes, 256 * 1024);
            assert!(first.release.send(()).is_ok());
            let mut stream = call.await?.into_inner();
            stream
                .next()
                .await
                .ok_or_else(|| eyre!("range ended early"))??;
            let mut second = std::pin::pin!(stream.next());
            assert!(poll_once(&mut second).is_pending());
            let later = next_read(&mut reads).await?;
            assert_eq!(later.max_bytes, later_budget);
            assert!(later.release.send(()).is_ok());
            second.await.ok_or_else(|| eyre!("range ended early"))??;
            stream
                .next()
                .await
                .ok_or_else(|| eyre!("range ended early"))??;
            assert!(stream.next().await.is_none());
        }
        Ok::<_, eyre::Report>(())
    })
    .await?
}
