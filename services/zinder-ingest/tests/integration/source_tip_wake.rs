//! The node's chain-tip stream wakes the canonical follower.

use std::{
    pin::Pin,
    sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    },
    time::Duration,
};

use futures_util::Stream;
use parking_lot::Mutex;
use tokio::sync::mpsc;
use tokio_stream::wrappers::ReceiverStream;
use tokio_util::sync::CancellationToken;
use tonic::{Request, Response, Status, transport::Server};
use zinder_ingest::{SourceTipResubscribeBackoff, SourceTipWake, spawn_source_tip_subscription};
use zinder_proto::external::zebra_indexer_rpc::{
    BlockAndHash, BlockHashAndHeight, BlockRequest, Empty, MempoolChangeMessage,
    NonFinalizedStateChangeRequest,
    indexer_server::{Indexer, IndexerServer},
};
use zinder_source::{ZebraIndexerChainTipSource, ZebraIndexerSourceTarget};

type ChainTipStream =
    Pin<Box<dyn Stream<Item = Result<BlockHashAndHeight, Status>> + Send + 'static>>;
type BlockStream = Pin<Box<dyn Stream<Item = Result<BlockAndHash, Status>> + Send + 'static>>;
type MempoolStream =
    Pin<Box<dyn Stream<Item = Result<MempoolChangeMessage, Status>> + Send + 'static>>;
type QueuedTipStream = ReceiverStream<Result<BlockHashAndHeight, Status>>;

const WAIT: Duration = Duration::from_secs(10);
const FAST_BACKOFF: SourceTipResubscribeBackoff = SourceTipResubscribeBackoff {
    min: Duration::from_millis(10),
    max: Duration::from_millis(40),
};

/// An indexer that serves only `ChainTipChange`. Each subscription takes the
/// next queued stream sender; with none queued, it is refused.
#[derive(Clone, Default)]
struct TipStreamIndexer {
    subscriptions: Arc<AtomicUsize>,
    streams: Arc<Mutex<Vec<QueuedTipStream>>>,
}

impl TipStreamIndexer {
    /// Queues the stream the next subscription receives and returns its
    /// sender. Dropping the sender ends that stream.
    fn queue_stream(&self) -> mpsc::Sender<Result<BlockHashAndHeight, Status>> {
        let (sender, receiver) = mpsc::channel(8);
        self.streams.lock().insert(0, ReceiverStream::new(receiver));
        sender
    }

    fn subscriptions(&self) -> usize {
        self.subscriptions.load(Ordering::SeqCst)
    }
}

#[tonic::async_trait]
impl Indexer for TipStreamIndexer {
    type ChainTipChangeStream = ChainTipStream;
    type NonFinalizedStateChangeStream = BlockStream;
    type MempoolChangeStream = MempoolStream;

    async fn chain_tip_change(
        &self,
        _request: Request<Empty>,
    ) -> Result<Response<Self::ChainTipChangeStream>, Status> {
        self.subscriptions.fetch_add(1, Ordering::SeqCst);
        let stream = self
            .streams
            .lock()
            .pop()
            .ok_or_else(|| Status::unimplemented("no chain-tip stream queued"))?;
        Ok(Response::new(Box::pin(stream)))
    }

    async fn non_finalized_state_change(
        &self,
        _request: Request<NonFinalizedStateChangeRequest>,
    ) -> Result<Response<Self::NonFinalizedStateChangeStream>, Status> {
        Err(Status::unimplemented(
            "tip stream indexer serves only ChainTipChange",
        ))
    }

    async fn mempool_change(
        &self,
        _request: Request<Empty>,
    ) -> Result<Response<Self::MempoolChangeStream>, Status> {
        Err(Status::unimplemented(
            "tip stream indexer serves only ChainTipChange",
        ))
    }

    async fn get_block(
        &self,
        _request: Request<BlockRequest>,
    ) -> Result<Response<BlockAndHash>, Status> {
        Err(Status::unimplemented(
            "tip stream indexer serves only ChainTipChange",
        ))
    }
}

async fn start_indexer(
    indexer: TipStreamIndexer,
) -> Result<
    (
        ZebraIndexerChainTipSource,
        tokio::task::JoinHandle<Result<(), tonic::transport::Error>>,
    ),
    Box<dyn std::error::Error>,
> {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await?;
    let address = listener.local_addr()?;
    let incoming = futures_util::stream::unfold(listener, |listener| async move {
        Some((listener.accept().await.map(|(stream, _)| stream), listener))
    });
    let server = tokio::spawn(
        Server::builder()
            .add_service(IndexerServer::new(indexer))
            .serve_with_incoming(Box::pin(incoming)),
    );
    let source =
        ZebraIndexerChainTipSource::new(ZebraIndexerSourceTarget::new(format!("http://{address}")));
    Ok((source, server))
}

fn tip(height: u32) -> BlockHashAndHeight {
    BlockHashAndHeight {
        hash: vec![u8::try_from(height % 256).unwrap_or(0); 32],
        height,
    }
}

async fn wait_for_subscriptions(indexer: &TipStreamIndexer, count: usize) {
    let deadline = tokio::time::Instant::now() + WAIT;
    while indexer.subscriptions() < count {
        assert!(
            tokio::time::Instant::now() < deadline,
            "expected {count} subscriptions, saw {}",
            indexer.subscriptions()
        );
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
}

#[tokio::test]
async fn each_chain_tip_notification_announces_the_wake() -> Result<(), Box<dyn std::error::Error>>
{
    let indexer = TipStreamIndexer::default();
    let notifications = indexer.queue_stream();
    let (source, server) = start_indexer(indexer.clone()).await?;
    let wake = SourceTipWake::new();
    let cancel = CancellationToken::new();
    let subscription =
        spawn_source_tip_subscription(source, wake.clone(), FAST_BACKOFF, cancel.clone());
    wait_for_subscriptions(&indexer, 1).await;

    for height in [10, 11] {
        notifications.send(Ok(tip(height))).await?;
        tokio::time::timeout(WAIT, wake.announced())
            .await
            .map_err(|_| format!("the notification of height {height} was not announced"))?;
    }

    cancel.cancel();
    tokio::time::timeout(WAIT, subscription).await??;
    server.abort();
    Ok(())
}

#[tokio::test]
async fn an_ended_chain_tip_stream_is_subscribed_again() -> Result<(), Box<dyn std::error::Error>> {
    let indexer = TipStreamIndexer::default();
    let first = indexer.queue_stream();
    let (source, server) = start_indexer(indexer.clone()).await?;
    let wake = SourceTipWake::new();
    let cancel = CancellationToken::new();
    let subscription =
        spawn_source_tip_subscription(source, wake.clone(), FAST_BACKOFF, cancel.clone());
    wait_for_subscriptions(&indexer, 1).await;
    first.send(Ok(tip(10))).await?;
    tokio::time::timeout(WAIT, wake.announced()).await?;

    let second = indexer.queue_stream();
    drop(first);
    wait_for_subscriptions(&indexer, 2).await;
    second.send(Ok(tip(11))).await?;
    tokio::time::timeout(WAIT, wake.announced())
        .await
        .map_err(|_| "the second subscription's notification was not announced")?;

    cancel.cancel();
    tokio::time::timeout(WAIT, subscription).await??;
    server.abort();
    Ok(())
}

#[tokio::test]
async fn a_node_without_the_chain_tip_stream_is_retried_and_never_announces()
-> Result<(), Box<dyn std::error::Error>> {
    let indexer = TipStreamIndexer::default();
    let (source, server) = start_indexer(indexer.clone()).await?;
    let wake = SourceTipWake::new();
    let cancel = CancellationToken::new();
    let subscription =
        spawn_source_tip_subscription(source, wake.clone(), FAST_BACKOFF, cancel.clone());

    wait_for_subscriptions(&indexer, 3).await;
    assert!(
        tokio::time::timeout(Duration::from_millis(50), wake.announced())
            .await
            .is_err(),
        "a refused subscription must not announce a tip"
    );

    cancel.cancel();
    tokio::time::timeout(WAIT, subscription).await??;
    server.abort();
    Ok(())
}
