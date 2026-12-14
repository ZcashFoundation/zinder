//! Subscriptions to Zebra's `ChainTipChange` stream.

use std::{pin::Pin, sync::Arc, time::Duration};

use futures_util::Stream;
use parking_lot::Mutex;
use tokio::sync::mpsc;
use tokio_stream::{StreamExt as _, wrappers::ReceiverStream};
use tonic::{Request, Response, Status, transport::Server};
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
type TipSender = mpsc::Sender<Result<BlockHashAndHeight, Status>>;

/// Serves one `ChainTipChange` stream per subscription and hands the test
/// the sender of each, so the test sees when the client closes the RPC.
#[derive(Clone, Default)]
struct TipStreamIndexer {
    senders: Arc<Mutex<Vec<TipSender>>>,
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
        let (sender, receiver) = mpsc::channel(8);
        self.senders.lock().push(sender);
        Ok(Response::new(Box::pin(ReceiverStream::new(receiver))))
    }

    async fn non_finalized_state_change(
        &self,
        _request: Request<NonFinalizedStateChangeRequest>,
    ) -> Result<Response<Self::NonFinalizedStateChangeStream>, Status> {
        Err(Status::unimplemented(
            "test server serves only ChainTipChange",
        ))
    }

    async fn mempool_change(
        &self,
        _request: Request<Empty>,
    ) -> Result<Response<Self::MempoolChangeStream>, Status> {
        Err(Status::unimplemented(
            "test server serves only ChainTipChange",
        ))
    }

    async fn get_block(
        &self,
        _request: Request<BlockRequest>,
    ) -> Result<Response<BlockAndHash>, Status> {
        Err(Status::unimplemented(
            "test server serves only ChainTipChange",
        ))
    }
}

/// Dropping a subscription closes its RPC at once, also when the node sent a
/// notification the adapter refused and then stays quiet.
#[tokio::test]
async fn dropping_a_chain_tip_subscription_closes_its_rpc() -> eyre::Result<()> {
    let indexer = TipStreamIndexer::default();
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await?;
    let address = listener.local_addr()?;
    let incoming = futures_util::stream::unfold(listener, |listener| async move {
        Some((listener.accept().await.map(|(stream, _)| stream), listener))
    });
    let server = tokio::spawn(
        Server::builder()
            .add_service(IndexerServer::new(indexer.clone()))
            .serve_with_incoming(Box::pin(incoming)),
    );
    let source =
        ZebraIndexerChainTipSource::new(ZebraIndexerSourceTarget::new(format!("http://{address}")));

    let mut notifications = source.subscribe().await?;
    let sender = indexer
        .senders
        .lock()
        .pop()
        .ok_or_else(|| eyre::eyre!("the subscription opened no stream"))?;
    sender
        .send(Ok(BlockHashAndHeight {
            hash: vec![7; 31],
            height: 3,
        }))
        .await?;
    let refused = tokio::time::timeout(Duration::from_secs(5), notifications.next())
        .await?
        .ok_or_else(|| eyre::eyre!("the subscription ended before the malformed tip"))?;
    assert!(refused.is_err(), "a 31-byte hash must be refused");

    drop(notifications);

    tokio::time::timeout(Duration::from_secs(5), sender.closed())
        .await
        .map_err(|_| eyre::eyre!("the dropped subscription kept its RPC open"))?;
    server.abort();
    Ok(())
}
