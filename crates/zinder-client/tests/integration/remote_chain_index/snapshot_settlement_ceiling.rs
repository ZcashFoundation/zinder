//! Snapshot ranges answered by a same-tip reader with a smaller reorg window.
//!
//! The snapshot captures an epoch settled through height 90. Every range call
//! is answered by a reader at the same visible tip that reports a settled tip
//! at height 95, sends its header, and is then interrupted. Every snapshot
//! range must report a settlement cutoff at or below the snapshot's settled
//! tip, never the answering reader's higher one.

use std::{
    convert::Infallible,
    future::{Ready, ready},
    task::{Context, Poll},
};

use eyre::{OptionExt as _, Result};
use tokio::net::TcpListener;
use tokio_stream::{StreamExt as _, wrappers::TcpListenerStream};
use tonic::{
    Request, Response, Status,
    body::Body,
    codegen::{BoxFuture, Service, http},
    server::{NamedService, ServerStreamingService, UnaryService},
    transport::Server,
};
use zinder_client::{
    BlockHeight, BlockId, ChainEpoch, ChainEpochId, ChainIndex as _, CompactPool,
    CompactRangeQuery, IndexStream, IndexerError, Network, RemoteChainIndex, RemoteOpenOptions,
};
use zinder_core::wire::encode_rpc_block_hash_hex;
use zinder_proto::{
    capabilities::{
        WALLET_READ_COMPACT_BLOCK_RANGE_V2, WALLET_READ_COMPACT_BLOCK_RANGE_V3,
        WALLET_READ_COMPACT_NULLIFIER_RANGE_V1, WALLET_READ_VISIBLE_TIP_PIN_V1,
    },
    v1::wallet,
    wire::chain_epoch_message,
};
use zinder_testkit::ChainFixture;

use super::WalletRevision;

const SNAPSHOT_SETTLED: u32 = 90;
const REPLICA_SETTLED: u32 = 95;
const VISIBLE_TIP: u32 = 100;

/// Epochs at one visible tip, settled at `settled`.
fn epoch_settled_at(settled: u32) -> Result<ChainEpoch> {
    let chain = ChainFixture::new(Network::ZcashRegtest).extend_blocks(VISIBLE_TIP);
    let mut epoch = chain
        .chain_epoch(ChainEpochId::new(7))
        .ok_or_eyre("missing fixture epoch")?;
    let settled_block = chain
        .block_at(BlockHeight::new(settled))
        .ok_or_eyre("missing settled block")?;
    epoch.settled_tip_height = settled_block.height;
    epoch.settled_tip_hash = settled_block.hash;
    Ok(epoch)
}

fn chain_view(epoch: ChainEpoch) -> wallet::ChainView {
    wallet::ChainView {
        chain_epoch: Some(chain_epoch_message(epoch)),
        ..Default::default()
    }
}

/// Reader that captures snapshots at the snapshot epoch and answers ranges
/// as a same-tip replica settled higher.
#[derive(Clone, Copy)]
struct SameTipReplica {
    snapshot: ChainEpoch,
    replica: ChainEpoch,
}

impl SameTipReplica {
    async fn spawn() -> Result<(RemoteChainIndex, ChainEpoch)> {
        let endpoint = Self {
            snapshot: epoch_settled_at(SNAPSHOT_SETTLED)?,
            replica: epoch_settled_at(REPLICA_SETTLED)?,
        };
        let listener = TcpListener::bind("127.0.0.1:0").await?;
        let address = format!("http://{}", listener.local_addr()?);
        tokio::spawn(
            Server::builder()
                .add_service(endpoint)
                .serve_with_incoming(TcpListenerStream::new(listener)),
        );
        let index = RemoteChainIndex::connect(RemoteOpenOptions {
            endpoint: address,
            network: Network::ZcashRegtest,
        })?;
        Ok((index, endpoint.snapshot))
    }
}

impl NamedService for SameTipReplica {
    const NAME: &'static str = wallet::wallet_query_server::SERVICE_NAME;
}

impl Service<http::Request<Body>> for SameTipReplica {
    type Response = http::Response<Body>;
    type Error = Infallible;
    type Future = BoxFuture<Self::Response, Self::Error>;

    fn poll_ready(&mut self, _: &mut Context<'_>) -> Poll<std::result::Result<(), Self::Error>> {
        Poll::Ready(Ok(()))
    }

    fn call(&mut self, request: http::Request<Body>) -> Self::Future {
        let endpoint = *self;
        Box::pin(async move {
            let path = request.uri().path().to_owned();
            Ok(match path.as_str() {
                "/zinder.v1.wallet.WalletQuery/ServerInfo" => {
                    tonic::server::Grpc::new(tonic_prost::ProstCodec::default())
                        .unary(
                            WalletRevision::WithCapabilities(
                                zinder_proto::CONTRACT_REVISION,
                                &[
                                    WALLET_READ_COMPACT_BLOCK_RANGE_V2,
                                    WALLET_READ_COMPACT_BLOCK_RANGE_V3,
                                    WALLET_READ_COMPACT_NULLIFIER_RANGE_V1,
                                    WALLET_READ_VISIBLE_TIP_PIN_V1,
                                ],
                            ),
                            request,
                        )
                        .await
                }
                "/zinder.v1.wallet.WalletQuery/VisibleTipBlock" => {
                    tonic::server::Grpc::new(tonic_prost::ProstCodec::default())
                        .unary(endpoint, request)
                        .await
                }
                "/zinder.v1.wallet.WalletQuery/CompactNullifiersInRange" => {
                    let header = wallet::CompactNullifiersInRangeChunk {
                        body: Some(wallet::compact_nullifiers_in_range_chunk::Body::Header(
                            chain_view(endpoint.replica),
                        )),
                    };
                    tonic::server::Grpc::new(tonic_prost::ProstCodec::<
                        wallet::CompactNullifiersInRangeChunk,
                        wallet::CompactNullifiersInRangeRequest,
                    >::default())
                    .server_streaming(InterruptedAfter(header), request)
                    .await
                }
                _ => {
                    let header = wallet::CompactBlocksInRangeChunk {
                        body: Some(wallet::compact_blocks_in_range_chunk::Body::Header(
                            chain_view(endpoint.replica),
                        )),
                    };
                    tonic::server::Grpc::new(tonic_prost::ProstCodec::<
                        wallet::CompactBlocksInRangeChunk,
                        wallet::CompactBlocksInRangeRequest,
                    >::default())
                    .server_streaming(InterruptedAfter(header), request)
                    .await
                }
            })
        })
    }
}

impl UnaryService<wallet::VisibleTipBlockRequest> for SameTipReplica {
    type Response = wallet::VisibleTipBlockResponse;
    type Future = Ready<std::result::Result<Response<Self::Response>, Status>>;

    fn call(&mut self, _: Request<wallet::VisibleTipBlockRequest>) -> Self::Future {
        ready(Ok(Response::new(wallet::VisibleTipBlockResponse {
            chain_view: Some(chain_view(self.snapshot)),
            visible_tip_block: Some(wallet::BlockId {
                height: self.snapshot.visible_tip_height.value(),
                block_hash: encode_rpc_block_hash_hex(self.snapshot.visible_tip_hash),
            }),
        })))
    }
}

/// Stream that sends one header and then drops, as a lost connection does.
struct InterruptedAfter<Chunk>(Chunk);

type InterruptedChunks<Chunk> =
    futures_util::stream::Iter<std::vec::IntoIter<std::result::Result<Chunk, Status>>>;

impl<Req, Chunk> ServerStreamingService<Req> for InterruptedAfter<Chunk>
where
    Chunk: Clone + Send + 'static,
{
    type Response = Chunk;
    type ResponseStream = InterruptedChunks<Chunk>;
    type Future = Ready<std::result::Result<Response<Self::ResponseStream>, Status>>;

    fn call(&mut self, _: Request<Req>) -> Self::Future {
        ready(Ok(Response::new(futures_util::stream::iter(vec![
            Ok(self.0.clone()),
            Err(Status::unavailable("connection reset by peer")),
        ]))))
    }
}

async fn reported_cutoff<T>(stream: IndexStream<T>) -> Result<BlockId> {
    let errors: Vec<IndexerError> = stream.filter_map(Result::err).collect().await;
    let [error] = errors.as_slice() else {
        return Err(eyre::eyre!("expected one interruption, got {errors:?}"));
    };
    error
        .compact_range_settled_tip()
        .ok_or_else(|| eyre::eyre!("interruption reported no cutoff: {error:?}"))
}

#[tokio::test]
async fn interrupted_snapshot_ranges_never_report_a_cutoff_above_the_snapshot() -> Result<()> {
    let (index, snapshot_epoch) = SameTipReplica::spawn().await?;
    let snapshot = index.snapshot().await?;
    assert_eq!(snapshot.chain_epoch(), snapshot_epoch);
    let expected = BlockId::new(
        snapshot_epoch.settled_tip_height,
        snapshot_epoch.settled_tip_hash,
    );
    let (start, end) = (
        BlockHeight::new(SNAPSHOT_SETTLED - 5),
        BlockHeight::new(VISIBLE_TIP),
    );
    let scan = CompactRangeQuery {
        pools: vec![CompactPool::Sapling],
        ..CompactRangeQuery::new(start, end)
    };

    let cutoffs = [
        (
            "compact_blocks_in_range",
            reported_cutoff(
                snapshot
                    .compact_blocks_in_range(zinder_client::BlockHeightRange::inclusive(start, end))
                    .await?,
            )
            .await?,
        ),
        (
            "scan_compact_blocks",
            reported_cutoff(snapshot.scan_compact_blocks(scan.clone()).await?).await?,
        ),
        (
            "scan_compact_nullifiers",
            reported_cutoff(snapshot.scan_compact_nullifiers(scan).await?).await?,
        ),
    ];
    for (method, cutoff) in cutoffs {
        assert_eq!(cutoff, expected, "{method}");
    }
    Ok(())
}
