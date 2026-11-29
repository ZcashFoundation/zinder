//! Compact-block range requests against endpoints with and without wide
//! compact ranges.

use std::{
    convert::Infallible,
    future::{Ready, ready},
    sync::{
        Arc,
        atomic::{AtomicU64, Ordering},
    },
    task::{Context, Poll},
};

use eyre::{OptionExt as _, Result};
use futures_util::{StreamExt as _, TryStreamExt as _};
use tokio::{net::TcpListener, sync::mpsc};
use tokio_stream::wrappers::TcpListenerStream;
use tonic::{
    Request, Response, Status,
    body::Body,
    codegen::{BoxFuture, Service, http},
    server::{NamedService, ServerStreamingService, UnaryService},
    transport::Server,
};
use zinder_client::{
    BOUNDED_RANGE_MAX_BLOCKS, BlockHeight, BlockHeightRange, ChainEpochId, ChainIndex,
    CompactRangeQuery, EndpointBackedIndex, IndexerError, Network, RemoteChainIndex,
    RemoteOpenOptions, SyncedCompactBlock,
};
use zinder_proto::{
    capabilities::{
        WALLET_READ_COMPACT_BLOCK_RANGE_V2, WALLET_READ_COMPACT_BLOCK_RANGE_V3,
        WALLET_READ_WIDE_COMPACT_BLOCK_RANGE_V1,
    },
    v1::wallet,
};

use super::WalletRevision;

const EPOCH_ID: u64 = 7;
const VISIBLE_TIP: u32 = 3_000;
const RANGE_END: u32 = 2_500;
const SETTLED_TIP: u32 = VISIBLE_TIP - 10;

#[derive(Clone, Default)]
struct TestChain {
    publications: Arc<AtomicU64>,
    retire_after: Option<u32>,
    fork_start: Option<u32>,
}

impl TestChain {
    fn epoch(&self) -> u64 {
        EPOCH_ID + self.publications.load(Ordering::Relaxed)
    }

    fn publish(&self) {
        self.publications.fetch_add(1, Ordering::Relaxed);
    }

    fn hash(&self, height: u32, epoch: u64) -> String {
        let branch =
            u32::from(epoch != EPOCH_ID && self.fork_start.is_some_and(|fork| height >= fork));
        format!("{branch:056x}{height:08x}")
    }

    fn block_id(&self, height: u32, epoch: u64) -> Result<zinder_client::BlockId> {
        Ok(zinder_client::BlockId::new(
            BlockHeight::new(height),
            zinder_core::wire::decode_rpc_block_hash_hex(&self.hash(height, epoch))?,
        ))
    }

    fn check_pin(&self, pin: Option<u64>) -> std::result::Result<u64, Status> {
        let epoch = self.epoch();
        if pin.is_some_and(|pin| pin != epoch) {
            return Err(expired_pin());
        }
        Ok(epoch)
    }
}

fn expired_pin() -> Status {
    zinder_proto::status_for_reason(
        zinder_proto::v1::ops::ErrorReason::ChainEpochPinUnavailable,
        "epoch expired",
    )
}

/// One `CompactBlocksInRange` request as the endpoint received it.
type RecordedRange = (u32, u32, Option<u64>);

/// A `WalletQuery` endpoint that answers every compact-block range at one
/// epoch, refusing ranges wider than the bounded width unless it serves wide
/// ranges, and records each range request.
#[derive(Clone)]
struct RangeEndpoint {
    wide: bool,
    chain: TestChain,
    failing_start: Option<u32>,
    requests: mpsc::UnboundedSender<RecordedRange>,
}

impl RangeEndpoint {
    async fn spawn(
        wide: bool,
        failing_start: Option<u32>,
    ) -> Result<(RemoteChainIndex, mpsc::UnboundedReceiver<RecordedRange>)> {
        Self::spawn_with_chain(wide, failing_start, TestChain::default()).await
    }

    async fn spawn_with_chain(
        wide: bool,
        failing_start: Option<u32>,
        chain: TestChain,
    ) -> Result<(RemoteChainIndex, mpsc::UnboundedReceiver<RecordedRange>)> {
        let listener = TcpListener::bind("127.0.0.1:0").await?;
        let endpoint = format!("http://{}", listener.local_addr()?);
        let (requests, recorded) = mpsc::unbounded_channel();
        let service = Self {
            wide,
            chain,
            failing_start,
            requests,
        };
        tokio::spawn(
            Server::builder()
                .add_service(service)
                .serve_with_incoming(TcpListenerStream::new(listener)),
        );
        let index = RemoteChainIndex::connect(RemoteOpenOptions {
            endpoint,
            network: Network::ZcashRegtest,
        })?;
        Ok((index, recorded))
    }

    fn revision(&self) -> WalletRevision {
        if self.wide {
            WalletRevision::WithCapabilities(
                17,
                &[
                    WALLET_READ_COMPACT_BLOCK_RANGE_V2,
                    WALLET_READ_COMPACT_BLOCK_RANGE_V3,
                    WALLET_READ_WIDE_COMPACT_BLOCK_RANGE_V1,
                ],
            )
        } else {
            WalletRevision::WithCapabilities(
                16,
                &[
                    WALLET_READ_COMPACT_BLOCK_RANGE_V2,
                    WALLET_READ_COMPACT_BLOCK_RANGE_V3,
                ],
            )
        }
    }
}

fn chain_view(chain: &TestChain, epoch: u64) -> wallet::ChainView {
    wallet::ChainView {
        chain_epoch: Some(wallet::ChainEpoch {
            chain_epoch_id: epoch,
            network_name: zinder_core::wire::encode_zinder_native_chain_name(Network::ZcashRegtest)
                .to_owned(),
            artifact_schema_version: 1,
            created_at_millis: 1_774_670_400_000,
            visible_tip: Some(wallet::BlockTip {
                height: VISIBLE_TIP,
                hash: chain.hash(VISIBLE_TIP, epoch),
            }),
            settled_tip: Some(wallet::BlockTip {
                height: SETTLED_TIP,
                hash: chain.hash(SETTLED_TIP, epoch),
            }),
            sapling_commitment_tree_size: 0,
            orchard_commitment_tree_size: 0,
            ironwood_commitment_tree_size: 0,
        }),
        indexed_tip: None,
        upstream_tip: None,
        materialized_views: None,
    }
}

fn block_chunk(chain: &TestChain, epoch: u64, height: u32) -> wallet::CompactBlocksInRangeChunk {
    wallet::CompactBlocksInRangeChunk {
        body: Some(wallet::compact_blocks_in_range_chunk::Body::Item(
            wallet::CompactBlock {
                height,
                block_hash: chain.hash(height, epoch),
                previous_block_hash: chain.hash(height.saturating_sub(1), epoch),
                time: height,
                transactions: Vec::new(),
                chain_metadata: Some(wallet::CompactChainMetadata::default()),
            },
        )),
    }
}

impl NamedService for RangeEndpoint {
    const NAME: &'static str = wallet::wallet_query_server::SERVICE_NAME;
}

impl Service<http::Request<Body>> for RangeEndpoint {
    type Response = http::Response<Body>;
    type Error = Infallible;
    type Future = BoxFuture<Self::Response, Self::Error>;

    fn poll_ready(&mut self, _: &mut Context<'_>) -> Poll<std::result::Result<(), Self::Error>> {
        Poll::Ready(Ok(()))
    }

    fn call(&mut self, request: http::Request<Body>) -> Self::Future {
        let endpoint = self.clone();
        Box::pin(async move {
            let path = request.uri().path().to_owned();
            Ok(match path.as_str() {
                "/zinder.v1.wallet.WalletQuery/ServerInfo" => {
                    tonic::server::Grpc::new(tonic_prost::ProstCodec::default())
                        .unary(endpoint.revision(), request)
                        .await
                }
                "/zinder.v1.wallet.WalletQuery/VisibleTipBlock" => {
                    tonic::server::Grpc::new(tonic_prost::ProstCodec::default())
                        .unary(VisibleTip(endpoint.chain), request)
                        .await
                }
                "/zinder.v1.wallet.WalletQuery/BlockIdBySelector" => {
                    tonic::server::Grpc::new(tonic_prost::ProstCodec::default())
                        .unary(BlockIdentity(endpoint.chain), request)
                        .await
                }
                "/zinder.v1.wallet.WalletQuery/SettledTipBlock" => {
                    tonic::server::Grpc::new(tonic_prost::ProstCodec::default())
                        .unary(SettledTip(endpoint.chain), request)
                        .await
                }
                _ => {
                    tonic::server::Grpc::new(tonic_prost::ProstCodec::default())
                        .server_streaming(endpoint, request)
                        .await
                }
            })
        })
    }
}

struct VisibleTip(TestChain);

impl UnaryService<wallet::VisibleTipBlockRequest> for VisibleTip {
    type Response = wallet::VisibleTipBlockResponse;
    type Future = Ready<std::result::Result<Response<Self::Response>, Status>>;

    fn call(&mut self, _: Request<wallet::VisibleTipBlockRequest>) -> Self::Future {
        let epoch = self.0.epoch();
        ready(Ok(Response::new(wallet::VisibleTipBlockResponse {
            chain_view: Some(chain_view(&self.0, epoch)),
            visible_tip_block: Some(wallet::BlockId {
                height: VISIBLE_TIP,
                block_hash: self.0.hash(VISIBLE_TIP, epoch),
            }),
        })))
    }
}

struct SettledTip(TestChain);

impl UnaryService<wallet::SettledTipBlockRequest> for SettledTip {
    type Response = wallet::SettledTipBlockResponse;
    type Future = Ready<std::result::Result<Response<Self::Response>, Status>>;

    fn call(&mut self, request: Request<wallet::SettledTipBlockRequest>) -> Self::Future {
        ready(
            self.0
                .check_pin(request.into_inner().at_epoch_id)
                .map(|epoch| {
                    Response::new(wallet::SettledTipBlockResponse {
                        chain_view: Some(chain_view(&self.0, epoch)),
                        settled_tip_block: Some(wallet::BlockId {
                            height: SETTLED_TIP,
                            block_hash: self.0.hash(SETTLED_TIP, epoch),
                        }),
                    })
                }),
        )
    }
}

struct BlockIdentity(TestChain);

impl UnaryService<wallet::BlockSelectorRequest> for BlockIdentity {
    type Response = wallet::BlockIdResponse;
    type Future = Ready<std::result::Result<Response<Self::Response>, Status>>;

    fn call(&mut self, request: Request<wallet::BlockSelectorRequest>) -> Self::Future {
        let request = request.into_inner();
        let Some(wallet::block_selector::Selector::Height(height)) =
            request.selector.and_then(|selector| selector.selector)
        else {
            return ready(Err(Status::invalid_argument("expected a height selector")));
        };
        ready(self.0.check_pin(request.at_epoch_id).map(|epoch| {
            Response::new(wallet::BlockIdResponse {
                chain_view: Some(chain_view(&self.0, epoch)),
                block_id: Some(wallet::BlockId {
                    height,
                    block_hash: self.0.hash(height, epoch),
                }),
            })
        }))
    }
}

type RangeChunks = futures_util::stream::Iter<
    std::vec::IntoIter<std::result::Result<wallet::CompactBlocksInRangeChunk, Status>>,
>;

impl ServerStreamingService<wallet::CompactBlocksInRangeRequest> for RangeEndpoint {
    type Response = wallet::CompactBlocksInRangeChunk;
    type ResponseStream = RangeChunks;
    type Future = Ready<std::result::Result<Response<Self::ResponseStream>, Status>>;

    fn call(&mut self, request: Request<wallet::CompactBlocksInRangeRequest>) -> Self::Future {
        let request = request.into_inner();
        let (start, end) = (request.start_height, request.end_height);
        let _ = self.requests.send((start, end, request.at_epoch_id));
        if !self.wide && start.abs_diff(end) >= BOUNDED_RANGE_MAX_BLOCKS.get() {
            return ready(Err(Status::invalid_argument("block range too large")));
        }
        let epoch = match self.chain.check_pin(request.at_epoch_id) {
            Ok(epoch) => epoch,
            Err(status) => return ready(Err(status)),
        };
        if self.failing_start == Some(start) {
            return ready(Err(zinder_proto::status_for_reason(
                zinder_proto::v1::ops::ErrorReason::ChainEpochPinUnavailable,
                "the pinned epoch is no longer retained",
            )));
        }
        let retirement = self
            .chain
            .retire_after
            .filter(|height| epoch == EPOCH_ID && (start..end).contains(height));
        let heights: Vec<u32> = if start <= end {
            (start..=retirement.unwrap_or(end)).collect()
        } else {
            (end..=start).rev().collect()
        };
        let header = wallet::CompactBlocksInRangeChunk {
            body: Some(wallet::compact_blocks_in_range_chunk::Body::Header(
                chain_view(&self.chain, epoch),
            )),
        };
        let mut chunks = std::iter::once(header)
            .chain(
                heights
                    .into_iter()
                    .map(|height| block_chunk(&self.chain, epoch, height)),
            )
            .map(Ok)
            .collect::<Vec<_>>();
        if retirement.is_some() {
            self.chain.publish();
            let error = if self.wide {
                let final_block = match self.chain.block_id(SETTLED_TIP, epoch) {
                    Ok(final_block) => final_block,
                    Err(error) => return ready(Err(Status::internal(error.to_string()))),
                };
                zinder_proto::status_with_reason_and_metadata(
                    zinder_proto::v1::ops::ErrorReason::ChainEpochPinUnavailable,
                    "the next tail block changed",
                    tonic_types::ErrorDetails::new(),
                    zinder_proto::wire::encode_compact_range_final_block(final_block),
                )
            } else {
                expired_pin()
            };
            chunks.push(Err(error));
        }
        ready(Ok(Response::new(futures_util::stream::iter(chunks))))
    }
}

fn recorded(requests: &mut mpsc::UnboundedReceiver<RecordedRange>) -> Vec<RecordedRange> {
    std::iter::from_fn(|| requests.try_recv().ok()).collect()
}

fn heights(blocks: &[zinder_core::CompactBlockArtifact]) -> Vec<u32> {
    blocks.iter().map(|block| block.height().value()).collect()
}

/// An endpoint that advertises wide ranges receives the whole range as one
/// call.
#[tokio::test]
async fn a_wide_range_is_one_call_on_an_endpoint_that_serves_wide_ranges() -> Result<()> {
    let (index, mut requests) = RangeEndpoint::spawn(true, None).await?;
    let range = BlockHeightRange::inclusive(BlockHeight::new(1), BlockHeight::new(RANGE_END));

    let blocks: Vec<_> = index
        .compact_blocks_in_range(range, Some(ChainEpochId::new(EPOCH_ID)))
        .await?
        .try_collect()
        .await?;

    assert_eq!(heights(&blocks), (1..=RANGE_END).collect::<Vec<_>>());
    assert_eq!(recorded(&mut requests), [(1, RANGE_END, Some(EPOCH_ID))]);
    Ok(())
}

/// An endpoint without wide ranges receives bounded requests at one epoch.
///
/// The requests are consecutive, at most the bounded width, and in the
/// scan's order. Each is pinned to the scan's epoch, or for an unpinned scan
/// to the current epoch.
#[tokio::test]
async fn a_bounded_endpoint_receives_bounded_requests_at_one_epoch() -> Result<()> {
    let (index, mut requests) = RangeEndpoint::spawn(false, None).await?;

    let ascending: Vec<_> = index
        .compact_blocks_in_range(
            BlockHeightRange::inclusive(BlockHeight::new(1), BlockHeight::new(RANGE_END)),
            None,
        )
        .await?
        .try_collect()
        .await?;
    assert_eq!(heights(&ascending), (1..=RANGE_END).collect::<Vec<_>>());
    assert_eq!(
        recorded(&mut requests),
        [
            (1, 1_000, Some(EPOCH_ID)),
            (1_001, 2_000, Some(EPOCH_ID)),
            (2_001, RANGE_END, Some(EPOCH_ID)),
        ]
    );

    let mut descending = CompactRangeQuery::new(BlockHeight::new(RANGE_END), BlockHeight::new(1));
    descending.at_epoch_id = Some(ChainEpochId::new(EPOCH_ID));
    let descending: Vec<_> = index
        .scan_compact_blocks(descending)
        .await?
        .try_collect()
        .await?;
    assert_eq!(
        heights(&descending),
        (1..=RANGE_END).rev().collect::<Vec<_>>()
    );
    assert_eq!(
        recorded(&mut requests),
        [
            (RANGE_END, 1_501, Some(EPOCH_ID)),
            (1_500, 501, Some(EPOCH_ID)),
            (500, 1, Some(EPOCH_ID)),
        ]
    );
    Ok(())
}

/// A bounded request that fails ends the stream once, after the blocks of
/// the requests before it, and no later request is made.
///
/// A later request refused because the pinned epoch left retention names
/// that epoch's settled tip as the final block, as a changed tail does.
#[tokio::test]
async fn a_failed_bounded_request_ends_the_range_once() -> Result<()> {
    let (index, mut requests) = RangeEndpoint::spawn(false, Some(1_001)).await?;
    let mut blocks = index
        .compact_blocks_in_range(
            BlockHeightRange::inclusive(BlockHeight::new(1), BlockHeight::new(RANGE_END)),
            Some(ChainEpochId::new(EPOCH_ID)),
        )
        .await?;

    let mut delivered = Vec::new();
    let failure = loop {
        match futures_util::StreamExt::next(&mut blocks)
            .await
            .ok_or_eyre("the range ended without its failure")?
        {
            Ok(block) => delivered.push(block.height().value()),
            Err(error) => break error,
        }
    };
    assert!(futures_util::StreamExt::next(&mut blocks).await.is_none());
    assert_eq!(delivered, (1..=1_000).collect::<Vec<_>>());
    let settled_tip = zinder_client::BlockId::new(
        BlockHeight::new(VISIBLE_TIP - 10),
        zinder_core::wire::decode_rpc_block_hash_hex(
            &TestChain::default().hash(SETTLED_TIP, EPOCH_ID),
        )?,
    );
    assert!(
        matches!(failure, zinder_client::IndexerError::CompactRangeTailChanged { final_block } if final_block == settled_tip),
        "unexpected failure {failure:?}"
    );
    assert_eq!(
        recorded(&mut requests),
        [(1, 1_000, Some(EPOCH_ID)), (1_001, 2_000, Some(EPOCH_ID))]
    );
    Ok(())
}

#[tokio::test]
async fn compact_block_sync_resumes_after_the_last_applied_block() -> Result<()> {
    let (index, mut requests) = RangeEndpoint::spawn(true, None).await?;
    let range = BlockHeightRange::inclusive(BlockHeight::new(1), BlockHeight::new(RANGE_END));
    let stop = 1_337;
    let applied: Vec<SyncedCompactBlock> = index
        .sync_compact_blocks(range, None)
        .take(stop)
        .try_collect()
        .await?;
    let checkpoint = applied.last().ok_or_eyre("no applied blocks")?.checkpoint;

    let resumed: Vec<_> = index
        .sync_compact_blocks(range, Some(checkpoint))
        .try_collect()
        .await?;

    assert_eq!(checkpoint.block.height.value(), 1_337);
    assert!(
        applied
            .iter()
            .chain(&resumed)
            .map(|block| block.block.height().value())
            .eq(1..=RANGE_END)
    );
    assert_eq!(
        recorded(&mut requests),
        [
            (1, RANGE_END, Some(EPOCH_ID)),
            (1_338, RANGE_END, Some(EPOCH_ID))
        ]
    );
    assert_eq!(index.server_info().await?.compact_block_range_limit(), None);
    Ok(())
}

#[tokio::test]
async fn compact_block_sync_refreshes_an_expired_pin_below_the_final_block() -> Result<()> {
    let chain = TestChain {
        retire_after: Some(1_337),
        fork_start: Some(SETTLED_TIP + 2),
        ..TestChain::default()
    };
    let (index, mut requests) = RangeEndpoint::spawn_with_chain(false, None, chain.clone()).await?;
    let range = BlockHeightRange::inclusive(BlockHeight::new(1), BlockHeight::new(VISIBLE_TIP));
    let applied: Vec<_> = index.sync_compact_blocks(range, None).try_collect().await?;

    assert!(
        applied
            .iter()
            .map(|block| block.block.height().value())
            .eq(1..=VISIBLE_TIP)
    );
    assert_chain(&chain, &applied, 1)?;
    assert_eq!(applied[1_336].chain_epoch.id.value(), EPOCH_ID);
    assert_eq!(applied[1_337].chain_epoch.id.value(), EPOCH_ID + 1);
    assert_eq!(
        recorded(&mut requests),
        [
            (1, 1_000, Some(EPOCH_ID)),
            (1_001, 2_000, Some(EPOCH_ID)),
            (1_338, 2_337, Some(EPOCH_ID + 1)),
            (2_338, VISIBLE_TIP, Some(EPOCH_ID + 1))
        ],
    );
    assert_eq!(
        index.server_info().await?.compact_block_range_limit(),
        Some(BOUNDED_RANGE_MAX_BLOCKS)
    );
    Ok(())
}

fn assert_chain(chain: &TestChain, blocks: &[SyncedCompactBlock], start: u32) -> Result<()> {
    for (height, synced) in (start..).zip(blocks) {
        let canonical = chain.block_id(height, EPOCH_ID + 1)?;
        assert_eq!(synced.checkpoint.block, canonical);
    }
    Ok(())
}

#[tokio::test]
async fn compact_block_sync_rewinds_above_the_reported_final_block() -> Result<()> {
    assert_final_block_rewind(SETTLED_TIP + 2).await?;
    // The last applied block can still be canonical while above the final block.
    assert_final_block_rewind(SETTLED_TIP + 5).await
}

async fn assert_final_block_rewind(fork_start: u32) -> Result<()> {
    let chain = TestChain {
        fork_start: Some(fork_start),
        retire_after: Some(SETTLED_TIP + 4),
        ..TestChain::default()
    };
    let (index, mut requests) = RangeEndpoint::spawn_with_chain(true, None, chain.clone()).await?;
    let first = SETTLED_TIP - 1;
    let range = BlockHeightRange::inclusive(BlockHeight::new(first), BlockHeight::new(VISIBLE_TIP));
    let mut sync = index.sync_compact_blocks(range, None);
    let mut applied = Vec::new();
    let rewind = loop {
        match sync
            .next()
            .await
            .ok_or_eyre("range ended before its rewind")?
        {
            Ok(block) => applied.push(block),
            Err(error) => break error,
        }
    };
    let checkpoint = applied.last().ok_or_eyre("no blocks applied")?.checkpoint;
    let final_block = chain.block_id(SETTLED_TIP, EPOCH_ID)?;
    assert_eq!(checkpoint.block.height.value(), SETTLED_TIP + 4);
    assert!(matches!(
        rewind,
        IndexerError::CompactBlockSyncRewindRequired { last_applied, rewind_to: Some(rewind_to) }
            if last_applied == checkpoint.block && rewind_to == final_block
    ));
    assert!(sync.next().await.is_none());
    assert_eq!(
        recorded(&mut requests),
        [(first, VISIBLE_TIP, Some(EPOCH_ID))]
    );

    let mut interrupted = index.sync_compact_blocks(range, Some(checkpoint));
    assert!(matches!(
        interrupted.next().await,
        Some(Err(IndexerError::CompactBlockSyncRewindRequired { rewind_to: Some(rewind_to), .. }))
            if rewind_to == final_block
    ));
    assert_eq!(recorded(&mut requests), Vec::<RecordedRange>::new());

    applied.retain(|block| block.block.height() <= final_block.height);
    let rewind_checkpoint = applied.last().ok_or_eyre("no final checkpoint")?.checkpoint;
    let replacement: Vec<_> = index
        .sync_compact_blocks(range, Some(rewind_checkpoint))
        .try_collect()
        .await?;
    applied.extend(replacement);
    assert_eq!(applied.len(), usize::try_from(VISIBLE_TIP - first + 1)?);
    assert_chain(&chain, &applied, first)?;
    assert_eq!(
        recorded(&mut requests),
        [(SETTLED_TIP + 1, VISIBLE_TIP, Some(EPOCH_ID + 1))]
    );
    Ok(())
}

#[tokio::test]
async fn compact_block_sync_skips_empty_and_already_applied_ranges() -> Result<()> {
    let (index, mut requests) = RangeEndpoint::spawn(true, None).await?;
    let height = BlockHeight::new(SETTLED_TIP);
    let empty = BlockHeightRange::inclusive(height, BlockHeight::new(1));
    assert!(
        index
            .sync_compact_blocks(empty, None)
            .next()
            .await
            .is_none()
    );

    let range = BlockHeightRange::inclusive(height, height);
    let synced = index
        .sync_compact_blocks(range, None)
        .try_next()
        .await?
        .ok_or_eyre("tip missing")?;
    assert_eq!(
        recorded(&mut requests),
        [(SETTLED_TIP, SETTLED_TIP, Some(EPOCH_ID))]
    );
    assert!(
        index
            .sync_compact_blocks(range, Some(synced.checkpoint))
            .next()
            .await
            .is_none()
    );
    assert_eq!(recorded(&mut requests), Vec::<RecordedRange>::new());
    Ok(())
}
