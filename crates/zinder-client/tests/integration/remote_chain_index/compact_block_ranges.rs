//! Compact-block range requests against endpoints with and without wide
//! compact ranges.

use std::{
    convert::Infallible,
    future::{Ready, ready},
    pin::Pin,
    sync::{
        Arc,
        atomic::{AtomicU64, Ordering},
    },
    task::{Context, Poll},
};

use eyre::{OptionExt as _, Result};
use futures_util::{StreamExt as _, TryStreamExt as _};
use http_body::Frame;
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
    BOUNDED_RANGE_MAX_BLOCKS, BlockHeight, BlockHeightRange, ChainEpochPin, ChainIndex,
    CompactBlockSyncCheckpoint, CompactRangeQuery, IndexerError, Network, RemoteChainIndex,
    RemoteOpenOptions, RetryPolicy, SyncedCompactBlock,
};
use zinder_proto::{
    capabilities::{
        WALLET_READ_COMPACT_BLOCK_RANGE_V2, WALLET_READ_COMPACT_BLOCK_RANGE_V3,
        WALLET_READ_VISIBLE_TIP_PIN_V1, WALLET_READ_WIDE_COMPACT_BLOCK_RANGE_V1,
    },
    v1::wallet,
};

use super::WalletRevision;

const EPOCH_ID: u64 = 7;
const VISIBLE_TIP: u32 = 3_000;
const RANGE_END: u32 = 2_500;
const SETTLED_TIP: u32 = VISIBLE_TIP - 10;

#[derive(Clone, Copy)]
struct TestTips {
    visible: u32,
    settled: u32,
}

impl Default for TestTips {
    fn default() -> Self {
        Self {
            visible: VISIBLE_TIP,
            settled: SETTLED_TIP,
        }
    }
}

#[derive(Clone, Default)]
struct TestChain {
    publications: Arc<AtomicU64>,
    retire_after: Option<u32>,
    tail_error_at_start: Option<u32>,
    disconnect_at_start: Option<u32>,
    fork_start: Option<u32>,
    opening: TestTips,
    after: TestTips,
    omit_trailers: bool,
    wrong_cutoff: bool,
    wrong_parent_at: Option<u32>,
}

impl TestChain {
    fn epoch(&self) -> u64 {
        EPOCH_ID + self.publications.load(Ordering::Relaxed)
    }

    fn publish(&self) {
        self.publications.fetch_add(1, Ordering::Relaxed);
    }

    fn tips(&self, epoch: u64) -> TestTips {
        if epoch == EPOCH_ID {
            self.opening
        } else {
            self.after
        }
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

    fn tail_changed(&self, epoch: u64) -> Status {
        let hash = if self.wrong_cutoff {
            "ff".repeat(32)
        } else {
            self.hash(SETTLED_TIP, epoch)
        };
        zinder_proto::status_with_reason_and_metadata(
            zinder_proto::v1::ops::ErrorReason::ChainEpochPinUnavailable,
            "the next tail block changed",
            tonic_types::ErrorDetails::new(),
            [
                ("settled_tip_height".to_owned(), SETTLED_TIP.to_string()),
                ("settled_tip_hash".to_owned(), hash),
            ],
        )
    }

    /// Returns the epoch whose visible tip `tip` names, preferring the
    /// current one, or `u64::MAX` for a tip no epoch has.
    fn pinned_epoch(&self, tip: &wallet::BlockTip) -> u64 {
        [self.epoch(), EPOCH_ID]
            .into_iter()
            .find(|&epoch| {
                let visible = self.tips(epoch).visible;
                tip.height == visible && tip.hash == self.hash(visible, epoch)
            })
            .unwrap_or(u64::MAX)
    }

    fn check_pin(
        &self,
        at_visible_tip: Option<&wallet::BlockTip>,
    ) -> std::result::Result<u64, Status> {
        let epoch = self.epoch();
        if at_visible_tip.is_some_and(|tip| self.pinned_epoch(tip) != epoch) {
            return Err(expired_pin());
        }
        Ok(epoch)
    }
}

/// Pin of the endpoint's opening epoch.
fn opening_pin() -> Result<ChainEpochPin> {
    let chain = TestChain::default();
    let tip = chain.block_id(VISIBLE_TIP, EPOCH_ID)?;
    Ok(ChainEpochPin::new(tip.height, tip.hash))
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
    failure: Option<(u32, CallFailure)>,
    requests: mpsc::UnboundedSender<RecordedRange>,
}

/// How the endpoint fails the call that starts at a chosen height.
#[derive(Clone, Copy, Debug)]
enum CallFailure {
    /// Sends the header and first block on the opening epoch, then ends the
    /// stream with a raw status and optional pushback header.
    FailsAfterFirstBlock(tonic::Code, Option<&'static str>),
    /// Sends the header and first block on the opening epoch, then ends the
    /// stream with a typed Zinder reason.
    FailsAfterFirstBlockReason(zinder_proto::v1::ops::ErrorReason),
    /// Opens the call, then drops it before its header.
    DropsBeforeHeader,
    /// Drops the call after its header, before the first block.
    DropsAfterHeader,
    /// Sends a header for the pinned epoch with the settled tip at this
    /// height, as a reader with another reorg window reports it.
    ReportsSettledTip(u32),
    /// Sends a header for the pinned epoch with another block at the settled
    /// tip's height.
    ContradictsSettledTip,
    /// Sends a matching header, a block from another fork at the call's
    /// first height, and then that height again.
    RepeatsWrongForkBlock,
    /// Sends a matching header and the requested blocks, but ends the call
    /// with a block from another fork whose parent is the canonical block
    /// before it.
    EndsOnWrongForkBlock,
}

impl RangeEndpoint {
    async fn spawn(
        wide: bool,
        failure: Option<(u32, CallFailure)>,
    ) -> Result<(RemoteChainIndex, mpsc::UnboundedReceiver<RecordedRange>)> {
        Self::spawn_with_chain(wide, failure, TestChain::default()).await
    }

    async fn spawn_with_chain(
        wide: bool,
        failure: Option<(u32, CallFailure)>,
        chain: TestChain,
    ) -> Result<(RemoteChainIndex, mpsc::UnboundedReceiver<RecordedRange>)> {
        let (endpoint, recorded) = Self::serve(wide, failure, chain).await?;
        Ok((connect(endpoint, Network::ZcashRegtest)?, recorded))
    }

    /// Starts the endpoint and returns its address, so a test can open a
    /// new index against it as a restarted process would.
    async fn serve(
        wide: bool,
        failure: Option<(u32, CallFailure)>,
        chain: TestChain,
    ) -> Result<(String, mpsc::UnboundedReceiver<RecordedRange>)> {
        let listener = TcpListener::bind("127.0.0.1:0").await?;
        let endpoint = format!("http://{}", listener.local_addr()?);
        let (requests, recorded) = mpsc::unbounded_channel();
        let service = Self {
            wide,
            chain,
            failure,
            requests,
        };
        tokio::spawn(
            Server::builder()
                .add_service(service)
                .serve_with_incoming(TcpListenerStream::new(listener)),
        );
        Ok((endpoint, recorded))
    }

    fn revision(&self) -> WalletRevision {
        if self.wide {
            WalletRevision::WithCapabilities(
                zinder_proto::CONTRACT_REVISION,
                &[
                    WALLET_READ_COMPACT_BLOCK_RANGE_V2,
                    WALLET_READ_COMPACT_BLOCK_RANGE_V3,
                    WALLET_READ_VISIBLE_TIP_PIN_V1,
                    WALLET_READ_WIDE_COMPACT_BLOCK_RANGE_V1,
                ],
            )
        } else {
            WalletRevision::WithCapabilities(
                zinder_proto::CONTRACT_REVISION,
                &[
                    WALLET_READ_COMPACT_BLOCK_RANGE_V2,
                    WALLET_READ_COMPACT_BLOCK_RANGE_V3,
                    WALLET_READ_VISIBLE_TIP_PIN_V1,
                ],
            )
        }
    }
}

fn connect(endpoint: String, network: Network) -> Result<RemoteChainIndex> {
    Ok(RemoteChainIndex::connect(RemoteOpenOptions {
        endpoint,
        network,
    })?)
}

fn chain_view(chain: &TestChain, epoch: u64) -> wallet::ChainView {
    chain_view_reporting(chain, epoch, chain.tips(epoch))
}

/// Header of `epoch` reporting a settled tip at `settled`, with another
/// block there when `contradicts`.
fn settled_tip_view(
    chain: &TestChain,
    epoch: u64,
    settled: u32,
    contradicts: bool,
) -> wallet::ChainView {
    let tips = TestTips {
        settled,
        ..chain.tips(epoch)
    };
    let mut header = chain_view_reporting(chain, epoch, tips);
    if contradicts
        && let Some(settled_tip) = header
            .chain_epoch
            .as_mut()
            .and_then(|chain_epoch| chain_epoch.settled_tip.as_mut())
    {
        settled_tip.hash = "ee".repeat(32);
    }
    header
}

fn chain_view_reporting(chain: &TestChain, epoch: u64, tips: TestTips) -> wallet::ChainView {
    wallet::ChainView {
        chain_epoch: Some(wallet::ChainEpoch {
            chain_epoch_id: epoch,
            network_name: zinder_core::wire::encode_zinder_native_chain_name(Network::ZcashRegtest)
                .to_owned(),
            artifact_schema_version: 1,
            created_at_millis: 1_774_670_400_000,
            visible_tip: Some(wallet::BlockTip {
                height: tips.visible,
                hash: chain.hash(tips.visible, epoch),
            }),
            settled_tip: Some(wallet::BlockTip {
                height: tips.settled,
                hash: chain.hash(tips.settled, epoch),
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

fn wrong_fork_hash(height: u32) -> String {
    format!("{:064x}", (1_u64 << 40) + u64::from(height))
}

/// A block at `height` from a fork other than the endpoint's chain.
fn wrong_fork_chunk(
    chain: &TestChain,
    epoch: u64,
    height: u32,
) -> wallet::CompactBlocksInRangeChunk {
    let mut chunk = block_chunk(chain, epoch, height);
    if let Some(wallet::compact_blocks_in_range_chunk::Body::Item(block)) = &mut chunk.body {
        block.block_hash = wrong_fork_hash(height);
    }
    chunk
}

fn block_chunk(chain: &TestChain, epoch: u64, height: u32) -> wallet::CompactBlocksInRangeChunk {
    wallet::CompactBlocksInRangeChunk {
        body: Some(wallet::compact_blocks_in_range_chunk::Body::Item(
            wallet::CompactBlock {
                height,
                block_hash: chain.hash(height, epoch),
                previous_block_hash: if chain.wrong_parent_at == Some(height) {
                    "ff".repeat(32)
                } else {
                    chain.hash(height.saturating_sub(1), epoch)
                },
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
                    let omit_trailers =
                        endpoint.chain.omit_trailers && endpoint.chain.epoch() == EPOCH_ID;
                    let response = tonic::server::Grpc::new(tonic_prost::ProstCodec::default())
                        .server_streaming(endpoint, request)
                        .await;
                    if omit_trailers {
                        response.map(|body| Body::new(WithoutTrailers(body)))
                    } else {
                        response
                    }
                }
            })
        })
    }
}

struct WithoutTrailers(Body);

impl http_body::Body for WithoutTrailers {
    type Data = tonic::codegen::Bytes;
    type Error = Status;

    fn poll_frame(
        mut self: Pin<&mut Self>,
        context: &mut Context<'_>,
    ) -> Poll<Option<std::result::Result<Frame<Self::Data>, Self::Error>>> {
        match Pin::new(&mut self.0).poll_frame(context) {
            Poll::Ready(Some(Ok(frame))) if frame.is_trailers() => Poll::Ready(None),
            other @ (Poll::Ready(_) | Poll::Pending) => other,
        }
    }
}

struct VisibleTip(TestChain);

impl UnaryService<wallet::VisibleTipBlockRequest> for VisibleTip {
    type Response = wallet::VisibleTipBlockResponse;
    type Future = Ready<std::result::Result<Response<Self::Response>, Status>>;

    fn call(&mut self, _: Request<wallet::VisibleTipBlockRequest>) -> Self::Future {
        let epoch = self.0.epoch();
        let tip = self.0.tips(epoch).visible;
        ready(Ok(Response::new(wallet::VisibleTipBlockResponse {
            chain_view: Some(chain_view(&self.0, epoch)),
            visible_tip_block: Some(wallet::BlockId {
                height: tip,
                block_hash: self.0.hash(tip, epoch),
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
                .check_pin(request.into_inner().at_visible_tip.as_ref())
                .map(|epoch| {
                    let tip = self.0.tips(epoch).settled;
                    Response::new(wallet::SettledTipBlockResponse {
                        chain_view: Some(chain_view(&self.0, epoch)),
                        settled_tip_block: Some(wallet::BlockId {
                            height: tip,
                            block_hash: self.0.hash(tip, epoch),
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
        ready(
            self.0
                .check_pin(request.at_visible_tip.as_ref())
                .map(|epoch| {
                    Response::new(wallet::BlockIdResponse {
                        chain_view: Some(chain_view(&self.0, epoch)),
                        block_id: Some(wallet::BlockId {
                            height,
                            block_hash: self.0.hash(height, epoch),
                        }),
                    })
                }),
        )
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
        let pin = request.at_visible_tip.as_ref();
        let pinned = pin.map(|tip| self.chain.pinned_epoch(tip));
        let _ = self.requests.send((start, end, pinned));
        if !self.wide && start.abs_diff(end) >= BOUNDED_RANGE_MAX_BLOCKS.get() {
            return ready(Err(Status::invalid_argument("block range too large")));
        }
        let epoch = match self.chain.check_pin(pin) {
            Ok(epoch) => epoch,
            Err(status) => return ready(Err(status)),
        };
        if epoch == EPOCH_ID && self.chain.disconnect_at_start == Some(start) {
            self.chain.publish();
            return ready(Ok(Response::new(futures_util::stream::iter(Vec::new()))));
        }
        if epoch == EPOCH_ID && self.chain.tail_error_at_start == Some(start) {
            self.chain.publish();
            return ready(Err(self.chain.tail_changed(epoch)));
        }
        let failure = self
            .failure
            .and_then(|(height, failure)| (height == start).then_some(failure));
        let header_view = match failure {
            Some(CallFailure::FailsAfterFirstBlock(code, pushback)) if epoch == EPOCH_ID => {
                self.chain.publish();
                let first = block_chunk(&self.chain, epoch, start);
                return ready(Ok(Response::new(self.special_call(
                    epoch,
                    [Ok(first), Err(opening_status(code, pushback))],
                ))));
            }
            Some(CallFailure::FailsAfterFirstBlockReason(reason)) if epoch == EPOCH_ID => {
                self.chain.publish();
                let first = block_chunk(&self.chain, epoch, start);
                return ready(Ok(Response::new(self.special_call(
                    epoch,
                    [
                        Ok(first),
                        Err(zinder_proto::status_for_reason(
                            reason,
                            "range stream failed",
                        )),
                    ],
                ))));
            }
            Some(CallFailure::DropsBeforeHeader) => {
                let dropped = vec![Err(Status::unavailable("connection reset by peer"))];
                return ready(Ok(Response::new(futures_util::stream::iter(dropped))));
            }
            Some(CallFailure::ReportsSettledTip(settled)) => {
                settled_tip_view(&self.chain, epoch, settled, false)
            }
            Some(CallFailure::ContradictsSettledTip) => {
                settled_tip_view(&self.chain, epoch, SETTLED_TIP, true)
            }
            Some(CallFailure::RepeatsWrongForkBlock) => {
                let block = wrong_fork_chunk(&self.chain, epoch, start);
                return ready(Ok(Response::new(
                    self.special_call(epoch, [Ok(block.clone()), Ok(block)]),
                )));
            }
            Some(CallFailure::DropsAfterHeader) => {
                return ready(Ok(Response::new(self.special_call(
                    epoch,
                    [Err(Status::unavailable("connection reset after header"))],
                ))));
            }
            None
            | Some(
                CallFailure::FailsAfterFirstBlock(..)
                | CallFailure::FailsAfterFirstBlockReason(_)
                | CallFailure::EndsOnWrongForkBlock,
            ) => chain_view(&self.chain, epoch),
        };
        ready(Ok(Response::new(self.chunks(
            (start, end),
            epoch,
            header_view,
        ))))
    }
}

fn opening_status(code: tonic::Code, pushback: Option<&str>) -> Status {
    let mut status = Status::new(code, "bounded request refused");
    if let Some(pushback) = pushback {
        let Ok(header) = pushback.parse() else {
            return Status::internal("invalid fixture pushback");
        };
        status
            .metadata_mut()
            .insert("grpc-retry-pushback-ms", header);
    }
    status
}

impl RangeEndpoint {
    fn special_call(
        &self,
        epoch: u64,
        after_header: impl IntoIterator<
            Item = std::result::Result<wallet::CompactBlocksInRangeChunk, Status>,
        >,
    ) -> RangeChunks {
        let view = chain_view(&self.chain, epoch);
        let header = wallet::CompactBlocksInRangeChunk {
            body: Some(wallet::compact_blocks_in_range_chunk::Body::Header(view)),
        };
        futures_util::stream::iter(
            std::iter::once(Ok(header))
                .chain(after_header)
                .collect::<Vec<_>>(),
        )
    }

    fn chunks(
        &self,
        (start, end): (u32, u32),
        epoch: u64,
        header_view: wallet::ChainView,
    ) -> RangeChunks {
        let retirement = self
            .chain
            .retire_after
            .filter(|height| epoch == EPOCH_ID && (start..=end).contains(height));
        let wrong_fork_end = matches!(
            self.failure,
            Some((height, CallFailure::EndsOnWrongForkBlock)) if height == start
        )
        .then_some(end);
        let heights: Vec<u32> = if start <= end {
            (start..=retirement.unwrap_or(end)).collect()
        } else {
            (end..=start).rev().collect()
        };
        let header = wallet::CompactBlocksInRangeChunk {
            body: Some(wallet::compact_blocks_in_range_chunk::Body::Header(
                header_view,
            )),
        };
        let mut chunks = std::iter::once(header)
            .chain(heights.into_iter().map(|height| {
                if wrong_fork_end == Some(height) {
                    wrong_fork_chunk(&self.chain, epoch, height)
                } else {
                    block_chunk(&self.chain, epoch, height)
                }
            }))
            .map(Ok)
            .collect::<Vec<_>>();
        if retirement.is_some() {
            self.chain.publish();
        }
        if retirement.is_some_and(|height| height < end) {
            let error = if self.wide {
                self.chain.tail_changed(epoch)
            } else {
                expired_pin()
            };
            chunks.push(Err(error));
        }
        futures_util::stream::iter(chunks)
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
        .compact_blocks_in_range(range, Some(opening_pin()?))
        .await?
        .try_collect()
        .await?;

    assert_eq!(heights(&blocks), (1..=RANGE_END).collect::<Vec<_>>());
    assert_eq!(recorded(&mut requests), [(1, RANGE_END, Some(EPOCH_ID))]);
    Ok(())
}

/// An endpoint without wide ranges fails closed on ranges wider than the
/// bounded width rather than splitting them into multiple calls.
#[tokio::test]
async fn a_wide_range_fails_closed_when_endpoint_lacks_wide_capability() -> Result<()> {
    let (index, mut requests) = RangeEndpoint::spawn(false, None).await?;
    assert_eq!(
        index.server_info().await?.compact_block_range_limit(),
        Some(BOUNDED_RANGE_MAX_BLOCKS)
    );

    let wide = BlockHeightRange::inclusive(BlockHeight::new(1), BlockHeight::new(RANGE_END));
    assert!(matches!(
        index.compact_blocks_in_range(wide, None).await,
        Err(IndexerError::FailedPrecondition { .. })
    ));

    let descending = CompactRangeQuery::new(BlockHeight::new(RANGE_END), BlockHeight::new(1));
    assert!(matches!(
        index.scan_compact_blocks(descending).await,
        Err(IndexerError::FailedPrecondition { .. })
    ));

    assert!(matches!(
        index.sync_compact_blocks(wide, None).next().await,
        Some(Err(IndexerError::FailedPrecondition { .. }))
    ));

    assert_eq!(recorded(&mut requests), Vec::<RecordedRange>::new());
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
    let checkpoint = applied
        .last()
        .ok_or_eyre("no applied blocks")?
        .checkpoint
        .clone();

    let resumed: Vec<_> = index
        .sync_compact_blocks(range, Some(checkpoint.clone()))
        .try_collect()
        .await?;

    assert_eq!(checkpoint.block().height.value(), 1_337);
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

fn assert_chain(chain: &TestChain, blocks: &[SyncedCompactBlock], start: u32) -> Result<()> {
    for (height, synced) in (start..).zip(blocks) {
        let canonical = chain.block_id(height, EPOCH_ID + 1)?;
        assert_eq!(synced.checkpoint.block(), canonical);
    }
    Ok(())
}

#[tokio::test]
async fn compact_block_sync_rewinds_to_the_nearest_verified_saved_block() -> Result<()> {
    assert_tail_rewind(SETTLED_TIP + 2, SETTLED_TIP).await?;
    assert_tail_rewind(SETTLED_TIP + 4, SETTLED_TIP + 3).await
}

async fn assert_tail_rewind(fork_start: u32, expected_rewind: u32) -> Result<()> {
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
    assert_eq!(
        rewind.retry_policy(),
        zinder_client::RetryPolicy::RewindLocalState
    );
    let IndexerError::CompactBlockSyncRewindRequired {
        last_applied,
        rewind_to: Some(rewind_checkpoint),
    } = rewind
    else {
        eyre::bail!("expected a checkpoint to rewind to, got {rewind:?}");
    };
    assert_eq!(last_applied, chain.block_id(SETTLED_TIP + 4, EPOCH_ID)?);
    assert_eq!(
        rewind_checkpoint.block(),
        chain.block_id(expected_rewind, EPOCH_ID + 1)?
    );
    assert!(sync.next().await.is_none());
    assert_eq!(
        recorded(&mut requests),
        [(first, VISIBLE_TIP, Some(EPOCH_ID))]
    );

    applied.retain(|block| block.block.height() <= rewind_checkpoint.block().height);
    let replacement: Vec<_> = index
        .sync_compact_blocks(range, Some(*rewind_checkpoint))
        .try_collect()
        .await?;
    applied.extend(replacement);
    assert_eq!(applied.len(), usize::try_from(VISIBLE_TIP - first + 1)?);
    assert_chain(&chain, &applied, first)?;
    assert_eq!(
        recorded(&mut requests),
        [(expected_rewind + 1, VISIBLE_TIP, Some(EPOCH_ID + 1))]
    );
    Ok(())
}

#[tokio::test]
async fn compact_block_sync_keeps_canonical_tail_progress_after_a_pin_expires() -> Result<()> {
    for wide in [false, true] {
        let chain = TestChain {
            fork_start: wide.then_some(SETTLED_TIP + 5),
            retire_after: Some(SETTLED_TIP + 4),
            ..TestChain::default()
        };
        let (index, mut requests) =
            RangeEndpoint::spawn_with_chain(wide, None, chain.clone()).await?;
        let first = SETTLED_TIP + 1;
        let range =
            BlockHeightRange::inclusive(BlockHeight::new(first), BlockHeight::new(VISIBLE_TIP));
        let blocks: Vec<_> = index.sync_compact_blocks(range, None).try_collect().await?;
        assert_eq!(blocks.len(), usize::try_from(VISIBLE_TIP - first + 1)?);
        assert_chain(&chain, &blocks, first)?;
        assert_eq!(
            recorded(&mut requests),
            [
                (first, VISIBLE_TIP, Some(EPOCH_ID)),
                (SETTLED_TIP + 5, VISIBLE_TIP, Some(EPOCH_ID + 1)),
            ]
        );
    }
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

async fn last_checkpoint(
    index: &RemoteChainIndex,
    range: BlockHeightRange,
) -> Result<CompactBlockSyncCheckpoint> {
    let blocks: Vec<_> = index.sync_compact_blocks(range, None).try_collect().await?;
    Ok(blocks
        .last()
        .ok_or_eyre("range yielded no checkpoint")?
        .checkpoint
        .clone())
}

#[tokio::test]
async fn compact_block_sync_verifies_old_hashes_when_settlement_advances_across_a_fork()
-> Result<()> {
    let chain = TestChain {
        fork_start: Some(SETTLED_TIP + 2),
        after: TestTips {
            settled: SETTLED_TIP + 6,
            ..TestTips::default()
        },
        ..TestChain::default()
    };
    let (index, mut requests) = RangeEndpoint::spawn_with_chain(true, None, chain.clone()).await?;
    let range = BlockHeightRange::inclusive(
        BlockHeight::new(SETTLED_TIP),
        BlockHeight::new(SETTLED_TIP + 4),
    );
    let checkpoint = last_checkpoint(&index, range).await?;
    chain.publish();
    recorded(&mut requests);

    let next = index
        .sync_compact_blocks(range, Some(checkpoint.clone()))
        .next()
        .await;
    let old_final = chain.block_id(SETTLED_TIP, EPOCH_ID)?;
    assert!(matches!(
        next,
        Some(Err(IndexerError::CompactBlockSyncRewindRequired { last_applied, rewind_to: Some(rewind_to) }))
            if last_applied == checkpoint.block() && rewind_to.block() == old_final
    ));
    assert_eq!(recorded(&mut requests), Vec::<RecordedRange>::new());
    Ok(())
}

#[tokio::test]
async fn compact_block_sync_keeps_applied_progress_when_an_unread_anchor_changes() -> Result<()> {
    let chain = TestChain {
        fork_start: Some(SETTLED_TIP),
        after: TestTips {
            settled: SETTLED_TIP - 1,
            ..TestTips::default()
        },
        ..TestChain::default()
    };
    let (index, mut requests) = RangeEndpoint::spawn_with_chain(true, None, chain.clone()).await?;
    let height = BlockHeight::new(SETTLED_TIP - 2);
    let checkpoint = last_checkpoint(&index, BlockHeightRange::inclusive(height, height)).await?;
    chain.publish();
    recorded(&mut requests);
    assert_eq!(
        chain.block_id(height.value(), EPOCH_ID + 1)?,
        checkpoint.block()
    );

    let range = BlockHeightRange::inclusive(height, BlockHeight::new(SETTLED_TIP));
    let blocks: Vec<_> = index
        .sync_compact_blocks(range, Some(checkpoint.clone()))
        .try_collect()
        .await?;
    assert_chain(&chain, &blocks, SETTLED_TIP - 1)?;
    assert_eq!(
        recorded(&mut requests),
        [(SETTLED_TIP - 1, SETTLED_TIP, Some(EPOCH_ID + 1))]
    );
    Ok(())
}

#[tokio::test]
async fn compact_block_sync_checks_a_completed_checkpoint_on_the_next_sync() -> Result<()> {
    let chain = TestChain {
        fork_start: Some(SETTLED_TIP + 1),
        ..TestChain::default()
    };
    let (index, mut requests) = RangeEndpoint::spawn_with_chain(true, None, chain.clone()).await?;
    let range = BlockHeightRange::inclusive(
        BlockHeight::new(SETTLED_TIP),
        BlockHeight::new(SETTLED_TIP + 3),
    );
    let checkpoint = last_checkpoint(&index, range).await?;
    assert!(
        index
            .sync_compact_blocks(range, Some(checkpoint.clone()))
            .next()
            .await
            .is_none()
    );
    chain.publish();
    recorded(&mut requests);

    let next = index
        .sync_compact_blocks(range, Some(checkpoint.clone()))
        .next()
        .await;
    assert!(matches!(
        next,
        Some(Err(IndexerError::CompactBlockSyncRewindRequired { rewind_to: Some(rewind_to), .. }))
            if rewind_to.block() == chain.block_id(SETTLED_TIP, EPOCH_ID)?
    ));
    assert_eq!(recorded(&mut requests), Vec::<RecordedRange>::new());
    Ok(())
}

#[tokio::test]
async fn compact_block_sync_keeps_heights_above_a_shortened_tip_pending() -> Result<()> {
    let new_tip = SETTLED_TIP + 5;
    let chain = TestChain {
        retire_after: Some(SETTLED_TIP),
        fork_start: Some(SETTLED_TIP + 1),
        after: TestTips {
            visible: new_tip,
            ..TestTips::default()
        },
        ..TestChain::default()
    };
    let (index, mut requests) = RangeEndpoint::spawn_with_chain(true, None, chain).await?;
    let first = SETTLED_TIP - 1;
    let target = BlockHeight::new(VISIBLE_TIP);
    let range = BlockHeightRange::inclusive(BlockHeight::new(first), target);
    let mut sync = index.sync_compact_blocks(range, None);
    let mut applied = Vec::new();
    let pending = loop {
        match sync
            .next()
            .await
            .ok_or_eyre("shortened range reported completion")?
        {
            Ok(block) => applied.push(block.block.height().value()),
            Err(error) => break error,
        }
    };
    assert!(matches!(
        pending,
        IndexerError::CompactBlockSyncTargetNotVisible { target: requested, visible_tip }
            if requested == target && visible_tip.value() == new_tip
    ));
    assert_eq!(applied, (first..=new_tip).collect::<Vec<_>>());
    assert_eq!(
        recorded(&mut requests),
        [
            (first, VISIBLE_TIP, Some(EPOCH_ID)),
            (SETTLED_TIP + 1, new_tip, Some(EPOCH_ID + 1))
        ]
    );
    assert!(sync.next().await.is_none());
    Ok(())
}

#[tokio::test]
async fn compact_block_sync_verifies_the_branch_after_losing_trailers() -> Result<()> {
    assert_interrupted_tail_rewind(SETTLED_TIP + 3).await?;
    assert_interrupted_tail_rewind(SETTLED_TIP).await
}

async fn assert_interrupted_tail_rewind(fork_start: u32) -> Result<()> {
    let chain = TestChain {
        retire_after: Some(SETTLED_TIP + 4),
        fork_start: Some(fork_start),
        omit_trailers: true,
        after: TestTips {
            settled: SETTLED_TIP + 6,
            ..TestTips::default()
        },
        ..TestChain::default()
    };
    let (index, mut requests) = RangeEndpoint::spawn_with_chain(true, None, chain.clone()).await?;
    let first = SETTLED_TIP - 1;
    let range = BlockHeightRange::inclusive(BlockHeight::new(first), BlockHeight::new(VISIBLE_TIP));
    let mut sync = index.sync_compact_blocks(range, None);
    let mut applied = Vec::new();
    let interrupted = loop {
        match sync
            .next()
            .await
            .ok_or_eyre("stream completed without trailers")?
        {
            Ok(block) => applied.push(block),
            Err(error) => break error,
        }
    };
    let opening_cutoff = chain.block_id(SETTLED_TIP, EPOCH_ID)?;
    assert_eq!(
        recorded(&mut requests),
        [(first, VISIBLE_TIP, Some(EPOCH_ID))]
    );
    if fork_start == SETTLED_TIP {
        assert!(matches!(
            interrupted,
            IndexerError::CompactBlockSyncBasisChanged { protected, observed }
                if protected == opening_cutoff && observed == chain.block_id(SETTLED_TIP + 6, EPOCH_ID + 1)?
        ));
        return Ok(());
    }
    let IndexerError::CompactBlockSyncRewindRequired {
        last_applied,
        rewind_to: Some(rewind_to),
    } = interrupted
    else {
        eyre::bail!("expected a rewind checkpoint, got {interrupted:?}");
    };
    // The locator records the fork point above the opening cutoff, so the
    // rewind keeps the applied blocks below the fork.
    let fork_point = chain.block_id(fork_start - 1, EPOCH_ID + 1)?;
    assert!(fork_point.height > opening_cutoff.height);
    assert_eq!(last_applied, chain.block_id(SETTLED_TIP + 4, EPOCH_ID)?);
    assert_eq!(rewind_to.block(), fork_point);
    assert_eq!(
        rewind_to.settled_tip(),
        chain.block_id(SETTLED_TIP + 6, EPOCH_ID + 1)?
    );
    applied.retain(|block| block.block.height() <= fork_point.height);
    let resumed: Vec<_> = index
        .sync_compact_blocks(range, Some(*rewind_to))
        .try_collect()
        .await?;
    applied.extend(resumed);
    assert_eq!(applied.len(), usize::try_from(VISIBLE_TIP - first + 1)?);
    assert_chain(&chain, &applied, first)?;
    assert_eq!(
        recorded(&mut requests),
        [(fork_start, VISIBLE_TIP, Some(EPOCH_ID + 1))]
    );
    Ok(())
}

#[tokio::test]
async fn compact_block_sync_keeps_canonical_progress_when_a_tail_changes_before_the_header()
-> Result<()> {
    let first = SETTLED_TIP - 1;
    let last_applied = SETTLED_TIP + 3;
    let chain = TestChain {
        tail_error_at_start: Some(last_applied + 1),
        fork_start: Some(last_applied + 1),
        wrong_cutoff: true,
        ..TestChain::default()
    };
    let (index, mut requests) = RangeEndpoint::spawn_with_chain(true, None, chain).await?;
    let initial =
        BlockHeightRange::inclusive(BlockHeight::new(first), BlockHeight::new(last_applied));
    let checkpoint = last_checkpoint(&index, initial).await?;
    recorded(&mut requests);
    let range = BlockHeightRange::inclusive(BlockHeight::new(first), BlockHeight::new(VISIBLE_TIP));

    let blocks: Vec<_> = index
        .sync_compact_blocks(range, Some(checkpoint.clone()))
        .try_collect()
        .await?;
    assert!(
        blocks
            .iter()
            .map(|block| block.block.height().value())
            .eq(last_applied + 1..=VISIBLE_TIP)
    );
    assert_eq!(
        recorded(&mut requests),
        [
            (last_applied + 1, VISIBLE_TIP, Some(EPOCH_ID)),
            (last_applied + 1, VISIBLE_TIP, Some(EPOCH_ID + 1)),
        ]
    );
    Ok(())
}

#[tokio::test]
async fn compact_block_sync_accepts_a_reader_lagging_by_more_than_the_window() -> Result<()> {
    let chain = TestChain {
        after: TestTips {
            visible: 1_800,
            settled: 1_790,
        },
        ..TestChain::default()
    };
    let (index, mut requests) = RangeEndpoint::spawn_with_chain(true, None, chain.clone()).await?;
    let first = BlockHeight::new(1_700);
    let checkpoint = last_checkpoint(&index, BlockHeightRange::inclusive(first, first)).await?;
    chain.publish();
    recorded(&mut requests);

    let range = BlockHeightRange::inclusive(first, BlockHeight::new(1_702));
    let blocks: Vec<_> = index
        .sync_compact_blocks(range, Some(checkpoint.clone()))
        .try_collect()
        .await?;
    assert_eq!(blocks.len(), 2);
    assert_chain(&chain, &blocks, 1_701)?;
    assert_eq!(
        recorded(&mut requests),
        [(1_701, 1_702, Some(EPOCH_ID + 1))]
    );
    Ok(())
}

#[tokio::test]
async fn compact_block_sync_waits_when_the_saved_block_is_ahead_of_a_reader() -> Result<()> {
    let chain = TestChain {
        after: TestTips {
            visible: 1_800,
            settled: 1_790,
        },
        ..TestChain::default()
    };
    let (index, mut requests) = RangeEndpoint::spawn_with_chain(true, None, chain.clone()).await?;
    let first = BlockHeight::new(1_801);
    let range = BlockHeightRange::inclusive(first, first);
    let checkpoint = last_checkpoint(&index, range).await?;
    chain.publish();
    recorded(&mut requests);

    let next = index
        .sync_compact_blocks(range, Some(checkpoint.clone()))
        .next()
        .await;
    assert!(matches!(
        next,
        Some(Err(IndexerError::CompactBlockSyncTargetNotVisible { target, visible_tip }))
            if target == first && visible_tip.value() == 1_800
    ));
    assert_eq!(recorded(&mut requests), Vec::<RecordedRange>::new());
    Ok(())
}

#[tokio::test]
async fn compact_block_sync_verifies_the_parent_of_a_replaced_range() -> Result<()> {
    assert_rewind_at_range_start(SETTLED_TIP + 4, true).await?;
    assert_rewind_at_range_start(SETTLED_TIP + 3, false).await
}

async fn assert_rewind_at_range_start(fork_start: u32, parent_survives: bool) -> Result<()> {
    let first = SETTLED_TIP + 4;
    let chain = TestChain {
        fork_start: Some(fork_start),
        retire_after: Some(first + 1),
        omit_trailers: true,
        ..TestChain::default()
    };
    let (index, mut requests) = RangeEndpoint::spawn_with_chain(true, None, chain.clone()).await?;
    let range = BlockHeightRange::inclusive(BlockHeight::new(first), BlockHeight::new(VISIBLE_TIP));
    let mut sync = index.sync_compact_blocks(range, None);
    let rewind = loop {
        match sync
            .next()
            .await
            .ok_or_eyre("range did not request a rewind")?
        {
            Ok(_) => {}
            Err(error) => break error,
        }
    };
    let IndexerError::CompactBlockSyncRewindRequired {
        last_applied,
        rewind_to,
    } = rewind
    else {
        eyre::bail!("expected a rewind, got {rewind:?}");
    };
    assert_eq!(last_applied, chain.block_id(first + 1, EPOCH_ID)?);
    assert_eq!(
        recorded(&mut requests),
        [(first, VISIBLE_TIP, Some(EPOCH_ID))]
    );
    if parent_survives {
        let saved = *rewind_to.ok_or_eyre("missing verified range parent")?;
        assert_eq!(saved.block(), chain.block_id(first - 1, EPOCH_ID + 1)?);
        assert_eq!(saved.range_start(), range.start);
        let blocks: Vec<_> = index
            .sync_compact_blocks(range, Some(saved.clone()))
            .try_collect()
            .await?;
        assert_chain(&chain, &blocks, first)?;
        assert_eq!(
            recorded(&mut requests),
            [(first, VISIBLE_TIP, Some(EPOCH_ID + 1))]
        );
    } else {
        assert!(rewind_to.is_none());
    }
    Ok(())
}

#[tokio::test]
async fn compact_block_sync_distinguishes_lag_from_a_displaced_settlement() -> Result<()> {
    for fork_start in [None, Some(SETTLED_TIP)] {
        let chain = TestChain {
            fork_start,
            after: TestTips {
                settled: SETTLED_TIP - 5,
                ..TestTips::default()
            },
            ..TestChain::default()
        };
        let (index, mut requests) =
            RangeEndpoint::spawn_with_chain(true, None, chain.clone()).await?;
        let range = BlockHeightRange::inclusive(
            BlockHeight::new(SETTLED_TIP),
            BlockHeight::new(SETTLED_TIP + 2),
        );
        let checkpoint = last_checkpoint(&index, range).await?;
        recorded(&mut requests);
        chain.publish();

        let error = index
            .sync_compact_blocks(range, Some(checkpoint.clone()))
            .next()
            .await
            .ok_or_eyre("missing settlement outcome")?
            .err()
            .ok_or_eyre("settlement accepted")?;
        let expected_protected = chain.block_id(SETTLED_TIP, EPOCH_ID)?;
        let expected_observed = chain.block_id(SETTLED_TIP - 5, EPOCH_ID + 1)?;
        if fork_start.is_none() {
            assert!(
                matches!(&error, IndexerError::CompactBlockSyncSettlementPending { protected, observed }
                if *protected == expected_protected && *observed == expected_observed)
            );
            assert_eq!(
                error.retry_policy(),
                zinder_client::RetryPolicy::RetryWithBackoff
            );
        } else {
            assert!(
                matches!(&error, IndexerError::CompactBlockSyncBasisChanged { protected, observed }
                if *protected == expected_protected && *observed == expected_observed)
            );
            assert_eq!(
                error.retry_policy(),
                zinder_client::RetryPolicy::OperatorActionRequired
            );
        }
        assert_eq!(recorded(&mut requests), Vec::<RecordedRange>::new());
    }
    Ok(())
}

#[tokio::test]
async fn compact_block_sync_waits_for_a_reader_to_settle_a_visible_applied_block() -> Result<()> {
    let chain = TestChain {
        after: TestTips {
            visible: 1_800,
            settled: 1_790,
        },
        ..TestChain::default()
    };
    let (index, _) = RangeEndpoint::spawn_with_chain(true, None, chain.clone()).await?;
    let height = BlockHeight::new(1_795);
    let range = BlockHeightRange::inclusive(height, height);
    let saved = last_checkpoint(&index, range).await?;
    chain.publish();
    let protected_block = chain.block_id(1_795, EPOCH_ID)?;
    let observed_tip = chain.block_id(1_790, EPOCH_ID + 1)?;
    assert!(matches!(
        index.sync_compact_blocks(range, Some(saved.clone())).next().await,
        Some(Err(IndexerError::CompactBlockSyncSettlementPending { protected, observed }))
            if protected == protected_block && observed == observed_tip
    ));
    Ok(())
}

#[tokio::test]
async fn compact_block_sync_rejects_a_narrowed_range_before_reopening() -> Result<()> {
    let chain = TestChain {
        fork_start: Some(SETTLED_TIP + 3),
        ..TestChain::default()
    };
    let (index, mut requests) = RangeEndpoint::spawn_with_chain(true, None, chain.clone()).await?;
    let initial = BlockHeightRange::inclusive(
        BlockHeight::new(SETTLED_TIP),
        BlockHeight::new(SETTLED_TIP + 3),
    );
    let saved = last_checkpoint(&index, initial).await?;
    recorded(&mut requests);

    let narrower = BlockHeightRange::inclusive(
        BlockHeight::new(SETTLED_TIP + 4),
        BlockHeight::new(VISIBLE_TIP),
    );
    let before_reorg = index
        .sync_compact_blocks(narrower, Some(saved.clone()))
        .next()
        .await;
    chain.publish();
    let after_reorg = index
        .sync_compact_blocks(narrower, Some(saved.clone()))
        .next()
        .await;
    assert!(matches!(
        before_reorg,
        Some(Err(IndexerError::InvalidRequest { .. }))
    ));
    assert!(matches!(
        after_reorg,
        Some(Err(IndexerError::InvalidRequest { .. }))
    ));
    assert_eq!(recorded(&mut requests), Vec::<RecordedRange>::new());
    Ok(())
}

#[tokio::test]
async fn compact_block_sync_keeps_verified_tail_after_a_transport_drop() -> Result<()> {
    let first = SETTLED_TIP + 2;
    let saved_height = SETTLED_TIP + 3;
    let drop_height = saved_height + 1;
    let chain = TestChain {
        retire_after: Some(drop_height),
        omit_trailers: true,
        ..TestChain::default()
    };
    let (index, mut requests) = RangeEndpoint::spawn_with_chain(true, None, chain.clone()).await?;
    let range = BlockHeightRange::inclusive(BlockHeight::new(first), BlockHeight::new(VISIBLE_TIP));
    let initial = BlockHeightRange::inclusive(range.start, BlockHeight::new(saved_height));
    let (healthy, _) = RangeEndpoint::spawn(true, None).await?;
    let saved = last_checkpoint(&healthy, initial).await?;
    let blocks: Vec<_> = index
        .sync_compact_blocks(range, Some(saved.clone()))
        .try_collect()
        .await?;

    assert_eq!(blocks.len(), usize::try_from(VISIBLE_TIP - saved_height)?);
    assert_chain(&chain, &blocks, drop_height)?;
    assert_eq!(
        recorded(&mut requests),
        [
            (drop_height, VISIBLE_TIP, Some(EPOCH_ID)),
            (drop_height + 1, VISIBLE_TIP, Some(EPOCH_ID + 1)),
        ]
    );
    Ok(())
}

#[tokio::test]
async fn compact_block_sync_stops_after_repeated_interruptions_without_progress() -> Result<()> {
    let first = BlockHeight::new(SETTLED_TIP + 2);
    let opening = SETTLED_TIP + 3;
    let (healthy, _) = RangeEndpoint::spawn(true, None).await?;
    let saved = last_checkpoint(&healthy, BlockHeightRange::inclusive(first, first)).await?;
    let (index, mut requests) =
        RangeEndpoint::spawn(true, Some((opening, CallFailure::DropsAfterHeader))).await?;
    let range = BlockHeightRange::inclusive(first, BlockHeight::new(VISIBLE_TIP));
    let mut sync = index.sync_compact_blocks(range, Some(saved.clone()));
    let error = sync
        .next()
        .await
        .ok_or_eyre("missing failure after retry budget")?
        .err()
        .ok_or_eyre("unexpected block")?;
    assert!(matches!(
        &error,
        IndexerError::CompactRangeInterrupted { cause, .. }
            if matches!(**cause, IndexerError::ServiceUnavailable { .. })
    ));
    assert_eq!(
        error.retry_policy(),
        zinder_client::RetryPolicy::RefreshChainEpoch
    );
    assert!(sync.next().await.is_none());
    assert_eq!(
        recorded(&mut requests),
        [(opening, VISIBLE_TIP, Some(EPOCH_ID)); 4]
    );
    Ok(())
}

/// A same-tip replica may report another settled tip.
///
/// A reader with another reorg window reports another settled tip for the
/// pinned visible tip. The sync accepts its header and saves the lower of
/// that settled tip and the opening epoch's in each checkpoint.
#[tokio::test]
async fn compact_block_sync_keeps_the_lowest_settled_tip_across_same_tip_replicas() -> Result<()> {
    let last_good = 13;
    for (reported, expected) in [
        (SETTLED_TIP - 5, SETTLED_TIP - 5),
        (SETTLED_TIP + 5, SETTLED_TIP),
    ] {
        let chain = TestChain {
            retire_after: Some(last_good),
            ..TestChain::default()
        };
        let (index, mut requests) = RangeEndpoint::spawn_with_chain(
            true,
            Some((last_good + 1, CallFailure::ReportsSettledTip(reported))),
            chain.clone(),
        )
        .await?;
        let range = BlockHeightRange::inclusive(BlockHeight::new(1), BlockHeight::new(RANGE_END));
        let delivered: Vec<_> = index.sync_compact_blocks(range, None).try_collect().await?;
        assert_eq!(delivered.len(), usize::try_from(RANGE_END)?);
        for synced in &delivered {
            let settled = if synced.block.height().value() <= last_good {
                SETTLED_TIP
            } else {
                expected
            };
            assert_eq!(
                synced.checkpoint.settled_tip(),
                chain.block_id(settled, EPOCH_ID)?
            );
        }
        assert_eq!(
            recorded(&mut requests),
            [
                (1, RANGE_END, Some(EPOCH_ID)),
                (last_good + 1, RANGE_END, Some(EPOCH_ID + 1))
            ]
        );

        let saved = delivered
            .get(usize::try_from(last_good + 1)?)
            .ok_or_eyre("missing checkpoint after the replica change")?;
        let token = saved.checkpoint.to_bytes();
        drop(index);
        let restored = CompactBlockSyncCheckpoint::from_bytes(&token)?;
        assert_eq!(restored.settled_tip(), chain.block_id(expected, EPOCH_ID)?);
        let start = restored.block().height.value() + 1;
        let (restarted, mut resumed) = RangeEndpoint::spawn_with_chain(
            true,
            Some((start, CallFailure::ReportsSettledTip(reported))),
            chain.clone(),
        )
        .await?;
        let remaining: Vec<_> = restarted
            .sync_compact_blocks(range, Some(restored))
            .try_collect()
            .await?;
        assert_eq!(remaining.len(), usize::try_from(RANGE_END - start + 1)?);
        assert_eq!(
            recorded(&mut resumed),
            [(start, RANGE_END, Some(EPOCH_ID + 1))]
        );
        let cutoff = chain.block_id(expected, EPOCH_ID)?;
        assert!(
            remaining
                .iter()
                .all(|synced| synced.checkpoint.settled_tip() == cutoff)
        );
    }
    Ok(())
}

#[tokio::test]
async fn compact_block_sync_keeps_verified_progress_when_the_next_wide_call_is_invalid()
-> Result<()> {
    let last_good = 13;
    let chain = TestChain {
        retire_after: Some(last_good),
        ..TestChain::default()
    };
    let (index, mut requests) = RangeEndpoint::spawn_with_chain(
        true,
        Some((last_good + 1, CallFailure::ContradictsSettledTip)),
        chain.clone(),
    )
    .await?;
    let range = BlockHeightRange::inclusive(BlockHeight::new(1), BlockHeight::new(RANGE_END));
    let mut sync = index.sync_compact_blocks(range, None);
    let mut last_applied = None;
    let error = loop {
        match sync
            .next()
            .await
            .ok_or_eyre("missing rejection of the reopened header")?
        {
            Ok(block) => last_applied = Some(block.checkpoint),
            Err(error) => break error,
        }
    };
    let expected = last_applied.ok_or_eyre("missing verified progress")?;
    assert_eq!(expected.block(), chain.block_id(last_good, EPOCH_ID)?);
    assert!(
        matches!(error, IndexerError::CompactBlockSyncRangeInvalid { rewind_to: Some(rewind_to), cause }
        if *rewind_to == expected && matches!(*cause, IndexerError::MalformedResponse {
            field: "chain_view.chain_epoch.settled_tip", ..
        }))
    );
    assert_eq!(
        recorded(&mut requests),
        [
            (1, RANGE_END, Some(EPOCH_ID)),
            (last_good + 1, RANGE_END, Some(EPOCH_ID + 1))
        ]
    );
    Ok(())
}

#[tokio::test]
async fn compact_block_sync_rejects_a_cutoff_that_differs_from_the_opening_epoch() -> Result<()> {
    let chain = TestChain {
        retire_after: Some(1),
        wrong_cutoff: true,
        ..TestChain::default()
    };
    let (index, mut requests) = RangeEndpoint::spawn_with_chain(true, None, chain).await?;
    let range = BlockHeightRange::inclusive(BlockHeight::new(1), BlockHeight::new(2));
    let mut sync = index.sync_compact_blocks(range, None);
    assert_eq!(
        sync.try_next()
            .await?
            .ok_or_eyre("missing first block")?
            .block
            .height()
            .value(),
        1
    );
    assert!(matches!(
        sync.next().await,
        Some(Err(IndexerError::CompactBlockSyncRangeInvalid { rewind_to: None, cause }))
            if matches!(*cause, IndexerError::MalformedResponse { .. })
    ));
    assert_eq!(recorded(&mut requests), [(1, 2, Some(EPOCH_ID))]);
    Ok(())
}

#[tokio::test]
async fn compact_block_sync_redelivers_a_block_after_the_last_durable_checkpoint() -> Result<()> {
    let (index, mut requests) = RangeEndpoint::spawn(true, None).await?;
    let range = BlockHeightRange::inclusive(BlockHeight::new(1), BlockHeight::new(3));
    let delivered: Vec<_> = index.sync_compact_blocks(range, None).try_collect().await?;
    let saved = delivered
        .get(1)
        .ok_or_eyre("missing durable block")?
        .checkpoint
        .clone();
    let unapplied = delivered.get(2).ok_or_eyre("missing uncommitted block")?;
    let mut resumed = index.sync_compact_blocks(range, Some(saved.clone()));
    let redelivered = resumed.try_next().await?.ok_or_eyre("missing redelivery")?;
    assert_eq!(redelivered.block, unapplied.block);
    assert_eq!(redelivered.checkpoint, unapplied.checkpoint);
    let mut hash = [0; 32];
    hash[0] = 3;
    assert_eq!(
        redelivered.block.block_hash(),
        zinder_client::BlockHash::from_bytes(hash)
    );
    assert!(resumed.next().await.is_none());
    assert_eq!(
        recorded(&mut requests),
        [(1, 3, Some(EPOCH_ID)), (3, 3, Some(EPOCH_ID))]
    );
    Ok(())
}

#[tokio::test]
async fn compact_block_sync_rejects_a_resumed_block_with_a_different_parent() -> Result<()> {
    let chain = TestChain {
        wrong_parent_at: Some(2),
        ..TestChain::default()
    };
    let (index, _) = RangeEndpoint::spawn_with_chain(true, None, chain).await?;
    let first = BlockHeight::new(1);
    let saved = last_checkpoint(&index, BlockHeightRange::inclusive(first, first)).await?;
    let range = BlockHeightRange::inclusive(first, BlockHeight::new(2));
    assert!(matches!(
        index.sync_compact_blocks(range, Some(saved.clone())).next().await,
        Some(Err(IndexerError::CompactBlockSyncRangeInvalid { rewind_to: Some(rewind_to), cause }))
            if *rewind_to == saved && matches!(
                *cause, IndexerError::MalformedResponse { field: "compact_block.previous_block_hash", .. }
            )
    ));
    Ok(())
}

#[tokio::test]
async fn compact_block_sync_resumes_from_delivered_height_below_a_wide_cutoff() -> Result<()> {
    let chain = TestChain {
        retire_after: Some(1_337),
        ..TestChain::default()
    };
    let (index, mut requests) = RangeEndpoint::spawn_with_chain(true, None, chain).await?;
    let range = BlockHeightRange::inclusive(BlockHeight::new(1), BlockHeight::new(RANGE_END));

    let blocks: Vec<_> = index.sync_compact_blocks(range, None).try_collect().await?;

    assert!(
        blocks
            .iter()
            .map(|block| block.block.height().value())
            .eq(1..=RANGE_END)
    );
    assert_eq!(
        recorded(&mut requests),
        [
            (1, RANGE_END, Some(EPOCH_ID)),
            (1_338, RANGE_END, Some(EPOCH_ID + 1))
        ]
    );
    Ok(())
}

#[tokio::test]
async fn compact_block_sync_checks_the_hash_at_a_shortened_visible_tip() -> Result<()> {
    let tip = SETTLED_TIP + 4;
    let chain = TestChain {
        fork_start: Some(tip),
        after: TestTips {
            visible: tip,
            ..TestTips::default()
        },
        ..TestChain::default()
    };
    let (index, mut requests) = RangeEndpoint::spawn_with_chain(true, None, chain.clone()).await?;
    let range = BlockHeightRange::inclusive(BlockHeight::new(SETTLED_TIP), BlockHeight::new(tip));
    let checkpoint = last_checkpoint(&index, range).await?;
    chain.publish();
    recorded(&mut requests);

    let expected = chain.block_id(tip - 1, EPOCH_ID + 1)?;
    assert!(matches!(
        index.sync_compact_blocks(range, Some(checkpoint.clone())).next().await,
        Some(Err(IndexerError::CompactBlockSyncRewindRequired { rewind_to: Some(rewind_to), .. }))
            if rewind_to.block() == expected
    ));
    assert_eq!(recorded(&mut requests), Vec::<RecordedRange>::new());
    Ok(())
}

#[tokio::test]
async fn compact_block_sync_rejects_a_resume_before_the_saved_range_start() -> Result<()> {
    let (index, mut requests) = RangeEndpoint::spawn(true, None).await?;
    let first = BlockHeight::new(2);
    let saved = last_checkpoint(&index, BlockHeightRange::inclusive(first, first)).await?;
    recorded(&mut requests);
    let widened = BlockHeightRange::inclusive(BlockHeight::new(1), BlockHeight::new(3));

    assert!(matches!(
        index
            .sync_compact_blocks(widened, Some(saved.clone()))
            .next()
            .await,
        Some(Err(IndexerError::InvalidRequest { .. }))
    ));
    assert_eq!(recorded(&mut requests), Vec::<RecordedRange>::new());
    Ok(())
}

#[tokio::test]
async fn compact_block_sync_can_reopen_after_a_disconnect_before_the_header() -> Result<()> {
    let chain = TestChain {
        disconnect_at_start: Some(1),
        omit_trailers: true,
        ..TestChain::default()
    };
    let (index, mut requests) = RangeEndpoint::spawn_with_chain(true, None, chain.clone()).await?;
    let range = BlockHeightRange::inclusive(BlockHeight::new(1), BlockHeight::new(3));
    let mut first = index.sync_compact_blocks(range, None);

    let error = first
        .next()
        .await
        .ok_or_eyre("expected a disconnect")?
        .err()
        .ok_or_eyre("no block should arrive before a range header")?;
    assert!(matches!(error, IndexerError::ServiceUnavailable { .. }));
    assert_eq!(error.compact_range_settled_tip(), None);
    assert!(first.next().await.is_none());

    let blocks: Vec<_> = index.sync_compact_blocks(range, None).try_collect().await?;
    assert_eq!(blocks.len(), 3);
    assert_chain(&chain, &blocks, 1)?;
    assert_eq!(
        recorded(&mut requests),
        [(1, 3, Some(EPOCH_ID)), (1, 3, Some(EPOCH_ID + 1))]
    );
    Ok(())
}

#[tokio::test]
async fn compact_block_sync_obeys_retry_refusal_after_a_block() -> Result<()> {
    assert_compact_block_sync_does_not_reopen(
        tonic::Code::Unavailable,
        Some("-1"),
        RetryPolicy::OperatorActionRequired,
    )
    .await
}

#[tokio::test]
async fn compact_block_sync_does_not_retry_untyped_cancellation() -> Result<()> {
    assert_compact_block_sync_does_not_reopen(
        tonic::Code::Cancelled,
        None,
        RetryPolicy::RetryWithBackoff,
    )
    .await
}

async fn assert_compact_block_sync_does_not_reopen(
    code: tonic::Code,
    pushback: Option<&'static str>,
    cause_retry_policy: RetryPolicy,
) -> Result<()> {
    let (index, mut requests) = RangeEndpoint::spawn(
        true,
        Some((1, CallFailure::FailsAfterFirstBlock(code, pushback))),
    )
    .await?;
    let range = BlockHeightRange::inclusive(BlockHeight::new(1), BlockHeight::new(RANGE_END));
    let mut sync = index.sync_compact_blocks(range, None);
    let block = sync.try_next().await?.ok_or_eyre("first block missing")?;
    assert_eq!(block.block.height().value(), 1);
    let Some(Err(IndexerError::CompactRangeInterrupted { cause, .. })) = sync.next().await else {
        eyre::bail!("{code:?} should stop the sync");
    };
    assert!(
        matches!(
            cause.as_ref(),
            IndexerError::ServiceUnavailable { reason } | IndexerError::FailedPrecondition { reason }
                if reason == "missing zinder.dev ErrorInfo: bounded request refused"
        ),
        "{cause:?}"
    );
    assert_eq!(cause.retry_policy(), cause_retry_policy);
    assert!(sync.next().await.is_none());
    assert_eq!(recorded(&mut requests), [(1, RANGE_END, Some(EPOCH_ID))]);
    Ok(())
}

#[tokio::test]
async fn compact_block_sync_honors_positive_pushback_before_reopening() -> Result<()> {
    let (index, mut requests) = RangeEndpoint::spawn(
        true,
        Some((
            1,
            CallFailure::FailsAfterFirstBlock(tonic::Code::Unavailable, Some("350")),
        )),
    )
    .await?;
    let range = BlockHeightRange::inclusive(BlockHeight::new(1), BlockHeight::new(RANGE_END));
    let mut sync = index.sync_compact_blocks(range, None);
    let first = sync.try_next().await?.ok_or_eyre("first block missing")?;
    assert_eq!(first.block.height().value(), 1);
    let received_before_pushback = tokio::time::Instant::now();
    let block = sync.try_next().await?.ok_or_eyre("sync did not reopen")?;
    assert_eq!(block.block.height().value(), 2);
    assert!(received_before_pushback.elapsed() >= std::time::Duration::from_millis(350));
    assert_eq!(
        recorded(&mut requests),
        [
            (1, RANGE_END, Some(EPOCH_ID)),
            (2, RANGE_END, Some(EPOCH_ID + 1)),
        ]
    );
    Ok(())
}

#[tokio::test]
async fn compact_block_sync_preserves_the_cutoff_on_a_nonretryable_interruption() -> Result<()> {
    let chain = TestChain::default();
    let (index, mut requests) = RangeEndpoint::spawn_with_chain(
        true,
        Some((
            1,
            CallFailure::FailsAfterFirstBlockReason(
                zinder_proto::v1::ops::ErrorReason::BlockRangeTooLarge,
            ),
        )),
        chain.clone(),
    )
    .await?;
    let range = BlockHeightRange::inclusive(BlockHeight::new(1), BlockHeight::new(RANGE_END));
    let mut sync = index.sync_compact_blocks(range, None);

    let first = sync.try_next().await?.ok_or_eyre("first block missing")?;
    assert_eq!(first.block.height().value(), 1);
    let error = sync
        .next()
        .await
        .ok_or_eyre("expected the stream to fail")?
        .err()
        .ok_or_eyre("unexpected block from failed stream")?;
    assert!(matches!(
        &error,
        IndexerError::CompactRangeInterrupted { .. }
    ));
    assert_eq!(
        error.reason(),
        Some(zinder_client::ErrorReason::BlockRangeTooLarge)
    );
    assert_eq!(
        error.retry_policy(),
        zinder_client::RetryPolicy::ClientError
    );
    assert_eq!(
        error.compact_range_settled_tip(),
        Some(chain.block_id(SETTLED_TIP, EPOCH_ID)?)
    );
    assert_eq!(recorded(&mut requests), [(1, RANGE_END, Some(EPOCH_ID))]);
    Ok(())
}

/// A call that fails before its header stays bare with no settlement cutoff.
#[tokio::test]
async fn a_failure_before_the_header_carries_no_settled_tip() -> Result<()> {
    let (index, _requests) =
        RangeEndpoint::spawn(true, Some((1, CallFailure::DropsBeforeHeader))).await?;
    let (delivered, error) = read_pinned_range(&index).await?;
    assert_eq!(delivered, Vec::<u32>::new());
    assert!(
        matches!(
            error,
            zinder_client::IndexerError::ServiceUnavailable { .. }
        ),
        "a failure before any block stays bare: {error:?}"
    );
    assert_eq!(error.compact_range_settled_tip(), None);
    Ok(())
}

/// Reads heights 1 through the range end pinned to the endpoint's epoch
/// until the range ends with an error, returning the heights it sent.
async fn read_pinned_range(
    index: &RemoteChainIndex,
) -> Result<(Vec<u32>, zinder_client::IndexerError)> {
    let mut blocks = index
        .compact_blocks_in_range(
            BlockHeightRange::inclusive(BlockHeight::new(1), BlockHeight::new(RANGE_END)),
            Some(opening_pin()?),
        )
        .await?;
    let mut delivered = Vec::new();
    loop {
        match futures_util::StreamExt::next(&mut blocks)
            .await
            .ok_or_eyre("the range ended without an error")?
        {
            Ok(block) => delivered.push(block.height().value()),
            Err(error) => {
                assert!(futures_util::StreamExt::next(&mut blocks).await.is_none());
                return Ok((delivered, error));
            }
        }
    }
}

#[tokio::test]
async fn compact_block_sync_discards_a_wrong_fork_block_below_settlement() -> Result<()> {
    let wrong_height = 1_001;
    let range = BlockHeightRange::inclusive(BlockHeight::new(1), BlockHeight::new(RANGE_END));
    let (healthy, _) = RangeEndpoint::spawn(true, None).await?;
    let initial: Vec<SyncedCompactBlock> = healthy
        .sync_compact_blocks(range, None)
        .take(usize::try_from(wrong_height - 1)?)
        .try_collect()
        .await?;
    let saved = initial
        .last()
        .ok_or_eyre("missing saved block")?
        .checkpoint
        .clone();

    let (index, mut requests) = RangeEndpoint::spawn(
        true,
        Some((wrong_height, CallFailure::RepeatsWrongForkBlock)),
    )
    .await?;
    let mut applied: Vec<_> = initial.into_iter().map(|synced| synced.block).collect();
    let mut sync = index.sync_compact_blocks(range, Some(saved.clone()));
    let error = loop {
        match sync.next().await.ok_or_eyre("missing contract error")? {
            Ok(synced) => applied.push(synced.block),
            Err(error) => break error,
        }
    };
    assert_eq!(heights(&applied), (1..=wrong_height).collect::<Vec<_>>());
    let wrong_hash = zinder_core::wire::decode_rpc_block_hash_hex(&wrong_fork_hash(wrong_height))?;
    let wrong = applied.last().ok_or_eyre("missing wrong-fork block")?;
    assert_eq!(wrong.block_hash(), wrong_hash);
    assert_eq!(
        error.retry_policy(),
        zinder_client::RetryPolicy::RewindLocalState
    );
    let IndexerError::CompactBlockSyncRangeInvalid {
        rewind_to: Some(rewind_to),
        cause,
    } = error
    else {
        eyre::bail!("unexpected sync error {error:?}");
    };
    assert_eq!(cause.compact_range_settled_tip(), None);
    assert!(matches!(
        *cause,
        IndexerError::MalformedResponse {
            field: "compact_block.height",
            ..
        }
    ));
    assert_eq!(*rewind_to, saved);
    applied.retain(|block| block.height() <= rewind_to.block().height);
    assert_eq!(heights(&applied), (1..wrong_height).collect::<Vec<_>>());
    assert!(sync.next().await.is_none());
    assert_eq!(
        recorded(&mut requests),
        [(wrong_height, RANGE_END, Some(EPOCH_ID))]
    );

    let (healthy, mut requests) = RangeEndpoint::spawn(true, None).await?;
    let resumed: Vec<_> = healthy
        .sync_compact_blocks(range, Some(*rewind_to))
        .try_collect()
        .await?;
    applied.extend(resumed.into_iter().map(|synced| synced.block));
    assert_eq!(heights(&applied), (1..=RANGE_END).collect::<Vec<_>>());
    let replaced = applied
        .get(usize::try_from(wrong_height - 1)?)
        .ok_or_eyre("missing canonical replacement")?;
    assert_eq!(
        replaced.block_hash(),
        TestChain::default().block_id(wrong_height, EPOCH_ID)?.hash
    );
    assert_eq!(
        recorded(&mut requests),
        [(wrong_height, RANGE_END, Some(EPOCH_ID))]
    );
    Ok(())
}

/// Tips whose settlement trails the visible tip by more than the deepest
/// locator-rewind fixture, so every displaced block is above the settled anchor.
const DEEP_REORG_TIPS: TestTips = TestTips {
    visible: VISIBLE_TIP,
    settled: 2_900,
};

#[tokio::test]
async fn compact_block_sync_rewinds_to_a_surviving_locator_block_after_a_restart() -> Result<()> {
    // Depth 2 displaces 2_999 and 3_000. The locator records their parent.
    assert_locator_rewind(2_801, 2, 2_998).await?;
    // Depth 50 displaces 2_951 through 3_000. The fork point is 2_950, but the
    // highest recorded locator block still on the chain is 2_944, far above
    // the 2_900 anchor.
    assert_locator_rewind(2_801, 50, 2_944).await?;
    // The same reorg in a sync that started at 2_945 records no surviving
    // applied block, so it rewinds to the block before the range, not to the
    // anchor below the sync's start.
    assert_locator_rewind(2_945, 50, 2_944).await
}

/// Syncs `first..=VISIBLE_TIP`, persists the last token, displaces the top
/// `depth` blocks, and resumes from the decoded token on a new index.
async fn assert_locator_rewind(first: u32, depth: u32, expected_rewind: u32) -> Result<()> {
    let chain = TestChain {
        fork_start: Some(VISIBLE_TIP - depth + 1),
        opening: DEEP_REORG_TIPS,
        after: DEEP_REORG_TIPS,
        ..TestChain::default()
    };
    let (endpoint, mut requests) = RangeEndpoint::serve(true, None, chain.clone()).await?;
    let range = BlockHeightRange::inclusive(BlockHeight::new(first), BlockHeight::new(VISIBLE_TIP));
    let first_process = connect(endpoint.clone(), Network::ZcashRegtest)?;
    let persisted = last_checkpoint(&first_process, range).await?.to_bytes();
    drop(first_process);
    chain.publish();
    recorded(&mut requests);

    let restarted = connect(endpoint.clone(), Network::ZcashRegtest)?;
    let saved = CompactBlockSyncCheckpoint::from_bytes(&persisted)?;
    let rewind = restarted
        .sync_compact_blocks(range, Some(saved))
        .next()
        .await
        .ok_or_eyre("missing rewind")?
        .err()
        .ok_or_eyre("a displaced checkpoint was accepted")?;
    let IndexerError::CompactBlockSyncRewindRequired {
        last_applied,
        rewind_to: Some(rewind_to),
    } = rewind
    else {
        eyre::bail!("expected a rewind checkpoint, got {rewind:?}");
    };
    assert_eq!(last_applied, chain.block_id(VISIBLE_TIP, EPOCH_ID)?);
    assert_eq!(
        rewind_to.block(),
        chain.block_id(expected_rewind, EPOCH_ID + 1)?,
        "depth {depth} from {first} rewound to the wrong block"
    );
    assert!(rewind_to.block().height.value() >= first - 1);
    assert_eq!(recorded(&mut requests), Vec::<RecordedRange>::new());

    let persisted = rewind_to.to_bytes();
    let restarted = connect(endpoint, Network::ZcashRegtest)?;
    let replacement: Vec<_> = restarted
        .sync_compact_blocks(
            range,
            Some(CompactBlockSyncCheckpoint::from_bytes(&persisted)?),
        )
        .try_collect()
        .await?;
    assert_eq!(
        replacement.len(),
        usize::try_from(VISIBLE_TIP - expected_rewind)?
    );
    assert_chain(&chain, &replacement, expected_rewind + 1)?;
    assert_eq!(
        recorded(&mut requests),
        [(expected_rewind + 1, VISIBLE_TIP, Some(EPOCH_ID + 1))]
    );
    Ok(())
}

#[tokio::test]
async fn compact_block_sync_rejects_a_checkpoint_from_another_network_before_reading() -> Result<()>
{
    let (endpoint, mut requests) = RangeEndpoint::serve(true, None, TestChain::default()).await?;
    let range = BlockHeightRange::inclusive(BlockHeight::new(1), BlockHeight::new(3));
    let regtest =
        last_checkpoint(&connect(endpoint.clone(), Network::ZcashRegtest)?, range).await?;
    recorded(&mut requests);

    let testnet = connect(endpoint, Network::ZcashTestnet)?;
    let error = testnet
        .sync_compact_blocks(range, Some(regtest))
        .next()
        .await
        .ok_or_eyre("missing rejection")?
        .err()
        .ok_or_eyre("a checkpoint from another network was accepted")?;
    assert!(matches!(
        &error,
        IndexerError::InvalidRequest { reason }
            if reason == "compact-block sync checkpoint belongs to ZcashRegtest, not ZcashTestnet"
    ));
    assert_eq!(
        error.retry_policy(),
        zinder_client::RetryPolicy::ClientError
    );
    assert_eq!(recorded(&mut requests), Vec::<RecordedRange>::new());
    Ok(())
}

#[tokio::test]
async fn compact_block_sync_rewinds_a_wrong_fork_block_that_ends_its_call() -> Result<()> {
    // Below settlement, the next sync used to report a changed serving basis
    // with no rewind point.
    assert_end_of_call_rewind(1_001).await?;
    // At the visible tip, the next sync used to take the blame.
    assert_end_of_call_rewind(VISIBLE_TIP).await
}

/// Syncs a range whose only call ends on a wrong-fork block with a
/// canonical parent, rolls that block back, and resumes.
async fn assert_end_of_call_rewind(end: u32) -> Result<()> {
    let first = end - 10;
    let (index, mut requests) =
        RangeEndpoint::spawn(true, Some((first, CallFailure::EndsOnWrongForkBlock))).await?;
    let range = BlockHeightRange::inclusive(BlockHeight::new(first), BlockHeight::new(end));
    let mut sync = index.sync_compact_blocks(range, None);
    let mut applied = Vec::new();
    let error = loop {
        match sync
            .next()
            .await
            .ok_or_eyre("the call ended on a wrong-fork block without an error")?
        {
            Ok(synced) => applied.push(synced),
            Err(error) => break error,
        }
    };
    let chain = TestChain::default();
    let wrong = zinder_client::BlockId::new(
        BlockHeight::new(end),
        zinder_core::wire::decode_rpc_block_hash_hex(&wrong_fork_hash(end))?,
    );
    assert_eq!(
        applied.last().map(|synced| synced.checkpoint.block()),
        Some(wrong)
    );
    assert_eq!(error.retry_policy(), RetryPolicy::RewindLocalState);
    let IndexerError::CompactBlockSyncRewindRequired {
        last_applied,
        rewind_to: Some(rewind_to),
    } = error
    else {
        eyre::bail!("expected a rewind to the wrong block's parent, got {error:?}");
    };
    assert_eq!(last_applied, wrong);
    assert_eq!(rewind_to.block(), chain.block_id(end - 1, EPOCH_ID)?);
    assert_eq!(rewind_to.range_start(), range.start);
    assert!(sync.next().await.is_none());
    assert_eq!(recorded(&mut requests), [(first, end, Some(EPOCH_ID))]);

    // The blocks the same call delivered below the wrong one stay applied.
    applied.retain(|synced| synced.block.height() <= rewind_to.block().height);
    assert_eq!(applied.len(), 10);
    let resumed: Vec<_> = index
        .sync_compact_blocks(range, Some(*rewind_to))
        .try_collect()
        .await?;
    applied.extend(resumed);
    assert_eq!(applied.len(), 11);
    assert_chain(&chain, &applied, first)?;
    assert_eq!(recorded(&mut requests), [(end, end, Some(EPOCH_ID))]);
    Ok(())
}
