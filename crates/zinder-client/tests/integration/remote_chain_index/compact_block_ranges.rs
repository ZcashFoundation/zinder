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
use futures_util::TryStreamExt as _;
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
    BOUNDED_RANGE_MAX_BLOCKS, BlockHeight, BlockHeightRange, ChainIndex, CompactRangeQuery,
    IndexerError, Network, RemoteChainIndex, RemoteOpenOptions, VisibleTipPin,
};
use zinder_proto::{
    capabilities::{
        CHAIN_READ_COMPACT_BLOCK_RANGE_V1, CHAIN_READ_VISIBLE_TIP_PIN_V1,
        CHAIN_READ_WIDE_COMPACT_BLOCK_RANGE_V1,
    },
    v1::chain,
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
    fn pinned_epoch(&self, tip: &chain::BlockTip) -> u64 {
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
        at_visible_tip: Option<&chain::BlockTip>,
    ) -> std::result::Result<u64, Status> {
        let epoch = self.epoch();
        if at_visible_tip.is_some_and(|tip| self.pinned_epoch(tip) != epoch) {
            return Err(expired_pin());
        }
        Ok(epoch)
    }
}

/// Pin of the endpoint's opening epoch.
fn opening_pin() -> Result<VisibleTipPin> {
    let chain = TestChain::default();
    let tip = chain.block_id(VISIBLE_TIP, EPOCH_ID)?;
    Ok(VisibleTipPin::new(tip.height, tip.hash))
}

fn expired_pin() -> Status {
    zinder_proto::status_for_reason(
        zinder_proto::v1::ops::ErrorReason::ChainEpochPinUnavailable,
        "epoch expired",
    )
}

/// One `CompactBlocksInRange` request as the endpoint received it.
type RecordedRange = (u32, u32, Option<u64>);

/// A `ChainIndex` endpoint that answers every compact-block range at one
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
    /// Opens the call, then drops it before its header.
    DropsBeforeHeader,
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
    #[allow(
        clippy::disallowed_methods,
        reason = "test harness drives deterministic in-memory channel events without backpressure"
    )]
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
                    CHAIN_READ_COMPACT_BLOCK_RANGE_V1,
                    CHAIN_READ_VISIBLE_TIP_PIN_V1,
                    CHAIN_READ_WIDE_COMPACT_BLOCK_RANGE_V1,
                ],
            )
        } else {
            WalletRevision::WithCapabilities(
                zinder_proto::CONTRACT_REVISION,
                &[
                    CHAIN_READ_COMPACT_BLOCK_RANGE_V1,
                    CHAIN_READ_VISIBLE_TIP_PIN_V1,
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

fn chain_view(chain: &TestChain, epoch: u64) -> chain::ChainView {
    chain_view_reporting(chain, epoch, chain.tips(epoch))
}

fn chain_view_reporting(chain: &TestChain, epoch: u64, tips: TestTips) -> chain::ChainView {
    chain::ChainView {
        coverage: None,
        chain_epoch: Some(chain::ChainEpoch {
            chain_epoch_id: epoch,
            network_name: zinder_core::wire::encode_zinder_native_chain_name(Network::ZcashRegtest)
                .to_owned(),
            artifact_schema_version: 1,
            created_at_millis: 1_774_670_400_000,
            visible_tip: Some(chain::BlockTip {
                height: tips.visible,
                hash: chain.hash(tips.visible, epoch),
            }),
            settled_tip: Some(chain::BlockTip {
                height: tips.settled,
                hash: chain.hash(tips.settled, epoch),
            }),
            sapling_commitment_tree_size: 0,
            orchard_commitment_tree_size: 0,
            ironwood_commitment_tree_size: 0,
        }),
        materialized_tip: None,
        upstream_tip: None,
        materialized_views: None,
        freshness: None,
    }
}

fn block_chunk(chain: &TestChain, epoch: u64, height: u32) -> chain::CompactBlocksInRangeChunk {
    chain::CompactBlocksInRangeChunk {
        body: Some(chain::compact_blocks_in_range_chunk::Body::Item(
            chain::CompactBlock {
                height,
                block_hash: chain.hash(height, epoch),
                previous_block_hash: if chain.wrong_parent_at == Some(height) {
                    "ff".repeat(32)
                } else {
                    chain.hash(height.saturating_sub(1), epoch)
                },
                time: height,
                transactions: Vec::new(),
                chain_metadata: Some(chain::CompactChainMetadata::default()),
            },
        )),
    }
}

impl NamedService for RangeEndpoint {
    const NAME: &'static str = chain::chain_index_server::SERVICE_NAME;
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
                "/zinder.v1.chain.ChainIndex/ServerInfo" => {
                    tonic::server::Grpc::new(tonic_prost::ProstCodec::default())
                        .unary(endpoint.revision(), request)
                        .await
                }
                "/zinder.v1.chain.ChainIndex/VisibleTipBlock" => {
                    tonic::server::Grpc::new(tonic_prost::ProstCodec::default())
                        .unary(VisibleTip(endpoint.chain), request)
                        .await
                }
                "/zinder.v1.chain.ChainIndex/BlockIdBySelector" => {
                    tonic::server::Grpc::new(tonic_prost::ProstCodec::default())
                        .unary(BlockIdentity(endpoint.chain), request)
                        .await
                }
                "/zinder.v1.chain.ChainIndex/SettledTipBlock" => {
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

impl UnaryService<chain::VisibleTipBlockRequest> for VisibleTip {
    type Response = chain::VisibleTipBlockResponse;
    type Future = Ready<std::result::Result<Response<Self::Response>, Status>>;

    fn call(&mut self, _: Request<chain::VisibleTipBlockRequest>) -> Self::Future {
        let epoch = self.0.epoch();
        let tip = self.0.tips(epoch).visible;
        ready(Ok(Response::new(chain::VisibleTipBlockResponse {
            chain_view: Some(chain_view(&self.0, epoch)),
            visible_tip_block: Some(chain::BlockId {
                height: tip,
                block_hash: self.0.hash(tip, epoch),
            }),
        })))
    }
}

struct SettledTip(TestChain);

impl UnaryService<chain::SettledTipBlockRequest> for SettledTip {
    type Response = chain::SettledTipBlockResponse;
    type Future = Ready<std::result::Result<Response<Self::Response>, Status>>;

    fn call(&mut self, request: Request<chain::SettledTipBlockRequest>) -> Self::Future {
        ready(
            self.0
                .check_pin(request.into_inner().at_visible_tip.as_ref())
                .map(|epoch| {
                    let tip = self.0.tips(epoch).settled;
                    Response::new(chain::SettledTipBlockResponse {
                        chain_view: Some(chain_view(&self.0, epoch)),
                        settled_tip_block: Some(chain::BlockId {
                            height: tip,
                            block_hash: self.0.hash(tip, epoch),
                        }),
                    })
                }),
        )
    }
}

struct BlockIdentity(TestChain);

impl UnaryService<chain::BlockSelectorRequest> for BlockIdentity {
    type Response = chain::BlockIdResponse;
    type Future = Ready<std::result::Result<Response<Self::Response>, Status>>;

    fn call(&mut self, request: Request<chain::BlockSelectorRequest>) -> Self::Future {
        let request = request.into_inner();
        let Some(chain::block_selector::Selector::Height(height)) =
            request.selector.and_then(|selector| selector.selector)
        else {
            return ready(Err(Status::invalid_argument("expected a height selector")));
        };
        ready(
            self.0
                .check_pin(request.at_visible_tip.as_ref())
                .map(|epoch| {
                    Response::new(chain::BlockIdResponse {
                        chain_view: Some(chain_view(&self.0, epoch)),
                        block_id: Some(chain::BlockId {
                            height,
                            block_hash: self.0.hash(height, epoch),
                        }),
                    })
                }),
        )
    }
}

type RangeChunks = futures_util::stream::Iter<
    std::vec::IntoIter<std::result::Result<chain::CompactBlocksInRangeChunk, Status>>,
>;

impl ServerStreamingService<chain::CompactBlocksInRangeRequest> for RangeEndpoint {
    type Response = chain::CompactBlocksInRangeChunk;
    type ResponseStream = RangeChunks;
    type Future = Ready<std::result::Result<Response<Self::ResponseStream>, Status>>;

    fn call(&mut self, request: Request<chain::CompactBlocksInRangeRequest>) -> Self::Future {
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
        if matches!(failure, Some(CallFailure::DropsBeforeHeader)) {
            let dropped = vec![Err(Status::unavailable("connection reset by peer"))];
            return ready(Ok(Response::new(futures_util::stream::iter(dropped))));
        }
        let header_view = chain_view(&self.chain, epoch);
        ready(Ok(Response::new(self.chunks(
            (start, end),
            epoch,
            header_view,
        ))))
    }
}

impl RangeEndpoint {
    fn chunks(
        &self,
        (start, end): (u32, u32),
        epoch: u64,
        header_view: chain::ChainView,
    ) -> RangeChunks {
        let retirement = self
            .chain
            .retire_after
            .filter(|height| epoch == EPOCH_ID && (start..=end).contains(height));
        let heights: Vec<u32> = if start <= end {
            (start..=retirement.unwrap_or(end)).collect()
        } else {
            (end..=start).rev().collect()
        };
        let header = chain::CompactBlocksInRangeChunk {
            body: Some(chain::compact_blocks_in_range_chunk::Body::Header(
                header_view,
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

fn heights(blocks: &[zinder_core::CompactBlock]) -> Vec<u32> {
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

/// A call that fails before its header stays bare with no settlement cutoff.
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

    assert_eq!(recorded(&mut requests), Vec::<RecordedRange>::new());
    Ok(())
}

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
