//! Compact-block range requests against endpoints with and without wide
//! compact ranges.

use std::{
    convert::Infallible,
    future::{Ready, ready},
    task::{Context, Poll},
};

use eyre::{OptionExt as _, Result};
use futures_util::TryStreamExt as _;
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
    BlockHeight, BlockHeightRange, ChainEpochId, ChainIndex, CompactRangeQuery, Network,
    RemoteChainIndex, RemoteOpenOptions,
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
const SETTLED_TIP: u32 = VISIBLE_TIP - 10;
const RANGE_END: u32 = 2_500;

/// One `CompactBlocksInRange` request as the endpoint received it.
type RecordedRange = (u32, u32, Option<u64>);

/// A `WalletQuery` endpoint that answers every compact-block range at one
/// epoch, refusing ranges wider than the bounded width unless it serves wide
/// ranges, and records each range request.
#[derive(Clone)]
struct RangeEndpoint {
    wide: bool,
    failure: Option<(u32, CallFailure)>,
    requests: mpsc::UnboundedSender<RecordedRange>,
}

/// How the endpoint fails the call that starts at a chosen height.
#[derive(Clone, Copy, Debug)]
enum CallFailure {
    /// Refuses the call because the pinned epoch left retention.
    RefusesOpen,
    /// Opens the call, then drops it before its header.
    DropsBeforeHeader,
    /// Sends a header for another epoch.
    OtherEpoch,
    /// Sends a header for the pinned epoch with another settled tip.
    OtherSettledTip,
    /// Sends a matching header, a block from another fork at the call's
    /// first height, and then that height again.
    RepeatsWrongForkBlock,
}

impl RangeEndpoint {
    async fn spawn(
        wide: bool,
        failure: Option<(u32, CallFailure)>,
    ) -> Result<(RemoteChainIndex, mpsc::UnboundedReceiver<RecordedRange>)> {
        let listener = TcpListener::bind("127.0.0.1:0").await?;
        let endpoint = format!("http://{}", listener.local_addr()?);
        let (requests, recorded) = mpsc::unbounded_channel();
        let service = Self {
            wide,
            failure,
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

fn chain_view() -> wallet::ChainView {
    chain_view_reporting(EPOCH_ID, SETTLED_TIP)
}

fn chain_view_reporting(epoch: u64, settled_tip: u32) -> wallet::ChainView {
    wallet::ChainView {
        chain_epoch: Some(wallet::ChainEpoch {
            chain_epoch_id: epoch,
            network_name: zinder_core::wire::encode_zinder_native_chain_name(Network::ZcashRegtest)
                .to_owned(),
            artifact_schema_version: 1,
            created_at_millis: 1_774_670_400_000,
            visible_tip: Some(wallet::BlockTip {
                height: VISIBLE_TIP,
                hash: block_hash(VISIBLE_TIP),
            }),
            settled_tip: Some(wallet::BlockTip {
                height: settled_tip,
                hash: block_hash(settled_tip),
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

fn block_hash(height: u32) -> String {
    format!("{height:064x}")
}

fn wrong_fork_hash(height: u32) -> String {
    format!("{:064x}", (1_u64 << 40) + u64::from(height))
}

/// A block at `height` from a fork other than the endpoint's chain.
fn wrong_fork_chunk(height: u32) -> wallet::CompactBlocksInRangeChunk {
    let mut chunk = block_chunk(height);
    if let Some(wallet::compact_blocks_in_range_chunk::Body::Item(block)) = &mut chunk.body {
        block.block_hash = wrong_fork_hash(height);
    }
    chunk
}

fn block_chunk(height: u32) -> wallet::CompactBlocksInRangeChunk {
    wallet::CompactBlocksInRangeChunk {
        body: Some(wallet::compact_blocks_in_range_chunk::Body::Item(
            wallet::CompactBlock {
                height,
                block_hash: block_hash(height),
                previous_block_hash: block_hash(height.saturating_sub(1)),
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
                        .unary(VisibleTip, request)
                        .await
                }
                "/zinder.v1.wallet.WalletQuery/SettledTipBlock" => {
                    tonic::server::Grpc::new(tonic_prost::ProstCodec::default())
                        .unary(SettledTip, request)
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

#[derive(Clone, Copy)]
struct VisibleTip;

impl UnaryService<wallet::VisibleTipBlockRequest> for VisibleTip {
    type Response = wallet::VisibleTipBlockResponse;
    type Future = Ready<std::result::Result<Response<Self::Response>, Status>>;

    fn call(&mut self, _: Request<wallet::VisibleTipBlockRequest>) -> Self::Future {
        ready(Ok(Response::new(wallet::VisibleTipBlockResponse {
            chain_view: Some(chain_view()),
            visible_tip_block: Some(wallet::BlockId {
                height: VISIBLE_TIP,
                block_hash: block_hash(VISIBLE_TIP),
            }),
        })))
    }
}

#[derive(Clone, Copy)]
struct SettledTip;

impl UnaryService<wallet::SettledTipBlockRequest> for SettledTip {
    type Response = wallet::SettledTipBlockResponse;
    type Future = Ready<std::result::Result<Response<Self::Response>, Status>>;

    fn call(&mut self, request: Request<wallet::SettledTipBlockRequest>) -> Self::Future {
        if request.into_inner().at_epoch_id != Some(EPOCH_ID) {
            return ready(Err(Status::failed_precondition("epoch not served")));
        }
        ready(Ok(Response::new(wallet::SettledTipBlockResponse {
            chain_view: Some(chain_view()),
            settled_tip_block: Some(wallet::BlockId {
                height: SETTLED_TIP,
                block_hash: block_hash(SETTLED_TIP),
            }),
        })))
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
        if !self.wide && start.abs_diff(end) >= zinder_proto::BOUNDED_RANGE_MAX_BLOCKS.get() {
            return ready(Err(Status::invalid_argument("block range too large")));
        }
        if request.at_epoch_id.is_some_and(|epoch| epoch != EPOCH_ID) {
            return ready(Err(Status::failed_precondition("epoch not served")));
        }
        let failure = self
            .failure
            .and_then(|(failing_start, failure)| (failing_start == start).then_some(failure));
        let header_view = match failure {
            Some(CallFailure::RefusesOpen) => {
                return ready(Err(zinder_proto::status_for_reason(
                    zinder_proto::v1::ops::ErrorReason::ChainEpochPinUnavailable,
                    "the pinned epoch is no longer retained",
                )));
            }
            Some(CallFailure::DropsBeforeHeader) => {
                let dropped = vec![Err(Status::unavailable("connection reset by peer"))];
                return ready(Ok(Response::new(futures_util::stream::iter(dropped))));
            }
            Some(CallFailure::OtherEpoch) => chain_view_reporting(EPOCH_ID + 1, SETTLED_TIP),
            Some(CallFailure::OtherSettledTip) => chain_view_reporting(EPOCH_ID, SETTLED_TIP - 1),
            Some(CallFailure::RepeatsWrongForkBlock) => {
                let chunks = [
                    wallet::CompactBlocksInRangeChunk {
                        body: Some(wallet::compact_blocks_in_range_chunk::Body::Header(
                            chain_view(),
                        )),
                    },
                    wrong_fork_chunk(start),
                    wrong_fork_chunk(start),
                ]
                .map(Ok)
                .to_vec();
                return ready(Ok(Response::new(futures_util::stream::iter(chunks))));
            }
            None => chain_view(),
        };
        let heights: Vec<u32> = if start <= end {
            (start..=end).collect()
        } else {
            (end..=start).rev().collect()
        };
        let header = wallet::CompactBlocksInRangeChunk {
            body: Some(wallet::compact_blocks_in_range_chunk::Body::Header(
                header_view,
            )),
        };
        let chunks = std::iter::once(header)
            .chain(heights.into_iter().map(block_chunk))
            .map(Ok)
            .collect::<Vec<_>>();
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
/// A later request refused because the pinned epoch left retention reports
/// that epoch's settled tip. The tip is a settlement cutoff, not the last
/// block sent: here it lies above every sent block, so a caller keeps all
/// of them and still reads the requested heights it did not receive.
#[tokio::test]
async fn a_failed_bounded_request_ends_the_range_once() -> Result<()> {
    let (index, mut requests) =
        RangeEndpoint::spawn(false, Some((1_001, CallFailure::RefusesOpen))).await?;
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
    let expected = zinder_client::BlockId::new(
        BlockHeight::new(SETTLED_TIP),
        zinder_core::wire::decode_rpc_block_hash_hex(&block_hash(SETTLED_TIP))?,
    );
    let zinder_client::IndexerError::CompactRangeEpochUnavailable { settled_tip } = failure else {
        return Err(eyre::eyre!("unexpected failure {failure:?}"));
    };
    assert_eq!(settled_tip, expected);
    let retained: Vec<_> = delivered
        .iter()
        .copied()
        .filter(|height| *height <= settled_tip.height.value())
        .collect();
    let unread: Vec<_> = (1..=RANGE_END)
        .filter(|height| !retained.contains(height))
        .collect();
    assert_eq!(retained, delivered);
    assert_eq!(unread, (1_001..=RANGE_END).collect::<Vec<_>>());
    assert_eq!(
        recorded(&mut requests),
        [(1, 1_000, Some(EPOCH_ID)), (1_001, 2_000, Some(EPOCH_ID))]
    );
    Ok(())
}

/// A later bounded call that fails before or at its header still reports the
/// range's settled tip, while the same failure on the first call, before any
/// block was sent, stays bare.
#[tokio::test]
async fn every_later_bounded_call_failure_reports_the_settled_tip() -> Result<()> {
    let expected = zinder_client::BlockId::new(
        BlockHeight::new(SETTLED_TIP),
        zinder_core::wire::decode_rpc_block_hash_hex(&block_hash(SETTLED_TIP))?,
    );
    for (failure, cause_field) in [
        (CallFailure::DropsBeforeHeader, None),
        (
            CallFailure::OtherEpoch,
            Some("chain_view.chain_epoch.chain_epoch_id"),
        ),
        (
            CallFailure::OtherSettledTip,
            Some("chain_view.chain_epoch.settled_tip"),
        ),
    ] {
        let (index, mut requests) = RangeEndpoint::spawn(false, Some((1_001, failure))).await?;
        let (delivered, error) = read_pinned_range(&index).await?;
        assert_eq!(delivered, (1..=1_000).collect::<Vec<_>>(), "{failure:?}");
        let zinder_client::IndexerError::CompactRangeInterrupted { settled_tip, cause } = &error
        else {
            return Err(eyre::eyre!("{failure:?} ended with {error:?}"));
        };
        assert_eq!(*settled_tip, expected, "{failure:?}");
        assert_eq!(
            error.compact_range_settled_tip(),
            cause_field.is_none().then_some(expected),
            "only a cause that kept the stream contract leaves a cutoff to keep by: {failure:?}"
        );
        match cause_field {
            None => assert!(
                matches!(
                    **cause,
                    zinder_client::IndexerError::ServiceUnavailable { .. }
                ),
                "{failure:?} cause {cause:?}"
            ),
            Some(field) => assert!(
                matches!(**cause, zinder_client::IndexerError::MalformedResponse { field: reported, .. } if reported == field),
                "{failure:?} cause {cause:?}"
            ),
        }
        assert_eq!(
            recorded(&mut requests),
            [(1, 1_000, Some(EPOCH_ID)), (1_001, 2_000, Some(EPOCH_ID))],
            "{failure:?}"
        );
    }

    let (index, _requests) =
        RangeEndpoint::spawn(false, Some((1, CallFailure::DropsBeforeHeader))).await?;
    let (delivered, error) = read_pinned_range(&index).await?;
    assert_eq!(delivered, Vec::<u32>::new());
    assert!(
        matches!(
            error,
            zinder_client::IndexerError::ServiceUnavailable { .. }
        ),
        "the first call's failure before any block stays bare: {error:?}"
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
            Some(ChainEpochId::new(EPOCH_ID)),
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

/// A later bounded call that breaks the stream contract after sending a
/// block yields no cutoff to keep blocks by.
///
/// The second call sends a matching header and a block from another fork at
/// height 1,001, below the range's settled tip, then repeats that height.
/// The repeat is a contract error carrying the range's settled tip for
/// diagnostics, but keeping sent blocks through that tip would keep the
/// wrong-fork block, so `compact_range_settled_tip` returns `None`.
#[tokio::test]
async fn a_contract_error_from_a_later_call_yields_no_cutoff_to_keep_by() -> Result<()> {
    let (index, _requests) =
        RangeEndpoint::spawn(false, Some((1_001, CallFailure::RepeatsWrongForkBlock))).await?;
    let mut blocks = index
        .compact_blocks_in_range(
            BlockHeightRange::inclusive(BlockHeight::new(1), BlockHeight::new(RANGE_END)),
            Some(ChainEpochId::new(EPOCH_ID)),
        )
        .await?;
    let mut sent = Vec::new();
    let error = loop {
        match futures_util::StreamExt::next(&mut blocks)
            .await
            .ok_or_eyre("the range ended without an error")?
        {
            Ok(block) => sent.push(block),
            Err(error) => break error,
        }
    };
    let wrong_fork = zinder_core::wire::decode_rpc_block_hash_hex(&wrong_fork_hash(1_001))?;
    assert_eq!(sent.len(), 1_001);
    assert!(
        sent.iter()
            .any(|block| block.height().value() == 1_001 && block.block_hash() == wrong_fork),
        "the offending call sent a wrong-fork block below the settled tip"
    );

    let zinder_client::IndexerError::CompactRangeInterrupted { settled_tip, cause } = &error else {
        return Err(eyre::eyre!("unexpected range end {error:?}"));
    };
    assert_eq!(settled_tip.height, BlockHeight::new(SETTLED_TIP));
    assert!(
        matches!(**cause, zinder_client::IndexerError::MalformedResponse { field, .. } if field == "compact_block.height"),
        "unexpected cause {cause:?}"
    );
    assert_eq!(error.compact_range_settled_tip(), None);
    assert_eq!(
        error.retry_policy(),
        zinder_client::RetryPolicy::ClientError
    );
    Ok(())
}
