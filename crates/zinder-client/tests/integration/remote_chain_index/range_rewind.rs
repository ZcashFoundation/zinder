//! Rewinding a compact-block range whose already-sent blocks a reorg
//! replaced.
//!
//! The endpoint serves branch A at epoch 7, settled through height 10, and
//! branch B at epoch 8, which forks from A at height 12 and is settled
//! through height 16. A range read at epoch 7 sends A's blocks through
//! height 14 and then ends, as a server does when the next block no longer
//! matches its epoch or as a dropped connection does.

use std::{
    convert::Infallible,
    future::{Ready, ready},
    task::{Context, Poll},
};

use eyre::{OptionExt as _, Result};
use futures_util::TryStreamExt as _;
use tokio::net::TcpListener;
use tokio_stream::wrappers::TcpListenerStream;
use tonic::{
    Request, Response, Status,
    body::Body,
    codegen::{BoxFuture, Service, http},
    server::{NamedService, ServerStreamingService, UnaryService},
    transport::Server,
};
use zinder_client::{
    BlockHeight, BlockHeightRange, BlockId, ChainEpochPin, ChainIndex, IndexerError, Network,
    RemoteChainIndex, RemoteOpenOptions, RetryPolicy,
};
use zinder_core::wire::decode_rpc_block_hash_hex;
use zinder_proto::v1::chain;
use zinder_proto::{
    status_with_reason_and_metadata,
    v1::{ops::ErrorReason, wallet},
    wire::encode_compact_range_settled_tip,
};

const OPENING_EPOCH: u64 = 7;
const REORGED_EPOCH: u64 = 8;
const SETTLED_TIP: u32 = 10;
const REORGED_SETTLED_TIP: u32 = 16;
const FORK_HEIGHT: u32 = 12;
const LAST_SENT: u32 = 14;
const TIP: u32 = 20;

/// How the endpoint ends a range read at the opening epoch.
#[derive(Clone, Copy)]
enum OpeningEnd {
    Reports(BlockId),
    Silent,
    /// A transport failure without Zinder error details, as a dropped
    /// connection ends it.
    Disconnects,
}

#[derive(Clone, Copy)]
struct ReorgedEndpoint(OpeningEnd);

fn hash_hex(epoch: u64, height: u32) -> String {
    let branch = if epoch == REORGED_EPOCH && height >= FORK_HEIGHT {
        1_u64 << 40
    } else {
        0
    };
    format!("{:064x}", branch + u64::from(height))
}

fn block_id(epoch: u64, height: u32) -> Result<BlockId> {
    Ok(BlockId::new(
        BlockHeight::new(height),
        decode_rpc_block_hash_hex(&hash_hex(epoch, height))?,
    ))
}

fn opening_pin() -> Result<ChainEpochPin> {
    let tip = block_id(OPENING_EPOCH, TIP)?;
    Ok(ChainEpochPin::new(tip.height, tip.hash))
}

fn branch(epoch: u64, heights: std::ops::RangeInclusive<u32>) -> Result<Vec<BlockId>> {
    heights.map(|height| block_id(epoch, height)).collect()
}

fn chain_view(epoch: u64) -> chain::ChainView {
    let tip = |height| chain::BlockId {
        height,
        block_hash: hash_hex(epoch, height),
    };
    chain::ChainView {
        chain_epoch: Some(chain::ChainEpoch {
            chain_epoch_id: epoch,
            network_name: zinder_core::wire::encode_zinder_native_chain_name(Network::ZcashRegtest)
                .to_owned(),
            artifact_schema_version: 1,
            created_at_unix_millis: 1_774_670_400_000,
            visible_tip: Some(tip(TIP)),
            settled_tip: Some(tip(if epoch == REORGED_EPOCH {
                REORGED_SETTLED_TIP
            } else {
                SETTLED_TIP
            })),
            sapling_commitment_tree_size: 0,
            orchard_commitment_tree_size: 0,
            ironwood_commitment_tree_size: 0,
        }),
        upstream_tip: None,
        materialized_views: None,
    }
}

fn block_chunk(epoch: u64, height: u32) -> wallet::CompactBlocksInRangeChunk {
    wallet::CompactBlocksInRangeChunk {
        body: Some(wallet::compact_blocks_in_range_chunk::Body::Item(
            wallet::CompactBlock {
                height,
                block_hash: hash_hex(epoch, height),
                previous_block_hash: hash_hex(epoch, height.saturating_sub(1)),
                block_time_unix_seconds: height,
                transactions: Vec::new(),
                chain_metadata: Some(wallet::CompactChainMetadata::default()),
            },
        )),
    }
}

impl ReorgedEndpoint {
    async fn spawn(named: OpeningEnd) -> Result<RemoteChainIndex> {
        let listener = TcpListener::bind("127.0.0.1:0").await?;
        let endpoint = format!("http://{}", listener.local_addr()?);
        tokio::spawn(
            Server::builder()
                .add_service(Self(named))
                .serve_with_incoming(TcpListenerStream::new(listener)),
        );
        Ok(RemoteChainIndex::connect(RemoteOpenOptions {
            endpoint,
            network: Network::ZcashRegtest,
        })?)
    }

    fn opening_end(self) -> Status {
        let settled_tip = match self.0 {
            OpeningEnd::Reports(settled_tip) => Some(settled_tip),
            OpeningEnd::Silent => None,
            OpeningEnd::Disconnects => return Status::unavailable("connection reset by peer"),
        };
        status_with_reason_and_metadata(
            ErrorReason::ChainEpochPinUnavailable,
            "the chain changed above the settled tip",
            tonic_types::ErrorDetails::new(),
            settled_tip
                .into_iter()
                .flat_map(encode_compact_range_settled_tip),
        )
    }
}

impl NamedService for ReorgedEndpoint {
    const NAME: &'static str = wallet::wallet_query_server::SERVICE_NAME;
}

impl Service<http::Request<Body>> for ReorgedEndpoint {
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
                        .unary(VisibleTipPinServerInfo, request)
                        .await
                }
                "/zinder.v1.wallet.WalletQuery/VisibleTipBlock" => {
                    tonic::server::Grpc::new(tonic_prost::ProstCodec::default())
                        .unary(ReorgedTip, request)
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

/// Server info of a reader that serves visible-tip pins.
#[derive(Clone, Copy)]
struct VisibleTipPinServerInfo;

impl UnaryService<wallet::ServerInfoRequest> for VisibleTipPinServerInfo {
    type Response = wallet::ServerInfoResponse;
    type Future = Ready<std::result::Result<Response<Self::Response>, Status>>;

    fn call(&mut self, _: Request<wallet::ServerInfoRequest>) -> Self::Future {
        ready(Ok(Response::new(
            super::super::visible_tip_pin_server_info(),
        )))
    }
}

/// The visible tip after the reorg, which a new snapshot captures.
#[derive(Clone, Copy)]
struct ReorgedTip;

impl UnaryService<wallet::VisibleTipBlockRequest> for ReorgedTip {
    type Response = wallet::VisibleTipBlockResponse;
    type Future = Ready<std::result::Result<Response<Self::Response>, Status>>;

    fn call(&mut self, _: Request<wallet::VisibleTipBlockRequest>) -> Self::Future {
        ready(Ok(Response::new(wallet::VisibleTipBlockResponse {
            chain_view: Some(chain_view(REORGED_EPOCH)),
            visible_tip_block: Some(chain::BlockId {
                height: TIP,
                block_hash: hash_hex(REORGED_EPOCH, TIP),
            }),
        })))
    }
}

type RangeChunks = futures_util::stream::Iter<
    std::vec::IntoIter<std::result::Result<wallet::CompactBlocksInRangeChunk, Status>>,
>;

impl ServerStreamingService<wallet::CompactBlocksInRangeRequest> for ReorgedEndpoint {
    type Response = wallet::CompactBlocksInRangeChunk;
    type ResponseStream = RangeChunks;
    type Future = Ready<std::result::Result<Response<Self::ResponseStream>, Status>>;

    fn call(&mut self, request: Request<wallet::CompactBlocksInRangeRequest>) -> Self::Future {
        let request = request.into_inner();
        let epoch = match request.at_visible_tip {
            Some(tip) if tip.block_hash == hash_hex(REORGED_EPOCH, TIP) => REORGED_EPOCH,
            Some(_) | None => OPENING_EPOCH,
        };
        let last = if epoch == OPENING_EPOCH {
            request.end_height.min(LAST_SENT)
        } else {
            request.end_height
        };
        let header = wallet::CompactBlocksInRangeChunk {
            body: Some(wallet::compact_blocks_in_range_chunk::Body::Header(
                chain_view(epoch),
            )),
        };
        let mut chunks: Vec<_> = std::iter::once(header)
            .chain((request.start_height..=last).map(|height| block_chunk(epoch, height)))
            .map(Ok)
            .collect();
        if last < request.end_height {
            chunks.push(Err(self.opening_end()));
        }
        ready(Ok(Response::new(futures_util::stream::iter(chunks))))
    }
}

/// Reads heights 1 through the tip until the range ends, returning the
/// blocks it sent and its error. An unpinned range opens at the opening
/// epoch, as the endpoint's current epoch when the call starts.
async fn read_opening_range(
    index: &RemoteChainIndex,
    at_epoch: Option<ChainEpochPin>,
) -> Result<(Vec<BlockId>, IndexerError)> {
    let mut blocks = index
        .compact_blocks_in_range(
            BlockHeightRange::inclusive(BlockHeight::new(1), BlockHeight::new(TIP)),
            at_epoch,
        )
        .await?;
    let mut sent = Vec::new();
    loop {
        match futures_util::StreamExt::next(&mut blocks)
            .await
            .ok_or_eyre("the range ended without its error")?
        {
            Ok(block) => sent.push(BlockId::new(block.height(), block.block_hash())),
            Err(error) => return Ok((sent, error)),
        }
    }
}

/// Resumes as the range contract says: keeps the sent blocks at or below
/// `settled_tip` and reads every other requested height from a new snapshot.
async fn resume(
    index: &RemoteChainIndex,
    sent: Vec<BlockId>,
    settled_tip: BlockId,
) -> Result<Vec<BlockId>> {
    let mut scanned: Vec<_> = sent
        .into_iter()
        .filter(|block| block.height <= settled_tip.height)
        .collect();
    let first_unkept = scanned.last().map_or(1, |kept| kept.height.value() + 1);
    let snapshot = index.snapshot().await?;
    let rest: Vec<_> = snapshot
        .compact_blocks_in_range(BlockHeightRange::inclusive(
            BlockHeight::new(first_unkept),
            BlockHeight::new(TIP),
        ))
        .await?
        .try_collect()
        .await?;
    scanned.extend(
        rest.iter()
            .map(|block| BlockId::new(block.height(), block.block_hash())),
    );
    Ok(scanned)
}

/// An unpinned range that a dropped connection ends still reports the
/// cutoff of the epoch it opened on.
///
/// The newer epoch settles through height 16, past the sent blocks at
/// heights 12 through 14 that its fork replaced, so a caller that took the
/// newer cutoff would keep them. Resuming from the range's own cutoff ends
/// on the replacement branch.
#[tokio::test]
async fn a_dropped_unpinned_range_reports_its_opening_cutoff() -> Result<()> {
    let index = ReorgedEndpoint::spawn(OpeningEnd::Disconnects).await?;
    let (sent, error) = read_opening_range(&index, None).await?;
    assert_eq!(sent, branch(OPENING_EPOCH, 1..=LAST_SENT)?);
    let IndexerError::CompactRangeInterrupted { settled_tip, cause } = &error else {
        return Err(eyre::eyre!("unexpected range end {error:?}"));
    };
    assert_eq!(*settled_tip, block_id(OPENING_EPOCH, SETTLED_TIP)?);
    assert!(matches!(**cause, IndexerError::ServiceUnavailable { .. }));
    assert_eq!(error.retry_policy(), RetryPolicy::RefreshChainEpoch);
    assert_eq!(cause.retry_policy(), RetryPolicy::RetryWithBackoff);
    assert_eq!(error.compact_range_settled_tip(), Some(*settled_tip));

    let newer_cutoff = index.snapshot().await?.chain_epoch().settled_tip_height;
    assert_eq!(newer_cutoff, BlockHeight::new(REORGED_SETTLED_TIP));
    let reorged = branch(REORGED_EPOCH, 1..=TIP)?;
    assert!(
        sent.iter()
            .any(|block| block.height <= newer_cutoff && !reorged.contains(block)),
        "the newer cutoff would keep a block the fork replaced"
    );
    assert_eq!(resume(&index, sent, *settled_tip).await?, reorged);
    Ok(())
}

/// A client that follows the rewind contract ends on the replacement
/// branch alone, although the range had sent blocks the reorg replaced.
#[tokio::test]
async fn rewinding_to_the_settled_tip_ends_on_one_branch() -> Result<()> {
    let index =
        ReorgedEndpoint::spawn(OpeningEnd::Reports(block_id(OPENING_EPOCH, SETTLED_TIP)?)).await?;
    let (sent, error) = read_opening_range(&index, Some(opening_pin()?)).await?;
    assert_eq!(sent, branch(OPENING_EPOCH, 1..=LAST_SENT)?);
    assert!(
        !sent.contains(&block_id(REORGED_EPOCH, FORK_HEIGHT)?),
        "the reorg replaces blocks the range already sent"
    );
    let IndexerError::CompactRangeEpochUnavailable { settled_tip } = error else {
        return Err(eyre::eyre!("unexpected range end {error:?}"));
    };
    assert_eq!(settled_tip, block_id(OPENING_EPOCH, SETTLED_TIP)?);
    assert_eq!(error.retry_policy(), RetryPolicy::RefreshChainEpoch);

    let scanned = resume(&index, sent, settled_tip).await?;
    assert_eq!(scanned, branch(REORGED_EPOCH, 1..=TIP)?);
    Ok(())
}

#[tokio::test]
async fn missing_settled_tip_after_the_header_is_malformed() -> Result<()> {
    let index = ReorgedEndpoint::spawn(OpeningEnd::Silent).await?;
    let (_, error) = read_opening_range(&index, Some(opening_pin()?)).await?;
    assert!(matches!(
        error,
        IndexerError::MalformedResponse {
            field: "error_info.metadata.settled_tip",
            ..
        }
    ));
    Ok(())
}

/// A server that reports a settled tip other than the header epoch's breaks
/// the contract.
#[tokio::test]
async fn a_reported_settled_tip_off_the_header_is_malformed() -> Result<()> {
    let index =
        ReorgedEndpoint::spawn(OpeningEnd::Reports(block_id(OPENING_EPOCH, LAST_SENT)?)).await?;
    let (_, error) = read_opening_range(&index, Some(opening_pin()?)).await?;
    assert!(
        matches!(error, IndexerError::MalformedResponse { field, .. } if field == "error_info.metadata.settled_tip"),
        "unexpected range end {error:?}"
    );
    Ok(())
}

/// What the dispatcher in the error vocabulary chooses for an error.
#[derive(Debug, Eq, PartialEq)]
enum Recovery {
    /// Retry the same request after a backoff.
    RetrySameRequest,
    /// Read the current epoch again and restart, after the cause's backoff
    /// when it asks for one, keeping only blocks at or below `settled_tip`.
    RestartAtCurrentEpoch {
        back_off_first: bool,
        settled_tip: Option<BlockId>,
    },
    /// Stop under any other policy.
    Stop(RetryPolicy),
}

/// The dispatcher `docs/reference/error-vocabulary.md` documents.
fn dispatch(error: &IndexerError) -> Recovery {
    let policy = error.retry_policy();
    if policy == RetryPolicy::RetryWithBackoff {
        Recovery::RetrySameRequest
    } else if policy == RetryPolicy::RefreshChainEpoch {
        Recovery::RestartAtCurrentEpoch {
            back_off_first: matches!(
                error,
                IndexerError::CompactRangeInterrupted { cause, .. }
                    if cause.retry_policy() == RetryPolicy::RetryWithBackoff
            ),
            settled_tip: error.compact_range_settled_tip(),
        }
    } else {
        Recovery::Stop(policy)
    }
}

/// The documented dispatcher sends a dropped pinned range to a new snapshot,
/// not back to its pin.
///
/// The range sent blocks of the opening epoch above its settled tip, a reorg
/// replaced them, and the connection dropped. The old pin still serves the
/// replaced branch while it is retained, so retrying the same request would
/// mix branches; the dispatcher backs off, then resumes from a new snapshot
/// and ends on the replacement branch.
#[tokio::test]
async fn the_documented_dispatcher_resumes_a_dropped_pinned_range_at_a_new_epoch() -> Result<()> {
    let index = ReorgedEndpoint::spawn(OpeningEnd::Disconnects).await?;
    let opening = Some(opening_pin()?);
    let (sent, error) = read_opening_range(&index, opening).await?;

    let recovery = dispatch(&error);
    assert_eq!(
        recovery,
        Recovery::RestartAtCurrentEpoch {
            back_off_first: true,
            settled_tip: Some(block_id(OPENING_EPOCH, SETTLED_TIP)?),
        }
    );
    let retried: Vec<_> = futures_util::StreamExt::collect::<Vec<_>>(
        index
            .compact_blocks_in_range(
                BlockHeightRange::inclusive(
                    BlockHeight::new(SETTLED_TIP + 1),
                    BlockHeight::new(LAST_SENT),
                ),
                opening,
            )
            .await?,
    )
    .await
    .into_iter()
    .collect::<std::result::Result<_, _>>()?;
    let reorged = branch(REORGED_EPOCH, 1..=TIP)?;
    assert!(
        retried
            .iter()
            .any(|block| !reorged.contains(&BlockId::new(block.height(), block.block_hash()))),
        "the old pin still serves the replaced branch"
    );

    let Recovery::RestartAtCurrentEpoch {
        settled_tip: Some(settled_tip),
        ..
    } = recovery
    else {
        return Err(eyre::eyre!("the dispatcher did not restart the range"));
    };
    assert_eq!(resume(&index, sent, settled_tip).await?, reorged);
    Ok(())
}
