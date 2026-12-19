//! Writer-attested freshness and data coverage on `ExplorerQuery` chain views.
//!
//! Handlers build each response from the chain epoch it answers at. Just
//! before it answers, the adapter stamps every response that names an epoch
//! with:
//!
//! - the canonical writer's current freshness attestation, which a
//!   `PostgreSQL` store serves from the row its writer publishes to
//!   `writer_freshness`, or else the deployment's `ChainIndex` endpoint
//!   relays;
//! - the data coverage stated for exactly the response's epoch, by the
//!   Explorer's canonical reader or else by the `ChainIndex` endpoint.
//!
//! A response stamped from neither freshness source carries no attestation,
//! which clients read as `Unknown`, and a response without coverage covers
//! no data class.

use std::future::Future;
use std::sync::Arc;
use std::time::{Duration, Instant};

use arc_swap::ArcSwapOption;
use parking_lot::Mutex;
use tokio::sync::OnceCell;
use tonic::Request;
use zinder_core::{ChainCoverage, ChainEpoch, ChainFreshness};
use zinder_postgres::PostgresMempoolReader;
use zinder_proto::v1::chain::{self, SettledTipBlockRequest};
use zinder_proto::v1::explorer;
use zinder_proto::wire::{
    chain_coverage_from_message, chain_coverage_message, chain_epoch_from_message,
    chain_freshness_message, decode_chain_freshness,
};
use zinder_query::canonical_coverage_part;
use zinder_runtime::LazyZinderGrpcChannel;

use super::adapter::connect_wallet_client;
use super::canonical_read::ExplorerCanonicalSource;
use super::chain_epoch::within_wallet_query_deadline;

/// How long one read of the attestation and coverage serves responses at the
/// same epoch.
///
/// The time since the read is added to the attestation's age. Responses at
/// an epoch whose read is in flight await that read instead of starting
/// another. A source that timed out stays unknown for this long too, so a
/// stalled source delays at most one round of responses in each interval.
const STAMP_REUSE: Duration = Duration::from_millis(500);

/// Longest a response waits on one source of its stamp. A source slower than
/// this, such as a stalled `ChainIndex` or database, leaves that part of the
/// stamp unknown rather than holding back the answer.
const SOURCE_READ_TIMEOUT: Duration = Duration::from_millis(500);

/// Age past which an attestation reads as `Unknown`, the bound a query
/// applies with its default `FollowBlocks` idle interval. The stamp applies
/// it again after adding the time a reused read has been held.
const FRESHNESS_MAX_AGE: Duration = Duration::from_secs(20);

/// The `PostgreSQL` reader of the admitted store's writer attestation, which
/// the runtime replaces when it reopens the store.
pub(crate) type PostgresWriterFreshnessSlot = Arc<ArcSwapOption<PostgresMempoolReader>>;

/// The sources a stamp reads: the deployment's `ChainIndex` endpoint, which
/// relays the attestation when no `PostgreSQL` store attests, and the
/// Explorer's canonical source, which states coverage.
#[derive(Clone, Copy)]
pub(crate) struct StampSources<'a> {
    pub(crate) chain_index: Option<&'a LazyZinderGrpcChannel>,
    pub(crate) canonical: Option<&'a ExplorerCanonicalSource>,
}

/// Stamps the writer's freshness attestation and the reader's coverage on
/// response chain views.
#[derive(Clone, Default)]
pub(crate) struct ChainViewStamp {
    postgres: Option<PostgresWriterFreshnessSlot>,
    state: Arc<Mutex<StampState>>,
}

#[derive(Default)]
struct StampState {
    cached: Option<CachedStamp>,
    /// The read in flight and its epoch, which responses at that epoch share.
    refreshing: Option<(ChainEpoch, Arc<OnceCell<CachedStamp>>)>,
}

/// One read of the stamp's sources, reused for [`STAMP_REUSE`].
#[derive(Clone, Copy)]
struct CachedStamp {
    chain_epoch: ChainEpoch,
    /// The attestation, and when its source answered, from which it ages.
    freshness: Option<(ChainFreshness, Instant)>,
    coverage: Option<ChainCoverage>,
    cached_at: Instant,
}

impl CachedStamp {
    /// Returns the attestation aged to now, which reads as `Unknown` once
    /// older than [`FRESHNESS_MAX_AGE`].
    fn freshness_now(&self) -> Option<ChainFreshness> {
        self.freshness.map(|(mut freshness, read_at)| {
            freshness.age = freshness
                .age
                .map(|age| age.saturating_add(read_at.elapsed()));
            freshness.expire_after(FRESHNESS_MAX_AGE)
        })
    }
}

/// What the `ChainIndex` endpoint states in its current chain view.
struct RelayedView {
    freshness: Option<ChainFreshness>,
    coverage: Option<ChainCoverage>,
}

impl ChainViewStamp {
    /// Reads the attestation from the `PostgreSQL` store in `slot` instead of
    /// a `ChainIndex` endpoint.
    pub(crate) fn from_postgres(slot: PostgresWriterFreshnessSlot) -> Self {
        Self {
            postgres: Some(slot),
            state: Arc::default(),
        }
    }

    /// Stamps `response`'s chain view, when it names a chain epoch.
    pub(crate) async fn stamp<T: CarriesChainView>(
        &self,
        sources: StampSources<'_>,
        mut response: T,
    ) -> T {
        let Some(chain_view) = response.chain_view_mut() else {
            return response;
        };
        let Some(chain_epoch) = chain_view
            .chain_epoch
            .clone()
            .and_then(|message| chain_epoch_from_message(message).ok())
        else {
            return response;
        };
        let stamp = self.stamp_at(sources, chain_epoch).await;
        if let Some(freshness) = stamp.freshness_now() {
            chain_view.freshness = Some(chain_freshness_message(&freshness));
        }
        if let Some(coverage) = stamp.coverage {
            chain_view.coverage = Some(chain_coverage_message(&coverage));
        }
        response
    }

    async fn stamp_at(&self, sources: StampSources<'_>, chain_epoch: ChainEpoch) -> CachedStamp {
        let refresh = {
            let mut state = self.state.lock();
            if let Some(cached) = state.cached
                && cached.chain_epoch == chain_epoch
                && cached.cached_at.elapsed() < STAMP_REUSE
            {
                return cached;
            }
            match &state.refreshing {
                Some((epoch, refresh)) if *epoch == chain_epoch => Arc::clone(refresh),
                _ => {
                    let refresh = Arc::new(OnceCell::new());
                    state.refreshing = Some((chain_epoch, Arc::clone(&refresh)));
                    refresh
                }
            }
        };
        // A waiter whose request is dropped hands the read to the next one.
        // Boxed so every handler's future does not carry the reads' state.
        let stamp = *refresh
            .get_or_init(|| async {
                let (freshness, coverage) = Box::pin(self.read_stamp(sources, &chain_epoch)).await;
                CachedStamp {
                    chain_epoch,
                    freshness,
                    coverage,
                    cached_at: Instant::now(),
                }
            })
            .await;
        let mut state = self.state.lock();
        if state
            .refreshing
            .as_ref()
            .is_some_and(|(_, current)| Arc::ptr_eq(current, &refresh))
        {
            state.refreshing = None;
            state.cached = Some(stamp);
        }
        stamp
    }

    async fn read_stamp(
        &self,
        sources: StampSources<'_>,
        chain_epoch: &ChainEpoch,
    ) -> (Option<(ChainFreshness, Instant)>, Option<ChainCoverage>) {
        let postgres = async {
            let slot = self.postgres.as_ref()?;
            let freshness = within_source_timeout(postgres_freshness(slot))
                .await
                .unwrap_or_else(ChainFreshness::unknown);
            Some((freshness, Instant::now()))
        };
        let relayed = async {
            let view = within_source_timeout(relayed_view(sources.chain_index?, chain_epoch))
                .await
                .flatten()?;
            Some((view, Instant::now()))
        };
        let canonical = async {
            within_source_timeout(sources.canonical?.coverage_at(chain_epoch))
                .await
                .flatten()
        };
        let (postgres, relayed, canonical) = tokio::join!(postgres, relayed, canonical);
        let (relayed_freshness, relayed_coverage) =
            relayed.map_or((None, None), |(view, read_at)| {
                (
                    view.freshness.map(|freshness| (freshness, read_at)),
                    view.coverage,
                )
            });
        (
            postgres.or(relayed_freshness),
            canonical.or(relayed_coverage),
        )
    }
}

async fn within_source_timeout<T>(read: impl Future<Output = T>) -> Option<T> {
    tokio::time::timeout(SOURCE_READ_TIMEOUT, read).await.ok()
}

/// Reads the `PostgreSQL` writer's attestation. A store not yet admitted, a
/// failed read, or a store whose writer has published nothing reads as
/// `Unknown`.
async fn postgres_freshness(slot: &PostgresWriterFreshnessSlot) -> ChainFreshness {
    let Some(reader) = slot.load_full() else {
        return ChainFreshness::unknown();
    };
    match reader.writer_freshness().await {
        Ok(Some(freshness)) => freshness,
        Ok(None) => ChainFreshness::unknown(),
        Err(error) => {
            tracing::debug!(%error, "could not read postgres writer freshness");
            ChainFreshness::unknown()
        }
    }
}

/// Relays the `ChainIndex` endpoint's current chain view on `chain_epoch`'s
/// network.
///
/// The view carries the writer attestation, and the coverage of the
/// canonical classes when the endpoint reads exactly `chain_epoch`. The
/// endpoint also states its transparent address index, which the Explorer
/// does not read: its address reads come from its own views. The
/// endpoint stamps its current attestation on every response, so the call
/// does not pin `chain_epoch`, which the endpoint may not retain yet or any
/// longer. `SettledTipBlock` answers while the writer holds below an
/// undecodable upgrade, so a `Parked` attestation still reaches clients.
async fn relayed_view(
    channel: &LazyZinderGrpcChannel,
    chain_epoch: &ChainEpoch,
) -> Option<RelayedView> {
    let mut client = connect_wallet_client(channel).await.ok()?;
    let response = within_wallet_query_deadline(
        "SettledTipBlock",
        client.settled_tip_block(Request::new(SettledTipBlockRequest::default())),
    )
    .await
    .ok()?
    .ok()?
    .into_inner();
    let chain_view = response.chain_view?;
    let answered = chain_epoch_from_message(chain_view.chain_epoch?).ok()?;
    if answered.network != chain_epoch.network {
        return None;
    }
    let reads_response_epoch = answered.id == chain_epoch.id
        && chain_epoch.pin().names(&answered)
        && answered.settled_tip_height == chain_epoch.settled_tip_height
        && answered.settled_tip_hash == chain_epoch.settled_tip_hash;
    let coverage = chain_view
        .coverage
        .filter(|_| reads_response_epoch)
        .and_then(|coverage| chain_coverage_from_message(&coverage).ok())
        .map(canonical_coverage_part)
        .filter(|coverage| coverage.check_against(chain_epoch).is_ok());
    Some(RelayedView {
        freshness: chain_view
            .freshness
            .and_then(|freshness| decode_chain_freshness(&freshness).ok()),
        coverage,
    })
}

/// A response that may carry a chain view.
pub(crate) trait CarriesChainView {
    /// Returns the response's chain view, when it carries one.
    fn chain_view_mut(&mut self) -> Option<&mut chain::ChainView>;
}

impl<M: CarriesChainView> CarriesChainView for tonic::Response<M> {
    fn chain_view_mut(&mut self) -> Option<&mut chain::ChainView> {
        self.get_mut().chain_view_mut()
    }
}

macro_rules! explorer_chain_view {
    ($($message:ident),+ $(,)?) => {$(
        impl CarriesChainView for explorer::$message {
            fn chain_view_mut(&mut self) -> Option<&mut chain::ChainView> {
                self.freshness
                    .as_mut()
                    .and_then(|freshness| freshness.chain_view.as_mut())
            }
        }
    )+};
}

explorer_chain_view!(
    TransactionDetailResponse,
    BlockSummariesInRangeResponse,
    BlockProductionSeriesResponse,
    BlockProductionInTimeRangeResponse,
    BlockActivityDistributionResponse,
    TransactionComponentSummaryResponse,
    TransparentAddressRankingResponse,
    BlockDetailResponse,
    BlockTransactionsResponse,
    SearchResponse,
    CommitmentRootSearchResponse,
    MempoolSummaryResponse,
    MempoolSnapshotResponse,
    MempoolActivityResponse,
    TransparentAddressActivityResponse,
    TransparentAddressDeltasResponse,
    FeeSummaryResponse,
    ConventionalFeeDistributionResponse,
    PaidFeeDistributionResponse,
    ValuePoolSummaryResponse,
    NetworkUpgradeStatusResponse,
    ValuePoolFlowHistoryResponse,
    ValuePoolFlowEventsInRangeResponse,
    ValuePoolFlowSummaryResponse,
    ValuePoolFlowAmountThresholdSummaryResponse,
    ValuePoolFlowRoundedAmountSummaryResponse,
    ValuePoolBalanceHistoryResponse,
    ChainReorgHistoryResponse,
    DisplacedBlockHistoryResponse,
    DisplacedBlockDetailResponse,
    MempoolEventCountsResponse,
    RecentTransactionsChunk,
    TransactionHistoryResponse,
    OverviewSnapshotResponse,
    MigrationOverviewResponse,
    MigrationCohortsResponse,
    MigrationDenominationsResponse,
);

#[cfg(test)]
mod tests {
    use std::time::SystemTime;

    use tokio::net::TcpListener;
    use zinder_core::{
        ArtifactSchemaVersion, BlockHash, BlockHeight, BlockId, ChainEpochId, ChainFreshnessState,
        ChainTipMetadata, Network, UnixTimestampMillis, UpstreamHeights,
    };
    use zinder_store::chain_view_message;

    use super::*;

    fn regtest_epoch() -> ChainEpoch {
        ChainEpoch {
            id: ChainEpochId::new(7),
            network: Network::ZcashRegtest,
            visible_tip_height: BlockHeight::new(3),
            visible_tip_hash: BlockHash::from_bytes([3; 32]),
            settled_tip_height: BlockHeight::new(2),
            settled_tip_hash: BlockHash::from_bytes([2; 32]),
            artifact_schema_version: ArtifactSchemaVersion::new(1),
            tip_metadata: ChainTipMetadata::empty(),
            created_at: UnixTimestampMillis::new(1),
        }
    }

    fn block_detail_at(chain_epoch: ChainEpoch) -> explorer::BlockDetailResponse {
        explorer::BlockDetailResponse {
            freshness: Some(explorer::ExplorerFreshness {
                chain_view: Some(chain_view_message(chain_epoch)),
                ..explorer::ExplorerFreshness::default()
            }),
            ..explorer::BlockDetailResponse::default()
        }
    }

    #[tokio::test]
    async fn a_stalled_chain_index_leaves_freshness_unknown_without_holding_the_response()
    -> eyre::Result<()> {
        // The listener completes TCP connections but never answers.
        let stalled = TcpListener::bind("127.0.0.1:0").await?;
        let chain_index =
            LazyZinderGrpcChannel::new(format!("http://{}", stalled.local_addr()?), None);
        let chain_epoch = regtest_epoch();
        let sources = StampSources {
            chain_index: Some(&chain_index),
            canonical: None,
        };

        let started = Instant::now();
        let stamped = ChainViewStamp::default()
            .stamp(sources, block_detail_at(chain_epoch))
            .await;

        assert!(started.elapsed() < SOURCE_READ_TIMEOUT * 4);
        let chain_view = stamped
            .freshness
            .and_then(|freshness| freshness.chain_view)
            .ok_or_else(|| eyre::eyre!("the stamp dropped the chain view"))?;
        assert_eq!(chain_view.freshness, None);
        assert_eq!(chain_view.coverage, None);
        drop(stalled);
        Ok(())
    }

    #[test]
    fn a_reused_attestation_ages_and_expires_past_the_bound() -> eyre::Result<()> {
        let read_at = Instant::now()
            .checked_sub(Duration::from_millis(300))
            .ok_or_else(|| eyre::eyre!("the monotonic clock started less than 300 ms ago"))?;
        let held = |age| CachedStamp {
            chain_epoch: regtest_epoch(),
            freshness: Some((
                ChainFreshness::observed(
                    ChainFreshnessState::Current,
                    SystemTime::UNIX_EPOCH,
                    age,
                    Some(BlockId::new(
                        BlockHeight::new(3),
                        BlockHash::from_bytes([3; 32]),
                    )),
                    UpstreamHeights::default(),
                ),
                read_at,
            )),
            coverage: None,
            cached_at: Instant::now(),
        };

        let young = held(Duration::from_secs(1))
            .freshness_now()
            .ok_or_else(|| eyre::eyre!("aging dropped the attestation"))?;
        assert_eq!(young.state, ChainFreshnessState::Current);
        assert!(young.age >= Some(Duration::from_millis(1_300)));

        let near_the_bound = FRESHNESS_MAX_AGE.saturating_sub(Duration::from_millis(100));
        let expired = held(near_the_bound)
            .freshness_now()
            .ok_or_else(|| eyre::eyre!("aging dropped the attestation"))?;
        assert_eq!(expired.state, ChainFreshnessState::Unknown);
        assert_eq!(expired.confirmed_block, None);
        Ok(())
    }
}
