//! Shared builders for the cross-cutting [`ExplorerFreshness`] envelope.
//!
//! Every explorer handler folds the same upstream tip into the
//! `chain_view.upstream_tip` axis of its freshness envelope before
//! responding. The adapter owns one cached [`UpstreamHealthSnapshot`]
//! (refreshed by a background probe) and shares it with every handler through
//! an [`UpstreamObservationCache`] handle.
//!
//! Per ADR-0019 the axis is optional: a response that fires before the first
//! probe completes carries `chain_view.upstream_tip = None`. Consumers treat
//! absence as "unknown", not zero.

use std::sync::Arc;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use prost::Message as _;
use tokio::sync::RwLock;
use tokio::task::JoinHandle;
use tokio_util::sync::CancellationToken;
use tonic::Status;
use zinder_materialized_views::{
    BLOCK_SUMMARY_COLUMN_FAMILY, BLOCK_SUMMARY_CONSUMER_NAME, BlockSummaryConsumer,
    MaterializedViewStore,
};

use super::canonical_read::SharedCanonicalSecondary;
use super::chain_epoch::epoch_block;
use super::error::ExplorerError;
use parking_lot::RwLockWriteGuard;
use zinder_core::wire::encode_rpc_block_hash_hex;
use zinder_core::{BlockHeight, ChainEpoch};
use zinder_materialized_views::MATERIALIZED_VIEW_CATCH_UP_SETTLE_WAIT;
use zinder_proto::v1::explorer::{BlockSummaryRecord, ExplorerFreshness};
use zinder_proto::v1::wallet::{
    self, ChainView, IndexedTip, MaterializedViewHealth, MaterializedViewStatus, UpstreamTip,
    block_selector, wallet_query_client::WalletQueryClient,
};
use zinder_runtime::AuthenticatedChannel;
use zinder_source::{NodeSource, UpstreamHealthSnapshot};
use zinder_store::{CanonicalStoreError, RocksDbCanonicalSecondary, chain_epoch_message};

/// Shared, lock-protected handle to the most recent
/// [`UpstreamHealthSnapshot`] the adapter has observed.
///
/// Cloned cheaply (it is `Arc<RwLock<_>>` inside) and passed into every
/// handler so the response builder can read the cached snapshot without
/// hitting the upstream node on the request path. Updated only by the
/// background probe task spawned by
/// [`spawn_upstream_observation_probe_task`].
#[derive(Clone, Debug, Default)]
pub(crate) struct UpstreamObservationCache {
    inner: Arc<RwLock<Option<UpstreamHealthSnapshot>>>,
}

impl UpstreamObservationCache {
    /// Returns a fresh empty cache.
    pub(crate) fn empty() -> Self {
        Self::default()
    }

    /// Reads the latest cached snapshot, if the probe has fired at least
    /// once. Cloned out so handlers do not hold the read guard across
    /// freshness construction.
    pub(crate) async fn observe(&self) -> Option<UpstreamHealthSnapshot> {
        self.inner.read().await.clone()
    }

    async fn store(&self, snapshot: UpstreamHealthSnapshot) {
        *self.inner.write().await = Some(snapshot);
    }

    /// Holds the cache, so a test can park a handler at its first await.
    #[cfg(test)]
    pub(crate) async fn hold(
        &self,
    ) -> tokio::sync::RwLockWriteGuard<'_, Option<UpstreamHealthSnapshot>> {
        self.inner.write().await
    }
}

/// Builds an [`UpstreamTip`] proto from a cached snapshot.
///
/// Carries heights only; the upstream probe has no single block hash.
pub(crate) fn upstream_tip_from_snapshot(snapshot: &UpstreamHealthSnapshot) -> UpstreamTip {
    UpstreamTip {
        committed_height: snapshot.upstream_committed_height,
        estimated_height: snapshot.upstream_estimated_height,
    }
}

/// Folds the cached upstream tip into the `chain_view.upstream_tip` axis of an
/// already-built [`ExplorerFreshness`] body.
///
/// Every handler builds its own freshness (the chain epoch, snapshot age,
/// capability version, and per-field unavailability vary per RPC). The shared
/// upstream tip is overlaid here so no handler reaches into the cache directly.
/// Responses such as `ServerInfo` do not resolve a chain epoch, but still need
/// the upstream tip as the sync-progress denominator during cold starts and
/// source-node catch-up. In that case this function creates a minimal
/// `chain_view` that carries only `upstream_tip`.
pub(crate) async fn attach_upstream_observation(
    cache: &UpstreamObservationCache,
    mut freshness: ExplorerFreshness,
) -> ExplorerFreshness {
    if let Some(snapshot) = cache.observe().await {
        let upstream_tip = upstream_tip_from_snapshot(&snapshot);
        match freshness.chain_view.as_mut() {
            Some(chain_view) => {
                chain_view.upstream_tip = Some(upstream_tip);
            }
            None => {
                freshness.chain_view = Some(ChainView {
                    chain_epoch: None,
                    indexed_tip: None,
                    upstream_tip: Some(upstream_tip),
                    materialized_views: None,
                });
            }
        }
    }
    freshness
}

/// Reads the explorer's indexed tip: the highest block the materialized views
/// have fully materialized, decoded from the newest `BlockSummaryRecord`.
/// Returns `None` when no block is materialized yet.
///
/// All chain-event materialized-view consumers advance under one shared cursor, so the
/// block-summary head is an accurate indexed tip for every capability.
pub(crate) fn read_indexed_tip(
    materialized_view_store: &MaterializedViewStore,
) -> Result<Option<IndexedTip>, Status> {
    if !materialized_view_store.has_consumer(BLOCK_SUMMARY_CONSUMER_NAME) {
        return Ok(None);
    }
    let Some((_, payload)) = materialized_view_store
        .last_consumer_entry(BLOCK_SUMMARY_COLUMN_FAMILY)
        .map_err(|error| ExplorerError::internal(error.to_string()))?
    else {
        return Ok(None);
    };
    decode_indexed_tip(&payload).map(Some)
}

fn decode_indexed_tip(payload: &[u8]) -> Result<IndexedTip, Status> {
    let summary = BlockSummaryRecord::decode(payload)
        .map_err(|error| {
            ExplorerError::internal(format!("BlockSummaryRecord decode failed: {error}"))
        })?
        .summary
        .ok_or_else(|| ExplorerError::internal("BlockSummaryRecord.summary missing"))?;
    Ok(IndexedTip {
        tip: Some(wallet::BlockTip {
            height: summary.block_height,
            hash: summary.block_hash,
        }),
        block_time_unix_seconds: summary.block_time_unix_seconds,
    })
}

/// Builds the per-response [`ExplorerFreshness`] body shared by every read
/// handler.
///
/// Assembles the cross-plane `chain_view` from the canonical follower tip
/// (`chain_epoch`), the materialized-view plane's indexed tip (the block the response
/// actually reflects), and the persisted materialized-view status. Consumers read index
/// lag as `chain_view.chain_epoch.visible_tip.height -
/// chain_view.indexed_tip.tip.height`. The materialized-view identity (indexed tip
/// and materialized-view status) is carried whenever `materialized_view_store` is wired, so the
/// bootstrap `ServerInfo` call reports how far the materialized views have
/// materialized even though its `chain_epoch` is absent because it makes no
/// snapshot-consistency claim. `chain_view` stays unset only when the response
/// resolves no chain epoch and no materialized-view store is wired. The upstream tip is
/// overlaid separately by [`attach_upstream_observation`].
pub(crate) fn build_explorer_freshness(
    materialized_view_store: Option<&MaterializedViewStore>,
    capability_version: &str,
    chain_epoch: Option<wallet::ChainEpoch>,
    snapshot_age_millis: u64,
) -> Result<ExplorerFreshness, Status> {
    let (indexed_tip, materialized_views) = match materialized_view_store {
        Some(store) => {
            let indexed_tip = read_indexed_tip(store)?;
            let on_reported_tip = chain_epoch.as_ref().map(|epoch| {
                indexed_tip
                    .as_ref()
                    .and_then(|indexed| indexed.tip.as_ref())
                    == epoch.visible_tip.as_ref()
            });
            let current = !store.replay_stop_watch().stopped();
            let status = read_materialized_view_status(Some(store))?
                .map(|status| vouched_view_status(status, current, on_reported_tip));
            (indexed_tip, status)
        }
        None => (None, None),
    };
    Ok(explorer_freshness(
        indexed_tip,
        materialized_views,
        capability_version,
        chain_epoch,
        snapshot_age_millis,
    ))
}

fn explorer_freshness(
    indexed_tip: Option<IndexedTip>,
    materialized_views: Option<MaterializedViewStatus>,
    capability_version: &str,
    chain_epoch: Option<wallet::ChainEpoch>,
    snapshot_age_millis: u64,
) -> ExplorerFreshness {
    let chain_view =
        if chain_epoch.is_some() || indexed_tip.is_some() || materialized_views.is_some() {
            Some(ChainView {
                chain_epoch,
                indexed_tip,
                upstream_tip: None,
                materialized_views,
            })
        } else {
            None
        };
    ExplorerFreshness {
        chain_view,
        snapshot_age_millis,
        capability_version: capability_version.to_owned(),
        unavailable: Vec::new(),
    }
}

/// Whether, and how far, the views are on the chain a response reports, up
/// to a fence height.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum ViewAdmission {
    /// The views end on the reported chain, at or below the fence.
    OnReportedChain,
    /// The views extend past the fence and hold the reported chain's block
    /// at it, so only their rows at or below the fence are on the reported
    /// chain.
    AheadOfFence,
    /// Membership could not be established.
    NotEstablished,
}

/// Builds the freshness of a response that serves view rows as data of the
/// chain `chain_epoch` reports and cannot fence its reads at a height.
///
/// This is the view admission every such handler shares. The adapter's view
/// watch, taken before the handler's first view read and confirmed after its
/// last, refuses a response whose reads spanned a view write; this function
/// refuses one whose views are not on the reported chain. Views ahead of the
/// reported tip are admitted only while the Explorer's canonical secondary
/// vouches for them, as [`unfenced_view_admission`] describes, and the
/// freshness then reports the canonical secondary's epoch. Neither check
/// depends on the materializer having written, or the Explorer having
/// observed, a replay-stop marker.
pub(crate) async fn admitted_view_freshness(
    materialized_view_store: &MaterializedViewStore,
    capability_version: &'static str,
    chain_epoch: wallet::ChainEpoch,
    wallet_client: &mut WalletQueryClient<AuthenticatedChannel>,
    canonical_store: Option<&SharedCanonicalSecondary>,
) -> Result<ExplorerFreshness, Status> {
    match unfenced_view_admission(
        materialized_view_store,
        chain_epoch,
        wallet_client,
        canonical_store,
    )
    .await?
    {
        UnfencedViewAdmission::Admitted(reported_epoch) => build_explorer_freshness(
            Some(materialized_view_store),
            capability_version,
            Some(reported_epoch),
            0,
        ),
        UnfencedViewAdmission::Refused(admission) => {
            Err(view_admission_refused(capability_version, admission))
        }
    }
}

/// The admission of views read without a height fence.
#[derive(Clone, Debug, PartialEq)]
pub(crate) enum UnfencedViewAdmission {
    /// The views are admitted; the epoch is the one the response reports.
    Admitted(wallet::ChainEpoch),
    /// The views are refused, for the recorded reason.
    Refused(ViewAdmission),
}

/// Admits views for a response that reads them without a height fence.
///
/// Views on the reported chain are admitted against it. Views ahead of the
/// reported tip are admitted when the Explorer's canonical secondary holds
/// both the views' tip block and the reported tip as canonical blocks; the
/// response then reports the canonical secondary's epoch. The canonical
/// store is the writer's own record and the authority the views were built
/// from, while the epoch `WalletQuery` publishes can trail it by design.
pub(crate) async fn unfenced_view_admission(
    materialized_view_store: &MaterializedViewStore,
    chain_epoch: wallet::ChainEpoch,
    wallet_client: &mut WalletQueryClient<AuthenticatedChannel>,
    canonical_store: Option<&SharedCanonicalSecondary>,
) -> Result<UnfencedViewAdmission, Status> {
    Ok(
        match view_admission(materialized_view_store, &chain_epoch, wallet_client).await? {
            ViewAdmission::OnReportedChain => UnfencedViewAdmission::Admitted(chain_epoch),
            ViewAdmission::AheadOfFence => {
                canonical_vouched_epoch(materialized_view_store, &chain_epoch, canonical_store)
                    .await?
                    .map_or(
                        UnfencedViewAdmission::Refused(ViewAdmission::AheadOfFence),
                        UnfencedViewAdmission::Admitted,
                    )
            }
            ViewAdmission::NotEstablished => {
                UnfencedViewAdmission::Refused(ViewAdmission::NotEstablished)
            }
        },
    )
}

/// How long a request waits for the canonical secondary's lock before it
/// gives up vouching for views ahead of the reported tip.
const CANONICAL_VOUCH_LOCK_WAIT: Duration = MATERIALIZED_VIEW_CATCH_UP_SETTLE_WAIT;

/// The longest a request waits for the canonical secondary to vouch for
/// views ahead of the reported tip, including its one catch-up.
const CANONICAL_VOUCH_DEADLINE: Duration = Duration::from_secs(1);

/// Returns the canonical secondary's epoch when it holds both the views'
/// tip block and `reported_epoch`'s tip as canonical blocks.
///
/// A canonical secondary that has not reached the views' tip catches up once
/// first, as its refresh loop would. Any failure to establish the blocks
/// leaves the views unvouched.
async fn canonical_vouched_epoch(
    materialized_view_store: &MaterializedViewStore,
    reported_epoch: &wallet::ChainEpoch,
    canonical_store: Option<&SharedCanonicalSecondary>,
) -> Result<Option<wallet::ChainEpoch>, Status> {
    let (Some(canonical_store), Some(reported_tip)) =
        (canonical_store, reported_epoch.visible_tip.clone())
    else {
        return Ok(None);
    };
    let Some(views_tip) = read_indexed_tip(materialized_view_store)?.and_then(|tip| tip.tip) else {
        return Ok(None);
    };
    let canonical_store = Arc::clone(canonical_store);
    let vouched = tokio::time::timeout(
        CANONICAL_VOUCH_DEADLINE,
        tokio::task::spawn_blocking(move || {
            canonical_vouches(&canonical_store, &views_tip, &reported_tip)
        }),
    )
    .await;
    Ok(match vouched {
        Ok(Ok(Ok(epoch))) => epoch.map(chain_epoch_message),
        Ok(Ok(Err(_)) | Err(_)) | Err(_) => None,
    })
}

fn canonical_vouches(
    canonical_store: &SharedCanonicalSecondary,
    views_tip: &wallet::BlockTip,
    reported_tip: &wallet::BlockTip,
) -> Result<Option<ChainEpoch>, CanonicalStoreError> {
    let vouch = |secondary: &RocksDbCanonicalSecondary| {
        let holds = |tip: &wallet::BlockTip| -> Result<bool, CanonicalStoreError> {
            Ok(secondary
                .block_header_at(BlockHeight::new(tip.height))?
                .is_some_and(|header| encode_rpc_block_hash_hex(header.block_hash) == tip.hash))
        };
        let epoch = secondary.chain_epoch()?;
        let trails = epoch.visible_tip_height < BlockHeight::new(views_tip.height);
        let vouched = !trails && holds(views_tip)? && holds(reported_tip)?;
        Ok::<_, CanonicalStoreError>((vouched.then_some(epoch), trails))
    };
    let Some(reader) = canonical_store.try_read_for(CANONICAL_VOUCH_LOCK_WAIT) else {
        return Ok(None);
    };
    let (epoch, trails) = vouch(&reader)?;
    drop(reader);
    if !trails {
        return Ok(epoch);
    }
    let Some(mut writer) = canonical_store.try_write_for(CANONICAL_VOUCH_LOCK_WAIT) else {
        return Ok(None);
    };
    writer.try_catch_up()?;
    let reader = RwLockWriteGuard::downgrade(writer);
    Ok(vouch(&reader)?.0)
}

/// The freshness of a response fenced at a height, and that height.
pub(crate) struct FencedViewFreshness {
    /// The response's freshness.
    pub(crate) freshness: ExplorerFreshness,
    /// The highest height whose view rows the response may read.
    pub(crate) read_through: u32,
}

/// Like [`admitted_view_freshness`], for a handler that reads view rows only
/// at or below `end_height` and the reported tip.
///
/// The handler reads nothing above the returned `read_through`, so views
/// that extend past it are admitted when their block at it is the reported
/// chain's, however far they extend. The freshness then reports the views'
/// block at that height as their indexed tip, because that is the state the
/// response's rows describe.
pub(crate) async fn view_freshness_through(
    materialized_view_store: &MaterializedViewStore,
    capability_version: &'static str,
    chain_epoch: wallet::ChainEpoch,
    wallet_client: &mut WalletQueryClient<AuthenticatedChannel>,
    end_height: u32,
) -> Result<FencedViewFreshness, Status> {
    let tip_fence = chain_epoch
        .visible_tip
        .as_ref()
        .map_or(end_height, |tip| tip.height);
    let range_fence = end_height.min(tip_fence);
    let mut fence = tip_fence;
    let mut admission =
        view_admission_through(materialized_view_store, &chain_epoch, wallet_client, fence).await?;
    // Views that are not on the reported chain at its tip may still hold its
    // block at a lower range end, below a displaced or unconfirmed suffix.
    if admission == ViewAdmission::NotEstablished && range_fence < tip_fence {
        fence = range_fence;
        admission =
            view_admission_through(materialized_view_store, &chain_epoch, wallet_client, fence)
                .await?;
    }
    if admission == ViewAdmission::NotEstablished {
        return Err(view_admission_refused(capability_version, admission));
    }
    let mut freshness = build_explorer_freshness(
        Some(materialized_view_store),
        capability_version,
        Some(chain_epoch),
        0,
    )?;
    if admission == ViewAdmission::AheadOfFence
        && let Some(chain_view) = freshness.chain_view.as_mut()
    {
        chain_view.indexed_tip = read_indexed_tip_at(materialized_view_store, fence)?;
    }
    Ok(FencedViewFreshness {
        freshness,
        read_through: end_height.min(fence),
    })
}

/// Like [`view_freshness_through`], for a handler fenced at the reported tip.
pub(crate) async fn fenced_view_freshness(
    materialized_view_store: &MaterializedViewStore,
    capability_version: &'static str,
    chain_epoch: wallet::ChainEpoch,
    wallet_client: &mut WalletQueryClient<AuthenticatedChannel>,
) -> Result<ExplorerFreshness, Status> {
    Ok(view_freshness_through(
        materialized_view_store,
        capability_version,
        chain_epoch,
        wallet_client,
        u32::MAX,
    )
    .await?
    .freshness)
}

fn view_admission_refused(capability_version: &'static str, admission: ViewAdmission) -> Status {
    let reason = if admission == ViewAdmission::AheadOfFence {
        "the materialized views are ahead of the chain the response reports, and the canonical \
         store does not yet hold their tip"
    } else {
        "the materialized views are not on the chain the response reports"
    };
    ExplorerError::upstream_unreachable(format!(
        "{capability_version} is unavailable because {reason}; retry once they agree"
    ))
    .into()
}

/// Returns whether, and how far, the views are on the chain `chain_epoch`
/// reports, up to its tip.
pub(crate) async fn view_admission(
    materialized_view_store: &MaterializedViewStore,
    chain_epoch: &wallet::ChainEpoch,
    wallet_client: &mut WalletQueryClient<AuthenticatedChannel>,
) -> Result<ViewAdmission, Status> {
    view_admission_through(
        materialized_view_store,
        chain_epoch,
        wallet_client,
        u32::MAX,
    )
    .await
}

/// Returns whether, and how far, the views are on the chain `chain_epoch`
/// reports, up to `fence_height` or its tip, whichever is lower.
///
/// Heights alone cannot tell a lagging view from a displaced one, so one
/// view block is checked by hash: the views' newest block when it is at or
/// below the fence, otherwise their block at the fence, which vouches only
/// for rows at or below it. The reported tip is compared directly, and a
/// lower block through `WalletQuery.BlockIdBySelector` pinned to the epoch.
/// Views with no block yet hold no rows to refuse.
pub(crate) async fn view_admission_through(
    materialized_view_store: &MaterializedViewStore,
    chain_epoch: &wallet::ChainEpoch,
    wallet_client: &mut WalletQueryClient<AuthenticatedChannel>,
    fence_height: u32,
) -> Result<ViewAdmission, Status> {
    let Some(indexed) = read_indexed_tip(materialized_view_store)?.and_then(|tip| tip.tip) else {
        return Ok(ViewAdmission::OnReportedChain);
    };
    let Some(visible) = chain_epoch.visible_tip.as_ref() else {
        return Ok(ViewAdmission::NotEstablished);
    };
    let fence = fence_height.min(visible.height);
    let (checked, admitted) = if indexed.height <= fence {
        (indexed, ViewAdmission::OnReportedChain)
    } else {
        let Some(at_fence) =
            read_indexed_tip_at(materialized_view_store, fence)?.and_then(|tip| tip.tip)
        else {
            return Ok(ViewAdmission::NotEstablished);
        };
        (at_fence, ViewAdmission::AheadOfFence)
    };
    let on_reported_chain = if checked.height == visible.height {
        checked.hash == visible.hash
    } else {
        epoch_block(
            wallet_client,
            chain_epoch,
            block_selector::Selector::Height(checked.height),
        )
        .await
        .is_ok_and(|block| encode_rpc_block_hash_hex(block.hash) == checked.hash)
    };
    Ok(if on_reported_chain {
        admitted
    } else {
        ViewAdmission::NotEstablished
    })
}

fn read_indexed_tip_at(
    materialized_view_store: &MaterializedViewStore,
    height: u32,
) -> Result<Option<IndexedTip>, Status> {
    let Some(payload) = materialized_view_store
        .get_consumer(
            BLOCK_SUMMARY_COLUMN_FAMILY,
            &BlockSummaryConsumer::key_for_height(BlockHeight::new(height)),
        )
        .map_err(|error| ExplorerError::internal(error.to_string()))?
    else {
        return Ok(None);
    };
    decode_indexed_tip(&payload).map(Some)
}

/// Returns true when the materialized-view indexed tip is the visible tip of the
/// supplied canonical chain epoch.
pub(crate) fn indexed_tip_matches_chain_epoch(
    freshness: &ExplorerFreshness,
    chain_epoch: &wallet::ChainEpoch,
) -> bool {
    freshness
        .chain_view
        .as_ref()
        .and_then(|chain_view| chain_view.indexed_tip.as_ref())
        .and_then(|indexed_tip| indexed_tip.tip.as_ref())
        .zip(chain_epoch.visible_tip.as_ref())
        .is_some_and(|(indexed_tip, visible_tip)| indexed_tip == visible_tip)
}

/// How old a persisted view status may be before a response stops vouching.
///
/// The materializer refreshes it every second, so an older one means the
/// writer stopped observing, not that the views stopped changing.
const MATERIALIZED_VIEW_STATUS_STALE_AFTER: Duration = Duration::from_secs(30);

/// Returns the view status a response reports, never `LIVE` for unvouched
/// views.
///
/// Withdrawn views and a status the materializer stopped refreshing report an
/// unspecified health. `on_reported_chain` is whether the views are on the
/// chain the response reports, or `None` when it reports no chain: views off
/// it report that they are catching up, and without a chain the Explorer
/// cannot vouch for them at all.
pub(crate) fn vouched_view_status(
    status: MaterializedViewStatus,
    current: bool,
    on_reported_chain: Option<bool>,
) -> MaterializedViewStatus {
    let now_millis = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |elapsed| {
            u64::try_from(elapsed.as_millis()).unwrap_or(u64::MAX)
        });
    vouched_view_status_at(status, current, on_reported_chain, now_millis)
}

fn vouched_view_status_at(
    mut status: MaterializedViewStatus,
    current: bool,
    on_reported_chain: Option<bool>,
    now_millis: u64,
) -> MaterializedViewStatus {
    let stale_after =
        u64::try_from(MATERIALIZED_VIEW_STATUS_STALE_AFTER.as_millis()).unwrap_or(u64::MAX);
    let stale = now_millis.saturating_sub(status.observed_at_millis) > stale_after;
    let live = status.health == MaterializedViewHealth::Live as i32;
    if !current || stale || (live && on_reported_chain.is_none()) {
        status.health = MaterializedViewHealth::Unspecified as i32;
    } else if live && on_reported_chain == Some(false) {
        status.health = MaterializedViewHealth::CatchingUp as i32;
    }
    status
}

/// Reads the persisted materialized-view status.
///
/// Decodes the record into the wire [`MaterializedViewStatus`]. Returns `None`
/// when no materialized-view store is wired or the ingest plane has not written
/// a record yet.
pub(crate) fn read_materialized_view_status(
    materialized_view_store: Option<&MaterializedViewStore>,
) -> Result<Option<MaterializedViewStatus>, Status> {
    let Some(store) = materialized_view_store else {
        return Ok(None);
    };
    let Some(bytes) = store
        .get_materialized_view_status()
        .map_err(|error| ExplorerError::internal(error.to_string()))?
    else {
        return Ok(None);
    };
    decode_materialized_view_status(&bytes).map(Some)
}

fn decode_materialized_view_status(bytes: &[u8]) -> Result<MaterializedViewStatus, Status> {
    MaterializedViewStatus::decode(bytes).map_err(|error| {
        ExplorerError::internal(format!("MaterializedViewStatus decode failed: {error}")).into()
    })
}

/// Spawns the background task that refreshes the
/// [`UpstreamObservationCache`] on a fixed cadence.
///
/// The task ticks every `poll_interval`, calls
/// [`NodeSource::poll_upstream_health`] on `source`, and writes the
/// returned [`UpstreamHealthSnapshot`] into `cache`. Errors are logged at
/// warn and never propagate; the cache keeps serving its prior value
/// (or stays empty if the probe never succeeded) so a transient upstream
/// outage does not poison the freshness envelope.
#[must_use = "drop the handle to detach the task or await it for symmetric shutdown"]
pub(crate) fn spawn_upstream_observation_probe_task<Source>(
    source: Arc<Source>,
    cache: UpstreamObservationCache,
    poll_interval: Duration,
    cancel: CancellationToken,
) -> JoinHandle<()>
where
    Source: NodeSource + 'static,
{
    tokio::spawn(async move {
        loop {
            tokio::select! {
                () = cancel.cancelled() => break,
                () = async {
                    tokio::time::sleep(poll_interval).await;
                    run_upstream_observation_probe_once(source.as_ref(), &cache).await;
                } => {}
            }
        }
    })
}

async fn run_upstream_observation_probe_once<Source>(
    source: &Source,
    cache: &UpstreamObservationCache,
) where
    Source: NodeSource,
{
    match source.poll_upstream_health().await {
        Ok(snapshot) => cache.store(snapshot).await,
        Err(error) => {
            tracing::warn!(
                target: "zinder::explorer",
                event = "upstream_observation_probe_failed",
                error = %error,
                "upstream observation probe failed; freshness envelope keeps the prior snapshot",
            );
        }
    }
}

#[cfg(test)]
mod tests {
    #![allow(
        missing_docs,
        reason = "Unit test names describe the behavior under test."
    )]

    use super::*;

    #[test]
    fn a_response_reports_live_only_for_current_vouched_and_fresh_views() {
        let now = 1_000_000;
        let reported = |health: MaterializedViewHealth, observed_at_millis, current, on_chain| {
            vouched_view_status_at(
                MaterializedViewStatus {
                    health: health as i32,
                    indexed_height: 7,
                    lag_blocks: 0,
                    observed_at_millis,
                },
                current,
                on_chain,
                now,
            )
            .health
        };
        let live = MaterializedViewHealth::Live;
        let unspecified = MaterializedViewHealth::Unspecified as i32;
        assert_eq!(reported(live, now, true, Some(true)), live as i32);
        assert_eq!(
            reported(live, now, false, Some(true)),
            unspecified,
            "withdrawn views"
        );
        assert_eq!(
            reported(live, now - 31_000, true, Some(true)),
            unspecified,
            "a stale status"
        );
        assert_eq!(
            reported(live, now, true, None),
            unspecified,
            "no reported chain"
        );
        assert_eq!(
            reported(live, now, true, Some(false)),
            MaterializedViewHealth::CatchingUp as i32,
            "views off the reported chain"
        );
        assert_eq!(
            reported(MaterializedViewHealth::Paused, now, true, Some(false)),
            MaterializedViewHealth::Paused as i32
        );
    }

    use zinder_source::UPSTREAM_HEALTH_SOURCE_ZEBRA_READY_ENDPOINT;

    fn synthetic_freshness(chain_view: Option<ChainView>) -> ExplorerFreshness {
        ExplorerFreshness {
            chain_view,
            snapshot_age_millis: 0,
            capability_version: zinder_proto::capabilities::EXPLORER_OVERVIEW_SNAPSHOT_V1
                .to_owned(),
            unavailable: Vec::new(),
        }
    }

    fn synthetic_chain_view() -> ChainView {
        ChainView {
            chain_epoch: Some(wallet::ChainEpoch::default()),
            indexed_tip: None,
            upstream_tip: None,
            materialized_views: None,
        }
    }

    #[tokio::test]
    async fn attach_leaves_upstream_unset_when_probe_never_fired() {
        let cache = UpstreamObservationCache::empty();
        let freshness =
            attach_upstream_observation(&cache, synthetic_freshness(Some(synthetic_chain_view())))
                .await;
        let upstream_tip = freshness
            .chain_view
            .and_then(|chain_view| chain_view.upstream_tip);
        assert!(upstream_tip.is_none());
    }

    #[tokio::test]
    async fn attach_copies_cached_snapshot_into_freshness() -> Result<(), &'static str> {
        let cache = UpstreamObservationCache::empty();
        cache
            .store(UpstreamHealthSnapshot::ready(
                UPSTREAM_HEALTH_SOURCE_ZEBRA_READY_ENDPOINT,
                Some(2_530_000),
                Some(2_544_375),
                Some(0.9943),
            ))
            .await;
        let freshness =
            attach_upstream_observation(&cache, synthetic_freshness(Some(synthetic_chain_view())))
                .await;
        let Some(upstream) = freshness
            .chain_view
            .and_then(|chain_view| chain_view.upstream_tip)
        else {
            return Err("expected upstream tip");
        };
        assert_eq!(upstream.committed_height, Some(2_530_000));
        assert_eq!(upstream.estimated_height, Some(2_544_375));
        Ok(())
    }
}
