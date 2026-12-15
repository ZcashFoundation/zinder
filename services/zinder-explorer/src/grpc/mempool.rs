//! `ExplorerQuery` mempool summary, activity, and coherent snapshot views.
//!
//! Each handler composes `ChainIndex.MempoolSnapshot` at request time;
//! no materialized-view consumer is required. `MempoolSnapshot` derives global summary
//! facts and its requested page from one pinned `ChainIndex.MempoolSnapshot`
//! walk. The summary aggregates every entry into one explorer-shaped page; the
//! activity feed projects the same entries into typed rows ordered by
//! newest-first observation time and paginates with an opaque cursor that
//! encodes `(first_seen_unix_millis, transaction_id)`.

use std::collections::BTreeMap;
use std::time::{SystemTime, UNIX_EPOCH};

use tonic::{Request, Response, Status};
use tonic_types::StatusExt as _;
use zinder_core::wire::{decode_rpc_transaction_id_hex, encode_rpc_transaction_id_hex};
use zinder_core::{
    BlockHeight, NetworkUpgradeActivations, TransactionFeeBasis,
    TransactionPublicFacts as CoreFacts, TransactionVersion as CoreTransactionVersion,
    zip317_conventional_fee_zat,
};
use zinder_proto::ZINDER_ERROR_DOMAIN;
use zinder_proto::capabilities::{EXPLORER_MEMPOOL_ACTIVITY_V1, EXPLORER_MEMPOOL_SUMMARY_V1};
use zinder_proto::v1::chain::{self, chain_index_client::ChainIndexClient};
use zinder_proto::v1::chain::{
    MempoolEntry, MempoolSnapshotRequest as WalletMempoolSnapshotRequest,
};
use zinder_proto::v1::explorer::{
    MempoolActivityEntry, MempoolActivityRequest, MempoolActivityResponse, MempoolSnapshotRequest,
    MempoolSnapshotResponse, MempoolSnapshotSummary, MempoolSummaryRequest, MempoolSummaryResponse,
    PrivacyShapeCount, TransactionVersion as WireVersion, TransactionVersionCount,
    TransactionVersionKind,
};
use zinder_proto::v1::ops::ErrorReason;
use zinder_proto::wire::encode_privacy_shape;
use zinder_runtime::AuthenticatedChannel;
use zinder_source::TransactionPublicFactSet;

use super::clamp_max_entries;
use super::error::ExplorerError;
use super::freshness::{
    UpstreamObservationCache, attach_upstream_observation, optional_view_freshness,
};
use super::transaction_detail::encode_component_counts;
use zinder_materialized_views::MaterializedViewStore;

/// Hard cap on the mempool entries the summary aggregates in one call.
///
/// Mempool sizes on mainnet sit in the low thousands; bounding the read
/// keeps parse cost predictable across continuation pages.
pub(crate) const MAX_MEMPOOL_SNAPSHOT_ENTRIES_PER_REQUEST: u32 = 4_096;

/// Maximum full-walk attempts when the chain tip or snapshot cursor moves
/// mid-pagination across `ChainIndex.MempoolSnapshot` pages.
const MAX_MEMPOOL_SNAPSHOT_WALK_ATTEMPTS: usize = 3;

/// Hard cap on the rows one `MempoolActivity` page returns.
///
/// The handler parses every entry it returns to populate the privacy
/// shape and version classifications, so the cap mirrors other
/// page-oriented explorer reads.
const MAX_MEMPOOL_ACTIVITY_ENTRIES_PER_REQUEST: u32 = 256;

const DEFAULT_MEMPOOL_ACTIVITY_ENTRIES: u32 = 64;

/// Cursor envelope used by `MempoolActivity` pagination.
///
/// Layout (12-byte big-endian-packed):
///   [0..8)  `first_seen_unix_millis`
///   [8..12) prefix of `transaction_id` (last 4 bytes)
///
/// The activity feed orders entries newest-first. To resume strictly
/// after a prior entry, the server compares entries against the cursor:
/// `(millis, txid_prefix)` greater-than means "newer," so the resume
/// criterion is "the entry's `(millis, txid_prefix)` is strictly less
/// than the cursor's." Ties on `first_seen_unix_millis` are broken by
/// the txid-prefix tail; a full-txid cursor would be more robust but the
/// 4-byte prefix is sufficient given the per-request cap.
const CURSOR_BYTES: usize = 12;

#[derive(Default)]
struct MempoolSummaryBuilder {
    total_size_bytes: u64,
    transaction_count: u32,
    privacy_counts: BTreeMap<i32, u32>,
    version_counts: BTreeMap<i32, u32>,
    oldest_first_seen: Option<u64>,
    newest_first_seen: Option<u64>,
}

impl MempoolSummaryBuilder {
    fn observe(&mut self, entry: &MempoolEntry, facts: &CoreFacts) {
        self.transaction_count = self.transaction_count.saturating_add(1);
        self.total_size_bytes = self
            .total_size_bytes
            .saturating_add(u64::from(facts.size_bytes));
        *self
            .privacy_counts
            .entry(encode_privacy_shape(facts.privacy_shape) as i32)
            .or_insert(0) += 1;
        *self
            .version_counts
            .entry(encode_transaction_version_kind(facts.version) as i32)
            .or_insert(0) += 1;

        let first_seen = entry.first_seen_unix_millis;
        self.oldest_first_seen = Some(
            self.oldest_first_seen
                .map_or(first_seen, |prior| prior.min(first_seen)),
        );
        self.newest_first_seen = Some(
            self.newest_first_seen
                .map_or(first_seen, |prior| prior.max(first_seen)),
        );
    }

    fn finish(self, now_unix_millis: u64) -> MempoolSnapshotSummary {
        MempoolSnapshotSummary {
            transaction_count: self.transaction_count,
            total_size_bytes: self.total_size_bytes,
            privacy_shape_distribution: self
                .privacy_counts
                .into_iter()
                .map(|(shape, count)| PrivacyShapeCount { shape, count })
                .collect(),
            version_distribution: self
                .version_counts
                .into_iter()
                .map(|(kind, count)| TransactionVersionCount { kind, count })
                .collect(),
            oldest_entry_age_millis: self
                .oldest_first_seen
                .map_or(0, |first_seen| now_unix_millis.saturating_sub(first_seen)),
            newest_entry_age_millis: self
                .newest_first_seen
                .map_or(0, |first_seen| now_unix_millis.saturating_sub(first_seen)),
        }
    }
}

struct ProjectedActivityRow {
    sort_key: (u64, u32),
    activity: MempoolActivityEntry,
}

struct MempoolSnapshotPage {
    summary: MempoolSnapshotSummary,
    entries: Vec<MempoolActivityEntry>,
    next_cursor: Vec<u8>,
}

/// Completed multi-page `ChainIndex.MempoolSnapshot` drain anchored to one
/// coherent chain epoch.
pub(crate) struct DrainedMempoolWalk<T> {
    pub(crate) chain_epoch: chain::ChainEpoch,
    pub(crate) snapshot_age_millis: u64,
    pub(crate) output: T,
}

enum SnapshotWalkAttempt<T> {
    Completed(DrainedMempoolWalk<T>),
    Restart,
}

/// Executes one `ExplorerQuery.MempoolSummary` request.
pub(crate) async fn query_mempool_summary(
    materialized_view_store: Option<&MaterializedViewStore>,
    chain_client: &mut ChainIndexClient<AuthenticatedChannel>,
    upstream_observation_cache: &UpstreamObservationCache,
    request: Request<MempoolSummaryRequest>,
) -> Result<Response<MempoolSummaryResponse>, Status> {
    let _inner = request.into_inner();
    let drained = drain_wallet_mempool_snapshot(
        chain_client,
        MAX_MEMPOOL_SNAPSHOT_ENTRIES_PER_REQUEST,
        MempoolSummaryBuilder::default,
        |summary, _chain_epoch, entry| {
            let fact_set = parse_fact_set(entry)?;
            summary.observe(entry, &fact_set.public_facts);
            Ok(())
        },
    )
    .await?;
    let summary = drained.output.finish(current_unix_millis());
    let freshness = attach_upstream_observation(
        upstream_observation_cache,
        optional_view_freshness(
            materialized_view_store,
            EXPLORER_MEMPOOL_SUMMARY_V1,
            Some(drained.chain_epoch),
            drained.snapshot_age_millis,
        ),
    )
    .await;

    Ok(Response::new(MempoolSummaryResponse {
        freshness: Some(freshness),
        transaction_count: summary.transaction_count,
        total_size_bytes: summary.total_size_bytes,
        privacy_shape_distribution: summary.privacy_shape_distribution,
        version_distribution: summary.version_distribution,
        oldest_entry_age_millis: summary.oldest_entry_age_millis,
        newest_entry_age_millis: summary.newest_entry_age_millis,
    }))
}

/// Executes one `ExplorerQuery.MempoolSnapshot` request.
pub(crate) async fn query_mempool_snapshot(
    materialized_view_store: Option<&MaterializedViewStore>,
    chain_client: &mut ChainIndexClient<AuthenticatedChannel>,
    activations: &NetworkUpgradeActivations,
    upstream_observation_cache: &UpstreamObservationCache,
    request: Request<MempoolSnapshotRequest>,
) -> Result<Response<MempoolSnapshotResponse>, Status> {
    let request = request.into_inner();
    let max_entries = clamp_max_entries(
        request.max_entries,
        DEFAULT_MEMPOOL_ACTIVITY_ENTRIES,
        MAX_MEMPOOL_ACTIVITY_ENTRIES_PER_REQUEST,
    );
    let cursor = decode_activity_cursor(&request.from_cursor)?;
    let drained = drain_wallet_mempool_snapshot(
        chain_client,
        MAX_MEMPOOL_SNAPSHOT_ENTRIES_PER_REQUEST,
        || (MempoolSummaryBuilder::default(), Vec::new()),
        |(summary, rows), chain_epoch, entry| {
            let fee_height = next_block_height(chain_epoch);
            observe_snapshot_entry(summary, rows, entry, (activations, fee_height), cursor)
        },
    )
    .await?;
    let (summary_builder, rows) = drained.output;
    let page =
        finish_mempool_snapshot_page(summary_builder, rows, max_entries, current_unix_millis());
    let freshness = attach_upstream_observation(
        upstream_observation_cache,
        optional_view_freshness(
            materialized_view_store,
            zinder_proto::capabilities::EXPLORER_MEMPOOL_SNAPSHOT_V1,
            Some(drained.chain_epoch),
            drained.snapshot_age_millis,
        ),
    )
    .await;

    Ok(Response::new(MempoolSnapshotResponse {
        freshness: Some(freshness),
        summary: Some(page.summary),
        entries: page.entries,
        next_cursor: page.next_cursor,
    }))
}

fn observe_snapshot_entry(
    summary: &mut MempoolSummaryBuilder,
    rows: &mut Vec<ProjectedActivityRow>,
    entry: &MempoolEntry,
    (activations, fee_height): (&NetworkUpgradeActivations, Option<BlockHeight>),
    cursor: Option<(u64, u32)>,
) -> Result<(), Status> {
    let fact_set = parse_fact_set(entry)?;
    summary.observe(entry, &fact_set.public_facts);
    let sort_key = (
        entry.first_seen_unix_millis,
        transaction_id_tail(&entry.transaction_id),
    );
    if cursor.is_none_or(|cursor_key| sort_key < cursor_key) {
        rows.push(ProjectedActivityRow {
            sort_key,
            activity: build_mempool_activity_entry(entry, &fact_set, activations, fee_height),
        });
    }
    Ok(())
}

fn finish_mempool_snapshot_page(
    summary: MempoolSummaryBuilder,
    rows: Vec<ProjectedActivityRow>,
    max_entries: u32,
    now_unix_millis: u64,
) -> MempoolSnapshotPage {
    let (entries, next_cursor) = select_activity_rows(rows, max_entries);
    MempoolSnapshotPage {
        summary: summary.finish(now_unix_millis),
        entries,
        next_cursor,
    }
}

#[cfg(test)]
fn build_mempool_snapshot_page(
    snapshot: &chain::MempoolSnapshotResponse,
    activations: &NetworkUpgradeActivations,
    max_entries: u32,
    cursor: Option<(u64, u32)>,
    now_unix_millis: u64,
) -> Result<MempoolSnapshotPage, Status> {
    let mut summary = MempoolSummaryBuilder::default();
    let mut rows = Vec::with_capacity(snapshot.entries.len());
    let fee_height = snapshot
        .chain_view
        .as_ref()
        .and_then(|chain_view| chain_view.chain_epoch.as_ref())
        .and_then(next_block_height);
    for entry in &snapshot.entries {
        observe_snapshot_entry(
            &mut summary,
            &mut rows,
            entry,
            (activations, fee_height),
            cursor,
        )?;
    }
    Ok(finish_mempool_snapshot_page(
        summary,
        rows,
        max_entries,
        now_unix_millis,
    ))
}

fn select_activity_rows(
    mut rows: Vec<ProjectedActivityRow>,
    max_entries: u32,
) -> (Vec<MempoolActivityEntry>, Vec<u8>) {
    rows.sort_by_key(|row| std::cmp::Reverse(row.sort_key));
    let cap = usize::try_from(max_entries).unwrap_or(usize::MAX);
    let mut entries = Vec::with_capacity(cap.min(rows.len()));
    let mut last_emitted: Option<(u64, u32)> = None;
    for row in rows.into_iter().take(cap) {
        last_emitted = Some(row.sort_key);
        entries.push(row.activity);
    }
    let next_cursor =
        last_emitted.map_or_default(|(millis, tail)| encode_activity_cursor(millis, tail));
    (entries, next_cursor)
}

/// Executes one `ExplorerQuery.MempoolActivity` request.
pub(crate) async fn query_mempool_activity(
    materialized_view_store: Option<&MaterializedViewStore>,
    chain_client: &mut ChainIndexClient<AuthenticatedChannel>,
    activations: &NetworkUpgradeActivations,
    upstream_observation_cache: &UpstreamObservationCache,
    request: Request<MempoolActivityRequest>,
) -> Result<Response<MempoolActivityResponse>, Status> {
    let inner = request.into_inner();
    let max_entries = clamp_max_entries(
        inner.max_entries,
        DEFAULT_MEMPOOL_ACTIVITY_ENTRIES,
        MAX_MEMPOOL_ACTIVITY_ENTRIES_PER_REQUEST,
    );
    let cursor = decode_activity_cursor(&inner.from_cursor)?;
    let drained = drain_wallet_mempool_snapshot(
        chain_client,
        MAX_MEMPOOL_SNAPSHOT_ENTRIES_PER_REQUEST,
        Vec::new,
        |rows, chain_epoch, entry| {
            let sort_key = (
                entry.first_seen_unix_millis,
                transaction_id_tail(&entry.transaction_id),
            );
            if cursor.is_some_and(|cursor_key| sort_key >= cursor_key) {
                return Ok(());
            }
            let fact_set = parse_fact_set(entry)?;
            rows.push(ProjectedActivityRow {
                sort_key,
                activity: build_mempool_activity_entry(
                    entry,
                    &fact_set,
                    activations,
                    next_block_height(chain_epoch),
                ),
            });
            Ok(())
        },
    )
    .await?;
    let (entries, next_cursor) = select_activity_rows(drained.output, max_entries);
    let freshness = attach_upstream_observation(
        upstream_observation_cache,
        optional_view_freshness(
            materialized_view_store,
            EXPLORER_MEMPOOL_ACTIVITY_V1,
            Some(drained.chain_epoch),
            drained.snapshot_age_millis,
        ),
    )
    .await;

    Ok(Response::new(MempoolActivityResponse {
        freshness: Some(freshness),
        entries,
        next_cursor,
    }))
}

/// Drains `ChainIndex.MempoolSnapshot` continuation pages up to `max_total_entries`.
///
/// Drops each raw page after projecting its entries and restarts cleanly if the
/// chain epoch or snapshot cursor advances mid-walk.
pub(crate) async fn drain_wallet_mempool_snapshot<T, Init, Observe>(
    chain_client: &mut ChainIndexClient<AuthenticatedChannel>,
    max_total_entries: u32,
    mut init: Init,
    mut observe: Observe,
) -> Result<DrainedMempoolWalk<T>, Status>
where
    Init: FnMut() -> T,
    Observe: FnMut(&mut T, &chain::ChainEpoch, &MempoolEntry) -> Result<(), Status>,
{
    for _ in 0..MAX_MEMPOOL_SNAPSHOT_WALK_ATTEMPTS {
        match drain_single_snapshot_attempt(chain_client, max_total_entries, init(), &mut observe)
            .await?
        {
            SnapshotWalkAttempt::Completed(walk) => return Ok(walk),
            SnapshotWalkAttempt::Restart => {}
        }
    }
    Err(ExplorerError::upstream_unreachable(
        "mempool snapshot changed across repeated pagination attempts",
    )
    .into())
}

struct SnapshotWalkAnchor {
    chain_epoch: chain::ChainEpoch,
    snapshot_age_millis: u64,
    events_resume_cursor: Vec<u8>,
}

async fn drain_single_snapshot_attempt<T, Observe>(
    chain_client: &mut ChainIndexClient<AuthenticatedChannel>,
    max_total_entries: u32,
    mut output: T,
    observe: &mut Observe,
) -> Result<SnapshotWalkAttempt<T>, Status>
where
    Observe: FnMut(&mut T, &chain::ChainEpoch, &MempoolEntry) -> Result<(), Status>,
{
    let mut from_cursor = Vec::new();
    let mut observed_entries: u32 = 0;
    let mut anchor: Option<SnapshotWalkAnchor> = None;

    loop {
        let remaining = max_total_entries.saturating_sub(observed_entries);
        let is_continuation_page = !from_cursor.is_empty();
        let response = match chain_client
            .mempool_snapshot(Request::new(WalletMempoolSnapshotRequest {
                max_entries: remaining,
                from_cursor,
            }))
            .await
        {
            Ok(response) => response.into_inner(),
            Err(status) if is_snapshot_walk_reset_status(&status, is_continuation_page) => {
                return Ok(SnapshotWalkAttempt::Restart);
            }
            Err(status) => return Err(status),
        };
        let page_epoch = response
            .chain_view
            .and_then(|chain_view| chain_view.chain_epoch)
            .ok_or_else(|| {
                ExplorerError::internal("MempoolSnapshotResponse.chain_view.chain_epoch missing")
            })?;
        if let Some(ref first_anchor) = anchor {
            if !same_snapshot_epoch(&first_anchor.chain_epoch, &page_epoch)
                || response.events_resume_cursor != first_anchor.events_resume_cursor
            {
                return Ok(SnapshotWalkAttempt::Restart);
            }
        } else {
            anchor = Some(SnapshotWalkAnchor {
                chain_epoch: page_epoch,
                snapshot_age_millis: response.snapshot_age_millis,
                events_resume_cursor: response.events_resume_cursor,
            });
        }
        if response.entries.is_empty() && !response.next_cursor.is_empty() {
            return Err(ExplorerError::internal(
                "MempoolSnapshotResponse returned next_cursor with an empty page",
            )
            .into());
        }
        let walk_epoch = &anchor
            .as_ref()
            .ok_or_else(|| ExplorerError::internal("mempool snapshot page has no walk anchor"))?
            .chain_epoch;
        let page_cap = usize::try_from(remaining).unwrap_or(usize::MAX);
        for entry in response.entries.iter().take(page_cap) {
            observed_entries = observed_entries.saturating_add(1);
            if entry.compact_transaction_data.is_some() {
                observe(&mut output, walk_epoch, entry)?;
            }
        }
        drop(response.entries);
        let next_cursor = response.next_cursor;
        if next_cursor.is_empty() || observed_entries >= max_total_entries {
            let walk_anchor = anchor.ok_or_else(|| {
                ExplorerError::internal("mempool snapshot walk completed without an anchor")
            })?;
            return Ok(SnapshotWalkAttempt::Completed(DrainedMempoolWalk {
                chain_epoch: walk_anchor.chain_epoch,
                snapshot_age_millis: walk_anchor.snapshot_age_millis,
                output,
            }));
        }
        from_cursor = next_cursor;
    }
}

fn same_snapshot_epoch(left: &chain::ChainEpoch, right: &chain::ChainEpoch) -> bool {
    left.network_name == right.network_name
        && left.chain_epoch_id == right.chain_epoch_id
        && left.visible_tip == right.visible_tip
}

fn is_snapshot_walk_reset_status(status: &Status, is_continuation_page: bool) -> bool {
    if !is_continuation_page {
        return false;
    }
    let details = status.get_error_details();
    let Some(error_detail) = details.error_info() else {
        return false;
    };
    if error_detail.domain != ZINDER_ERROR_DOMAIN {
        return false;
    }
    let Some(reason) = ErrorReason::from_str_name(&error_detail.reason) else {
        return false;
    };
    if status.code() != zinder_proto::reason_policy(reason).code {
        return false;
    }
    matches!(
        reason,
        ErrorReason::ChainEpochPinUnavailable
            | ErrorReason::SnapshotPageCursorExpired
            | ErrorReason::MempoolEventCursorExpired
    )
}

/// Parses facts from a decoded unmined entry admitted by the snapshot walk.
fn parse_fact_set(entry: &MempoolEntry) -> Result<TransactionPublicFactSet, Status> {
    zinder_source::parse_unmined_transaction_public_fact_set(&entry.raw_transaction_bytes)
        .map_err(|error| ExplorerError::internal(error.to_string()).into())
}

/// Returns the height of the block after `chain_epoch`'s visible tip, whose
/// ZIP 317 marginal fee prices a pending transaction, or `None` when the
/// epoch carries no tip.
pub(super) fn next_block_height(chain_epoch: &chain::ChainEpoch) -> Option<BlockHeight> {
    chain_epoch
        .visible_tip
        .as_ref()
        .map(|tip| BlockHeight::new(tip.height.saturating_add(1)))
}

/// Returns the fee a pending transaction pays, when its own bytes determine
/// it.
///
/// The mempool surfaces resolve no previous outputs, so the fee is known only
/// where [`TransactionFeeBasis::new`] needs no previous-output value. Facts
/// that give an impossible fee leave it unknown rather than failing the read.
pub(super) fn pending_paid_fee_zat(fact_set: &TransactionPublicFactSet) -> Option<u64> {
    match TransactionFeeBasis::new(
        &fact_set.public_facts,
        Some(fact_set.intrinsic_value_balances),
        fact_set
            .transparent_inputs
            .iter()
            .map(|input| input.spent_outpoint),
        fact_set
            .transparent_outputs
            .iter()
            .map(|output| output.value_zat),
    ) {
        Ok(TransactionFeeBasis::Known { fee_zat }) => Some(fee_zat),
        Ok(TransactionFeeBasis::NeedsInputValues(_) | TransactionFeeBasis::Unknown) | Err(_) => {
            None
        }
    }
}

fn build_mempool_activity_entry(
    entry: &MempoolEntry,
    fact_set: &TransactionPublicFactSet,
    activations: &NetworkUpgradeActivations,
    fee_height: Option<BlockHeight>,
) -> MempoolActivityEntry {
    let facts = &fact_set.public_facts;
    let counts = facts.counts;
    let zip317_conventional_fee_zat = fee_height
        .and_then(|fee_height| zip317_conventional_fee_zat(facts, activations, fee_height));
    let logical_actions = fee_height
        .and_then(|fee_height| facts.zip317_logical_actions(activations, fee_height))
        .unwrap_or(0);
    MempoolActivityEntry {
        transaction_id: encode_rpc_transaction_id_hex(facts.transaction_id),
        first_seen_unix_millis: entry.first_seen_unix_millis,
        size_bytes: facts.size_bytes,
        privacy_shape: encode_privacy_shape(facts.privacy_shape) as i32,
        version: Some(encode_transaction_version(facts.version)),
        zip317_conventional_fee_zat,
        paid_fee_zat: pending_paid_fee_zat(fact_set),
        logical_actions,
        component_counts: Some(encode_component_counts(counts)),
        transparent_output_total_zat: transparent_output_total_zat(fact_set),
    }
}

/// Sums every transparent output the transaction creates, post-quantum ones
/// included, from its parsed facts.
fn transparent_output_total_zat(fact_set: &TransactionPublicFactSet) -> u64 {
    fact_set
        .transparent_outputs
        .iter()
        .fold(0_u64, |total, output| {
            total.saturating_add(output.value_zat)
        })
}

const fn encode_transaction_version_kind(
    version: CoreTransactionVersion,
) -> TransactionVersionKind {
    match version {
        CoreTransactionVersion::V1 => TransactionVersionKind::V1,
        CoreTransactionVersion::V2 => TransactionVersionKind::V2,
        CoreTransactionVersion::V3 => TransactionVersionKind::V3,
        CoreTransactionVersion::V4 => TransactionVersionKind::V4,
        CoreTransactionVersion::V5 => TransactionVersionKind::V5,
        CoreTransactionVersion::V6 => TransactionVersionKind::V6,
        CoreTransactionVersion::V7 => TransactionVersionKind::V7,
        CoreTransactionVersion::Unsupported { .. } => TransactionVersionKind::Unsupported,
    }
}

pub(super) fn encode_transaction_version(version: CoreTransactionVersion) -> WireVersion {
    let kind = encode_transaction_version_kind(version);
    let version_group_id = match version {
        CoreTransactionVersion::Unsupported {
            version_group_id, ..
        } => version_group_id,
        CoreTransactionVersion::V1
        | CoreTransactionVersion::V2
        | CoreTransactionVersion::V3
        | CoreTransactionVersion::V4
        | CoreTransactionVersion::V5
        | CoreTransactionVersion::V6
        | CoreTransactionVersion::V7 => None,
    };
    WireVersion {
        kind: kind as i32,
        effective_version: version.effective_version(),
        version_group_id,
    }
}

/// Returns the trailing 4 internal-byte-order bytes as a big-endian `u32`.
///
/// The caller passes the canonical RPC-form 64-character hex string;
/// decode failures produce 0 so a pathological wallet response cannot
/// panic the activity sort.
fn transaction_id_tail(transaction_id_rpc_hex: &str) -> u32 {
    let Ok(internal_bytes) = decode_rpc_transaction_id_hex(transaction_id_rpc_hex) else {
        return 0;
    };
    let bytes = internal_bytes.as_bytes();
    let mut tail = [0_u8; 4];
    tail.copy_from_slice(&bytes[bytes.len() - 4..]);
    u32::from_be_bytes(tail)
}

fn encode_activity_cursor(first_seen_unix_millis: u64, transaction_id_tail: u32) -> Vec<u8> {
    let mut bytes = Vec::with_capacity(CURSOR_BYTES);
    bytes.extend_from_slice(&first_seen_unix_millis.to_be_bytes());
    bytes.extend_from_slice(&transaction_id_tail.to_be_bytes());
    bytes
}

fn decode_activity_cursor(cursor: &[u8]) -> Result<Option<(u64, u32)>, Status> {
    if cursor.is_empty() {
        return Ok(None);
    }
    if cursor.len() != CURSOR_BYTES {
        return Err(ExplorerError::invalid_request(format!(
            "MempoolActivity cursor must be {CURSOR_BYTES} bytes; got {}",
            cursor.len()
        ))
        .into());
    }
    let mut millis_bytes = [0_u8; 8];
    millis_bytes.copy_from_slice(&cursor[0..8]);
    let mut tail_bytes = [0_u8; 4];
    tail_bytes.copy_from_slice(&cursor[8..12]);
    Ok(Some((
        u64::from_be_bytes(millis_bytes),
        u32::from_be_bytes(tail_bytes),
    )))
}

fn current_unix_millis() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |elapsed| {
            u64::try_from(elapsed.as_millis()).unwrap_or(u64::MAX)
        })
}

#[cfg(test)]
mod tests {
    #![allow(
        missing_docs,
        reason = "Unit test names describe the behavior under test."
    )]

    use super::{build_mempool_activity_entry, build_mempool_snapshot_page};
    use zinder_core::{
        BlockHeight, Network, NetworkUpgradeActivations, TransactionId,
        wire::encode_rpc_transaction_id_hex,
    };
    use zinder_proto::v1::chain;
    use zinder_source::{decode::decode_transaction, parse_unmined_transaction_public_fact_set};

    #[test]
    fn mempool_activity_entry_uses_parsed_counts_and_live_output_total()
    -> Result<(), Box<dyn std::error::Error>> {
        let raw_transaction_bytes = transparent_transaction_bytes();
        let fact_set = parse_unmined_transaction_public_fact_set(&raw_transaction_bytes)?;
        let transaction_id = fact_set.public_facts.transaction_id;
        let entry = chain::MempoolEntry {
            transaction_id: encode_rpc_transaction_id_hex(transaction_id),
            auth_digest: String::new(),
            raw_transaction_bytes,
            compact_transaction_data: Some(chain::CompactTransactionData::default()),
            first_seen_unix_millis: 1_700_000_000_000,
            first_seen_chain_epoch: None,
            transparent_outputs: vec![
                transparent_output(transaction_id, 0, 1_000, vec![0x51]),
                transparent_output(transaction_id, 1, 2_500, vec![0x52]),
            ],
            transparent_spends: Vec::new(),
        };

        let activity = build_mempool_activity_entry(
            &entry,
            &fact_set,
            &NetworkUpgradeActivations::empty(Network::ZcashMainnet),
            Some(BlockHeight::new(1)),
        );
        // One transparent input and two outputs are two logical actions,
        // priced at the pre-reduction Mainnet marginal fee.
        assert_eq!(activity.zip317_conventional_fee_zat, Some(10_000));
        // The input's previous output is unknown, so the paid fee is too.
        assert_eq!(activity.paid_fee_zat, None);
        let counts = activity.component_counts.ok_or_else(|| {
            std::io::Error::other("mempool activity entry must carry component counts")
        })?;

        assert_eq!(counts.transparent_input_count, 1);
        assert_eq!(counts.transparent_output_count, 2);
        assert_eq!(counts.sapling_spend_count, 0);
        assert_eq!(counts.sapling_output_count, 0);
        assert_eq!(counts.orchard_action_count, 0);
        assert_eq!(counts.ironwood_action_count, 0);
        assert_eq!(activity.transparent_output_total_zat, 3_500);
        Ok(())
    }

    #[test]
    fn mempool_activity_total_counts_post_quantum_outputs() -> Result<(), Box<dyn std::error::Error>>
    {
        let chain = zinder_testkit::Nu8RegtestChain::load()?;
        let height = BlockHeight::new(111);
        let oracle = chain
            .oracles(height)
            .get(1)
            .ok_or("block 111 has no spend")?;
        assert_ne!(oracle.post_quantum_outputs.len(), 0);
        let mut entry = mempool_entry(chain.transaction_bytes(height, 1)?, 1_700_000_000_000)?;
        // An entry list without the post-quantum outputs leaves the total unchanged.
        entry.transparent_outputs = oracle
            .script_outputs
            .iter()
            .map(|(index, value_zat)| {
                transparent_output(oracle.transaction_id, *index, *value_zat, vec![0x51])
            })
            .collect();
        let fact_set = parse_unmined_transaction_public_fact_set(&entry.raw_transaction_bytes)?;

        let activity = build_mempool_activity_entry(
            &entry,
            &fact_set,
            chain.activations(),
            Some(BlockHeight::new(121)),
        );

        assert_eq!(
            activity.transparent_output_total_zat,
            oracle.output_total_zat()
        );
        assert_eq!(activity.paid_fee_zat, oracle.explicit_fee_zat);
        Ok(())
    }

    #[test]
    fn mempool_snapshot_page_keeps_full_totals_with_a_bounded_page()
    -> Result<(), Box<dyn std::error::Error>> {
        let first = mempool_entry(transparent_transaction_bytes(), 1_700_000_000_000)?;
        let mut newer_bytes = transparent_transaction_bytes();
        let lock_time_offset = newer_bytes.len().saturating_sub(4);
        newer_bytes[lock_time_offset..].copy_from_slice(&1_u32.to_le_bytes());
        let newer = mempool_entry(newer_bytes, 1_700_000_000_100)?;

        let page = build_mempool_snapshot_page(
            &chain::MempoolSnapshotResponse {
                entries: vec![first, newer],
                ..Default::default()
            },
            &NetworkUpgradeActivations::empty(Network::ZcashRegtest),
            1,
            None,
            1_700_000_001_000,
        )?;

        assert_eq!(page.summary.transaction_count, 2);
        assert_eq!(page.entries.len(), 1);
        assert_eq!(page.entries[0].first_seen_unix_millis, 1_700_000_000_100);
        assert_eq!(
            page.summary.total_size_bytes,
            u64::from(page.entries[0].size_bytes).saturating_mul(2)
        );
        assert_eq!(
            page.summary.oldest_entry_age_millis, 1_000,
            "the summary must include entries excluded from the bounded page",
        );
        assert_ne!(page.next_cursor, [] as [u8; 0]);
        Ok(())
    }

    #[test]
    fn snapshot_page_prices_entries_at_the_block_after_the_visible_tip()
    -> Result<(), Box<dyn std::error::Error>> {
        let entry = mempool_entry(transparent_transaction_bytes(), 1_700_000_000_000)?;

        // Mainnet lowers the marginal fee from 5,000 to 1,000 zatoshis per
        // logical action at height 3,590,000. The entry is billed the
        // two-action grace floor.
        for (visible_tip_height, fee_zat) in [(3_589_998, 10_000), (3_589_999, 2_000)] {
            let page = build_mempool_snapshot_page(
                &chain::MempoolSnapshotResponse {
                    chain_view: Some(chain_view_at(visible_tip_height)),
                    entries: vec![entry.clone()],
                    ..Default::default()
                },
                &NetworkUpgradeActivations::empty(Network::ZcashMainnet),
                10,
                None,
                1_700_000_001_000,
            )?;

            assert_eq!(
                page.entries
                    .iter()
                    .map(|entry| entry.zip317_conventional_fee_zat)
                    .collect::<Vec<_>>(),
                [Some(fee_zat)],
                "visible tip {visible_tip_height}"
            );
        }
        Ok(())
    }

    #[test]
    fn snapshot_page_prices_nu8_v7_mempool_entry() -> Result<(), Box<dyn std::error::Error>> {
        let chain = zinder_testkit::Nu8RegtestChain::load()?;
        let nu8_height = BlockHeight::new(zinder_testkit::NU8_ACTIVATION_HEIGHT.value() + 1);
        let oracle = chain
            .oracles(nu8_height)
            .get(1)
            .ok_or("NU8 fixture block has no spend")?;
        let nu8_entry = mempool_entry(chain.transaction_bytes(nu8_height, 1)?, 1_700_000_000_000)?;
        let page = build_mempool_snapshot_page(
            &chain::MempoolSnapshotResponse {
                chain_view: Some(chain_view_at(zinder_testkit::NU8_ACTIVATION_HEIGHT.value())),
                entries: vec![nu8_entry],
                ..Default::default()
            },
            chain.activations(),
            10,
            None,
            1_700_000_001_000,
        )?;

        assert_eq!(page.entries.len(), 1);
        let row = &page.entries[0];
        assert_eq!(row.paid_fee_zat, oracle.explicit_fee_zat);
        assert_eq!(row.transparent_output_total_zat, oracle.output_total_zat());
        // Block 111 tx 1 has 1 script input and 1 script + 1 post-quantum output (3 logical actions),
        // priced at Regtest Revision 2 (1,000 zat/action).
        assert_eq!(row.logical_actions, 3);
        assert_eq!(row.zip317_conventional_fee_zat, Some(3_000));
        Ok(())
    }

    #[test]
    fn snapshot_page_without_visible_tip_returns_zero_logical_actions_fail_closed()
    -> Result<(), Box<dyn std::error::Error>> {
        let chain = zinder_testkit::Nu8RegtestChain::load()?;
        let nu8_height = BlockHeight::new(zinder_testkit::NU8_ACTIVATION_HEIGHT.value() + 1);
        let v5_entry = mempool_entry(transparent_transaction_bytes(), 1_700_000_000_000)?;
        let v7_entry = mempool_entry(chain.transaction_bytes(nu8_height, 1)?, 1_700_000_000_100)?;
        let page = build_mempool_snapshot_page(
            &chain::MempoolSnapshotResponse {
                chain_view: None,
                entries: vec![v5_entry, v7_entry],
                ..Default::default()
            },
            chain.activations(),
            10,
            None,
            1_700_000_001_000,
        )?;

        assert_eq!(page.entries.len(), 2);
        for row in &page.entries {
            assert_eq!(row.logical_actions, 0);
            assert_eq!(row.zip317_conventional_fee_zat, None);
        }
        Ok(())
    }

    fn chain_view_at(visible_tip_height: u32) -> chain::ChainView {
        chain::ChainView {
            coverage: None,
            chain_epoch: Some(chain::ChainEpoch {
                visible_tip: Some(chain::BlockTip {
                    height: visible_tip_height,
                    hash: "11".repeat(32),
                }),
                ..Default::default()
            }),
            ..Default::default()
        }
    }

    fn transparent_transaction_bytes() -> Vec<u8> {
        let mut bytes = vec![1, 0, 0, 0, 1];
        bytes.extend_from_slice(&[0xA5; 32]);
        bytes.extend_from_slice(&0_u32.to_le_bytes());
        bytes.push(0);
        bytes.extend_from_slice(&u32::MAX.to_le_bytes());
        bytes.push(2);
        for (value_zat, script_pub_key) in [(1_000_u64, 0x51_u8), (2_500_u64, 0x52_u8)] {
            bytes.extend_from_slice(&value_zat.to_le_bytes());
            bytes.extend_from_slice(&[1, script_pub_key]);
        }
        bytes.extend_from_slice(&0_u32.to_le_bytes());
        bytes
    }

    fn mempool_entry(
        raw_transaction_bytes: Vec<u8>,
        first_seen_unix_millis: u64,
    ) -> Result<chain::MempoolEntry, Box<dyn std::error::Error>> {
        let facts = decode_transaction(&raw_transaction_bytes)?.unmined_public_facts()?;
        Ok(chain::MempoolEntry {
            transaction_id: encode_rpc_transaction_id_hex(facts.transaction_id),
            auth_digest: String::new(),
            raw_transaction_bytes,
            compact_transaction_data: Some(chain::CompactTransactionData::default()),
            first_seen_unix_millis,
            first_seen_chain_epoch: None,
            transparent_outputs: Vec::new(),
            transparent_spends: Vec::new(),
        })
    }

    fn transparent_output(
        transaction_id: TransactionId,
        output_index: u32,
        value_zat: u64,
        script_pub_key: Vec<u8>,
    ) -> chain::TransparentMempoolOutput {
        chain::TransparentMempoolOutput {
            lock_hash: vec![0xA5; 32],
            lock: Some(chain::transparent_mempool_output::Lock::ScriptPubKey(
                script_pub_key,
            )),
            outpoint: Some(chain::OutPoint {
                transaction_id: encode_rpc_transaction_id_hex(transaction_id),
                output_index,
            }),
            value_zat,
        }
    }
}
