//! `ExplorerQuery.CommitmentRootSearch` handler.

use std::{collections::HashSet, future::Future, num::NonZeroU32, sync::Arc};

use tonic::{Request, Response, Status};
use zinder_core::{
    BlockHash, BlockHeight, ChainEpoch, FinalNoteCommitmentRoot,
    ShieldedProtocol as CoreShieldedProtocol, wire::encode_rpc_block_hash_hex,
};
use zinder_materialized_views::MaterializedViewRead;
use zinder_materialized_views::{
    COMMITMENT_ROOT_SEARCH_CONSUMER_NAME, CommitmentRootBackfillCoverage,
    CommitmentRootSearchConsumer, MaterializedViewState, MaterializedViewStore,
};
use zinder_proto::capabilities::EXPLORER_COMMITMENT_ROOT_SEARCH_V1;
use zinder_proto::v1::explorer::{
    CommitmentRootMatch, CommitmentRootSearchCoverage, CommitmentRootSearchDisplacedCoverage,
    CommitmentRootSearchRequest, CommitmentRootSearchResponse, ShieldedProtocol,
};
use zinder_query::CanonicalReader;
use zinder_store::chain_epoch_message;

use super::canonical_read::{ExplorerCanonicalSource, internal_storage_error};
use super::clamp_max_entries;
use super::error::ExplorerError;
use super::freshness::{
    UpstreamObservationCache, attach_upstream_observation, build_explorer_freshness,
};

const DEFAULT_COMMITMENT_ROOT_SEARCH_MATCHES: u32 = 64;
const MAX_COMMITMENT_ROOT_SEARCH_MATCHES: u32 = 1024;
const MAX_COMMITMENT_ROOT_SEARCH_SCANNED_CANDIDATES: usize = 4_096;

/// Shared dependencies for `CommitmentRootSearch`.
pub(crate) struct CommitmentRootSearchContext<'store> {
    pub(crate) canonical_store: &'store ExplorerCanonicalSource,
    pub(crate) materialized_view_store: &'store MaterializedViewStore,
    pub(crate) upstream_observation_cache: &'store UpstreamObservationCache,
}

struct CommitmentRootSearchOutcome {
    epoch: ChainEpoch,
    matches: Vec<CommitmentRootMatch>,
    coverage: CommitmentRootSearchCoverage,
    displaced_matches: Vec<CommitmentRootMatch>,
    displaced_coverage: CommitmentRootSearchDisplacedCoverage,
}

/// Serves `ExplorerQuery.CommitmentRootSearch`.
pub(crate) async fn query_commitment_root_search(
    context: CommitmentRootSearchContext<'_>,
    request: Request<CommitmentRootSearchRequest>,
) -> Result<Response<CommitmentRootSearchResponse>, Status> {
    let inner = request.into_inner();
    let root_bytes: [u8; 32] = inner.root.as_slice().try_into().map_err(|_| {
        ExplorerError::invalid_request("CommitmentRootSearchRequest.root must be exactly 32 bytes")
    })?;
    let root = FinalNoteCommitmentRoot::from_bytes(root_bytes);
    let max_matches = clamp_max_entries(
        inner.max_matches,
        DEFAULT_COMMITMENT_ROOT_SEARCH_MATCHES,
        MAX_COMMITMENT_ROOT_SEARCH_MATCHES,
    );

    let (reader, epoch) = context.canonical_store.resolve_pinned_reader(None).await?;
    let outcome = read_commitment_root_search(
        reader,
        context.materialized_view_store,
        epoch,
        root,
        max_matches,
    )
    .await?;

    let freshness = attach_upstream_observation(
        context.upstream_observation_cache,
        build_explorer_freshness(
            Some(context.materialized_view_store),
            EXPLORER_COMMITMENT_ROOT_SEARCH_V1,
            Some(chain_epoch_message(outcome.epoch)),
            0,
        )?,
    )
    .await;

    Ok(Response::new(CommitmentRootSearchResponse {
        freshness: Some(freshness),
        matches: outcome.matches,
        coverage: Some(outcome.coverage),
        displaced_matches: outcome.displaced_matches,
        displaced_coverage: Some(outcome.displaced_coverage),
    }))
}

async fn read_commitment_root_search(
    reader: Arc<dyn CanonicalReader>,
    mv_store: &MaterializedViewStore,
    epoch: ChainEpoch,
    root: FinalNoteCommitmentRoot,
    max_matches: u32,
) -> Result<CommitmentRootSearchOutcome, Status> {
    if !mv_store.has_consumer(COMMITMENT_ROOT_SEARCH_CONSUMER_NAME) {
        return Err(ExplorerError::unsupported(
            "CommitmentRootSearch is omitted by the selected materialized-view workload",
        )
        .into());
    }
    let limit = max_matches as usize;
    let mv_snapshot = read_mv_search_snapshot(mv_store, root).await?;

    let (matches, canonical_scan_complete) =
        collect_canonical_matches(reader.as_ref(), epoch, &mv_snapshot.candidates, limit).await?;

    let canonical_tip_hash = reader
        .block_header_at(epoch.visible_tip_height)
        .await
        .map_err(internal_storage_error)?
        .map(|header| header.block_hash);
    let coverage = build_canonical_coverage(
        reader.as_ref(),
        epoch,
        mv_snapshot.backfill,
        mv_snapshot.consumer_state,
        canonical_tip_hash,
        canonical_scan_complete,
    );
    let (displaced_matches, displaced_coverage) =
        read_displaced_matches(reader.as_ref(), epoch, root, limit).await?;

    Ok(CommitmentRootSearchOutcome {
        epoch,
        matches,
        coverage,
        displaced_matches,
        displaced_coverage,
    })
}

struct MaterializedRootSearchSnapshot {
    backfill: Option<CommitmentRootBackfillCoverage>,
    consumer_state: Option<MaterializedViewState>,
    candidates: Vec<zinder_materialized_views::CommitmentRootIndexEntry>,
}

async fn read_mv_search_snapshot(
    mv_store: &MaterializedViewStore,
    root: FinalNoteCommitmentRoot,
) -> Result<MaterializedRootSearchSnapshot, Status> {
    let mv_store = mv_store.clone();
    tokio::task::spawn_blocking(move || {
        let snapshot = mv_store.read_snapshot();
        super::error::require_current_views(&snapshot, "CommitmentRootSearch")?;
        let backfill = CommitmentRootSearchConsumer::backfill_coverage(&snapshot)
            .map_err(|error| ExplorerError::internal(error.to_string()))?;
        let consumer_state = snapshot
            .consumer_state(COMMITMENT_ROOT_SEARCH_CONSUMER_NAME)
            .map_err(|error| ExplorerError::internal(error.to_string()))?;
        let candidates = CommitmentRootSearchConsumer::search_snapshot_page(
            &snapshot,
            root,
            None,
            MAX_COMMITMENT_ROOT_SEARCH_SCANNED_CANDIDATES,
        )
        .map_err(|error| ExplorerError::internal(error.to_string()))?;
        drop(snapshot);
        Ok::<_, Status>(MaterializedRootSearchSnapshot {
            backfill,
            consumer_state,
            candidates,
        })
    })
    .await
    .map_err(|error| {
        Status::from(ExplorerError::internal(format!(
            "materialized view task failed: {error}"
        )))
    })?
}

async fn collect_canonical_matches(
    reader: &dyn CanonicalReader,
    epoch: ChainEpoch,
    candidates: &[zinder_materialized_views::CommitmentRootIndexEntry],
    limit: usize,
) -> Result<(Vec<CommitmentRootMatch>, bool), Status> {
    let mut offset = 0_usize;
    collect_canonical_matches_with(
        (limit, MAX_COMMITMENT_ROOT_SEARCH_SCANNED_CANDIDATES),
        |_after, page_size| {
            let end = offset.saturating_add(page_size).min(candidates.len());
            let batch = candidates[offset..end].to_vec();
            offset = end;
            async move { Ok(batch) }
        },
        |batch, remaining| filter_canonical_matches(reader, epoch, batch, remaining),
    )
    .await
}

async fn collect_canonical_matches_with<Entry, FetchBatch, FetchFut, FilterBatch, FilterFut>(
    limits: (usize, usize),
    mut fetch_batch: FetchBatch,
    mut filter_batch: FilterBatch,
) -> Result<(Vec<CommitmentRootMatch>, bool), Status>
where
    Entry: Copy,
    FetchBatch: FnMut(Option<&Entry>, usize) -> FetchFut,
    FetchFut: Future<Output = Result<Vec<Entry>, Status>>,
    FilterBatch: FnMut(Vec<Entry>, usize) -> FilterFut,
    FilterFut: Future<Output = Result<Vec<CommitmentRootMatch>, Status>>,
{
    let (limit, max_scanned_candidates) = limits;
    if limit == 0 {
        return Ok((Vec::new(), true));
    }
    let mut matches = Vec::with_capacity(limit);
    let mut after = None;
    let mut total_scanned = 0_usize;
    let mut scan_complete = true;
    loop {
        let remaining_budget = max_scanned_candidates.saturating_sub(total_scanned);
        if remaining_budget == 0 {
            scan_complete = false;
            break;
        }
        let page_size = limit.clamp(64, 256).min(remaining_budget);
        let batch = fetch_batch(after.as_ref(), page_size).await?;
        if batch.is_empty() {
            break;
        }
        let exhausted = batch.len() < page_size;
        after = batch.last().copied();
        total_scanned = total_scanned.saturating_add(batch.len());
        let remaining = limit.saturating_sub(matches.len());
        let accepted = filter_batch(batch, remaining).await?;
        matches.extend(accepted);
        if matches.len() >= limit || exhausted {
            break;
        }
        if total_scanned >= max_scanned_candidates {
            scan_complete = false;
            break;
        }
    }
    Ok((matches, scan_complete))
}

async fn filter_canonical_matches(
    reader: &dyn CanonicalReader,
    epoch: ChainEpoch,
    candidates: Vec<zinder_materialized_views::CommitmentRootIndexEntry>,
    limit: usize,
) -> Result<Vec<CommitmentRootMatch>, Status> {
    let heights: Vec<BlockHeight> = candidates
        .iter()
        .map(|candidate| candidate.block_height)
        .collect();
    let headers = reader
        .block_headers_at(&heights)
        .await
        .map_err(internal_storage_error)?;
    let mut matches = Vec::with_capacity(candidates.len().min(limit));
    for (candidate, maybe_header) in candidates.iter().zip(headers) {
        if matches.len() >= limit {
            break;
        }
        let Some(header) = maybe_header else {
            continue;
        };
        let within_epoch = candidate.block_height <= epoch.visible_tip_height;
        let hash_matches = header.block_hash == candidate.block_hash;
        if within_epoch && hash_matches {
            matches.push(CommitmentRootMatch {
                block_height: candidate.block_height.value(),
                block_hash: encode_rpc_block_hash_hex(candidate.block_hash),
                block_time_unix_seconds: candidate.block_time_unix_seconds,
                protocol: encode_shielded_protocol(candidate.protocol)? as i32,
            });
        }
    }
    Ok(matches)
}

#[expect(
    clippy::too_many_arguments,
    reason = "coverage helper combines epoch, view bounds, consumer state, tip check, and scan-budget status"
)]
fn build_canonical_coverage(
    reader: &dyn CanonicalReader,
    epoch: ChainEpoch,
    backfill: Option<CommitmentRootBackfillCoverage>,
    consumer_state: Option<MaterializedViewState>,
    canonical_tip_hash: Option<BlockHash>,
    scan_complete: bool,
) -> CommitmentRootSearchCoverage {
    let latest_indexed_height = consumer_state
        .map(|state| {
            state
                .tip_height
                .value()
                .min(epoch.visible_tip_height.value())
        })
        .or_else(|| backfill.map(|cov| cov.complete_through_height.value()));
    let mv_matches_canonical_epoch = consumer_state.is_some_and(|state| {
        state.chain_epoch_id == epoch.id
            && state.tip_height == epoch.visible_tip_height
            && canonical_tip_hash == Some(state.tip_hash)
    });
    let first_retained = reader.history_bounds().first_available_height();
    let earliest_root_height = earliest_shielded_activation_height(reader);
    let canonical_history_complete = scan_complete
        && first_retained == BlockHeight::new(1)
        && mv_matches_canonical_epoch
        && earliest_root_height.is_some_and(|earliest_root| {
            epoch.visible_tip_height < earliest_root
                || backfill.is_some_and(|cov| {
                    cov.complete_from_height <= earliest_root
                        && cov.complete_through_height >= epoch.visible_tip_height
                })
        });

    CommitmentRootSearchCoverage {
        complete_from_height: backfill.map(|cov| cov.complete_from_height.value()),
        complete_through_height: backfill.map(|cov| cov.complete_through_height.value()),
        latest_indexed_height,
        canonical_history_complete,
    }
}

fn earliest_shielded_activation_height(reader: &dyn CanonicalReader) -> Option<BlockHeight> {
    let activations = reader.network_upgrade_activations()?;
    let min_height = ["Sapling", "Orchard", "Ironwood"]
        .into_iter()
        .filter_map(|name| activations.activation_height_by_name(name))
        .min()
        .unwrap_or(BlockHeight::new(1));
    Some(min_height.max(BlockHeight::new(1)))
}

struct DisplacedPageBatch<Cursor> {
    matches: Vec<zinder_core::DisplacedRootCandidate>,
    has_more: bool,
    next_cursor: Option<Cursor>,
    coverage: Option<zinder_core::DisplacedRootArchiveCoverage>,
    scan_complete: bool,
    scanned_work: usize,
}

async fn read_displaced_matches(
    reader: &dyn CanonicalReader,
    epoch: ChainEpoch,
    root: FinalNoteCommitmentRoot,
    limit: usize,
) -> Result<
    (
        Vec<CommitmentRootMatch>,
        CommitmentRootSearchDisplacedCoverage,
    ),
    Status,
> {
    let page_limit_u32 = u32::try_from(limit.clamp(64, 256)).unwrap_or(256);
    let page_limit = NonZeroU32::new(page_limit_u32).unwrap_or(NonZeroU32::MIN);
    collect_displaced_matches_with(
        (
            limit,
            page_limit,
            MAX_COMMITMENT_ROOT_SEARCH_SCANNED_CANDIDATES,
        ),
        epoch,
        |cursor, batch_limit| async move {
            let page = reader
                .search_displaced_final_note_commitment_roots_page(root, cursor, batch_limit)
                .await
                .map_err(internal_storage_error)?;
            Ok(DisplacedPageBatch {
                matches: page.matches,
                has_more: page.has_more,
                next_cursor: page.next_cursor,
                coverage: page.coverage,
                scan_complete: page.scan_complete,
                scanned_work: page.scanned_work,
            })
        },
        |heights| async move {
            reader
                .block_headers_at(&heights)
                .await
                .map_err(internal_storage_error)
        },
    )
    .await
}

async fn collect_displaced_matches_with<Cursor, FetchPage, FetchFut, FetchHeaders, HeadersFut>(
    limits: (usize, NonZeroU32, usize),
    epoch: ChainEpoch,
    mut fetch_page: FetchPage,
    mut fetch_headers: FetchHeaders,
) -> Result<
    (
        Vec<CommitmentRootMatch>,
        CommitmentRootSearchDisplacedCoverage,
    ),
    Status,
>
where
    FetchPage: FnMut(Option<Cursor>, NonZeroU32) -> FetchFut,
    FetchFut: Future<Output = Result<DisplacedPageBatch<Cursor>, Status>>,
    FetchHeaders: FnMut(Vec<BlockHeight>) -> HeadersFut,
    HeadersFut: Future<Output = Result<Vec<Option<zinder_core::BlockHeaderArtifact>>, Status>>,
{
    let (limit, page_limit, max_scanned_work) = limits;
    let mut cursor = None;
    let mut seen = HashSet::with_capacity(limit);
    let mut matches = Vec::with_capacity(limit);
    let mut all_pages_complete = true;
    let mut total_scanned_work = 0_usize;

    let archive_coverage = loop {
        let page = fetch_page(cursor, page_limit).await?;
        total_scanned_work = total_scanned_work.saturating_add(page.scanned_work);
        if !page.scan_complete {
            all_pages_complete = false;
        }
        if limit > 0 && !page.matches.is_empty() {
            let heights: Vec<BlockHeight> = page
                .matches
                .iter()
                .map(|candidate| candidate.block_id.height)
                .collect();
            let headers = fetch_headers(heights).await?;
            append_filtered_displaced_page(
                epoch,
                &page.matches,
                &headers,
                limit,
                (&mut seen, &mut matches),
            )?;
        }
        if limit == 0 || matches.len() >= limit || !page.has_more {
            break page.coverage;
        }
        if !page.scan_complete || total_scanned_work >= max_scanned_work {
            all_pages_complete = false;
            break page.coverage;
        }
        cursor = page.next_cursor;
        if cursor.is_none() {
            break page.coverage;
        }
    };

    let coverage = encode_displaced_coverage(archive_coverage, all_pages_complete);
    Ok((matches, coverage))
}

fn append_filtered_displaced_page(
    epoch: ChainEpoch,
    candidates: &[zinder_core::DisplacedRootCandidate],
    headers: &[Option<zinder_core::BlockHeaderArtifact>],
    limit: usize,
    output: (
        &mut HashSet<(BlockHeight, BlockHash, CoreShieldedProtocol)>,
        &mut Vec<CommitmentRootMatch>,
    ),
) -> Result<(), Status> {
    let (seen, matches) = output;
    for (candidate, maybe_header) in candidates.iter().zip(headers) {
        if matches.len() >= limit {
            break;
        }
        let still_canonical = candidate.block_id.height <= epoch.visible_tip_height
            && maybe_header
                .as_ref()
                .is_some_and(|header| header.block_hash == candidate.block_id.hash);
        if still_canonical {
            continue;
        }
        let dedup_key = (
            candidate.block_id.height,
            candidate.block_id.hash,
            candidate.protocol,
        );
        if !seen.insert(dedup_key) {
            continue;
        }
        matches.push(CommitmentRootMatch {
            block_height: candidate.block_id.height.value(),
            block_hash: encode_rpc_block_hash_hex(candidate.block_id.hash),
            block_time_unix_seconds: candidate.block_time_unix_seconds,
            protocol: encode_shielded_protocol(candidate.protocol)? as i32,
        });
    }
    Ok(())
}

const fn encode_displaced_coverage(
    coverage: Option<zinder_core::DisplacedRootArchiveCoverage>,
    scan_complete: bool,
) -> CommitmentRootSearchDisplacedCoverage {
    match coverage {
        Some(cov) => CommitmentRootSearchDisplacedCoverage {
            activation_event_sequence: Some(cov.activation_event_sequence),
            activation_epoch_id: Some(cov.activation_epoch.value()),
            activated_at_millis: Some(cov.activated_at.value()),
            captured_block_count: cov.captured_block_count,
            root_artifact_unavailable_count: cov.root_artifact_unavailable_count,
            captured_range_complete: scan_complete && cov.root_artifact_unavailable_count == 0,
        },
        None => CommitmentRootSearchDisplacedCoverage {
            activation_event_sequence: None,
            activation_epoch_id: None,
            activated_at_millis: None,
            captured_block_count: 0,
            root_artifact_unavailable_count: 0,
            captured_range_complete: false,
        },
    }
}

fn encode_shielded_protocol(protocol: CoreShieldedProtocol) -> Result<ShieldedProtocol, Status> {
    if protocol == CoreShieldedProtocol::Sapling {
        Ok(ShieldedProtocol::Sapling)
    } else if protocol == CoreShieldedProtocol::Orchard {
        Ok(ShieldedProtocol::Orchard)
    } else if protocol == CoreShieldedProtocol::Ironwood {
        Ok(ShieldedProtocol::Ironwood)
    } else {
        Err(ExplorerError::internal(format!(
            "unsupported shielded protocol variant: {protocol:?}"
        ))
        .into())
    }
}

#[cfg(test)]
mod tests {
    use zinder_core::{
        ArtifactSchemaVersion, BlockHeaderArtifact, BlockId, ChainEpochId, ChainTipMetadata,
        DisplacedRootArchiveCoverage, DisplacedRootCandidate, Network, UnixTimestampMillis,
    };

    use super::*;

    fn test_candidate(height: u32, hash_byte: u8) -> DisplacedRootCandidate {
        DisplacedRootCandidate {
            displacement_event_sequence: u64::from(height),
            displacement_epoch: ChainEpochId::new(1),
            root: FinalNoteCommitmentRoot::from_bytes([0xAA; 32]),
            block_id: BlockId::new(
                BlockHeight::new(height),
                BlockHash::from_bytes([hash_byte; 32]),
            ),
            block_time_unix_seconds: 1_750_000_000 + i64::from(height),
            protocol: CoreShieldedProtocol::Sapling,
        }
    }

    fn test_header(height: u32, hash_byte: u8) -> BlockHeaderArtifact {
        BlockHeaderArtifact {
            height: BlockHeight::new(height),
            block_hash: BlockHash::from_bytes([hash_byte; 32]),
            parent_hash: BlockHash::from_bytes([0x01; 32]),
            merkle_root_hash: [0x02; 32],
            commitment_bytes: [0x03; 32],
            block_time: 1_750_000_000 + i64::from(height),
            bits: 0x200f_0f0f,
            nonce: [0x04; 32],
            version: 4,
            block_size_bytes: 96,
        }
    }

    fn test_epoch(tip_height: u32) -> ChainEpoch {
        ChainEpoch {
            id: ChainEpochId::new(1),
            network: Network::ZcashRegtest,
            visible_tip_height: BlockHeight::new(tip_height),
            visible_tip_hash: BlockHash::from_bytes([0x33; 32]),
            settled_tip_height: BlockHeight::new(1),
            settled_tip_hash: BlockHash::from_bytes([0x11; 32]),
            artifact_schema_version: ArtifactSchemaVersion::new(1),
            tip_metadata: ChainTipMetadata::new(0, 0, 0),
            created_at: UnixTimestampMillis::new(1_750_000_000_000),
        }
    }

    fn sample_coverage() -> DisplacedRootArchiveCoverage {
        DisplacedRootArchiveCoverage {
            activation_event_sequence: 2,
            activation_epoch: ChainEpochId::new(1),
            activated_at: UnixTimestampMillis::new(1_750_000_000_000),
            captured_block_count: 5,
            root_artifact_unavailable_count: 0,
        }
    }

    #[tokio::test]
    async fn displaced_paging_skips_readopted_and_duplicate_matches_across_pages()
    -> std::result::Result<(), Box<dyn std::error::Error>> {
        let cov = sample_coverage();
        let page_limit = NonZeroU32::new(2).ok_or("nonzero limit")?;

        let (matches, displaced_coverage) = collect_displaced_matches_with(
            (2, page_limit, 16),
            test_epoch(3),
            |cursor, _| async move {
                match cursor {
                    None => Ok(DisplacedPageBatch {
                        matches: vec![test_candidate(2, 0x23), test_candidate(4, 0x44)],
                        has_more: true,
                        next_cursor: Some(1_u32),
                        coverage: Some(cov),
                        scan_complete: true,
                        scanned_work: 2,
                    }),
                    Some(1) => Ok(DisplacedPageBatch {
                        matches: vec![test_candidate(4, 0x44), test_candidate(5, 0x55)],
                        has_more: true,
                        next_cursor: Some(2_u32),
                        coverage: Some(cov),
                        scan_complete: true,
                        scanned_work: 2,
                    }),
                    Some(_) => Err(Status::internal("unexpected page beyond limit")),
                }
            },
            |heights| async move {
                Ok(heights
                    .iter()
                    .map(|height| (height.value() == 2).then(|| test_header(2, 0x23)))
                    .collect())
            },
        )
        .await?;

        assert_eq!(matches.len(), 2);
        assert_eq!(matches[0].block_height, 4);
        assert_eq!(matches[1].block_height, 5);
        assert!(displaced_coverage.captured_range_complete);
        Ok(())
    }

    #[tokio::test]
    async fn displaced_paging_marks_incomplete_when_fallback_scan_truncates()
    -> std::result::Result<(), Box<dyn std::error::Error>> {
        let page_limit = NonZeroU32::new(2).ok_or("nonzero limit")?;
        let cov = sample_coverage();
        let (matches, displaced_coverage) = collect_displaced_matches_with(
            (4, page_limit, 16),
            test_epoch(3),
            |cursor, _| async move {
                match cursor {
                    None => Ok(DisplacedPageBatch {
                        matches: vec![test_candidate(4, 0x44)],
                        has_more: true,
                        next_cursor: Some(1_u32),
                        coverage: Some(cov),
                        scan_complete: false,
                        scanned_work: 16,
                    }),
                    Some(_) => Err(Status::internal(
                        "incomplete fallback page must stop without fetching further pages",
                    )),
                }
            },
            |heights| async move { Ok(vec![None; heights.len()]) },
        )
        .await?;
        assert_eq!(matches.len(), 1);
        assert!(!displaced_coverage.captured_range_complete);
        Ok(())
    }

    #[tokio::test]
    async fn canonical_search_stops_on_candidate_budget_exhaustion()
    -> std::result::Result<(), Box<dyn std::error::Error>> {
        let (matches, scan_complete) = collect_canonical_matches_with(
            (2, 128),
            |after, page_size| {
                let start = after.copied().unwrap_or(0);
                async move { Ok((start..start + page_size).collect()) }
            },
            |_batch, _remaining| async move { Ok(Vec::new()) },
        )
        .await?;
        assert_eq!(
            matches,
            [] as [zinder_proto::v1::explorer::CommitmentRootMatch; 0]
        );
        assert!(!scan_complete);
        Ok(())
    }

    #[tokio::test]
    async fn displaced_paging_stops_on_candidate_budget_exhaustion()
    -> std::result::Result<(), Box<dyn std::error::Error>> {
        let page_limit = NonZeroU32::new(2).ok_or("nonzero limit")?;
        let cov = sample_coverage();
        let mut fetches = 0_usize;
        let (matches, displaced_coverage) = collect_displaced_matches_with(
            (2, page_limit, 4),
            test_epoch(3),
            |cursor, _| {
                fetches += 1;
                async move {
                    Ok(DisplacedPageBatch {
                        matches: vec![test_candidate(2, 0x23), test_candidate(2, 0x23)],
                        has_more: true,
                        next_cursor: Some(cursor.unwrap_or(0) + 1),
                        coverage: Some(cov),
                        scan_complete: true,
                        scanned_work: 2,
                    })
                }
            },
            |heights| async move { Ok(vec![Some(test_header(2, 0x23)); heights.len()]) },
        )
        .await?;
        assert_eq!(
            matches,
            [] as [zinder_proto::v1::explorer::CommitmentRootMatch; 0]
        );
        assert_eq!(fetches, 2);
        assert!(!displaced_coverage.captured_range_complete);
        Ok(())
    }

    struct ReorgHookCanonicalReader {
        inner: Arc<dyn CanonicalReader>,
        on_first_header_batch: parking_lot::Mutex<Option<Box<dyn FnOnce() + Send>>>,
    }

    #[async_trait::async_trait]
    impl CanonicalReader for ReorgHookCanonicalReader {
        fn network(&self) -> Network {
            self.inner.network()
        }

        fn network_upgrade_schedule(&self) -> Option<&zinder_store::CanonicalActivationSchedule> {
            self.inner.network_upgrade_schedule()
        }

        fn raw_blob_retention(&self) -> zinder_store::RawBlobRetention {
            self.inner.raw_blob_retention()
        }

        fn event_fence(&self) -> zinder_store::CanonicalEventFence {
            self.inner.event_fence()
        }

        fn chain_epoch(&self) -> ChainEpoch {
            self.inner.chain_epoch()
        }

        fn history_bounds(&self) -> zinder_core::CanonicalHistoryBounds {
            self.inner.history_bounds()
        }

        fn sealed_tip_at_or_below(
            &self,
            height: zinder_core::BlockHeight,
        ) -> Option<zinder_core::BlockId> {
            self.inner.sealed_tip_at_or_below(height)
        }

        fn oldest_retained_event_sequence(&self) -> u64 {
            self.inner.oldest_retained_event_sequence()
        }

        fn history_predecessor_digest(&self) -> Option<[u8; 32]> {
            self.inner.history_predecessor_digest()
        }

        async fn block_header_at(
            &self,
            height: BlockHeight,
        ) -> Result<Option<BlockHeaderArtifact>, zinder_query::StorageReadError> {
            self.inner.block_header_at(height).await
        }

        async fn block_headers_at(
            &self,
            heights: &[BlockHeight],
        ) -> Result<Vec<Option<BlockHeaderArtifact>>, zinder_query::StorageReadError> {
            let callback = self.on_first_header_batch.lock().take();
            if let Some(trigger) = callback {
                trigger();
            }
            self.inner.block_headers_at(heights).await
        }

        async fn block_hash_lookup(
            &self,
            block_hash: BlockHash,
        ) -> Result<zinder_store::BlockHashLookup, zinder_query::StorageReadError> {
            self.inner.block_hash_lookup(block_hash).await
        }

        async fn block_header_by_hash(
            &self,
            block_hash: BlockHash,
        ) -> Result<Option<BlockHeaderArtifact>, zinder_query::StorageReadError> {
            self.inner.block_header_by_hash(block_hash).await
        }

        async fn compact_block_by_hash(
            &self,
            block_hash: BlockHash,
        ) -> Result<Option<zinder_core::CompactBlock>, zinder_query::StorageReadError> {
            self.inner.compact_block_by_hash(block_hash).await
        }

        async fn compact_block_at(
            &self,
            height: BlockHeight,
        ) -> Result<Option<zinder_core::CompactBlock>, zinder_query::StorageReadError> {
            self.inner.compact_block_at(height).await
        }

        async fn compact_blocks_in_range(
            &self,
            height_range: zinder_core::BlockHeightRange,
        ) -> Result<Vec<zinder_core::CompactBlock>, zinder_query::StorageReadError> {
            self.inner.compact_blocks_in_range(height_range).await
        }

        async fn compact_blocks_in_range_up_to(
            &self,
            height_range: zinder_core::BlockHeightRange,
            order: zinder_store::HeightOrder,
            max_bytes: usize,
        ) -> Result<Vec<zinder_core::CompactBlock>, zinder_query::StorageReadError> {
            self.inner
                .compact_blocks_in_range_up_to(height_range, order, max_bytes)
                .await
        }

        async fn block_blob_at(
            &self,
            height: BlockHeight,
        ) -> Result<Option<zinder_core::BlockBlobArtifact>, zinder_query::StorageReadError>
        {
            self.inner.block_blob_at(height).await
        }

        async fn block_blobs_in_range(
            &self,
            height_range: zinder_core::BlockHeightRange,
        ) -> Result<Vec<Option<zinder_core::BlockBlobArtifact>>, zinder_query::StorageReadError>
        {
            self.inner.block_blobs_in_range(height_range).await
        }

        async fn mined_transaction(
            &self,
            transaction_id: zinder_core::TransactionId,
        ) -> Result<Option<zinder_query::IndexedTransaction>, zinder_query::StorageReadError>
        {
            self.inner.mined_transaction(transaction_id).await
        }

        async fn tree_state_checkpoint_at_or_before(
            &self,
            height: BlockHeight,
        ) -> Result<Option<zinder_store::ServedTreeState>, zinder_query::StorageReadError> {
            self.inner.tree_state_checkpoint_at_or_before(height).await
        }

        async fn tree_state_lookup(
            &self,
            height: BlockHeight,
            cancel: Option<Arc<std::sync::atomic::AtomicBool>>,
        ) -> Result<Option<zinder_store::TreeStateLookup>, zinder_query::StorageReadError> {
            self.inner.tree_state_lookup(height, cancel).await
        }

        async fn replay_tree_state(
            &self,
            replay: zinder_store::TreeStateReplay,
            cancel: Option<Arc<std::sync::atomic::AtomicBool>>,
        ) -> Result<Option<zinder_store::TreeStateReplayOutcome>, zinder_query::StorageReadError>
        {
            self.inner.replay_tree_state(replay, cancel).await
        }

        async fn subtree_roots(
            &self,
            subtree_range: zinder_core::SubtreeRootRange,
        ) -> Result<Vec<zinder_core::SubtreeRootArtifact>, zinder_query::StorageReadError> {
            self.inner.subtree_roots(subtree_range).await
        }

        async fn wallet_chain_event_history(
            &self,
            from_cursor: Option<zinder_store::StreamCursorTokenV1>,
            family: zinder_store::ChainEventStreamFamily,
            max_events: NonZeroU32,
        ) -> Result<Vec<zinder_store::ChainEventEnvelope>, zinder_query::StorageReadError> {
            self.inner
                .wallet_chain_event_history(from_cursor, family, max_events)
                .await
        }

        async fn wallet_chain_event_resume_point(
            &self,

            family: zinder_store::ChainEventStreamFamily,
        ) -> Result<zinder_store::ChainEventsResumePoint, zinder_query::StorageReadError> {
            self.inner.wallet_chain_event_resume_point(family).await
        }

        async fn resolve_wallet_chain_event_stream_start(
            &self,
            start: zinder_store::EventStreamStartPosition,
            requested_family: zinder_store::ChainEventStreamFamily,
        ) -> Result<zinder_store::ChainEventStreamResume, zinder_query::StorageReadError> {
            self.inner
                .resolve_wallet_chain_event_stream_start(start, requested_family)
                .await
        }
    }

    fn open_mv_search_secondary(
        canonical_path: &std::path::Path,
        secondary_dir: &std::path::Path,
    ) -> std::result::Result<zinder_store::RocksDbCanonicalSecondary, Box<dyn std::error::Error>>
    {
        Ok(
            zinder_store::RocksDbCanonicalSecondary::open_ready_adopting_writer_schedule(
                canonical_path,
                secondary_dir,
                Network::ZcashRegtest,
                zinder_store::CanonicalStoreRequirements::for_blob_retention(
                    zinder_store::RawBlobRetention::None,
                ),
                zinder_store::CanonicalReorgPolicy::new(100)?,
                zinder_store::RocksDbResourceBudget::for_local_tests(),
            )?,
        )
    }

    fn build_synthetic_commit_context(
        height: u32,
        block_hash: BlockHash,
        roots: [Option<FinalNoteCommitmentRoot>; 3],
    ) -> zinder_materialized_views::BlockCommitContext {
        let block_height = BlockHeight::new(height);
        zinder_materialized_views::BlockCommitContext::new(
            zinder_materialized_views::BlockCommitInput {
                network: zinder_core::Network::ZcashRegtest,
                activations: std::sync::Arc::new(zinder_core::NetworkUpgradeActivations::empty(
                    zinder_core::Network::ZcashRegtest,
                )),
                height: block_height,
                block_hash,
                previous_block_hash: BlockHash::from_bytes(
                    [u8::try_from(height.saturating_sub(1)).unwrap_or(u8::MAX); 32],
                ),
                block_time_unix_seconds: 1_750_000_000 + i64::from(height),
                block_size_bytes: 0,
                transactions: Vec::new(),
                final_note_commitment_roots: Some(zinder_core::BlockFinalNoteCommitmentRoots::new(
                    block_height,
                    block_hash,
                    roots[0],
                    roots[1],
                    roots[2],
                )),
            },
            zinder_materialized_views::TransparentSpendFacts::Offline,
        )
    }

    struct ReorgBetweenReadsFixture {
        _work_dir: tempfile::TempDir,
        _writer: zinder_testkit::CanonicalWriterFixture,
        stale_reader: Arc<dyn CanonicalReader>,
        mv_store: MaterializedViewStore,
        tailer: zinder_materializer::MaterializedViewTailer,
        epoch1: ChainEpoch,
        epoch2: ChainEpoch,
        target_root: FinalNoteCommitmentRoot,
    }

    fn seed_reorg_root_search_views(
        mv_store: &MaterializedViewStore,
        epoch1: ChainEpoch,
        target_root: FinalNoteCommitmentRoot,
    ) -> std::result::Result<(), Box<dyn std::error::Error>> {
        let mut backfill_blocks = vec![
            build_synthetic_commit_context(1, epoch1.settled_tip_hash, [None, None, None]),
            build_synthetic_commit_context(
                2,
                epoch1.visible_tip_hash,
                [Some(target_root), None, None],
            ),
        ];
        for height in 3..=35 {
            backfill_blocks.push(build_synthetic_commit_context(
                height,
                BlockHash::from_bytes([0xEE; 32]),
                [Some(target_root), Some(target_root), None],
            ));
        }
        CommitmentRootSearchConsumer::new()
            .write_backfill_batch(
                mv_store,
                &backfill_blocks,
                CommitmentRootBackfillCoverage::new(BlockHeight::new(1), BlockHeight::new(35)),
            )
            .map_err(|error| error.to_string())?;
        mv_store.put_consumer_state(
            COMMITMENT_ROOT_SEARCH_CONSUMER_NAME,
            MaterializedViewState {
                chain_epoch_id: epoch1.id,
                tip_height: epoch1.visible_tip_height,
                tip_hash: epoch1.visible_tip_hash,
                revision: 1,
                coverage: None,
            },
        )?;
        Ok(())
    }

    fn setup_reorg_between_reads_fixture()
    -> std::result::Result<ReorgBetweenReadsFixture, Box<dyn std::error::Error>> {
        let activations = zinder_testkit::sample_regtest_upgrade_activations();
        let raw_chain = zinder_testkit::ChainFixture::new(Network::ZcashRegtest).extend_blocks(2);
        let b1 = raw_chain
            .block_at(BlockHeight::new(1))
            .cloned()
            .ok_or("missing block 1")?;
        let b2_old = raw_chain
            .block_at(BlockHeight::new(2))
            .cloned()
            .ok_or("missing block 2")?;
        let chain =
            raw_chain.with_transaction_rows(zinder_testkit::FixtureTransactionRows::coinbase(
                zinder_core::TransactionId::from_bytes([0x5d; 32]),
                b2_old.height,
                b2_old.hash,
                b"mv-reorg-coinbase-2".to_vec(),
            ));
        let mut writer = zinder_testkit::CanonicalWriterFixture::publish(
            &zinder_testkit::CanonicalBaseline::new(&chain).through(b1.height),
            &activations,
        )?;
        writer.record_spent_outputs()?;
        let work_dir = tempfile::TempDir::new()?;
        let tail_secondary = Arc::new(parking_lot::RwLock::new(open_mv_search_secondary(
            writer.canonical_primary_path(),
            &work_dir.path().join("tail"),
        )?));
        let mv_store = MaterializedViewStore::open_explorer_views(
            work_dir.path().join("mv"),
            zinder_materialized_views::MaterializedViewStoreOptions {
                network: Network::ZcashRegtest,
                consumers: MaterializedViewStore::bundled_consumers(),
                rocksdb_resource_budget: zinder_store::RocksDbResourceBudget::for_local_tests(),
                sync_writes: false,
                reorg_policy: None,
            },
        )?;
        let tailer = zinder_materializer::MaterializedViewTailer {
            canonical: Arc::clone(&tail_secondary),
            materialized_view_store: mv_store.clone(),
            config: zinder_materializer::MaterializedViewReplayConfig::DEFAULT,
            activations: Arc::new(activations),
            reorg_window_blocks: 100,
            chain_event_retention_window: Some(std::time::Duration::from_hours(168)),
            cursor_at_risk_warning: std::time::Duration::from_hours(24),
            volume_space_guard: None,
        };
        tailer.catch_up()?;
        writer.append_live_block_with_settled_tip(
            &chain,
            zinder_core::BlockId::new(b1.height, b1.hash),
        )?;
        writer.record_spent_outputs()?;
        tail_secondary.write().try_catch_up()?;
        tailer.catch_up()?;

        let stale_secondary = open_mv_search_secondary(
            writer.canonical_primary_path(),
            &work_dir.path().join("stale"),
        )?;
        let stale_reader: Arc<dyn CanonicalReader> =
            Arc::new(zinder_query::RocksDbCanonicalReader::new(stale_secondary)?);
        let epoch1 = stale_reader.chain_epoch();

        let target_root = FinalNoteCommitmentRoot::from_bytes([0xAB; 32]);
        seed_reorg_root_search_views(&mv_store, epoch1, target_root)?;

        let replacement = chain.fork_at(b2_old.height)?.extend_blocks(1);
        writer.replace_live_blocks(&replacement, b2_old.height)?;
        writer.record_spent_outputs()?;
        tail_secondary.write().try_catch_up()?;
        let epoch2 = tail_secondary.read().chain_epoch()?;

        Ok(ReorgBetweenReadsFixture {
            _work_dir: work_dir,
            _writer: writer,
            stale_reader,
            mv_store,
            tailer,
            epoch1,
            epoch2,
            target_root,
        })
    }

    #[tokio::test]
    async fn commitment_root_search_reads_metadata_and_pages_from_single_mv_snapshot()
    -> std::result::Result<(), Box<dyn std::error::Error>> {
        let fixture = setup_reorg_between_reads_fixture()?;
        let reorg_tailer = fixture.tailer;
        let reorg_mv = fixture.mv_store.clone();
        let epoch2 = fixture.epoch2;
        let hooked_reader: Arc<dyn CanonicalReader> = Arc::new(ReorgHookCanonicalReader {
            inner: Arc::clone(&fixture.stale_reader),
            on_first_header_batch: parking_lot::Mutex::new(Some(Box::new(move || {
                reorg_tailer.catch_up().ok();
                reorg_mv
                    .put_consumer_state(
                        COMMITMENT_ROOT_SEARCH_CONSUMER_NAME,
                        MaterializedViewState {
                            chain_epoch_id: epoch2.id,
                            tip_height: epoch2.visible_tip_height,
                            tip_hash: epoch2.visible_tip_hash,
                            revision: 2,
                            coverage: None,
                        },
                    )
                    .ok();
            }))),
        });

        let mid_reorg_outcome = read_commitment_root_search(
            hooked_reader,
            &fixture.mv_store,
            fixture.epoch1,
            fixture.target_root,
            1,
        )
        .await?;
        assert_eq!(mid_reorg_outcome.matches.len(), 1);
        assert_eq!(mid_reorg_outcome.matches[0].block_height, 2);
        assert!(mid_reorg_outcome.coverage.canonical_history_complete);

        let post_reorg_outcome = read_commitment_root_search(
            fixture.stale_reader,
            &fixture.mv_store,
            fixture.epoch1,
            fixture.target_root,
            1,
        )
        .await?;
        assert_eq!(post_reorg_outcome.matches, [] as [CommitmentRootMatch; 0]);
        assert!(!post_reorg_outcome.coverage.canonical_history_complete);
        Ok(())
    }
}
