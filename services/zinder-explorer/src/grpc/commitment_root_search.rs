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
    let mv_store_meta = mv_store.clone();
    let (backfill, consumer_state) = tokio::task::spawn_blocking(move || {
        let snapshot = mv_store_meta.read_snapshot();
        super::error::require_current_views(&snapshot, "CommitmentRootSearch")?;
        let backfill = CommitmentRootSearchConsumer::backfill_coverage(&snapshot)
            .map_err(|error| ExplorerError::internal(error.to_string()))?;
        let consumer_state = snapshot
            .consumer_state(COMMITMENT_ROOT_SEARCH_CONSUMER_NAME)
            .map_err(|error| ExplorerError::internal(error.to_string()))?;
        drop(snapshot);
        Ok::<_, Status>((backfill, consumer_state))
    })
    .await
    .map_err(|error| {
        ExplorerError::internal(format!("materialized view task failed: {error}"))
    })??;

    let (matches, canonical_scan_complete) =
        collect_canonical_matches(reader.as_ref(), mv_store, epoch, root, limit).await?;

    let canonical_tip_hash = reader
        .block_header_at(epoch.visible_tip_height)
        .await
        .map_err(internal_storage_error)?
        .map(|header| header.block_hash);
    let coverage = build_canonical_coverage(
        reader.as_ref(),
        epoch,
        backfill,
        consumer_state,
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

async fn collect_canonical_matches(
    reader: &dyn CanonicalReader,
    mv_store: &MaterializedViewStore,
    epoch: ChainEpoch,
    root: FinalNoteCommitmentRoot,
    limit: usize,
) -> Result<(Vec<CommitmentRootMatch>, bool), Status> {
    collect_canonical_matches_with(
        (limit, MAX_COMMITMENT_ROOT_SEARCH_SCANNED_CANDIDATES),
        |after, page_size| {
            let mv_store = mv_store.clone();
            let after_copied = after.copied();
            async move {
                tokio::task::spawn_blocking(move || {
                    let snapshot = mv_store.read_snapshot();
                    super::error::require_current_views(&snapshot, "CommitmentRootSearch")?;
                    CommitmentRootSearchConsumer::search_snapshot_page(
                        &snapshot,
                        root,
                        after_copied.as_ref(),
                        page_size,
                    )
                    .map_err(|error| ExplorerError::internal(error.to_string()).into())
                })
                .await
                .map_err(|error| {
                    Status::from(ExplorerError::internal(format!(
                        "materialized view task failed: {error}"
                    )))
                })?
            }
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
}
