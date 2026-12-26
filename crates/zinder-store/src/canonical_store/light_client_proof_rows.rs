//! Stored ZIP 221 history proof rows: writer resumption and pinned reads.
//!
//! Each retained height has exactly one row when the store retains
//! light-client proofs. Writers resume the tree from the peaks of the parent
//! they extend. Only proof rows shared by many paths can enter the reader's
//! block cache. Every lookup uses sorted point reads.

use std::collections::BTreeMap;

use rust_rocksdb::{DB, ReadOptions};
use zinder_core::{
    BlockHeaderArtifact, BlockHeight, BlockHeightRange, NetworkUpgradeActivations,
    history::{HistoryError, HistoryProof, HistoryTree},
};

use super::{
    CanonicalBuildBlock, CanonicalStoreError, CanonicalStoredSet, RocksDbCanonicalStore,
    block_load::encode_block_position,
    publication::column_family,
    reader::{CanonicalServingRead, decode_block_header, retained_compact_block_span},
    rocksdb::{BLOCK_HEADER_COLUMN_FAMILY, LIGHT_CLIENT_PROOF_COLUMN_FAMILY},
    settled_segments::store_access::{
        cached_read_options, read_raw_header_source, uncached_bounded_read_options,
    },
};
use crate::{
    ArtifactFamily, BoundedRocksDbOpen,
    light_client_proofs::{HistoryProofPlan, HistorySeed, consensus_header, encode_proof_row},
};

type Rows = BTreeMap<BlockHeight, Vec<u8>>;
/// One possibly absent row per requested height, in request order.
type RowLookups = Vec<(BlockHeight, Option<Vec<u8>>)>;

/// Resumes the history tree that ends at `through` from its stored peaks.
///
/// Returns `None` without reading when the store does not retain proofs.
/// Rows at or below `through` are never displaced by the commit that uses the
/// resumed tree, so the read precedes every deletion in that commit's batch.
pub(super) fn resume_history_tree(
    db: &DB,
    stored_set: CanonicalStoredSet,
    activations: &NetworkUpgradeActivations,
    through: BlockHeight,
) -> Result<Option<HistoryTree>, CanonicalStoreError> {
    if !stored_set.light_client_proofs() {
        return Ok(None);
    }
    let seed = HistorySeed::new(activations, through).map_err(|source| {
        CanonicalStoreError::live_commit(format!(
            "light-client proof history cannot resume at height {}: {source}",
            through.value()
        ))
    })?;
    let rows = read_rows(
        db,
        LIGHT_CLIENT_PROOF_COLUMN_FAMILY,
        seed.heights(),
        &uncached_bounded_read_options(),
    )?
    .into_iter()
    .map(|(height, row)| {
        row.map(|row| (height, row)).ok_or_else(|| {
            CanonicalStoreError::live_commit(format!(
                "light-client proof peak at height {} is absent",
                height.value()
            ))
        })
    })
    .collect::<Result<Rows, _>>()?;
    seed.restore(&rows).map(Some).map_err(|source| {
        CanonicalStoreError::live_commit(format!(
            "light-client proof peaks through height {} are invalid: {source}",
            through.value()
        ))
    })
}

/// Resumes the tree through the visible tip for a live append.
///
/// Reuses the tree the last verified commit kept when it ends at that exact
/// tip, and otherwise reads the peaks.
pub(super) fn resume_at_visible_tip(
    store: &RocksDbCanonicalStore,
    activations: &NetworkUpgradeActivations,
) -> Result<Option<HistoryTree>, CanonicalStoreError> {
    let tip = store.ready_evidence.visible_tip;
    match &store.light_client_history {
        Some((through, tree)) if *through == tip => Ok(Some(tree.clone())),
        _ => resume_history_tree(
            &store.bounded_open.db,
            store.stored_set,
            activations,
            tip.height,
        ),
    }
}

/// Appends `block` to a resumed tree and encodes its proof row.
///
/// Refuses a block whose proof input presence differs from the store's
/// retention, as bulk construction does, so no input is silently dropped.
pub(super) fn encode_live_proof_row(
    tree: Option<&mut HistoryTree>,
    activations: &NetworkUpgradeActivations,
    block: &CanonicalBuildBlock,
    stored_set: CanonicalStoredSet,
) -> Result<Option<Vec<u8>>, CanonicalStoreError> {
    if block.proof_input.is_some() != stored_set.light_client_proofs() {
        return Err(CanonicalStoreError::live_commit(format!(
            "block {} light-client proof input presence does not match the store's proof retention",
            block.facts.block_header.height.value()
        )));
    }
    let Some(tree) = tree else {
        return Ok(None);
    };
    encode_proof_row(tree, activations, block, stored_set.raw_blob_retention())
        .map(Some)
        .map_err(|source| {
            CanonicalStoreError::live_commit(format!(
                "block {} light-client proof row is invalid: {source}",
                block.facts.block_header.height.value()
            ))
        })
}

pub(super) fn read_consensus_header_at(
    store: &impl CanonicalServingRead,
    height: BlockHeight,
) -> Result<Option<(BlockHeaderArtifact, Vec<u8>)>, CanonicalStoreError> {
    if !store.serving_stored_set().light_client_proofs()
        || !contains(retained_compact_block_span(store), height)
    {
        return Ok(None);
    }
    let db = &store.serving_open().db;
    let uncached = store.serving_read_options(uncached_bounded_read_options());
    let header = read_rows(db, BLOCK_HEADER_COLUMN_FAMILY, &[height], &uncached)?
        .pop()
        .and_then(|(_, row)| row)
        .ok_or_else(|| absent(height, "canonical header"))?;
    let header = decode_block_header(height, &header)?;
    let rows = read_proof_rows(db, &[height], &uncached)?;
    let bytes = checked_header_bytes(store, &header, &rows)?;
    Ok(Some((header, bytes)))
}

pub(super) fn read_history_leaves(
    store: &impl CanonicalServingRead,
    range: BlockHeightRange,
) -> Result<Option<Vec<Vec<u8>>>, CanonicalStoreError> {
    let view = retained_compact_block_span(store);
    if !store.serving_stored_set().light_client_proofs()
        || !zinder_proto::valid_compact_witness_range(range)
        || !contains(view, range.start)
        || !contains(view, range.end)
    {
        return Ok(None);
    }
    let heights = range.into_iter().collect::<Vec<_>>();
    let uncached = store.serving_read_options(uncached_bounded_read_options());
    let rows = read_proof_rows(&store.serving_open().db, &heights, &uncached)?;
    rows.into_iter()
        .map(|(height, row)| {
            crate::light_client_proofs::history_leaf(&row)
                .map(<[u8]>::to_vec)
                .map_err(|source| corrupt(height, source))
        })
        .collect::<Result<_, _>>()
        .map(Some)
}

pub(super) fn read_history_proof(
    store: &impl CanonicalServingRead,
    plan: &HistoryProofPlan,
) -> Result<Option<HistoryProof>, CanonicalStoreError> {
    let anchor = plan.anchor();
    let view = retained_compact_block_span(store);
    if !store.serving_stored_set().light_client_proofs() || !contains(view, anchor.height) {
        return Ok(None);
    }
    let db = &store.serving_open().db;
    let uncached = store.serving_read_options(uncached_bounded_read_options());
    let headers = read_rows(
        db,
        BLOCK_HEADER_COLUMN_FAMILY,
        plan.committing_heights(),
        &uncached,
    )?
    .into_iter()
    .filter_map(|(height, row)| row.map(|row| (height, row)))
    .collect::<Rows>();
    if required_header(&headers, anchor.height)?.block_hash != anchor.hash {
        return Ok(None);
    }
    if let Some(&height) = plan
        .heights()
        .iter()
        .find(|&&height| !contains(view, height))
    {
        return Err(CanonicalStoreError::ArtifactUnavailable {
            family: ArtifactFamily::BlockHeader,
            height,
        });
    }
    let rows = read_path_rows(store.serving_open(), plan, store.serving_context().snapshot)?;
    let consensus = consensus_headers(store, plan.committing_heights(), &headers, &rows)?;
    plan.assemble(&rows, &consensus)
        .map(Some)
        .map_err(|source| corrupt(anchor.height, source))
}

fn required_header(
    headers: &Rows,
    height: BlockHeight,
) -> Result<BlockHeaderArtifact, CanonicalStoreError> {
    headers
        .get(&height)
        .ok_or_else(|| absent(height, "canonical header"))
        .and_then(|row| decode_block_header(height, row))
}

/// Rebuilds the consensus header of each height in `heights` from its stored
/// header, its proof row, and, in a full store, the raw header prefix.
fn consensus_headers(
    store: &impl CanonicalServingRead,
    heights: &[BlockHeight],
    headers: &Rows,
    rows: &Rows,
) -> Result<Rows, CanonicalStoreError> {
    heights
        .iter()
        .map(|&height| {
            let header = required_header(headers, height)?;
            checked_header_bytes(store, &header, rows).map(|bytes| (height, bytes))
        })
        .collect()
}

fn checked_header_bytes(
    store: &impl CanonicalServingRead,
    header: &BlockHeaderArtifact,
    rows: &Rows,
) -> Result<Vec<u8>, CanonicalStoreError> {
    let height = header.height;
    let stored_set = store.serving_stored_set();
    let row = rows
        .get(&height)
        .ok_or_else(|| absent(height, "light-client proof row"))?;
    let raw = read_raw_header_source(store.serving_context(), stored_set, header)?;
    if raw.is_some() != stored_set.raw_blob_retention().full_blocks() {
        return Err(absent(height, "raw block"));
    }
    consensus_header(header, row, raw.as_deref()).map_err(|source| corrupt(height, source))
}

fn read_path_rows(
    open: &BoundedRocksDbOpen,
    plan: &HistoryProofPlan,
    snapshot: Option<&dyn crate::kv::SnapshotReadContext>,
) -> Result<Rows, CanonicalStoreError> {
    // At most one height in 2,048 per upgrade. Fetch it first so the other
    // batch can reuse the same SST indexes without admitting random leaves.
    const MIN_SHARED_LEVEL: u32 = 11;
    const MIN_FREE_BYTES: usize = 16 * 1024 * 1024;
    let bind = |options: ReadOptions| match snapshot {
        Some(snap) => snap.bind_read_options(options),
        None => options,
    };
    let cache = &open.block_cache;
    let capacity = cache.get_capacity();
    let free = capacity.saturating_sub(cache.get_usage());
    let uncached = bind(uncached_bounded_read_options());
    if free <= MIN_FREE_BYTES.max(capacity / 8) {
        return read_proof_rows(&open.db, plan.heights(), &uncached);
    }
    let (shared, other) = plan.partition_rows(MIN_SHARED_LEVEL);
    if shared.is_empty() {
        return read_proof_rows(&open.db, &other, &uncached);
    }
    let mut rows = read_proof_rows(&open.db, &shared, &bind(cached_read_options()))?;
    rows.extend(read_proof_rows(&open.db, &other, &uncached)?);
    Ok(rows)
}

fn read_proof_rows(
    db: &DB,
    heights: &[BlockHeight],
    options: &ReadOptions,
) -> Result<Rows, CanonicalStoreError> {
    read_rows(db, LIGHT_CLIENT_PROOF_COLUMN_FAMILY, heights, options)?
        .into_iter()
        .map(|(height, row)| {
            row.map(|row| (height, row))
                .ok_or_else(|| absent(height, "light-client proof row"))
        })
        .collect()
}

/// The caller supplies sorted, distinct heights for the sorted-input mode.
fn read_rows(
    db: &DB,
    family_name: &'static str,
    heights: &[BlockHeight],
    options: &ReadOptions,
) -> Result<RowLookups, CanonicalStoreError> {
    if heights.is_empty() {
        return Ok(Vec::new());
    }
    let family = column_family(db, family_name)?;
    let keys = heights
        .iter()
        .copied()
        .map(encode_block_position)
        .collect::<Vec<_>>();
    heights
        .iter()
        .copied()
        .zip(db.batched_multi_get_cf_slice_opt(
            &family,
            keys.iter().map(<[u8; 4]>::as_slice),
            true,
            options,
        ))
        .map(|(height, row)| {
            row.map(|row| (height, row.map(|row| row.to_vec())))
                .map_err(|source| CanonicalStoreError::RocksDbOperation {
                    operation: "light-client proof batch read",
                    source,
                })
        })
        .collect()
}

fn contains(span: BlockHeightRange, height: BlockHeight) -> bool {
    (span.start..=span.end).contains(&height)
}

fn absent(height: BlockHeight, what: &str) -> CanonicalStoreError {
    CanonicalStoreError::ArtifactCorrupt {
        family: ArtifactFamily::BlockHeader,
        reason: format!(
            "{what} at retained height {} is absent from a store that retains light-client proofs",
            height.value()
        ),
    }
}

fn corrupt(height: BlockHeight, source: HistoryError) -> CanonicalStoreError {
    CanonicalStoreError::ArtifactCorrupt {
        family: ArtifactFamily::BlockHeader,
        reason: format!(
            "light-client proof at height {} is invalid: {source}",
            height.value()
        ),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use rust_rocksdb::statistics::Ticker;
    use zinder_core::{BlockId, Network};

    #[test]
    fn path_reads_only_admit_shared_rows_if_the_cache_has_space()
    -> Result<(), Box<dyn std::error::Error>> {
        for constrained in [false, true] {
            let temporary = tempfile::TempDir::new()?;
            let mut store = super::super::light_client_proof_tests::published_proof_store(
                &temporary.path().join("canonical"),
                9,
                7,
            )?;
            let anchor = BlockId::new(
                BlockHeight::new(8_197),
                Network::ZcashTestnet.genesis_hash(),
            );
            let plan = HistoryProofPlan::new(
                store
                    .network_upgrade_activations()
                    .ok_or("missing activations")?,
                anchor,
                &[BlockHeight::new(1_031), BlockHeight::new(5_036)],
            )?;
            let open = std::sync::Arc::get_mut(&mut store.bounded_open)
                .ok_or("expected exclusive bounded_open handle in test")?;
            if constrained {
                open.block_cache.set_capacity(4 * 1024 * 1024);
            }
            // One data block per key makes cache counters independent of placement.
            let cf = column_family(&open.db, LIGHT_CLIENT_PROOF_COLUMN_FAMILY)?;
            let expected: Rows = plan
                .heights()
                .iter()
                .map(|&height| (height, height.value().to_be_bytes().repeat(1_250)))
                .collect();
            for (&height, bytes) in &expected {
                open.db.put_cf(&cf, encode_block_position(height), bytes)?;
            }
            open.db.flush_cf(&cf)?;
            let hits = || open.statistics.get_ticker_count(Ticker::BlockCacheDataHit);
            assert_eq!(read_path_rows(open, &plan, None)?, expected);
            let first = hits();
            assert_eq!(read_path_rows(open, &plan, None)?, expected);
            let shared = plan.partition_rows(11).0;
            assert_ne!(shared.len(), 0);
            assert_eq!(
                hits() - first,
                if constrained {
                    0
                } else {
                    u64::try_from(shared.len())?
                }
            );
        }
        Ok(())
    }
}
