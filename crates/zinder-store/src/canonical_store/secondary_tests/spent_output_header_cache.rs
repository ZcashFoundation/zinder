use rust_rocksdb::statistics::Ticker;
use tempfile::TempDir;
use zinder_core::{
    BlockHeight, BlockHeightRange, CompactTransparentInput, TransparentInputFact,
    TransparentOutPoint,
};

use super::{
    BoundaryTransaction, boundary_tx_and_facts, published_boundary_store_with_transactions,
};
use crate::{
    CanonicalReorgPolicy, CanonicalStoreError, CanonicalStoreRequirements, RawBlobRetention,
    RocksDbCanonicalSecondary, RocksDbOpenResources, RocksDbResourceBudget, SpentOutputResolver,
};

// Both live-tail spends refer to distinct settled data blocks in the same header table.
fn transaction(height: u32) -> BoundaryTransaction {
    let (mut compact, mut facts) = boundary_tx_and_facts(height);
    let creating = match height {
        4_099 => [100, 400],
        4_102 => [700, 1_000],
        _ => return (compact, facts),
    };
    facts.public_facts.is_coinbase = false;
    facts.public_facts.counts.transparent_input_count = 2;
    facts.public_facts.counts =
        zinder_testkit::with_fixture_transparent_sizes(facts.public_facts.counts);
    for (index, created) in (0..).zip(creating) {
        let tx_id = boundary_tx_and_facts(created).0.transaction_id;
        compact
            .data
            .transparent_inputs
            .push(CompactTransparentInput {
                previous_transaction_id: tx_id,
                previous_output_index: 0,
            });
        facts.transparent_inputs.push(TransparentInputFact::new(
            index,
            TransparentOutPoint::new(tx_id, 0),
        ));
    }
    (compact, facts)
}

#[test]
fn recorder_reuses_the_settled_header_index_across_runs() -> Result<(), Box<dyn std::error::Error>>
{
    let temporary = TempDir::new()?;
    let path = temporary.path().join("canonical");
    let (store, activations) =
        published_boundary_store_with_transactions(&path, 4_104, transaction)?;
    for first in (1..=4_096).step_by(1_024) {
        let range =
            BlockHeightRange::inclusive(BlockHeight::new(first), BlockHeight::new(first + 1_023));
        let prefix = store.resolve_spent_outputs(&mut SpentOutputResolver::new(0), range)?;
        assert!(store.commit_spent_outputs(&prefix)?.is_some());
    }
    let mut budget = RocksDbResourceBudget::for_local_tests();
    budget.block_cache_bytes = 64 * 1024 * 1024;
    let mut secondary = RocksDbCanonicalSecondary::open_ready(
        &path,
        temporary.path().join("secondary"),
        &activations,
        CanonicalStoreRequirements::for_blob_retention(RawBlobRetention::None),
        CanonicalReorgPolicy::new(8)?,
        RocksDbOpenResources::for_spent_output_recording(budget),
    )?;

    // Evict admission reads. The public replay visitor probes the header
    // index without populating it or counting misses in other families.
    let cache = &mut secondary.bounded_open.block_cache;
    let capacity = cache.get_capacity();
    cache.set_capacity(0);
    cache.set_capacity(capacity);
    let probe = || {
        let count = |ticker| secondary.bounded_open.statistics.get_ticker_count(ticker);
        let adds = count(Ticker::BlockCacheIndexAdd);
        let misses = count(Ticker::BlockCacheIndexMiss);
        secondary.visit_block_replay_facts_at_heights(
            &[BlockHeight::new(1_900), BlockHeight::new(3_100)],
            |_, block| {
                assert!(block.is_some());
                Ok::<_, CanonicalStoreError>(())
            },
        )?;
        assert_eq!(count(Ticker::BlockCacheIndexAdd), adds);
        Ok::<_, CanonicalStoreError>(count(Ticker::BlockCacheIndexMiss) - misses)
    };
    assert!(probe()? >= 2);

    let mut resolver = SpentOutputResolver::new(0);
    for (start, end) in [(4_097, 4_100), (4_101, 4_104)] {
        let range = BlockHeightRange::inclusive(BlockHeight::new(start), BlockHeight::new(end));
        let run = secondary.resolve_spent_outputs(&mut resolver, range)?;
        assert_eq!(run.resolution_counts().creating_block_reads, 2);
        assert_eq!(probe()?, 0);
        let expected = store.resolve_spent_outputs(&mut SpentOutputResolver::new(0), range)?;
        assert_eq!(run.records().len(), expected.records().len());
        for (row, reference) in run.records().iter().zip(expected.records()) {
            assert_eq!(row.row(), reference.row());
            assert_eq!(row.script_chunks(), reference.script_chunks());
        }
        assert!(store.commit_spent_outputs(&run)?.is_some());
    }
    assert_eq!(
        store.spent_outputs_recorded_through()?,
        Some(BlockHeight::new(4_104))
    );
    Ok(())
}
