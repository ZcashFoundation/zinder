//! The spent-output record on a published store: resolution, run sizes,
//! commits, reads, and replacement.

use std::{
    path::Path,
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    },
};

use tempfile::TempDir;
use zinder_canonical_facts::{
    BlockSpentOutputValues, BlockSpentOutputs, BlockSpentOutputsWithinBudget,
    SerializedBytesDigest, SpentOutput, SpentOutputWithinBudget,
};
use zinder_core::{
    BlockHash, BlockHeight, BlockHeightRange, BlockId, TransactionBlobArtifact, TransactionId,
    TransactionLocation, TransparentInputFact, TransparentLock, TransparentOutPoint,
    TransparentOutputFact, UnixTimestampMillis,
};

use super::{
    CanonicalBuildBlock, CanonicalLiveReplacement, CanonicalStoreError,
    MAX_SPENT_OUTPUT_RUN_BLOCKS, RocksDbCanonicalStore, SpentOutputResolutionCounts,
    SpentOutputResolver, SpentOutputRun,
    live_replacement_tests::{EditedChain, published_edited_store, replacement_suffix},
    rocksdb::BLOCK_SPENT_OUTPUT_SCRIPTS_COLUMN_FAMILY,
    spent_outputs::recorded_script_chunk_keys,
};

type TestResult = Result<(), Box<dyn std::error::Error>>;

/// Height whose block spends an output its own coinbase creates.
const SAME_BLOCK_HEIGHT: u32 = 4;
/// Height whose block creates the chain's one long script.
const LONG_SCRIPT_HEIGHT: u32 = 7;
const LONG_SCRIPT_BYTES: usize = 70_000;
const TIP: u32 = 8;
const FORK_TAG: u8 = 0x80;

/// Gives every block a coinbase output and a spend of the block below.
///
/// Block `h` mines coinbase `[100 + h; 32]`, which creates output 0 of
/// `10 * h` zatoshis with a 3-byte script, and above height 1 a transaction
/// that spends output 0 of block `h - 1`. Block 4's coinbase also creates
/// output 1, of 41 zatoshis with a 3-byte script, which block 4 spends after
/// its other input. Block 7's coinbase also creates output 1, of 71 zatoshis
/// with a 70,000-byte script, which block 8 spends before its other input.
/// Blocks through height 3 weigh 1,000 bytes and later blocks 10.
fn spending_chain(block: &mut CanonicalBuildBlock) {
    let height = block.facts.block_header.height.value();
    let tag = u8::try_from(height).unwrap_or(u8::MAX);
    let Some(coinbase) = block.facts.transactions.first_mut() else {
        return;
    };
    coinbase.public_facts.size_bytes = if height <= 3 { 1_000 } else { 10 };
    coinbase.transparent_outputs = vec![TransparentOutputFact::script(
        0,
        10 * u64::from(height),
        vec![tag; 3],
    )];
    if height == SAME_BLOCK_HEIGHT {
        coinbase
            .transparent_outputs
            .push(TransparentOutputFact::script(1, 41, vec![tag; 3]));
    }
    if height == LONG_SCRIPT_HEIGHT {
        coinbase
            .transparent_outputs
            .push(TransparentOutputFact::script(
                1,
                71,
                vec![tag; LONG_SCRIPT_BYTES],
            ));
    }
    let mut spent = Vec::new();
    if height == LONG_SCRIPT_HEIGHT + 1 {
        spent.push(outpoint(LONG_SCRIPT_HEIGHT, 1));
    }
    if height > 1 {
        spent.push(outpoint(height - 1, 0));
    }
    if height == SAME_BLOCK_HEIGHT {
        spent.push(outpoint(height, 1));
    }
    if spent.is_empty() {
        return;
    }
    let mut spending = coinbase.clone();
    let spending_tag = tag.wrapping_add(150);
    let transaction_id = TransactionId::from_bytes([spending_tag; 32]);
    let digest = SerializedBytesDigest::from_serialized_bytes(&[spending_tag]);
    spending.public_facts.transaction_id = transaction_id;
    spending.serialized_bytes_digest = digest;
    spending.public_facts.is_coinbase = false;
    spending.public_facts.size_bytes = 0;
    spending.transparent_outputs = Vec::new();
    spending.transparent_inputs = spent
        .into_iter()
        .zip(0..)
        .map(|(outpoint, index)| TransparentInputFact::new(index, outpoint))
        .collect();
    block.facts.transactions.push(spending);
    block.transaction_blobs.push(TransactionBlobArtifact::new(
        TransactionLocation {
            serialized_bytes_sha256: Some(digest.as_bytes()),
            ..TransactionLocation::new(
                transaction_id,
                block.facts.block_header.height,
                block.facts.block_header.block_hash,
                1,
            )
        },
        vec![spending_tag],
    ));
}

/// The [`spending_chain`] whose block 3 also spends an output no
/// transaction created.
fn chain_with_an_unknown_spend(block: &mut CanonicalBuildBlock) {
    spending_chain(block);
    if block.facts.block_header.height.value() == 3
        && let Some(transaction) = block.facts.transactions.last_mut()
    {
        transaction
            .transparent_inputs
            .push(TransparentInputFact::new(1, unknown_outpoint()));
    }
}

fn unknown_outpoint() -> TransparentOutPoint {
    TransparentOutPoint::new(TransactionId::from_bytes([0xee; 32]), 0)
}

fn outpoint(height: u32, output_index: u32) -> TransparentOutPoint {
    let tag = u8::try_from(height).unwrap_or(u8::MAX).wrapping_add(100);
    TransparentOutPoint::new(TransactionId::from_bytes([tag; 32]), output_index)
}

/// The outputs block `height` of [`spending_chain`] spends, in record order.
fn expected_spends(height: u32) -> Vec<SpentOutput> {
    let created = |height: u32, value_zat: u64, script_len: usize| SpentOutput {
        value_zat,
        lock: TransparentLock::script(vec![u8::try_from(height).unwrap_or(u8::MAX); script_len]),
        created_height: BlockHeight::new(height),
    };
    let mut spent = Vec::new();
    if height == LONG_SCRIPT_HEIGHT + 1 {
        spent.push(created(LONG_SCRIPT_HEIGHT, 71, LONG_SCRIPT_BYTES));
    }
    if height > 1 {
        spent.push(created(height - 1, 10 * u64::from(height - 1), 3));
    }
    if height == SAME_BLOCK_HEIGHT {
        spent.push(created(height, 41, 3));
    }
    spent
}

fn height(value: u32) -> BlockHeight {
    BlockHeight::new(value)
}

fn range(start: u32, end: u32) -> BlockHeightRange {
    BlockHeightRange::inclusive(height(start), height(end))
}

fn block_id(value: u32, fork_tag: u8) -> BlockId {
    let mut hash = [u8::try_from(value).unwrap_or(u8::MAX); 32];
    hash[0] ^= fork_tag;
    BlockId::new(height(value), BlockHash::from_bytes(hash))
}

fn store_at(
    path: &Path,
    tip: u32,
    fork_tag: u8,
    history_floor: Option<u32>,
    edit_block: fn(&mut CanonicalBuildBlock),
) -> Result<RocksDbCanonicalStore, Box<dyn std::error::Error>> {
    published_edited_store(
        path,
        2,
        height(tip),
        height(tip - 2),
        EditedChain {
            fork_tag,
            history_floor: history_floor.map(height),
            edit_block,
        },
    )
}

fn chain_store(temporary: &TempDir) -> Result<RocksDbCanonicalStore, Box<dyn std::error::Error>> {
    store_at(
        &temporary.path().join("chain"),
        TIP,
        0,
        None,
        spending_chain,
    )
}

/// Five batches spend different outputs of the same creating transaction.
fn dense_spending_chain(block: &mut CanonicalBuildBlock) {
    spending_chain(block);
    let height = block.facts.block_header.height.value();
    let Some(transaction) = block.facts.transactions.last_mut() else {
        return;
    };
    if height == 1 {
        transaction.transparent_outputs = (0..5 * 4_096)
            .map(|index| TransparentOutputFact::script(index, u64::from(index), vec![0x51; 25]))
            .collect();
    } else {
        let start = (height - 2) * 4_096;
        transaction.transparent_inputs = (0..4_096)
            .map(|index| TransparentInputFact::new(index, outpoint(1, start + index)))
            .collect();
    }
}

#[test]
fn dense_runs_commit_a_prefix_and_resume_on_the_next_block() -> TestResult {
    let temporary = TempDir::new()?;
    let store = store_at(
        &temporary.path().join("dense"),
        6,
        0,
        None,
        dense_spending_chain,
    )?;
    let mut resolver = SpentOutputResolver::new(0);
    store.commit_spent_outputs(&store.resolve_spent_outputs(&mut resolver, range(1, 1))?)?;
    let first = store.resolve_spent_outputs(&mut resolver, range(2, 6))?;
    assert_eq!(first.blocks(), Some((block_id(2, 0), block_id(5, 0))));
    assert_eq!(first.resolution_counts().from_canonical, 16_384);
    assert_eq!(first.resolution_counts().creating_block_reads, 1);
    store.commit_spent_outputs(&first)?;
    assert_eq!(
        store.next_unrecorded_spent_output_range()?,
        Some(range(6, 6))
    );

    let last = store.resolve_spent_outputs(&mut SpentOutputResolver::new(0), range(6, 6))?;
    store.commit_spent_outputs(&last)?;
    assert_eq!(store.spent_outputs_recorded_through()?, Some(height(6)));
    for (h, row) in (2..=6).zip(first.records().iter().chain(last.records())) {
        let reference =
            store.resolve_spent_outputs(&mut SpentOutputResolver::new(0), range(h, h))?;
        let expected = reference.records().first().ok_or("missing reference row")?;
        assert_eq!(row.row(), expected.row());
        assert_eq!(row.script_chunks(), expected.script_chunks());
    }
    Ok(())
}

#[test]
fn an_oversized_spending_block_advances_the_prefix_whole() -> TestResult {
    let temporary = TempDir::new()?;
    let store = store_at(&temporary.path().join("large"), 3, 0, None, |block| {
        dense_spending_chain(block);
        let height = block.facts.block_header.height.value();
        if height > 1
            && let Some(spend) = block.facts.transactions.last_mut()
        {
            let indices = if height == 2 {
                0..16_385
            } else {
                16_385..16_386
            };
            spend.transparent_inputs = indices
                .zip(0..)
                .map(|(output, input)| TransparentInputFact::new(input, outpoint(1, output)))
                .collect();
        }
    })?;
    let mut resolver = SpentOutputResolver::new(0);
    store.commit_spent_outputs(&store.resolve_spent_outputs(&mut resolver, range(1, 1))?)?;
    let runs = record_runs(&store, &mut resolver, 2)?;
    let sizes = runs
        .iter()
        .map(|run| run.resolution_counts().from_canonical)
        .collect::<Vec<_>>();
    assert_eq!(sizes, [16_385, 1]);
    assert_eq!(store.spent_outputs_recorded_through()?, Some(height(3)));
    Ok(())
}

/// Resolves and commits at most `runs` runs above the recorded heights, as
/// the writer does, and returns the committed runs.
fn record_runs(
    store: &RocksDbCanonicalStore,
    resolver: &mut SpentOutputResolver,
    runs: usize,
) -> Result<Vec<SpentOutputRun>, CanonicalStoreError> {
    let mut committed = Vec::new();
    for _ in 0..runs {
        let Some(range) = store.next_unrecorded_spent_output_range()? else {
            break;
        };
        let run = store.resolve_spent_outputs(resolver, range)?;
        store.commit_spent_outputs(&run)?;
        committed.push(run);
    }
    Ok(committed)
}

fn counts(
    in_run: u64,
    from_cache: u64,
    from_canonical: u64,
    creating_block_reads: u64,
) -> SpentOutputResolutionCounts {
    SpentOutputResolutionCounts {
        in_run,
        from_cache,
        from_canonical,
        below_retained_floor: 0,
        creating_block_reads,
    }
}

#[test]
fn a_recorded_chain_reads_back_every_spent_output() -> TestResult {
    let temporary = TempDir::new()?;
    let store = chain_store(&temporary)?;
    assert_eq!(store.spent_outputs_recorded_through()?, None);
    assert_eq!(
        store.next_unrecorded_spent_output_range()?,
        Some(range(1, TIP))
    );

    let runs = record_runs(&store, &mut SpentOutputResolver::new(0), 3)?;
    assert_eq!(runs.len(), 1);
    assert_eq!(store.spent_outputs_recorded_through()?, Some(height(TIP)));
    assert_eq!(store.next_unrecorded_spent_output_range()?, None);

    let heights = (0..=TIP + 1).map(height).collect::<Vec<_>>();
    let recorded = store.block_spent_outputs_at_heights(&heights)?;
    let values = store.block_spent_output_values_at_heights(&heights)?;
    assert_eq!(
        (recorded.len(), values.len()),
        (heights.len(), heights.len())
    );
    for ((value, recorded), values) in (0..=TIP + 1).zip(recorded).zip(values) {
        let expected = (1..=TIP).contains(&value).then(|| BlockSpentOutputs {
            block: block_id(value, 0),
            spent_outputs: expected_spends(value),
        });
        let expected_values = expected.as_ref().map(|spent| BlockSpentOutputValues {
            block: spent.block,
            values_zat: spent
                .spent_outputs
                .iter()
                .map(|output| output.value_zat)
                .collect(),
        });
        assert_eq!(recorded, expected, "height {value}");
        assert_eq!(values, expected_values, "height {value}");
    }

    let resolved = store.resolved_block_facts_in_range(range(1, TIP))?;
    assert_eq!(resolved.len(), 8);
    for (value, block) in (1..=TIP).zip(resolved) {
        let spent = block
            .transactions
            .into_iter()
            .flat_map(|transaction| transaction.transparent_spent_outputs)
            .collect::<Vec<_>>();
        let expected = expected_spends(value)
            .iter()
            .map(SpentOutput::hashed)
            .collect::<Vec<_>>();
        assert_eq!(spent, expected, "height {value}");
    }
    Ok(())
}

/// A resolver whose stop signal is set ends its run after the block it is
/// reading, and the shorter run commits like any other.
#[test]
fn a_stopped_resolver_ends_its_run_after_one_block() -> TestResult {
    let temporary = TempDir::new()?;
    let store = chain_store(&temporary)?;
    let stop = Arc::new(AtomicBool::new(true));
    let mut resolver = SpentOutputResolver::new(0).with_stop_signal(Arc::clone(&stop));
    let stopped = store.resolve_spent_outputs(&mut resolver, range(1, 4))?;
    assert_eq!(stopped.records().len(), 1);
    store.commit_spent_outputs(&stopped)?;
    assert_eq!(store.spent_outputs_recorded_through()?, Some(height(1)));

    stop.store(false, Ordering::Relaxed);
    let rest = store.resolve_spent_outputs(&mut resolver, range(2, 4))?;
    assert_eq!(rest.records().len(), 3);
    store.commit_spent_outputs(&rest)?;
    assert_eq!(store.spent_outputs_recorded_through()?, Some(height(4)));
    Ok(())
}

/// Visible heights above the recorded ones read as `None` without shifting
/// which stored header a later recorded height is checked against.
#[test]
fn unrecorded_heights_before_recorded_ones_read_as_none() -> TestResult {
    let temporary = TempDir::new()?;
    let store = chain_store(&temporary)?;
    let run = store.resolve_spent_outputs(&mut SpentOutputResolver::new(0), range(1, 4))?;
    store.commit_spent_outputs(&run)?;
    assert_eq!(store.spent_outputs_recorded_through()?, Some(height(4)));

    let heights = [TIP, 5, 2, TIP + 1, 4].map(height);
    let recorded = |value: u32| BlockSpentOutputs {
        block: block_id(value, 0),
        spent_outputs: expected_spends(value),
    };
    assert_eq!(
        store.block_spent_outputs_at_heights(&heights)?,
        [None, None, Some(recorded(2)), None, Some(recorded(4))]
    );
    let values = |value: u32| BlockSpentOutputValues {
        block: block_id(value, 0),
        values_zat: expected_spends(value)
            .iter()
            .map(|output| output.value_zat)
            .collect(),
    };
    assert_eq!(
        store.block_spent_output_values_at_heights(&heights)?,
        [None, None, Some(values(2)), None, Some(values(4))]
    );
    Ok(())
}

#[test]
fn a_script_budget_reads_long_scripts_only_while_they_fit() -> TestResult {
    let temporary = TempDir::new()?;
    let store = chain_store(&temporary)?;
    record_runs(&store, &mut SpentOutputResolver::new(0), 1)?;

    // Block 8 spends the 70,000-byte script, which fills the first chunk, and
    // then a 3-byte script in the second.
    let tip = height(TIP);
    assert_eq!(recorded_script_chunk_keys(&store, tip)?.len(), 2);
    let spent = expected_spends(TIP);
    let within = |locks: [bool; 2]| {
        Some(BlockSpentOutputsWithinBudget {
            block: block_id(TIP, 0),
            spent_outputs: spent
                .iter()
                .zip(locks)
                .map(|(output, kept)| SpentOutputWithinBudget {
                    value_zat: output.value_zat,
                    lock: kept.then(|| output.lock.clone()),
                    created_height: output.created_height,
                })
                .collect(),
        })
    };
    let long = u64::try_from(LONG_SCRIPT_BYTES)?;
    for (budget, locks) in [
        (u64::MAX, [true, true]),
        (long + 3, [true, true]),
        (long + 2, [true, false]),
        (long - 1, [false, false]),
    ] {
        assert_eq!(
            store.block_spent_outputs_within_budget(tip, budget)?,
            within(locks),
            "budget {budget}"
        );
    }
    assert_eq!(
        store.block_spent_outputs_within_budget(height(TIP + 1), 10)?,
        None
    );
    Ok(())
}

#[test]
fn runs_count_where_they_found_each_spent_output() -> TestResult {
    let temporary = TempDir::new()?;
    let store = chain_store(&temporary)?;
    let fork = store_at(
        &temporary.path().join("fork"),
        TIP,
        FORK_TAG,
        None,
        spending_chain,
    )?;

    // A run of blocks 1 through 4 finds every spend inside itself, including
    // block 4's spend of its own output.
    let mut resolver = SpentOutputResolver::new(1_000);
    let first = store.resolve_spent_outputs(&mut resolver, range(1, 4))?;
    assert_eq!(first.resolution_counts(), counts(4, 0, 0, 0));
    store.commit_spent_outputs(&first)?;

    // Extending the walked chain, block 5's spend of block 4's output comes
    // from the resolver's memory.
    let mut fork_resolver = SpentOutputResolver::new(1_000);
    store.resolve_spent_outputs(&mut fork_resolver, range(1, 4))?;
    let second = store.resolve_spent_outputs(&mut resolver, range(5, TIP))?;
    assert_eq!(second.resolution_counts(), counts(4, 1, 0, 0));

    // Without a memory, that spend reads its creating block.
    let fresh = store.resolve_spent_outputs(&mut SpentOutputResolver::new(0), range(5, TIP))?;
    assert_eq!(fresh.resolution_counts(), counts(4, 0, 1, 1));

    // A run on another chain forgets the outputs of the chain the resolver
    // walked.
    let forked = fork.resolve_spent_outputs(&mut fork_resolver, range(5, TIP))?;
    assert_eq!(forked.resolution_counts(), counts(4, 0, 1, 1));
    Ok(())
}

#[test]
fn a_run_ends_at_its_size_and_the_next_run_plans_from_its_density() -> TestResult {
    let temporary = TempDir::new()?;
    let store = chain_store(&temporary)?;
    let mut resolver = SpentOutputResolver::new(0).with_max_run_bytes(2_500);

    // Blocks 1 through 3 weigh 1,000 bytes each, so their transactions and
    // records reach 2,500 bytes at block 3.
    let first = store.resolve_spent_outputs(&mut resolver, range(1, TIP))?;
    assert_eq!(first.blocks(), Some((block_id(1, 0), block_id(3, 0))));
    store.commit_spent_outputs(&first)?;

    // That run averaged about 1,055 bytes a block, so the next run plans
    // three blocks and ends there, although its 10-byte blocks would fit.
    let second = store.resolve_spent_outputs(&mut resolver, range(4, TIP))?;
    assert_eq!(second.blocks(), Some((block_id(4, 0), block_id(6, 0))));
    Ok(())
}

#[test]
fn a_run_spans_one_to_the_most_blocks() -> TestResult {
    let temporary = TempDir::new()?;
    let store = chain_store(&temporary)?;
    let mut resolver = SpentOutputResolver::new(0);
    let refused_span = |result: &Result<SpentOutputRun, CanonicalStoreError>| {
        matches!(
            result,
            Err(CanonicalStoreError::SpentOutputCommitRefused { reason })
                if reason.starts_with("a spent-output run must span")
        )
    };
    for refused in [
        range(1, MAX_SPENT_OUTPUT_RUN_BLOCKS + 1),
        BlockHeightRange::inclusive(height(3), height(2)),
    ] {
        let result = store.resolve_spent_outputs(&mut resolver, refused);
        assert!(refused_span(&result), "{refused:?}: {result:?}");
    }
    let longest = store.resolve_spent_outputs(&mut resolver, range(1, MAX_SPENT_OUTPUT_RUN_BLOCKS));
    assert!(!refused_span(&longest), "{longest:?}");
    let single = store.resolve_spent_outputs(&mut resolver, range(3, 3))?;
    assert_eq!(single.blocks(), Some((block_id(3, 0), block_id(3, 0))));
    Ok(())
}

#[test]
fn commits_extend_the_recorded_heights_of_the_chain_the_store_holds() -> TestResult {
    let temporary = TempDir::new()?;
    let store = chain_store(&temporary)?;
    let fork = store_at(
        &temporary.path().join("fork"),
        TIP,
        FORK_TAG,
        None,
        spending_chain,
    )?;
    let taller = store_at(
        &temporary.path().join("taller"),
        TIP + 1,
        0,
        None,
        spending_chain,
    )?;
    let resolve = |store: &RocksDbCanonicalStore, start, end| {
        store.resolve_spent_outputs(&mut SpentOutputResolver::new(0), range(start, end))
    };
    let refused = |result: Result<_, CanonicalStoreError>, expected: &str| {
        assert!(
            matches!(
                &result,
                Err(CanonicalStoreError::SpentOutputCommitRefused { reason })
                    if reason.contains(expected)
            ),
            "{result:?}"
        );
    };

    refused(
        store.commit_spent_outputs(&resolve(&store, 2, 4)?),
        "not right above the recorded heights",
    );
    let first = resolve(&store, 1, 2)?;
    assert_eq!(
        store
            .commit_spent_outputs(&first)?
            .map(|commit| commit.recorded_through),
        Some(height(2))
    );
    refused(
        store.commit_spent_outputs(&first),
        "not right above the recorded heights",
    );
    refused(
        store.commit_spent_outputs(&resolve(&fork, 3, 4)?),
        "resolved on another chain",
    );
    refused(
        store.commit_spent_outputs(&resolve(&taller, 3, TIP + 1)?),
        "ends above the visible tip",
    );
    assert_eq!(store.spent_outputs_recorded_through()?, Some(height(2)));
    Ok(())
}

#[test]
fn a_checkpointed_store_marks_spends_of_outputs_below_its_history() -> TestResult {
    let temporary = TempDir::new()?;
    let store = store_at(
        &temporary.path().join("floor"),
        TIP,
        0,
        Some(4),
        spending_chain,
    )?;
    assert_eq!(
        store.next_unrecorded_spent_output_range()?,
        Some(range(5, TIP))
    );
    let runs = record_runs(&store, &mut SpentOutputResolver::new(0), 2)?;
    let counts = runs
        .iter()
        .map(SpentOutputRun::resolution_counts)
        .collect::<Vec<_>>();
    assert_eq!(
        counts,
        [SpentOutputResolutionCounts {
            in_run: 4,
            below_retained_floor: 1,
            ..SpentOutputResolutionCounts::default()
        }]
    );
    assert_eq!(store.spent_outputs_recorded_through()?, Some(height(TIP)));

    // Block 5 spends block 4's output, below the retained history, so no
    // reader completes it from the record.
    let heights = [height(5), height(6)];
    let recorded = store.block_spent_outputs_at_heights(&heights)?;
    assert_eq!(
        recorded,
        [
            None,
            Some(BlockSpentOutputs {
                block: block_id(6, 0),
                spent_outputs: expected_spends(6),
            }),
        ]
    );
    let values = store.block_spent_output_values_at_heights(&heights)?;
    assert_eq!(
        values.iter().map(Option::is_some).collect::<Vec<_>>(),
        [false, true]
    );
    assert_eq!(
        store.block_spent_outputs_within_budget(height(5), u64::MAX)?,
        None
    );
    let below = store.resolved_block_facts_in_range(range(5, 5));
    assert!(
        matches!(
            below,
            Err(CanonicalStoreError::SpentOutputBelowRetainedFloor { height: refused, outpoint: spent })
                if refused == height(5) && spent == outpoint(4, 0)
        ),
        "{below:?}"
    );
    Ok(())
}

#[test]
fn a_complete_store_refuses_a_spend_no_retained_transaction_created() -> TestResult {
    let temporary = TempDir::new()?;
    let store = store_at(
        &temporary.path().join("unknown"),
        TIP,
        0,
        None,
        chain_with_an_unknown_spend,
    )?;
    let result = record_runs(&store, &mut SpentOutputResolver::new(0), 1);
    assert!(
        matches!(
            &result,
            Err(CanonicalStoreError::SpentOutputUnresolved { outpoint, .. })
                if *outpoint == unknown_outpoint()
        ),
        "{result:?}"
    );
    assert_eq!(store.spent_outputs_recorded_through()?, None);
    Ok(())
}

#[test]
fn a_replacement_deletes_the_records_and_scripts_of_the_heights_it_replaces() -> TestResult {
    let temporary = TempDir::new()?;
    let store = chain_store(&temporary)?;
    record_runs(&store, &mut SpentOutputResolver::new(0), 1)?;
    let replacement = CanonicalLiveReplacement::new(
        store.event_fence(),
        replacement_suffix(7, TIP, block_id(6, 0).hash.as_bytes(), 100)?,
        UnixTimestampMillis::now(),
    );
    let activations = super::test_network_upgrade_activations(zinder_core::Network::ZcashTestnet)?;
    let (store, _) = store.commit_live_replacement(replacement, &activations)?;
    assert_eq!(store.spent_outputs_recorded_through()?, Some(height(6)));

    let db = &store.bounded_open.db;
    let family = super::publication::column_family(db, BLOCK_SPENT_OUTPUT_SCRIPTS_COLUMN_FAMILY)?;
    let mut scripts = db.raw_iterator_cf(&family);
    scripts.seek_to_first();
    let mut script_heights = Vec::new();
    while let Some(key) = scripts.key() {
        script_heights.push(u32::from_be_bytes(key[..4].try_into()?));
        scripts.next();
    }
    scripts.status()?;
    assert_eq!(script_heights, [2, 3, 4, 5, 6]);

    // The replacement blocks spend nothing, so their records hold no scripts.
    record_runs(&store, &mut SpentOutputResolver::new(0), 1)?;
    assert_eq!(store.spent_outputs_recorded_through()?, Some(height(TIP)));
    assert_eq!(
        recorded_script_chunk_keys(&store, height(TIP))?,
        Vec::<[u8; 8]>::new()
    );
    Ok(())
}
