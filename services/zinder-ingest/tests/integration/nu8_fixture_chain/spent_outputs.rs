//! The outputs each block spends, recorded over the NU8 fixture chain and
//! checked against a walk of the node's own transaction answers, and over a
//! block that spends an output it created itself.
//!
//! The walk keeps every output the node reports and resolves each input in
//! block order, so it is independent of the store's resolver, its memory
//! bound, and its canonical reads.

use std::{
    collections::{BTreeMap, HashMap},
    path::Path,
    sync::Arc,
    time::Duration,
};

use tempfile::tempdir;
use tokio_util::sync::CancellationToken;
use zebra_chain::{serialization::ZcashDeserialize as _, transaction::Transaction};
use zinder_canonical_facts::{
    BlockSpentOutputs, CanonicalBlockFacts, ResolvedBlockFacts, SpentOutput,
};
use zinder_core::{
    BlockHeight, BlockHeightRange, BlockId, CommitmentTreeCheckpoint, Network, TransparentLock,
    TransparentOutPoint,
};
use zinder_ingest::{
    CanonicalConstructionConfig, HistoricalWorkGate, RawBlobPolicy, SpentOutputRecordingContext,
    SpentOutputRunWriteError, SpentOutputRunWriter, load_fresh_canonical, prepare_canonical_block,
    spawn_spent_output_recording_task,
};
use zinder_runtime::{ComposedReadiness, IngestPhase, Readiness};
use zinder_source::SourceBlock;
use zinder_store::{
    CanonicalBaselinePublication, CanonicalReorgPolicy, CanonicalStoreBuildPlan,
    CanonicalStoreError, DEFAULT_SPENT_OUTPUT_CACHE_MAX_OUTPUTS,
    DEFAULT_SPENT_OUTPUT_RUN_MAX_BYTES, RawBlobRetention, RocksDbCanonicalBuilder,
    RocksDbCanonicalStore, RocksDbResourceBudget, SpentOutputCommit, SpentOutputResolutionCounts,
    SpentOutputResolver, SpentOutputRun,
};
use zinder_testkit::{
    Nu8RegtestChain, P2pkhSpendArgs, TransparentTestKey, coinbase_only_nu8_block,
    construction_fixture::chained_source_block, sample_regtest_upgrade_activations,
};

use super::super::canonical_follow::{RecordingParseableSource, publish_parseable_store};
use super::{Nu8Chain, POST_QUANTUM_SPEND_HEIGHT, TestResult, follow_source_once};

/// Blocks one test run resolves, so later runs read earlier outputs from the
/// resolver's memory or from canonical storage rather than from their own
/// run.
const TEST_RUN_BLOCKS: u32 = 10;
/// Outputs with long scripts the long-script test spends in one block.
const LONG_SCRIPT_OUTPUTS: u32 = 64;
/// Length of each long script, near the longest script a spend can satisfy.
const LONG_SCRIPT_BYTES: usize = 9_600;
/// Height of the newest block below the checkpointed store's retained
/// history.
const CHECKPOINT_HEIGHT: u32 = 110;
const PASS_DEADLINE: Duration = Duration::from_mins(1);

/// Walks the node's answers from the first block and returns, per height,
/// the output each input spends, in the order a block's record lists them.
fn node_spent_outputs(chain: &Nu8Chain) -> TestResult<BTreeMap<BlockHeight, Vec<SpentOutput>>> {
    let mut unspent = HashMap::<TransparentOutPoint, SpentOutput>::new();
    let mut expected = BTreeMap::new();
    for height in chain.blocks.keys() {
        let mut spent = Vec::new();
        for oracle in chain.fixture.oracles(*height) {
            for outpoint in oracle
                .script_inputs
                .iter()
                .chain(&oracle.post_quantum_inputs)
            {
                spent.push(
                    unspent
                        .remove(outpoint)
                        .ok_or_else(|| format!("the node never created {outpoint:?}"))?,
                );
            }
            let created = |output_index: u32, value_zat: u64, lock: TransparentLock| {
                (
                    TransparentOutPoint::new(oracle.transaction_id, output_index),
                    SpentOutput {
                        value_zat,
                        lock,
                        created_height: *height,
                    },
                )
            };
            unspent.extend(
                oracle
                    .script_outputs
                    .iter()
                    .zip(&oracle.script_pub_keys)
                    .map(|((output_index, value_zat), script_pub_key)| {
                        created(
                            *output_index,
                            *value_zat,
                            TransparentLock::script(script_pub_key.clone()),
                        )
                    }),
            );
            unspent.extend(oracle.post_quantum_outputs.iter().map(|output| {
                created(
                    output.output_index,
                    output.value_zat,
                    TransparentLock::PostQuantum {
                        format: output.format,
                        scheme: output.scheme,
                        commitment: output.commitment,
                    },
                )
            }));
        }
        expected.insert(*height, spent);
    }
    Ok(expected)
}

fn chain_range(first: BlockHeight, tip: BlockHeight) -> BlockHeightRange {
    BlockHeightRange::inclusive(first, tip)
}

/// Resolves and commits every visible block in runs of at most
/// [`TEST_RUN_BLOCKS`], returning where the runs found their spent outputs and
/// how many runs it committed.
fn record_in_short_runs(
    store: &RocksDbCanonicalStore,
    resolver: &mut SpentOutputResolver,
) -> TestResult<(SpentOutputResolutionCounts, usize)> {
    let mut total = SpentOutputResolutionCounts::default();
    let mut runs = 0;
    while let Some(range) = store.next_unrecorded_spent_output_range()? {
        let end = BlockHeight::new(
            range
                .end
                .value()
                .min(range.start.value() + TEST_RUN_BLOCKS - 1),
        );
        let run = store.resolve_spent_outputs(resolver, chain_range(range.start, end))?;
        let counts = run.resolution_counts();
        total.in_run += counts.in_run;
        total.from_cache += counts.from_cache;
        total.from_canonical += counts.from_canonical;
        total.below_retained_floor += counts.below_retained_floor;
        total.creating_block_reads += counts.creating_block_reads;
        store
            .commit_spent_outputs(&run)?
            .ok_or("a nonempty run recorded nothing")?;
        runs += 1;
    }
    Ok((total, runs))
}

fn recorded_spent_outputs(
    store: &RocksDbCanonicalStore,
    chain: &Nu8Chain,
    heights: &[BlockHeight],
) -> TestResult<Vec<Option<BlockSpentOutputs>>> {
    let recorded = store.block_spent_outputs_at_heights(heights)?;
    let values = store.block_spent_output_values_at_heights(heights)?;
    assert_eq!(recorded.len(), heights.len());
    assert_eq!(values.len(), heights.len());
    for ((height, block_spent), block_values) in heights.iter().zip(&recorded).zip(values) {
        assert_eq!(
            block_values.map(|block_values| (block_values.block, block_values.values_zat)),
            block_spent.as_ref().map(|block_spent| (
                block_spent.block,
                block_spent
                    .spent_outputs
                    .iter()
                    .map(|spent| spent.value_zat)
                    .collect::<Vec<_>>()
            ))
        );
        if let Some(block_spent) = block_spent {
            let block = chain
                .blocks
                .get(height)
                .ok_or("the fixture has no block at a recorded height")?;
            assert_eq!(block_spent.block, BlockId::new(*height, block.hash));
        }
    }
    Ok(recorded)
}

fn assert_resolved_facts_match(
    chain: &Nu8Chain,
    resolved: &[ResolvedBlockFacts],
    expected: &BTreeMap<BlockHeight, Vec<SpentOutput>>,
) -> TestResult<(usize, usize)> {
    let mut version_7_fees = 0_usize;
    let mut transactions_with_inputs = 0_usize;
    for block in resolved {
        let height = block.block_header.height;
        let spent = block
            .transactions
            .iter()
            .flat_map(|transaction| {
                transaction
                    .transparent_spent_outputs
                    .iter()
                    .chain(&transaction.post_quantum_spent_outputs)
                    .copied()
            })
            .collect::<Vec<_>>();
        assert_eq!(
            Some(spent),
            expected
                .get(&height)
                .map(|outputs| outputs.iter().map(SpentOutput::hashed).collect()),
            "height {}",
            height.value()
        );
        for (transaction, oracle) in block.transactions.iter().zip(chain.fixture.oracles(height)) {
            assert_eq!(
                transaction.transparent_spent_outputs.len(),
                oracle.script_inputs.len()
            );
            assert_eq!(
                transaction.post_quantum_spent_outputs.len(),
                oracle.post_quantum_inputs.len()
            );
            if oracle.is_coinbase {
                assert_eq!(transaction.fee_zat()?, None);
                continue;
            }
            transactions_with_inputs += 1;
            let fee_zat = transaction.fee_zat()?;
            if oracle.version == 7 {
                assert_eq!(
                    fee_zat,
                    oracle.explicit_fee_zat,
                    "height {}",
                    height.value()
                );
                version_7_fees += 1;
            } else {
                assert!(fee_zat.is_some(), "height {}", height.value());
            }
        }
    }
    Ok((version_7_fees, transactions_with_inputs))
}

/// Publishes the fixture chain through `tip` with `settled` as its settled
/// tip and a reorg window that reaches it.
async fn published_with_settled_tip(
    chain: &Nu8Chain,
    tip: BlockHeight,
    settled: BlockHeight,
    store_path: &Path,
) -> TestResult<RocksDbCanonicalStore> {
    let blocks = chain
        .blocks
        .range(..=tip)
        .map(|(height, block)| (*height, block.clone()))
        .collect::<BTreeMap<_, _>>();
    let source = RecordingParseableSource::new(
        blocks.clone(),
        Nu8RegtestChain::tree_state_checkpoints_for(&blocks, &chain.activations)?,
        tip,
    );
    publish_parseable_store(
        &source,
        &blocks,
        Arc::clone(&chain.activations),
        store_path,
        tip.value() - settled.value(),
        settled,
    )
    .await
}

/// Publishes the fixture chain from the block after [`CHECKPOINT_HEIGHT`]
/// through its tip, so the outputs older blocks created are not retained.
async fn published_from_checkpoint(
    chain: &Nu8Chain,
    store_path: &Path,
) -> TestResult<RocksDbCanonicalStore> {
    let tip = chain.tip_height()?;
    let checkpoints =
        Nu8RegtestChain::tree_state_checkpoints_for(&chain.blocks, &chain.activations)?;
    let checkpoint: CommitmentTreeCheckpoint = checkpoints
        .get(&BlockHeight::new(CHECKPOINT_HEIGHT))
        .cloned()
        .ok_or("the fixture has no checkpoint at the floor")?;
    let tip_block = chain.blocks.get(&tip).ok_or("the fixture has no tip")?;
    let build_plan = CanonicalStoreBuildPlan::checkpointed(
        &chain.activations,
        checkpoint,
        BlockId::new(tip, tip_block.hash),
        RawBlobRetention::None,
        CanonicalReorgPolicy::new(3)?,
    )?;
    let builder = RocksDbCanonicalBuilder::create_fresh(
        store_path,
        build_plan,
        RocksDbResourceBudget::for_local_tests(),
    )?;
    let source = RecordingParseableSource::new(chain.blocks.clone(), checkpoints, tip);
    let construction = CanonicalConstructionConfig::for_local_tests(
        Duration::from_secs(5),
        Arc::clone(&chain.activations),
    );
    let built = load_fresh_canonical(builder, &source, &construction).await?;
    let validated = built.builder.prepare_cold_certified_publication()?;
    let publication = validated.prepare_baseline(CanonicalBaselinePublication::new(
        BlockId::new(tip, tip_block.hash),
        zinder_core::UnixTimestampMillis::new(1_783_933_200_000),
    ))?;
    Ok(validated.publish_baseline(publication)?)
}

#[tokio::test]
async fn recorded_spent_outputs_equal_a_walk_of_the_node_answers() -> TestResult {
    let chain = Nu8Chain::load()?;
    let tip = chain.tip_height()?;
    let expected = node_spent_outputs(&chain)?;
    let heights = chain.blocks.keys().copied().collect::<Vec<_>>();
    let post_quantum_spends = expected
        .values()
        .flatten()
        .filter(|spent| matches!(spent.lock, TransparentLock::PostQuantum { .. }))
        .count();
    assert_eq!(post_quantum_spends, 8);
    let temporary = tempdir()?;
    // The default bound keeps every output, no bound reads each earlier
    // output from its creating block, and a tiny bound evicts constantly. A
    // one-byte run size ends every run after its first block, as dense
    // blocks do, and a resolver keeps its outputs across those runs.
    for (max_outputs, max_run_bytes) in [
        (
            DEFAULT_SPENT_OUTPUT_CACHE_MAX_OUTPUTS,
            DEFAULT_SPENT_OUTPUT_RUN_MAX_BYTES,
        ),
        (0, DEFAULT_SPENT_OUTPUT_RUN_MAX_BYTES),
        (4, DEFAULT_SPENT_OUTPUT_RUN_MAX_BYTES),
        (0, 1),
        (DEFAULT_SPENT_OUTPUT_CACHE_MAX_OUTPUTS, 1),
    ] {
        let (store, _source) = chain
            .published_store(
                tip,
                &temporary
                    .path()
                    .join(format!("canonical-{max_outputs}-{max_run_bytes}")),
            )
            .await?;
        let mut resolver = SpentOutputResolver::new(max_outputs).with_max_run_bytes(max_run_bytes);
        let (counts, runs) = record_in_short_runs(&store, &mut resolver)?;
        assert_eq!(store.spent_outputs_recorded_through()?, Some(tip));
        if max_run_bytes == 1 {
            assert_eq!(runs, heights.len());
        }
        assert_eq!(counts.below_retained_floor, 0);
        if max_outputs == 0 {
            assert_eq!(counts.from_cache, 0);
            assert!(counts.from_canonical > 0 && counts.creating_block_reads > 0);
        } else if max_outputs == DEFAULT_SPENT_OUTPUT_CACHE_MAX_OUTPUTS {
            assert!(counts.from_cache > 0);
            assert_eq!(counts.from_canonical, 0);
        }

        for (height, recorded) in heights
            .iter()
            .zip(recorded_spent_outputs(&store, &chain, &heights)?)
        {
            let recorded = recorded.ok_or("a visible block has no record")?;
            assert_eq!(Some(&recorded.spent_outputs), expected.get(height));
        }
        let blocks = store.resolved_block_facts_in_range(chain_range(BlockHeight::new(1), tip))?;
        assert_eq!(blocks.len(), heights.len());
        let (version_7_fees, transactions_with_inputs) =
            assert_resolved_facts_match(&chain, &blocks, &expected)?;
        assert!(version_7_fees >= 2 && transactions_with_inputs > version_7_fees);
    }
    Ok(())
}

#[tokio::test]
async fn live_and_settled_blocks_read_identical_resolved_facts() -> TestResult {
    let chain = Nu8Chain::load()?;
    let tip = chain.tip_height()?;
    let temporary = tempdir()?;
    let settled = published_with_settled_tip(
        &chain,
        tip,
        BlockHeight::new(tip.value() - 3),
        &temporary.path().join("settled"),
    )
    .await?;
    let live = published_with_settled_tip(
        &chain,
        tip,
        BlockHeight::new(1),
        &temporary.path().join("live"),
    )
    .await?;
    assert_eq!(
        live.append_anchor()?.settled_tip().height,
        BlockHeight::new(1)
    );
    assert_eq!(
        settled.append_anchor()?.settled_tip().height,
        BlockHeight::new(tip.value() - 3)
    );
    for store in [&settled, &live] {
        store.record_spent_outputs_through_visible_tip(&mut SpentOutputResolver::default())?;
    }
    let range = chain_range(BlockHeight::new(1), tip);
    assert_eq!(
        settled.resolved_block_facts_in_range(range)?,
        live.resolved_block_facts_in_range(range)?
    );
    let heights = chain.blocks.keys().copied().collect::<Vec<_>>();
    assert_eq!(
        recorded_spent_outputs(&settled, &chain, &heights)?,
        recorded_spent_outputs(&live, &chain, &heights)?
    );
    Ok(())
}

/// Checks that a visit of `recorded..=unrecorded` sees the recorded block,
/// then fails at the unrecorded one.
fn assert_visit_stops_at_unrecorded(
    store: &RocksDbCanonicalStore,
    recorded: BlockHeight,
    unrecorded: BlockHeight,
) {
    let mut visited = Vec::new();
    let visit =
        store.visit_resolved_block_facts_in_range(chain_range(recorded, unrecorded), |block| {
            visited.push(block.block_header.height);
            Ok::<_, CanonicalStoreError>(())
        });
    assert!(matches!(
        visit,
        Err(CanonicalStoreError::SpentOutputsNotRecorded { height }) if height == unrecorded
    ));
    assert_eq!(visited, [recorded]);
}

#[tokio::test]
async fn a_replaced_block_loses_its_record_until_the_new_block_is_recorded() -> TestResult {
    let chain = Nu8Chain::load()?;
    let spend_height = BlockHeight::new(POST_QUANTUM_SPEND_HEIGHT);
    let parent_height = BlockHeight::new(POST_QUANTUM_SPEND_HEIGHT - 1);
    let temporary = tempdir()?;
    let (store, source) = chain
        .published_store(spend_height, &temporary.path().join("canonical"))
        .await?;
    let mut resolver = SpentOutputResolver::default();
    assert_eq!(
        store.record_spent_outputs_through_visible_tip(&mut resolver)?,
        Some(spend_height)
    );
    let original = recorded_spent_outputs(&store, &chain, &[spend_height])?;
    assert!(
        original
            .first()
            .and_then(Option::as_ref)
            .is_some_and(|recorded| !recorded.spent_outputs.is_empty())
    );

    let original_chain = chain
        .blocks
        .range(..=spend_height)
        .map(|(height, block)| (*height, block.clone()))
        .collect::<BTreeMap<_, _>>();
    let spend_block = original_chain
        .get(&spend_height)
        .ok_or("the fixture has no spend block")?;
    let replacement = coinbase_only_nu8_block(spend_block)?;
    let mut fork = original_chain.clone();
    fork.insert(spend_height, replacement.clone());
    source.replace_chain(
        fork.clone(),
        Nu8RegtestChain::tree_state_checkpoints_for(&fork, &chain.activations)?,
        spend_height,
    );
    let store = follow_source_once(store, &source, &chain.activations).await?;

    assert_eq!(store.spent_outputs_recorded_through()?, Some(parent_height));
    assert_eq!(
        store.block_spent_outputs_at_heights(&[spend_height])?,
        [None]
    );
    assert!(matches!(
        store.resolved_block_facts_in_range(chain_range(spend_height, spend_height)),
        Err(CanonicalStoreError::SpentOutputsNotRecorded { height }) if height == spend_height
    ));
    assert_visit_stops_at_unrecorded(&store, parent_height, spend_height);
    assert_eq!(
        store.record_spent_outputs_through_visible_tip(&mut resolver)?,
        Some(spend_height)
    );
    assert_eq!(
        store.block_spent_outputs_at_heights(&[spend_height])?,
        [Some(BlockSpentOutputs {
            block: BlockId::new(spend_height, replacement.hash),
            spent_outputs: Vec::new(),
        })]
    );

    source.replace_chain(
        original_chain.clone(),
        Nu8RegtestChain::tree_state_checkpoints_for(&original_chain, &chain.activations)?,
        spend_height,
    );
    let store = follow_source_once(store, &source, &chain.activations).await?;
    assert_eq!(store.spent_outputs_recorded_through()?, Some(parent_height));
    store.record_spent_outputs_through_visible_tip(&mut resolver)?;
    assert_eq!(
        recorded_spent_outputs(&store, &chain, &[spend_height])?,
        original
    );
    Ok(())
}

#[tokio::test]
async fn the_store_refuses_a_run_that_does_not_extend_its_recorded_chain() -> TestResult {
    let chain = Nu8Chain::load()?;
    let spend_height = BlockHeight::new(POST_QUANTUM_SPEND_HEIGHT);
    let parent_height = BlockHeight::new(POST_QUANTUM_SPEND_HEIGHT - 1);
    let temporary = tempdir()?;
    let (store, source) = chain
        .published_store(spend_height, &temporary.path().join("canonical"))
        .await?;
    let (other, _other_source) = chain
        .published_store(spend_height, &temporary.path().join("other"))
        .await?;
    let mut resolver = SpentOutputResolver::default();

    let early = store.resolve_spent_outputs(
        &mut resolver,
        chain_range(BlockHeight::new(2), BlockHeight::new(3)),
    )?;
    assert!(matches!(
        store.commit_spent_outputs(&early),
        Err(CanonicalStoreError::SpentOutputCommitRefused { .. })
    ));
    let through_parent = store.resolve_spent_outputs(
        &mut resolver,
        chain_range(BlockHeight::new(1), parent_height),
    )?;
    store.commit_spent_outputs(&through_parent)?;
    other.commit_spent_outputs(&through_parent)?;

    // The other store holds a replacement at the spend height, so a run
    // resolved there names a block this store does not hold.
    let spend_block = chain
        .blocks
        .get(&spend_height)
        .ok_or("the fixture has no spend block")?;
    let mut fork = chain
        .blocks
        .range(..=spend_height)
        .map(|(height, block)| (*height, block.clone()))
        .collect::<BTreeMap<_, _>>();
    fork.insert(spend_height, coinbase_only_nu8_block(spend_block)?);
    source.replace_chain(
        fork.clone(),
        Nu8RegtestChain::tree_state_checkpoints_for(&fork, &chain.activations)?,
        spend_height,
    );
    let store = follow_source_once(store, &source, &chain.activations).await?;
    let foreign = other.resolve_spent_outputs(
        &mut SpentOutputResolver::default(),
        chain_range(spend_height, spend_height),
    )?;
    assert!(matches!(
        store.commit_spent_outputs(&foreign),
        Err(CanonicalStoreError::SpentOutputCommitRefused { .. })
    ));
    assert_eq!(store.spent_outputs_recorded_through()?, Some(parent_height));
    Ok(())
}

#[tokio::test]
async fn a_store_without_genesis_history_refuses_reads_of_outputs_below_its_floor() -> TestResult {
    let chain = Nu8Chain::load()?;
    let tip = chain.tip_height()?;
    let expected = node_spent_outputs(&chain)?;
    let temporary = tempdir()?;
    let store = published_from_checkpoint(&chain, &temporary.path().join("canonical")).await?;
    let mut resolver = SpentOutputResolver::default();
    let (counts, _) = record_in_short_runs(&store, &mut resolver)?;
    assert!(counts.below_retained_floor > 0);
    assert_eq!(store.spent_outputs_recorded_through()?, Some(tip));

    let mut readable = 0_usize;
    let mut refused = 0_usize;
    for height in (CHECKPOINT_HEIGHT + 1..=tip.value()).map(BlockHeight::new) {
        let spent = expected.get(&height).ok_or("no expected spends")?;
        let single = chain_range(height, height);
        if spent
            .iter()
            .all(|output| output.created_height.value() > CHECKPOINT_HEIGHT)
        {
            let recorded = recorded_spent_outputs(&store, &chain, &[height])?;
            assert_eq!(
                recorded
                    .first()
                    .cloned()
                    .flatten()
                    .map(|recorded| recorded.spent_outputs),
                Some(spent.clone())
            );
            assert_resolved_facts_match(
                &chain,
                &store.resolved_block_facts_in_range(single)?,
                &expected,
            )?;
            readable += 1;
        } else {
            // A block the record cannot complete reads as unrecorded.
            assert_eq!(store.block_spent_outputs_at_heights(&[height])?, [None]);
            assert_eq!(
                store.block_spent_output_values_at_heights(&[height])?,
                [None]
            );
            assert!(matches!(
                store.resolved_block_facts_in_range(single),
                Err(CanonicalStoreError::SpentOutputBelowRetainedFloor { .. })
            ));
            refused += 1;
        }
    }
    assert!(readable > 0 && refused > 0);
    Ok(())
}

/// Commits each run to the primary the test owns, as the writer's command
/// queue does.
struct PrimaryWriter {
    store: Arc<parking_lot::Mutex<RocksDbCanonicalStore>>,
}

impl SpentOutputRunWriter for PrimaryWriter {
    fn commit_spent_outputs(
        &self,
        run: SpentOutputRun,
    ) -> impl std::future::Future<
        Output = Result<Option<SpentOutputCommit>, SpentOutputRunWriteError>,
    > + Send {
        std::future::ready(
            self.store
                .lock()
                .commit_spent_outputs(&run)
                .map_err(|error| SpentOutputRunWriteError::Unavailable {
                    reason: error.to_string(),
                }),
        )
    }
}

/// Never answers a commit, as a writer that stopped responding does, and
/// notes that a commit reached it.
struct StalledWriter {
    reached: Arc<tokio::sync::Notify>,
}

impl SpentOutputRunWriter for StalledWriter {
    fn commit_spent_outputs(
        &self,
        _run: SpentOutputRun,
    ) -> impl std::future::Future<
        Output = Result<Option<SpentOutputCommit>, SpentOutputRunWriteError>,
    > + Send {
        self.reached.notify_one();
        std::future::pending()
    }
}

/// The context of a recording pass over the published store at
/// `directory/canonical`, with historical work admitted.
fn recording_context<Writer>(
    chain: &Nu8Chain,
    directory: &Path,
    writer: Writer,
) -> TestResult<SpentOutputRecordingContext<Writer>> {
    let readiness = ComposedReadiness::new(Readiness::default(), &[]);
    readiness.update_admission(|admission| admission.phase = Some(IngestPhase::FollowingTip));
    Ok(SpentOutputRecordingContext {
        canonical_primary_path: directory.join("canonical"),
        secondary_path: directory.join("recording-secondary"),
        network_upgrade_activations: Arc::clone(&chain.activations),
        raw_blob_retention: RawBlobRetention::None,
        reorg_policy: CanonicalReorgPolicy::new(3)?,
        resource_budget: RocksDbResourceBudget::for_local_tests(),
        writer,
        gate: HistoricalWorkGate::new(readiness),
        cache_max_outputs: DEFAULT_SPENT_OUTPUT_CACHE_MAX_OUTPUTS,
    })
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn cancelling_the_recording_pass_abandons_a_commit_in_flight() -> TestResult {
    let chain = Nu8Chain::load()?;
    let tip = chain.tip_height()?;
    let temporary = tempdir()?;
    let (_store, _source) = chain
        .published_store(tip, &temporary.path().join("canonical"))
        .await?;
    let reached = Arc::new(tokio::sync::Notify::new());
    let writer = StalledWriter {
        reached: Arc::clone(&reached),
    };
    let cancel = CancellationToken::new();
    let task = spawn_spent_output_recording_task(
        recording_context(&chain, temporary.path(), writer)?,
        cancel.clone(),
    );
    tokio::time::timeout(PASS_DEADLINE, reached.notified()).await?;
    cancel.cancel();
    tokio::time::timeout(Duration::from_secs(5), task).await??;
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn the_recording_pass_records_every_visible_block_through_its_writer() -> TestResult {
    let chain = Nu8Chain::load()?;
    let tip = chain.tip_height()?;
    let temporary = tempdir()?;
    let (store, _source) = chain
        .published_store(tip, &temporary.path().join("canonical"))
        .await?;
    let store = Arc::new(parking_lot::Mutex::new(store));
    let cancel = CancellationToken::new();
    let task = spawn_spent_output_recording_task(
        recording_context(
            &chain,
            temporary.path(),
            PrimaryWriter {
                store: Arc::clone(&store),
            },
        )?,
        cancel.clone(),
    );
    let deadline = tokio::time::Instant::now() + PASS_DEADLINE;
    while store.lock().spent_outputs_recorded_through()? != Some(tip) {
        if tokio::time::Instant::now() > deadline {
            cancel.cancel();
            return Err("the recording pass did not reach the visible tip".into());
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    cancel.cancel();
    task.await?;

    let expected = node_spent_outputs(&chain)?;
    let heights = chain.blocks.keys().copied().collect::<Vec<_>>();
    let store = store.lock();
    for (height, recorded) in heights
        .iter()
        .zip(recorded_spent_outputs(&store, &chain, &heights)?)
    {
        assert_eq!(
            recorded.map(|recorded| recorded.spent_outputs).as_ref(),
            expected.get(height)
        );
    }
    Ok(())
}

fn regtest_facts(block: &SourceBlock) -> TestResult<CanonicalBlockFacts> {
    Ok(prepare_canonical_block(
        block,
        &sample_regtest_upgrade_activations(),
        RawBlobPolicy::None,
    )?
    .facts)
}

/// Builds a transaction that spends `spent` and pays one transparent output.
fn spend_of(spent: TransparentOutPoint, spent_value_zat: u64) -> TestResult<Arc<Transaction>> {
    let key = TransparentTestKey::from_seed(&[0x42; 32])?;
    let bytes = key.build_p2pkh_spend(&P2pkhSpendArgs {
        coinbase_txid_be: spent.transaction_id.as_bytes(),
        coinbase_vout: spent.output_index,
        coinbase_value_zats: spent_value_zat,
        recipient: &key.scratch_recipient_address(1),
        target_height: 120,
    })?;
    Ok(Arc::new(Transaction::zcash_deserialize(bytes.as_slice())?))
}

/// Serializes a version 4 transparent transaction whose inputs carry empty
/// unlock scripts, which recording never checks.
fn transparent_v4_transaction(
    inputs: &[TransparentOutPoint],
    outputs: &[(u64, &[u8])],
) -> TestResult<Arc<Transaction>> {
    let mut bytes = Vec::new();
    bytes.extend_from_slice(&0x8000_0004_u32.to_le_bytes());
    bytes.extend_from_slice(&0x892F_2085_u32.to_le_bytes());
    push_compact_size(&mut bytes, inputs.len())?;
    for input in inputs {
        bytes.extend_from_slice(&input.transaction_id.as_bytes());
        bytes.extend_from_slice(&input.output_index.to_le_bytes());
        push_compact_size(&mut bytes, 0)?;
        bytes.extend_from_slice(&u32::MAX.to_le_bytes());
    }
    push_compact_size(&mut bytes, outputs.len())?;
    for (value_zat, script) in outputs {
        bytes.extend_from_slice(&value_zat.to_le_bytes());
        push_compact_size(&mut bytes, script.len())?;
        bytes.extend_from_slice(script);
    }
    // Lock time, expiry height, and Sapling value balance, then no Sapling
    // spends, Sapling outputs, or JoinSplits.
    bytes.extend_from_slice(&[0; 4 + 4 + 8]);
    bytes.extend_from_slice(&[0; 3]);
    Ok(Arc::new(Transaction::zcash_deserialize(bytes.as_slice())?))
}

fn push_compact_size(bytes: &mut Vec<u8>, len: usize) -> TestResult {
    match u8::try_from(len) {
        Ok(len) if len < 0xfd => bytes.push(len),
        Ok(_) | Err(_) => {
            bytes.push(0xfd);
            bytes.extend_from_slice(&u16::try_from(len)?.to_le_bytes());
        }
    }
    Ok(())
}

/// Returns the first transparent output of the transaction at `index`, as a
/// record lists it once spent.
fn first_output_of(
    facts: &CanonicalBlockFacts,
    index: usize,
) -> TestResult<(TransparentOutPoint, SpentOutput)> {
    let transaction = facts
        .transactions
        .get(index)
        .ok_or("the block lacks the transaction")?;
    let output = transaction
        .transparent_outputs
        .first()
        .ok_or("the transaction creates no transparent output")?;
    Ok((
        TransparentOutPoint::new(transaction.public_facts.transaction_id, output.output_index),
        SpentOutput {
            value_zat: output.value_zat,
            lock: output.lock.clone(),
            created_height: facts.block_header.height,
        },
    ))
}

#[tokio::test]
async fn a_block_that_spends_an_output_it_created_records_and_reads_that_spend() -> TestResult {
    let activations = Arc::new(sample_regtest_upgrade_activations());
    let first = chained_source_block(
        BlockHeight::new(1),
        Network::ZcashRegtest.genesis_hash(),
        0,
        Vec::new(),
    )?;
    let second = chained_source_block(BlockHeight::new(2), first.hash, 0, Vec::new())?;
    let (coinbase, coinbase_output) = first_output_of(&regtest_facts(&first)?, 0)?;
    let funding = spend_of(coinbase, coinbase_output.value_zat)?;
    let funded = regtest_facts(&chained_source_block(
        BlockHeight::new(3),
        second.hash,
        0,
        vec![Arc::clone(&funding)],
    )?)?;
    let (funding_output_point, mut funding_output) = first_output_of(&funded, 1)?;
    let spending = spend_of(funding_output_point, funding_output.value_zat)?;
    let third = chained_source_block(BlockHeight::new(3), second.hash, 0, vec![funding, spending])?;
    funding_output.created_height = third.height;
    let tip = third.height;
    let blocks = BTreeMap::from([(first.height, first), (second.height, second), (tip, third)]);
    let source = RecordingParseableSource::new(
        blocks.clone(),
        Nu8RegtestChain::tree_state_checkpoints_for(&blocks, &activations)?,
        tip,
    );
    let temporary = tempdir()?;
    let store = publish_parseable_store(
        &source,
        &blocks,
        activations,
        &temporary.path().join("canonical"),
        2,
        BlockHeight::new(1),
    )
    .await?;

    let recorded =
        store.record_spent_outputs_through_visible_tip(&mut SpentOutputResolver::default())?;

    assert_eq!(recorded, Some(tip));
    let spends_at_tip = vec![coinbase_output, funding_output];
    let record = store
        .block_spent_outputs_at_heights(&[tip])?
        .pop()
        .flatten()
        .ok_or("the tip has no record")?;
    assert_eq!(record.spent_outputs, spends_at_tip);
    let resolved = store.resolved_block_facts_in_range(chain_range(tip, tip))?;
    let resolved_spends = resolved
        .iter()
        .flat_map(|block| &block.transactions)
        .flat_map(|transaction| transaction.transparent_spent_outputs.clone())
        .collect::<Vec<_>>();
    assert_eq!(
        resolved_spends,
        spends_at_tip
            .iter()
            .map(SpentOutput::hashed)
            .collect::<Vec<_>>()
    );
    Ok(())
}

/// Builds five blocks: the second creates outputs locked by `long_script`,
/// and the third spends them all in one small transaction.
fn long_script_chain(long_script: &[u8]) -> TestResult<BTreeMap<BlockHeight, SourceBlock>> {
    let first = chained_source_block(
        BlockHeight::new(1),
        Network::ZcashRegtest.genesis_hash(),
        0,
        Vec::new(),
    )?;
    let (coinbase, _) = first_output_of(&regtest_facts(&first)?, 0)?;
    let long_outputs = (0..LONG_SCRIPT_OUTPUTS)
        .map(|_| (1_000, long_script))
        .collect::<Vec<_>>();
    let funding = transparent_v4_transaction(&[coinbase], &long_outputs)?;
    let second = chained_source_block(BlockHeight::new(2), first.hash, 0, vec![funding])?;
    let (funding_output, _) = first_output_of(&regtest_facts(&second)?, 1)?;
    let spent = (0..LONG_SCRIPT_OUTPUTS)
        .map(|index| TransparentOutPoint::new(funding_output.transaction_id, index))
        .collect::<Vec<_>>();
    let spending = transparent_v4_transaction(&spent, &[(1_000, &[0x51])])?;
    let third = chained_source_block(BlockHeight::new(3), second.hash, 0, vec![spending])?;
    let fourth = chained_source_block(BlockHeight::new(4), third.hash, 0, Vec::new())?;
    let fifth = chained_source_block(BlockHeight::new(5), fourth.hash, 0, Vec::new())?;
    Ok([first, second, third, fourth, fifth]
        .into_iter()
        .map(|block| (block.height, block))
        .collect())
}

#[tokio::test]
async fn a_run_ends_after_the_block_whose_long_spent_scripts_reach_the_run_size() -> TestResult {
    let activations = Arc::new(sample_regtest_upgrade_activations());
    let long_script = vec![0x51; LONG_SCRIPT_BYTES];
    let blocks = long_script_chain(&long_script)?;
    let tip = blocks
        .keys()
        .next_back()
        .copied()
        .ok_or("the chain is empty")?;
    let source = RecordingParseableSource::new(
        blocks.clone(),
        Nu8RegtestChain::tree_state_checkpoints_for(&blocks, &activations)?,
        tip,
    );
    let temporary = tempdir()?;
    let store = publish_parseable_store(
        &source,
        &blocks,
        activations,
        &temporary.path().join("canonical"),
        4,
        BlockHeight::new(1),
    )
    .await?;

    // The blocks above the funding block hold a few kilobytes of
    // transactions, so only the spent scripts in the third block's row can
    // end a run there.
    let run_size = 100_000;
    let mut resolver = SpentOutputResolver::new(0).with_max_run_bytes(run_size);
    let funded = store.resolve_spent_outputs(
        &mut resolver,
        chain_range(BlockHeight::new(1), BlockHeight::new(2)),
    )?;
    store
        .commit_spent_outputs(&funded)?
        .ok_or("the funding run recorded nothing")?;
    let mut resolver = SpentOutputResolver::new(0).with_max_run_bytes(run_size);
    let run = store.resolve_spent_outputs(&mut resolver, chain_range(BlockHeight::new(3), tip))?;
    assert_eq!(
        run.blocks()
            .map(|(first, last)| (first.height.value(), last.height.value())),
        Some((3, 3))
    );
    assert!(run.row_bytes() > usize::try_from(LONG_SCRIPT_OUTPUTS)? * LONG_SCRIPT_BYTES);
    assert_eq!(
        run.resolution_counts().from_canonical,
        u64::from(LONG_SCRIPT_OUTPUTS)
    );
    store
        .commit_spent_outputs(&run)?
        .ok_or("the long-script run recorded nothing")?;
    let recorded = store.record_spent_outputs_through_visible_tip(&mut resolver)?;
    assert_eq!(recorded, Some(tip));
    let record = store
        .block_spent_outputs_at_heights(&[BlockHeight::new(3)])?
        .pop()
        .flatten()
        .ok_or("the spending block has no record")?;
    assert_eq!(
        record.spent_outputs.len(),
        usize::try_from(LONG_SCRIPT_OUTPUTS)?
    );
    assert!(record.spent_outputs.iter().all(|spent| {
        spent.lock.script_pub_key() == Some(long_script.as_slice())
            && spent.created_height == BlockHeight::new(2)
    }));
    Ok(())
}
