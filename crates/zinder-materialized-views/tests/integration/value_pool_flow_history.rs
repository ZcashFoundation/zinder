use std::{collections::HashMap, error::Error, sync::Arc};
use zinder_core::Network;

use rust_rocksdb::WriteBatch;
use tempfile::tempdir;
use zinder_core::{
    BlockHash, BlockHeight, LockTime, PrivacyShape, TransactionComponentCounts,
    TransactionFactsArtifact, TransactionFeeError, TransactionId,
    TransactionIntrinsicValueBalances, TransactionLocation, TransactionPublicFacts,
    TransactionVersion, TransparentInputFact, TransparentLockHash, TransparentOutPoint,
    TransparentOutputFact, TransparentSpendFact,
};
use zinder_materialized_views::{
    BlockCommitContext, BlockCommitInput, BlockKeyedConsumer, MaterializedViewConsumerCtx,
    MaterializedViewRead, MaterializedViewStore, MaterializedViewStoreOptions,
    TransactionIntrinsicValueBalanceFacts, TransparentSpendFacts,
    VALUE_POOL_FLOW_HISTORY_COLUMN_FAMILY, VALUE_POOL_FLOW_HISTORY_CONSUMER_NAME,
    VALUE_POOL_FLOW_HISTORY_INDEX_COLUMN_FAMILY, VALUE_POOL_FLOW_HISTORY_SCHEMA,
    ValuePoolFlowBackfillCoverage, ValuePoolFlowDirection, ValuePoolFlowEvent,
    ValuePoolFlowHistoryConsumer, ValuePoolFlowHistoryConsumerError, ValuePoolFlowPool,
    ValuePoolFlowTailCoverage,
};
use zinder_store::RocksDbResourceBudget;

type TestResult<T = ()> = Result<T, Box<dyn Error + Send + Sync>>;

/// One transaction's value flow.
#[derive(Clone)]
struct Flow {
    version: TransactionVersion,
    balances: TransactionIntrinsicValueBalances,
    /// Values of the outputs the transaction's transparent inputs spend.
    input_values_zat: Vec<u64>,
    output_values_zat: Vec<u64>,
    stated_fee_zat: Option<u64>,
    zip233_amount_zat: Option<u64>,
}

impl Flow {
    /// A version 5 flow with an explicit transparent side.
    fn v5(
        balances: TransactionIntrinsicValueBalances,
        input_values_zat: &[u64],
        output_values_zat: &[u64],
    ) -> Self {
        Self {
            version: TransactionVersion::V5,
            balances,
            input_values_zat: input_values_zat.to_vec(),
            output_values_zat: output_values_zat.to_vec(),
            stated_fee_zat: None,
            zip233_amount_zat: None,
        }
    }

    /// A version 5 flow paying no fee: a shielding flow spends one input that
    /// funds it, and a deshielding flow pays its withdrawal to one output.
    fn feeless(balances: TransactionIntrinsicValueBalances) -> Self {
        let shielded_net = balances.sprout_zat
            + balances.sapling_zat
            + balances.orchard_zat
            + balances.ironwood_zat;
        let amount = shielded_net.unsigned_abs();
        match shielded_net {
            ..0 => Self::v5(balances, &[amount], &[]),
            0 => Self::v5(balances, &[1], &[1]),
            1.. => Self::v5(balances, &[], &[amount]),
        }
    }

    /// A version 7 flow, which states its fee and any ZIP 233 NSM removal.
    fn v7(
        balances: TransactionIntrinsicValueBalances,
        input_values_zat: &[u64],
        output_values_zat: &[u64],
        stated_fee_zat: u64,
        zip233_amount_zat: u64,
    ) -> Self {
        Self {
            version: TransactionVersion::V7,
            stated_fee_zat: Some(stated_fee_zat),
            zip233_amount_zat: Some(zip233_amount_zat),
            ..Self::v5(balances, input_values_zat, output_values_zat)
        }
    }

    const fn with_version(mut self, version: TransactionVersion) -> Self {
        self.version = version;
        self
    }
}

/// Whether the block carries the outputs its transactions spend.
#[derive(Clone, Copy)]
enum Spends {
    Resolved,
    Offline,
}

fn transaction(
    height: BlockHeight,
    block_hash: BlockHash,
    index: u32,
    flow: &Flow,
) -> TransactionFactsArtifact {
    let mut id = [0_u8; 32];
    id[..4].copy_from_slice(&height.value().to_be_bytes());
    id[4..8].copy_from_slice(&index.to_be_bytes());
    let transaction_id = TransactionId::from_bytes(id);
    let mut funding_id = id;
    funding_id[31] = 0xF0;
    let mut transaction = TransactionFactsArtifact::new(
        TransactionLocation::new(transaction_id, height, block_hash, index),
        TransactionPublicFacts {
            transaction_id,
            auth_digest: None,
            wtxid: None,
            version: flow.version,
            consensus_branch_id: None,
            lock_time: LockTime::Unlocked,
            expiry_height: None,
            size_bytes: 0,
            counts: TransactionComponentCounts {
                transparent_input_count: u32::try_from(flow.input_values_zat.len())
                    .unwrap_or(u32::MAX),
                transparent_output_count: u32::try_from(flow.output_values_zat.len())
                    .unwrap_or(u32::MAX),
                sapling_spend_count: 1,
                ..TransactionComponentCounts::EMPTY
            },
            privacy_shape: PrivacyShape::Deshielding,
            is_coinbase: false,
            orchard_value_balance_zat: None,
            orchard_anchor: None,
            ironwood_value_balance_zat: None,
            unsupported_sections: Vec::new(),
            explicit_fee_zat: flow.stated_fee_zat,
            zip233_amount_zat: flow.zip233_amount_zat,
        },
    );
    transaction.transparent_inputs = (0_u32..)
        .zip(&flow.input_values_zat)
        .map(|(input_index, _)| {
            TransparentInputFact::new(
                input_index,
                TransparentOutPoint::new(TransactionId::from_bytes(funding_id), input_index),
            )
        })
        .collect();
    transaction.transparent_outputs = (0_u32..)
        .zip(&flow.output_values_zat)
        .map(|(output_index, value_zat)| {
            TransparentOutputFact::script(output_index, *value_zat, [0x51])
        })
        .collect();
    transaction
}

fn spend_facts(
    transaction: &TransactionFactsArtifact,
    flow: &Flow,
) -> impl Iterator<Item = (TransparentOutPoint, TransparentSpendFact)> {
    let location = transaction.location;
    transaction
        .transparent_inputs
        .iter()
        .zip(&flow.input_values_zat)
        .map(move |(input, value_zat)| {
            let spend = TransparentSpendFact::new(
                input.spent_outpoint,
                input.input_index,
                location.transaction_id,
                location.tx_index_in_block,
                location.block_height,
                location.block_hash,
                *value_zat,
                TransparentLockHash::of_script_pub_key(&[0x51]),
                BlockHeight::new(1),
                BlockHash::from_bytes([1; 32]),
            );
            (input.spent_outpoint, spend)
        })
        .collect::<Vec<_>>()
        .into_iter()
}

fn flow_block(height: u32, time: i64, flows: &[Flow], spends: Spends) -> BlockCommitContext {
    let height = BlockHeight::new(height);
    let block_hash = BlockHash::from_bytes([height.value().to_be_bytes()[3]; 32]);
    let transactions: Vec<_> = (0_u32..)
        .zip(flows)
        .map(|(index, flow)| transaction(height, block_hash, index, flow))
        .collect();
    let intrinsic_balances = transactions
        .iter()
        .zip(flows)
        .map(|(transaction, flow)| (transaction.location.transaction_id, flow.balances))
        .collect();
    let spend_facts = match spends {
        Spends::Resolved => TransparentSpendFacts::from_map(Arc::new(
            transactions
                .iter()
                .zip(flows)
                .flat_map(|(transaction, flow)| spend_facts(transaction, flow))
                .collect(),
        )),
        Spends::Offline => TransparentSpendFacts::Offline,
    };
    BlockCommitContext::new(
        BlockCommitInput {
            network: zinder_core::Network::ZcashRegtest,
            activations: std::sync::Arc::new(zinder_core::NetworkUpgradeActivations::empty(
                zinder_core::Network::ZcashRegtest,
            )),
            height,
            block_hash,
            previous_block_hash: BlockHash::from_bytes([0; 32]),
            block_time_unix_seconds: time,
            block_size_bytes: 0,
            transactions,
            final_note_commitment_roots: None,
        },
        spend_facts,
    )
    .with_transaction_intrinsic_value_balances(
        TransactionIntrinsicValueBalanceFacts::from_map(Arc::new(intrinsic_balances)),
    )
}

fn block(
    height: u32,
    time: i64,
    balances: &[TransactionIntrinsicValueBalances],
) -> BlockCommitContext {
    let flows: Vec<_> = balances.iter().copied().map(Flow::feeless).collect();
    flow_block(height, time, &flows, Spends::Resolved)
}

fn open_store() -> TestResult<(tempfile::TempDir, MaterializedViewStore)> {
    let tempdir = tempdir()?;
    let store = MaterializedViewStore::open(
        tempdir.path(),
        MaterializedViewStoreOptions {
            network: Network::ZcashRegtest,
            sync_writes: false,
            consumers: &[VALUE_POOL_FLOW_HISTORY_SCHEMA],
            rocksdb_resource_budget: RocksDbResourceBudget::for_local_tests(),
            reorg_policy: None,
        },
    )?;
    Ok((tempdir, store))
}

fn apply(store: &MaterializedViewStore, blocks: &[BlockCommitContext]) -> TestResult {
    let mut consumer = ValuePoolFlowHistoryConsumer::new();
    let mut batch = WriteBatch::default();
    let mut ctx = MaterializedViewConsumerCtx {
        store,
        batch: &mut batch,
    };
    consumer.begin_batch(&mut ctx)?;
    for block in blocks {
        consumer.apply_block(block, &mut ctx)?;
    }
    consumer.finish_batch(&mut ctx)?;
    store.write_batch(&batch)?;
    Ok(())
}

fn revert(store: &MaterializedViewStore, heights: &[BlockHeight]) -> TestResult {
    let mut consumer = ValuePoolFlowHistoryConsumer::new();
    let mut batch = WriteBatch::default();
    let mut ctx = MaterializedViewConsumerCtx {
        store,
        batch: &mut batch,
    };
    consumer.begin_batch(&mut ctx)?;
    for height in heights {
        consumer.revert_block(*height, &mut ctx)?;
    }
    consumer.finish_batch(&mut ctx)?;
    store.write_batch(&batch)?;
    Ok(())
}

fn events(store: &MaterializedViewStore) -> TestResult<Vec<ValuePoolFlowEvent>> {
    let mut events = Vec::new();
    store.visit_consumer_rows(VALUE_POOL_FLOW_HISTORY_COLUMN_FAMILY, |key, payload| {
        let event = ValuePoolFlowHistoryConsumer::decode_event(key, payload)
            .map_err(|error| error.to_string())?;
        events.push(event);
        Ok(())
    })?;
    Ok(events)
}

#[test]
fn apply_keeps_one_event_per_qualifying_transaction_in_newest_first_order() -> TestResult {
    let (_tempdir, store) = open_store()?;
    let first_block = flow_block(
        10,
        100,
        &[
            Flow::feeless(TransactionIntrinsicValueBalances::new(0, 8, 0, 0)),
            Flow::feeless(TransactionIntrinsicValueBalances::new(0, -11, 3, 0)),
            Flow::feeless(TransactionIntrinsicValueBalances::new(0, 5, -5, 0)),
            // A fully shielded transaction never crosses the transparent boundary.
            Flow::v5(
                TransactionIntrinsicValueBalances::new(0, 17, 0, 0),
                &[],
                &[],
            ),
        ],
        Spends::Resolved,
    );
    apply(
        &store,
        &[
            first_block,
            block(
                11,
                101,
                &[TransactionIntrinsicValueBalances::new(0, 0, -13, 0)],
            ),
        ],
    )?;

    let events = events(&store)?;
    assert_eq!(events.len(), 3);
    assert_eq!(events[0].block_height, BlockHeight::new(11));
    assert_eq!(events[1].transaction_index_in_block, 1);
    assert_eq!(events[2].transaction_index_in_block, 0);
    assert_eq!(events[0].direction()?, ValuePoolFlowDirection::Shield);
    assert_eq!(events[0].amount_zat()?, 13);
    assert_eq!(events[0].pool(), ValuePoolFlowPool::Orchard);
    assert_eq!(events[1].pool(), ValuePoolFlowPool::Mixed);
    assert_eq!(events[1].amount_zat()?, 8);
    assert_eq!(
        store.consumer_row_count(VALUE_POOL_FLOW_HISTORY_INDEX_COLUMN_FAMILY)?,
        2
    );
    Ok(())
}

#[test]
fn apply_excludes_shielded_coinbase_issuance_from_boundary_flows() -> TestResult {
    let (_tempdir, store) = open_store()?;
    let mut block = block(
        10,
        100,
        &[
            TransactionIntrinsicValueBalances::new(0, 0, 0, -125_000_000),
            TransactionIntrinsicValueBalances::new(0, 0, -125_000_000, 0),
        ],
    );
    block.transactions[0].public_facts.is_coinbase = true;

    apply(&store, &[block])?;

    let events = events(&store)?;
    assert_eq!(events.len(), 1);
    assert_eq!(events[0].transaction_index_in_block, 1);
    assert!(!events[0].is_coinbase());
    Ok(())
}

#[test]
fn bounded_read_helpers_preserve_newest_first_paging_and_half_open_time_ranges() -> TestResult {
    let (_tempdir, store) = open_store()?;
    apply(
        &store,
        &[
            block(
                10,
                100,
                &[
                    TransactionIntrinsicValueBalances::new(0, -5, 0, 0),
                    TransactionIntrinsicValueBalances::new(0, 7, 0, 0),
                ],
            ),
            block(
                11,
                200,
                &[TransactionIntrinsicValueBalances::new(0, 0, -9, 0)],
            ),
        ],
    )?;

    let first_page = ValuePoolFlowHistoryConsumer::read_page_after(&store, None, 1)?;
    assert_eq!(first_page.len(), 1);
    assert_eq!(first_page[0].event.block_height, BlockHeight::new(11));
    let second_page = ValuePoolFlowHistoryConsumer::read_page_after(
        &store,
        Some(first_page[0].continuation_key()),
        8,
    )?;
    assert_eq!(second_page.len(), 2);
    assert!(
        second_page
            .iter()
            .all(|row| row.event.block_time_unix_seconds == 100)
    );

    let middle = ValuePoolFlowHistoryConsumer::events_in_time_range(&store, 100, 200, 8)?;
    assert_eq!(middle.len(), 2);
    assert!(
        middle
            .iter()
            .all(|event| event.block_time_unix_seconds == 100)
    );

    let mut visited = Vec::new();
    ValuePoolFlowHistoryConsumer::visit_events_in_time_range(&store, 100, 200, |event| {
        visited.push(event);
        Ok(())
    })?;
    assert_eq!(visited, middle);
    Ok(())
}

#[test]
fn time_range_visitor_rejects_malformed_rows() -> TestResult {
    let (_tempdir, store) = open_store()?;
    apply(
        &store,
        &[block(
            10,
            100,
            &[TransactionIntrinsicValueBalances::new(0, -5, 0, 0)],
        )],
    )?;
    let mut event_key = None;
    store.visit_consumer_rows(VALUE_POOL_FLOW_HISTORY_COLUMN_FAMILY, |key, _payload| {
        event_key = Some(key.to_vec());
        Ok(())
    })?;
    store.put_consumer(
        VALUE_POOL_FLOW_HISTORY_COLUMN_FAMILY,
        &event_key.ok_or("seeded value-pool flow event missing")?,
        b"malformed",
    )?;

    assert!(
        ValuePoolFlowHistoryConsumer::visit_events_in_time_range(&store, 100, 101, |_event| Ok(()))
            .is_err()
    );
    Ok(())
}

#[test]
fn reorg_replacement_removes_displaced_events_before_writing_replacement_events() -> TestResult {
    let (_tempdir, store) = open_store()?;
    apply(
        &store,
        &[block(
            10,
            100,
            &[TransactionIntrinsicValueBalances::new(0, -5, 0, 0)],
        )],
    )?;
    let replacement = block(
        10,
        102,
        &[TransactionIntrinsicValueBalances::new(0, 0, 7, 0)],
    );
    let mut consumer = ValuePoolFlowHistoryConsumer::new();
    let mut batch = WriteBatch::default();
    let mut ctx = MaterializedViewConsumerCtx {
        store: &store,
        batch: &mut batch,
    };
    consumer.begin_batch(&mut ctx)?;
    consumer.revert_block(BlockHeight::new(10), &mut ctx)?;
    consumer.apply_block(&replacement, &mut ctx)?;
    consumer.finish_batch(&mut ctx)?;
    store.write_batch(&batch)?;

    let replacement_events = events(&store)?;
    assert_eq!(replacement_events.len(), 1);
    assert_eq!(replacement_events[0].block_time_unix_seconds, 102);
    assert_eq!(replacement_events[0].pool(), ValuePoolFlowPool::Orchard);
    assert_eq!(replacement_events[0].amount_zat()?, 7);
    Ok(())
}

#[test]
fn revert_deletes_only_events_written_for_the_reverted_height() -> TestResult {
    let (_tempdir, store) = open_store()?;
    apply(
        &store,
        &[
            block(
                10,
                100,
                &[TransactionIntrinsicValueBalances::new(0, -5, 0, 0)],
            ),
            block(
                11,
                101,
                &[TransactionIntrinsicValueBalances::new(0, 0, 7, 0)],
            ),
        ],
    )?;

    revert(&store, &[BlockHeight::new(11)])?;

    let remaining = events(&store)?;
    assert_eq!(remaining.len(), 1);
    assert_eq!(remaining[0].block_height, BlockHeight::new(10));
    assert_eq!(
        store.consumer_row_count(VALUE_POOL_FLOW_HISTORY_INDEX_COLUMN_FAMILY)?,
        1
    );
    Ok(())
}

#[test]
fn missing_intrinsic_balance_fails_before_any_rows_are_written() -> TestResult {
    let (_tempdir, store) = open_store()?;
    let mut block = block(
        10,
        100,
        &[TransactionIntrinsicValueBalances::new(0, -5, 0, 0)],
    );
    block = block.with_transaction_intrinsic_value_balances(
        TransactionIntrinsicValueBalanceFacts::from_map(Arc::new(HashMap::new())),
    );
    let mut consumer = ValuePoolFlowHistoryConsumer::new();
    let mut batch = WriteBatch::default();
    let mut ctx = MaterializedViewConsumerCtx {
        store: &store,
        batch: &mut batch,
    };

    assert!(consumer.apply_block(&block, &mut ctx).is_err());
    store.write_batch(&batch)?;
    assert_eq!(
        store.consumer_row_count(VALUE_POOL_FLOW_HISTORY_COLUMN_FAMILY)?,
        0
    );
    assert_eq!(
        store.consumer_row_count(VALUE_POOL_FLOW_HISTORY_INDEX_COLUMN_FAMILY)?,
        0
    );
    Ok(())
}

#[test]
fn lifecycle_persists_coverage_without_advancing_cursor_and_rewinds_tail() -> TestResult {
    let (tempdir, store) = open_store()?;
    store.put_chain_event_cursor(VALUE_POOL_FLOW_HISTORY_CONSUMER_NAME, b"inherited")?;
    assert!(
        ValuePoolFlowHistoryConsumer::widen_tail_boundary_for_startup(
            &store,
            BlockHeight::new(10),
        )?
    );
    let tail_block = block(
        10,
        100,
        &[TransactionIntrinsicValueBalances::new(0, -5, 0, 0)],
    );
    ValuePoolFlowHistoryConsumer::new().write_tail_seed_batch(&store, &[tail_block])?;
    assert_eq!(
        ValuePoolFlowHistoryConsumer::tail_coverage(&store)?,
        Some(ValuePoolFlowTailCoverage {
            boundary_height: BlockHeight::new(10),
            complete_through_height: Some(BlockHeight::new(10)),
            complete_through_time_unix_seconds: Some(100),
        })
    );
    assert_eq!(
        store.get_chain_event_cursor(VALUE_POOL_FLOW_HISTORY_CONSUMER_NAME)?,
        Some(b"inherited".to_vec())
    );

    let historical_block = block(1, 10, &[TransactionIntrinsicValueBalances::new(0, 0, 7, 0)]);
    let historical_coverage =
        ValuePoolFlowBackfillCoverage::new(BlockHeight::new(1), BlockHeight::new(1), 10, 10);
    ValuePoolFlowHistoryConsumer::new().write_backfill_batch(
        &store,
        &[historical_block],
        historical_coverage,
    )?;
    drop(store);

    let store = MaterializedViewStore::open(
        tempdir.path(),
        MaterializedViewStoreOptions {
            network: Network::ZcashRegtest,
            sync_writes: false,
            consumers: &[VALUE_POOL_FLOW_HISTORY_SCHEMA],
            rocksdb_resource_budget: RocksDbResourceBudget::for_local_tests(),
            reorg_policy: None,
        },
    )?;
    assert_eq!(
        ValuePoolFlowHistoryConsumer::backfill_coverage(&store)?,
        Some(historical_coverage)
    );
    revert(&store, &[BlockHeight::new(10)])?;
    assert_eq!(
        ValuePoolFlowHistoryConsumer::tail_coverage(&store)?,
        Some(ValuePoolFlowTailCoverage::from_boundary(BlockHeight::new(
            10
        )))
    );
    assert_eq!(
        ValuePoolFlowHistoryConsumer::backfill_coverage(&store)?,
        Some(historical_coverage)
    );
    Ok(())
}

#[test]
fn fresh_replay_initializes_and_advances_live_tail_coverage() -> TestResult {
    let (_tempdir, store) = open_store()?;
    apply(
        &store,
        &[
            block(
                10,
                100,
                &[TransactionIntrinsicValueBalances::new(0, -5, 0, 0)],
            ),
            block(
                11,
                101,
                &[TransactionIntrinsicValueBalances::new(0, 0, 7, 0)],
            ),
        ],
    )?;

    assert_eq!(
        ValuePoolFlowHistoryConsumer::tail_coverage(&store)?,
        Some(ValuePoolFlowTailCoverage {
            boundary_height: BlockHeight::new(10),
            complete_through_height: Some(BlockHeight::new(11)),
            complete_through_time_unix_seconds: Some(101),
        })
    );
    Ok(())
}

#[test]
fn deshield_without_transparent_inputs_reports_the_output_value_after_the_fee() -> TestResult {
    // 30,000,000 leaves Sapling: 25,000 pays the fee and 29,975,000 reaches the
    // transparent output. No input needs a resolved value.
    for version in [TransactionVersion::V4, TransactionVersion::V5] {
        let (_tempdir, store) = open_store()?;
        let flow = Flow::v5(
            TransactionIntrinsicValueBalances::new(0, 30_000_000, 0, 0),
            &[],
            &[29_975_000],
        )
        .with_version(version);
        apply(&store, &[flow_block(10, 100, &[flow], Spends::Offline)])?;

        let events = events(&store)?;
        assert_eq!(events.len(), 1);
        assert_eq!(events[0].direction()?, ValuePoolFlowDirection::Deshield);
        assert_eq!(events[0].amount_zat()?, 29_975_000);
        assert_eq!(events[0].transparent_credit_zat, 29_975_000);
        assert_eq!(events[0].pool(), ValuePoolFlowPool::Sapling);
    }
    Ok(())
}

#[test]
fn flows_with_transparent_inputs_use_the_values_those_inputs_spend() -> TestResult {
    for version in [TransactionVersion::V4, TransactionVersion::V5] {
        let (_tempdir, store) = open_store()?;
        let flows = [
            // 1,000,000 in and 500,000 from Sapling fund 1,490,000 out and a
            // 10,000 fee, so 490,000 reaches the transparent pool.
            Flow::v5(
                TransactionIntrinsicValueBalances::new(0, 500_000, 0, 0),
                &[1_000_000],
                &[1_490_000],
            ),
            // 900,000 of a 1,000,000 input enters Sapling; 90,000 returns as
            // change and 10,000 pays the fee.
            Flow::v5(
                TransactionIntrinsicValueBalances::new(0, -900_000, 0, 0),
                &[1_000_000],
                &[90_000],
            ),
            // The 10,000 drawn from Sapling only pays the fee.
            Flow::v5(
                TransactionIntrinsicValueBalances::new(0, 10_000, 0, 0),
                &[5_000],
                &[5_000],
            ),
        ];
        let flows = flows.map(|flow| flow.with_version(version));
        apply(&store, &[flow_block(10, 100, &flows, Spends::Resolved)])?;

        let events = events(&store)?;
        assert_eq!(events.len(), 2);
        assert_eq!(events[0].transaction_index_in_block, 1);
        assert_eq!(events[0].direction()?, ValuePoolFlowDirection::Shield);
        assert_eq!(events[0].amount_zat()?, 900_000);
        assert_eq!(events[0].transparent_credit_zat, -910_000);
        assert_eq!(events[1].transaction_index_in_block, 0);
        assert_eq!(events[1].direction()?, ValuePoolFlowDirection::Deshield);
        assert_eq!(events[1].amount_zat()?, 490_000);
    }
    Ok(())
}

/// Applies `flow` at height 10 and checks that it fails with an error
/// `expected` accepts before writing any row.
fn assert_flow_fails_before_writing(
    flow: Flow,
    spends: Spends,
    expected: impl Fn(&ValuePoolFlowHistoryConsumerError) -> bool,
) -> TestResult {
    let (_tempdir, store) = open_store()?;
    let block = flow_block(10, 100, &[flow], spends);
    let mut consumer = ValuePoolFlowHistoryConsumer::new();
    let mut batch = WriteBatch::default();
    let mut ctx = MaterializedViewConsumerCtx {
        store: &store,
        batch: &mut batch,
    };

    let error = consumer
        .apply_block(&block, &mut ctx)
        .err()
        .ok_or("the flow must fail the block")?;
    assert!(
        error
            .downcast_ref::<ValuePoolFlowHistoryConsumerError>()
            .is_some_and(expected),
        "{error}"
    );
    store.write_batch(&batch)?;
    assert_eq!(
        store.consumer_row_count(VALUE_POOL_FLOW_HISTORY_COLUMN_FAMILY)?,
        0
    );
    Ok(())
}

#[test]
fn unresolved_input_value_fails_an_earlier_version_flow_before_any_rows_are_written() -> TestResult
{
    let flow = Flow::v5(
        TransactionIntrinsicValueBalances::new(0, 500_000, 0, 0),
        &[1_000_000],
        &[1_490_000],
    );
    assert_flow_fails_before_writing(flow, Spends::Offline, |error| {
        matches!(
            error,
            ValuePoolFlowHistoryConsumerError::UnknownFee { height: 10, .. }
        )
    })
}

#[test]
fn a_negative_fee_fails_the_flow_before_any_rows_are_written() -> TestResult {
    // The outputs exceed the 1,000,000 spent and the 500,000 withdrawn.
    let flow = Flow::v5(
        TransactionIntrinsicValueBalances::new(0, 500_000, 0, 0),
        &[1_000_000],
        &[2_000_000],
    );
    assert_flow_fails_before_writing(flow, Spends::Resolved, |error| {
        matches!(
            error,
            ValuePoolFlowHistoryConsumerError::InvalidFee {
                height: 10,
                source: TransactionFeeError::NegativeFee { .. },
                ..
            }
        )
    })
}

#[test]
fn version_7_deshield_amount_excludes_the_stated_fee_and_nsm_removal() -> TestResult {
    let (_tempdir, store) = open_store()?;
    let flows = [
        // 80,000 from Ironwood: 79,200 out, 800 to the NSM, no fee.
        Flow::v7(
            TransactionIntrinsicValueBalances::new(0, 0, 0, 80_000),
            &[],
            &[79_200],
            0,
            800,
        ),
        // 80,000 from Sapling and Ironwood: 78,200 out, 800 to the NSM, and a
        // 1,000 fee.
        Flow::v7(
            TransactionIntrinsicValueBalances::new(0, 30_000, 0, 50_000),
            &[],
            &[78_200],
            1_000,
            800,
        ),
        // The NSM removal absorbs the whole withdrawal.
        Flow::v7(
            TransactionIntrinsicValueBalances::new(0, 0, 0, 800),
            &[1_000],
            &[1_000],
            0,
            800,
        ),
        // 100,000 enters Ironwood from a transparent input that also funds the
        // fee and the NSM removal.
        Flow::v7(
            TransactionIntrinsicValueBalances::new(0, 0, 0, -100_000),
            &[101_800],
            &[],
            1_000,
            800,
        ),
        // A transparent input does not need its value: 80,000 from Ironwood
        // and the 50,000 input fund 128,200 out, the NSM removal, and the fee.
        Flow::v7(
            TransactionIntrinsicValueBalances::new(0, 0, 0, 80_000),
            &[50_000],
            &[128_200],
            1_000,
            800,
        ),
    ];

    apply(
        &store,
        &[flow_block(133, 1_700_000_133, &flows, Spends::Offline)],
    )?;

    let stored = events(&store)?;
    let summary = stored
        .iter()
        .map(|event| {
            Ok((
                event.transaction_index_in_block,
                event.direction()?,
                event.amount_zat()?,
                event.transparent_credit_zat,
            ))
        })
        .collect::<Result<Vec<_>, ValuePoolFlowHistoryConsumerError>>()?;
    assert_eq!(
        summary,
        [
            (4, ValuePoolFlowDirection::Deshield, 78_200, 78_200),
            (3, ValuePoolFlowDirection::Shield, 100_000, -101_800),
            (1, ValuePoolFlowDirection::Deshield, 78_200, 78_200),
            (0, ValuePoolFlowDirection::Deshield, 79_200, 79_200),
        ]
    );
    assert_eq!(stored[2].pool(), ValuePoolFlowPool::Mixed);
    Ok(())
}
