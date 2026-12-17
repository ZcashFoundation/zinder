//! Hydration over the Zakura NU8 Regtest fixture chain, which mines version 7
//! coinbases, post-quantum coins, and post-quantum spends.

use std::collections::HashMap;
use std::error::Error;
use std::sync::Arc;

use tempfile::TempDir;
use zinder_materialized_views::{
    MaterializedViewConsumerSchema, MaterializedViewStore, MaterializedViewStoreOptions,
    TRANSACTION_FEES_SCHEMA, TRANSACTION_HISTORY_SCHEMA, TRANSPARENT_ADDRESS_RANKING_SCHEMA,
    TRANSPARENT_OUTPOINT_SPEND_SCHEMA, TransactionFeesConsumer, TransactionHistoryConsumer,
    TransparentAddressRankingConsumer, TransparentOutpointSpendConsumer,
};
use zinder_proto::v1::explorer::PrevoutResolutionStatus;
use zinder_source::parse_transparent_receiver;
use zinder_store::{CanonicalStoreError, RocksDbResourceBudget};

use zinder_core::{
    ActionCountingRule, BlockHeight, BlockHeightRange, Network, NetworkUpgradeActivation,
    NetworkUpgradeActivations, TransactionId, TransparentOutPoint, TransparentSpendFact,
    ZIP317_REVISION_3_UPGRADE_NAME, zip317_conventional_fee_zat,
};
use zinder_materializer::{CanonicalBlockContextReader, MaterializerError};
use zinder_source::decode::decode_block;
use zinder_testkit::{NU8_ACTIVATION_HEIGHT, Nu8ChainState, Nu8RegtestChain, Nu8TransactionOracle};

use super::CanonicalHarness;

/// Block whose second transaction pays a post-quantum coin at output 1 and a
/// script output at output 0.
const FUNDING_HEIGHT: BlockHeight = BlockHeight::new(111);
/// Block whose second transaction spends the post-quantum coin.
const POST_QUANTUM_SPEND_HEIGHT: BlockHeight = BlockHeight::new(112);
/// Block whose second transaction is a version 5 script spend.
const SCRIPT_SPEND_HEIGHT: BlockHeight = BlockHeight::new(113);

fn funding_transaction(chain: &Nu8RegtestChain) -> Result<TransactionId, Box<dyn Error>> {
    Ok(chain
        .oracles(FUNDING_HEIGHT)
        .get(1)
        .ok_or("block 111 has no spend")?
        .transaction_id)
}

/// Reads `range` with spends from the canonical spent-output record, so the
/// hash of every producing block below the range comes from a header read.
fn hydrate(
    harness: &CanonicalHarness,
    chain: &Nu8RegtestChain,
    range: BlockHeightRange,
) -> Result<
    std::collections::HashMap<
        BlockHeight,
        std::sync::Arc<zinder_materialized_views::BlockCommitContext>,
    >,
    MaterializerError,
> {
    CanonicalBlockContextReader::new(harness.secondary(), chain.activations())
        .read_block_commit_contexts(range)
}

#[tokio::test]
async fn every_nu8_block_hydrates_alone_and_within_the_whole_chain() -> Result<(), Box<dyn Error>> {
    let chain = Nu8RegtestChain::load()?;
    let harness =
        CanonicalHarness::publish_chain(chain.source_blocks().clone(), chain.activations()).await?;
    let tip = chain.tip()?.height;
    let whole = hydrate(
        &harness,
        &chain,
        BlockHeightRange::inclusive(BlockHeight::new(1), tip),
    )?;
    // One spend map serves every block of a hydrated range.
    let whole_spends = whole
        .get(&tip)
        .and_then(|context| context.transparent_spends())
        .ok_or("the range must carry hydrated spends")?;

    for height in NU8_ACTIVATION_HEIGHT.value()..=tip.value() {
        let height = BlockHeight::new(height);
        let alone = hydrate(
            &harness,
            &chain,
            BlockHeightRange::inclusive(height, height),
        )?;
        let context = alone.get(&height).ok_or("the block must hydrate")?;
        let block_spends = context
            .transparent_spends()
            .ok_or("the block must carry hydrated spends")?;
        for outpoint in chain.oracles(height).iter().flat_map(|oracle| {
            oracle
                .script_inputs
                .iter()
                .chain(&oracle.post_quantum_inputs)
        }) {
            let spend = block_spends
                .get(outpoint)
                .ok_or("a block hydrated alone must resolve every input it spends")?;
            assert_eq!(whole_spends.get(outpoint), Some(spend));
        }
        assert_eq!(context.transactions.len(), chain.oracles(height).len());
        for (transaction, oracle) in context.transactions.iter().zip(chain.oracles(height)) {
            assert_eq!(
                transaction.public_facts.transaction_id,
                oracle.transaction_id
            );
            assert_eq!(
                transaction.public_facts.explicit_fee_zat,
                oracle.explicit_fee_zat
            );
        }
    }
    assert_post_quantum_inputs_resolve(&chain, &whole_spends)?;
    Ok(())
}

/// Every transaction of the fixture chain, as the node recorded it.
fn every_oracle(
    chain: &Nu8RegtestChain,
) -> Result<impl Iterator<Item = &Nu8TransactionOracle> + Clone, Box<dyn Error>> {
    let tip = chain.tip()?.height.value();
    Ok((1..=tip).flat_map(|height| chain.oracles(BlockHeight::new(height))))
}

/// The value of every post-quantum coin the fixture chain creates.
fn post_quantum_coin_values(
    chain: &Nu8RegtestChain,
) -> Result<HashMap<TransparentOutPoint, u64>, Box<dyn Error>> {
    Ok(every_oracle(chain)?
        .flat_map(|oracle| {
            oracle.post_quantum_outputs.iter().map(|output| {
                (
                    TransparentOutPoint::new(oracle.transaction_id, output.output_index),
                    output.value_zat,
                )
            })
        })
        .collect())
}

/// Every post-quantum input resolves to the value of the post-quantum coin it
/// names, as the node recorded it.
fn assert_post_quantum_inputs_resolve(
    chain: &Nu8RegtestChain,
    spends: &HashMap<TransparentOutPoint, TransparentSpendFact>,
) -> Result<(), Box<dyn Error>> {
    let coin_values = post_quantum_coin_values(chain)?;
    let mut resolved = 0;
    for oracle in every_oracle(chain)? {
        for outpoint in &oracle.post_quantum_inputs {
            let spend = spends
                .get(outpoint)
                .ok_or("every post-quantum input must resolve")?;
            assert_eq!(Some(&spend.spent_value_zat), coin_values.get(outpoint));
            assert_eq!(spend.spending_transaction_id, oracle.transaction_id);
            resolved += 1;
        }
    }
    assert_ne!(resolved, 0, "the fixture spends post-quantum coins");
    Ok(())
}

/// Recording refuses `forged`, whose block at `spend_height` spends
/// `outpoint` with the wrong kind of input, so no block from height 1 through
/// the spend hydrates.
async fn assert_forged_spend_is_never_recorded(
    forged: &Nu8RegtestChain,
    spend_height: BlockHeight,
    outpoint: TransparentOutPoint,
    reason_fragment: &str,
) -> Result<(), Box<dyn Error>> {
    let mut harness = CanonicalHarness::publish_chain_unrecorded(
        forged.source_blocks().clone(),
        forged.activations(),
    )
    .await?;

    let refusal = harness
        .record_spent_outputs()
        .err()
        .ok_or("recording must refuse the forged spend")?;
    assert!(
        matches!(
            refusal.downcast_ref::<CanonicalStoreError>(),
            Some(CanonicalStoreError::SpentOutputUnresolved { outpoint: refused, reason })
                if *refused == outpoint && reason.contains(reason_fragment)
        ),
        "{refusal:?}"
    );
    assert_eq!(harness.secondary().spent_outputs_recorded_through()?, None);
    for first_height in [spend_height, BlockHeight::new(1)] {
        let range = BlockHeightRange::inclusive(first_height, spend_height);
        let error = hydrate(&harness, forged, range)
            .err()
            .ok_or("hydration must refuse an unrecorded block")?;
        assert!(
            matches!(
                &error,
                MaterializerError::CanonicalStore(CanonicalStoreError::SpentOutputsNotRecorded {
                    height
                }) if *height == first_height
            ),
            "{error:?}"
        );
    }
    Ok(())
}

#[tokio::test]
async fn a_post_quantum_input_naming_a_script_output_is_never_recorded()
-> Result<(), Box<dyn Error>> {
    let chain = Nu8RegtestChain::load()?;
    let funding = funding_transaction(&chain)?;
    let forged = chain.with_renamed_outpoint(
        POST_QUANTUM_SPEND_HEIGHT,
        1,
        TransparentOutPoint::new(funding, 1),
        TransparentOutPoint::new(funding, 0),
    )?;
    assert_forged_spend_is_never_recorded(
        &forged,
        POST_QUANTUM_SPEND_HEIGHT,
        TransparentOutPoint::new(funding, 0),
        "names a script output",
    )
    .await
}

#[tokio::test]
async fn a_script_input_naming_a_post_quantum_coin_is_never_recorded() -> Result<(), Box<dyn Error>>
{
    let chain = Nu8RegtestChain::load()?;
    let funding = funding_transaction(&chain)?;
    let script_spend = decode_block(
        &chain
            .source_blocks()
            .get(&SCRIPT_SPEND_HEIGHT)
            .ok_or("the fixture has block 113")?
            .raw_block_bytes,
    )?
    .transactions()
    .get(1)
    .ok_or("block 113 has a spend")?
    .public_fact_set(Some(SCRIPT_SPEND_HEIGHT), chain.activations())?;
    let spent = script_spend
        .transparent_inputs
        .first()
        .ok_or("the spend has a script input")?
        .spent_outpoint;
    let forged = chain.with_renamed_outpoint(
        SCRIPT_SPEND_HEIGHT,
        1,
        spent,
        TransparentOutPoint::new(funding, 1),
    )?;
    assert_forged_spend_is_never_recorded(
        &forged,
        SCRIPT_SPEND_HEIGHT,
        TransparentOutPoint::new(funding, 1),
        "post-quantum coin",
    )
    .await
}

/// Explorer views replayed over the whole fixture chain match the node.
///
/// Each fee record resolves every post-quantum input to the node's coin value,
/// the outpoint spend view names each post-quantum coin's spender, and the
/// address summaries hold the node's balance and received total for every
/// captured address, script and post-quantum alike.
#[tokio::test]
async fn explorer_views_over_the_nu8_chain_match_the_node() -> Result<(), Box<dyn Error>> {
    let chain = Nu8RegtestChain::load()?;
    let harness =
        CanonicalHarness::publish_chain(chain.source_blocks().clone(), chain.activations()).await?;
    let directory = TempDir::new()?;
    let view = MaterializedViewStore::open(
        directory.path(),
        MaterializedViewStoreOptions {
            network: Network::ZcashRegtest,
            sync_writes: false,
            consumers: NU8_VIEW_CONSUMERS,
            rocksdb_resource_budget: RocksDbResourceBudget::for_local_tests(),
            reorg_policy: None,
        },
    )?;
    let mut tailer = harness.tailer(&view, "nu8-views")?;
    tailer.activations = Arc::new(chain.activations().clone());
    tailer.catch_up()?;

    assert_fee_records_resolve_post_quantum_inputs(&chain, &view)?;
    assert_post_quantum_spenders_are_recorded(&chain, &view)?;
    let capture = chain.address_capture(Nu8ChainState::Final)?;
    let mut post_quantum_balance_zat = 0;
    for (address, answer) in &capture.answers {
        let receiver = parse_transparent_receiver(address, Network::ZcashRegtest)?;
        let Some(summary) =
            TransparentAddressRankingConsumer::summary(&view, receiver.lock_hash())?
        else {
            // The node never saw a coin for this address, so neither may the view.
            assert_eq!(answer.received_zat, 0, "{address} has no summary");
            assert!(answer.transaction_ids.is_empty(), "{address}");
            continue;
        };
        assert_eq!(summary.balance_zat, answer.balance_zat, "{address}");
        assert_eq!(summary.total_received_zat, answer.received_zat, "{address}");
        assert_eq!(summary.lock, Some(receiver.lock()), "{address}");
        if receiver.is_post_quantum() {
            post_quantum_balance_zat += answer.balance_zat;
        }
    }
    let metadata = TransparentAddressRankingConsumer::active_metadata(&view)?
        .ok_or("the ranking must be active")?;
    assert_ne!(
        post_quantum_balance_zat, 0,
        "the capture holds post-quantum coins"
    );
    assert_eq!(
        metadata.post_quantum.total_positive_balance_zat,
        post_quantum_balance_zat
    );
    Ok(())
}

const NU8_VIEW_CONSUMERS: &[MaterializedViewConsumerSchema] = &[
    TRANSACTION_FEES_SCHEMA,
    TRANSPARENT_ADDRESS_RANKING_SCHEMA,
    TRANSPARENT_OUTPOINT_SPEND_SCHEMA,
];

fn assert_fee_records_resolve_post_quantum_inputs(
    chain: &Nu8RegtestChain,
    view: &MaterializedViewStore,
) -> Result<(), Box<dyn Error>> {
    let coin_values = post_quantum_coin_values(chain)?;
    for oracle in every_oracle(chain)?.filter(|oracle| !oracle.is_coinbase) {
        let record = TransactionFeesConsumer::read_fees_record(view, oracle.transaction_id)?
            .ok_or_else(|| format!("{:?} has no fee record", oracle.transaction_id))?;
        assert_eq!(
            record.prevout_resolution_status,
            PrevoutResolutionStatus::Resolved as i32,
            "{:?}",
            oracle.transaction_id
        );
        if oracle.version == 7 {
            assert_eq!(record.paid_fee_zat, oracle.explicit_fee_zat);
        }
        let values: Vec<_> = record
            .post_quantum_inputs
            .iter()
            .map(|input| input.value_zat)
            .collect();
        let expected: Vec<_> = oracle
            .post_quantum_inputs
            .iter()
            .map(|outpoint| coin_values.get(outpoint).copied())
            .collect();
        assert_eq!(values, expected, "{:?}", oracle.transaction_id);
    }
    Ok(())
}

fn assert_post_quantum_spenders_are_recorded(
    chain: &Nu8RegtestChain,
    view: &MaterializedViewStore,
) -> Result<(), Box<dyn Error>> {
    for oracle in every_oracle(chain)? {
        let spends = TransparentOutpointSpendConsumer::read_spends_by_outpoints(
            &view.read_snapshot(),
            &oracle.post_quantum_inputs,
        )?;
        for (input_index, outpoint) in oracle.post_quantum_inputs.iter().enumerate() {
            let spend = spends
                .get(outpoint)
                .ok_or_else(|| format!("{outpoint:?} has no recorded spender"))?;
            assert_eq!(spend.spending_transaction_id, oracle.transaction_id);
            assert_eq!(usize::try_from(spend.input_index)?, input_index);
        }
    }
    Ok(())
}

#[tokio::test]
async fn tailer_and_reader_adopt_newly_admitted_nu8_schedule_after_startup()
-> Result<(), Box<dyn Error>> {
    let chain = Nu8RegtestChain::load()?;
    let without_nu8_entries = chain
        .activations()
        .activations()
        .iter()
        .filter(|entry| {
            !entry
                .name
                .eq_ignore_ascii_case(ZIP317_REVISION_3_UPGRADE_NAME)
        })
        .cloned()
        .collect();
    let without_nu8 = NetworkUpgradeActivations::new(Network::ZcashRegtest, without_nu8_entries)?;
    assert_adopting_nu8_schedule_after_startup(&chain, without_nu8).await
}

#[tokio::test]
async fn tailer_and_reader_adopt_moved_nu8_schedule_after_startup() -> Result<(), Box<dyn Error>> {
    let chain = Nu8RegtestChain::load()?;
    let moved_nu8_entries = chain
        .activations()
        .activations()
        .iter()
        .cloned()
        .map(|mut entry| {
            if entry
                .name
                .eq_ignore_ascii_case(ZIP317_REVISION_3_UPGRADE_NAME)
            {
                entry.activation_height = BlockHeight::new(NU8_ACTIVATION_HEIGHT.value() + 50);
            }
            entry
        })
        .collect::<Vec<NetworkUpgradeActivation>>();
    let moved_nu8 = NetworkUpgradeActivations::new(Network::ZcashRegtest, moved_nu8_entries)?;
    assert_adopting_nu8_schedule_after_startup(&chain, moved_nu8).await
}

async fn assert_adopting_nu8_schedule_after_startup(
    chain: &Nu8RegtestChain,
    stale_activations: NetworkUpgradeActivations,
) -> Result<(), Box<dyn Error>> {
    let pre_nu8_tip = NU8_ACTIVATION_HEIGHT.value() - 2;
    let initial_blocks = chain
        .source_blocks()
        .iter()
        .filter(|(height, _)| height.value() <= pre_nu8_tip)
        .map(|(height, block)| (*height, block.clone()))
        .collect();
    let mut harness = CanonicalHarness::publish_chain(initial_blocks, &stale_activations).await?;
    harness
        .store
        .as_mut()
        .ok_or("store must be open")?
        .admit_network_upgrade_schedule(&stale_activations)?;

    let view_dir = TempDir::new()?;
    let view = MaterializedViewStore::open(
        view_dir.path(),
        MaterializedViewStoreOptions {
            network: Network::ZcashRegtest,
            sync_writes: false,
            consumers: &[
                TRANSACTION_FEES_SCHEMA,
                TRANSACTION_HISTORY_SCHEMA,
                TRANSPARENT_OUTPOINT_SPEND_SCHEMA,
            ],
            rocksdb_resource_budget: RocksDbResourceBudget::for_local_tests(),
            reorg_policy: None,
        },
    )?;
    let mut tailer = harness.tailer(&view, "adopting-nu8-secondary")?;
    tailer.activations = Arc::new(stale_activations.clone());
    tailer.catch_up()?;

    harness
        .store
        .as_mut()
        .ok_or("store must be open")?
        .admit_network_upgrade_schedule(chain.activations())?;
    let post_nu8_blocks = chain
        .source_blocks()
        .iter()
        .filter(|(height, _)| height.value() <= POST_QUANTUM_SPEND_HEIGHT.value())
        .map(|(height, block)| (*height, block.clone()))
        .collect();
    harness
        .follow_to(post_nu8_blocks, chain.activations())
        .await?;
    tailer.catch_up()?;

    let reader_contexts = CanonicalBlockContextReader::from_admitted_schedule(harness.secondary())
        .read_block_commit_contexts(BlockHeightRange::inclusive(
            FUNDING_HEIGHT,
            POST_QUANTUM_SPEND_HEIGHT,
        ))?;

    assert_nu8_schedule_applied(chain, &view, &reader_contexts)
}

fn assert_nu8_schedule_applied(
    chain: &Nu8RegtestChain,
    view: &MaterializedViewStore,
    reader_contexts: &HashMap<BlockHeight, Arc<zinder_materialized_views::BlockCommitContext>>,
) -> Result<(), Box<dyn Error>> {
    for height in [FUNDING_HEIGHT, POST_QUANTUM_SPEND_HEIGHT] {
        let context = reader_contexts
            .get(&height)
            .ok_or("hydrated NU8 context missing")?;
        assert_eq!(
            ActionCountingRule::for_height(&context.activations, height),
            ActionCountingRule::Revision3
        );
        let history = TransactionHistoryConsumer::entries_at_height(view, height)?;
        assert_eq!(history.len(), context.transactions.len());
        for (entry, tx) in history.iter().zip(&context.transactions) {
            let expected_actions = tx
                .public_facts
                .zip317_logical_actions(chain.activations(), height)
                .ok_or("expected Revision 3 logical action count")?;
            assert_ne!(expected_actions, 0);
            assert_eq!(entry.logical_actions, expected_actions);
            assert_eq!(
                entry.zip317_conventional_fee_zat,
                zip317_conventional_fee_zat(&tx.public_facts, chain.activations(), height)
            );
            if !tx.public_facts.is_coinbase {
                let fee_record = TransactionFeesConsumer::read_fees_record(
                    view,
                    tx.public_facts.transaction_id,
                )?
                .ok_or("missing TransactionFeesRecord")?;
                assert_eq!(fee_record.logical_actions, expected_actions);
            }
        }
    }
    Ok(())
}
