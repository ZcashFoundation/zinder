//! One block's transactions priced by each surface that derives a paid fee
//! from canonical facts.
//!
//! For each transaction shape, the fee [`transaction_fee_zat`] derives must be
//! the fee that the lightwalletd compact fee, the pending transaction fee
//! report, the Explorer block total, the transaction-fee view, and the
//! paid-fee distribution view report, or each must report it unknown. The
//! compact and pending fees resolve no previous outputs, so they know a fee
//! only for a transaction without transparent inputs. The distribution omits
//! a proven zero fee and counts an unknown fee as unavailable. Surfaces that
//! read these views, such as transaction detail and history, are tested where
//! they join them.

use std::collections::HashMap;
use std::sync::Arc;

use zinder_canonical_facts::{CanonicalTransactionFacts, SerializedBytesDigest};
use zinder_core::{
    ArtifactSchemaVersion, BlockHash, BlockHeight, BlockHeightRange, ChainEpoch, ChainEpochId,
    ChainTipMetadata, LockTime, Network, TransactionComponentCounts, TransactionFactsArtifact,
    TransactionId, TransactionIntrinsicValueBalances, TransactionLocation, TransactionPublicFacts,
    TransactionVersion, TransparentInputFact, TransparentLockHash, TransparentOutPoint,
    TransparentOutputFact, TransparentSpendFact, UnixTimestampMillis, UnsupportedSection,
    classify_privacy_shape, transaction_fee_zat, wire::derive_lightwalletd_compact_fee,
};
use zinder_materialized_views::{
    BlockCommitContext, BlockCommitInput, BlockKeyedConsumer, ChainEventDispatchInputs,
    MaterializedViewStore, MaterializedViewStoreOptions, PAID_FEE_DISTRIBUTION_SCHEMA,
    PaidFeeDistributionConsumer, TRANSACTION_FEES_SCHEMA, TransactionFeesConsumer,
    TransactionIntrinsicValueBalanceFacts, TransparentSpendFacts,
};
use zinder_source::TransactionPublicFactSet;
use zinder_store::{ChainEpochCommitted, ChainEvent, RocksDbResourceBudget};

use super::block_paid_fees::BlockFeeInputs;
use super::mempool::pending_paid_fee_zat;

const BLOCK_HEIGHT: BlockHeight = BlockHeight::new(500);
const BLOCK_TIME_UNIX_SECONDS: i64 = 1_750_000_000;
const PRE_OVERWINTER_V3: TransactionVersion = TransactionVersion::Unsupported {
    effective_version: 3,
    version_group_id: None,
};
const UNKNOWN_VERSION_GROUP: TransactionVersion = TransactionVersion::Unsupported {
    effective_version: 5,
    version_group_id: Some(0x26A7_270A),
};

/// One transaction shape, its value flow, and the fee consensus gives it.
struct FeeCase {
    name: &'static str,
    is_coinbase: bool,
    version: TransactionVersion,
    unsupported_sections: &'static [UnsupportedSection],
    counts: TransactionComponentCounts,
    balances: TransactionIntrinsicValueBalances,
    /// Values of the previous outputs its transparent inputs spend.
    prevout_values_zat: &'static [u64],
    /// Whether the views and the block total can resolve those outputs.
    prevouts_resolved: bool,
    output_values_zat: &'static [u64],
    expected_fee_zat: Option<u64>,
}

impl FeeCase {
    const fn supported(
        name: &'static str,
        version: TransactionVersion,
        counts: TransactionComponentCounts,
        balances: TransactionIntrinsicValueBalances,
    ) -> Self {
        Self {
            name,
            is_coinbase: false,
            version,
            unsupported_sections: &[],
            counts,
            balances,
            prevout_values_zat: &[],
            prevouts_resolved: true,
            output_values_zat: &[],
            expected_fee_zat: None,
        }
    }

    const fn spending(mut self, prevout_values_zat: &'static [u64]) -> Self {
        self.prevout_values_zat = prevout_values_zat;
        self
    }

    const fn paying(mut self, output_values_zat: &'static [u64]) -> Self {
        self.output_values_zat = output_values_zat;
        self
    }

    const fn fee(mut self, expected_fee_zat: Option<u64>) -> Self {
        self.expected_fee_zat = expected_fee_zat;
        self
    }
}

fn balances(
    sprout: i64,
    sapling: i64,
    orchard: i64,
    ironwood: i64,
) -> TransactionIntrinsicValueBalances {
    TransactionIntrinsicValueBalances::new(sprout, sapling, orchard, ironwood)
}

fn fee_cases() -> Vec<FeeCase> {
    let mut cases = value_flow_cases();
    cases.extend(zero_and_unknown_fee_cases());
    cases
}

fn value_flow_cases() -> Vec<FeeCase> {
    let v5 = TransactionVersion::V5;
    vec![
        FeeCase {
            is_coinbase: true,
            ..FeeCase::supported(
                "coinbase",
                v5,
                counts([1, 1, 0, 0, 0, 0, 0]),
                balances(0, 0, 0, 0),
            )
            .paying(&[625_000_000])
        },
        FeeCase::supported(
            "transparent only",
            v5,
            counts([1, 1, 0, 0, 0, 0, 0]),
            balances(0, 0, 0, 0),
        )
        .spending(&[100_000])
        .paying(&[90_000])
        .fee(Some(10_000)),
        FeeCase::supported(
            "shielding into Sapling",
            v5,
            counts([1, 0, 0, 2, 0, 0, 0]),
            balances(0, -195_000, 0, 0),
        )
        .spending(&[200_000])
        .fee(Some(5_000)),
        FeeCase::supported(
            "deshielding from Orchard",
            v5,
            counts([0, 1, 0, 0, 2, 0, 0]),
            balances(0, 0, 60_000, 0),
        )
        .paying(&[57_000])
        .fee(Some(3_000)),
        FeeCase::supported(
            "fully shielded Sapling",
            TransactionVersion::V4,
            counts([0, 0, 1, 2, 0, 0, 0]),
            balances(0, 10_000, 0, 0),
        )
        .fee(Some(10_000)),
        FeeCase::supported(
            "fully shielded Orchard",
            v5,
            counts([0, 0, 0, 0, 2, 0, 0]),
            balances(0, 0, 15_000, 0),
        )
        .fee(Some(15_000)),
        FeeCase::supported(
            "Sprout to transparent",
            TransactionVersion::V4,
            counts([0, 1, 0, 0, 0, 0, 1]),
            balances(40_000, 0, 0, 0),
        )
        .paying(&[39_000])
        .fee(Some(1_000)),
        FeeCase::supported(
            "transparent change into Sapling and Orchard",
            v5,
            counts([1, 1, 0, 1, 2, 0, 0]),
            balances(0, -30_000, -20_000, 0),
        )
        .spending(&[100_000])
        .paying(&[45_000])
        .fee(Some(5_000)),
    ]
}

fn zero_and_unknown_fee_cases() -> Vec<FeeCase> {
    let v5 = TransactionVersion::V5;
    vec![
        FeeCase::supported(
            "zero-fee transparent",
            v5,
            counts([1, 1, 0, 0, 0, 0, 0]),
            balances(0, 0, 0, 0),
        )
        .spending(&[7_000])
        .paying(&[7_000])
        .fee(Some(0)),
        FeeCase::supported(
            "zero-fee deshielding",
            v5,
            counts([0, 1, 1, 0, 0, 0, 0]),
            balances(0, 9_000, 0, 0),
        )
        .paying(&[9_000])
        .fee(Some(0)),
        FeeCase {
            unsupported_sections: &[UnsupportedSection::FutureVersionHeader],
            ..FeeCase::supported(
                "pre-Overwinter version 3 from Sprout",
                PRE_OVERWINTER_V3,
                counts([0, 1, 0, 0, 0, 0, 1]),
                balances(6_000, 0, 0, 0),
            )
            .paying(&[1_000])
            .fee(Some(5_000))
        },
        FeeCase {
            unsupported_sections: &[UnsupportedSection::FutureVersionHeader],
            ..FeeCase::supported(
                "unknown version group",
                UNKNOWN_VERSION_GROUP,
                counts([0, 0, 0, 0, 2, 0, 0]),
                balances(0, 0, 15_000, 0),
            )
        },
        FeeCase {
            prevouts_resolved: false,
            ..FeeCase::supported(
                "unresolved transparent input",
                v5,
                counts([1, 1, 0, 0, 0, 0, 0]),
                balances(0, 0, 0, 0),
            )
            .spending(&[100_000])
            .paying(&[90_000])
        },
    ]
}

#[test]
fn compact_pending_block_and_view_fees_agree_with_the_core_fee() -> eyre::Result<()> {
    let cases = fee_cases();
    let built: Vec<BuiltCase> = cases.iter().zip(1_u8..).map(build_case).collect();
    let prevouts: HashMap<TransparentOutPoint, u64> = cases
        .iter()
        .zip(&built)
        .filter(|(case, _)| case.prevouts_resolved)
        .flat_map(|(_, built_case)| {
            built_case
                .prevouts
                .iter()
                .map(|(outpoint, value_zat)| (*outpoint, *value_zat))
        })
        .collect();

    for (case, built_case) in cases.iter().zip(&built) {
        let core_fee_zat = core_fee_zat(built_case, &prevouts)?;
        eyre::ensure!(
            core_fee_zat == case.expected_fee_zat,
            "{}: core fee {core_fee_zat:?}, expected {:?}",
            case.name,
            case.expected_fee_zat
        );
        let fee_without_prevouts = core_fee_zat.filter(|_| case.prevout_values_zat.is_empty());
        let compact_fee_zat =
            derive_lightwalletd_compact_fee(built_case.facts.fee_facts()).map(u64::from);
        eyre::ensure!(
            compact_fee_zat == fee_without_prevouts,
            "{}: compact fee {compact_fee_zat:?}",
            case.name
        );
        let pending_fee_zat = pending_paid_fee_zat(&pending_fact_set(&built_case.facts));
        eyre::ensure!(
            pending_fee_zat == fee_without_prevouts,
            "{}: pending fee {pending_fee_zat:?}",
            case.name
        );
    }

    assert_block_totals(&cases, &built, &prevouts)?;
    assert_view_fees(&cases, &built, &prevouts)
}

/// The block of every case with a known fee totals their fees, and a block
/// holding one unknown fee has no total.
fn assert_block_totals(
    cases: &[FeeCase],
    built: &[BuiltCase],
    prevouts: &HashMap<TransparentOutPoint, u64>,
) -> eyre::Result<()> {
    let block_total_zat = |transactions: &[CanonicalTransactionFacts]| {
        BlockFeeInputs::from_transactions(transactions)
            .and_then(|inputs| inputs.compute_paid_fees(|outpoint| prevouts.get(outpoint).copied()))
    };
    let known: Vec<CanonicalTransactionFacts> = cases
        .iter()
        .zip(built)
        .filter(|(case, _)| case.is_coinbase || case.expected_fee_zat.is_some())
        .map(|(_, built_case)| built_case.facts.clone())
        .collect();
    let expected_total_zat: u64 = cases.iter().filter_map(|case| case.expected_fee_zat).sum();
    let explorer_total_zat = block_total_zat(&known);
    eyre::ensure!(
        explorer_total_zat == Some(expected_total_zat),
        "explorer block total {explorer_total_zat:?}, expected {expected_total_zat}"
    );
    for (case, built_case) in cases.iter().zip(built) {
        if case.is_coinbase || case.expected_fee_zat.is_some() {
            continue;
        }
        let mut with_unknown = known.clone();
        with_unknown.push(built_case.facts.clone());
        let total_zat = block_total_zat(&with_unknown);
        eyre::ensure!(
            total_zat.is_none(),
            "{}: explorer block total {total_zat:?}, expected unknown",
            case.name
        );
    }
    Ok(())
}

fn assert_view_fees(
    cases: &[FeeCase],
    built: &[BuiltCase],
    prevouts: &HashMap<TransparentOutPoint, u64>,
) -> eyre::Result<()> {
    let tempdir = tempfile::tempdir()?;
    let store = MaterializedViewStore::open(
        tempdir.path(),
        MaterializedViewStoreOptions {
            network: Network::ZcashRegtest,
            sync_writes: false,
            consumers: &[TRANSACTION_FEES_SCHEMA, PAID_FEE_DISTRIBUTION_SCHEMA],
            rocksdb_resource_budget: RocksDbResourceBudget::for_local_tests(),
            reorg_policy: None,
        },
    )?;
    let block = Arc::new(block_commit_context(built, prevouts));
    commit_block(&store, &block)?;

    for (case, built_case) in cases.iter().zip(built) {
        let record = TransactionFeesConsumer::read_fees_record(&store, built_case.transaction_id)?;
        let view_fee_zat = record.and_then(|record| record.paid_fee_zat);
        eyre::ensure!(
            view_fee_zat == case.expected_fee_zat,
            "{}: transaction-fee view {view_fee_zat:?}",
            case.name
        );
    }

    let block_total = PaidFeeDistributionConsumer::block_total(
        &store,
        BLOCK_TIME_UNIX_SECONDS,
        BLOCK_HEIGHT,
        block.block_hash,
    )?
    .ok_or_else(|| eyre::eyre!("paid-fee distribution has no block contribution"))?;
    let expected_fees: Vec<u64> = cases
        .iter()
        .filter_map(|case| case.expected_fee_zat)
        .collect();
    let expected_unavailable = cases
        .iter()
        .filter(|case| !case.is_coinbase && case.expected_fee_zat.is_none())
        .count();
    eyre::ensure!(
        block_total.paid_fee_zat
            == (expected_unavailable == 0).then(|| expected_fees.iter().sum::<u64>())
            && block_total.unavailable_transaction_count == u64::try_from(expected_unavailable)?,
        "paid-fee distribution block total {block_total:?}"
    );
    let distribution = PaidFeeDistributionConsumer::distribution_in_time_range(
        &store,
        BLOCK_TIME_UNIX_SECONDS,
        BLOCK_TIME_UNIX_SECONDS + 1,
    )?;
    let mut distributed_fees: Vec<u64> = distribution
        .days
        .iter()
        .flat_map(|day| &day.frequencies)
        .flat_map(|frequency| {
            std::iter::repeat_n(
                frequency.paid_fee_zat,
                usize::try_from(frequency.transaction_count).unwrap_or(usize::MAX),
            )
        })
        .collect();
    distributed_fees.sort_unstable();
    let mut sorted_expected: Vec<u64> = expected_fees
        .into_iter()
        .filter(|fee_zat| *fee_zat > 0)
        .collect();
    sorted_expected.sort_unstable();
    eyre::ensure!(
        distributed_fees == sorted_expected,
        "paid-fee distribution frequencies {distributed_fees:?}"
    );
    Ok(())
}

struct BuiltCase {
    transaction_id: TransactionId,
    facts: CanonicalTransactionFacts,
    prevouts: Vec<(TransparentOutPoint, u64)>,
}

fn build_case((case, seed): (&FeeCase, u8)) -> BuiltCase {
    let transaction_id = TransactionId::from_bytes([seed; 32]);
    let prevouts: Vec<(TransparentOutPoint, u64)> = case
        .prevout_values_zat
        .iter()
        .zip(0_u32..)
        .map(|(value_zat, output_index)| {
            (
                TransparentOutPoint::new(
                    TransactionId::from_bytes([0xA0 | seed; 32]),
                    output_index,
                ),
                *value_zat,
            )
        })
        .collect();
    let facts = CanonicalTransactionFacts {
        public_facts: TransactionPublicFacts {
            transaction_id,
            auth_digest: None,
            wtxid: None,
            version: case.version,
            consensus_branch_id: None,
            lock_time: LockTime::Unlocked,
            expiry_height: None,
            size_bytes: 0,
            counts: case.counts,
            orchard_value_balance_zat: None,
            orchard_anchor: None,
            ironwood_value_balance_zat: None,
            privacy_shape: classify_privacy_shape(case.counts, case.is_coinbase, case.version),
            is_coinbase: case.is_coinbase,
            unsupported_sections: case.unsupported_sections.to_vec(),
            explicit_fee_zat: None,
            zip233_amount_zat: None,
        },
        serialized_bytes_digest: SerializedBytesDigest::from_serialized_bytes(&[seed]),
        intrinsic_value_balances: case.balances,
        transparent_inputs: prevouts
            .iter()
            .zip(0_u32..)
            .map(|((outpoint, _), input_index)| TransparentInputFact::new(input_index, *outpoint))
            .collect(),
        transparent_outputs: case
            .output_values_zat
            .iter()
            .zip(0_u32..)
            .map(|(value_zat, output_index)| {
                TransparentOutputFact::script(output_index, *value_zat, vec![0x51])
            })
            .collect(),
        lockbox_deposits: Vec::new(),
        post_quantum_inputs: Vec::new(),
    };
    BuiltCase {
        transaction_id,
        facts,
        prevouts,
    }
}

fn core_fee_zat(
    built_case: &BuiltCase,
    prevouts: &HashMap<TransparentOutPoint, u64>,
) -> eyre::Result<Option<u64>> {
    let facts = &built_case.facts;
    Ok(transaction_fee_zat(
        &facts.public_facts,
        Some(facts.intrinsic_value_balances),
        facts.transparent_inputs.iter().map(|input| {
            (
                input.spent_outpoint,
                prevouts.get(&input.spent_outpoint).copied(),
            )
        }),
        facts
            .transparent_outputs
            .iter()
            .map(|output| output.value_zat),
    )?)
}

fn pending_fact_set(facts: &CanonicalTransactionFacts) -> TransactionPublicFactSet {
    TransactionPublicFactSet {
        public_facts: facts.public_facts.clone(),
        intrinsic_value_balances: facts.intrinsic_value_balances,
        transparent_inputs: facts.transparent_inputs.clone(),
        transparent_outputs: facts.transparent_outputs.clone(),
        post_quantum_inputs: Vec::new(),
        lockbox_deposits: Vec::new(),
    }
}

fn block_commit_context(
    built: &[BuiltCase],
    prevouts: &HashMap<TransparentOutPoint, u64>,
) -> BlockCommitContext {
    let block_hash = BlockHash::from_bytes([0xB5; 32]);
    let transactions = built
        .iter()
        .zip(0_u32..)
        .map(|(case, tx_index_in_block)| {
            TransactionFactsArtifact::new(
                TransactionLocation::new(
                    case.transaction_id,
                    BLOCK_HEIGHT,
                    block_hash,
                    tx_index_in_block,
                ),
                case.facts.public_facts.clone(),
            )
            .with_transparent_facts(
                case.facts.transparent_inputs.clone(),
                case.facts.transparent_outputs.clone(),
            )
        })
        .collect();
    let spends = built
        .iter()
        .zip(0_u32..)
        .flat_map(|(case, tx_index_in_block)| {
            case.facts
                .transparent_inputs
                .iter()
                .filter_map(move |input| {
                    let spent_value_zat = prevouts.get(&input.spent_outpoint).copied()?;
                    Some((
                        input.spent_outpoint,
                        TransparentSpendFact {
                            spent_outpoint: input.spent_outpoint,
                            input_index: input.input_index,
                            spending_transaction_id: case.transaction_id,
                            tx_index_in_block,
                            block_height: BLOCK_HEIGHT,
                            block_hash,
                            spent_value_zat,
                            spent_output_lock_hash: TransparentLockHash::from_bytes([0xC0; 32]),
                            spent_block_height: BlockHeight::new(1),
                            spent_block_hash: BlockHash::from_bytes([0xC1; 32]),
                        },
                    ))
                })
        })
        .collect::<HashMap<_, _>>();
    let balances = built
        .iter()
        .map(|case| (case.transaction_id, case.facts.intrinsic_value_balances))
        .collect::<HashMap<_, _>>();
    BlockCommitContext::new(
        BlockCommitInput {
            network: Network::ZcashMainnet,
            activations: Arc::new(zinder_core::NetworkUpgradeActivations::empty(
                Network::ZcashMainnet,
            )),
            height: BLOCK_HEIGHT,
            block_hash,
            previous_block_hash: BlockHash::from_bytes([0xB4; 32]),
            block_time_unix_seconds: BLOCK_TIME_UNIX_SECONDS,
            block_size_bytes: 0,
            transactions,
            final_note_commitment_roots: None,
        },
        TransparentSpendFacts::from_map(Arc::new(spends)),
    )
    .with_transaction_intrinsic_value_balances(
        TransactionIntrinsicValueBalanceFacts::from_map(Arc::new(balances)),
    )
}

/// Commits `block` through the same chain-event dispatch the materializer uses.
fn commit_block(
    store: &MaterializedViewStore,
    block: &Arc<BlockCommitContext>,
) -> eyre::Result<()> {
    let chain_epoch = ChainEpoch {
        id: ChainEpochId::new(1),
        network: Network::ZcashMainnet,
        visible_tip_height: block.height,
        visible_tip_hash: block.block_hash,
        settled_tip_height: block.height,
        settled_tip_hash: block.block_hash,
        artifact_schema_version: ArtifactSchemaVersion::new(1),
        tip_metadata: ChainTipMetadata::empty(),
        created_at: UnixTimestampMillis::new(1),
    };
    let chain_event = ChainEvent::ChainCommitted {
        committed: ChainEpochCommitted {
            chain_epoch,
            block_range: BlockHeightRange::inclusive(block.height, block.height),
        },
    };
    let cursor = 1_u64.to_be_bytes();
    let mut transaction_fees = TransactionFeesConsumer::new();
    let mut paid_fee_distribution = PaidFeeDistributionConsumer::new();
    let mut consumers: [&mut dyn BlockKeyedConsumer; 2] =
        [&mut transaction_fees, &mut paid_fee_distribution];
    let blocks = HashMap::from([(block.height, Arc::clone(block))]);
    store.write_chain_event(
        &mut consumers,
        ChainEventDispatchInputs {
            chain_epoch,
            chain_event: &chain_event,
            chain_cursor: &cursor,
            event_sequence: 1,
            settled_tip_height: block.height,
        },
        &blocks,
    )?;
    Ok(())
}

fn counts(values: [u32; 7]) -> TransactionComponentCounts {
    zinder_testkit::with_fixture_transparent_sizes(TransactionComponentCounts {
        transparent_input_count: values[0],
        transparent_output_count: values[1],
        sapling_spend_count: values[2],
        sapling_output_count: values[3],
        orchard_action_count: values[4],
        ironwood_action_count: values[5],
        sprout_joinsplit_count: values[6],
        transparent_legacy_input_size_bytes: 0,
        transparent_pq_input_size_bytes: 0,
        transparent_output_size_bytes: 0,
    })
}
