//! Conformance cases for reading the spent-output record.

use eyre::{ensure, eyre};
use zinder_canonical_facts::{
    BlockSpentOutputValues, BlockSpentOutputsWithinBudget, SpentOutputWithinBudget,
};
use zinder_core::{
    BlockHeight, BlockId, LockTime, Network, PrivacyShape, TransactionComponentCounts,
    TransactionId, TransactionLocation, TransactionPublicFacts, TransactionVersion,
    TransparentLock, TransparentLockHash, TransparentOutPoint, TransparentSpendFact,
    TransparentUnspentOutput,
};
use zinder_query::CanonicalReader;
use zinder_testkit::{
    CanonicalBaseline, ChainFixture, FixtureBlock, FixtureTransactionRows,
    sample_regtest_upgrade_activations,
};

use super::ReaderHarness;

/// A [`ReaderHarness`] whose engine records the outputs each block spends.
pub(crate) trait SpentOutputHarness: ReaderHarness {
    /// Records the spent outputs of every block through the visible tip.
    fn record_spent_outputs(&mut self) -> eyre::Result<()>;
}

/// Scripts of the two coinbase outputs the last block spends, longer first.
const SCRIPTS: [&[u8]; 2] = [&[0x51, 0x52, 0x53, 0x54], &[0x76, 0xa9, 0x14]];
/// Values of the two coinbase outputs the last block spends.
const VALUES_ZAT: [u64; 2] = [100_000, 60_000];

/// Readers serve no spent output before ingest records them, then serve
/// every value and, within a script budget, each script up to the first
/// that does not fit.
pub(crate) async fn recorded_spent_outputs_read_values_and_scripts_within_a_budget<
    H: SpentOutputHarness,
>() -> eyre::Result<()> {
    let (chain, blocks) = spending_chain()?;
    let mut harness = H::publish(
        &CanonicalBaseline::new(&chain),
        &sample_regtest_upgrade_activations(),
    )?;
    let [first, second, spender] = blocks;
    let heights = [
        first.height,
        second.height,
        spender.height,
        BlockHeight::new(spender.height.value() + 1),
    ];

    let unrecorded = harness.canonical_reader()?;
    ensure!(
        unrecorded
            .block_spent_output_values_at_heights(&heights)
            .await?
            == [None, None, None, None],
        "a reader serves values before the record reaches them"
    );
    ensure!(
        unrecorded
            .block_spent_outputs_within_budget(spender.height, u64::MAX)
            .await?
            .is_none(),
        "a reader serves spent outputs before the record reaches them"
    );

    harness.record_spent_outputs()?;
    let reader = harness.canonical_reader()?;
    let values = |block: &FixtureBlock, values_zat: Vec<u64>| {
        Some(BlockSpentOutputValues {
            block: BlockId::new(block.height, block.hash),
            values_zat,
        })
    };
    ensure!(
        reader
            .block_spent_output_values_at_heights(&heights)
            .await?
            == [
                values(&first, Vec::new()),
                values(&second, Vec::new()),
                values(&spender, VALUES_ZAT.to_vec()),
                None,
            ],
        "recorded values differ from the spends"
    );
    for (budget, kept) in [
        (u64::MAX, [true, true]),
        (7, [true, true]),
        (6, [true, false]),
        (4, [true, false]),
        // The first script does not fit, so the read stops before the
        // second, shorter one.
        (3, [false, false]),
        (0, [false, false]),
    ] {
        let read = reader
            .block_spent_outputs_within_budget(spender.height, budget)
            .await?
            .ok_or_else(|| eyre!("the spending block is recorded"))?;
        ensure!(
            read == expected_within_budget(&first, &second, &spender, kept),
            "a {budget}-byte script budget reads {read:?}"
        );
    }
    Ok(())
}

fn expected_within_budget(
    first: &FixtureBlock,
    second: &FixtureBlock,
    spender: &FixtureBlock,
    kept: [bool; 2],
) -> BlockSpentOutputsWithinBudget {
    let spent = |index: usize, created: &FixtureBlock| SpentOutputWithinBudget {
        value_zat: VALUES_ZAT[index],
        lock: kept[index].then(|| TransparentLock::Script {
            script_pub_key: SCRIPTS[index].to_vec(),
        }),
        created_height: created.height,
    };
    BlockSpentOutputsWithinBudget {
        block: BlockId::new(spender.height, spender.hash),
        spent_outputs: vec![spent(0, first), spent(1, second)],
    }
}

/// Builds three blocks whose last block spends the coinbase outputs of the
/// first two in one transaction.
fn spending_chain() -> eyre::Result<(ChainFixture, [FixtureBlock; 3])> {
    let mut chain = ChainFixture::new(Network::ZcashRegtest).extend_blocks(3);
    let blocks: [FixtureBlock; 3] = chain
        .blocks()
        .to_vec()
        .try_into()
        .map_err(|_| eyre!("the chain holds three blocks"))?;
    for (tag, block) in (1_u8..).zip(&blocks) {
        let coinbase = TransactionId::from_bytes([tag; 32]);
        chain = chain.with_transaction_rows(FixtureTransactionRows::from_public_facts(
            TransactionLocation::new(coinbase, block.height, block.hash, 0),
            public_facts(coinbase, true),
        ));
    }
    let spender = &blocks[2];
    let spend = TransactionId::from_bytes([0x50; 32]);
    chain = chain.with_transaction_rows(FixtureTransactionRows::from_public_facts(
        TransactionLocation::new(spend, spender.height, spender.hash, 1),
        public_facts(spend, false),
    ));
    for (input_index, created) in (0_u32..).zip(&blocks[..2]) {
        let index = usize::try_from(input_index)?;
        let outpoint = TransparentOutPoint::new(
            TransactionId::from_bytes([u8::try_from(input_index + 1)?; 32]),
            0,
        );
        chain = chain
            .with_address_output_index(TransparentUnspentOutput::new(
                SCRIPTS[index].to_vec(),
                outpoint,
                VALUES_ZAT[index],
                created.height,
                created.hash,
            ))
            .with_transparent_spend_fact(TransparentSpendFact::new(
                outpoint,
                input_index,
                spend,
                1,
                spender.height,
                spender.hash,
                VALUES_ZAT[index],
                TransparentLockHash::of_script_pub_key(SCRIPTS[index]),
                created.height,
                created.hash,
            ));
    }
    Ok((chain, blocks))
}

fn public_facts(transaction_id: TransactionId, is_coinbase: bool) -> TransactionPublicFacts {
    TransactionPublicFacts {
        transaction_id,
        auth_digest: None,
        wtxid: None,
        version: TransactionVersion::V4,
        consensus_branch_id: None,
        lock_time: LockTime::Unlocked,
        expiry_height: None,
        size_bytes: 120,
        counts: TransactionComponentCounts::EMPTY,
        orchard_value_balance_zat: None,
        orchard_anchor: None,
        ironwood_value_balance_zat: None,
        privacy_shape: if is_coinbase {
            PrivacyShape::Coinbase
        } else {
            PrivacyShape::TransparentOnly
        },
        is_coinbase,
        unsupported_sections: Vec::new(),
        explicit_fee_zat: None,
        zip233_amount_zat: None,
    }
}
