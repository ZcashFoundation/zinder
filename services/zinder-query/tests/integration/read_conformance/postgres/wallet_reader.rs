//! Focused tests for [`PostgresWalletReader`] edge cases and historical pins.

use std::num::NonZeroU16;

use eyre::{ensure, eyre};
use zinder_core::{
    BlockHeight, BlockHeightRange, BlockId, Network, TransactionId, TransparentInputKind,
    TransparentLockHash, TransparentOutPoint, TransparentOutpointSpendStatus, TransparentSpendFact,
    TransparentUnspentOutput,
};
use zinder_query::{SpendStatusReadEnd, StorageReadError, WalletProjectionReader};
use zinder_store::RawBlobRetention;
use zinder_testkit::{
    CanonicalBaseline, ChainFixture, FixtureBlock, FixtureTransactionRows,
    sample_regtest_upgrade_activations,
};
use zinder_wallet_projection::{WalletAddressTransactionKey, WalletAddressUnspentOutputKey};

use super::super::{ReaderHarness, WalletReaderHarness};
use super::PostgresReaderHarness;

const PRIMARY_SCRIPT: &[u8] = &[0x51];
const SECONDARY_SCRIPT: &[u8] = &[0x52];
const OUTPUT_ZAT: u64 = 2_500;

struct ThreeBlockWalletFixture {
    chain: ChainFixture,
    block_one: BlockId,
    block_two: BlockId,
    block_three: BlockId,
    block_one_outputs: Vec<TransparentOutPoint>,
    block_two_outputs: Vec<TransparentOutPoint>,
    block_three_outputs: Vec<TransparentOutPoint>,
    spent_in_block_three: TransparentOutPoint,
    spender_txid: TransactionId,
}

impl ThreeBlockWalletFixture {
    fn build() -> eyre::Result<Self> {
        let mut chain = ChainFixture::new(Network::ZcashRegtest)
            .with_raw_blob_retention(RawBlobRetention::None)
            .extend_blocks(3);
        let b1 = fixture_block(&chain, 1)?;
        let b2 = fixture_block(&chain, 2)?;
        let b3 = fixture_block(&chain, 3)?;

        let mut b1_ops = Vec::new();
        for idx in 0..2_u32 {
            let txid = txid(0x11, idx);
            chain = add_output_tx(chain, &b1, idx, txid, PRIMARY_SCRIPT);
            b1_ops.push(TransparentOutPoint::new(txid, 0));
        }

        let mut b2_ops = Vec::new();
        for idx in 0..2_u32 {
            let txid = txid(0x22, idx);
            chain = add_output_tx(chain, &b2, idx, txid, PRIMARY_SCRIPT);
            b2_ops.push(TransparentOutPoint::new(txid, 0));
        }
        let other_txid = txid(0x29, 0);
        chain = add_output_tx(chain, &b2, 2, other_txid, SECONDARY_SCRIPT);

        let spent_in_block_three = b1_ops[0];
        let spender_txid = txid(0x33, 0);
        chain = add_output_tx(chain, &b3, 0, spender_txid, PRIMARY_SCRIPT);
        chain = chain.with_transparent_spend_fact(TransparentSpendFact::new(
            spent_in_block_three,
            0,
            spender_txid,
            0,
            b3.height,
            b3.hash,
            OUTPUT_ZAT,
            primary_lock(),
            b1.height,
            b1.hash,
        ));
        let b3_ops = vec![TransparentOutPoint::new(spender_txid, 0)];

        Ok(Self {
            chain,
            block_one: BlockId::new(b1.height, b1.hash),
            block_two: BlockId::new(b2.height, b2.hash),
            block_three: BlockId::new(b3.height, b3.hash),
            block_one_outputs: b1_ops,
            block_two_outputs: b2_ops,
            block_three_outputs: b3_ops,
            spent_in_block_three,
            spender_txid,
        })
    }

    fn spent_status_at_three(&self) -> TransparentOutpointSpendStatus {
        TransparentOutpointSpendStatus::SpentBy {
            transaction_id: self.spender_txid,
            input_kind: TransparentInputKind::Script,
            input_index: 0,
            block: self.block_three,
        }
    }
}

#[tokio::test(flavor = "multi_thread")]
#[ignore = "requires ZINDER_TEST_POSTGRES_DATABASE_URL"]
async fn unspent_output_and_history_paging_edges() -> eyre::Result<()> {
    let fixture = ThreeBlockWalletFixture::build()?;
    let mut harness = PostgresReaderHarness::publish(
        &CanonicalBaseline::new(&fixture.chain).with_settled_tip(fixture.block_one.height),
        &sample_regtest_upgrade_activations(),
    )?;
    let reader = harness.wallet_reader()?;
    assert_unspent_paging_edges(&reader).await?;
    assert_history_paging_edges(&reader).await
}

async fn assert_unspent_paging_edges(reader: &impl WalletProjectionReader) -> eyre::Result<()> {
    let primary = primary_lock();
    let absent = TransparentLockHash::of_script_pub_key(&[0x59]);

    let empty_unspent = reader
        .address_unspent_outputs_page_from_height(absent, BlockHeight::new(0), None, page_size(4)?)
        .await?;
    ensure!(empty_unspent.outputs.is_empty());
    assert_eq!(empty_unspent.next_page_after, None);

    // Exact page: 4 unspent outputs (1 settled in block 1, 2 in block 2, 1 in block 3) with page_size = 4.
    let exact_unspent = reader
        .address_unspent_outputs_page_from_height(primary, BlockHeight::new(1), None, page_size(4)?)
        .await?;
    assert_eq!(exact_unspent.outputs.len(), 4);
    assert_eq!(exact_unspent.next_page_after, None);

    // Page plus one: page_size = 3 returns 3 outputs and Some(cursor), then 1 output and None.
    let first_unspent = reader
        .address_unspent_outputs_page_from_height(primary, BlockHeight::new(1), None, page_size(3)?)
        .await?;
    assert_eq!(first_unspent.outputs.len(), 3);
    let unspent_cursor = first_unspent
        .next_page_after
        .ok_or_else(|| eyre!("expected continuation key for 4 outputs with page_size 3"))?;
    let second_unspent = reader
        .address_unspent_outputs_page_from_height(
            primary,
            BlockHeight::new(1),
            Some(unspent_cursor),
            page_size(3)?,
        )
        .await?;
    assert_eq!(second_unspent.outputs.len(), 1);
    assert_eq!(second_unspent.next_page_after, None);
    let mut combined_unspent = first_unspent.outputs;
    combined_unspent.extend(second_unspent.outputs);
    assert_eq!(combined_unspent, exact_unspent.outputs);

    let wrong_unspent_after =
        WalletAddressUnspentOutputKey::first_at_or_after(absent, BlockHeight::new(1));
    let unspent_mismatch = reader
        .address_unspent_outputs_page_from_height(
            primary,
            BlockHeight::new(1),
            Some(wrong_unspent_after),
            page_size(2)?,
        )
        .await;
    ensure!(
        matches!(
            unspent_mismatch,
            Err(StorageReadError::InvalidRequest { .. })
        ),
        "expected InvalidRequest for mismatched unspent cursor, got {unspent_mismatch:?}"
    );
    Ok(())
}

async fn assert_history_paging_edges(reader: &impl WalletProjectionReader) -> eyre::Result<()> {
    let primary = primary_lock();
    let absent = TransparentLockHash::of_script_pub_key(&[0x59]);

    let empty_range = reader
        .address_transaction_history_range_page(
            primary,
            BlockHeightRange::empty_at(BlockHeight::new(2)),
            None,
            page_size(4)?,
        )
        .await?;
    ensure!(empty_range.transactions.is_empty());
    assert_eq!(empty_range.next_page_after, None);

    // Exact page for transaction history across settled (2) + live (3) = 5 txs.
    let whole_range = BlockHeightRange::inclusive(BlockHeight::new(1), BlockHeight::new(3));
    let exact_history = reader
        .address_transaction_history_range_page(primary, whole_range, None, page_size(5)?)
        .await?;
    assert_eq!(exact_history.transactions.len(), 5);
    assert_eq!(exact_history.next_page_after, None);

    // Page plus one for history: page_size = 4 returns 4 + Some(cursor), then 1 + None.
    let first_history = reader
        .address_transaction_history_range_page(primary, whole_range, None, page_size(4)?)
        .await?;
    assert_eq!(first_history.transactions.len(), 4);
    let history_cursor = first_history
        .next_page_after
        .ok_or_else(|| eyre!("expected continuation key for 5 txs with page_size 4"))?;
    let second_history = reader
        .address_transaction_history_range_page(
            primary,
            whole_range,
            Some(history_cursor),
            page_size(4)?,
        )
        .await?;
    assert_eq!(second_history.transactions.len(), 1);
    assert_eq!(second_history.next_page_after, None);
    let mut combined_history = first_history.transactions;
    combined_history.extend(second_history.transactions);
    assert_eq!(combined_history, exact_history.transactions);

    let wrong_history_after =
        WalletAddressTransactionKey::first_at_or_after(absent, BlockHeight::new(1));
    let history_mismatch = reader
        .address_transaction_history_range_page(
            primary,
            whole_range,
            Some(wrong_history_after),
            page_size(2)?,
        )
        .await;
    ensure!(
        matches!(
            history_mismatch,
            Err(StorageReadError::InvalidRequest { .. })
        ),
        "expected InvalidRequest for mismatched history cursor, got {history_mismatch:?}"
    );
    Ok(())
}

#[tokio::test(flavor = "multi_thread")]
#[ignore = "requires ZINDER_TEST_POSTGRES_DATABASE_URL"]
async fn duplicate_addresses_count_each_occurrence() -> eyre::Result<()> {
    let fixture = ThreeBlockWalletFixture::build()?;
    let mut harness = PostgresReaderHarness::publish(
        &CanonicalBaseline::new(&fixture.chain).with_settled_tip(fixture.block_one.height),
        &sample_regtest_upgrade_activations(),
    )?;
    let reader = harness.wallet_reader()?;
    let primary = primary_lock();
    let secondary = secondary_lock();
    let absent = TransparentLockHash::of_script_pub_key(&[0x59]);

    // Primary has 4 unspent outputs (block 1: 1 left, block 2: 2, block 3: 1); secondary has 1.
    let primary_balance = 4 * OUTPUT_ZAT;
    let secondary_balance = OUTPUT_ZAT;
    assert_eq!(
        reader
            .total_address_balance(vec![primary, secondary, primary, absent, primary])
            .await?,
        3 * primary_balance + secondary_balance
    );
    assert_eq!(reader.total_address_balance(Vec::new()).await?, 0);

    // Reorg invalidates the reader even for empty input.
    let replacement = fixture
        .chain
        .fork_at(fixture.block_two.height)?
        .extend_blocks(2);
    harness.replace_live_blocks(&replacement, fixture.block_two.height)?;
    let invalidated_empty = reader.total_address_balance(Vec::new()).await;
    ensure!(
        matches!(
            invalidated_empty,
            Err(StorageReadError::ReaderInvalidated { .. })
        ),
        "empty balance call on invalidated reader must return ReaderInvalidated, got {invalidated_empty:?}"
    );
    Ok(())
}

#[tokio::test(flavor = "multi_thread")]
#[ignore = "requires ZINDER_TEST_POSTGRES_DATABASE_URL"]
async fn outpoint_spend_statuses_first_not_found_and_empty_pin_validation() -> eyre::Result<()> {
    let fixture = ThreeBlockWalletFixture::build()?;
    let mut harness = PostgresReaderHarness::publish(
        &CanonicalBaseline::new(&fixture.chain).with_settled_tip(fixture.block_one.height),
        &sample_regtest_upgrade_activations(),
    )?;
    let reader = harness.wallet_reader()?;
    let unspent_settled = fixture.block_one_outputs[1];
    let unspent_live = fixture.block_two_outputs[0];
    let spent = fixture.spent_in_block_three;
    let never_created = TransparentOutPoint::new(txid(0xee, 0), 0);

    // AllOutpoints preserves request order and duplicates.
    let all_statuses = reader
        .outpoint_spend_statuses(
            vec![
                unspent_settled,
                spent,
                unspent_settled,
                unspent_live,
                never_created,
            ],
            SpendStatusReadEnd::AllOutpoints,
        )
        .await?;
    assert_eq!(
        all_statuses,
        vec![
            TransparentOutpointSpendStatus::Unspent,
            fixture.spent_status_at_three(),
            TransparentOutpointSpendStatus::Unspent,
            TransparentOutpointSpendStatus::Unspent,
            TransparentOutpointSpendStatus::NotFound,
        ]
    );

    // FirstNotFound returns no statuses after the first NotFound.
    assert_eq!(
        reader
            .outpoint_spend_statuses(
                vec![never_created, unspent_settled, spent],
                SpendStatusReadEnd::FirstNotFound,
            )
            .await?,
        vec![TransparentOutpointSpendStatus::NotFound]
    );
    assert_eq!(
        reader
            .outpoint_spend_statuses(
                vec![unspent_settled, spent, never_created, unspent_live],
                SpendStatusReadEnd::FirstNotFound,
            )
            .await?,
        vec![
            TransparentOutpointSpendStatus::Unspent,
            fixture.spent_status_at_three(),
            TransparentOutpointSpendStatus::NotFound,
        ]
    );

    // Reorg invalidates empty outpoint_spend_statuses as well.
    let replacement = fixture
        .chain
        .fork_at(fixture.block_two.height)?
        .extend_blocks(2);
    harness.replace_live_blocks(&replacement, fixture.block_two.height)?;
    let invalidated = reader
        .outpoint_spend_statuses(Vec::new(), SpendStatusReadEnd::FirstNotFound)
        .await;
    ensure!(
        matches!(invalidated, Err(StorageReadError::ReaderInvalidated { .. })),
        "empty spend statuses on invalidated reader must return ReaderInvalidated, got {invalidated:?}"
    );
    Ok(())
}

#[tokio::test(flavor = "multi_thread")]
#[ignore = "requires ZINDER_TEST_POSTGRES_DATABASE_URL"]
async fn historical_pin_reads_past_tip_and_invalidates_when_settled() -> eyre::Result<()> {
    let fixture = ThreeBlockWalletFixture::build()?;
    let mut harness = PostgresReaderHarness::publish(
        &CanonicalBaseline::new(&fixture.chain).with_settled_tip(fixture.block_one.height),
        &sample_regtest_upgrade_activations(),
    )?;
    let tip_reader = harness.wallet_reader()?;
    let pin_two_reader = harness.wallet_reader_at_tip(fixture.block_two)?;
    let primary = primary_lock();

    // At block 2, block 3's spend and output have not happened yet:
    // 2 outputs from block 1 + 2 outputs from block 2 = 4 outputs, all unspent.
    assert_eq!(
        pin_two_reader.total_address_balance(vec![primary]).await?,
        4 * OUTPUT_ZAT
    );
    assert_eq!(
        pin_two_reader
            .outpoint_spend_statuses(
                vec![fixture.spent_in_block_three, fixture.block_three_outputs[0]],
                SpendStatusReadEnd::AllOutpoints,
            )
            .await?,
        vec![
            TransparentOutpointSpendStatus::Unspent,
            TransparentOutpointSpendStatus::NotFound,
        ]
    );
    let pin_two_unspent = pin_two_reader
        .address_unspent_outputs_page_from_height(
            primary,
            BlockHeight::new(1),
            None,
            NonZeroU16::MAX,
        )
        .await?;
    assert_eq!(pin_two_unspent.outputs.len(), 4);
    ensure!(
        pin_two_unspent
            .outputs
            .iter()
            .any(|output| output.outpoint == fixture.spent_in_block_three)
    );
    let pin_two_history = pin_two_reader
        .address_transaction_history_range_page(
            primary,
            BlockHeightRange::inclusive(BlockHeight::new(1), BlockHeight::new(3)),
            None,
            NonZeroU16::MAX,
        )
        .await?;
    assert_eq!(pin_two_history.transactions.len(), 4);

    // At tip 3, block 3's spend and creation are visible.
    assert_eq!(
        tip_reader
            .outpoint_spend_statuses(
                vec![fixture.spent_in_block_three, fixture.block_three_outputs[0]],
                SpendStatusReadEnd::AllOutpoints,
            )
            .await?,
        vec![
            fixture.spent_status_at_three(),
            TransparentOutpointSpendStatus::Unspent,
        ]
    );

    // Advancing settled_tip past block 2 invalidates the historical pin at block 2.
    let extended = fixture.chain.extend_blocks(1);
    harness.append_live_block(&extended, fixture.block_three)?;
    let after_settle = pin_two_reader.total_address_balance(vec![primary]).await;
    ensure!(
        matches!(
            after_settle,
            Err(StorageReadError::ReaderInvalidated { .. })
        ),
        "historical pin below new settled_tip must return ReaderInvalidated, got {after_settle:?}"
    );
    Ok(())
}

fn primary_lock() -> TransparentLockHash {
    TransparentLockHash::of_script_pub_key(PRIMARY_SCRIPT)
}

fn secondary_lock() -> TransparentLockHash {
    TransparentLockHash::of_script_pub_key(SECONDARY_SCRIPT)
}

fn add_output_tx(
    chain: ChainFixture,
    block: &FixtureBlock,
    tx_index: u32,
    txid: TransactionId,
    script_pub_key: &[u8],
) -> ChainFixture {
    let raw = format!("wallet-reader-tx-{}-{}", block.height.value(), tx_index).into_bytes();
    let mut updated = chain.with_transaction_rows(FixtureTransactionRows::from_raw_transaction(
        txid,
        block.height,
        block.hash,
        tx_index,
        raw,
    ));
    updated = updated.with_address_output_index(TransparentUnspentOutput::new(
        script_pub_key.to_vec(),
        TransparentOutPoint::new(txid, 0),
        OUTPUT_ZAT,
        block.height,
        block.hash,
    ));
    updated
}

fn txid(prefix: u8, index: u32) -> TransactionId {
    let mut bytes = [prefix; 32];
    bytes[28..].copy_from_slice(&index.to_be_bytes());
    TransactionId::from_bytes(bytes)
}

fn fixture_block(chain: &ChainFixture, height: u32) -> eyre::Result<FixtureBlock> {
    chain
        .block_at(BlockHeight::new(height))
        .cloned()
        .ok_or_else(|| eyre!("the fixture has no block at height {height}"))
}

fn page_size(count: u16) -> eyre::Result<NonZeroU16> {
    NonZeroU16::new(count).ok_or_else(|| eyre!("page size must be non-zero"))
}
