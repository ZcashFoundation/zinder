//! The canonical writer scenario every pre-reset source fixture starts from.
//!
//! The scenario is ported from the format-gate experiments: it seals one
//! settled segment, keeps a replaceable live tail, replaces the tip with a
//! branch that spends a script output and a post-quantum output, completes a
//! Sapling subtree, and records a mempool invalidation. Each family the
//! canonical writer owns therefore holds at least one row written by the
//! production writer.

use eyre::{Result, eyre};
use zinder_core::{
    BlockHeight, CommitmentTreeFrontier, CommitmentTreeFrontiers, CompactBlock,
    CompactSaplingOutput, CompactSaplingSpend, CompactShieldedAction, CompactTransaction,
    CompactTransactionData, MempoolEvictionReason, Network, SUBTREE_LEAF_COUNT, ShieldedProtocol,
    SubtreeRootHash, SubtreeRootIndex, TransactionId, TransparentInputFact, TransparentLock,
    TransparentOutPoint, TransparentSpendFact, TransparentUnspentOutput, UnixTimestampMillis,
};
use zinder_store::{
    CanonicalBuildSubtreeRoot, CanonicalReorgPolicy, DEFAULT_SETTLED_SEGMENT_BLOCKS, MempoolEvent,
    RawBlobRetention,
};
use zinder_testkit::{
    CanonicalBaseline, CanonicalWriterFixture, ChainFixture, FixtureTransactionRows,
    TransparentTestKey, frontier_of_size, sample_regtest_upgrade_activations,
};

const SETTLED: u32 = DEFAULT_SETTLED_SEGMENT_BLOCKS;
/// Visible tip after the live replacement.
pub(super) const TIP: BlockHeight = BlockHeight::new(SETTLED + 2);
/// First block the store retains above its checkpointed history floor.
pub(super) const FIRST_RETAINED: BlockHeight = BlockHeight::new(SETTLED);
/// Reorg window the scenario publishes.
pub(super) const REORG_WINDOW_BLOCKS: u32 = 2;
const FUNDING_ID: TransactionId = TransactionId::from_bytes([1; 32]);
const PAYMENT_ID: TransactionId = TransactionId::from_bytes([3; 32]);

/// The payment spends the first post-quantum output after three script outputs.
pub(super) const POST_QUANTUM_CREDIT: TransparentOutPoint = TransparentOutPoint::new(FUNDING_ID, 3);
/// Post-quantum change follows the payment's script change.
pub(super) const POST_QUANTUM_CHANGE: TransparentOutPoint = TransparentOutPoint::new(PAYMENT_ID, 1);
/// Distinct tags and nonuniform commitment bytes expose field and byte order changes.
pub(super) const POST_QUANTUM_LOCK: TransparentLock = TransparentLock::PostQuantum {
    format: 1,
    scheme: 2,
    commitment: *b"post-quantum-regtest-wallet-lock",
};

/// Seals one segment, replaces the live tip with a transparent spend, and records a mempool event.
pub(super) fn regtest_writer() -> Result<CanonicalWriterFixture> {
    let chain = ChainFixture::new(Network::ZcashRegtest)
        .with_raw_blob_retention(RawBlobRetention::All)
        .extend_blocks(TIP.value());
    let credit_block = chain
        .block_at(BlockHeight::new(SETTLED + 1))
        .ok_or_else(|| eyre!("missing credit block"))?;
    let credit = TransparentUnspentOutput::new(
        TransparentTestKey::from_seed(&[42; 32])?.address_script_bytes(),
        TransparentOutPoint::new(FUNDING_ID, 1),
        50_000,
        credit_block.height,
        credit_block.hash,
    );
    let funding = FixtureTransactionRows::from_raw_transaction(
        credit.outpoint.transaction_id,
        credit.block_height,
        credit.block_hash,
        0,
        [1; 16],
    );
    let tip = chain.block_at(TIP).ok_or_else(|| eyre!("missing tip"))?;
    let displaced = FixtureTransactionRows::coinbase(
        TransactionId::from_bytes([2; 32]),
        TIP,
        tip.hash,
        [2; 16],
    );
    let replacement = spending_branch(&chain, &credit)?;
    // Output indexes must be contiguous. Spending 1 and retaining 2 exposes
    // byte-order changes in both spent and unspent keys.
    let mut history = chain.with_transaction_rows(funding);
    for index in 0..=2 {
        let mut output = credit.clone();
        output.outpoint.output_index = index;
        history = history.with_address_output_index(output);
    }
    let post_quantum = TransparentUnspentOutput::with_lock(
        POST_QUANTUM_LOCK,
        POST_QUANTUM_CREDIT,
        12_000,
        credit.block_height,
        credit.block_hash,
    );
    let history = with_subtrees(
        history
            .with_address_output_index(post_quantum)
            .with_transaction_rows(displaced),
    )?;
    let baseline = CanonicalBaseline::new(&history)
        .through(BlockHeight::new(SETTLED + 1))
        .with_history_floor(BlockHeight::new(SETTLED - 1))
        .with_settled_tip(BlockHeight::new(SETTLED))
        .with_reorg_policy(CanonicalReorgPolicy::new(REORG_WINDOW_BLOCKS)?)
        .with_every_block_tree_state_checkpoints()
        .with_subtree_root(CanonicalBuildSubtreeRoot {
            protocol: ShieldedProtocol::Sapling,
            subtree_index: SubtreeRootIndex::new(1),
            root_hash: SubtreeRootHash::from_bytes([0x18; 32]),
            completing_block_height: BlockHeight::new(SETTLED),
        });
    let mut writer =
        CanonicalWriterFixture::publish(&baseline, &sample_regtest_upgrade_activations())?;
    writer.append_live_block(&history)?;
    writer.replace_live_blocks(&replacement, TIP)?;
    writer.canonical_primary()?.append_mempool_event(
        MempoolEvent::Invalidated {
            transaction_id: TransactionId::from_bytes([4; 32]),
            reason: MempoolEvictionReason::Conflict,
        },
        UnixTimestampMillis::new(1_700_006_400_000),
    )?;
    Ok(writer)
}

fn spending_branch(
    chain: &ChainFixture,
    credit: &TransparentUnspentOutput,
) -> Result<ChainFixture> {
    let branch = chain.fork_at(TIP)?.extend_blocks(1);
    let hash = branch
        .block_at(TIP)
        .ok_or_else(|| eyre!("missing replacement"))?
        .hash;
    let mut payment =
        FixtureTransactionRows::from_raw_transaction(PAYMENT_ID, TIP, hash, 1, [3; 16]);
    // Version 7 numbers each input list independently from zero.
    payment
        .post_quantum_inputs
        .push(TransparentInputFact::new(0, POST_QUANTUM_CREDIT));
    let spend = TransparentSpendFact::new(
        credit.outpoint,
        0,
        PAYMENT_ID,
        1,
        TIP,
        hash,
        credit.value_zat,
        credit.lock_hash(),
        credit.block_height,
        credit.block_hash,
    );
    let change = TransparentUnspentOutput::with_lock(
        credit.lock.clone(),
        TransparentOutPoint::new(PAYMENT_ID, 0),
        30_000,
        TIP,
        hash,
    );
    let post_quantum_change = TransparentUnspentOutput::with_lock(
        POST_QUANTUM_LOCK,
        POST_QUANTUM_CHANGE,
        9_000,
        TIP,
        hash,
    );
    with_subtrees(
        branch
            .with_transaction_rows(FixtureTransactionRows::coinbase(
                TransactionId::from_bytes([5; 32]),
                TIP,
                hash,
                [5; 16],
            ))
            .with_transaction_rows(payment)
            .with_transparent_spend_fact(spend)
            .with_address_output_index(change)
            .with_address_output_index(post_quantum_change),
    )
}

/// Nonempty compact fields with distinct bytes for each pool and transaction.
#[must_use]
pub(super) fn shielded_data(id: TransactionId) -> CompactTransactionData {
    let bytes = id.as_bytes();
    let field = |tag| note_commitment(tag, bytes, bytes[31]);
    let ciphertext = |tag| {
        let mut encrypted_note = [tag; 52];
        encrypted_note[..32].copy_from_slice(&bytes);
        encrypted_note
    };
    let action = |pool: u8| CompactShieldedAction {
        nullifier: field(pool + 0x10),
        commitment: field(pool),
        ephemeral_key: field(pool + 0x20),
        ciphertext: ciphertext(pool + 0x30),
    };
    CompactTransactionData {
        sapling_spends: vec![CompactSaplingSpend {
            nullifier: field(0x11),
        }],
        sapling_outputs: vec![CompactSaplingOutput {
            commitment: field(1),
            ephemeral_key: field(0x21),
            ciphertext: ciphertext(0x31),
        }],
        orchard_actions: vec![action(2)],
        ironwood_actions: vec![action(3)],
        ..CompactTransactionData::default()
    }
}

fn with_subtrees(mut chain: ChainFixture) -> Result<ChainFixture> {
    let settled = BlockHeight::new(SETTLED);
    let hash = chain
        .block_at(settled)
        .ok_or_else(|| eyre!("missing settled block"))?
        .hash;
    let id = TransactionId::from_bytes([6; 32]);
    chain = chain.with_transaction_rows(FixtureTransactionRows::from_raw_transaction(
        id, settled, hash, 0, [6; 16],
    ));
    // The first retained Sapling output completes subtree 1 without building 2^17 leaves.
    let floor = BlockHeight::new(SETTLED - 1);
    let size = 2 * SUBTREE_LEAF_COUNT - 1;
    let mut notes = 0;
    for block in chain
        .compact_block_artifacts()
        .into_iter()
        .filter(|block| block.height() >= floor)
    {
        let mut parts = block.into_parts();
        if parts.block_id.height == settled {
            parts.transactions.push(CompactTransaction {
                index: 0,
                transaction_id: id,
                data: shielded_data(id),
            });
            notes += 1;
        } else if parts.block_id.height == TIP
            && let Some(spend) = parts.transactions.first_mut()
        {
            spend.data = CompactTransactionData {
                transparent_inputs: std::mem::take(&mut spend.data.transparent_inputs),
                transparent_outputs: std::mem::take(&mut spend.data.transparent_outputs),
                ..shielded_data(spend.transaction_id)
            };
            notes += 1;
        }
        parts.chain_metadata.sapling_commitment_tree_size = size + notes;
        parts.chain_metadata.orchard_commitment_tree_size = notes;
        parts.chain_metadata.ironwood_commitment_tree_size = notes;
        chain = chain.with_compact_block_artifact(CompactBlock::new(
            parts.block_id,
            parts.previous_block_hash,
            parts.time,
            parts.transactions,
            parts.chain_metadata,
        )?);
    }
    Ok(chain.with_commitment_tree_frontiers_at(
        floor,
        CommitmentTreeFrontiers::from_validated_parts(
            Some(frontier_of_size(ShieldedProtocol::Sapling, size)?),
            Some(CommitmentTreeFrontier::empty(ShieldedProtocol::Orchard)),
            Some(CommitmentTreeFrontier::empty(ShieldedProtocol::Ironwood)),
        )?,
    ))
}

/// Every value below 2^48 is a canonical field element in the Sapling and
/// Pallas base fields, so the commitments stay valid tree leaves.
const fn note_commitment(pool_tag: u8, hash_bytes: [u8; 32], index: u8) -> [u8; 32] {
    let mut commitment = [0; 32];
    commitment[0] = hash_bytes[0];
    commitment[1] = hash_bytes[1];
    commitment[2] = hash_bytes[2];
    commitment[3] = hash_bytes[3];
    commitment[4] = index;
    commitment[5] = pool_tag;
    commitment
}

/// Tip of the complete-history scenario that materialized views replay.
pub(super) const VIEW_TIP: BlockHeight = BlockHeight::new(5);

/// Publishes five blocks of complete history, funds a script output, replaces
/// the live tip with a branch that spends it, and records a mempool event.
///
/// Materialized views replay canonical history from height one, so they need
/// this short chain instead of the checkpointed scenario above.
pub(super) fn complete_history_writer() -> Result<CanonicalWriterFixture> {
    let chain = ChainFixture::new(Network::ZcashRegtest)
        .with_raw_blob_retention(RawBlobRetention::All)
        .extend_blocks(VIEW_TIP.value());
    let funding_height = BlockHeight::new(3);
    let funding_hash = chain
        .block_at(funding_height)
        .ok_or_else(|| eyre!("missing funding block"))?
        .hash;
    let credit = TransparentUnspentOutput::new(
        TransparentTestKey::from_seed(&[42; 32])?.address_script_bytes(),
        TransparentOutPoint::new(FUNDING_ID, 0),
        50_000,
        funding_height,
        funding_hash,
    );
    let tip_hash = chain
        .block_at(VIEW_TIP)
        .ok_or_else(|| eyre!("missing tip"))?
        .hash;
    let history = chain
        .clone()
        .with_transaction_rows(FixtureTransactionRows::from_raw_transaction(
            FUNDING_ID,
            funding_height,
            funding_hash,
            0,
            [1; 16],
        ))
        .with_address_output_index(credit.clone())
        .with_transaction_rows(FixtureTransactionRows::coinbase(
            TransactionId::from_bytes([2; 32]),
            VIEW_TIP,
            tip_hash,
            [2; 16],
        ));
    let replacement = spending_replacement(&chain, credit)?;
    let baseline = CanonicalBaseline::new(&history)
        .through(BlockHeight::new(VIEW_TIP.value() - 1))
        .with_settled_tip(BlockHeight::new(VIEW_TIP.value() - 2))
        .with_reorg_policy(CanonicalReorgPolicy::new(REORG_WINDOW_BLOCKS)?);
    let mut writer =
        CanonicalWriterFixture::publish(&baseline, &sample_regtest_upgrade_activations())?;
    writer.append_live_block(&history)?;
    writer.replace_live_blocks(&replacement, VIEW_TIP)?;
    writer.canonical_primary()?.append_mempool_event(
        MempoolEvent::Invalidated {
            transaction_id: TransactionId::from_bytes([4; 32]),
            reason: MempoolEvictionReason::Conflict,
        },
        UnixTimestampMillis::new(1_700_006_400_000),
    )?;
    Ok(writer)
}

/// Replaces the complete-history tip with a branch whose payment spends `credit`.
fn spending_replacement(
    chain: &ChainFixture,
    credit: TransparentUnspentOutput,
) -> Result<ChainFixture> {
    let branch = chain.fork_at(VIEW_TIP)?.extend_blocks(1);
    let branch_hash = branch
        .block_at(VIEW_TIP)
        .ok_or_else(|| eyre!("missing replacement"))?
        .hash;
    let spend = TransparentSpendFact::new(
        credit.outpoint,
        0,
        PAYMENT_ID,
        1,
        VIEW_TIP,
        branch_hash,
        credit.value_zat,
        credit.lock_hash(),
        credit.block_height,
        credit.block_hash,
    );
    let change = TransparentUnspentOutput::with_lock(
        credit.lock,
        TransparentOutPoint::new(PAYMENT_ID, 0),
        30_000,
        VIEW_TIP,
        branch_hash,
    );
    Ok(branch
        .with_transaction_rows(FixtureTransactionRows::coinbase(
            TransactionId::from_bytes([5; 32]),
            VIEW_TIP,
            branch_hash,
            [5; 16],
        ))
        .with_transaction_rows(FixtureTransactionRows::from_raw_transaction(
            PAYMENT_ID,
            VIEW_TIP,
            branch_hash,
            1,
            [3; 16],
        ))
        .with_transparent_spend_fact(spend)
        .with_address_output_index(change))
}
