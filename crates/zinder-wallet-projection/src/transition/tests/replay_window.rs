//! Replay windows batch the reads of many blocks without changing the plan.

use std::cell::Cell;

use super::*;
use crate::transition::store::read_encoded_via_typed_reads;

/// Delegates to an in-memory store and counts the calls that reach it, as a
/// database-backed store would count round trips.
struct CountingStore<'a> {
    inner: &'a InMemoryWalletTransitionStore,
    batched: bool,
    calls: Cell<usize>,
}

impl<'a> CountingStore<'a> {
    const fn new(inner: &'a InMemoryWalletTransitionStore, batched: bool) -> Self {
        Self {
            inner,
            batched,
            calls: Cell::new(0),
        }
    }

    fn call(&self) -> &'a InMemoryWalletTransitionStore {
        self.calls.set(self.calls.get() + 1);
        self.inner
    }
}

impl WalletTransitionRead for CountingStore<'_> {
    type Error = InMemoryStoreError;

    fn prefers_batched_reads(&self) -> bool {
        self.batched
    }

    fn read_unspent_output(
        &self,
        key: WalletOutpointKey,
    ) -> Result<Option<StoredWalletUnspentOutput>, Self::Error> {
        self.call().read_unspent_output(key)
    }

    fn read_unspent_outputs(
        &self,
        keys: &[WalletOutpointKey],
    ) -> Result<Vec<Option<StoredWalletUnspentOutput>>, Self::Error> {
        self.call().read_unspent_outputs(keys)
    }

    fn read_unspent_output_by_address(
        &self,
        key: WalletAddressUnspentOutputKey,
    ) -> Result<bool, Self::Error> {
        self.call().read_unspent_output_by_address(key)
    }

    fn read_unspent_outputs_by_address(
        &self,
        keys: &[WalletAddressUnspentOutputKey],
    ) -> Result<Vec<bool>, Self::Error> {
        self.call().read_unspent_outputs_by_address(keys)
    }

    fn read_spent_output(
        &self,
        key: WalletOutpointKey,
    ) -> Result<Option<StoredWalletSpentOutput>, Self::Error> {
        self.call().read_spent_output(key)
    }

    fn read_spent_outputs(
        &self,
        keys: &[WalletOutpointKey],
    ) -> Result<Vec<Option<StoredWalletSpentOutput>>, Self::Error> {
        self.call().read_spent_outputs(keys)
    }

    fn read_address_transaction(
        &self,
        key: WalletAddressTransactionKey,
    ) -> Result<Option<TransactionId>, Self::Error> {
        self.call().read_address_transaction(key)
    }

    fn read_address_transactions(
        &self,
        keys: &[WalletAddressTransactionKey],
    ) -> Result<Vec<Option<TransactionId>>, Self::Error> {
        self.call().read_address_transactions(keys)
    }

    fn read_address_balance(
        &self,
        address: TransparentLockHash,
    ) -> Result<Option<WalletAddressBalance>, Self::Error> {
        self.call().read_address_balance(address)
    }

    fn read_address_balances(
        &self,
        addresses: &[TransparentLockHash],
    ) -> Result<Vec<Option<WalletAddressBalance>>, Self::Error> {
        self.call().read_address_balances(addresses)
    }

    fn read_reorg_undo(&self, height: BlockHeight) -> Result<Option<WalletReorgUndo>, Self::Error> {
        self.call().read_reorg_undo(height)
    }

    fn read_reorg_undos(
        &self,
        heights: &[BlockHeight],
    ) -> Result<Vec<Option<WalletReorgUndo>>, Self::Error> {
        self.call().read_reorg_undos(heights)
    }

    fn inspect_reorg_undos(
        &self,
        heights: &[BlockHeight],
    ) -> Result<Vec<Option<WalletReorgUndo>>, Self::Error> {
        self.call().inspect_reorg_undos(heights)
    }

    fn read_encoded(
        &self,
        family: WalletProjectionRowFamily,
        key: &[u8],
    ) -> Result<Option<Vec<u8>>, WalletTransitionError<Self::Error>> {
        read_encoded_via_typed_reads(self.call(), family, key)
    }

    fn reorg_undo_logical_bytes(&self) -> Result<u64, Self::Error> {
        self.call().reorg_undo_logical_bytes()
    }

    fn read_block_hash(&self, height: BlockHeight) -> Result<Option<WalletBlockHash>, Self::Error> {
        self.call().read_block_hash(height)
    }

    fn read_block_hashes(
        &self,
        heights: &[BlockHeight],
    ) -> Result<Vec<Option<WalletBlockHash>>, Self::Error> {
        self.call().read_block_hashes(heights)
    }

    fn read_control(&self) -> Result<WalletStoreControlRecord, Self::Error> {
        self.call().read_control()
    }
}

fn block_hash_bytes(height: u32) -> [u8; 32] {
    let mut bytes = [0x5c; 32];
    bytes[..4].copy_from_slice(&height.to_be_bytes());
    bytes
}

fn coinbase_txid(height: u32) -> TransactionId {
    let mut bytes = [0xc0; 32];
    bytes[..4].copy_from_slice(&height.to_be_bytes());
    TransactionId::from_bytes(bytes)
}

/// Blocks `101..=last`, each paying two outputs from its coinbase and, from
/// block 102 on, spending the previous block's first output and, from block
/// 112 on, the second output of the block ten below.
fn spend_chain(last: u32) -> Vec<ValidatedCanonicalBlockReplay> {
    let mut blocks = Vec::new();
    for height in 101..=last {
        let coinbase = test_tx(
            coinbase_txid(height),
            true,
            vec![TransparentInputFact::new(
                0,
                TransparentOutPoint::COINBASE_SENTINEL,
            )],
            vec![
                TransparentOutputFact::script(0, 1_000, [0x76, 0x0a]),
                TransparentOutputFact::script(1, 500, [0x76, 0x0b]),
            ],
        );
        let mut transactions = vec![coinbase];
        if height >= 102 {
            let mut inputs = vec![TransparentInputFact::new(
                0,
                TransparentOutPoint::new(coinbase_txid(height - 1), 0),
            )];
            if height >= 112 {
                inputs.push(TransparentInputFact::new(
                    1,
                    TransparentOutPoint::new(coinbase_txid(height - 10), 1),
                ));
            }
            let mut spend_txid = [0xd0; 32];
            spend_txid[..4].copy_from_slice(&height.to_be_bytes());
            transactions.push(test_tx(
                TransactionId::from_bytes(spend_txid),
                false,
                inputs,
                vec![TransparentOutputFact::script(0, 900, [0x76, 0x0c])],
            ));
        }
        blocks.push(test_replay_block(
            height,
            block_hash_bytes(height - 1),
            block_hash_bytes(height),
            transactions,
        ));
    }
    blocks
}

fn plan_range(
    store: &CountingStore<'_>,
    blocks: &[ValidatedCanonicalBlockReplay],
    max_logical_bytes: u64,
) -> Result<PlannedWalletTransition, Box<dyn std::error::Error>> {
    let control = store.inner.control.clone();
    let limits =
        WalletTransitionPlanLimits::new(NonZeroU64::new(max_logical_bytes).ok_or("nonzero limit")?);
    let mut planner = WalletTransitionPlanner::from_control(store, &control, limits)?;
    let first = blocks.first().ok_or("empty range")?;
    let last = blocks.last().ok_or("empty range")?;
    planner.apply_replay_range(
        BlockHeightRange::inclusive(
            first.facts().block_header.height,
            replay_block_id(last).height,
        ),
        blocks.iter().cloned().map(Ok),
    )?;
    Ok(planner.finish(WalletProjectionSourcePosition::new(
        ChainEpochId::new(1),
        replay_block_id(last),
        2,
    ))?)
}

#[test]
fn replay_windows_batch_reads_without_changing_the_plan() -> Result<(), Box<dyn std::error::Error>>
{
    let checkpoint = test_replay_block(100, [0x99; 32], block_hash_bytes(100), Vec::new());
    let checkpoint_tip = replay_block_id(&checkpoint);
    let mut store = InMemoryWalletTransitionStore::new_checkpointed(
        ChainEpochId::new(1),
        checkpoint_tip,
        sequence_digest_of(&[&checkpoint])?,
        64,
    )?;
    let chain = spend_chain(140);
    let (durable, replayed) = chain.split_at(10);
    let durable_tip = replay_block_id(durable.last().ok_or("empty durable prefix")?);
    let mut durable_sequence = vec![&checkpoint];
    durable_sequence.extend(durable);
    apply_wallet_transition(
        &mut store,
        WalletTransitionRequest {
            rollback_range: None,
            replay_range: BlockHeightRange::inclusive(BlockHeight::new(101), durable_tip.height),
            replay_rows: durable.iter().cloned().map(Ok),
            expected_tip: durable_tip,
            expected_sequence_digest: sequence_digest_of(&durable_sequence)?,
            resulting_settled_tip: durable_tip,
            resulting_source_position: WalletProjectionSourcePosition::new(
                ChainEpochId::new(1),
                durable_tip,
                1,
            ),
            undo_suffix_check: WalletUndoSuffixCheck::Full,
            limits: transition_limits()?,
        },
    )?;

    let row_by_row = CountingStore::new(&store, false);
    let expected = plan_range(&row_by_row, replayed, 64 * 1024 * 1024)?;
    assert!(row_by_row.calls.get() > replayed.len() * 4);

    let batched = CountingStore::new(&store, true);
    let windowed = plan_range(&batched, replayed, 64 * 1024 * 1024)?;
    assert_eq!(windowed.encoded_rows(), expected.encoded_rows());
    assert_eq!(windowed.ready_evidence, expected.ready_evidence);
    // One window covers the range: one batch per output family, address
    // family, block hash, and reorg undo.
    assert_eq!(batched.calls.get(), 7);

    // A limit just above what the plan needs leaves little room for the
    // memo, so the range splits into several windows, and the blocks whose
    // rows the memo cannot keep read them block by block.
    let constrained = CountingStore::new(&store, true);
    let tight_limit = expected.logical_bytes.accounted_bytes() + 8 * 1024;
    let split = plan_range(&constrained, replayed, tight_limit)?;
    assert_eq!(split.encoded_rows(), expected.encoded_rows());
    assert_eq!(split.ready_evidence, expected.ready_evidence);
    assert!(constrained.calls.get() > batched.calls.get());
    assert!(constrained.calls.get() < row_by_row.calls.get());
    Ok(())
}
