//! Batched reads for a window of replayed blocks.
//!
//! A store that prefers batched reads answers each read with a database round
//! trip. Prefetching block by block costs several round trips per block, so
//! [`WalletTransitionPlanner::apply_replay_range`] reads ahead: it takes the
//! next replays whose reads fit in the memo and reads the rows they need in
//! one batch per row family. Those blocks then find every row they read in the
//! memo. A block whose rows the memo could not keep falls back to the
//! per-block prefetch, so the window changes how many reads reach the store,
//! never what the plan reads or writes.

use std::{
    collections::{BTreeMap, BTreeSet, VecDeque},
    iter::Peekable,
};

use zinder_canonical_facts::ValidatedCanonicalBlockReplay;
use zinder_core::BlockHeight;

use super::{AddressPrefetchKeys, WalletTransitionPlanner, collect_block_outpoints};
use crate::{WalletProjectionRowFamily, WalletTransitionError, WalletTransitionRead};

/// Divisor of the unused logical-byte room that one window may fill with
/// remembered reads.
///
/// Applying the window then takes room from the plan, which counts each
/// written row twice. Most remembered reads are rows the window writes, which
/// leave the memo as they are written. An eighth of the room keeps the memo
/// smaller than the room the window's writes leave, so the memo is not dropped
/// while the window it was read for is applied.
const REPLAY_WINDOW_BUDGET_DIVISOR: u64 = 8;

/// Most replays one window holds ahead of the block being applied.
const MAX_REPLAY_WINDOW_BLOCKS: usize = 256;

/// Estimated remembered bytes per transparent input or output of a replay:
/// its outpoint in both output families, its address index row, its address
/// balance, and its address transaction row.
const ESTIMATED_PREFETCH_BYTES_PER_TRANSPARENT_ROW: u64 = 384;

/// Estimated remembered bytes per replayed block: its block-hash row and its
/// reorg-undo absence.
const ESTIMATED_PREFETCH_BYTES_PER_BLOCK: u64 = 64;

pub(super) type ReplayEntry<E> = Result<ValidatedCanonicalBlockReplay, E>;

impl<S: WalletTransitionRead> WalletTransitionPlanner<'_, S> {
    /// Moves the next replays from `replay_rows` into the empty `window` and
    /// prefetches what they read.
    ///
    /// Without batched reads the window holds one replay, which keeps a lazy
    /// replay source lazy. A failed entry ends the window, so failures surface
    /// in replay order.
    pub(super) fn fill_replay_window<I>(
        &mut self,
        replay_rows: &mut Peekable<I>,
        window: &mut VecDeque<ReplayEntry<S::Error>>,
    ) -> Result<(), WalletTransitionError<S::Error>>
    where
        I: Iterator<Item = ReplayEntry<S::Error>>,
    {
        if !self.remember_durable_reads || !self.store.prefers_batched_reads() {
            window.extend(replay_rows.next());
            return Ok(());
        }
        let budget = self
            .logical_bytes
            .unused_bytes()
            .saturating_sub(self.durable_reads.logical_bytes())
            / REPLAY_WINDOW_BUDGET_DIVISOR;
        let mut estimated_bytes = 0_u64;
        while window.len() < MAX_REPLAY_WINDOW_BLOCKS {
            let Some(next_entry) = replay_rows.peek() else {
                break;
            };
            let entry_bytes = next_entry
                .as_ref()
                .map_or(0, estimated_replay_prefetch_bytes);
            let next_estimate = estimated_bytes.saturating_add(entry_bytes);
            if !window.is_empty() && next_estimate > budget {
                break;
            }
            estimated_bytes = next_estimate;
            let Some(entry) = replay_rows.next() else {
                break;
            };
            let failed = entry.is_err();
            window.push_back(entry);
            if failed {
                break;
            }
        }
        self.prefetch_replay_window(window)
    }

    fn prefetch_replay_window(
        &mut self,
        window: &VecDeque<ReplayEntry<S::Error>>,
    ) -> Result<(), WalletTransitionError<S::Error>> {
        let replays: Vec<&ValidatedCanonicalBlockReplay> = window
            .iter()
            .map_while(|entry| entry.as_ref().ok())
            .collect();
        if replays.is_empty() {
            return Ok(());
        }
        let mut spent_set = BTreeSet::new();
        let mut created_set = BTreeSet::new();
        for replay in &replays {
            let (spent, created) = collect_block_outpoints(replay.facts());
            spent_set.extend(spent);
            created_set.extend(created);
        }
        self.prefetch_block_outpoints(&spent_set, &created_set)?;

        let mut keys = AddressPrefetchKeys::default();
        let mut created_earlier = BTreeMap::new();
        for replay in &replays {
            let facts = replay.facts();
            self.collect_block_address_keys(
                facts,
                facts.block_header.height,
                &mut created_earlier,
                &mut keys,
            );
        }
        self.prefetch_collected_address_sets(
            keys.unspent_by_address,
            keys.balance_addresses,
            keys.address_transactions,
        )?;

        let heights: Vec<BlockHeight> = replays
            .iter()
            .map(|replay| replay.facts().block_header.height)
            .collect();
        self.prefetch_block_hashes(&heights)?;
        self.prefetch_reorg_undo_absence(&heights)
    }

    /// Remembers the block-hash rows at `heights`, whose absence each replayed
    /// block checks before it writes its own.
    fn prefetch_block_hashes(
        &mut self,
        heights: &[BlockHeight],
    ) -> Result<(), WalletTransitionError<S::Error>> {
        let missing: Vec<BlockHeight> = heights
            .iter()
            .copied()
            .filter(|height| {
                !self.has_cached_row(
                    WalletProjectionRowFamily::BlockHashByHeight,
                    &height.value().to_be_bytes(),
                )
            })
            .collect();
        if missing.is_empty() {
            return Ok(());
        }
        let fetched = self
            .store
            .read_block_hashes(&missing)
            .map_err(WalletTransitionError::Store)?;
        if fetched.len() != missing.len() {
            return Err(WalletTransitionError::Rejected {
                reason: "wallet store returned mismatched block hash batch length",
            });
        }
        self.count_batched_point_reads(missing.len());
        for (height, maybe_block_hash) in missing.iter().zip(fetched) {
            let encoded = maybe_block_hash.map(|block_hash| block_hash.encode_value());
            self.remember_prefetched_row(
                WalletProjectionRowFamily::BlockHashByHeight,
                height.value().to_be_bytes().to_vec(),
                encoded.as_ref().map(<[u8; 32]>::as_slice),
            )?;
        }
        Ok(())
    }

    /// Remembers which retained heights in `heights` have no reorg-undo row,
    /// as each replayed block checks before it writes its own.
    ///
    /// A present row is not remembered: the plan writes or deletes every undo
    /// row it reads, so a copy would only take room.
    fn prefetch_reorg_undo_absence(
        &mut self,
        heights: &[BlockHeight],
    ) -> Result<(), WalletTransitionError<S::Error>> {
        let missing: Vec<BlockHeight> = heights
            .iter()
            .copied()
            .filter(|height| {
                *height > self.settled_tip.height
                    && !self.has_cached_row(
                        WalletProjectionRowFamily::ReorgUndo,
                        &height.value().to_be_bytes(),
                    )
            })
            .collect();
        if missing.is_empty() {
            return Ok(());
        }
        let fetched = self
            .store
            .inspect_reorg_undos(&missing)
            .map_err(WalletTransitionError::Store)?;
        if fetched.len() != missing.len() {
            return Err(WalletTransitionError::Rejected {
                reason: "wallet store returned mismatched reorg undo batch length",
            });
        }
        self.count_batched_point_reads(missing.len());
        for (height, maybe_undo) in missing.iter().zip(fetched) {
            if maybe_undo.is_none() {
                self.remember_prefetched_row(
                    WalletProjectionRowFamily::ReorgUndo,
                    height.value().to_be_bytes().to_vec(),
                    None,
                )?;
            }
        }
        Ok(())
    }
}

fn estimated_replay_prefetch_bytes(replay: &ValidatedCanonicalBlockReplay) -> u64 {
    let transparent_rows = replay
        .facts()
        .transactions
        .iter()
        .map(|transaction| {
            transaction.transparent_inputs.len()
                + transaction.post_quantum_inputs.len()
                + transaction.transparent_outputs.len()
        })
        .fold(0_usize, usize::saturating_add);
    u64::try_from(transparent_rows)
        .unwrap_or(u64::MAX)
        .saturating_mul(ESTIMATED_PREFETCH_BYTES_PER_TRANSPARENT_ROW)
        .saturating_add(ESTIMATED_PREFETCH_BYTES_PER_BLOCK)
}
