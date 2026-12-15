//! Logical-byte accounting and bounded durable-read memoization for wallet transitions.

use std::{collections::BTreeMap, num::NonZeroU64};

use crate::{WalletProjectionRowFamily, WalletTransitionError};

/// Largest permitted in-process logical-byte plan for one wallet transition.
///
/// Each caller selects a nonzero ceiling no larger than this. A transition
/// keeps the final key and value of each distinct row it touches and
/// publishes exactly those rows, followed by the control record, in one
/// atomic batch. The planner accounts each such row twice, once in its plan
/// and once in that batch, plus the control record. The rows it remembers
/// from durable reads use only what that leaves of the ceiling, and are
/// dropped before the batch is built.
pub const MAX_WALLET_PROJECTION_TRANSITION_LOGICAL_BYTES: u64 = 1024 * 1024 * 1024;

/// Fixed logical byte sizes of reorg-undo framing and key fields in `rows.rs`.
pub(crate) const BLOCK_HEIGHT_KEY_BYTES: u64 = 4;
pub(crate) const OUTPOINT_KEY_BYTES: u64 = 36;
pub(crate) const ADDRESS_TRANSACTION_KEY_BYTES: u64 = 40;
pub(crate) const DISPLACED_OUTPUT_PREFIX_BYTES: u64 = OUTPOINT_KEY_BYTES + 4;
pub(crate) const REORG_UNDO_FIXED_VALUE_BYTES: u64 = 32 + 32 + (2 + 8 + 32) * 2 + 12;

/// Fraction divisor (`unused_bytes / UNDO_PREFETCH_BUDGET_DIVISOR`) of the
/// remaining transition logical-byte budget permitted for transient
/// `reorg_undo` batch prefetching.
pub(crate) const UNDO_PREFETCH_BUDGET_DIVISOR: u64 = 4;

/// Initial small window length for adaptive `reorg_undo` batch prefetching
/// before real row sizes are observed.
pub(crate) const INITIAL_UNDO_PREFETCH_WINDOW: usize = 4;

/// Maximum window length for adaptive `reorg_undo` batch prefetching so a
/// sudden row-size spike cannot materialize an unbounded batch.
pub(crate) const MAX_UNDO_PREFETCH_WINDOW: usize = 64;

/// Estimated retained bytes per prefetched `(WalletReorgUndo, Vec<u8>)` entry
/// used to cap `read_reorg_undos` batches before real rows are seen.
///
/// Accounts for fixed encoded framing
/// (`BLOCK_HEIGHT_KEY_BYTES + REORG_UNDO_FIXED_VALUE_BYTES`), the in-memory
/// `WalletReorgUndo` struct, and typical per-block entry vectors.
pub(crate) const ESTIMATED_LOADED_UNDO_PREFETCH_BYTES: u64 = 512;

/// Estimated retained bytes per prefetched `WalletReorgUndo` entry used to cap
/// `inspect_reorg_undos` lookahead windows during `WalletUndoSuffixCheck::Full`
/// before real rows are seen.
pub(crate) const ESTIMATED_INSPECTED_UNDO_PREFETCH_BYTES: u64 = 384;

/// Validates that `max_logical_bytes` does not exceed
/// [`MAX_WALLET_PROJECTION_TRANSITION_LOGICAL_BYTES`].
pub fn validate_transition_logical_byte_limit<E>(
    max_logical_bytes: NonZeroU64,
) -> Result<u64, WalletTransitionError<E>> {
    let requested_bytes = max_logical_bytes.get();
    if requested_bytes > MAX_WALLET_PROJECTION_TRANSITION_LOGICAL_BYTES {
        return Err(WalletTransitionError::InvalidLogicalByteLimit {
            requested_bytes,
            maximum_bytes: MAX_WALLET_PROJECTION_TRANSITION_LOGICAL_BYTES,
        });
    }
    Ok(requested_bytes)
}

/// Computes the accounted logical byte size of one row key and optional encoded
/// value.
pub fn logical_entry_bytes<E>(
    key: &[u8],
    encoded_value: Option<&[u8]>,
) -> Result<u64, WalletTransitionError<E>> {
    let key_bytes = u64::try_from(key.len())
        .map_err(|_| WalletTransitionError::LogicalByteAccountingOverflow)?;
    let value_bytes = encoded_value.map_or(Ok(0), |encoded| {
        u64::try_from(encoded.len())
            .map_err(|_| WalletTransitionError::LogicalByteAccountingOverflow)
    })?;
    checked_transition_bytes(key_bytes, value_bytes)
}

/// Adds two logical byte counts with overflow rejection.
pub fn checked_transition_bytes<E>(left: u64, right: u64) -> Result<u64, WalletTransitionError<E>> {
    left.checked_add(right)
        .ok_or(WalletTransitionError::LogicalByteAccountingOverflow)
}

/// Logical bytes that one transition holds against its limit before its write.
///
/// The plan keeps one final entry per distinct row it touches, and the batch
/// that publishes it copies those entries, so each entry counts twice.
/// In-progress block undo header and displaced-output entries reserve their
/// overlay and batch share while the block is planned before entering the
/// `reorg_undo` overlay entry. The control record joins the batch last and
/// counts once.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct WalletTransitionByteAccounting {
    limit: u64,
    /// Key and final value bytes of every distinct row the plan touches.
    overlay: u64,
    /// Staged key/value bytes for the in-progress block's `reorg_undo` entry.
    staged_undo: u64,
    control: u64,
}

impl WalletTransitionByteAccounting {
    /// Starts accounting against `limit` logical bytes.
    #[must_use]
    pub const fn new(limit: u64) -> Self {
        Self {
            limit,
            overlay: 0,
            staged_undo: 0,
            control: 0,
        }
    }

    /// Accounts for a put into the transition overlay.
    pub fn reserve_put<E>(
        &mut self,
        key: &[u8],
        encoded_bytes: &[u8],
        previous_overlay: Option<&Option<Vec<u8>>>,
    ) -> Result<(), WalletTransitionError<E>> {
        self.replace_overlay_entry(key, previous_overlay, Some(encoded_bytes))
    }

    /// Accounts for a delete in the transition overlay.
    pub fn reserve_delete<E>(
        &mut self,
        key: &[u8],
        previous_overlay: Option<&Option<Vec<u8>>>,
    ) -> Result<(), WalletTransitionError<E>> {
        self.replace_overlay_entry(key, previous_overlay, None)
    }

    /// Reserves `additional_bytes` for the in-progress block's `reorg_undo` entry.
    pub fn reserve_staged_undo<E>(
        &mut self,
        additional_bytes: u64,
    ) -> Result<(), WalletTransitionError<E>> {
        let next_staged = checked_transition_bytes(self.staged_undo, additional_bytes)?;
        self.ensure_within_limit(self.overlay, next_staged, self.control)?;
        self.staged_undo = next_staged;
        Ok(())
    }

    /// Releases staged in-progress block undo bytes once the `reorg_undo` row
    /// enters the overlay.
    pub const fn clear_staged_undo(&mut self) {
        self.staged_undo = 0;
    }

    /// Accounts for the updated singleton control record.
    pub fn reserve_control<E>(
        &mut self,
        key: &[u8],
        encoded_control: &[u8],
    ) -> Result<(), WalletTransitionError<E>> {
        let control_bytes = logical_entry_bytes(key, Some(encoded_control))?;
        self.ensure_within_limit(self.overlay, self.staged_undo, control_bytes)?;
        self.control = control_bytes;
        Ok(())
    }

    fn replace_overlay_entry<E>(
        &mut self,
        key: &[u8],
        previous_overlay: Option<&Option<Vec<u8>>>,
        next_overlay_bytes: Option<&[u8]>,
    ) -> Result<(), WalletTransitionError<E>> {
        let previous_overlay_bytes = match previous_overlay {
            Some(previous) => logical_entry_bytes(key, previous.as_deref())?,
            None => 0,
        };
        let next_overlay_entry_bytes = logical_entry_bytes(key, next_overlay_bytes)?;
        let next_overlay_bytes = self
            .overlay
            .checked_sub(previous_overlay_bytes)
            .ok_or(WalletTransitionError::LogicalByteAccountingOverflow)?;
        let next_overlay_bytes =
            checked_transition_bytes(next_overlay_bytes, next_overlay_entry_bytes)?;
        self.ensure_within_limit(next_overlay_bytes, self.staged_undo, self.control)?;
        self.overlay = next_overlay_bytes;
        Ok(())
    }

    fn ensure_within_limit<E>(
        &self,
        overlay_bytes: u64,
        staged_undo_bytes: u64,
        control_bytes: u64,
    ) -> Result<(), WalletTransitionError<E>> {
        let combined_overlay = checked_transition_bytes(overlay_bytes, staged_undo_bytes)?;
        let planned_and_batched_bytes = combined_overlay
            .checked_mul(2)
            .ok_or(WalletTransitionError::LogicalByteAccountingOverflow)?;
        let required_bytes = checked_transition_bytes(planned_and_batched_bytes, control_bytes)?;
        if required_bytes > self.limit {
            return Err(WalletTransitionError::LogicalByteLimitExceeded {
                limit_bytes: self.limit,
                required_bytes,
            });
        }
        Ok(())
    }

    /// Bytes the planned rows and their batch hold against the limit.
    #[must_use]
    pub const fn accounted_bytes(&self) -> u64 {
        self.overlay
            .saturating_add(self.staged_undo)
            .saturating_mul(2)
            .saturating_add(self.control)
    }

    /// Bytes of the limit that the planned rows and their batch leave unused.
    #[must_use]
    pub const fn unused_bytes(&self) -> u64 {
        self.limit.saturating_sub(self.accounted_bytes())
    }
}

pub(crate) type OverlayKey = (WalletProjectionRowFamily, Vec<u8>);

/// Durable rows, or their absence, that one plan has read and not yet written.
///
/// The memo holds only the bytes that the plan's rows and their batch leave of
/// its logical-byte limit, and forgets every read when they need that room, so
/// it never changes which plans the limit refuses.
#[derive(Debug, Default)]
pub struct WalletDurableReadMemo {
    rows: BTreeMap<OverlayKey, Option<Vec<u8>>>,
    logical_bytes: u64,
}

impl WalletDurableReadMemo {
    /// Returns the remembered durable observation for `key`, if present.
    #[must_use]
    pub fn get(&self, key: &(WalletProjectionRowFamily, Vec<u8>)) -> Option<&Option<Vec<u8>>> {
        self.rows.get(key)
    }

    /// Returns the logical bytes currently held by this memo.
    #[must_use]
    pub const fn logical_bytes(&self) -> u64 {
        self.logical_bytes
    }

    /// Remembers one durable read if the memo still fits in `available_bytes`.
    pub fn remember<E>(
        &mut self,
        key: (WalletProjectionRowFamily, Vec<u8>),
        encoded: Option<&[u8]>,
        available_bytes: u64,
    ) -> Result<(), WalletTransitionError<E>> {
        let entry_bytes = logical_entry_bytes(&key.1, encoded)?;
        let next_bytes = checked_transition_bytes(self.logical_bytes, entry_bytes)?;
        if next_bytes <= available_bytes {
            self.rows.insert(key, encoded.map(<[u8]>::to_vec));
            self.logical_bytes = next_bytes;
        }
        Ok(())
    }

    /// Forgets the read of `key`, which the plan now writes, and forgets every
    /// read if the memo still does not fit in `available_bytes`.
    pub fn release_for_write<E>(
        &mut self,
        key: &(WalletProjectionRowFamily, Vec<u8>),
        available_bytes: u64,
    ) -> Result<(), WalletTransitionError<E>> {
        if let Some(encoded) = self.rows.remove(key) {
            let entry_bytes = logical_entry_bytes(&key.1, encoded.as_deref())?;
            self.logical_bytes = self
                .logical_bytes
                .checked_sub(entry_bytes)
                .ok_or(WalletTransitionError::LogicalByteAccountingOverflow)?;
        }
        self.trim_to_available(available_bytes);
        Ok(())
    }

    /// Clears the memo if it exceeds `available_bytes`.
    pub fn trim_to_available(&mut self, available_bytes: u64) {
        if self.logical_bytes > available_bytes {
            *self = Self::default();
        }
    }
}
