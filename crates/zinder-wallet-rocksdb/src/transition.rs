//! Atomic canonical-event transitions for admitted wallet projections.
//!
//! This module binds `RocksDB` point reads, write-batch publication, WAL sync,
//! and transition footprint metrics to the shared engine-independent planner
//! and storage seam in `zinder_wallet_projection`.

use std::{
    cell::Cell,
    num::NonZeroU64,
    time::{Duration, Instant},
};

use rust_rocksdb::{IteratorMode, WriteBatch, WriteOptions};
use zinder_canonical_facts::{CanonicalBlockFactsSequenceDigest, ValidatedCanonicalBlockReplay};
use zinder_core::{BlockHeight, BlockHeightRange, BlockId, TransactionId, TransparentLockHash};
use zinder_store::{
    BoundedRocksDbOpen, CanonicalEventFence, CanonicalEventKind, CanonicalRetainedEvent,
    CanonicalStoreError, MAX_CANONICAL_INCREMENTAL_REPLAY_BLOCKS,
};
pub use zinder_wallet_projection::{
    MAX_WALLET_PROJECTION_TRANSITION_LOGICAL_BYTES, spending_inputs,
};
use zinder_wallet_projection::{
    PlannedWalletTransition, StoredWalletSpentOutput, StoredWalletUnspentOutput,
    WALLET_STORE_CONTROL_KEY, WalletAddressBalance, WalletAddressTransaction,
    WalletAddressTransactionKey, WalletAddressUnspentOutputKey, WalletBlockHash,
    WalletCanonicalSourceIdentity, WalletOutpointKey, WalletPlannedRows,
    WalletProjectionAccumulator, WalletProjectionBuildState, WalletProjectionDigest,
    WalletProjectionEventCursor, WalletProjectionFamilyRowCounts, WalletProjectionReadyEvidence,
    WalletProjectionRowFamily, WalletProjectionSourcePosition, WalletReorgUndo,
    WalletStoreControlRecord, WalletTransitionByteAccounting, WalletTransitionError,
    WalletTransitionPlanLimits, WalletTransitionPlanner, WalletTransitionRead,
    WalletUndoSuffixCheck, WalletUtxoSetSummary, checked_transition_bytes, logical_entry_bytes,
    plan_wallet_transition, validate_resulting_settled_tip, validate_transition_logical_byte_limit,
};

use crate::store::{
    BLOCK_HASH_BY_HEIGHT_COLUMN_FAMILY, REORG_UNDO_COLUMN_FAMILY,
    TRANSPARENT_ADDRESS_BALANCE_COLUMN_FAMILY, TRANSPARENT_ADDRESS_TRANSACTION_COLUMN_FAMILY,
    TRANSPARENT_SPENT_OUTPUT_COLUMN_FAMILY, TRANSPARENT_UNSPENT_OUTPUT_BY_ADDRESS_COLUMN_FAMILY,
    TRANSPARENT_UNSPENT_OUTPUT_COLUMN_FAMILY, column_family, decode_only_control,
};
use crate::{RocksDbWalletError, RocksDbWalletStore};

#[cfg(test)]
use zinder_testkit::process_crash::crash_point;

#[cfg(not(test))]
const fn crash_point(_name: &str) {}

/// One unit of planner work on a retained reorg-undo row.
#[derive(Clone, Copy)]
enum UndoRowWork {
    DurableRead,
    ValueCopy,
    FullDecode,
}

#[cfg(not(test))]
const fn count_undo_row_work(_column_family_name: &str, _work: UndoRowWork) {}

#[cfg(not(test))]
const fn record_overlay_undo_decodes(_count: u64) {}

/// Undo-row work the planner performed on this thread since the last take.
#[cfg(test)]
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
struct UndoRowWorkCounts {
    durable_reads: u64,
    value_copies: u64,
    full_decodes: u64,
}

#[cfg(test)]
thread_local! {
    static UNDO_ROW_WORK: std::cell::Cell<UndoRowWorkCounts> = const {
        std::cell::Cell::new(UndoRowWorkCounts {
            durable_reads: 0,
            value_copies: 0,
            full_decodes: 0,
        })
    };
}

#[cfg(test)]
fn count_undo_row_work(column_family_name: &str, work: UndoRowWork) {
    if column_family_name != REORG_UNDO_COLUMN_FAMILY {
        return;
    }
    UNDO_ROW_WORK.with(|counts| {
        let mut next = counts.get();
        match work {
            UndoRowWork::DurableRead => next.durable_reads += 1,
            UndoRowWork::ValueCopy => next.value_copies += 1,
            UndoRowWork::FullDecode => next.full_decodes += 1,
        }
        counts.set(next);
    });
}

#[cfg(test)]
fn record_overlay_undo_decodes(count: u64) {
    if count == 0 {
        return;
    }
    UNDO_ROW_WORK.with(|counts| {
        let mut next = counts.get();
        next.full_decodes += count;
        counts.set(next);
    });
}

#[cfg(test)]
fn take_undo_row_work() -> UndoRowWorkCounts {
    UNDO_ROW_WORK.with(std::cell::Cell::take)
}

#[cfg(test)]
thread_local! {
    /// Fails this thread's next transition log sync, for tests of the
    /// failure path.
    static FAIL_NEXT_TRANSITION_SYNC: std::cell::Cell<bool> = const {
        std::cell::Cell::new(false)
    };
}

/// Syncs the wallet's write-ahead log to the disk.
fn sync_transition_log(bounded_open: &BoundedRocksDbOpen) -> Result<(), RocksDbWalletError> {
    #[cfg(test)]
    if FAIL_NEXT_TRANSITION_SYNC.with(|fail| fail.replace(false)) {
        return Err(RocksDbWalletError::AdmissionChanged {
            reason: "injected wallet transition log sync failure",
        });
    }
    bounded_open
        .db
        .flush_wal(true)
        .map_err(|source| RocksDbWalletError::rocksdb("sync wallet transition log", source))
}

#[cfg(not(test))]
const fn durable_read_memo_enabled() -> bool {
    true
}

#[cfg(test)]
thread_local! {
    /// Whether plans on this thread leave their durable-read memo no room.
    static DURABLE_READ_MEMO_DISABLED: std::cell::Cell<bool> = const {
        std::cell::Cell::new(false)
    };
}

#[cfg(test)]
fn durable_read_memo_enabled() -> bool {
    !DURABLE_READ_MEMO_DISABLED.get()
}

/// What one published wallet transition planned, read, and wrote.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
#[non_exhaustive]
pub struct WalletTransitionFootprint {
    /// Logical bytes the transition held against its ceiling, under the rule
    /// [`MAX_WALLET_PROJECTION_TRANSITION_LOGICAL_BYTES`] describes.
    pub accounted_logical_bytes: u64,
    /// Distinct rows the transition wrote or deleted, not counting the
    /// control record.
    pub planned_rows: u64,
    /// Records in the published write batch, including the control record.
    pub batch_records: u64,
    /// Encoded size of the published write batch.
    pub batch_bytes: u64,
    /// Point reads the plan made against the store.
    pub durable_point_reads: u64,
    /// Time the batch write took, without its log sync.
    pub write_duration: Duration,
    /// Time from the start of the transition until its write batch was
    /// built: admission, rollback, replay, and settlement planning, including
    /// [`Self::replay_read_duration`].
    pub plan_duration: Duration,
    /// Part of [`Self::plan_duration`] spent waiting on the canonical replay
    /// rows the caller supplied.
    pub replay_read_duration: Duration,
    /// Time the control read that re-admits the store right before the write
    /// took.
    pub admission_duration: Duration,
    /// Time the control read that confirms the published control after the
    /// write took.
    pub readback_duration: Duration,
}

/// Replay rows that add the time spent producing each row to a total.
struct TimedReplayRows<'timer, I> {
    rows: I,
    elapsed: &'timer Cell<Duration>,
}

impl<'timer, I: Iterator> TimedReplayRows<'timer, I> {
    fn new(rows: impl IntoIterator<IntoIter = I>, elapsed: &'timer Cell<Duration>) -> Self {
        Self {
            rows: rows.into_iter(),
            elapsed,
        }
    }
}

impl<I: Iterator> Iterator for TimedReplayRows<'_, I> {
    type Item = I::Item;

    fn next(&mut self) -> Option<Self::Item> {
        let started = Instant::now();
        let row = self.rows.next();
        self.elapsed.set(self.elapsed.get() + started.elapsed());
        row
    }
}

/// Read-only `RocksDB` adapter implementing [`WalletTransitionRead`].
struct RocksDbTransitionStoreView<'store> {
    bounded_open: &'store BoundedRocksDbOpen,
}

impl WalletTransitionRead for RocksDbTransitionStoreView<'_> {
    type Error = RocksDbWalletError;

    fn read_unspent_output(
        &self,
        key: WalletOutpointKey,
    ) -> Result<Option<StoredWalletUnspentOutput>, Self::Error> {
        let cf = column_family(self.bounded_open, TRANSPARENT_UNSPENT_OUTPUT_COLUMN_FAMILY)?;
        self.bounded_open
            .db
            .get_cf(&cf, key.as_bytes())
            .map_err(|source| RocksDbWalletError::rocksdb("wallet transition point read", source))?
            .map(|encoded| {
                StoredWalletUnspentOutput::decode_value(key, &encoded).map_err(Into::into)
            })
            .transpose()
    }

    fn read_unspent_output_by_address(
        &self,
        key: WalletAddressUnspentOutputKey,
    ) -> Result<bool, Self::Error> {
        let cf = column_family(
            self.bounded_open,
            TRANSPARENT_UNSPENT_OUTPUT_BY_ADDRESS_COLUMN_FAMILY,
        )?;
        let Some(encoded) = self
            .bounded_open
            .db
            .get_cf(&cf, key.as_bytes())
            .map_err(|source| {
                RocksDbWalletError::rocksdb("wallet transition point read", source)
            })?
        else {
            return Ok(false);
        };
        if !encoded.is_empty() {
            return Err(RocksDbWalletError::ProjectionTransitionRejected {
                reason: "wallet address index row must have an empty value",
            });
        }
        Ok(true)
    }

    fn read_spent_output(
        &self,
        key: WalletOutpointKey,
    ) -> Result<Option<StoredWalletSpentOutput>, Self::Error> {
        let cf = column_family(self.bounded_open, TRANSPARENT_SPENT_OUTPUT_COLUMN_FAMILY)?;
        self.bounded_open
            .db
            .get_cf(&cf, key.as_bytes())
            .map_err(|source| RocksDbWalletError::rocksdb("wallet transition point read", source))?
            .map(|encoded| StoredWalletSpentOutput::decode_value(&encoded).map_err(Into::into))
            .transpose()
    }

    fn read_address_transaction(
        &self,
        key: WalletAddressTransactionKey,
    ) -> Result<Option<TransactionId>, Self::Error> {
        let cf = column_family(
            self.bounded_open,
            TRANSPARENT_ADDRESS_TRANSACTION_COLUMN_FAMILY,
        )?;
        self.bounded_open
            .db
            .get_cf(&cf, key.as_bytes())
            .map_err(|source| RocksDbWalletError::rocksdb("wallet transition point read", source))?
            .map(|encoded| {
                WalletAddressTransaction::decode_stored_value(key, &encoded).map_err(Into::into)
            })
            .transpose()
    }

    fn read_address_balance(
        &self,
        address: TransparentLockHash,
    ) -> Result<Option<WalletAddressBalance>, Self::Error> {
        let cf = column_family(self.bounded_open, TRANSPARENT_ADDRESS_BALANCE_COLUMN_FAMILY)?;
        let key = address.as_bytes();
        self.bounded_open
            .db
            .get_cf(&cf, key)
            .map_err(|source| RocksDbWalletError::rocksdb("wallet transition point read", source))?
            .map(|encoded| WalletAddressBalance::decode(&key, &encoded).map_err(Into::into))
            .transpose()
    }

    fn read_reorg_undo(&self, height: BlockHeight) -> Result<Option<WalletReorgUndo>, Self::Error> {
        let cf = column_family(self.bounded_open, REORG_UNDO_COLUMN_FAMILY)?;
        let key = height.value().to_be_bytes();
        count_undo_row_work(REORG_UNDO_COLUMN_FAMILY, UndoRowWork::DurableRead);
        let Some(encoded) = self.bounded_open.db.get_cf(&cf, key).map_err(|source| {
            RocksDbWalletError::rocksdb("wallet transition point read", source)
        })?
        else {
            return Ok(None);
        };
        count_undo_row_work(REORG_UNDO_COLUMN_FAMILY, UndoRowWork::ValueCopy);
        decode_undo(&key, &encoded).map(Some)
    }

    fn inspect_reorg_undo(
        &self,
        height: BlockHeight,
    ) -> Result<Option<WalletReorgUndo>, Self::Error> {
        let cf = column_family(self.bounded_open, REORG_UNDO_COLUMN_FAMILY)?;
        let key = height.value().to_be_bytes();
        count_undo_row_work(REORG_UNDO_COLUMN_FAMILY, UndoRowWork::DurableRead);
        self.bounded_open
            .db
            .get_pinned_cf(&cf, key)
            .map_err(|source| RocksDbWalletError::rocksdb("wallet transition point read", source))?
            .map(|encoded| decode_undo(&key, &encoded))
            .transpose()
    }

    fn read_encoded(
        &self,
        family: WalletProjectionRowFamily,
        key: &[u8],
    ) -> Result<Option<Vec<u8>>, WalletTransitionError<Self::Error>> {
        let family_name = column_family_name(family);
        let cf =
            column_family(self.bounded_open, family_name).map_err(WalletTransitionError::Store)?;
        if family == WalletProjectionRowFamily::ReorgUndo {
            count_undo_row_work(REORG_UNDO_COLUMN_FAMILY, UndoRowWork::DurableRead);
        }
        let encoded = self.bounded_open.db.get_cf(&cf, key).map_err(|source| {
            WalletTransitionError::Store(RocksDbWalletError::rocksdb(
                "wallet transition point read",
                source,
            ))
        })?;
        if family == WalletProjectionRowFamily::ReorgUndo && encoded.is_some() {
            count_undo_row_work(REORG_UNDO_COLUMN_FAMILY, UndoRowWork::ValueCopy);
        }
        Ok(encoded)
    }

    fn reorg_undo_logical_bytes(&self) -> Result<u64, Self::Error> {
        durable_undo_logical_bytes(self.bounded_open)
    }

    fn read_block_hash(&self, height: BlockHeight) -> Result<Option<WalletBlockHash>, Self::Error> {
        let cf = column_family(self.bounded_open, BLOCK_HASH_BY_HEIGHT_COLUMN_FAMILY)?;
        let key = height.value().to_be_bytes();
        self.bounded_open
            .db
            .get_cf(&cf, key)
            .map_err(|source| RocksDbWalletError::rocksdb("wallet transition point read", source))?
            .map(|encoded| WalletBlockHash::decode(&key, &encoded).map_err(Into::into))
            .transpose()
    }

    fn read_control(&self) -> Result<WalletStoreControlRecord, Self::Error> {
        decode_only_control(self.bounded_open)
    }
}

/// Test-only [`zinder_wallet_projection::WalletTransitionStore`] adapter over
/// [`RocksDbWalletStore`].
///
/// Gated behind `cfg(test)` so production callers cannot bypass canonical fence
/// validation, cancellation, footprint instrumentation, or deferred WAL sync.
#[cfg(test)]
struct SeamWalletTransitionStore<'store>(&'store mut RocksDbWalletStore);

#[cfg(test)]
impl WalletTransitionRead for SeamWalletTransitionStore<'_> {
    type Error = RocksDbWalletError;

    fn read_unspent_output(
        &self,
        key: WalletOutpointKey,
    ) -> Result<Option<StoredWalletUnspentOutput>, Self::Error> {
        self.0.transition_store_view().read_unspent_output(key)
    }

    fn read_unspent_output_by_address(
        &self,
        key: WalletAddressUnspentOutputKey,
    ) -> Result<bool, Self::Error> {
        self.0
            .transition_store_view()
            .read_unspent_output_by_address(key)
    }

    fn read_spent_output(
        &self,
        key: WalletOutpointKey,
    ) -> Result<Option<StoredWalletSpentOutput>, Self::Error> {
        self.0.transition_store_view().read_spent_output(key)
    }

    fn read_address_transaction(
        &self,
        key: WalletAddressTransactionKey,
    ) -> Result<Option<TransactionId>, Self::Error> {
        self.0.transition_store_view().read_address_transaction(key)
    }

    fn read_address_balance(
        &self,
        address: TransparentLockHash,
    ) -> Result<Option<WalletAddressBalance>, Self::Error> {
        self.0.transition_store_view().read_address_balance(address)
    }

    fn read_reorg_undo(&self, height: BlockHeight) -> Result<Option<WalletReorgUndo>, Self::Error> {
        self.0.transition_store_view().read_reorg_undo(height)
    }

    fn inspect_reorg_undo(
        &self,
        height: BlockHeight,
    ) -> Result<Option<WalletReorgUndo>, Self::Error> {
        self.0.transition_store_view().inspect_reorg_undo(height)
    }

    fn read_encoded(
        &self,
        family: WalletProjectionRowFamily,
        key: &[u8],
    ) -> Result<Option<Vec<u8>>, WalletTransitionError<Self::Error>> {
        self.0.transition_store_view().read_encoded(family, key)
    }

    fn reorg_undo_logical_bytes(&self) -> Result<u64, Self::Error> {
        self.0.transition_store_view().reorg_undo_logical_bytes()
    }

    fn read_block_hash(&self, height: BlockHeight) -> Result<Option<WalletBlockHash>, Self::Error> {
        self.0.transition_store_view().read_block_hash(height)
    }

    fn read_control(&self) -> Result<WalletStoreControlRecord, Self::Error> {
        self.0.transition_store_view().read_control()
    }
}

#[cfg(test)]
impl zinder_wallet_projection::WalletTransitionStore for SeamWalletTransitionStore<'_> {
    fn apply_transition_batch(
        &mut self,
        publication: zinder_wallet_projection::WalletTransitionPublication,
    ) -> Result<(), Self::Error> {
        self.0.sync_published_transitions()?;
        self.0.require_current_ready_control()?;

        let zinder_wallet_projection::WalletTransitionPublication {
            expected_previous_writer_generation,
            rows,
            control,
        } = publication;
        let WalletProjectionBuildState::Ready(ready_evidence) = &control.build_state else {
            return Err(RocksDbWalletError::ProjectionTransitionRejected {
                reason: "wallet transition publication requires READY control state",
            });
        };
        if self.0.control.writer_generation != expected_previous_writer_generation
            || Some(control.writer_generation) != expected_previous_writer_generation.checked_add(1)
            || control.network != self.0.control.network
            || control.supported_reorg_depth != self.0.control.supported_reorg_depth
        {
            return Err(RocksDbWalletError::ProjectionTransitionRejected {
                reason: "wallet transition publication control metadata is incompatible",
            });
        }
        let ready_evidence = ready_evidence.clone();
        let planned_rows = rows.encode_rows()?;
        let encoded_control = control.encode()?;
        let batch = coalesced_write_batch(
            &self.0.bounded_open,
            planned_rows,
            WALLET_STORE_CONTROL_KEY,
            &encoded_control,
        )?;
        self.0.require_current_ready_control()?;
        let mut write_options = WriteOptions::default();
        write_options.set_sync(true);
        self.0.verified_undo_suffix_generation = None;
        let old_tip = self.0.ready_evidence.source_position.tip;
        let is_append = ready_evidence.source_position.tip.height > old_tip.height
            && !rows
                .block_hashes
                .keys()
                .any(|&height| height <= old_tip.height)
            && !rows.reorg_undo.iter().any(|(&height, value)| {
                height <= old_tip.height
                    && (value.is_some() || height > ready_evidence.settled_tip.height)
            });
        let epoch_write_guard = self
            .0
            .primary_publication
            .as_ref()
            .map(|publication| publication.begin_epoch_write_with_retention(is_append))
            .transpose()?;
        self.0
            .bounded_open
            .db
            .write_opt(&batch, &write_options)
            .map_err(|source| {
                RocksDbWalletError::rocksdb("atomic wallet projection transition", source)
            })?;
        self.0.control = control;
        self.0
            .block_hash_cache
            .invalidate_from(self.0.ready_evidence.settled_tip.height);
        self.0.ready_evidence = ready_evidence;
        let persisted = decode_only_control(&self.0.bounded_open)?;
        if persisted != self.0.control {
            return Err(RocksDbWalletError::AdmissionChanged {
                reason: "READY control differs after atomic wallet transition",
            });
        }
        if let (Some(publication), Some(guard)) =
            (self.0.primary_publication.clone(), epoch_write_guard)
        {
            if is_append {
                publication.finish_epoch_append(guard, self.0.ready_evidence.clone());
            } else {
                publication.finish_epoch_reorg(guard, self.0.ready_evidence.clone());
            }
        }
        Ok(())
    }
}

impl RocksDbWalletStore {
    fn transition_store_view(&self) -> RocksDbTransitionStoreView<'_> {
        RocksDbTransitionStoreView {
            bounded_open: &self.bounded_open,
        }
    }

    /// Applies one exact retained canonical event and its bounded replay rows atomically.
    ///
    /// `expected_source` must name the source currently committed by this READY
    /// wallet. `event` must be the next retained event, `resulting_fence` its
    /// resulting canonical source fence, and `resulting_settled_tip` the
    /// canonical READY settlement boundary paired with that fence. Rows at or
    /// below that boundary are pruned in the same write batch. `replay_rows`
    /// must come directly from `RocksDbCanonicalSecondary::scan_canonical_replay_range`
    /// for the event's committed range. No historical canonical scan is
    /// accepted or performed by this API.
    #[allow(
        clippy::too_many_arguments,
        reason = "the public transition boundary keeps its authenticated source, fence, settlement, budget, and replay input explicit"
    )]
    pub fn apply_canonical_event_range<I>(
        &mut self,
        expected_source: WalletCanonicalSourceIdentity,
        event: CanonicalRetainedEvent,
        resulting_fence: CanonicalEventFence,
        resulting_settled_tip: BlockId,
        max_logical_bytes: NonZeroU64,
        replay_rows: I,
    ) -> Result<(), RocksDbWalletError>
    where
        I: IntoIterator<Item = Result<ValidatedCanonicalBlockReplay, CanonicalStoreError>>,
    {
        self.apply_canonical_event_range_cancellable(
            expected_source,
            event,
            resulting_fence,
            resulting_settled_tip,
            max_logical_bytes,
            replay_rows,
            || false,
        )
    }

    /// Plans one canonical event and abandons it if cancellation arrives before its write.
    ///
    /// The cancellation callback runs only after all source, replay, row, and
    /// accumulator checks have completed, immediately before the batch
    /// batch write. Returning `true` guarantees that no wallet bytes changed.
    #[allow(
        clippy::too_many_arguments,
        clippy::too_many_lines,
        reason = "one atomic planner keeps every durable transition invariant in one boundary"
    )]
    pub fn apply_canonical_event_range_cancellable<I, Cancel>(
        &mut self,
        expected_source: WalletCanonicalSourceIdentity,
        event: CanonicalRetainedEvent,
        resulting_fence: CanonicalEventFence,
        resulting_settled_tip: BlockId,
        max_logical_bytes: NonZeroU64,
        replay_rows: I,
        cancelled_before_write: Cancel,
    ) -> Result<(), RocksDbWalletError>
    where
        I: IntoIterator<Item = Result<ValidatedCanonicalBlockReplay, CanonicalStoreError>>,
        Cancel: FnOnce() -> bool,
    {
        self.sync_published_transitions()?;
        let planning_started = Instant::now();
        self.require_current_ready_control()?;
        let _max_logical_bytes = validate_transition_logical_byte_limit(max_logical_bytes)
            .map_err(map_transition_error)?;
        let observed_source =
            WalletCanonicalSourceIdentity::from_ready_evidence(&self.ready_evidence);
        if observed_source != expected_source {
            return Err(RocksDbWalletError::CanonicalSourceMismatch {
                expected: Box::new(expected_source),
                observed: Box::new(observed_source),
            });
        }
        validate_event_fences(expected_source, event, resulting_fence)?;
        validate_resulting_settled_tip(
            expected_source.settled_tip(),
            resulting_settled_tip,
            resulting_fence.visible_tip(),
        )
        .map_err(map_transition_error)?;
        let undo_suffix_check = match event.kind() {
            CanonicalEventKind::Committed
                if self.verified_undo_suffix_generation == Some(self.control.writer_generation) =>
            {
                WalletUndoSuffixCheck::Incremental
            }
            CanonicalEventKind::Committed | CanonicalEventKind::Reorged => {
                WalletUndoSuffixCheck::Full
            }
        };

        let rollback_range = match event.kind() {
            CanonicalEventKind::Committed => {
                validate_committed_event_shape(&self.ready_evidence, event, resulting_fence)?;
                None
            }
            CanonicalEventKind::Reorged => {
                let reverted = event.reverted_range().ok_or(
                    RocksDbWalletError::ProjectionTransitionRejected {
                        reason: "reorg event lacks a reverted canonical range",
                    },
                )?;
                validate_reorg_event_shape(
                    &self.ready_evidence,
                    self.control.supported_reorg_depth,
                    event,
                    resulting_fence,
                    reverted,
                )?;
                Some(reverted)
            }
        };

        validate_incremental_replay_range(event.committed_range())?;
        let event_cursor = WalletProjectionEventCursor::from_bytes(event.cursor().as_bytes())?;
        let source_position = WalletProjectionSourcePosition::with_event_cursor(
            resulting_fence.chain_epoch_id(),
            resulting_fence.visible_tip(),
            resulting_fence.chain_event_sequence(),
            event_cursor,
        )?;
        let store_view = self.transition_store_view();
        let limits = WalletTransitionPlanLimits::new(max_logical_bytes)
            .with_durable_read_memo(durable_read_memo_enabled());
        let replay_elapsed = Cell::new(Duration::ZERO);
        let transition = plan_wallet_transition(
            &store_view,
            &self.control,
            &self.ready_evidence,
            zinder_wallet_projection::WalletTransitionRequest {
                rollback_range,
                replay_range: event.committed_range(),
                replay_rows: TimedReplayRows::new(replay_rows, &replay_elapsed).map(|entry| {
                    entry.map_err(|source| RocksDbWalletError::CanonicalReplay { source })
                }),
                expected_tip: resulting_fence.visible_tip(),
                expected_sequence_digest: resulting_fence.sequence_digest(),
                resulting_settled_tip,
                resulting_source_position: source_position,
                undo_suffix_check,
                limits,
            },
        )
        .map_err(map_transition_error)?;
        record_overlay_undo_decodes(
            transition.overlay_undo_decodes + transition.durable_undo_decodes,
        );
        self.publish_planned_transition(
            transition,
            rollback_range.is_none(),
            PlanningTime {
                started: planning_started,
                replay_read: replay_elapsed.get(),
            },
            cancelled_before_write,
        )
    }

    /// Reconciles a lagged following wallet directly to one current canonical fence.
    ///
    /// The supplied retained events must be contiguous after `expected_source`
    /// and end at `target_fence`. `rollback_range`, when present, must be the
    /// exact suffix of the persisted wallet state through a verified common
    /// ancestor. `replay_range` must then be exactly the current canonical
    /// suffix from that ancestor through `target_fence`. `target_settled_tip`
    /// must be the canonical READY settlement boundary paired with the target
    /// fence. This permits a page containing an append later overwritten by a
    /// reorg to converge without reading that overwritten append from current
    /// canonical rows.
    ///
    /// All rollback rows, replay rows, source cursor/digest, full projection
    /// accumulator, and READY control are published in one atomic batch.
    /// The replay range is independently capped at the canonical 4,096-block
    /// incremental limit and this method never scans wallet or canonical
    /// history beyond its explicit point reads and supplied replay iterator.
    #[allow(
        clippy::too_many_arguments,
        reason = "the public reconciliation boundary keeps its retained history, authenticated target, settlement, rollback, and replay inputs explicit"
    )]
    pub fn reconcile_canonical_event_sequence<I>(
        &mut self,
        expected_source: WalletCanonicalSourceIdentity,
        retained_events: &[CanonicalRetainedEvent],
        target_fence: CanonicalEventFence,
        target_settled_tip: BlockId,
        rollback_range: Option<BlockHeightRange>,
        replay_range: BlockHeightRange,
        max_logical_bytes: NonZeroU64,
        replay_rows: I,
    ) -> Result<(), RocksDbWalletError>
    where
        I: IntoIterator<Item = Result<ValidatedCanonicalBlockReplay, CanonicalStoreError>>,
    {
        self.reconcile_canonical_event_sequence_cancellable(
            expected_source,
            retained_events,
            target_fence,
            target_settled_tip,
            rollback_range,
            replay_range,
            max_logical_bytes,
            replay_rows,
            || false,
        )
    }

    /// Plans a direct reconciliation and abandons it before the atomic write on cancellation.
    ///
    /// The callback runs after every retained-event, undo, replay, digest, and
    /// control-encoding check, immediately before the batch write.
    #[allow(
        clippy::too_many_arguments,
        clippy::too_many_lines,
        reason = "the one-batch reconciliation boundary keeps rollback and replay invariants coupled"
    )]
    pub fn reconcile_canonical_event_sequence_cancellable<I, Cancel>(
        &mut self,
        expected_source: WalletCanonicalSourceIdentity,
        retained_events: &[CanonicalRetainedEvent],
        target_fence: CanonicalEventFence,
        target_settled_tip: BlockId,
        rollback_range: Option<BlockHeightRange>,
        replay_range: BlockHeightRange,
        max_logical_bytes: NonZeroU64,
        replay_rows: I,
        cancelled_before_write: Cancel,
    ) -> Result<(), RocksDbWalletError>
    where
        I: IntoIterator<Item = Result<ValidatedCanonicalBlockReplay, CanonicalStoreError>>,
        Cancel: FnOnce() -> bool,
    {
        self.sync_published_transitions()?;
        let planning_started = Instant::now();
        self.require_current_ready_control()?;
        let _max_logical_bytes = validate_transition_logical_byte_limit(max_logical_bytes)
            .map_err(map_transition_error)?;
        let observed_source =
            WalletCanonicalSourceIdentity::from_ready_evidence(&self.ready_evidence);
        if observed_source != expected_source {
            return Err(RocksDbWalletError::CanonicalSourceMismatch {
                expected: Box::new(expected_source),
                observed: Box::new(observed_source),
            });
        }
        validate_reconciliation_event_sequence(expected_source, retained_events, target_fence)?;
        validate_resulting_settled_tip(
            expected_source.settled_tip(),
            target_settled_tip,
            target_fence.visible_tip(),
        )
        .map_err(map_transition_error)?;

        let ancestor_height = if let Some(rollback_range) = rollback_range {
            validate_reconciliation_rollback_range(
                &self.ready_evidence,
                self.control.supported_reorg_depth,
                rollback_range,
            )?;
            let parent_height = rollback_range.start.value().checked_sub(1).ok_or(
                RocksDbWalletError::ProjectionTransitionRejected {
                    reason: "wallet undo attempts to roll back below height zero",
                },
            )?;
            BlockHeight::new(parent_height)
        } else {
            self.ready_evidence.source_position.tip.height
        };
        let expected_replay_range = replay_range_from_ancestor(ancestor_height, target_fence)?;
        if replay_range != expected_replay_range {
            return Err(RocksDbWalletError::ProjectionTransitionRejected {
                reason: "current canonical replay range is not the exact suffix from the verified ancestor",
            });
        }
        validate_incremental_replay_range(replay_range)?;

        let final_event =
            retained_events
                .last()
                .ok_or(RocksDbWalletError::ProjectionTransitionRejected {
                    reason: "reconciliation requires at least one retained event",
                })?;
        let event_cursor =
            WalletProjectionEventCursor::from_bytes(final_event.cursor().as_bytes())?;
        let source_position = WalletProjectionSourcePosition::with_event_cursor(
            target_fence.chain_epoch_id(),
            target_fence.visible_tip(),
            target_fence.chain_event_sequence(),
            event_cursor,
        )?;
        let store_view = self.transition_store_view();
        let limits = WalletTransitionPlanLimits::new(max_logical_bytes)
            .with_durable_read_memo(durable_read_memo_enabled());
        let replay_elapsed = Cell::new(Duration::ZERO);
        let transition = plan_wallet_transition(
            &store_view,
            &self.control,
            &self.ready_evidence,
            zinder_wallet_projection::WalletTransitionRequest {
                rollback_range,
                replay_range,
                replay_rows: TimedReplayRows::new(replay_rows, &replay_elapsed).map(|entry| {
                    entry.map_err(|source| RocksDbWalletError::CanonicalReplay { source })
                }),
                expected_tip: target_fence.visible_tip(),
                expected_sequence_digest: target_fence.sequence_digest(),
                resulting_settled_tip: target_settled_tip,
                resulting_source_position: source_position,
                undo_suffix_check: WalletUndoSuffixCheck::Full,
                limits,
            },
        )
        .map_err(map_transition_error)?;
        record_overlay_undo_decodes(
            transition.overlay_undo_decodes + transition.durable_undo_decodes,
        );
        self.publish_planned_transition(
            transition,
            rollback_range.is_none(),
            PlanningTime {
                started: planning_started,
                replay_read: replay_elapsed.get(),
            },
            cancelled_before_write,
        )
    }

    #[expect(
        clippy::too_many_lines,
        reason = "atomic wallet transition commit keeps admission, seqlock publication, readback verification, and footprint accounting together"
    )]
    fn publish_planned_transition<Cancel>(
        &mut self,
        planned: PlannedWalletTransition,
        is_append: bool,
        planning: PlanningTime,
        cancelled_before_write: Cancel,
    ) -> Result<(), RocksDbWalletError>
    where
        Cancel: FnOnce() -> bool,
    {
        let durable_point_reads = planned.durable_point_reads;
        let ready_evidence = planned.ready_evidence.clone();
        let (planned_rows, mut logical_bytes) = planned.into_encoded_rows();
        let writer_generation = self
            .control
            .writer_generation
            .checked_add(1)
            .ok_or(RocksDbWalletError::ProjectionTransitionGenerationOverflow)?;
        let next_control = WalletStoreControlRecord {
            network: self.control.network,
            supported_reorg_depth: self.control.supported_reorg_depth,
            writer_generation,
            build_state: WalletProjectionBuildState::Ready(ready_evidence.clone()),
        };
        let encoded_control = next_control.encode()?;
        logical_bytes
            .reserve_control(WALLET_STORE_CONTROL_KEY, &encoded_control)
            .map_err(map_transition_error)?;
        let planned_row_count = u64::try_from(planned_rows.len()).unwrap_or(u64::MAX);
        let batch = coalesced_write_batch(
            &self.bounded_open,
            planned_rows,
            WALLET_STORE_CONTROL_KEY,
            &encoded_control,
        )?;
        let plan_duration = planning.started.elapsed();

        // Re-admit immediately before publication so a sequential second
        // handle cannot overwrite a newer READY control it did not observe.
        let admission_started = Instant::now();
        self.require_current_ready_control()?;
        let admission_duration = admission_started.elapsed();
        if cancelled_before_write() {
            return Err(RocksDbWalletError::ProjectionTransitionCancelled);
        }
        // The batch is written without waiting for the write-ahead log to
        // reach the disk, so readers can see it as soon as it is written. The
        // caller syncs it with `sync_published_transitions`, and the next
        // transition syncs it before planning if the caller did not.
        let write_options = WriteOptions::default();
        // A failed or unconfirmed write leaves no verified suffix, so the next
        // transition reads the whole suffix again.
        self.verified_undo_suffix_generation = None;
        crash_point("wallet_projection.transition.before_atomic_write");
        let epoch_write_guard = self
            .primary_publication
            .as_ref()
            .map(|publication| publication.begin_epoch_write_with_retention(is_append))
            .transpose()?;
        let write_started = Instant::now();
        self.bounded_open
            .db
            .write_opt(&batch, &write_options)
            .map_err(|source| {
                RocksDbWalletError::rocksdb("atomic wallet projection transition", source)
            })?;
        let write_duration = write_started.elapsed();
        self.transition_sync_pending = true;
        crash_point("wallet_projection.transition.after_atomic_write");

        self.control = next_control;
        self.block_hash_cache
            .invalidate_from(self.ready_evidence.settled_tip.height);
        self.ready_evidence = ready_evidence;
        let readback_started = Instant::now();
        let persisted = decode_only_control(&self.bounded_open)?;
        let readback_duration = readback_started.elapsed();
        if persisted != self.control {
            return Err(RocksDbWalletError::AdmissionChanged {
                reason: "READY control differs after atomic wallet transition",
            });
        }
        if let (Some(publication), Some(guard)) =
            (self.primary_publication.clone(), epoch_write_guard)
        {
            if is_append {
                publication.finish_epoch_append(guard, self.ready_evidence.clone());
            } else {
                publication.finish_epoch_reorg(guard, self.ready_evidence.clone());
            }
        }
        self.verified_undo_suffix_generation = Some(self.control.writer_generation);
        self.last_transition_footprint = Some(WalletTransitionFootprint {
            accounted_logical_bytes: logical_bytes.accounted_bytes(),
            planned_rows: planned_row_count,
            batch_records: u64::try_from(batch.len()).unwrap_or(u64::MAX),
            batch_bytes: u64::try_from(batch.size_in_bytes()).unwrap_or(u64::MAX),
            durable_point_reads,
            write_duration,
            plan_duration,
            replay_read_duration: planning.replay_read,
            admission_duration,
            readback_duration,
        });
        Ok(())
    }

    /// Waits until the transitions this handle published are on the disk.
    ///
    /// A published transition is written to the write-ahead log without
    /// waiting for the disk, so a crash of the process keeps it, but a crash
    /// of the host before this sync can lose it. The store then reopens at
    /// the last synced READY control, an earlier consistent state, and
    /// following replays the lost transitions from the canonical store's
    /// retained events, as for any wallet that trails the canonical writer.
    /// Without a pending transition this does nothing. Every transition calls
    /// it before it plans, so at most one published transition is ever
    /// unsynced.
    pub fn sync_published_transitions(&mut self) -> Result<(), RocksDbWalletError> {
        if !self.transition_sync_pending {
            return Ok(());
        }
        if let Err(error) = sync_transition_log(&self.bounded_open) {
            // What reached the disk is unknown, so the next transition reads
            // the whole undo suffix again.
            self.verified_undo_suffix_generation = None;
            return Err(error);
        }
        self.transition_sync_pending = false;
        Ok(())
    }

    fn require_current_ready_control(&self) -> Result<(), RocksDbWalletError> {
        let persisted = decode_only_control(&self.bounded_open)?;
        if persisted != self.control {
            return Err(RocksDbWalletError::AdmissionChanged {
                reason: "wallet control changed since READY admission",
            });
        }
        let WalletProjectionBuildState::Ready(evidence) = &persisted.build_state else {
            return Err(RocksDbWalletError::AdmissionChanged {
                reason: "wallet transition requires an admitted READY control",
            });
        };
        if *evidence != self.ready_evidence {
            return Err(RocksDbWalletError::AdmissionChanged {
                reason: "wallet READY evidence changed since admission",
            });
        }
        Ok(())
    }
}

/// Rows and evidence one replay advance plans from a base projection state.
pub(crate) struct PlannedProjectionAdvance {
    rows: WalletPlannedRows,
    logical_bytes: WalletTransitionByteAccounting,
    /// Peak logical reorg-undo footprint reached before settled pruning.
    pub(crate) peak_undo_bytes: u64,
    /// Last block the planned rows project.
    pub(crate) tip: BlockId,
    /// Settled boundary above which the planned undo rows remain.
    pub(crate) settled_tip: BlockId,
    /// Ordered canonical-facts digest through `tip`.
    pub(crate) source_sequence_digest: CanonicalBlockFactsSequenceDigest,
    /// Display digest of the planned row accumulator.
    pub(crate) projection_digest: WalletProjectionDigest,
    /// Planned row accumulator.
    pub(crate) projection_accumulator: WalletProjectionAccumulator,
    /// Planned row counts by family.
    pub(crate) row_counts: WalletProjectionFamilyRowCounts,
    /// Planned UTXO aggregate.
    pub(crate) utxo_summary: WalletUtxoSetSummary,
}

/// Logical-byte and retained-undo budgets enforced while planning a replay advance.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) struct ProjectionAdvanceBudgets {
    pub(crate) max_logical_bytes: NonZeroU64,
    pub(crate) max_undo_bytes: u64,
}

/// Plans one bounded canonical replay on top of `base` without writing.
///
/// The replay must start immediately above the base tip. Undo rows at or
/// below `resulting_settled_tip` are pruned in the same plan, and the undo
/// rows that remain must cover exactly the blocks above it.
pub(crate) fn plan_projection_advance<I>(
    (bounded_open, control): (&BoundedRocksDbOpen, &WalletStoreControlRecord),
    base: &WalletProjectionReadyEvidence,
    budgets: ProjectionAdvanceBudgets,
    (replay_range, replay_rows): (BlockHeightRange, I),
    resulting_settled_tip: BlockId,
) -> Result<PlannedProjectionAdvance, RocksDbWalletError>
where
    I: IntoIterator<Item = Result<ValidatedCanonicalBlockReplay, CanonicalStoreError>>,
{
    let store_view = RocksDbTransitionStoreView { bounded_open };
    let limits = WalletTransitionPlanLimits::new(budgets.max_logical_bytes)
        .with_max_undo_bytes(budgets.max_undo_bytes);
    let mut planner =
        WalletTransitionPlanner::from_ready_evidence(&store_view, control, base, limits)
            .map_err(map_transition_error)?;
    validate_incremental_replay_range(replay_range)?;
    planner
        .apply_replay_range(
            replay_range,
            replay_rows.into_iter().map(|entry| {
                entry.map_err(|source| RocksDbWalletError::CanonicalReplay { source })
            }),
        )
        .map_err(map_transition_error)?;
    planner
        .advance_settled_tip(resulting_settled_tip)
        .map_err(map_transition_error)?;
    planner
        .require_publishable_undo_suffix(WalletUndoSuffixCheck::Full)
        .map_err(map_transition_error)?;
    let tip = planner.current_tip();
    let transition = planner
        .finish(base.source_position)
        .map_err(map_transition_error)?;
    let peak_undo_bytes = transition.peak_undo_bytes;
    let ready = transition.ready_evidence.clone();
    let (rows, logical_bytes) = transition.into_encoded_rows();
    Ok(PlannedProjectionAdvance {
        rows,
        logical_bytes,
        peak_undo_bytes,
        tip,
        settled_tip: ready.settled_tip,
        source_sequence_digest: ready.source_sequence_digest,
        projection_digest: ready.projection_digest,
        projection_accumulator: ready.projection_accumulator,
        row_counts: ready.row_counts,
        utxo_summary: ready.utxo_summary,
    })
}

/// One build publication, assembled and checked against the persisted
/// control record, that waits only for its synchronous write.
///
/// Preparation does every fallible or slow step before the write: encoding,
/// logical-byte accounting, batch assembly, and the control read. A caller
/// that must authorize the write, such as a source fence check, does so between
/// preparation and [`Self::write`].
pub(crate) struct PreparedBuildPublication<'publication> {
    bounded_open: &'publication BoundedRocksDbOpen,
    next_control: &'publication WalletStoreControlRecord,
    batch: WriteBatch,
    operation: &'static str,
}

impl PreparedBuildPublication<'_> {
    /// Writes the batch synchronously and confirms it by reading the control
    /// record back.
    pub(crate) fn write(self) -> Result<(), RocksDbWalletError> {
        let mut write_options = WriteOptions::default();
        write_options.set_sync(true);
        crash_point("wallet_projection.build_publication.before_atomic_write");
        let written = self
            .bounded_open
            .db
            .write_opt(&self.batch, &write_options)
            .map_err(|source| RocksDbWalletError::rocksdb(self.operation, source));
        crash_point("wallet_projection.build_publication.after_atomic_write");
        confirm_publication(
            self.bounded_open,
            self.next_control,
            self.operation,
            written,
        )
    }
}

/// Prepares a planned advance and `next_control` as one synchronous write batch.
///
/// The persisted control must equal `expected_control` when the batch is
/// prepared, so a handle that did not observe a newer publication cannot
/// overwrite it.
pub(crate) fn prepare_projection_advance<'publication>(
    bounded_open: &'publication BoundedRocksDbOpen,
    expected_control: &WalletStoreControlRecord,
    planned: PlannedProjectionAdvance,
    next_control: &'publication WalletStoreControlRecord,
) -> Result<PreparedBuildPublication<'publication>, RocksDbWalletError> {
    let PlannedProjectionAdvance {
        rows,
        mut logical_bytes,
        ..
    } = planned;
    let encoded_control = next_control.encode()?;
    logical_bytes
        .reserve_control(WALLET_STORE_CONTROL_KEY, &encoded_control)
        .map_err(map_transition_error)?;
    let batch = coalesced_write_batch(
        bounded_open,
        rows,
        WALLET_STORE_CONTROL_KEY,
        &encoded_control,
    )?;
    require_unchanged_control(bounded_open, expected_control)?;
    Ok(PreparedBuildPublication {
        bounded_open,
        next_control,
        batch,
        operation: "cold build tail publication",
    })
}

/// Prepares a replacement of the control record alone, for an advance that
/// writes no rows.
///
/// The control record is held to `max_logical_bytes` like any transition.
#[cfg(test)]
pub(crate) fn prepare_control_only<'publication>(
    bounded_open: &'publication BoundedRocksDbOpen,
    expected_control: &WalletStoreControlRecord,
    next_control: &'publication WalletStoreControlRecord,
    max_logical_bytes: NonZeroU64,
) -> Result<PreparedBuildPublication<'publication>, RocksDbWalletError> {
    let mut logical_bytes = WalletTransitionByteAccounting::new(
        validate_transition_logical_byte_limit(max_logical_bytes).map_err(map_transition_error)?,
    );
    let encoded_control = next_control.encode()?;
    logical_bytes
        .reserve_control(WALLET_STORE_CONTROL_KEY, &encoded_control)
        .map_err(map_transition_error)?;
    let mut batch = WriteBatch::default();
    batch.put(WALLET_STORE_CONTROL_KEY, &encoded_control);
    require_unchanged_control(bounded_open, expected_control)?;
    Ok(PreparedBuildPublication {
        bounded_open,
        next_control,
        batch,
        operation: "cold build control publication",
    })
}

fn require_unchanged_control(
    bounded_open: &BoundedRocksDbOpen,
    expected_control: &WalletStoreControlRecord,
) -> Result<(), RocksDbWalletError> {
    if decode_only_control(bounded_open)? != *expected_control {
        return Err(RocksDbWalletError::AdmissionChanged {
            reason: "wallet control changed before cold build publication",
        });
    }
    Ok(())
}

/// Confirms a synchronous publication by reading its control record back.
///
/// Everything before the write is a refusal that changed nothing. From the
/// write on, a failure leaves the durable state unknown, so it is reported
/// as [`RocksDbWalletError::PublicationUnconfirmed`] and the caller must
/// reopen the store before it retries.
fn confirm_publication(
    bounded_open: &BoundedRocksDbOpen,
    next_control: &WalletStoreControlRecord,
    operation: &'static str,
    written: Result<(), RocksDbWalletError>,
) -> Result<(), RocksDbWalletError> {
    let unconfirmed = |source: RocksDbWalletError| RocksDbWalletError::PublicationUnconfirmed {
        operation,
        source: Box::new(source),
    };
    written.map_err(unconfirmed)?;
    #[cfg(test)]
    if FAIL_NEXT_PUBLICATION_CONFIRMATION.replace(false) {
        return Err(unconfirmed(RocksDbWalletError::AdmissionChanged {
            reason: "injected control readback failure after the publication write",
        }));
    }
    if decode_only_control(bounded_open).map_err(unconfirmed)? != *next_control {
        return Err(unconfirmed(RocksDbWalletError::AdmissionChanged {
            reason: "wallet control differs after the publication write",
        }));
    }
    Ok(())
}

#[cfg(test)]
thread_local! {
    /// Makes the next publication on this thread fail after its write.
    static FAIL_NEXT_PUBLICATION_CONFIRMATION: std::cell::Cell<bool> =
        const { std::cell::Cell::new(false) };
}

/// Makes the next build publication on this thread report an unconfirmed
/// write after its synchronous write succeeds.
#[cfg(test)]
pub(crate) fn fail_next_publication_confirmation() {
    FAIL_NEXT_PUBLICATION_CONFIRMATION.set(true);
}

#[cfg(test)]
fn source_identity_from_fence(fence: CanonicalEventFence) -> WalletCanonicalSourceIdentity {
    WalletCanonicalSourceIdentity::new(
        WalletProjectionSourcePosition::new(
            fence.chain_epoch_id(),
            fence.visible_tip(),
            fence.chain_event_sequence(),
        ),
        fence.sequence_digest(),
        fence.visible_tip(),
    )
}

fn map_transition_error(error: WalletTransitionError<RocksDbWalletError>) -> RocksDbWalletError {
    match error {
        WalletTransitionError::Contract(contract) => RocksDbWalletError::Contract(contract),
        WalletTransitionError::InvalidLogicalByteLimit {
            requested_bytes,
            maximum_bytes,
        } => RocksDbWalletError::InvalidTransitionLogicalByteLimit {
            requested_bytes,
            maximum_bytes,
        },
        WalletTransitionError::LogicalByteLimitExceeded {
            limit_bytes,
            required_bytes,
        } => RocksDbWalletError::TransitionLogicalByteLimit {
            limit_bytes,
            required_bytes,
        },
        WalletTransitionError::LogicalByteAccountingOverflow => {
            RocksDbWalletError::TransitionLogicalByteAccountingOverflow
        }
        WalletTransitionError::AccountedReorgUndoMemoryLimit {
            limit_bytes,
            required_bytes,
        } => RocksDbWalletError::AccountedReorgUndoMemoryLimit {
            limit_bytes,
            required_bytes,
        },
        WalletTransitionError::RebuildRequired { reason } => {
            RocksDbWalletError::WalletProjectionRebuildRequired { reason }
        }
        WalletTransitionError::Rejected { reason } => {
            RocksDbWalletError::ProjectionTransitionRejected { reason }
        }
        WalletTransitionError::TransitionGenerationOverflow => {
            RocksDbWalletError::ProjectionTransitionGenerationOverflow
        }
        WalletTransitionError::Store(source) => source,
    }
}

fn validate_event_fences(
    expected_source: WalletCanonicalSourceIdentity,
    event: CanonicalRetainedEvent,
    resulting: CanonicalEventFence,
) -> Result<(), RocksDbWalletError> {
    let expected = expected_source.source_position();
    if event.resulting_fence() != resulting {
        return Err(RocksDbWalletError::ProjectionTransitionRejected {
            reason: "retained event fence differs from the requested resulting canonical fence",
        });
    }
    if event.previous_epoch_id() != Some(expected.chain_epoch_id) {
        return Err(RocksDbWalletError::ProjectionTransitionRejected {
            reason: "retained event does not name the wallet source epoch as its predecessor",
        });
    }
    if event.resulting_epoch_id() != resulting.chain_epoch_id()
        || event.cursor().event_sequence() != resulting.chain_event_sequence()
    {
        return Err(RocksDbWalletError::ProjectionTransitionRejected {
            reason: "retained event cursor or epoch differs from the resulting canonical fence",
        });
    }
    let expected_sequence = expected
        .event_sequence
        .checked_add(1)
        .ok_or(RocksDbWalletError::ProjectionTransitionGenerationOverflow)?;
    if resulting.chain_event_sequence() != expected_sequence {
        return Err(RocksDbWalletError::ProjectionTransitionRejected {
            reason: "retained event does not immediately follow the wallet source cursor",
        });
    }
    Ok(())
}

fn validate_reconciliation_event_sequence(
    expected_source: WalletCanonicalSourceIdentity,
    retained_events: &[CanonicalRetainedEvent],
    target_fence: CanonicalEventFence,
) -> Result<(), RocksDbWalletError> {
    let first =
        retained_events
            .first()
            .ok_or(RocksDbWalletError::ProjectionTransitionRejected {
                reason: "reconciliation requires at least one retained event",
            })?;
    let source_position = expected_source.source_position();
    let mut previous_epoch = source_position.chain_epoch_id;
    let mut previous_sequence = source_position.event_sequence;
    let mut previous_tip = source_position.tip;
    let mut previous_digest = expected_source.source_sequence_digest();

    if first.previous_epoch_id() != Some(previous_epoch) {
        return Err(RocksDbWalletError::ProjectionTransitionRejected {
            reason: "first retained event does not name the persisted wallet epoch as its predecessor",
        });
    }

    for event in retained_events {
        let expected_sequence = previous_sequence
            .checked_add(1)
            .ok_or(RocksDbWalletError::ProjectionTransitionGenerationOverflow)?;
        let resulting = event.resulting_fence();
        if event.cursor().event_sequence() != expected_sequence
            || resulting.chain_event_sequence() != expected_sequence
            || event.resulting_epoch_id() != resulting.chain_epoch_id()
        {
            return Err(RocksDbWalletError::ProjectionTransitionRejected {
                reason: "retained reconciliation event cursor or epoch is not contiguous",
            });
        }
        if event.previous_epoch_id() != Some(previous_epoch) {
            return Err(RocksDbWalletError::ProjectionTransitionRejected {
                reason: "retained reconciliation event does not name its immediate predecessor epoch",
            });
        }
        validate_reconciliation_event_shape(event, previous_tip, previous_digest)?;
        previous_epoch = resulting.chain_epoch_id();
        previous_sequence = resulting.chain_event_sequence();
        previous_tip = resulting.visible_tip();
        previous_digest = resulting.sequence_digest();
    }

    let final_event =
        retained_events
            .last()
            .ok_or(RocksDbWalletError::ProjectionTransitionRejected {
                reason: "reconciliation requires at least one retained event",
            })?;
    if final_event.resulting_fence() != target_fence {
        return Err(RocksDbWalletError::ProjectionTransitionRejected {
            reason: "retained reconciliation sequence does not end at the requested target fence",
        });
    }
    Ok(())
}

#[allow(
    clippy::suspicious_operation_groupings,
    reason = "the reorg event compares its reverted end to the predecessor tip and its committed end to the resulting tip"
)]
fn validate_reconciliation_event_shape(
    event: &CanonicalRetainedEvent,
    previous_tip: BlockId,
    previous_digest: CanonicalBlockFactsSequenceDigest,
) -> Result<(), RocksDbWalletError> {
    let resulting = event.resulting_fence();
    let committed = event.committed_range();
    validate_event_range(committed, true)?;
    match event.kind() {
        CanonicalEventKind::Committed => {
            if event.reverted_range().is_some() {
                return Err(RocksDbWalletError::ProjectionTransitionRejected {
                    reason: "committed reconciliation event unexpectedly carries a reverted range",
                });
            }
            if range_is_anchored_empty(committed) {
                if resulting.visible_tip() != previous_tip
                    || resulting.sequence_digest() != previous_digest
                {
                    return Err(RocksDbWalletError::ProjectionTransitionRejected {
                        reason: "empty committed reconciliation event changes canonical block state",
                    });
                }
                return Ok(());
            }
            let expected_start = previous_tip.height.next().ok_or(
                RocksDbWalletError::ProjectionTransitionRejected {
                    reason: "retained committed event extends beyond the height domain",
                },
            )?;
            if committed.start != expected_start || committed.end != resulting.visible_tip().height
            {
                return Err(RocksDbWalletError::ProjectionTransitionRejected {
                    reason: "committed reconciliation event is not an exact append from its predecessor tip",
                });
            }
        }
        CanonicalEventKind::Reorged => {
            let reverted =
                event
                    .reverted_range()
                    .ok_or(RocksDbWalletError::ProjectionTransitionRejected {
                        reason: "reorg reconciliation event lacks a reverted canonical range",
                    })?;
            validate_event_range(reverted, false)?;
            if reverted.end != previous_tip.height
                || committed.start != reverted.start
                || committed.end != resulting.visible_tip().height
            {
                return Err(RocksDbWalletError::ProjectionTransitionRejected {
                    reason: "reorg reconciliation event does not exactly replace its predecessor suffix",
                });
            }
        }
    }
    Ok(())
}

fn validate_reconciliation_rollback_range(
    base: &WalletProjectionReadyEvidence,
    supported_reorg_depth: u32,
    rollback_range: BlockHeightRange,
) -> Result<(), RocksDbWalletError> {
    validate_event_range(rollback_range, false)?;
    if rollback_range.end != base.source_position.tip.height {
        return Err(RocksDbWalletError::ProjectionTransitionRejected {
            reason: "reconciliation rollback is not the exact persisted wallet tip suffix",
        });
    }
    let rollback_count = inclusive_range_len(rollback_range)?;
    if rollback_count > u64::from(supported_reorg_depth) {
        return Err(RocksDbWalletError::WalletProjectionRebuildRequired {
            reason: "requested reconciliation rollback exceeds the wallet's retained undo capacity",
        });
    }
    Ok(())
}

fn replay_range_from_ancestor(
    ancestor_height: BlockHeight,
    target_fence: CanonicalEventFence,
) -> Result<BlockHeightRange, RocksDbWalletError> {
    let target_tip = target_fence.visible_tip();
    if target_tip.height < ancestor_height {
        return Err(RocksDbWalletError::ProjectionTransitionRejected {
            reason: "reconciliation target precedes the verified common ancestor",
        });
    }
    if target_tip.height == ancestor_height {
        return Ok(BlockHeightRange::empty_at(ancestor_height));
    }
    let start = ancestor_height
        .next()
        .ok_or(RocksDbWalletError::ProjectionTransitionRejected {
            reason: "reconciliation replay starts beyond the height domain",
        })?;
    Ok(BlockHeightRange::inclusive(start, target_tip.height))
}

fn validate_incremental_replay_range(
    replay_range: BlockHeightRange,
) -> Result<(), RocksDbWalletError> {
    let replay_count = inclusive_range_len(replay_range)?;
    if replay_count > u64::from(MAX_CANONICAL_INCREMENTAL_REPLAY_BLOCKS) {
        return Err(RocksDbWalletError::ProjectionTransitionRejected {
            reason: "reconciliation replay exceeds the canonical incremental replay limit",
        });
    }
    Ok(())
}

fn validate_event_range(
    range: BlockHeightRange,
    allow_anchored_empty: bool,
) -> Result<(), RocksDbWalletError> {
    if range.start <= range.end || (allow_anchored_empty && range_is_anchored_empty(range)) {
        return Ok(());
    }
    Err(RocksDbWalletError::ProjectionTransitionRejected {
        reason: "canonical event range is neither inclusive nor anchored empty",
    })
}

fn range_is_anchored_empty(range: BlockHeightRange) -> bool {
    range.start > range.end && range.end.next() == Some(range.start)
}

fn inclusive_range_len(range: BlockHeightRange) -> Result<u64, RocksDbWalletError> {
    if range_is_anchored_empty(range) {
        return Ok(0);
    }
    validate_event_range(range, false)?;
    u64::from(range.end.value())
        .checked_sub(u64::from(range.start.value()))
        .and_then(|distance| distance.checked_add(1))
        .ok_or(RocksDbWalletError::ProjectionTransitionRejected {
            reason: "canonical range length overflows the replay domain",
        })
}

fn validate_committed_event_shape(
    base: &WalletProjectionReadyEvidence,
    event: CanonicalRetainedEvent,
    resulting: CanonicalEventFence,
) -> Result<(), RocksDbWalletError> {
    if event.reverted_range().is_some() {
        return Err(RocksDbWalletError::ProjectionTransitionRejected {
            reason: "committed event unexpectedly carries a reverted range",
        });
    }
    let range = event.committed_range();
    if range.start > range.end {
        if resulting.visible_tip() != base.source_position.tip
            || resulting.sequence_digest() != base.source_sequence_digest
        {
            return Err(RocksDbWalletError::ProjectionTransitionRejected {
                reason: "empty committed event changes wallet block state",
            });
        }
        return Ok(());
    }
    let expected_start = base.source_position.tip.height.next().ok_or(
        RocksDbWalletError::ProjectionTransitionRejected {
            reason: "wallet tip cannot be extended beyond the height domain",
        },
    )?;
    if range.start != expected_start || range.end != resulting.visible_tip().height {
        return Err(RocksDbWalletError::ProjectionTransitionRejected {
            reason: "committed range is not the exact append from the wallet tip",
        });
    }
    Ok(())
}

fn validate_reorg_event_shape(
    base: &WalletProjectionReadyEvidence,
    supported_reorg_depth: u32,
    event: CanonicalRetainedEvent,
    resulting: CanonicalEventFence,
    reverted: BlockHeightRange,
) -> Result<(), RocksDbWalletError> {
    if reverted.start > reverted.end
        || reverted.end != base.source_position.tip.height
        || event.committed_range().start != reverted.start
        || event.committed_range().start > event.committed_range().end
        || event.committed_range().end != resulting.visible_tip().height
    {
        return Err(RocksDbWalletError::ProjectionTransitionRejected {
            reason: "reorg ranges do not exactly replace the wallet tip suffix",
        });
    }
    let depth = reverted
        .end
        .value()
        .checked_sub(reverted.start.value())
        .and_then(|distance| distance.checked_add(1))
        .ok_or(RocksDbWalletError::ProjectionTransitionRejected {
            reason: "reorg range has no positive bounded depth",
        })?;
    if depth > supported_reorg_depth {
        return Err(RocksDbWalletError::WalletProjectionRebuildRequired {
            reason: "requested canonical reorg exceeds the wallet's retained undo capacity",
        });
    }
    Ok(())
}

fn decode_undo(key: &[u8], encoded: &[u8]) -> Result<WalletReorgUndo, RocksDbWalletError> {
    count_undo_row_work(REORG_UNDO_COLUMN_FAMILY, UndoRowWork::FullDecode);
    Ok(WalletReorgUndo::decode(key, encoded)?)
}

const fn column_family_name(family: WalletProjectionRowFamily) -> &'static str {
    match family {
        WalletProjectionRowFamily::TransparentUnspentOutput => {
            TRANSPARENT_UNSPENT_OUTPUT_COLUMN_FAMILY
        }
        WalletProjectionRowFamily::TransparentUnspentOutputByAddress => {
            TRANSPARENT_UNSPENT_OUTPUT_BY_ADDRESS_COLUMN_FAMILY
        }
        WalletProjectionRowFamily::TransparentSpentOutput => TRANSPARENT_SPENT_OUTPUT_COLUMN_FAMILY,
        WalletProjectionRowFamily::TransparentAddressTransaction => {
            TRANSPARENT_ADDRESS_TRANSACTION_COLUMN_FAMILY
        }
        WalletProjectionRowFamily::TransparentAddressBalance => {
            TRANSPARENT_ADDRESS_BALANCE_COLUMN_FAMILY
        }
        WalletProjectionRowFamily::ReorgUndo => REORG_UNDO_COLUMN_FAMILY,
        WalletProjectionRowFamily::BlockHashByHeight => BLOCK_HASH_BY_HEIGHT_COLUMN_FAMILY,
    }
}

/// When a transition started planning, and how much of that time went to
/// its canonical replay rows.
#[derive(Clone, Copy)]
struct PlanningTime {
    started: Instant,
    replay_read: Duration,
}

/// Write-batch header bytes: an 8-byte sequence number and a 4-byte count.
const WRITE_BATCH_HEADER_BYTES: usize = 12;

/// Largest framing of one write-batch record: a type tag, a column-family id,
/// and the key and value lengths, each id or length a varint32 of at most five
/// bytes.
const WRITE_BATCH_RECORD_FRAMING_BYTES: usize = 16;

/// Builds the one write batch that publishes a plan: the final value of each
/// planned row in key order, followed by the control record.
///
/// The batch reserves its whole size up front, so building it never
/// reallocates.
fn coalesced_write_batch(
    bounded_open: &BoundedRocksDbOpen,
    planned_rows: WalletPlannedRows,
    control_key: &[u8],
    encoded_control: &[u8],
) -> Result<WriteBatch, RocksDbWalletError> {
    let mut batch = WriteBatch::with_capacity_bytes(coalesced_write_batch_capacity(
        &planned_rows,
        control_key,
        encoded_control,
    ));
    let mut family = None;
    for ((family_kind, key), planned) in planned_rows {
        let family_name = column_family_name(family_kind);
        let handle = match family.take() {
            Some((name, handle)) if name == family_name => handle,
            Some(_) | None => column_family(bounded_open, family_name)?,
        };
        #[cfg(any(test, zinder_migration_rehearsal))]
        crate::rehearsal_step::mirror_block_hash(
            bounded_open,
            &mut batch,
            family_kind,
            (&key, planned.as_deref()),
        )?;
        match planned {
            Some(encoded) => batch.put_cf(&handle, key, encoded),
            None => batch.delete_cf(&handle, key),
        }
        family = Some((family_name, handle));
    }
    batch.put(control_key, encoded_control);
    Ok(batch)
}

/// Upper bound on the size of the write batch that publishes `planned_rows`
/// and the control record.
fn coalesced_write_batch_capacity(
    planned_rows: &WalletPlannedRows,
    control_key: &[u8],
    encoded_control: &[u8],
) -> usize {
    planned_rows.iter().fold(
        WRITE_BATCH_HEADER_BYTES
            .saturating_add(WRITE_BATCH_RECORD_FRAMING_BYTES)
            .saturating_add(control_key.len())
            .saturating_add(encoded_control.len()),
        |capacity, ((_, key), planned)| {
            capacity
                .saturating_add(WRITE_BATCH_RECORD_FRAMING_BYTES)
                .saturating_add(key.len())
                .saturating_add(planned.as_ref().map_or(0, Vec::len))
        },
    )
}

fn durable_undo_logical_bytes(
    bounded_open: &BoundedRocksDbOpen,
) -> Result<u64, RocksDbWalletError> {
    let column_family = column_family(bounded_open, REORG_UNDO_COLUMN_FAMILY)?;
    let mut total = 0_u64;
    for row in bounded_open
        .db
        .iterator_cf(&column_family, IteratorMode::Start)
    {
        let (key, encoded) = row.map_err(|source| {
            RocksDbWalletError::rocksdb("wallet transition durable undo scan", source)
        })?;
        let entry_bytes =
            logical_entry_bytes(&key, Some(&encoded)).map_err(map_transition_error)?;
        total = checked_transition_bytes(total, entry_bytes).map_err(map_transition_error)?;
    }
    Ok(total)
}

#[cfg(test)]
type OverlayKey = (&'static str, Vec<u8>);

#[cfg(test)]
mod tests {
    // A rehearsal build cannot build the chain store these tests follow.
    #[cfg(not(zinder_migration_rehearsal))]
    mod schema_step;

    use std::{
        collections::{BTreeMap, BTreeSet},
        num::{NonZeroU32, NonZeroU64},
        path::Path,
    };

    #[cfg(unix)]
    use std::num::NonZeroU16;

    use super::FAIL_NEXT_TRANSITION_SYNC;

    use rust_rocksdb::{
        Cache, ColumnFamilyDescriptor, DBCompressionType, FlushOptions, IteratorMode, Options,
        statistics::Ticker,
    };
    use tempfile::TempDir;
    use zinder_canonical_facts::{
        CanonicalBlockFacts, CanonicalBlockFactsDigest, CanonicalBlockFactsDigestVersion,
        CanonicalBlockFactsSequenceDigest, CanonicalBlockFactsSequenceDigestVersion,
        CanonicalBlockReplayFormatVersion, CanonicalTransactionFacts, SerializedBytesDigest,
        encode_canonical_block_replay,
    };
    use zinder_core::{
        BlockHash, BlockHeaderArtifact, BlockHeight, BlockHeightRange, BlockId, ChainTipMetadata,
        CommitmentTreeAccumulator, CommitmentTreeCheckpoint, CommitmentTreeFrontiers, CompactBlock,
        CompactChainMetadata, ConsensusBranchId, LockTime, Network, NetworkUpgradeActivation,
        NetworkUpgradeActivations, PrivacyShape, TransactionComponentCounts, TransactionId,
        TransactionIntrinsicValueBalances, TransactionPublicFacts, TransactionVersion,
        TransparentInputFact, TransparentInputKind, TransparentLock, TransparentLockHash,
        TransparentOutPoint, TransparentOutputFact, UnixTimestampMillis, UnsupportedSection,
    };
    use zinder_store::{
        CanonicalBaselinePublication, CanonicalBuildBlock, CanonicalEventFence,
        CanonicalEventHistoryRequest, CanonicalLiveAppend, CanonicalLiveReplacement,
        CanonicalReorgPolicy, CanonicalReplacementBlock, CanonicalRetainedEvent,
        CanonicalStoreBuildPlan, RawBlobRetention, RocksDbCanonicalBuilder,
        RocksDbCanonicalSecondary, RocksDbCanonicalStore, RocksDbOpenRole, RocksDbResourceBudget,
        build_block_based_table_factory, open_bounded_rocksdb,
    };
    use zinder_testkit::process_crash;
    use zinder_wallet_projection::TransparentUtxoSetCommitment;
    use zinder_wallet_projection::{
        StoredWalletSpentOutput, StoredWalletUnspentOutput, WALLET_STORE_CONTROL_KEY,
        WalletAddressUnspentOutputKey, WalletBlockHash, WalletCanonicalSourceIdentity,
        WalletDurableReadMemo, WalletOutpointKey, WalletPlannedRows, WalletProjectionBuildState,
        WalletProjectionContractError, WalletProjectionDigestBuilder,
        WalletProjectionReadyEvidence, WalletProjectionRowFamily, WalletProjectionSourcePosition,
        WalletReorgUndo, WalletStoreControlRecord, WalletTransitionBatch,
        WalletTransitionByteAccounting, WalletTransitionError, WalletUtxoSetSummary,
        checked_transition_bytes, extend_source_sequence_digest, logical_entry_bytes,
    };

    use super::{
        OverlayKey, UndoRowWorkCounts, coalesced_write_batch, coalesced_write_batch_capacity,
        source_identity_from_fence, take_undo_row_work,
    };
    use crate::{
        RocksDbWalletBuildOptions, RocksDbWalletBuildOutcome, RocksDbWalletBuildStore,
        RocksDbWalletError, RocksDbWalletFollowingStore, RocksDbWalletStore,
        build::{build_wallet_with_mounts, canonical_source_identity},
        build_wallet_from_canonical,
        mount_root::{SimulatedMount, SystemMounts, entry_names},
        store::{
            BLOCK_HASH_BY_HEIGHT_COLUMN_FAMILY, REORG_UNDO_COLUMN_FAMILY, RocksDbWalletBuilder,
            TRANSPARENT_ADDRESS_TRANSACTION_COLUMN_FAMILY, TRANSPARENT_SPENT_OUTPUT_COLUMN_FAMILY,
            TRANSPARENT_UNSPENT_OUTPUT_BY_ADDRESS_COLUMN_FAMILY,
            TRANSPARENT_UNSPENT_OUTPUT_COLUMN_FAMILY, WALLET_DATA_COLUMN_FAMILIES,
            WalletColdValidationConfig, column_family, decode_only_control,
        },
    };

    #[test]
    fn a_rebuild_at_a_mounted_wallet_path_stages_nothing_and_keeps_the_wallet()
    -> Result<(), Box<dyn std::error::Error>> {
        let sandbox = TempDir::new()?;
        let PublishedCheckpointedWallet {
            canonical_store, ..
        } = publish_checkpointed_wallet(sandbox.path())?;
        let root = std::fs::canonicalize(sandbox.path())?;
        let wallet_path = root.join("wallet");
        let budget = RocksDbResourceBudget::for_local_tests();
        let entries_before = entry_names(&root)?;

        for mount in [
            SimulatedMount::Separate(wallet_path.clone()),
            SimulatedMount::Bind(wallet_path.clone()),
        ] {
            assert!(matches!(
                build_wallet_with_mounts(
                    &canonical_store,
                    &wallet_path,
                    RocksDbWalletBuildOptions::for_local_tests(),
                    &mount,
                ),
                Err(RocksDbWalletError::WalletPathIsMountPoint { .. })
            ));
            assert_eq!(entry_names(&root)?, entries_before);
            assert!(matches!(
                RocksDbWalletStore::open_resumable_with(
                    &wallet_path,
                    Network::ZcashRegtest,
                    budget,
                    &mount,
                )?,
                crate::ResumableWallet::Ready(_)
            ));
        }

        // A wallet in a subdirectory of the mount still builds.
        let rebuilt = build_wallet_with_mounts(
            &canonical_store,
            &root.join("wallet-rebuilt"),
            RocksDbWalletBuildOptions::for_local_tests(),
            &SimulatedMount::Separate(root.clone()),
        )?;
        assert_eq!(
            rebuilt.store.ready_evidence().source_position,
            canonical_source_identity(&canonical_store.ready_evidence()).source_position()
        );
        Ok(())
    }

    #[test]
    fn an_unconfirmed_publication_leaves_a_build_that_is_discarded()
    -> Result<(), Box<dyn std::error::Error>> {
        let sandbox = TempDir::new()?;
        let PublishedCheckpointedWallet {
            canonical_store, ..
        } = publish_checkpointed_wallet(sandbox.path())?;
        let path = sandbox.path().join("built-wallet");
        super::fail_next_publication_confirmation();
        assert!(matches!(
            build_wallet_from_canonical(
                &canonical_store,
                &path,
                RocksDbWalletBuildOptions::for_local_tests()
            ),
            Err(RocksDbWalletError::PublicationUnconfirmed { .. })
        ));
        // The READY record is durable, but the header still names a build.
        let budget = RocksDbResourceBudget::for_local_tests();
        assert!(matches!(
            RocksDbWalletStore::open_ready_for_following(&path, Network::ZcashRegtest, budget),
            Err(RocksDbWalletError::StoreNotReady { .. })
        ));
        crate::RocksDbWalletBuildStore::open(&path, Network::ZcashRegtest, budget)?
            .discard_unpublished()?;
        assert!(!path.exists());
        Ok(())
    }

    #[test]
    fn checkpointed_source_digest_advances_without_a_height_derived_count()
    -> Result<(), crate::RocksDbWalletError> {
        // A canonical checkpoint at height 100 can retain a sequence prefix
        // containing only its post-checkpoint rows. The sequence count is
        // therefore deliberately unrelated to the block height.
        let checkpointed_height = BlockHeight::new(100);
        let source = CanonicalBlockFactsSequenceDigest::from_admitted_checkpoint_parts(
            CanonicalBlockFactsSequenceDigestVersion::V1,
            1,
            [0x7a; 32],
        );
        assert_ne!(source.block_count(), u64::from(checkpointed_height.value()));

        let after = extend_source_sequence_digest(
            source,
            CanonicalBlockFactsDigest::from_reference_encoding(
                CanonicalBlockFactsDigestVersion::CURRENT,
                b"checkpointed height-101 replay",
            ),
        )
        .map_err(super::map_transition_error)?;

        assert_eq!(after.block_count(), 2);
        Ok(())
    }

    #[test]
    #[allow(
        clippy::too_many_lines,
        reason = "the checkpointed follower fixture keeps canonical construction, following, and retained-history assertions together"
    )]
    fn checkpointed_history_follower_reconciles_then_rejects_a_pre_floor_spend()
    -> Result<(), Box<dyn std::error::Error>> {
        let temporary = TempDir::new()?;
        let PublishedCheckpointedWallet {
            activations,
            canonical_store,
            initial_fence,
        } = publish_checkpointed_wallet(temporary.path())?;
        let canonical_path = temporary.path().join("canonical");
        let wallet_path = temporary.path().join("wallet");
        let initial_source = source_identity_from_fence(initial_fence);
        let mut append_accumulator = checkpoint_accumulator(&activations, initial_fence)?;
        let append_block = checkpointed_append_block(
            &mut append_accumulator,
            101,
            [0xa0; 32],
            [0xa1; 32],
            Vec::new(),
        )?;

        let (canonical_store, append_fence) = canonical_store.commit_live_append(
            CanonicalLiveAppend::new(
                initial_fence,
                append_block,
                Vec::new(),
                initial_fence.visible_tip(),
                UnixTimestampMillis::new(1_750_000_100_001),
            ),
            &activations,
        )?;
        let mut secondary = RocksDbCanonicalSecondary::open_ready(
            &canonical_path,
            temporary.path().join("canonical-secondary"),
            &activations,
            zinder_store::CanonicalStoreRequirements::for_blob_retention(RawBlobRetention::None),
            CanonicalReorgPolicy::new(100)?,
            RocksDbResourceBudget::for_local_tests(),
        )?;
        let source_cursor = initial_source.source_position().event_cursor.as_bytes();
        let retained_events = secondary.canonical_event_history(
            CanonicalEventHistoryRequest::new(Some(&source_cursor), NonZeroU32::MIN),
        )?;
        assert_eq!(retained_events.len(), 1);
        assert_eq!(retained_events[0].resulting_fence(), append_fence);
        let replay_range =
            BlockHeightRange::inclusive(BlockHeight::new(101), BlockHeight::new(101));
        let mut following = RocksDbWalletStore::open_ready_for_following(
            &wallet_path,
            Network::ZcashRegtest,
            RocksDbResourceBudget::for_local_tests(),
        )?;
        following.reconcile_canonical_event_sequence(
            initial_source,
            &retained_events,
            append_fence,
            initial_fence.visible_tip(),
            None,
            replay_range,
            test_transition_logical_byte_limit(),
            secondary.scan_canonical_replay_range(replay_range)?,
        )?;

        assert_eq!(
            following.ready_evidence().source_position.tip,
            append_fence.visible_tip()
        );
        assert_eq!(
            following
                .ready_evidence()
                .source_sequence_digest
                .block_count(),
            2
        );

        let precheckpoint_outpoint =
            TransparentOutPoint::new(TransactionId::from_bytes([0x55; 32]), 0);
        let spending_transaction_id = TransactionId::from_bytes([0x66; 32]);
        let public_facts = transparent_spend_public_facts(spending_transaction_id);
        let spending_transaction = CanonicalTransactionFacts {
            public_facts,
            serialized_bytes_digest: SerializedBytesDigest::from_serialized_bytes(&[0x66]),
            intrinsic_value_balances: TransactionIntrinsicValueBalances::default(),
            transparent_inputs: vec![TransparentInputFact::new(0, precheckpoint_outpoint)],
            transparent_outputs: Vec::new(),
            post_quantum_inputs: Vec::new(),
            lockbox_deposits: Vec::new(),
        };
        let missing_predecessor_block = checkpointed_append_block(
            &mut append_accumulator,
            102,
            [0xa1; 32],
            [0xa2; 32],
            vec![spending_transaction],
        )?;
        let (_canonical_store, missing_predecessor_fence) = canonical_store.commit_live_append(
            CanonicalLiveAppend::new(
                append_fence,
                missing_predecessor_block,
                Vec::new(),
                append_fence.visible_tip(),
                UnixTimestampMillis::new(1_750_000_100_002),
            ),
            &activations,
        )?;
        secondary.try_catch_up()?;
        let following_source =
            WalletCanonicalSourceIdentity::from_ready_evidence(following.ready_evidence());
        let following_cursor = following_source.source_position().event_cursor.as_bytes();
        let retained_events = secondary.canonical_event_history(
            CanonicalEventHistoryRequest::new(Some(&following_cursor), NonZeroU32::MIN),
        )?;
        let replay_range =
            BlockHeightRange::inclusive(BlockHeight::new(102), BlockHeight::new(102));
        let outcome = following.reconcile_canonical_event_sequence(
            following_source,
            &retained_events,
            missing_predecessor_fence,
            append_fence.visible_tip(),
            None,
            replay_range,
            test_transition_logical_byte_limit(),
            secondary.scan_canonical_replay_range(replay_range)?,
        );

        assert!(
            matches!(
                &outcome,
                Err(crate::RocksDbWalletError::Contract(
                    WalletProjectionContractError::MissingTransparentPredecessor
                ))
            ),
            "{outcome:?}"
        );
        Ok(())
    }

    #[test]
    #[allow(
        clippy::too_many_lines,
        reason = "one proof keeps the held settlement, the refused transition, the raise, and the restart together"
    )]
    fn raised_depth_retains_an_unsettled_suffix_deeper_than_the_original_depth()
    -> Result<(), Box<dyn std::error::Error>> {
        let temporary = TempDir::new()?;
        let PublishedCheckpointedWallet {
            activations,
            canonical_store,
            initial_fence,
        } = publish_checkpointed_wallet(temporary.path())?;
        let canonical_path = temporary.path().join("canonical");
        let wallet_path = temporary.path().join("wallet");
        let initial_source = source_identity_from_fence(initial_fence);
        let checkpoint_block = initial_fence.visible_tip();
        let mut accumulator = checkpoint_accumulator(&activations, initial_fence)?;
        // The canonical settled tip holds at the checkpoint while two blocks
        // arrive, as it does after a canonical window raise.
        let mut canonical_store = canonical_store;
        let mut fence = initial_fence;
        for (height, parent_hash, block_hash) in
            [(101, [0xa0; 32], [0xa1; 32]), (102, [0xa1; 32], [0xa2; 32])]
        {
            let block = checkpointed_append_block(
                &mut accumulator,
                height,
                parent_hash,
                block_hash,
                Vec::new(),
            )?;
            (canonical_store, fence) = canonical_store.commit_live_append(
                CanonicalLiveAppend::new(
                    fence,
                    block,
                    Vec::new(),
                    checkpoint_block,
                    UnixTimestampMillis::new(1_750_000_100_000 + u64::from(height)),
                ),
                &activations,
            )?;
        }
        drop(canonical_store);
        let secondary = RocksDbCanonicalSecondary::open_ready(
            &canonical_path,
            temporary.path().join("canonical-secondary"),
            &activations,
            zinder_store::CanonicalStoreRequirements::for_blob_retention(RawBlobRetention::None),
            CanonicalReorgPolicy::new(100)?,
            RocksDbResourceBudget::for_local_tests(),
        )?;
        let source_cursor = initial_source.source_position().event_cursor.as_bytes();
        let events = secondary.canonical_event_history(CanonicalEventHistoryRequest::new(
            Some(&source_cursor),
            NonZeroU32::new(2).ok_or("event page limit must be nonzero")?,
        ))?;
        let [first, second] = events.as_slice() else {
            return Err("expected two retained append events".into());
        };
        let mut following = RocksDbWalletStore::open_ready_for_following(
            &wallet_path,
            Network::ZcashRegtest,
            RocksDbResourceBudget::for_local_tests(),
        )?;
        assert_eq!(following.supported_reorg_depth(), 1);
        let replay = |height| {
            let range =
                BlockHeightRange::inclusive(BlockHeight::new(height), BlockHeight::new(height));
            secondary.scan_canonical_replay_range(range)
        };
        following.apply_canonical_event_range(
            initial_source,
            *first,
            first.resulting_fence(),
            checkpoint_block,
            test_transition_logical_byte_limit(),
            replay(101)?,
        )?;
        let after_first =
            WalletCanonicalSourceIdentity::from_ready_evidence(following.ready_evidence());
        let refused = following.apply_canonical_event_range(
            after_first,
            *second,
            second.resulting_fence(),
            checkpoint_block,
            test_transition_logical_byte_limit(),
            replay(102)?,
        );
        assert!(
            matches!(
                refused,
                Err(crate::RocksDbWalletError::WalletProjectionRebuildRequired { .. })
            ),
            "{refused:?}"
        );

        following.raise_supported_reorg_depth(2)?;
        following.apply_canonical_event_range(
            after_first,
            *second,
            second.resulting_fence(),
            checkpoint_block,
            test_transition_logical_byte_limit(),
            replay(102)?,
        )?;
        assert_eq!(following.ready_evidence().row_counts.reorg_undo_count, 2);
        assert_eq!(following.ready_evidence().settled_tip, checkpoint_block);
        drop(following);

        let mut reopened = RocksDbWalletStore::open_ready_for_following(
            &wallet_path,
            Network::ZcashRegtest,
            RocksDbResourceBudget::for_local_tests(),
        )?;
        assert_eq!(reopened.supported_reorg_depth(), 2);
        let lowered = reopened.raise_supported_reorg_depth(1);
        assert!(
            matches!(
                lowered,
                Err(crate::RocksDbWalletError::WalletProjectionRebuildRequired { .. })
            ),
            "{lowered:?}"
        );
        assert_eq!(reopened.supported_reorg_depth(), 2);
        Ok(())
    }

    #[cfg(unix)]
    const TRANSITION_CRASH_CHILD: &str = "transition::tests::wallet_transition_crash_child";

    #[test]
    fn wallet_transition_crash_child() -> Result<(), Box<dyn std::error::Error>> {
        let Some(child) = process_crash::crash_child() else {
            return Ok(());
        };
        let secondary = open_checkpointed_secondary(child.store_path(), "canonical-secondary")?;
        let mut following = RocksDbWalletStore::open_ready_for_following(
            child.store_path().join("wallet"),
            Network::ZcashRegtest,
            RocksDbResourceBudget::for_local_tests(),
        )?;
        apply_next_retained_event(&secondary, &mut following)?;
        Err("wallet transition returned without reaching its crash point".into())
    }

    #[cfg(unix)]
    const CRASH_OUTPUT_VALUE_ZAT: u64 = 7;

    #[cfg(unix)]
    #[test]
    fn wallet_transition_reopens_at_one_complete_publication_across_process_abort()
    -> Result<(), Box<dyn std::error::Error>> {
        let address = TransparentLockHash::of_script_pub_key(&[0xc9]);
        let crash_transaction_id = TransactionId::from_bytes([0xc8; 32]);
        let created_outpoint = TransparentOutPoint::new(crash_transaction_id, 0);
        for crash_point in ["before_atomic_write", "after_atomic_write"] {
            let temporary = TempDir::new()?;
            let published = publish_checkpointed_wallet(temporary.path())?;
            let initial_fence = published.initial_fence;
            let mut accumulator = checkpoint_accumulator(&published.activations, initial_fence)?;
            let append_block = checkpointed_append_block(
                &mut accumulator,
                101,
                [0xa0; 32],
                [0xa1; 32],
                vec![coinbase_output_transaction(
                    crash_transaction_id,
                    vec![TransparentOutputFact::script(
                        0,
                        CRASH_OUTPUT_VALUE_ZAT,
                        [0xc9],
                    )],
                )],
            )?;
            let (canonical_store, append_fence) = published.canonical_store.commit_live_append(
                CanonicalLiveAppend::new(
                    initial_fence,
                    append_block,
                    Vec::new(),
                    initial_fence.visible_tip(),
                    UnixTimestampMillis::new(1_750_000_100_001),
                ),
                &published.activations,
            )?;
            drop(canonical_store);

            process_crash::run_crash_child(
                TRANSITION_CRASH_CHILD,
                temporary.path(),
                &format!("wallet_projection.transition.{crash_point}"),
            )?;

            let committed = crash_point == "after_atomic_write";
            let expected_fence = if committed {
                append_fence
            } else {
                initial_fence
            };
            assert_crash_transition_rows(
                temporary.path(),
                expected_fence,
                address,
                created_outpoint,
                committed,
            )?;
            if !committed {
                let mut reopened = RocksDbWalletStore::open_ready_for_following(
                    temporary.path().join("wallet"),
                    Network::ZcashRegtest,
                    RocksDbResourceBudget::for_local_tests(),
                )?;
                let secondary = open_checkpointed_secondary(temporary.path(), "resume-secondary")?;
                apply_next_retained_event(&secondary, &mut reopened)?;
                drop(reopened);
                assert_crash_transition_rows(
                    temporary.path(),
                    append_fence,
                    address,
                    created_outpoint,
                    true,
                )?;
            }
        }
        Ok(())
    }

    #[cfg(unix)]
    const BUILD_PUBLICATION_CRASH_CHILD: &str = "transition::tests::build_publication_crash_child";

    #[cfg(unix)]
    #[test]
    fn build_publication_crash_child() -> Result<(), Box<dyn std::error::Error>> {
        let Some(child) = process_crash::crash_child() else {
            return Ok(());
        };
        let mut secondary =
            open_checkpointed_secondary(child.store_path(), "build-publication-crash-secondary")?;
        crate::build_wallet_from_canonical_secondary(
            &mut secondary,
            child.store_path().join("crash-wallet"),
            crate::RocksDbWalletBuildOptions::for_local_tests(),
            || false,
        )?;
        Err("build publication completed without hitting crash point".into())
    }

    #[cfg(unix)]
    fn seed_canonical_with_crash_append(
        root: &Path,
        crash_transaction_id: TransactionId,
    ) -> Result<CanonicalEventFence, Box<dyn std::error::Error>> {
        let published = publish_checkpointed_wallet(root)?;
        let initial_fence = published.initial_fence;
        let mut accumulator = checkpoint_accumulator(&published.activations, initial_fence)?;
        let append_block = checkpointed_append_block(
            &mut accumulator,
            101,
            [0xa0; 32],
            [0xa1; 32],
            vec![coinbase_output_transaction(
                crash_transaction_id,
                vec![TransparentOutputFact::script(
                    0,
                    CRASH_OUTPUT_VALUE_ZAT,
                    [0xc9],
                )],
            )],
        )?;
        let (_canonical_store, append_fence) = published.canonical_store.commit_live_append(
            CanonicalLiveAppend::new(
                initial_fence,
                append_block,
                Vec::new(),
                initial_fence.visible_tip(),
                UnixTimestampMillis::new(1_750_000_100_001),
            ),
            &published.activations,
        )?;
        Ok(append_fence)
    }

    #[cfg(unix)]
    #[test]
    fn build_publication_crashes_preserve_atomic_publish_across_process_abort()
    -> Result<(), Box<dyn std::error::Error>> {
        let address = TransparentLockHash::of_script_pub_key(&[0xc9]);
        let crash_transaction_id = TransactionId::from_bytes([0xc8; 32]);
        let created_outpoint = TransparentOutPoint::new(crash_transaction_id, 0);
        let options = crate::RocksDbWalletBuildOptions::for_local_tests();

        // Until the header says the build finished, the next start discards
        // it, even when its READY record is already durable.
        for crash_point in [
            "wallet_projection.build_publication.before_atomic_write",
            "wallet_projection.build_publication.after_atomic_write",
        ] {
            assert_crashed_build_is_rebuilt(crash_point, crash_transaction_id, address)?;
        }

        let after_dir = TempDir::new()?;
        let after_fence = seed_canonical_with_crash_append(after_dir.path(), crash_transaction_id)?;
        process_crash::run_crash_child(
            BUILD_PUBLICATION_CRASH_CHILD,
            after_dir.path(),
            "wallet_projection.build_publication.after_finished_header",
        )?;
        let after_wallet = after_dir.path().join("crash-wallet");
        assert!(crate::RocksDbWalletSecondary::primary_is_ready(
            &after_wallet,
            Network::ZcashRegtest
        )?);
        let following = RocksDbWalletStore::open_ready_for_following(
            &after_wallet,
            Network::ZcashRegtest,
            options.resource_budget,
        )?;
        let source = WalletCanonicalSourceIdentity::from_ready_evidence(following.ready_evidence());
        let reopened = following.into_ready_store(source)?;
        assert_eq!(
            reopened.ready_evidence().source_position.tip,
            after_fence.visible_tip()
        );
        assert_eq!(reopened.address_balance(address)?, CRASH_OUTPUT_VALUE_ZAT);
        assert!(reopened.find_unspent_output(created_outpoint)?.is_some());
        Ok(())
    }

    #[cfg(unix)]
    fn assert_crashed_build_is_rebuilt(
        crash_point: &str,
        crash_transaction_id: TransactionId,
        address: TransparentLockHash,
    ) -> Result<(), Box<dyn std::error::Error>> {
        let options = crate::RocksDbWalletBuildOptions::for_local_tests();
        let before_dir = TempDir::new()?;
        let before_fence =
            seed_canonical_with_crash_append(before_dir.path(), crash_transaction_id)?;
        process_crash::run_crash_child(
            BUILD_PUBLICATION_CRASH_CHILD,
            before_dir.path(),
            crash_point,
        )?;
        let before_wallet = before_dir.path().join("crash-wallet");
        assert!(before_wallet.is_dir());
        assert!(!crate::RocksDbWalletSecondary::primary_is_ready(
            &before_wallet,
            Network::ZcashRegtest
        )?);
        crate::RocksDbWalletBuildStore::open(
            &before_wallet,
            Network::ZcashRegtest,
            options.resource_budget,
        )?
        .discard_unpublished()?;
        assert!(!before_wallet.exists());
        let mut secondary =
            open_checkpointed_secondary(before_dir.path(), "build-publication-rebuild-secondary")?;
        let rebuilt = crate::build_wallet_from_canonical_secondary(
            &mut secondary,
            &before_wallet,
            options,
            || false,
        )?;
        assert_eq!(
            rebuilt.store.ready_evidence().source_position.tip,
            before_fence.visible_tip()
        );
        assert_eq!(
            rebuilt.store.address_balance(address)?,
            CRASH_OUTPUT_VALUE_ZAT
        );
        Ok(())
    }

    /// Reopens the wallet at `expected_fence` and asserts that every row family
    /// the crash transition writes holds its rows exactly when `committed`.
    #[cfg(unix)]
    fn assert_crash_transition_rows(
        root: &Path,
        expected_fence: CanonicalEventFence,
        address: TransparentLockHash,
        created_outpoint: TransparentOutPoint,
        committed: bool,
    ) -> Result<(), Box<dyn std::error::Error>> {
        let following = RocksDbWalletStore::open_ready_for_following(
            root.join("wallet"),
            Network::ZcashRegtest,
            RocksDbResourceBudget::for_local_tests(),
        )?;
        let evidence = following.ready_evidence();
        assert_eq!(evidence.source_position.tip, expected_fence.visible_tip());
        assert_eq!(
            evidence.source_sequence_digest,
            expected_fence.sequence_digest()
        );
        let source = WalletCanonicalSourceIdentity::from_ready_evidence(evidence);
        let wallet = following.into_ready_store(source)?;

        let unspent = wallet.find_unspent_output(created_outpoint)?;
        assert_eq!(unspent.is_some(), committed);
        if let Some(output) = &unspent {
            assert_eq!(output.lock_hash(), address);
            assert_eq!(output.value_zat, CRASH_OUTPUT_VALUE_ZAT);
            assert_eq!(output.created_at.block.height, BlockHeight::new(101));
        }
        let address_unspent =
            wallet.address_unspent_outputs_page(address, None, NonZeroU16::MIN)?;
        assert_eq!(
            address_unspent.outputs,
            unspent.into_iter().collect::<Vec<_>>()
        );
        let history = wallet.address_transaction_history_page(address, None, NonZeroU16::MIN)?;
        assert_eq!(history.transactions.len(), usize::from(committed));
        assert_eq!(
            wallet.address_balance(address)?,
            if committed { CRASH_OUTPUT_VALUE_ZAT } else { 0 }
        );
        assert_eq!(wallet.utxo_summary().utxo_count, u64::from(committed));

        let undo = wallet.find_reorg_undo(BlockHeight::new(101))?;
        assert_eq!(undo.is_some(), committed);
        if let Some(undo) = undo {
            assert_eq!(
                undo.created_outpoints,
                vec![WalletOutpointKey::new(created_outpoint)]
            );
            assert_eq!(undo.displaced_outputs, [] as [StoredWalletUnspentOutput; 0]);
            assert_eq!(undo.address_transaction_keys.len(), 1);
            assert_eq!(
                undo.source_sequence_digest_after,
                expected_fence.sequence_digest()
            );
        }
        Ok(())
    }

    fn apply_next_retained_event(
        secondary: &RocksDbCanonicalSecondary,
        following: &mut RocksDbWalletFollowingStore,
    ) -> Result<(), Box<dyn std::error::Error>> {
        let source = WalletCanonicalSourceIdentity::from_ready_evidence(following.ready_evidence());
        let cursor = source.source_position().event_cursor.as_bytes();
        let retained_events = secondary.canonical_event_history(
            CanonicalEventHistoryRequest::new(Some(&cursor), NonZeroU32::MIN),
        )?;
        let event = *retained_events
            .first()
            .ok_or("no retained canonical event follows the wallet cursor")?;
        following.apply_canonical_event_range(
            source,
            event,
            event.resulting_fence(),
            source.settled_tip(),
            test_transition_logical_byte_limit(),
            secondary.scan_canonical_replay_range(event.committed_range())?,
        )?;
        Ok(())
    }

    fn open_checkpointed_secondary(
        root: &Path,
        secondary_directory: &str,
    ) -> Result<RocksDbCanonicalSecondary, Box<dyn std::error::Error>> {
        Ok(RocksDbCanonicalSecondary::open_ready(
            root.join("canonical"),
            root.join(secondary_directory),
            &checkpointed_activations()?,
            zinder_store::CanonicalStoreRequirements::for_blob_retention(RawBlobRetention::None),
            CanonicalReorgPolicy::new(100)?,
            RocksDbResourceBudget::for_local_tests(),
        )?)
    }

    struct PublishedCheckpointedWallet {
        activations: NetworkUpgradeActivations,
        canonical_store: RocksDbCanonicalStore,
        initial_fence: CanonicalEventFence,
    }

    /// Publishes a canonical store checkpointed at height 100 under
    /// `root/canonical` and an empty READY wallet under `root/wallet`.
    fn publish_checkpointed_wallet(
        root: &Path,
    ) -> Result<PublishedCheckpointedWallet, Box<dyn std::error::Error>> {
        let activations = checkpointed_activations()?;
        let predecessor = BlockId::new(BlockHeight::new(99), BlockHash::from_bytes([0x99; 32]));
        let checkpoint_block =
            BlockId::new(BlockHeight::new(100), BlockHash::from_bytes([0xa0; 32]));
        let plan = CanonicalStoreBuildPlan::checkpointed(
            &activations,
            CommitmentTreeCheckpoint::new(predecessor, 99, CommitmentTreeFrontiers::default()),
            checkpoint_block,
            RawBlobRetention::None,
            CanonicalReorgPolicy::new(100)?,
        )?;
        let mut canonical_builder = RocksDbCanonicalBuilder::create_fresh(
            root.join("canonical"),
            plan,
            RocksDbResourceBudget::for_local_tests(),
        )?;
        canonical_builder.bulk_load_blocks(
            &activations,
            [Ok::<_, std::io::Error>(checkpointed_build_block(
                100, [0x99; 32], [0xa0; 32], true,
            )?)],
        )?;
        canonical_builder.load_subtree_roots(std::iter::empty())?;
        canonical_builder.confirm_source_tip_checkpoint(&CommitmentTreeCheckpoint::new(
            checkpoint_block,
            100,
            CommitmentTreeFrontiers::default(),
        ))?;
        let validated = canonical_builder.prepare_cold_certified_publication()?;
        let publication = validated.prepare_baseline(CanonicalBaselinePublication::new(
            checkpoint_block,
            UnixTimestampMillis::new(1_750_000_100_000),
        ))?;
        let canonical_store = validated.publish_baseline(publication)?;
        let initial_fence = canonical_store.event_fence();
        assert_eq!(initial_fence.sequence_digest().block_count(), 1);
        publish_empty_wallet(root, initial_fence)?;
        Ok(PublishedCheckpointedWallet {
            activations,
            canonical_store,
            initial_fence,
        })
    }

    fn publish_empty_wallet(
        root: &Path,
        initial_fence: CanonicalEventFence,
    ) -> Result<(), Box<dyn std::error::Error>> {
        publish_empty_wallet_at(&root.join("wallet"), initial_fence, 1)
    }

    fn publish_empty_wallet_at(
        wallet_path: &Path,
        initial_fence: CanonicalEventFence,
        supported_reorg_depth: u32,
    ) -> Result<(), Box<dyn std::error::Error>> {
        let initial_source = source_identity_from_fence(initial_fence);
        let wallet_build_store = RocksDbWalletBuildStore::create_fresh(
            wallet_path,
            Network::ZcashRegtest,
            zinder_wallet_projection::WalletProjectionBuildPlan::new(initial_source.settled_tip()),
            supported_reorg_depth,
            RocksDbResourceBudget::for_local_tests(),
        )?;
        let wallet_builder = RocksDbWalletBuilder::create_fresh(wallet_build_store)?;
        let checkpoint_block_hash = WalletBlockHash::new(initial_fence.visible_tip());
        let encoded_key = checkpoint_block_hash.encode_key();
        let encoded_value = checkpoint_block_hash.encode_value();
        {
            let block_hash_family = column_family(
                wallet_builder.test_bounded_open(),
                BLOCK_HASH_BY_HEIGHT_COLUMN_FAMILY,
            )?;
            wallet_builder.test_bounded_open().db.put_cf(
                &block_hash_family,
                encoded_key,
                encoded_value,
            )?;
        }
        let mut projection_digest = WalletProjectionDigestBuilder::new();
        projection_digest.append_row(
            zinder_wallet_projection::WalletProjectionRowFamily::BlockHashByHeight,
            &encoded_key,
            &encoded_value,
        )?;
        let row_counts = projection_digest.row_counts();
        let (projection_accumulator, projection_display_digest) =
            projection_digest.finish_with_accumulator();
        let ready_evidence = WalletProjectionReadyEvidence {
            source_position: WalletProjectionSourcePosition::new(
                initial_fence.chain_epoch_id(),
                initial_fence.visible_tip(),
                initial_fence.chain_event_sequence(),
            ),
            source_sequence_digest: initial_fence.sequence_digest(),
            settled_tip: initial_fence.visible_tip(),
            projection_digest: projection_display_digest,
            projection_accumulator,
            row_counts,
            utxo_summary: WalletUtxoSetSummary {
                utxo_count: 0,
                total_value_zat: 0,
                commitment: TransparentUtxoSetCommitment::empty(),
            },
        };
        wallet_builder
            .reopen_for_validation()?
            .0
            .validate_rows(
                ready_evidence,
                WalletColdValidationConfig {
                    max_accounted_reorg_undo_bytes: 16 * 1024 * 1024,
                    family_scan_ranges: std::num::NonZeroU32::MIN,
                    min_rows_per_scan_range: std::num::NonZeroU64::MIN,
                    progress: None,
                },
            )?
            .publish_ready()?;
        Ok(())
    }

    fn checkpoint_accumulator(
        activations: &NetworkUpgradeActivations,
        checkpoint_fence: CanonicalEventFence,
    ) -> Result<CommitmentTreeAccumulator, Box<dyn std::error::Error>> {
        Ok(CommitmentTreeAccumulator::from_validated_frontiers(
            checkpoint_fence.visible_tip().height,
            &CommitmentTreeFrontiers::default(),
            activations,
        )?)
    }

    /// Builds the next live block above the checkpoint, advancing `accumulator`.
    fn checkpointed_append_block(
        accumulator: &mut CommitmentTreeAccumulator,
        height: u32,
        parent_hash: [u8; 32],
        block_hash: [u8; 32],
        transactions: Vec<CanonicalTransactionFacts>,
    ) -> Result<CanonicalBuildBlock, Box<dyn std::error::Error>> {
        let mut block = checkpointed_build_block_with_transactions(
            height,
            parent_hash,
            block_hash,
            false,
            transactions,
        )?;
        let block_id = BlockId::new(
            block.facts.block_header.height,
            block.facts.block_header.block_hash,
        );
        accumulator.append_block_commitments(block_id.height, &[], &[], &[])?;
        block.tip_metadata = accumulator.tip_metadata();
        block.tree_state_checkpoint = Some(CommitmentTreeCheckpoint::new(
            block_id,
            height,
            accumulator.validated_frontiers()?,
        ));
        Ok(block)
    }

    fn checkpointed_activations()
    -> Result<NetworkUpgradeActivations, zinder_core::NetworkUpgradeActivationsError> {
        let activations = [
            ("Overwinter", 1, 100),
            ("Sapling", 2, 101),
            ("Blossom", 3, 102),
            ("Heartwood", 4, 103),
            ("Canopy", 5, 104),
            ("NU5", 6, 105),
            ("NU6", 7, 106),
            ("NU6.1", 8, 107),
            ("NU6.2", 9, 108),
            ("NU6.3", 10, 109),
        ]
        .into_iter()
        .map(
            |(name, branch_id, activation_height)| NetworkUpgradeActivation {
                branch_id: ConsensusBranchId::new(branch_id),
                activation_height: BlockHeight::new(activation_height),
                name: name.to_owned(),
            },
        )
        .collect();
        NetworkUpgradeActivations::new(Network::ZcashRegtest, activations)
    }

    fn test_transition_logical_byte_limit() -> NonZeroU64 {
        NonZeroU64::new(512 * 1024 * 1024).unwrap_or(NonZeroU64::MIN)
    }

    fn transparent_spend_public_facts(transaction_id: TransactionId) -> TransactionPublicFacts {
        TransactionPublicFacts {
            transaction_id,
            auth_digest: None,
            wtxid: None,
            version: TransactionVersion::Unsupported {
                effective_version: 0,
                version_group_id: None,
            },
            consensus_branch_id: None,
            lock_time: LockTime::Unlocked,
            expiry_height: None,
            size_bytes: 1,
            counts: zinder_testkit::with_fixture_transparent_sizes(TransactionComponentCounts {
                transparent_input_count: 1,
                ..TransactionComponentCounts::EMPTY
            }),
            orchard_value_balance_zat: None,
            orchard_anchor: None,
            ironwood_value_balance_zat: None,
            privacy_shape: PrivacyShape::Unclassified,
            is_coinbase: false,
            unsupported_sections: vec![UnsupportedSection::FutureVersionHeader],
            explicit_fee_zat: None,
            zip233_amount_zat: None,
        }
    }

    fn coinbase_output_transaction(
        transaction_id: TransactionId,
        outputs: Vec<TransparentOutputFact>,
    ) -> CanonicalTransactionFacts {
        let mut coinbase = transparent_spend_transaction(
            transaction_id,
            vec![TransparentInputFact::new(
                0,
                TransparentOutPoint::COINBASE_SENTINEL,
            )],
            outputs,
        );
        coinbase.public_facts.version = TransactionVersion::V4;
        coinbase.public_facts.is_coinbase = true;
        coinbase.public_facts.unsupported_sections = Vec::new();
        coinbase
    }

    fn transparent_spend_transaction(
        transaction_id: TransactionId,
        transparent_inputs: Vec<TransparentInputFact>,
        transparent_outputs: Vec<TransparentOutputFact>,
    ) -> CanonicalTransactionFacts {
        let mut public_facts = transparent_spend_public_facts(transaction_id);
        public_facts.counts =
            zinder_testkit::with_fixture_transparent_sizes(TransactionComponentCounts {
                transparent_input_count: u32::try_from(transparent_inputs.len())
                    .unwrap_or(u32::MAX),
                transparent_output_count: u32::try_from(transparent_outputs.len())
                    .unwrap_or(u32::MAX),
                ..TransactionComponentCounts::EMPTY
            });
        CanonicalTransactionFacts {
            public_facts,
            serialized_bytes_digest: SerializedBytesDigest::from_serialized_bytes(&[0x66]),
            intrinsic_value_balances: TransactionIntrinsicValueBalances::default(),
            transparent_inputs,
            transparent_outputs,
            post_quantum_inputs: Vec::new(),
            lockbox_deposits: Vec::new(),
        }
    }

    fn checkpointed_build_block(
        height: u32,
        parent_hash: [u8; 32],
        block_hash: [u8; 32],
        is_tip: bool,
    ) -> Result<CanonicalBuildBlock, zinder_canonical_facts::CanonicalBlockReplayEncodeError> {
        checkpointed_build_block_with_transactions(
            height,
            parent_hash,
            block_hash,
            is_tip,
            Vec::new(),
        )
    }

    fn checkpointed_build_block_with_transactions(
        height: u32,
        parent_hash: [u8; 32],
        block_hash: [u8; 32],
        is_tip: bool,
        transactions: Vec<CanonicalTransactionFacts>,
    ) -> Result<CanonicalBuildBlock, zinder_canonical_facts::CanonicalBlockReplayEncodeError> {
        let block_height = BlockHeight::new(height);
        let block_hash = BlockHash::from_bytes(block_hash);
        let facts = CanonicalBlockFacts {
            block_header: BlockHeaderArtifact::new(
                block_height,
                block_hash,
                BlockHash::from_bytes(parent_hash),
                [0; 32],
                [0; 32],
                i64::from(height),
                0,
                [0; 32],
                0,
                0,
            ),
            serialized_bytes_digest: SerializedBytesDigest::from_serialized_bytes(
                &block_hash.as_bytes(),
            ),
            transactions,
        };
        let compact_block = CompactBlock::empty(
            BlockId::new(block_height, block_hash),
            BlockHash::from_bytes(parent_hash),
            height,
            CompactChainMetadata {
                sapling_commitment_tree_size: 0,
                orchard_commitment_tree_size: 0,
                ironwood_commitment_tree_size: 0,
            },
        );
        let replay_envelope = encode_canonical_block_replay(
            &facts,
            CanonicalBlockReplayFormatVersion::CURRENT,
            CanonicalBlockFactsDigestVersion::CURRENT,
        )?;
        Ok(CanonicalBuildBlock {
            proof_input: None,
            facts,
            replay_envelope,
            compact_block,
            tip_metadata: ChainTipMetadata::new(0, 0, 0),
            tree_state_checkpoint: is_tip.then(|| {
                CommitmentTreeCheckpoint::new(
                    BlockId::new(block_height, block_hash),
                    height,
                    CommitmentTreeFrontiers::default(),
                )
            }),
            transaction_blobs: Vec::new(),
            block_blob: None,
        })
    }

    /// Durable outputs the read-gate transition spends, each at its own address.
    const READ_GATE_SPENDS: u8 = 3;

    /// Outputs the read-gate transition creates, each at a new address.
    const READ_GATE_CREATED_OUTPUTS: u8 = 2;

    /// A checkpointed canonical chain for measuring planner reads, with an
    /// empty READY wallet at its height-100 checkpoint.
    ///
    /// Block 101 funds [`READ_GATE_SPENDS`] outputs, each at its own address.
    /// Block 102 spends them all and creates [`READ_GATE_CREATED_OUTPUTS`]
    /// outputs at new addresses in one transaction, and a second transaction
    /// spends the first of those outputs.
    struct ReadGateChain {
        temporary: TempDir,
        secondary: RocksDbCanonicalSecondary,
        funded_fence: CanonicalEventFence,
        activations: NetworkUpgradeActivations,
        canonical_store: RocksDbCanonicalStore,
        fence: CanonicalEventFence,
        accumulator: CommitmentTreeAccumulator,
    }

    impl ReadGateChain {
        fn publish() -> Result<Self, Box<dyn std::error::Error>> {
            let temporary = TempDir::new()?;
            let PublishedCheckpointedWallet {
                activations,
                canonical_store,
                initial_fence,
            } = publish_checkpointed_wallet(temporary.path())?;
            let mut accumulator = checkpoint_accumulator(&activations, initial_fence)?;
            let funding = coinbase_output_transaction(
                READ_GATE_FUNDING_ID,
                (0..READ_GATE_SPENDS)
                    .map(|lane| read_gate_output(lane, lane))
                    .collect(),
            );
            let funded_block = checkpointed_append_block(
                &mut accumulator,
                101,
                [0xa0; 32],
                [0xa1; 32],
                vec![funding],
            )?;
            let (canonical_store, funded_fence) = canonical_store.commit_live_append(
                CanonicalLiveAppend::new(
                    initial_fence,
                    funded_block,
                    Vec::new(),
                    initial_fence.visible_tip(),
                    UnixTimestampMillis::new(1_750_000_100_101),
                ),
                &activations,
            )?;
            let spending_block = checkpointed_append_block(
                &mut accumulator,
                102,
                [0xa1; 32],
                [0xa2; 32],
                read_gate_spending_transactions(),
            )?;
            let (canonical_store, fence) = canonical_store.commit_live_append(
                CanonicalLiveAppend::new(
                    funded_fence,
                    spending_block,
                    Vec::new(),
                    funded_fence.visible_tip(),
                    UnixTimestampMillis::new(1_750_000_100_102),
                ),
                &activations,
            )?;
            let secondary = open_checkpointed_secondary(temporary.path(), "canonical-secondary")?;
            Ok(Self {
                temporary,
                secondary,
                funded_fence,
                activations,
                canonical_store,
                fence,
                accumulator,
            })
        }

        /// Appends block 103, which spends block 102's unspent created
        /// output and pays a new address, and catches the secondary up.
        fn append_follow_up_block(mut self) -> Result<Self, Box<dyn std::error::Error>> {
            let spend = transparent_spend_transaction(
                TransactionId::from_bytes([0x74; 32]),
                vec![TransparentInputFact::new(
                    0,
                    TransparentOutPoint::new(READ_GATE_SPENDING_ID, 1),
                )],
                vec![read_gate_output(0, 0x40)],
            );
            let block = checkpointed_append_block(
                &mut self.accumulator,
                103,
                [0xa2; 32],
                [0xa3; 32],
                vec![spend],
            )?;
            let settled_tip = self.fence.visible_tip();
            (self.canonical_store, self.fence) = self.canonical_store.commit_live_append(
                CanonicalLiveAppend::new(
                    self.fence,
                    block,
                    Vec::new(),
                    settled_tip,
                    UnixTimestampMillis::new(1_750_000_100_103),
                ),
                &self.activations,
            )?;
            self.secondary.try_catch_up()?;
            Ok(self)
        }

        /// Opens the wallet and applies block 101, leaving block 102 next.
        fn funded_wallet(&self) -> Result<RocksDbWalletStore, Box<dyn std::error::Error>> {
            let following = RocksDbWalletStore::open_ready_for_following(
                self.temporary.path().join("wallet"),
                Network::ZcashRegtest,
                RocksDbResourceBudget::for_local_tests(),
            )?;
            let source =
                WalletCanonicalSourceIdentity::from_ready_evidence(following.ready_evidence());
            let mut wallet = following.into_ready_store(source)?;
            self.apply_next_block(&mut wallet)?;
            Ok(wallet)
        }

        /// Applies the next block, settling the wallet one block below it.
        fn apply_next_block(
            &self,
            wallet: &mut RocksDbWalletStore,
        ) -> Result<(), Box<dyn std::error::Error>> {
            let settled_tip = wallet.ready_evidence().source_position.tip;
            apply_next_event_settling_at(wallet, &self.secondary, settled_tip)
        }

        /// Plans block 102 on `wallet` within `max_logical_bytes` and cancels
        /// it before its write.
        fn plan_spending_block(
            &self,
            wallet: &mut RocksDbWalletStore,
            max_logical_bytes: NonZeroU64,
        ) -> Result<Result<u64, RocksDbWalletError>, Box<dyn std::error::Error>> {
            plan_next_event_and_cancel(
                wallet,
                &self.secondary,
                self.funded_fence.visible_tip(),
                max_logical_bytes,
            )
        }

        /// Asserts that `wallet` equals a cold build of the whole chain.
        fn assert_matches_cold_build(
            &self,
            wallet: &RocksDbWalletStore,
        ) -> Result<(), Box<dyn std::error::Error>> {
            let cold = build_wallet_from_canonical(
                &self.secondary,
                self.temporary.path().join("wallet-cold"),
                RocksDbWalletBuildOptions {
                    supported_reorg_depth: 1,
                    ..RocksDbWalletBuildOptions::for_local_tests()
                },
            )?;
            assert_eq!(wallet.ready_evidence(), cold.store.ready_evidence());
            Ok(())
        }
    }

    const READ_GATE_FUNDING_ID: TransactionId = TransactionId::from_bytes([0x71; 32]);
    const READ_GATE_SPENDING_ID: TransactionId = TransactionId::from_bytes([0x72; 32]);

    /// Block 102's transactions: one spends every funded output and creates
    /// the new outputs, and the next spends the first new output.
    fn read_gate_spending_transactions() -> Vec<CanonicalTransactionFacts> {
        let spending = transparent_spend_transaction(
            READ_GATE_SPENDING_ID,
            (0..READ_GATE_SPENDS)
                .map(|lane| {
                    TransparentInputFact::new(
                        u32::from(lane),
                        TransparentOutPoint::new(READ_GATE_FUNDING_ID, u32::from(lane)),
                    )
                })
                .collect(),
            (0..READ_GATE_CREATED_OUTPUTS)
                .map(|lane| read_gate_output(lane, READ_GATE_SPENDS + lane))
                .collect(),
        );
        let same_block_spend = transparent_spend_transaction(
            TransactionId::from_bytes([0x73; 32]),
            vec![TransparentInputFact::new(
                0,
                TransparentOutPoint::new(READ_GATE_SPENDING_ID, 0),
            )],
            Vec::new(),
        );
        vec![spending, same_block_spend]
    }

    /// Point reads of the read-gate transition for a plan that remembers
    /// each durable read until it writes the row.
    ///
    /// Each spend of a durable output reads its unspent, address-index, and
    /// balance rows and proves its spent row absent. Each created output
    /// proves its unspent, spent, and address-index rows and its new
    /// address's balance absent. The same-block spend finds its rows among
    /// the plan's writes, and its spent row among the absences the plan
    /// already observed. Each touched address proves one address-transaction
    /// row absent, and the block proves its new block-hash and undo rows absent
    /// and reads the one undo row it prunes.
    const fn remembered_read_gate_keys_read() -> u64 {
        let spends = READ_GATE_SPENDS as u64;
        let created_outputs = READ_GATE_CREATED_OUTPUTS as u64;
        let touched_addresses = spends + created_outputs + 1;
        4 * spends + 4 * created_outputs + touched_addresses + 3
    }

    /// Point reads of the read-gate transition for a plan that remembers no
    /// durable read.
    ///
    /// A spend of a durable output reads its unspent row, reads its
    /// address-index row, reads its balance once to check the new total, once
    /// to compute it, and once to remove the old
    /// row, and proves its spent row absent: 7 reads. A created output proves
    /// its unspent, spent, and address-index rows absent, and proves its
    /// balance absent to check, compute, and insert the new total: 6 reads.
    /// The same-block spend proves its spent row absent again. Address
    /// transactions, block hashes, and undo rows cost what they cost with the memo.
    const fn unremembered_read_gate_keys_read() -> u64 {
        let spends = READ_GATE_SPENDS as u64;
        let created_outputs = READ_GATE_CREATED_OUTPUTS as u64;
        let touched_addresses = spends + created_outputs + 1;
        6 * spends + 6 * created_outputs + 1 + touched_addresses + 3
    }

    /// Which input of the spending block names which coin of the funding
    /// coinbase.
    #[derive(Clone, Copy)]
    enum FundedSpend {
        /// A post-quantum input spends the post-quantum coin.
        Matched,
        /// A post-quantum input names the script output.
        PostQuantumInputNamesScriptOutput,
        /// A script input names the post-quantum output.
        ScriptInputNamesPostQuantumOutput,
        /// Two post-quantum inputs of one transaction spend the post-quantum
        /// coin.
        PostQuantumCoinSpentTwice,
    }

    /// Where the canonical store settles the last block of a test chain.
    ///
    /// A cold build bulk-loads blocks at or below the settled tip and replays
    /// the blocks above it as the live tail, so each placement sends the
    /// block through a different projection path.
    #[derive(Clone, Copy, Debug)]
    enum LastBlockSettlement {
        /// The last block stays above the settled tip.
        AboveSettledTip,
        /// The last block is the settled tip.
        AtSettledTip,
    }

    impl LastBlockSettlement {
        const BOTH: [Self; 2] = [Self::AboveSettledTip, Self::AtSettledTip];

        /// The settled tip that accompanies appending `block` above
        /// `previous_tip`.
        const fn settled_tip(self, previous_tip: BlockId, block: BlockId) -> BlockId {
            match self {
                Self::AboveSettledTip => previous_tip,
                Self::AtSettledTip => block,
            }
        }
    }

    /// Applies the next retained event, settling its block as `settlement`
    /// says.
    fn apply_next_event_settling(
        wallet: &mut RocksDbWalletStore,
        secondary: &RocksDbCanonicalSecondary,
        settlement: LastBlockSettlement,
    ) -> Result<(), Box<dyn std::error::Error>> {
        let event = next_retained_event(secondary, wallet)?;
        let settled_tip = settlement.settled_tip(
            wallet.ready_evidence().source_position.tip,
            event.resulting_fence().visible_tip(),
        );
        apply_next_event_settling_at(wallet, secondary, settled_tip)
    }

    /// Commits a funding coinbase and a spending block, and returns the
    /// coinbase transaction ID.
    ///
    /// The version 7 coinbase pays a script output and a post-quantum output.
    /// The spending block's transaction spends one of them as `funded_spend`
    /// says, and `settlement` places that block.
    fn commit_post_quantum_fund_and_spend(
        root: &Path,
        funded_spend: FundedSpend,
        settlement: LastBlockSettlement,
    ) -> Result<TransactionId, Box<dyn std::error::Error>> {
        let PublishedCheckpointedWallet {
            activations,
            canonical_store,
            initial_fence,
        } = publish_checkpointed_wallet(root)?;
        let mut accumulator = checkpoint_accumulator(&activations, initial_fence)?;
        let funding_id = TransactionId::from_bytes([0x81; 32]);
        let mut funding = coinbase_output_transaction(funding_id, vec![read_gate_output(0, 0x81)]);
        funding.public_facts.version = TransactionVersion::V7;
        funding
            .transparent_outputs
            .push(TransparentOutputFact::post_quantum(
                1, 9_000, 1, 1, [0x5a; 32],
            ));
        let funded_block = checkpointed_append_block(
            &mut accumulator,
            101,
            [0xa0; 32],
            [0xb1; 32],
            vec![funding],
        )?;
        let (canonical_store, funded_fence) = canonical_store.commit_live_append(
            CanonicalLiveAppend::new(
                initial_fence,
                funded_block,
                Vec::new(),
                initial_fence.visible_tip(),
                UnixTimestampMillis::new(1_750_000_100_101),
            ),
            &activations,
        )?;
        let script_coin = TransparentOutPoint::new(funding_id, 0);
        let post_quantum_coin = TransparentOutPoint::new(funding_id, 1);
        let (script_inputs, post_quantum_inputs) = match funded_spend {
            FundedSpend::Matched => (Vec::new(), vec![post_quantum_coin]),
            FundedSpend::PostQuantumInputNamesScriptOutput => (Vec::new(), vec![script_coin]),
            FundedSpend::ScriptInputNamesPostQuantumOutput => (vec![post_quantum_coin], Vec::new()),
            FundedSpend::PostQuantumCoinSpentTwice => {
                (Vec::new(), vec![post_quantum_coin, post_quantum_coin])
            }
        };
        let mut spend = transparent_spend_transaction(
            TransactionId::from_bytes([0x82; 32]),
            script_inputs
                .into_iter()
                .map(|outpoint| TransparentInputFact::new(0, outpoint))
                .collect(),
            vec![read_gate_output(0, 0x82)],
        );
        spend.public_facts.version = TransactionVersion::V7;
        spend.public_facts.unsupported_sections = Vec::new();
        spend.post_quantum_inputs = (0..)
            .zip(post_quantum_inputs)
            .map(|(input_index, outpoint)| TransparentInputFact::new(input_index, outpoint))
            .collect();
        let spending_block =
            checkpointed_append_block(&mut accumulator, 102, [0xb1; 32], [0xb2; 32], vec![spend])?;
        let settled_tip = settlement.settled_tip(
            funded_fence.visible_tip(),
            BlockId::new(BlockHeight::new(102), BlockHash::from_bytes([0xb2; 32])),
        );
        let (_canonical_store, _fence) = canonical_store.commit_live_append(
            CanonicalLiveAppend::new(
                funded_fence,
                spending_block,
                Vec::new(),
                settled_tip,
                UnixTimestampMillis::new(1_750_000_100_102),
            ),
            &activations,
        )?;
        Ok(funding_id)
    }

    #[test]
    fn post_quantum_coins_are_tracked_by_followed_and_cold_wallets()
    -> Result<(), Box<dyn std::error::Error>> {
        for settlement in LastBlockSettlement::BOTH {
            follow_and_build_over_post_quantum_spend(settlement)?;
        }
        Ok(())
    }

    /// Follows and cold-builds a chain that funds and spends a post-quantum
    /// coin, and checks that both wallets track the coin identically.
    fn follow_and_build_over_post_quantum_spend(
        settlement: LastBlockSettlement,
    ) -> Result<(), Box<dyn std::error::Error>> {
        let temporary = TempDir::new()?;
        let funding_id =
            commit_post_quantum_fund_and_spend(temporary.path(), FundedSpend::Matched, settlement)?;
        let post_quantum_coin = TransparentOutPoint::new(funding_id, 1);
        let lock_hash = TransparentLockHash::of_post_quantum(1, 1, &[0x5a; 32]);
        let secondary = open_checkpointed_secondary(temporary.path(), "canonical-secondary")?;
        let following = RocksDbWalletStore::open_ready_for_following(
            temporary.path().join("wallet"),
            Network::ZcashRegtest,
            RocksDbResourceBudget::for_local_tests(),
        )?;
        let source = WalletCanonicalSourceIdentity::from_ready_evidence(following.ready_evidence());
        let mut wallet = following.into_ready_store(source)?;

        let settled_tip = wallet.ready_evidence().source_position.tip;
        apply_next_event_settling_at(&mut wallet, &secondary, settled_tip)?;
        let coin = wallet
            .find_unspent_output(post_quantum_coin)?
            .ok_or("the funding block creates the post-quantum coin")?;
        assert_eq!(
            coin.lock,
            TransparentLock::PostQuantum {
                format: 1,
                scheme: 1,
                commitment: [0x5a; 32],
            }
        );
        assert_eq!(wallet.address_balance(lock_hash)?, 9_000);
        let funded = wallet.ready_evidence().clone();

        apply_next_event_settling(&mut wallet, &secondary, settlement)?;
        assert_eq!(wallet.find_unspent_output(post_quantum_coin)?, None);
        let spend = wallet
            .find_spent_output(post_quantum_coin)?
            .ok_or("the spending block spends the post-quantum coin")?;
        assert_eq!(spend.input_kind, TransparentInputKind::PostQuantum);
        assert_eq!(spend.input_index, 0);
        assert_eq!(wallet.address_balance(lock_hash)?, 0);
        let history =
            wallet.address_transaction_history_page(lock_hash, None, std::num::NonZeroU16::MAX)?;
        assert_eq!(
            history
                .transactions
                .iter()
                .map(|transaction| transaction.transaction_id)
                .collect::<Vec<_>>(),
            [funding_id, TransactionId::from_bytes([0x82; 32])]
        );
        assert_ne!(
            wallet.ready_evidence().utxo_summary,
            funded.utxo_summary,
            "spending the coin changes the UTXO set commitment"
        );

        let cold = build_wallet_from_canonical(
            &secondary,
            temporary.path().join("wallet-cold"),
            RocksDbWalletBuildOptions {
                supported_reorg_depth: 1,
                ..RocksDbWalletBuildOptions::for_local_tests()
            },
        )?;
        assert_eq!(
            wallet.ready_evidence(),
            cold.store.ready_evidence(),
            "{settlement:?}"
        );
        assert_eq!(
            cold.store.find_spent_output(post_quantum_coin)?,
            Some(spend),
            "{settlement:?}"
        );
        Ok(())
    }

    /// Commits one version 7 coinbase block per entry of `coinbase_outputs`
    /// after the checkpoint, each settled as `settlement` says, and returns
    /// the coinbase transaction IDs in block order.
    fn commit_coinbase_blocks(
        root: &Path,
        coinbase_outputs: Vec<Vec<TransparentOutputFact>>,
        settlement: LastBlockSettlement,
    ) -> Result<Vec<TransactionId>, Box<dyn std::error::Error>> {
        let PublishedCheckpointedWallet {
            activations,
            mut canonical_store,
            initial_fence,
        } = publish_checkpointed_wallet(root)?;
        let mut accumulator = checkpoint_accumulator(&activations, initial_fence)?;
        let mut fence = initial_fence;
        let mut parent_hash = [0xa0; 32];
        let mut transaction_ids = Vec::new();
        for (offset, outputs) in (1_u8..).zip(coinbase_outputs) {
            let transaction_id = TransactionId::from_bytes([0x90 + offset; 32]);
            let mut coinbase = coinbase_output_transaction(transaction_id, outputs);
            coinbase.public_facts.version = TransactionVersion::V7;
            let height = 100 + u32::from(offset);
            let block_hash = [0xc0 + offset; 32];
            let block = checkpointed_append_block(
                &mut accumulator,
                height,
                parent_hash,
                block_hash,
                vec![coinbase],
            )?;
            let settled_tip = settlement.settled_tip(
                fence.visible_tip(),
                BlockId::new(BlockHeight::new(height), BlockHash::from_bytes(block_hash)),
            );
            let (next_store, next_fence) = canonical_store.commit_live_append(
                CanonicalLiveAppend::new(
                    fence,
                    block,
                    Vec::new(),
                    settled_tip,
                    UnixTimestampMillis::new(1_750_000_100_000 + u64::from(height)),
                ),
                &activations,
            )?;
            canonical_store = next_store;
            fence = next_fence;
            parent_hash = block_hash;
            transaction_ids.push(transaction_id);
        }
        Ok(transaction_ids)
    }

    /// Balance, unspent outpoints, and history transactions of one lock hash.
    type LockHashState = (u64, Vec<TransparentOutPoint>, Vec<TransactionId>);

    fn lock_hash_state(
        wallet: &RocksDbWalletStore,
        lock_hash: TransparentLockHash,
    ) -> Result<LockHashState, Box<dyn std::error::Error>> {
        let page_size = std::num::NonZeroU16::MAX;
        let unspent = wallet.address_unspent_outputs_page(lock_hash, None, page_size)?;
        let history = wallet.address_transaction_history_page(lock_hash, None, page_size)?;
        Ok((
            wallet.address_balance(lock_hash)?,
            unspent
                .outputs
                .iter()
                .map(|output| output.outpoint)
                .collect(),
            history
                .transactions
                .iter()
                .map(|transaction| transaction.transaction_id)
                .collect(),
        ))
    }

    /// A post-quantum commitment equal to a script's untagged SHA-256 gets
    /// its own key, balance, unspent outputs, and history.
    ///
    /// An untagged scheme keyed the script by exactly that digest, so a payer
    /// who chose such a commitment could merge the two addresses' coins.
    #[test]
    fn a_post_quantum_commitment_equal_to_a_script_digest_keeps_its_own_coins()
    -> Result<(), Box<dyn std::error::Error>> {
        for settlement in LastBlockSettlement::BOTH {
            follow_and_build_over_colliding_commitment(settlement)?;
        }
        Ok(())
    }

    /// Follows and cold-builds a script payment and a post-quantum payment
    /// whose commitment is the script's untagged digest, and checks that each
    /// key keeps only its own coins.
    fn follow_and_build_over_colliding_commitment(
        settlement: LastBlockSettlement,
    ) -> Result<(), Box<dyn std::error::Error>> {
        let temporary = TempDir::new()?;
        let script_pub_key = vec![0x76, 0xa9, 0x14, 0x3c, 0x88, 0xac];
        let commitment = SerializedBytesDigest::from_serialized_bytes(&script_pub_key).as_bytes();
        let transaction_ids = commit_coinbase_blocks(
            temporary.path(),
            vec![
                vec![TransparentOutputFact::script(
                    0,
                    5_000,
                    script_pub_key.clone(),
                )],
                vec![TransparentOutputFact::post_quantum(
                    0, 9_000, 0, 1, commitment,
                )],
            ],
            settlement,
        )?;
        let [script_payment, post_quantum_payment] = transaction_ids.as_slice() else {
            return Err("two coinbase blocks".into());
        };
        let script_key = TransparentLockHash::of_script_pub_key(&script_pub_key);
        let post_quantum_key = TransparentLockHash::of_post_quantum(0, 1, &commitment);
        assert_ne!(script_key, post_quantum_key);

        let secondary = open_checkpointed_secondary(temporary.path(), "canonical-secondary")?;
        let cold = build_wallet_from_canonical(
            &secondary,
            temporary.path().join("wallet-cold"),
            RocksDbWalletBuildOptions {
                supported_reorg_depth: 1,
                ..RocksDbWalletBuildOptions::for_local_tests()
            },
        )?;
        assert_eq!(
            lock_hash_state(&cold.store, script_key)?,
            (
                5_000,
                vec![TransparentOutPoint::new(*script_payment, 0)],
                vec![*script_payment],
            )
        );
        assert_eq!(
            lock_hash_state(&cold.store, post_quantum_key)?,
            (
                9_000,
                vec![TransparentOutPoint::new(*post_quantum_payment, 0)],
                vec![*post_quantum_payment],
            )
        );
        let untagged_script_key = TransparentLockHash::from_bytes(commitment);
        assert_eq!(
            lock_hash_state(&cold.store, untagged_script_key)?,
            (0, Vec::new(), Vec::new())
        );

        let following = RocksDbWalletStore::open_ready_for_following(
            temporary.path().join("wallet"),
            Network::ZcashRegtest,
            RocksDbResourceBudget::for_local_tests(),
        )?;
        let source = WalletCanonicalSourceIdentity::from_ready_evidence(following.ready_evidence());
        let mut wallet = following.into_ready_store(source)?;
        for _ in 0..transaction_ids.len() {
            apply_next_event_settling(&mut wallet, &secondary, settlement)?;
        }
        assert_eq!(
            wallet.ready_evidence(),
            cold.store.ready_evidence(),
            "{settlement:?}"
        );
        for lock_hash in [script_key, post_quantum_key, untagged_script_key] {
            assert_eq!(
                lock_hash_state(&wallet, lock_hash)?,
                lock_hash_state(&cold.store, lock_hash)?,
                "{settlement:?}"
            );
        }
        Ok(())
    }

    /// What following a block and building a cold wallet answer.
    type FollowedAndCold = (
        Result<(), Box<dyn std::error::Error>>,
        Result<RocksDbWalletBuildOutcome, RocksDbWalletError>,
    );

    /// Follows the funding block, then returns what following the spending
    /// block and building a cold wallet over both blocks answer.
    fn follow_and_build_over_funded_spend(
        funded_spend: FundedSpend,
        settlement: LastBlockSettlement,
    ) -> Result<FollowedAndCold, Box<dyn std::error::Error>> {
        let temporary = TempDir::new()?;
        commit_post_quantum_fund_and_spend(temporary.path(), funded_spend, settlement)?;
        let secondary = open_checkpointed_secondary(temporary.path(), "canonical-secondary")?;
        let following = RocksDbWalletStore::open_ready_for_following(
            temporary.path().join("wallet"),
            Network::ZcashRegtest,
            RocksDbResourceBudget::for_local_tests(),
        )?;
        let source = WalletCanonicalSourceIdentity::from_ready_evidence(following.ready_evidence());
        let mut wallet = following.into_ready_store(source)?;
        let settled_tip = wallet.ready_evidence().source_position.tip;
        apply_next_event_settling_at(&mut wallet, &secondary, settled_tip)?;
        let followed = apply_next_event_settling(&mut wallet, &secondary, settlement);
        let cold = build_wallet_from_canonical(
            &secondary,
            temporary.path().join("wallet-cold"),
            RocksDbWalletBuildOptions {
                supported_reorg_depth: 1,
                ..RocksDbWalletBuildOptions::for_local_tests()
            },
        );
        Ok((followed, cold))
    }

    fn is_contract_error(
        error: &(dyn std::error::Error + 'static),
        expected: &WalletProjectionContractError,
    ) -> bool {
        matches!(
            error.downcast_ref::<RocksDbWalletError>(),
            Some(RocksDbWalletError::Contract(contract)) if contract == expected
        )
    }

    /// Checks that following the spending block and cold-building over it
    /// both refuse `funded_spend` with `expected`, whether the cold build
    /// replays the spending block or bulk-loads it.
    fn assert_followed_and_cold_wallets_refuse(
        funded_spend: FundedSpend,
        expected: &WalletProjectionContractError,
    ) -> Result<(), Box<dyn std::error::Error>> {
        for settlement in LastBlockSettlement::BOTH {
            let (followed, cold) = follow_and_build_over_funded_spend(funded_spend, settlement)?;
            assert!(
                followed
                    .as_ref()
                    .is_err_and(|error| is_contract_error(error.as_ref(), expected)),
                "{settlement:?}: {followed:?}"
            );
            assert!(
                cold.as_ref()
                    .is_err_and(|error| is_contract_error(error, expected)),
                "{settlement:?}: {:?}",
                cold.as_ref().err()
            );
        }
        Ok(())
    }

    #[test]
    fn post_quantum_input_of_a_script_coin_is_refused_by_followed_and_cold_wallets()
    -> Result<(), Box<dyn std::error::Error>> {
        assert_followed_and_cold_wallets_refuse(
            FundedSpend::PostQuantumInputNamesScriptOutput,
            &WalletProjectionContractError::PostQuantumInputSpendsScriptOutput,
        )
    }

    #[test]
    fn script_input_of_a_post_quantum_coin_is_refused_by_followed_and_cold_wallets()
    -> Result<(), Box<dyn std::error::Error>> {
        assert_followed_and_cold_wallets_refuse(
            FundedSpend::ScriptInputNamesPostQuantumOutput,
            &WalletProjectionContractError::ScriptInputSpendsPostQuantumOutput,
        )
    }

    #[test]
    fn a_post_quantum_coin_spent_twice_is_refused_by_followed_and_cold_wallets()
    -> Result<(), Box<dyn std::error::Error>> {
        assert_followed_and_cold_wallets_refuse(
            FundedSpend::PostQuantumCoinSpentTwice,
            &WalletProjectionContractError::DuplicateSpend,
        )
    }

    #[test]
    fn spends_and_created_outputs_read_each_durable_row_once()
    -> Result<(), Box<dyn std::error::Error>> {
        let chain = ReadGateChain::publish()?;
        let mut wallet = chain.funded_wallet()?;
        let keys_read_before = wallet_keys_read(&wallet);
        chain.apply_next_block(&mut wallet)?;
        let keys_read = wallet_keys_read(&wallet) - keys_read_before;

        assert_eq!(keys_read, remembered_read_gate_keys_read());
        chain.assert_matches_cold_build(&wallet)
    }

    #[test]
    fn plans_without_room_to_remember_reads_reread_rows_within_the_same_limit()
    -> Result<(), Box<dyn std::error::Error>> {
        let chain = ReadGateChain::publish()?;
        let mut wallet = chain.funded_wallet()?;
        let generous = test_transition_logical_byte_limit();
        assert_eq!(
            chain.plan_spending_block(&mut wallet, generous)??,
            remembered_read_gate_keys_read()
        );
        assert_eq!(
            without_read_memo(|| chain.plan_spending_block(&mut wallet, generous))??,
            unremembered_read_gate_keys_read()
        );

        let tightest =
            tightest_admitted_limit(|limit| chain.plan_spending_block(&mut wallet, limit))?;
        assert_eq!(
            tightest_admitted_limit(|limit| without_read_memo(
                || chain.plan_spending_block(&mut wallet, limit)
            ))?,
            tightest
        );
        // The control record joins the batch only after planning, so its
        // share of the limit stays free while the plan runs, and these reads
        // fit in it.
        assert!(remembered_read_gate_bytes() < control_entry_bytes(&wallet)?);
        assert_eq!(
            chain.plan_spending_block(&mut wallet, tightest)??,
            remembered_read_gate_keys_read()
        );
        apply_next_event_within(
            &mut wallet,
            &chain.secondary,
            chain.funded_fence.visible_tip(),
            tightest,
        )?;
        chain.assert_matches_cold_build(&wallet)
    }

    /// Outputs the rolled-back block created, each at a new address.
    const ROLLED_BACK_OUTPUTS: u8 = 200;

    #[test]
    fn a_rollback_near_its_limit_rereads_rows_it_could_not_remember()
    -> Result<(), Box<dyn std::error::Error>> {
        let temporary = TempDir::new()?;
        let chain = FanOutChain::publish(temporary.path())?;
        let mut secondary = open_checkpointed_secondary(temporary.path(), "canonical-secondary")?;
        let mut wallet = open_wallet_at_depth(temporary.path(), 1)?;
        let settled_tip = wallet.ready_evidence().settled_tip;
        apply_next_event_settling_at(&mut wallet, &secondary, settled_tip)?;
        chain.replace_tip()?;
        secondary.try_catch_up()?;
        let plan = |wallet: &mut RocksDbWalletStore, limit| {
            plan_next_event_and_cancel(wallet, &secondary, settled_tip, limit)
        };
        // The rollback reads the block's undo and block-hash rows, and the
        // address-transaction row of each address its coinbase paid. Each
        // created output then costs its unspent row, the absence of its spent
        // row, its address-index row, and its balance, which the rollback
        // removes. The empty replacement reads nothing durable. Without the
        // memo, each output rereads its balance twice more.
        let outputs = u64::from(ROLLED_BACK_OUTPUTS);
        let remembered = 5 * outputs + 2;
        let unremembered = 7 * outputs + 2;
        let generous = test_transition_logical_byte_limit();
        assert_eq!(plan(&mut wallet, generous)??, remembered);
        assert_eq!(
            without_read_memo(|| plan(&mut wallet, generous))??,
            unremembered
        );

        // Near its limit the rollback has deleted most rows and the small
        // replacement writes few, so the remembered spent-row absences
        // outgrow their room and the memo drops them.
        let tightest = tightest_admitted_limit(|limit| plan(&mut wallet, limit))?;
        let just_refused = NonZeroU64::new(tightest.get() - 1).ok_or("tightest limit is 1")?;
        assert!(without_read_memo(|| plan(&mut wallet, tightest))?.is_ok());
        assert!(matches!(
            without_read_memo(|| plan(&mut wallet, just_refused))?,
            Err(RocksDbWalletError::TransitionLogicalByteLimit { .. })
        ));
        let tight_keys_read = plan(&mut wallet, tightest)??;
        assert!(
            remembered < tight_keys_read && tight_keys_read < unremembered,
            "{tight_keys_read}"
        );

        apply_next_event_within(&mut wallet, &secondary, settled_tip, tightest)?;
        let cold = build_wallet_from_canonical(
            &secondary,
            temporary.path().join("wallet-cold"),
            RocksDbWalletBuildOptions {
                supported_reorg_depth: 1,
                ..RocksDbWalletBuildOptions::for_local_tests()
            },
        )?;
        assert_eq!(wallet.ready_evidence(), cold.store.ready_evidence());
        Ok(())
    }

    /// A checkpointed canonical store whose block 101 pays
    /// [`ROLLED_BACK_OUTPUTS`] new addresses from its coinbase, with an empty
    /// READY wallet at the checkpoint.
    struct FanOutChain {
        activations: NetworkUpgradeActivations,
        canonical_store: RocksDbCanonicalStore,
        fence: CanonicalEventFence,
        checkpoint: CommitmentTreeAccumulator,
    }

    impl FanOutChain {
        fn publish(root: &Path) -> Result<Self, Box<dyn std::error::Error>> {
            let PublishedCheckpointedWallet {
                activations,
                canonical_store,
                initial_fence,
            } = publish_checkpointed_wallet(root)?;
            let checkpoint = checkpoint_accumulator(&activations, initial_fence)?;
            let coinbase = coinbase_output_transaction(
                TransactionId::from_bytes([0x81; 32]),
                (0..ROLLED_BACK_OUTPUTS)
                    .map(|lane| read_gate_output(lane, lane))
                    .collect(),
            );
            let block = checkpointed_append_block(
                &mut checkpoint.clone(),
                101,
                [0xa0; 32],
                [0xa1; 32],
                vec![coinbase],
            )?;
            let (canonical_store, fence) = canonical_store.commit_live_append(
                CanonicalLiveAppend::new(
                    initial_fence,
                    block,
                    Vec::new(),
                    initial_fence.visible_tip(),
                    UnixTimestampMillis::new(1_750_000_100_101),
                ),
                &activations,
            )?;
            Ok(Self {
                activations,
                canonical_store,
                fence,
                checkpoint,
            })
        }

        /// Replaces block 101 with a block whose coinbase pays no one.
        fn replace_tip(self) -> Result<(), Box<dyn std::error::Error>> {
            let replacement_hash = [0xc1; 32];
            let replacement = checkpointed_append_block(
                &mut self.checkpoint.clone(),
                101,
                [0xa0; 32],
                replacement_hash,
                vec![coinbase_without_transparent_outputs(replacement_hash)],
            )?;
            self.canonical_store.commit_live_replacement(
                CanonicalLiveReplacement::new(
                    self.fence,
                    vec![CanonicalReplacementBlock::new(replacement, Vec::new())],
                    UnixTimestampMillis::new(1_750_000_200_000),
                ),
                &self.activations,
            )?;
            Ok(())
        }
    }

    /// Runs `plan` with no room for the durable-read memo.
    fn without_read_memo<T>(plan: impl FnOnce() -> T) -> T {
        super::DURABLE_READ_MEMO_DISABLED.set(true);
        let outcome = plan();
        super::DURABLE_READ_MEMO_DISABLED.set(false);
        outcome
    }

    /// Logical bytes of the read-gate reads that the memo still holds when
    /// the same-block spend reads its spent row: the spent-row absence of
    /// each created output.
    fn remembered_read_gate_bytes() -> u64 {
        36 * u64::from(READ_GATE_CREATED_OUTPUTS)
    }

    /// Logical bytes the wallet's current control record charges a
    /// transition, which the next control record matches within a few bytes.
    fn control_entry_bytes(wallet: &RocksDbWalletStore) -> Result<u64, Box<dyn std::error::Error>> {
        Ok(u64::try_from(
            WALLET_STORE_CONTROL_KEY.len() + wallet.control.encode()?.len(),
        )?)
    }

    /// Plans the next retained event on `wallet` within `max_logical_bytes`
    /// and cancels it before its write, returning the plan's point reads, or
    /// the error that refused it.
    fn plan_next_event_and_cancel(
        wallet: &mut RocksDbWalletStore,
        secondary: &RocksDbCanonicalSecondary,
        settled_tip: BlockId,
        max_logical_bytes: NonZeroU64,
    ) -> Result<Result<u64, RocksDbWalletError>, Box<dyn std::error::Error>> {
        let event = next_retained_event(secondary, wallet)?;
        let source = WalletCanonicalSourceIdentity::from_ready_evidence(wallet.ready_evidence());
        let keys_read_before = wallet_keys_read(wallet);
        let outcome = wallet.apply_canonical_event_range_cancellable(
            source,
            event,
            event.resulting_fence(),
            settled_tip,
            max_logical_bytes,
            secondary.scan_canonical_replay_range(event.committed_range())?,
            || true,
        );
        Ok(match outcome {
            Err(RocksDbWalletError::ProjectionTransitionCancelled) => {
                Ok(wallet_keys_read(wallet) - keys_read_before)
            }
            Err(error) => Err(error),
            Ok(()) => return Err("a cancelled plan was published".into()),
        })
    }

    fn apply_next_event_within(
        wallet: &mut RocksDbWalletStore,
        secondary: &RocksDbCanonicalSecondary,
        settled_tip: BlockId,
        max_logical_bytes: NonZeroU64,
    ) -> Result<(), Box<dyn std::error::Error>> {
        let event = next_retained_event(secondary, wallet)?;
        let source = WalletCanonicalSourceIdentity::from_ready_evidence(wallet.ready_evidence());
        wallet.apply_canonical_event_range(
            source,
            event,
            event.resulting_fence(),
            settled_tip,
            max_logical_bytes,
            secondary.scan_canonical_replay_range(event.committed_range())?,
        )?;
        Ok(())
    }

    #[test]
    fn a_release_without_wallet_filters_reads_and_follows_a_filtered_store()
    -> Result<(), Box<dyn std::error::Error>> {
        let chain = ReadGateChain::publish()?;
        let mut wallet = chain.funded_wallet()?;
        chain.apply_next_block(&mut wallet)?;
        flush_wallet(&wallet)?;
        assert_hash_keyed_files_carry_partitioned_filters(&wallet)?;
        let rows = wallet_rows(&wallet)?;
        // This key sorts between the stored spent keys, so a read of it
        // cannot skip the file on its key range.
        let absent_spent_key = WalletOutpointKey::new(TransparentOutPoint::new(
            TransactionId::from_bytes([0x71; 32]),
            u32::from(READ_GATE_SPENDS),
        ));
        assert!(read_absent_spent_row(&wallet, absent_spent_key)?);
        drop(wallet);
        let chain = chain.append_follow_up_block()?;

        let mut earlier = open_with_pre_filter_options(&chain.temporary.path().join("wallet"))?;
        assert_hash_keyed_files_carry_partitioned_filters(&earlier)?;
        assert_eq!(wallet_rows(&earlier)?, rows);
        for ((family_name, key), encoded) in &rows {
            let family = column_family(&earlier.bounded_open, family_name)?;
            assert_eq!(
                earlier.bounded_open.db.get_cf(&family, key)?.as_ref(),
                Some(encoded),
                "{family_name}"
            );
        }
        // The earlier options name no filter policy, so their reads ignore
        // the filters in these files.
        assert!(!read_absent_spent_row(&earlier, absent_spent_key)?);

        chain.apply_next_block(&mut earlier)?;
        chain.assert_matches_cold_build(&earlier)?;
        let followed_rows = wallet_rows(&earlier)?;
        let followed_evidence = earlier.ready_evidence().clone();
        drop(earlier);

        let following = RocksDbWalletStore::open_ready_for_following(
            chain.temporary.path().join("wallet"),
            Network::ZcashRegtest,
            RocksDbResourceBudget::for_local_tests(),
        )?;
        let source = WalletCanonicalSourceIdentity::from_ready_evidence(following.ready_evidence());
        let current = following.into_ready_store(source)?;
        assert_eq!(wallet_rows(&current)?, followed_rows);
        assert_eq!(current.ready_evidence(), &followed_evidence);
        Ok(())
    }

    /// Opens the READY wallet at `path` as releases before the wallet filters
    /// did.
    ///
    /// Every family takes the shared table factory alone, with no filter
    /// policy and a single-level index.
    fn open_with_pre_filter_options(
        path: &Path,
    ) -> Result<RocksDbWalletStore, Box<dyn std::error::Error>> {
        let bounded_open = open_bounded_rocksdb(
            RocksDbOpenRole::ExistingPrimary { path },
            RocksDbResourceBudget::for_local_tests(),
            pre_filter_column_family_descriptors,
        )?;
        let control = decode_only_control(&bounded_open)?;
        let WalletProjectionBuildState::Ready(ready_evidence) = &control.build_state else {
            return Err("wallet is not READY".into());
        };
        let block_hash_cache = crate::store::BlockHashChunkCache::for_bounded_open(&bounded_open);
        Ok(RocksDbWalletStore {
            ready_evidence: ready_evidence.clone(),
            io_mode: bounded_open.io_mode,
            bounded_open: std::sync::Arc::new(bounded_open),
            control,
            block_hash_cache: std::sync::Arc::new(block_hash_cache),
            primary_publication: None,
            verified_undo_suffix_generation: None,
            transition_sync_pending: false,
            last_transition_footprint: None,
            admitted_schema: crate::schema_open::admit(
                path,
                Network::ZcashRegtest,
                zinder_store::schema_admission::AdmissionRole::Writer,
            )?,
        })
    }

    fn pre_filter_column_family_descriptors(
        block_cache: &Cache,
        resource_budget: RocksDbResourceBudget,
    ) -> Vec<ColumnFamilyDescriptor> {
        let rehearsal_family = crate::rehearsal_step::is_declared()
            .then_some(crate::rehearsal_step::BLOCK_HASH_COPY_COLUMN_FAMILY);
        WALLET_DATA_COLUMN_FAMILIES
            .into_iter()
            .map(|(name, _)| name)
            .chain(rehearsal_family)
            .map(|name| {
                let mut options = Options::default();
                options.set_compression_type(DBCompressionType::Snappy);
                options
                    .set_block_based_table_factory(&build_block_based_table_factory(block_cache));
                options.set_write_buffer_size(
                    usize::try_from(resource_budget.write_buffer_bytes).unwrap_or(usize::MAX),
                );
                options.set_max_write_buffer_number(resource_budget.max_write_buffer_count);
                ColumnFamilyDescriptor::new(name, options)
            })
            .collect()
    }

    fn flush_wallet(wallet: &RocksDbWalletStore) -> Result<(), Box<dyn std::error::Error>> {
        let mut families = Vec::new();
        for (family_name, _) in WALLET_DATA_COLUMN_FAMILIES {
            families.push(column_family(&wallet.bounded_open, family_name)?);
        }
        let mut options = FlushOptions::default();
        options.set_wait(true);
        wallet
            .bounded_open
            .db
            .flush_cfs_opt(&families.iter().collect::<Vec<_>>(), &options)?;
        Ok(())
    }

    /// Asserts that the live files of each hash-keyed family hold rows under
    /// a filter and a partitioned index.
    fn assert_hash_keyed_files_carry_partitioned_filters(
        wallet: &RocksDbWalletStore,
    ) -> Result<(), Box<dyn std::error::Error>> {
        for family_name in [
            TRANSPARENT_UNSPENT_OUTPUT_COLUMN_FAMILY,
            TRANSPARENT_UNSPENT_OUTPUT_BY_ADDRESS_COLUMN_FAMILY,
            TRANSPARENT_SPENT_OUTPUT_COLUMN_FAMILY,
            TRANSPARENT_ADDRESS_TRANSACTION_COLUMN_FAMILY,
        ] {
            let family = column_family(&wallet.bounded_open, family_name)?;
            let properties = wallet
                .bounded_open
                .db
                .property_value_cf(&family, "rocksdb.aggregated-table-properties")?
                .ok_or("aggregated table properties are unavailable")?;
            let property = |field: &str| -> Result<u64, Box<dyn std::error::Error>> {
                for entry in properties.split("; ") {
                    if let Some((name, number)) = entry.split_once('=')
                        && name.trim() == field
                    {
                        return Ok(number.trim().parse()?);
                    }
                }
                Ok(0)
            };
            assert!(property("# entries for filter")? > 0, "{family_name}");
            assert!(property("filter block size")? > 0, "{family_name}");
            assert!(property("# index partitions")? > 0, "{family_name}");
        }
        Ok(())
    }

    /// Reads the absent spent row `key` and returns whether a filter
    /// rejected the read.
    fn read_absent_spent_row(
        wallet: &RocksDbWalletStore,
        key: WalletOutpointKey,
    ) -> Result<bool, Box<dyn std::error::Error>> {
        let statistics = &wallet.bounded_open.statistics;
        let rejections_before = statistics.get_ticker_count(Ticker::BloomFilterUseful);
        let family = column_family(&wallet.bounded_open, TRANSPARENT_SPENT_OUTPUT_COLUMN_FAMILY)?;
        assert_eq!(
            wallet.bounded_open.db.get_cf(&family, key.as_bytes())?,
            None
        );
        Ok(statistics.get_ticker_count(Ticker::BloomFilterUseful) > rejections_before)
    }

    /// Logical-byte limit that admits every plan the limit searches below run.
    const TIGHTEST_LIMIT_SEARCH_CEILING: u64 = 1024 * 1024;

    /// Returns the smallest logical-byte limit at which `plan` is admitted,
    /// given that it is admitted at [`TIGHTEST_LIMIT_SEARCH_CEILING`].
    fn tightest_admitted_limit(
        mut plan: impl FnMut(
            NonZeroU64,
        )
            -> Result<Result<u64, RocksDbWalletError>, Box<dyn std::error::Error>>,
    ) -> Result<NonZeroU64, Box<dyn std::error::Error>> {
        let mut refused = 0;
        let mut admitted = TIGHTEST_LIMIT_SEARCH_CEILING;
        while admitted - refused > 1 {
            let limit = refused + (admitted - refused) / 2;
            match plan(NonZeroU64::new(limit).ok_or("limit is zero")?)? {
                Ok(_) => admitted = limit,
                Err(RocksDbWalletError::TransitionLogicalByteLimit { .. }) => refused = limit,
                Err(error) => return Err(error.into()),
            }
        }
        Ok(NonZeroU64::new(admitted).ok_or("limit is zero")?)
    }

    #[test]
    fn durable_read_memo_keeps_only_the_bytes_the_plan_leaves_it()
    -> Result<(), WalletTransitionError<RocksDbWalletError>> {
        let key = |byte| {
            (
                WalletProjectionRowFamily::TransparentSpentOutput,
                vec![byte; 4],
            )
        };
        let mut memo = WalletDurableReadMemo::default();
        memo.remember(key(1), Some([0; 4].as_slice()), 8)?;
        memo.remember(key(2), None, 11)?;
        assert!(memo.get(&key(1)).is_some());
        assert!(memo.get(&key(2)).is_none());

        memo.remember(key(3), None, 12)?;
        memo.release_for_write(&key(3), 8)?;
        assert!(memo.get(&key(3)).is_none());
        assert!(memo.get(&key(1)).is_some());

        memo.release_for_write(&key(4), 7)?;
        assert!(memo.get(&key(1)).is_none());
        assert_eq!(memo.logical_bytes(), 0);
        Ok(())
    }

    /// One output of the read-gate fixture, paying the address of `lane`.
    fn read_gate_output(output_index: u8, lane: u8) -> TransparentOutputFact {
        TransparentOutputFact::script(u32::from(output_index), 5, [0x76, lane])
    }

    fn wallet_keys_read(wallet: &RocksDbWalletStore) -> u64 {
        wallet
            .bounded_open
            .statistics
            .get_ticker_count(Ticker::NumberKeysRead)
    }

    fn apply_next_event_settling_at(
        wallet: &mut RocksDbWalletStore,
        secondary: &RocksDbCanonicalSecondary,
        settled_tip: BlockId,
    ) -> Result<(), Box<dyn std::error::Error>> {
        let event = next_retained_event(secondary, wallet)?;
        let source = WalletCanonicalSourceIdentity::from_ready_evidence(wallet.ready_evidence());
        wallet.apply_canonical_event_range(
            source,
            event,
            event.resulting_fence(),
            settled_tip,
            test_transition_logical_byte_limit(),
            secondary.scan_canonical_replay_range(event.committed_range())?,
        )?;
        Ok(())
    }

    /// Settlement lag of the coinbase-only chains below, and the reorg depth
    /// their wallets support.
    const COINBASE_ONLY_DEPTH: u32 = 4;

    /// Visible tip a [`FollowedCoinbaseOnlyChain`] wallet reaches on one handle.
    const FOLLOWED_TIP: u32 = 106;

    /// A retained undo row that the next append neither prunes nor binds to
    /// its settled tip, and that replacing the tip does not roll back.
    const DAMAGED_UNDO_HEIGHT: u32 = 105;

    /// A reorg window sixteen times [`COINBASE_ONLY_DEPTH`], within the
    /// canonical store's reorg policy.
    const LARGE_COINBASE_ONLY_DEPTH: u32 = 16 * COINBASE_ONLY_DEPTH;

    #[test]
    fn appends_on_a_verified_suffix_read_only_the_undo_rows_they_change()
    -> Result<(), Box<dyn std::error::Error>> {
        let small = steady_state_append_work_at_depth(COINBASE_ONLY_DEPTH)?;
        let large = steady_state_append_work_at_depth(LARGE_COINBASE_ONLY_DEPTH)?;
        assert_eq!(small, large);
        assert!(large.keys_read < u64::from(LARGE_COINBASE_ONLY_DEPTH));
        Ok(())
    }

    /// Work that one append of a block without transparent activity does on
    /// a handle that verified its undo suffix.
    #[derive(Clone, Copy, Debug, Eq, PartialEq)]
    struct AppendWork {
        undo_rows: UndoRowWorkCounts,
        /// Delta of the wallet's `number.keys.read` ticker, which counts
        /// every point read of every family.
        keys_read: u64,
    }

    /// Asserts the work of every append on a coinbase-only chain that
    /// settles `depth` blocks below its tip, and returns the last one's.
    ///
    /// The wallet follows three reorg windows and reopens once.
    fn steady_state_append_work_at_depth(
        depth: u32,
    ) -> Result<AppendWork, Box<dyn std::error::Error>> {
        let temporary = TempDir::new()?;
        let window_full = 100 + depth;
        let reopened_at = 100 + 2 * depth + 1;
        let through = 100 + 3 * depth;
        let _chain = CoinbaseOnlyChain::publish_at_depth(temporary.path(), depth, through)?;
        let secondary = open_checkpointed_secondary(temporary.path(), "canonical-secondary")?;
        let mut wallet = open_wallet_at_depth(temporary.path(), depth)?;
        // A block without transparent activity reads no output, balance, or
        // address-transaction row, so each of its point reads is a durable
        // undo-row read plus the single block-hash row read.
        let work = |durable_reads, value_copies, full_decodes| AppendWork {
            undo_rows: UndoRowWorkCounts {
                durable_reads,
                value_copies,
                full_decodes,
            },
            keys_read: durable_reads + 1,
        };
        let window = u64::from(depth);
        let mut observed = Vec::new();
        let mut expected = Vec::new();
        for height in 101..=through {
            if height == reopened_at {
                drop(wallet);
                wallet = open_wallet_at_depth(temporary.path(), depth)?;
            }
            take_undo_row_work();
            let keys_read_before = wallet_keys_read(&wallet);
            apply_next_coinbase_only_event_at_depth(&mut wallet, &secondary, depth)?;
            let keys_read = wallet_keys_read(&wallet) - keys_read_before;
            // The control record is read by a scan, so the store's point-read
            // ticker counts exactly the plan's point reads.
            let footprint = wallet
                .last_transition_footprint()
                .ok_or("a published append records its footprint")?;
            assert_eq!(footprint.durable_point_reads, keys_read, "height {height}");
            assert!(
                footprint.plan_duration >= footprint.replay_read_duration,
                "height {height}: planning includes its replay reads"
            );
            observed.push((
                height,
                AppendWork {
                    undo_rows: take_undo_row_work(),
                    keys_read,
                },
            ));
            // Every append reads its new undo key once to prove it absent.
            // The first transition on a handle then decodes the whole suffix
            // in place; later appends read and decode only the successor row
            // that binds the new settled tip and the one row they prune.
            let expected_work = if height == 101 {
                work(1, 0, 1)
            } else if height <= window_full {
                work(1, 0, 0)
            } else if height == reopened_at {
                work(window + 2, 1, window + 2)
            } else {
                work(3, 1, 2)
            };
            expected.push((height, expected_work));
        }
        assert_eq!(observed, expected, "depth {depth}");

        let cold = build_wallet_from_canonical(
            &secondary,
            temporary.path().join("wallet-cold"),
            RocksDbWalletBuildOptions {
                supported_reorg_depth: depth,
                ..RocksDbWalletBuildOptions::for_local_tests()
            },
        )?;
        assert_eq!(wallet.ready_evidence(), cold.store.ready_evidence());
        let (_, steady_state) = observed.last().ok_or("no append was observed")?;
        Ok(*steady_state)
    }

    fn wallet_log_syncs(wallet: &RocksDbWalletStore) -> u64 {
        wallet
            .bounded_open
            .statistics
            .get_ticker_count(Ticker::WalFileSynced)
    }

    #[test]
    fn a_published_transition_syncs_its_log_when_asked_or_before_the_next_one()
    -> Result<(), Box<dyn std::error::Error>> {
        let fixture = FollowedCoinbaseOnlyChain::follow()?;
        let mut wallet = fixture.wallet;
        wallet.sync_published_transitions()?;
        let _chain = fixture.chain.append_through(FOLLOWED_TIP + 3)?;
        let mut secondary = fixture.secondary;
        secondary.try_catch_up()?;

        let before = wallet_log_syncs(&wallet);
        apply_next_coinbase_only_event(&mut wallet, &secondary)?;
        assert!(wallet.transition_sync_pending);
        assert_eq!(
            wallet_log_syncs(&wallet),
            before,
            "the batch write does not wait for the log"
        );
        wallet.sync_published_transitions()?;
        assert!(!wallet.transition_sync_pending);
        assert_eq!(wallet_log_syncs(&wallet), before + 1);
        wallet.sync_published_transitions()?;
        assert_eq!(
            wallet_log_syncs(&wallet),
            before + 1,
            "nothing pending syncs nothing"
        );

        // A transition the caller never syncs is synced by the next one
        // before it plans, so at most one is ever pending.
        apply_next_coinbase_only_event(&mut wallet, &secondary)?;
        apply_next_coinbase_only_event(&mut wallet, &secondary)?;
        assert_eq!(wallet_log_syncs(&wallet), before + 2);
        assert!(wallet.transition_sync_pending);
        assert_eq!(
            wallet.ready_evidence().source_position.tip.height,
            BlockHeight::new(FOLLOWED_TIP + 3)
        );
        Ok(())
    }

    /// A wallet whose last transition is torn from its log follows back to the same state.
    ///
    /// A host crash before the sync can leave the unsynced transition's log
    /// record missing or cut short. Cutting the record in half, the store
    /// reopens at the transition before it with complete READY evidence, and
    /// following the canonical store from there ends where a cold build does.
    #[test]
    fn a_wallet_whose_unsynced_transition_was_torn_follows_to_the_same_state()
    -> Result<(), Box<dyn std::error::Error>> {
        let fixture = FollowedCoinbaseOnlyChain::follow()?;
        let mut wallet = fixture.wallet;
        wallet.sync_published_transitions()?;
        let root = fixture.temporary.path();
        let _chain = fixture.chain.append_through(FOLLOWED_TIP + 2)?;
        let mut secondary = fixture.secondary;
        secondary.try_catch_up()?;
        apply_next_coinbase_only_event(&mut wallet, &secondary)?;
        assert!(wallet.transition_sync_pending);
        let batch_bytes = wallet
            .last_transition_footprint()
            .ok_or("a published transition records its footprint")?
            .batch_bytes;
        drop(wallet);

        let log = newest_write_ahead_log(&root.join("wallet"))?;
        let file = std::fs::OpenOptions::new().write(true).open(&log)?;
        let length = file.metadata()?.len();
        file.set_len(length - batch_bytes / 2)?;
        file.sync_all()?;
        drop(file);

        let mut reopened = open_coinbase_only_wallet(root)?;
        assert_eq!(
            reopened.ready_evidence().source_position.tip.height,
            BlockHeight::new(FOLLOWED_TIP),
            "the store reopens at the transition before the torn one"
        );
        while reopened.ready_evidence().source_position.tip.height
            < BlockHeight::new(FOLLOWED_TIP + 2)
        {
            apply_next_coinbase_only_event(&mut reopened, &secondary)?;
        }
        let cold = build_wallet_from_canonical(
            &secondary,
            root.join("wallet-cold"),
            RocksDbWalletBuildOptions {
                supported_reorg_depth: COINBASE_ONLY_DEPTH,
                ..RocksDbWalletBuildOptions::for_local_tests()
            },
        )?;
        assert_eq!(reopened.ready_evidence(), cold.store.ready_evidence());
        Ok(())
    }

    /// The write-ahead log file with the highest number in `directory`.
    fn newest_write_ahead_log(
        directory: &Path,
    ) -> Result<std::path::PathBuf, Box<dyn std::error::Error>> {
        let mut logs = Vec::new();
        for entry in std::fs::read_dir(directory)? {
            let path = entry?.path();
            if path.extension().is_some_and(|extension| extension == "log")
                && let Some(number) = path
                    .file_stem()
                    .and_then(|stem| stem.to_str())
                    .and_then(|stem| stem.parse::<u64>().ok())
            {
                logs.push((number, path));
            }
        }
        logs.sort();
        Ok(logs.pop().ok_or("the wallet holds no write-ahead log")?.1)
    }

    #[test]
    fn a_failed_log_sync_blocks_the_next_transition_until_a_sync_succeeds()
    -> Result<(), Box<dyn std::error::Error>> {
        let fixture = FollowedCoinbaseOnlyChain::follow()?;
        let mut wallet = fixture.wallet;
        wallet.sync_published_transitions()?;
        let _chain = fixture.chain.append_through(FOLLOWED_TIP + 3)?;
        let mut secondary = fixture.secondary;
        secondary.try_catch_up()?;
        apply_next_coinbase_only_event(&mut wallet, &secondary)?;
        let published = wallet.ready_evidence().clone();

        FAIL_NEXT_TRANSITION_SYNC.with(|fail| fail.set(true));
        let refused = apply_next_coinbase_only_event(&mut wallet, &secondary);
        assert!(
            refused.as_ref().is_err_and(|error| error
                .to_string()
                .contains("injected wallet transition log sync failure")),
            "the transition after a failed sync must not plan: {refused:?}"
        );
        assert_eq!(wallet.ready_evidence(), &published, "nothing was published");
        assert!(
            wallet.transition_sync_pending,
            "the transition is still unsynced"
        );
        assert_eq!(
            wallet.verified_undo_suffix_generation, None,
            "a failed sync forgets the verified undo suffix"
        );

        wallet.sync_published_transitions()?;
        assert!(!wallet.transition_sync_pending);
        take_undo_row_work();
        apply_next_coinbase_only_event(&mut wallet, &secondary)?;
        assert!(
            take_undo_row_work().full_decodes >= u64::from(COINBASE_ONLY_DEPTH),
            "the transition after a failed sync reads the whole undo suffix"
        );
        assert_eq!(
            wallet.ready_evidence().source_position.tip.height,
            BlockHeight::new(FOLLOWED_TIP + 2)
        );
        Ok(())
    }

    #[test]
    fn first_transition_after_open_rejects_a_damaged_retained_undo_row()
    -> Result<(), Box<dyn std::error::Error>> {
        for damage in UndoRowDamage::ALL {
            let fixture = FollowedCoinbaseOnlyChain::follow()?;
            damage.apply(&fixture.wallet, BlockHeight::new(DAMAGED_UNDO_HEIGHT))?;
            let before = fixture.wallet.ready_evidence().clone();
            drop(fixture.wallet);
            let _chain = fixture.chain.append_through(FOLLOWED_TIP + 1)?;
            let mut secondary = fixture.secondary;
            secondary.try_catch_up()?;
            let mut reopened = open_coinbase_only_wallet(fixture.temporary.path())?;
            assert_eq!(reopened.verified_undo_suffix_generation, None);

            let outcome = apply_next_coinbase_only_event(&mut reopened, &secondary);
            assert_damage_reported(damage, outcome)?;
            assert_eq!(reopened.ready_evidence(), &before);
        }
        Ok(())
    }

    #[test]
    fn rollback_on_a_verified_handle_rejects_a_damaged_retained_undo_row()
    -> Result<(), Box<dyn std::error::Error>> {
        for damage in UndoRowDamage::ALL {
            let mut fixture = FollowedCoinbaseOnlyChain::follow()?;
            damage.apply(&fixture.wallet, BlockHeight::new(DAMAGED_UNDO_HEIGHT))?;
            let before = fixture.wallet.ready_evidence().clone();
            let _chain = fixture.chain.replace_tip()?;
            fixture.secondary.try_catch_up()?;
            let event = next_retained_event(&fixture.secondary, &fixture.wallet)?;
            assert!(event.reverted_range().is_some(), "{event:?}");

            let outcome = apply_next_coinbase_only_event(&mut fixture.wallet, &fixture.secondary);
            assert_damage_reported(damage, outcome)?;
            assert_eq!(fixture.wallet.ready_evidence(), &before);
        }
        Ok(())
    }

    #[test]
    fn reconciliation_on_a_verified_handle_rejects_a_damaged_retained_undo_row()
    -> Result<(), Box<dyn std::error::Error>> {
        for damage in UndoRowDamage::ALL {
            let mut fixture = FollowedCoinbaseOnlyChain::follow()?;
            damage.apply(&fixture.wallet, BlockHeight::new(DAMAGED_UNDO_HEIGHT))?;
            let before = fixture.wallet.ready_evidence().clone();
            let _chain = fixture.chain.append_through(FOLLOWED_TIP + 1)?;
            fixture.secondary.try_catch_up()?;

            let outcome =
                reconcile_next_coinbase_only_event(&mut fixture.wallet, &fixture.secondary);
            assert_damage_reported(damage, outcome)?;
            assert_eq!(fixture.wallet.ready_evidence(), &before);
        }
        Ok(())
    }

    #[test]
    fn appends_on_a_verified_handle_reject_a_damaged_undo_row_before_pruning_it()
    -> Result<(), Box<dyn std::error::Error>> {
        for damage in UndoRowDamage::ALL {
            let mut fixture = FollowedCoinbaseOnlyChain::follow()?;
            damage.apply(&fixture.wallet, BlockHeight::new(DAMAGED_UNDO_HEIGHT))?;
            let _chain = fixture
                .chain
                .append_through(DAMAGED_UNDO_HEIGHT + COINBASE_ONLY_DEPTH)?;
            fixture.secondary.try_catch_up()?;

            // This append prunes a row two below the damaged one.
            apply_next_coinbase_only_event(&mut fixture.wallet, &fixture.secondary)?;
            assert_eq!(
                fixture.wallet.verified_undo_suffix_generation,
                Some(fixture.wallet.control.writer_generation)
            );
            let before = fixture.wallet.ready_evidence().clone();
            // This append settles the block below the damaged row, so it
            // reads that row as the successor that binds the settled tip.
            let outcome = apply_next_coinbase_only_event(&mut fixture.wallet, &fixture.secondary);
            let error = outcome
                .err()
                .ok_or_else(|| format!("append accepted a {damage:?} undo row"))?;
            let wallet_error = error
                .downcast_ref::<RocksDbWalletError>()
                .ok_or_else(|| format!("{damage:?} undo row failed outside the wallet: {error}"))?;
            assert!(
                damage.is_reported_on_append_by(wallet_error),
                "{damage:?}: {wallet_error:?}"
            );
            assert_eq!(fixture.wallet.ready_evidence(), &before);
            assert_eq!(
                before.settled_tip.height.next(),
                Some(BlockHeight::new(DAMAGED_UNDO_HEIGHT - 1))
            );
        }
        Ok(())
    }

    /// Damage done to one retained undo row behind a wallet handle's back.
    #[derive(Clone, Copy, Debug)]
    enum UndoRowDamage {
        Missing,
        Corrupt,
        Disconnected,
    }

    impl UndoRowDamage {
        const ALL: [Self; 3] = [Self::Missing, Self::Corrupt, Self::Disconnected];

        fn apply(
            self,
            wallet: &RocksDbWalletStore,
            height: BlockHeight,
        ) -> Result<(), Box<dyn std::error::Error>> {
            let db = &wallet.bounded_open.db;
            let family = column_family(&wallet.bounded_open, REORG_UNDO_COLUMN_FAMILY)?;
            let key = height.value().to_be_bytes();
            let encoded = db
                .get_cf(&family, key)?
                .ok_or("damaged undo row must be retained")?;
            match self {
                Self::Missing => db.delete_cf(&family, key)?,
                Self::Corrupt => {
                    let mut corrupt = encoded;
                    corrupt.push(0);
                    db.put_cf(&family, key, corrupt)?;
                }
                Self::Disconnected => {
                    let mut undo = WalletReorgUndo::decode(&key, &encoded)?;
                    undo.source_sequence_digest_before =
                        CanonicalBlockFactsSequenceDigest::from_admitted_checkpoint_parts(
                            CanonicalBlockFactsSequenceDigestVersion::V1,
                            undo.source_sequence_digest_before.block_count(),
                            [0x5a; 32],
                        );
                    db.put_cf(&family, key, undo.encode_value()?)?;
                }
            }
            Ok(())
        }

        /// Returns whether `error` is the rejection a whole-suffix check
        /// reports for this damage.
        fn is_reported_by(self, error: &RocksDbWalletError) -> bool {
            match self {
                Self::Missing => matches!(
                    error,
                    RocksDbWalletError::ProjectionTransitionRejected { reason }
                        if *reason == "planned wallet undo suffix has a missing durable record"
                ),
                Self::Corrupt => matches!(
                    error,
                    RocksDbWalletError::Contract(
                        WalletProjectionContractError::DurableLengthPrefixMismatch {
                            field: "reorg_undo value"
                        }
                    )
                ),
                Self::Disconnected => matches!(
                    error,
                    RocksDbWalletError::ProjectionTransitionRejected { reason }
                        if *reason == "durable wallet undo suffix has disconnected source digests"
                ),
            }
        }

        /// Returns whether `error` is the rejection an incremental append
        /// reports when it reads this damaged row as the successor of its new
        /// settled tip.
        fn is_reported_on_append_by(self, error: &RocksDbWalletError) -> bool {
            match self {
                Self::Missing => matches!(
                    error,
                    RocksDbWalletError::WalletProjectionRebuildRequired { reason }
                        if *reason == "durable undo suffix cannot authenticate the advanced canonical settled tip"
                ),
                Self::Corrupt | Self::Disconnected => self.is_reported_by(error),
            }
        }
    }

    fn assert_damage_reported(
        damage: UndoRowDamage,
        outcome: Result<(), Box<dyn std::error::Error>>,
    ) -> Result<(), Box<dyn std::error::Error>> {
        let error = outcome
            .err()
            .ok_or_else(|| format!("transition accepted a {damage:?} undo row"))?;
        let wallet_error = error
            .downcast_ref::<RocksDbWalletError>()
            .ok_or_else(|| format!("{damage:?} undo row failed outside the wallet: {error}"))?;
        assert!(
            damage.is_reported_by(wallet_error),
            "{damage:?}: {wallet_error:?}"
        );
        Ok(())
    }

    /// A wallet that followed a coinbase-only chain to [`FOLLOWED_TIP`] on one
    /// handle, so the handle has verified its full undo window.
    struct FollowedCoinbaseOnlyChain {
        chain: CoinbaseOnlyChain,
        secondary: RocksDbCanonicalSecondary,
        wallet: RocksDbWalletStore,
        temporary: TempDir,
    }

    impl FollowedCoinbaseOnlyChain {
        fn follow() -> Result<Self, Box<dyn std::error::Error>> {
            let temporary = TempDir::new()?;
            let chain = CoinbaseOnlyChain::publish(temporary.path(), FOLLOWED_TIP)?;
            let secondary = open_checkpointed_secondary(temporary.path(), "canonical-secondary")?;
            let mut wallet = open_coinbase_only_wallet(temporary.path())?;
            while wallet.ready_evidence().source_position.tip.height
                < BlockHeight::new(FOLLOWED_TIP)
            {
                apply_next_coinbase_only_event(&mut wallet, &secondary)?;
            }
            assert_eq!(
                wallet.ready_evidence().row_counts.reorg_undo_count,
                u64::from(COINBASE_ONLY_DEPTH)
            );
            assert_eq!(
                wallet.verified_undo_suffix_generation,
                Some(wallet.control.writer_generation)
            );
            Ok(Self {
                chain,
                secondary,
                wallet,
                temporary,
            })
        }
    }

    /// A checkpointed canonical store of blocks without transparent activity.
    ///
    /// Each block's only transaction is a coinbase without transparent
    /// outputs, and the store settles `depth` blocks below its tip,
    /// [`COINBASE_ONLY_DEPTH`] unless published at another depth.
    struct CoinbaseOnlyChain {
        activations: NetworkUpgradeActivations,
        canonical_store: RocksDbCanonicalStore,
        fence: CanonicalEventFence,
        accumulator: CommitmentTreeAccumulator,
        accumulator_below_tip: CommitmentTreeAccumulator,
        depth: u32,
    }

    impl CoinbaseOnlyChain {
        /// Publishes the height-100 checkpoint and its READY wallet under
        /// `root`, then appends coinbase-only blocks through height `through`.
        fn publish(root: &Path, through: u32) -> Result<Self, Box<dyn std::error::Error>> {
            Self::publish_at_depth(root, COINBASE_ONLY_DEPTH, through)
        }

        /// Publishes like [`Self::publish`] a chain that settles `depth`
        /// blocks below its tip.
        fn publish_at_depth(
            root: &Path,
            depth: u32,
            through: u32,
        ) -> Result<Self, Box<dyn std::error::Error>> {
            let published = publish_checkpointed_wallet(root)?;
            let accumulator =
                checkpoint_accumulator(&published.activations, published.initial_fence)?;
            Self {
                activations: published.activations,
                canonical_store: published.canonical_store,
                fence: published.initial_fence,
                accumulator_below_tip: accumulator.clone(),
                accumulator,
                depth,
            }
            .append_through(through)
        }

        fn append_through(mut self, through: u32) -> Result<Self, Box<dyn std::error::Error>> {
            for height in self.fence.visible_tip().height.value() + 1..=through {
                self.accumulator_below_tip = self.accumulator.clone();
                let block_hash = coinbase_only_hash(height);
                let block = checkpointed_append_block(
                    &mut self.accumulator,
                    height,
                    coinbase_only_hash(height - 1),
                    block_hash,
                    vec![coinbase_without_transparent_outputs(block_hash)],
                )?;
                (self.canonical_store, self.fence) = self.canonical_store.commit_live_append(
                    CanonicalLiveAppend::new(
                        self.fence,
                        block,
                        Vec::new(),
                        coinbase_only_settled_tip_at_depth(BlockHeight::new(height), self.depth),
                        UnixTimestampMillis::new(1_750_000_100_000 + u64::from(height)),
                    ),
                    &self.activations,
                )?;
            }
            Ok(self)
        }

        /// Replaces the visible tip with a coinbase-only sibling block.
        fn replace_tip(mut self) -> Result<Self, Box<dyn std::error::Error>> {
            let height = self.fence.visible_tip().height.value();
            let mut accumulator = self.accumulator_below_tip.clone();
            let block_hash = [0xc0; 32];
            let block = checkpointed_append_block(
                &mut accumulator,
                height,
                coinbase_only_hash(height - 1),
                block_hash,
                vec![coinbase_without_transparent_outputs(block_hash)],
            )?;
            (self.canonical_store, self.fence) = self.canonical_store.commit_live_replacement(
                CanonicalLiveReplacement::new(
                    self.fence,
                    vec![CanonicalReplacementBlock::new(block, Vec::new())],
                    UnixTimestampMillis::new(1_750_000_200_000),
                ),
                &self.activations,
            )?;
            self.accumulator = accumulator;
            Ok(self)
        }
    }

    /// A block's unique coinbase, identified by the block's hash bytes.
    fn coinbase_without_transparent_outputs(block_hash: [u8; 32]) -> CanonicalTransactionFacts {
        let mut public_facts =
            transparent_spend_public_facts(TransactionId::from_bytes(block_hash));
        public_facts.version = TransactionVersion::V4;
        public_facts.is_coinbase = true;
        public_facts.unsupported_sections = Vec::new();
        CanonicalTransactionFacts {
            public_facts,
            serialized_bytes_digest: SerializedBytesDigest::from_serialized_bytes(&[0x66]),
            intrinsic_value_balances: TransactionIntrinsicValueBalances::default(),
            transparent_inputs: vec![TransparentInputFact::new(
                0,
                TransparentOutPoint::COINBASE_SENTINEL,
            )],
            transparent_outputs: Vec::new(),
            post_quantum_inputs: Vec::new(),
            lockbox_deposits: Vec::new(),
        }
    }

    fn coinbase_only_hash(height: u32) -> [u8; 32] {
        if height == 100 {
            return [0xa0; 32];
        }
        let mut hash = [0xb0; 32];
        hash[..4].copy_from_slice(&height.to_be_bytes());
        hash
    }

    fn coinbase_only_settled_tip(visible_height: BlockHeight) -> BlockId {
        coinbase_only_settled_tip_at_depth(visible_height, COINBASE_ONLY_DEPTH)
    }

    fn coinbase_only_settled_tip_at_depth(visible_height: BlockHeight, depth: u32) -> BlockId {
        let height = visible_height.value().saturating_sub(depth).max(100);
        BlockId::new(
            BlockHeight::new(height),
            BlockHash::from_bytes(coinbase_only_hash(height)),
        )
    }

    /// Opens the wallet under `root` at the coinbase-only chain's reorg depth.
    fn open_coinbase_only_wallet(
        root: &Path,
    ) -> Result<RocksDbWalletStore, Box<dyn std::error::Error>> {
        open_wallet_at_depth(root, COINBASE_ONLY_DEPTH)
    }

    /// Opens the wallet under `root` for following, raised to `depth`.
    fn open_wallet_at_depth(
        root: &Path,
        depth: u32,
    ) -> Result<RocksDbWalletStore, Box<dyn std::error::Error>> {
        let mut following = RocksDbWalletStore::open_ready_for_following(
            root.join("wallet"),
            Network::ZcashRegtest,
            RocksDbResourceBudget::for_local_tests(),
        )?;
        following.raise_supported_reorg_depth(depth)?;
        let source = WalletCanonicalSourceIdentity::from_ready_evidence(following.ready_evidence());
        Ok(following.into_ready_store(source)?)
    }

    fn next_retained_event(
        secondary: &RocksDbCanonicalSecondary,
        wallet: &RocksDbWalletStore,
    ) -> Result<CanonicalRetainedEvent, Box<dyn std::error::Error>> {
        let source = WalletCanonicalSourceIdentity::from_ready_evidence(wallet.ready_evidence());
        let cursor = source.source_position().event_cursor.as_bytes();
        let events = secondary.canonical_event_history(CanonicalEventHistoryRequest::new(
            Some(&cursor),
            NonZeroU32::MIN,
        ))?;
        Ok(*events
            .first()
            .ok_or("no retained canonical event follows the wallet cursor")?)
    }

    fn apply_next_coinbase_only_event(
        wallet: &mut RocksDbWalletStore,
        secondary: &RocksDbCanonicalSecondary,
    ) -> Result<(), Box<dyn std::error::Error>> {
        apply_next_coinbase_only_event_at_depth(wallet, secondary, COINBASE_ONLY_DEPTH)
    }

    fn apply_next_coinbase_only_event_at_depth(
        wallet: &mut RocksDbWalletStore,
        secondary: &RocksDbCanonicalSecondary,
        depth: u32,
    ) -> Result<(), Box<dyn std::error::Error>> {
        let event = next_retained_event(secondary, wallet)?;
        let fence = event.resulting_fence();
        let source = WalletCanonicalSourceIdentity::from_ready_evidence(wallet.ready_evidence());
        wallet.apply_canonical_event_range(
            source,
            event,
            fence,
            coinbase_only_settled_tip_at_depth(fence.visible_tip().height, depth),
            test_transition_logical_byte_limit(),
            secondary.scan_canonical_replay_range(event.committed_range())?,
        )?;
        Ok(())
    }

    fn reconcile_next_coinbase_only_event(
        wallet: &mut RocksDbWalletStore,
        secondary: &RocksDbCanonicalSecondary,
    ) -> Result<(), Box<dyn std::error::Error>> {
        let event = next_retained_event(secondary, wallet)?;
        let fence = event.resulting_fence();
        let source = WalletCanonicalSourceIdentity::from_ready_evidence(wallet.ready_evidence());
        let replay_range = event.committed_range();
        wallet.reconcile_canonical_event_sequence(
            source,
            &[event],
            fence,
            coinbase_only_settled_tip(fence.visible_tip().height),
            None,
            replay_range,
            test_transition_logical_byte_limit(),
            secondary.scan_canonical_replay_range(replay_range)?,
        )?;
        Ok(())
    }

    #[test]
    fn transition_accounting_charges_each_final_row_twice_and_control_once()
    -> Result<(), WalletTransitionError<RocksDbWalletError>> {
        const KEY: [u8; 4] = [0x11; 4];
        const VALUE: [u8; 6] = [0x22; 6];
        const CONTROL_KEY: &[u8] = b"ctl";
        let refused_at = |outcome: Result<(), WalletTransitionError<RocksDbWalletError>>,
                          limit: u64,
                          required: u64| {
            assert!(
                matches!(
                    outcome,
                    Err(WalletTransitionError::LogicalByteLimitExceeded {
                        limit_bytes,
                        required_bytes,
                    }) if limit_bytes == limit && required_bytes == required
                ),
                "{outcome:?}"
            );
        };

        // A delete that a put then replaces leaves the key and value, twice,
        // and the control record once.
        let delete_then_put = |limit| {
            let mut accounting = WalletTransitionByteAccounting::new(limit);
            accounting.reserve_delete(&KEY, None)?;
            accounting.reserve_put(&KEY, &VALUE, Some(&None))?;
            accounting.reserve_control(CONTROL_KEY, &[0x33; 5])
        };
        let required = 2 * (4 + 6) + (3 + 5);
        delete_then_put(required)?;
        refused_at(delete_then_put(required - 1), required - 1, required);

        // A put that a delete then replaces leaves only the key, twice, so the
        // room the put needed is free again for the control record.
        let put_then_delete = |control: &[u8]| {
            let mut accounting = WalletTransitionByteAccounting::new(2 * (4 + 6));
            accounting.reserve_put(&KEY, &VALUE, None)?;
            accounting.reserve_delete(&KEY, Some(&Some(VALUE.to_vec())))?;
            accounting.reserve_control(CONTROL_KEY, control)
        };
        put_then_delete(&[0x33; 2 * 6 - 3])?;
        refused_at(
            put_then_delete(&[0x33; 2 * 6 - 2]),
            2 * (4 + 6),
            2 * 4 + 2 * 6 + 1,
        );
        Ok(())
    }

    #[test]
    fn coalesced_batch_holds_one_record_per_planned_row() -> Result<(), Box<dyn std::error::Error>>
    {
        let temporary = TempDir::new()?;
        publish_checkpointed_wallet(temporary.path())?;
        let wallet = open_wallet_at_depth(temporary.path(), 1)?;
        let outpoint = TransparentOutPoint::new(TransactionId::from_bytes([0x31; 32]), 0);
        let outpoint_key = WalletOutpointKey::new(outpoint);
        let address = TransparentLockHash::from_bytes([0x32; 32]);
        let output = StoredWalletUnspentOutput::new(
            outpoint,
            TransparentLock::script(vec![0x76, 0xa9]),
            1_000,
            zinder_wallet_projection::WalletStoredTransactionPosition::new(
                outpoint.transaction_id,
                0,
                BlockHeight::new(101),
            ),
        )?;
        let mut transition_batch = WalletTransitionBatch::default();
        transition_batch
            .unspent_outputs
            .insert(outpoint_key, Some(output));
        transition_batch.spent_outputs.insert(outpoint_key, None);
        transition_batch.address_balances.insert(address, None);
        let planned_rows = transition_batch.encode_rows()?;
        assert_eq!(planned_rows.len(), 3);

        let control = wallet.control.encode()?;
        let capacity =
            coalesced_write_batch_capacity(&planned_rows, WALLET_STORE_CONTROL_KEY, &control);
        let batch = coalesced_write_batch(
            &wallet.bounded_open,
            planned_rows,
            WALLET_STORE_CONTROL_KEY,
            &control,
        )?;
        assert_eq!(batch.len(), 3 + 1);
        assert!(
            batch.size_in_bytes() <= capacity,
            "batch of {} bytes exceeds its reserved {capacity}",
            batch.size_in_bytes()
        );
        Ok(())
    }

    #[test]
    #[allow(
        clippy::too_many_lines,
        reason = "one proof keeps the derived row set, the refused and admitted limits, and the cold comparison together"
    )]
    fn hot_address_reorg_publishes_each_touched_row_once_within_twice_its_bytes()
    -> Result<(), Box<dyn std::error::Error>> {
        for replacement in [
            HotAddressBranch::SameTransactions,
            HotAddressBranch::DistinctCoinbases,
        ] {
            let mut fixture = HotAddressReorg::publish(replacement)?;
            let cold = build_wallet_from_canonical(
                &fixture.secondary,
                fixture.temporary.path().join("wallet-cold"),
                RocksDbWalletBuildOptions {
                    supported_reorg_depth: HOT_ADDRESS_BLOCKS,
                    ..RocksDbWalletBuildOptions::for_local_tests()
                },
            )?;
            let before = wallet_rows(&fixture.wallet)?;
            let after = wallet_rows(&cold.store)?;
            assert_ne!(before, after, "{replacement:?}");

            // The reorg rolls back every row of the followed wallet and
            // replays every row of the cold build, so its plan holds the final
            // entry of each of their keys and of each unspent and address-index
            // row it restores or creates for an output that it then spends.
            let touched = rewritten_row_keys(&before, &after, fixture.settled_tip.height)?;
            let final_entry_bytes: usize = touched
                .iter()
                .map(|key| key.1.len() + after.get(key).map_or(0, Vec::len))
                .sum();
            let next_control = WalletStoreControlRecord {
                writer_generation: fixture.wallet.control.writer_generation + 1,
                build_state: WalletProjectionBuildState::Ready(cold.store.ready_evidence().clone()),
                ..fixture.wallet.control.clone()
            }
            .encode()?;
            let required = u64::try_from(
                2 * final_entry_bytes + WALLET_STORE_CONTROL_KEY.len() + next_control.len(),
            )?;

            let control_before = decode_only_control(&fixture.wallet.bounded_open)?;
            let evidence_before = fixture.wallet.ready_evidence().clone();
            let footprint_before = fixture.wallet.last_transition_footprint();
            let refused = fixture.apply_reorg(required - 1)?;
            assert!(
                matches!(
                    refused,
                    Err(RocksDbWalletError::TransitionLogicalByteLimit {
                        limit_bytes,
                        required_bytes,
                    }) if limit_bytes == required - 1 && required_bytes == required
                ),
                "{replacement:?}: {refused:?}"
            );
            assert_eq!(fixture.wallet.ready_evidence(), &evidence_before);
            assert_eq!(
                decode_only_control(&fixture.wallet.bounded_open)?,
                control_before
            );
            assert_eq!(wallet_rows(&fixture.wallet)?, before);
            assert_eq!(fixture.wallet.last_transition_footprint(), footprint_before);

            let keys_written_before = wallet_keys_written(&fixture.wallet);
            let keys_read_before = wallet_keys_read(&fixture.wallet);
            fixture.apply_reorg(required)??;
            let mirrored_writes = if crate::rehearsal_step::is_declared() {
                touched
                    .iter()
                    .filter(|(family, _)| *family == BLOCK_HASH_BY_HEIGHT_COLUMN_FAMILY)
                    .count()
            } else {
                0
            };
            assert_eq!(
                wallet_keys_written(&fixture.wallet) - keys_written_before,
                u64::try_from(touched.len() + 1 + mirrored_writes)?,
                "{replacement:?}"
            );
            let footprint = fixture
                .wallet
                .last_transition_footprint()
                .ok_or("a published reorg records its footprint")?;
            assert_eq!(footprint.accounted_logical_bytes, required);
            assert_eq!(footprint.planned_rows, u64::try_from(touched.len())?);
            assert_eq!(
                footprint.batch_records,
                footprint.planned_rows + 1 + u64::try_from(mirrored_writes)?
            );
            assert!(footprint.batch_bytes > u64::try_from(final_entry_bytes)?);
            assert_eq!(
                footprint.durable_point_reads,
                wallet_keys_read(&fixture.wallet) - keys_read_before
            );
            assert_eq!(wallet_rows(&fixture.wallet)?, after, "{replacement:?}");
            assert_eq!(
                fixture.wallet.ready_evidence().projection_digest,
                cold.store.ready_evidence().projection_digest
            );
            assert_eq!(
                fixture.wallet.ready_evidence().row_counts,
                cold.store.ready_evidence().row_counts
            );
            assert_eq!(fixture.wallet.ready_evidence(), cold.store.ready_evidence());
            assert_eq!(
                decode_only_control(&fixture.wallet.bounded_open)?.encode()?,
                next_control
            );
        }
        Ok(())
    }

    /// Blocks above the checkpoint that the hot-address chain holds and its
    /// reorg replaces.
    const HOT_ADDRESS_BLOCKS: u32 = 3;

    /// Outputs each hot-address coinbase pays to the hot address.
    const HOT_ADDRESS_OUTPUTS_PER_BLOCK: u32 = 4;

    /// Hot-address outputs each hot-address block spends.
    const HOT_ADDRESS_SPENDS_PER_BLOCK: u32 = 2;

    /// Which chain a hot-address block belongs to.
    #[derive(Clone, Copy, Debug)]
    enum HotAddressBranch {
        /// The blocks the wallet follows before the reorg.
        Original,
        /// Replacements that keep every transaction under new block hashes.
        SameTransactions,
        /// Replacements whose coinbases, and so every outpoint, differ.
        DistinctCoinbases,
    }

    impl HotAddressBranch {
        const fn block_tag(self) -> u8 {
            match self {
                Self::Original => 0xd0,
                Self::SameTransactions | Self::DistinctCoinbases => 0xd1,
            }
        }

        const fn transaction_tag(self) -> u8 {
            match self {
                Self::Original | Self::SameTransactions => 0xe0,
                Self::DistinctCoinbases => 0xe1,
            }
        }
    }

    /// A wallet that followed [`HOT_ADDRESS_BLOCKS`] blocks paying and
    /// spending one address, whose canonical store then replaced all of them.
    struct HotAddressReorg {
        secondary: RocksDbCanonicalSecondary,
        wallet: RocksDbWalletStore,
        settled_tip: BlockId,
        temporary: TempDir,
    }

    impl HotAddressReorg {
        fn publish(replacement: HotAddressBranch) -> Result<Self, Box<dyn std::error::Error>> {
            let temporary = TempDir::new()?;
            let published = publish_checkpointed_wallet(temporary.path())?;
            let settled_tip = published.initial_fence.visible_tip();
            let base_accumulator =
                checkpoint_accumulator(&published.activations, published.initial_fence)?;
            let mut accumulator = base_accumulator.clone();
            let mut canonical_store = published.canonical_store;
            let mut fence = published.initial_fence;
            for height in hot_address_heights() {
                let block =
                    hot_address_block(&mut accumulator, height, HotAddressBranch::Original)?;
                (canonical_store, fence) = canonical_store.commit_live_append(
                    CanonicalLiveAppend::new(
                        fence,
                        block,
                        Vec::new(),
                        settled_tip,
                        UnixTimestampMillis::new(1_750_000_300_000 + u64::from(height)),
                    ),
                    &published.activations,
                )?;
            }
            let mut secondary =
                open_checkpointed_secondary(temporary.path(), "canonical-secondary")?;
            let mut wallet = open_wallet_at_depth(temporary.path(), HOT_ADDRESS_BLOCKS)?;
            for _ in hot_address_heights() {
                apply_next_event_settling_at(&mut wallet, &secondary, settled_tip)?;
            }

            let mut accumulator = base_accumulator;
            let mut replacement_blocks = Vec::new();
            for height in hot_address_heights() {
                replacement_blocks.push(CanonicalReplacementBlock::new(
                    hot_address_block(&mut accumulator, height, replacement)?,
                    Vec::new(),
                ));
            }
            canonical_store.commit_live_replacement(
                CanonicalLiveReplacement::new(
                    fence,
                    replacement_blocks,
                    UnixTimestampMillis::new(1_750_000_400_000),
                ),
                &published.activations,
            )?;
            secondary.try_catch_up()?;
            Ok(Self {
                secondary,
                wallet,
                settled_tip,
                temporary,
            })
        }

        /// Applies the retained replacement event under `max_logical_bytes`,
        /// returning the transition's own outcome.
        fn apply_reorg(
            &mut self,
            max_logical_bytes: u64,
        ) -> Result<Result<(), RocksDbWalletError>, Box<dyn std::error::Error>> {
            let event = next_retained_event(&self.secondary, &self.wallet)?;
            if event.reverted_range().is_none() {
                return Err(format!("expected the replacement event, found {event:?}").into());
            }
            let source =
                WalletCanonicalSourceIdentity::from_ready_evidence(self.wallet.ready_evidence());
            let limit =
                NonZeroU64::new(max_logical_bytes).ok_or("transition limit must be nonzero")?;
            let replay_rows = self
                .secondary
                .scan_canonical_replay_range(event.committed_range())?;
            Ok(self.wallet.apply_canonical_event_range(
                source,
                event,
                event.resulting_fence(),
                self.settled_tip,
                limit,
                replay_rows,
            ))
        }
    }

    fn hot_address_heights() -> std::ops::RangeInclusive<u32> {
        101..=100 + HOT_ADDRESS_BLOCKS
    }

    /// Builds the hot-address block at `height` on `branch`, advancing
    /// `accumulator`.
    ///
    /// Its coinbase pays [`HOT_ADDRESS_OUTPUTS_PER_BLOCK`] outputs to the hot
    /// address, and a second transaction spends
    /// [`HOT_ADDRESS_SPENDS_PER_BLOCK`] of them and returns change to it. The
    /// first block spends outputs of its own coinbase, and each later block
    /// spends the outputs that the previous coinbase left unspent.
    fn hot_address_block(
        accumulator: &mut CommitmentTreeAccumulator,
        height: u32,
        branch: HotAddressBranch,
    ) -> Result<CanonicalBuildBlock, Box<dyn std::error::Error>> {
        let coinbase_id = hot_address_transaction_id(height, branch, false);
        let coinbase = coinbase_output_transaction(
            coinbase_id,
            (0..HOT_ADDRESS_OUTPUTS_PER_BLOCK)
                .map(|index| {
                    TransparentOutputFact::script(index, 100 + u64::from(index), [0x76, 0xd7])
                })
                .collect(),
        );
        let (funding_id, first_spent_index) = if height == 101 {
            (coinbase_id, 0)
        } else {
            (
                hot_address_transaction_id(height - 1, branch, false),
                HOT_ADDRESS_OUTPUTS_PER_BLOCK - HOT_ADDRESS_SPENDS_PER_BLOCK,
            )
        };
        let spending = transparent_spend_transaction(
            hot_address_transaction_id(height, branch, true),
            (0..HOT_ADDRESS_SPENDS_PER_BLOCK)
                .map(|input| {
                    TransparentInputFact::new(
                        input,
                        TransparentOutPoint::new(funding_id, first_spent_index + input),
                    )
                })
                .collect(),
            vec![TransparentOutputFact::script(0, 1, [0x76, 0xd7])],
        );
        checkpointed_append_block(
            accumulator,
            height,
            hot_address_block_hash(height - 1, branch),
            hot_address_block_hash(height, branch),
            vec![coinbase, spending],
        )
    }

    fn hot_address_block_hash(height: u32, branch: HotAddressBranch) -> [u8; 32] {
        if height == 100 {
            return [0xa0; 32];
        }
        let mut hash = [branch.block_tag(); 32];
        hash[..4].copy_from_slice(&height.to_be_bytes());
        hash
    }

    fn hot_address_transaction_id(
        height: u32,
        branch: HotAddressBranch,
        spending: bool,
    ) -> TransactionId {
        let mut id = [branch.transaction_tag(); 32];
        id[..4].copy_from_slice(&height.to_be_bytes());
        id[4] = u8::from(spending);
        TransactionId::from_bytes(id)
    }

    /// Every row of a wallet's data column families, by family and key.
    type WalletRows = BTreeMap<OverlayKey, Vec<u8>>;

    fn wallet_rows(wallet: &RocksDbWalletStore) -> Result<WalletRows, Box<dyn std::error::Error>> {
        let mut rows = BTreeMap::new();
        for (family_name, _) in WALLET_DATA_COLUMN_FAMILIES {
            let family = column_family(&wallet.bounded_open, family_name)?;
            for row in wallet
                .bounded_open
                .db
                .iterator_cf(&family, IteratorMode::Start)
            {
                let (key, value) = row?;
                rows.insert((family_name, key.to_vec()), value.to_vec());
            }
        }
        Ok(rows)
    }

    /// Keys of every row that a transition from `before` to `after` touches
    /// when it rolls back every block of `before` and replays every block of
    /// `after`.
    ///
    /// Besides the rows of either state, the rollback restores and then
    /// removes the unspent-output and address-index rows of each output that
    /// `before` holds as spent by a later block, and the replay creates and
    /// then spends those rows of each output that `after` holds as spent.
    fn rewritten_row_keys(
        before: &WalletRows,
        after: &WalletRows,
        settled_tip_height: BlockHeight,
    ) -> Result<BTreeSet<OverlayKey>, Box<dyn std::error::Error>> {
        let settled_block_hash_key = settled_tip_height.value().to_be_bytes();
        let mut keys: BTreeSet<_> = before
            .keys()
            .chain(after.keys())
            .filter(|(family_name, key)| {
                !(*family_name == BLOCK_HASH_BY_HEIGHT_COLUMN_FAMILY
                    && key.as_slice() == settled_block_hash_key)
            })
            .cloned()
            .collect();
        for ((family_name, key), encoded) in before.iter().chain(after) {
            if *family_name != REORG_UNDO_COLUMN_FAMILY {
                continue;
            }
            for output in WalletReorgUndo::decode(key, encoded)?.displaced_outputs {
                keys.insert((
                    TRANSPARENT_UNSPENT_OUTPUT_COLUMN_FAMILY,
                    WalletOutpointKey::new(output.outpoint).as_bytes().to_vec(),
                ));
                keys.insert((
                    TRANSPARENT_UNSPENT_OUTPUT_BY_ADDRESS_COLUMN_FAMILY,
                    output.address_unspent_output_key().as_bytes().to_vec(),
                ));
            }
        }
        for ((family_name, key), encoded) in after {
            if *family_name != REORG_UNDO_COLUMN_FAMILY {
                continue;
            }
            let undo = WalletReorgUndo::decode(key, encoded)?;
            for outpoint in undo.created_outpoints {
                let spent_key = (
                    TRANSPARENT_SPENT_OUTPUT_COLUMN_FAMILY,
                    outpoint.as_bytes().to_vec(),
                );
                if let Some(spent) = after.get(&spent_key)
                    && StoredWalletSpentOutput::decode_value(spent)?
                        .spent_at
                        .block_height
                        == undo.block.height
                {
                    keys.insert((TRANSPARENT_UNSPENT_OUTPUT_COLUMN_FAMILY, spent_key.1));
                    let index_key = WalletAddressUnspentOutputKey::from_parts(
                        TransparentLockHash::of_script_pub_key(&[0x76, 0xd7]),
                        undo.block.height,
                        outpoint.outpoint(),
                    );
                    keys.insert((
                        TRANSPARENT_UNSPENT_OUTPUT_BY_ADDRESS_COLUMN_FAMILY,
                        index_key.as_bytes().to_vec(),
                    ));
                }
            }
        }
        Ok(keys)
    }

    fn wallet_keys_written(wallet: &RocksDbWalletStore) -> u64 {
        wallet
            .bounded_open
            .statistics
            .get_ticker_count(Ticker::NumberKeysWritten)
    }

    /// A secondary reads the header again on every catch-up, so it stops when
    /// the wallet it serves is being rebuilt or has lost its header.
    #[test]
    fn a_secondary_stops_when_its_header_no_longer_admits_it()
    -> Result<(), Box<dyn std::error::Error>> {
        let sandbox = TempDir::new()?;
        let _published = publish_checkpointed_wallet(sandbox.path())?;
        let path = sandbox.path().join("wallet");
        let mut secondary = crate::RocksDbWalletSecondary::open_ready(
            &path,
            sandbox.path().join("wallet-secondary"),
            Network::ZcashRegtest,
            RocksDbResourceBudget::for_local_tests(),
        )?;
        secondary.try_catch_up()?;

        let header = crate::schema_open::admit(
            &path,
            Network::ZcashRegtest,
            zinder_store::schema_admission::AdmissionRole::Reader,
        )?
        .store();
        let rebuild = zinder_store::store_header_file::Rebuild::Unfinished;
        crate::schema_open::record_header(&path, header, rebuild)?;
        let caught_up = secondary.try_catch_up().map(drop);
        assert!(
            matches!(caught_up, Err(RocksDbWalletError::StoreNotReady { .. })),
            "{caught_up:?}"
        );

        std::fs::remove_file(path.join(zinder_store::store_header_file::STORE_HEADER_FILE_NAME))?;
        let caught_up = secondary.try_catch_up().map(drop);
        assert!(
            matches!(caught_up, Err(RocksDbWalletError::SchemaAdmission(_))),
            "{caught_up:?}"
        );
        Ok(())
    }

    #[test]
    fn reorg_and_secondary_catchup_invalidate_cached_block_hashes()
    -> Result<(), Box<dyn std::error::Error>> {
        let mut fixture = HotAddressReorg::publish(HotAddressBranch::SameTransactions)?;
        let hot_address = TransparentLockHash::of_script_pub_key(&[0x76, 0xd7]);
        let page_size = NonZeroU16::new(64).ok_or("nonzero page size")?;
        let mut wallet_secondary = crate::RocksDbWalletSecondary::open_ready(
            fixture.temporary.path().join("wallet"),
            fixture.temporary.path().join("wallet-secondary"),
            Network::ZcashRegtest,
            RocksDbResourceBudget::for_local_tests(),
        )?;

        let pre_primary_history =
            fixture
                .wallet
                .address_transaction_history_page(hot_address, None, page_size)?;
        let pre_secondary_history =
            wallet_secondary.address_transaction_history_page(hot_address, None, page_size)?;
        assert_eq!(pre_primary_history, pre_secondary_history);
        let pre_primary_utxos =
            fixture
                .wallet
                .address_unspent_outputs_page(hot_address, None, page_size)?;
        let pre_secondary_utxos =
            wallet_secondary.address_unspent_outputs_page(hot_address, None, page_size)?;
        assert_eq!(pre_primary_utxos, pre_secondary_utxos);

        fixture.apply_reorg(test_transition_logical_byte_limit().get())??;
        wallet_secondary.try_catch_up()?;

        let cold = build_wallet_from_canonical(
            &fixture.secondary,
            fixture.temporary.path().join("wallet-cold"),
            RocksDbWalletBuildOptions {
                supported_reorg_depth: HOT_ADDRESS_BLOCKS,
                ..RocksDbWalletBuildOptions::for_local_tests()
            },
        )?;
        let expected_history =
            cold.store
                .address_transaction_history_page(hot_address, None, page_size)?;
        let expected_utxos =
            cold.store
                .address_unspent_outputs_page(hot_address, None, page_size)?;
        assert_ne!(expected_history, pre_primary_history);
        assert_ne!(expected_utxos, pre_primary_utxos);

        assert_eq!(
            fixture
                .wallet
                .address_transaction_history_page(hot_address, None, page_size)?,
            expected_history
        );
        assert_eq!(
            wallet_secondary.address_transaction_history_page(hot_address, None, page_size)?,
            expected_history
        );
        assert_eq!(
            fixture
                .wallet
                .address_unspent_outputs_page(hot_address, None, page_size)?,
            expected_utxos
        );
        assert_eq!(
            wallet_secondary.address_unspent_outputs_page(hot_address, None, page_size)?,
            expected_utxos
        );
        Ok(())
    }

    fn sum_planned_undo_bytes(rows: &WalletPlannedRows) -> Result<u64, RocksDbWalletError> {
        rows.iter()
            .try_fold(0_u64, |total, ((family, key), encoded)| {
                if *family != WalletProjectionRowFamily::ReorgUndo {
                    return Ok(total);
                }
                encoded.as_ref().map_or(Ok(total), |row| {
                    let entry_bytes =
                        logical_entry_bytes(key, Some(row)).map_err(super::map_transition_error)?;
                    checked_transition_bytes(total, entry_bytes)
                        .map_err(super::map_transition_error)
                })
            })
    }

    #[test]
    fn plan_projection_advance_enforces_undo_budget_before_settled_pruning_and_tracks_peak()
    -> Result<(), Box<dyn std::error::Error>> {
        let temporary = TempDir::new()?;
        let _chain = CoinbaseOnlyChain::publish_at_depth(temporary.path(), 2, 104)?;
        let secondary = open_checkpointed_secondary(temporary.path(), "canonical-secondary")?;
        let wallet = open_wallet_at_depth(temporary.path(), 4)?;
        let replay_range =
            BlockHeightRange::inclusive(BlockHeight::new(101), BlockHeight::new(104));
        let settled_at_100 = coinbase_only_settled_tip_at_depth(BlockHeight::new(100), 2);
        let settled_at_102 = coinbase_only_settled_tip_at_depth(BlockHeight::new(104), 2);

        let unpruned = super::plan_projection_advance(
            (&wallet.bounded_open, &wallet.control),
            wallet.ready_evidence(),
            super::ProjectionAdvanceBudgets {
                max_logical_bytes: test_transition_logical_byte_limit(),
                max_undo_bytes: 1024 * 1024,
            },
            (
                replay_range,
                secondary.scan_canonical_replay_range(replay_range)?,
            ),
            settled_at_100,
        )?;
        let expected_peak_undo_bytes = sum_planned_undo_bytes(&unpruned.rows)?;
        assert_eq!(unpruned.peak_undo_bytes, expected_peak_undo_bytes);

        let pruned = super::plan_projection_advance(
            (&wallet.bounded_open, &wallet.control),
            wallet.ready_evidence(),
            super::ProjectionAdvanceBudgets {
                max_logical_bytes: test_transition_logical_byte_limit(),
                max_undo_bytes: 1024 * 1024,
            },
            (
                replay_range,
                secondary.scan_canonical_replay_range(replay_range)?,
            ),
            settled_at_102,
        )?;
        let post_pruning_undo_bytes = sum_planned_undo_bytes(&pruned.rows)?;
        assert!(post_pruning_undo_bytes < expected_peak_undo_bytes);
        assert_eq!(pruned.peak_undo_bytes, expected_peak_undo_bytes);

        let tight_limit = expected_peak_undo_bytes - 1;
        assert!(tight_limit > post_pruning_undo_bytes);
        let refused = super::plan_projection_advance(
            (&wallet.bounded_open, &wallet.control),
            wallet.ready_evidence(),
            super::ProjectionAdvanceBudgets {
                max_logical_bytes: test_transition_logical_byte_limit(),
                max_undo_bytes: tight_limit,
            },
            (
                replay_range,
                secondary.scan_canonical_replay_range(replay_range)?,
            ),
            settled_at_102,
        );
        assert!(matches!(
            refused,
            Err(RocksDbWalletError::AccountedReorgUndoMemoryLimit {
                limit_bytes,
                required_bytes,
            }) if limit_bytes == tight_limit
                && required_bytes > tight_limit
                && required_bytes <= expected_peak_undo_bytes
        ));
        Ok(())
    }

    #[test]
    #[allow(
        clippy::too_many_lines,
        reason = "the regression constructs large-script outputs, persists them to READY, spends them under a tight logical-byte budget, and verifies clean refusal"
    )]
    fn displaced_large_scripts_enforce_transition_logical_byte_limit_before_undo_encoding()
    -> Result<(), Box<dyn std::error::Error>> {
        const SCRIPT_LEN: usize = 8 * 1024;
        const OUTPUT_COUNT: u32 = 4;
        const TIGHT_LOGICAL_LIMIT_BYTES: u64 = 30 * 1024;

        let temporary = TempDir::new()?;
        let published = publish_checkpointed_wallet(temporary.path())?;
        let settled_tip = published.initial_fence.visible_tip();
        let mut accumulator =
            checkpoint_accumulator(&published.activations, published.initial_fence)?;
        let script = vec![0x75_u8; SCRIPT_LEN];
        let coinbase_txid = TransactionId::from_bytes([0xd1; 32]);
        let block_101 = checkpointed_append_block(
            &mut accumulator,
            101,
            [0xa0; 32],
            [0xd1; 32],
            vec![coinbase_output_transaction(
                coinbase_txid,
                (0..OUTPUT_COUNT)
                    .map(|index| TransparentOutputFact::script(index, 100, script.clone()))
                    .collect(),
            )],
        )?;
        let (canonical_store, fence_101) = published.canonical_store.commit_live_append(
            CanonicalLiveAppend::new(
                published.initial_fence,
                block_101,
                Vec::new(),
                settled_tip,
                UnixTimestampMillis::new(1_750_000_500_101),
            ),
            &published.activations,
        )?;
        let mut secondary = open_checkpointed_secondary(temporary.path(), "canonical-secondary")?;
        let mut wallet = open_wallet_at_depth(temporary.path(), 4)?;
        apply_next_event_settling_at(&mut wallet, &secondary, settled_tip)?;

        let spend_tx = transparent_spend_transaction(
            TransactionId::from_bytes([0xd3; 32]),
            (0..OUTPUT_COUNT)
                .map(|input_index| {
                    TransparentInputFact::new(
                        input_index,
                        TransparentOutPoint::new(coinbase_txid, input_index),
                    )
                })
                .collect(),
            Vec::new(),
        );
        let block_102 = checkpointed_append_block(
            &mut accumulator,
            102,
            [0xd1; 32],
            [0xd2; 32],
            vec![coinbase_without_transparent_outputs([0xc2; 32]), spend_tx],
        )?;
        let (_canonical_store, _fence_102) = canonical_store.commit_live_append(
            CanonicalLiveAppend::new(
                fence_101,
                block_102,
                Vec::new(),
                settled_tip,
                UnixTimestampMillis::new(1_750_000_500_102),
            ),
            &published.activations,
        )?;
        secondary.try_catch_up()?;

        let event = next_retained_event(&secondary, &wallet)?;
        let source = WalletCanonicalSourceIdentity::from_ready_evidence(wallet.ready_evidence());
        let evidence_before = wallet.ready_evidence().clone();
        let rows_before = wallet_rows(&wallet)?;
        let tight_limit =
            NonZeroU64::new(TIGHT_LOGICAL_LIMIT_BYTES).ok_or("tight limit must be nonzero")?;

        let refused = wallet.apply_canonical_event_range(
            source,
            event,
            event.resulting_fence(),
            settled_tip,
            tight_limit,
            secondary.scan_canonical_replay_range(event.committed_range())?,
        );
        assert!(
            matches!(
                refused,
                Err(RocksDbWalletError::TransitionLogicalByteLimit {
                    limit_bytes,
                    required_bytes,
                }) if limit_bytes == TIGHT_LOGICAL_LIMIT_BYTES
                    && required_bytes > TIGHT_LOGICAL_LIMIT_BYTES
                    && required_bytes < 48 * 1024
            ),
            "{refused:?}"
        );
        assert_eq!(wallet.ready_evidence(), &evidence_before);
        assert_eq!(wallet_rows(&wallet)?, rows_before);

        wallet.apply_canonical_event_range(
            source,
            event,
            event.resulting_fence(),
            settled_tip,
            test_transition_logical_byte_limit(),
            secondary.scan_canonical_replay_range(event.committed_range())?,
        )?;
        assert_eq!(
            wallet.ready_evidence().source_position.tip,
            event.resulting_fence().visible_tip()
        );
        Ok(())
    }

    fn apply_seam_event(
        wallet: &mut RocksDbWalletStore,
        secondary: &RocksDbCanonicalSecondary,
        settled_tip: BlockId,
    ) -> Result<(), Box<dyn std::error::Error>> {
        let event = next_retained_event(secondary, wallet)?;
        let resulting_fence = event.resulting_fence();
        let rollback_range = match event.kind() {
            zinder_store::CanonicalEventKind::Reorged => Some(
                event
                    .reverted_range()
                    .ok_or("reorg event lacks a reverted canonical range")?,
            ),
            zinder_store::CanonicalEventKind::Committed => None,
        };
        let undo_suffix_check = if rollback_range.is_some() {
            zinder_wallet_projection::WalletUndoSuffixCheck::Full
        } else {
            zinder_wallet_projection::WalletUndoSuffixCheck::Incremental
        };
        let replay_rows = secondary
            .scan_canonical_replay_range(event.committed_range())?
            .map(|entry| entry.map_err(|source| RocksDbWalletError::CanonicalReplay { source }))
            .collect::<Vec<_>>();
        let mut seam_store = super::SeamWalletTransitionStore(wallet);
        zinder_wallet_projection::apply_wallet_transition(
            &mut seam_store,
            zinder_wallet_projection::WalletTransitionRequest {
                rollback_range,
                replay_range: event.committed_range(),
                replay_rows,
                expected_tip: resulting_fence.visible_tip(),
                expected_sequence_digest: resulting_fence.sequence_digest(),
                resulting_settled_tip: settled_tip,
                resulting_source_position: WalletProjectionSourcePosition::new(
                    resulting_fence.chain_epoch_id(),
                    resulting_fence.visible_tip(),
                    resulting_fence.chain_event_sequence(),
                ),
                undo_suffix_check,
                limits: zinder_wallet_projection::WalletTransitionPlanLimits::new(
                    test_transition_logical_byte_limit(),
                ),
            },
        )?;
        Ok(())
    }

    fn apply_both_and_assert_identical(
        rocksdb_wallet: &mut RocksDbWalletStore,
        seam_wallet: &mut RocksDbWalletStore,
        secondary: &mut RocksDbCanonicalSecondary,
        settled_tip: BlockId,
    ) -> Result<(), Box<dyn std::error::Error>> {
        secondary.try_catch_up()?;
        apply_next_event_settling_at(rocksdb_wallet, secondary, settled_tip)?;
        apply_seam_event(seam_wallet, secondary, settled_tip)?;
        assert_eq!(wallet_rows(seam_wallet)?, wallet_rows(rocksdb_wallet)?);
        assert_eq!(
            seam_wallet.ready_evidence(),
            rocksdb_wallet.ready_evidence()
        );
        Ok(())
    }

    struct SeamEquivalenceHarness {
        activations: NetworkUpgradeActivations,
        canonical_store: RocksDbCanonicalStore,
        secondary: RocksDbCanonicalSecondary,
        rocksdb_wallet: RocksDbWalletStore,
        seam_wallet: RocksDbWalletStore,
        checkpoint_tip: BlockId,
        fence: CanonicalEventFence,
        temporary: TempDir,
    }

    fn start_seam_equivalence_harness() -> Result<SeamEquivalenceHarness, Box<dyn std::error::Error>>
    {
        let temporary = TempDir::new()?;
        let published = publish_checkpointed_wallet(temporary.path())?;
        let checkpoint_tip = published.initial_fence.visible_tip();
        let initial_source = source_identity_from_fence(published.initial_fence);
        publish_empty_wallet_at(
            &temporary.path().join("wallet_rocksdb"),
            published.initial_fence,
            2,
        )?;
        publish_empty_wallet_at(
            &temporary.path().join("wallet_seam"),
            published.initial_fence,
            2,
        )?;
        let rocksdb_wallet = RocksDbWalletStore::open_ready(
            temporary.path().join("wallet_rocksdb"),
            Network::ZcashRegtest,
            initial_source,
            RocksDbResourceBudget::for_local_tests(),
        )?;
        let seam_wallet = RocksDbWalletStore::open_ready(
            temporary.path().join("wallet_seam"),
            Network::ZcashRegtest,
            initial_source,
            RocksDbResourceBudget::for_local_tests(),
        )?;
        let secondary = open_checkpointed_secondary(temporary.path(), "secondary")?;
        Ok(SeamEquivalenceHarness {
            activations: published.activations,
            canonical_store: published.canonical_store,
            secondary,
            rocksdb_wallet,
            seam_wallet,
            checkpoint_tip,
            fence: published.initial_fence,
            temporary,
        })
    }

    /// Verifies write-path equivalence across append, reorg, and settlement.
    ///
    /// Compares production `RocksDbWalletStore::apply_canonical_event_range`
    /// against the test-only `SeamWalletTransitionStore`
    /// (`apply_wallet_transition`).
    #[test]
    fn write_path_equivalence_matches_production_and_seam_across_append_reorg_and_settlement()
    -> Result<(), Box<dyn std::error::Error>> {
        let mut harness = start_seam_equivalence_harness()?;
        let mut accumulator_101 = checkpoint_accumulator(&harness.activations, harness.fence)?;
        let tx_101 = TransactionId::from_bytes([0x41; 32]);
        let block_101 = checkpointed_append_block(
            &mut accumulator_101,
            101,
            [0xa0; 32],
            [0xa1; 32],
            vec![coinbase_output_transaction(
                tx_101,
                vec![
                    TransparentOutputFact::script(0, 500, [0x76, 0x01]),
                    TransparentOutputFact::script(1, 700, [0x76, 0x02]),
                ],
            )],
        )?;
        (harness.canonical_store, harness.fence) = harness.canonical_store.commit_live_append(
            CanonicalLiveAppend::new(
                harness.fence,
                block_101,
                Vec::new(),
                harness.checkpoint_tip,
                UnixTimestampMillis::new(1_750_000_600_101),
            ),
            &harness.activations,
        )?;
        apply_both_and_assert_identical(
            &mut harness.rocksdb_wallet,
            &mut harness.seam_wallet,
            &mut harness.secondary,
            harness.checkpoint_tip,
        )?;

        append_and_reorg_block_102(harness, accumulator_101, tx_101)
    }

    fn append_and_reorg_block_102(
        mut harness: SeamEquivalenceHarness,
        accumulator_101: CommitmentTreeAccumulator,
        tx_101: TransactionId,
    ) -> Result<(), Box<dyn std::error::Error>> {
        let mut accumulator_102 = accumulator_101.clone();
        let block_102 = checkpointed_append_block(
            &mut accumulator_102,
            102,
            [0xa1; 32],
            [0xa2; 32],
            vec![
                coinbase_without_transparent_outputs([0xc2; 32]),
                transparent_spend_transaction(
                    TransactionId::from_bytes([0x42; 32]),
                    vec![TransparentInputFact::new(
                        0,
                        TransparentOutPoint::new(tx_101, 0),
                    )],
                    vec![TransparentOutputFact::script(0, 300, [0x76, 0x02])],
                ),
            ],
        )?;
        (harness.canonical_store, harness.fence) = harness.canonical_store.commit_live_append(
            CanonicalLiveAppend::new(
                harness.fence,
                block_102,
                Vec::new(),
                harness.checkpoint_tip,
                UnixTimestampMillis::new(1_750_000_600_102),
            ),
            &harness.activations,
        )?;
        apply_both_and_assert_identical(
            &mut harness.rocksdb_wallet,
            &mut harness.seam_wallet,
            &mut harness.secondary,
            harness.checkpoint_tip,
        )?;

        let mut accumulator_reorg = accumulator_101;
        let block_102_reorg = checkpointed_append_block(
            &mut accumulator_reorg,
            102,
            [0xa1; 32],
            [0xb2; 32],
            vec![
                coinbase_without_transparent_outputs([0xd2; 32]),
                transparent_spend_transaction(
                    TransactionId::from_bytes([0x43; 32]),
                    vec![TransparentInputFact::new(
                        0,
                        TransparentOutPoint::new(tx_101, 1),
                    )],
                    vec![TransparentOutputFact::script(0, 400, [0x76, 0x01])],
                ),
            ],
        )?;
        let tip_102_reorg = BlockId::new(BlockHeight::new(102), BlockHash::from_bytes([0xb2; 32]));
        (harness.canonical_store, harness.fence) =
            harness.canonical_store.commit_live_replacement(
                CanonicalLiveReplacement::new(
                    harness.fence,
                    vec![zinder_store::CanonicalReplacementBlock::new(
                        block_102_reorg,
                        Vec::new(),
                    )],
                    UnixTimestampMillis::new(1_750_000_600_103),
                ),
                &harness.activations,
            )?;
        apply_both_and_assert_identical(
            &mut harness.rocksdb_wallet,
            &mut harness.seam_wallet,
            &mut harness.secondary,
            harness.checkpoint_tip,
        )?;

        continue_seam_equivalence_settlement(harness, accumulator_reorg, tip_102_reorg)
    }

    fn continue_seam_equivalence_settlement(
        mut harness: SeamEquivalenceHarness,
        mut accumulator_reorg: CommitmentTreeAccumulator,
        tip_102_reorg: BlockId,
    ) -> Result<(), Box<dyn std::error::Error>> {
        let block_103 = checkpointed_append_block(
            &mut accumulator_reorg,
            103,
            [0xb2; 32],
            [0xb3; 32],
            vec![coinbase_without_transparent_outputs([0xd3; 32])],
        )?;
        let settled_101 = BlockId::new(BlockHeight::new(101), BlockHash::from_bytes([0xa1; 32]));
        (harness.canonical_store, harness.fence) = harness.canonical_store.commit_live_append(
            CanonicalLiveAppend::new(
                harness.fence,
                block_103,
                Vec::new(),
                settled_101,
                UnixTimestampMillis::new(1_750_000_600_104),
            ),
            &harness.activations,
        )?;
        apply_both_and_assert_identical(
            &mut harness.rocksdb_wallet,
            &mut harness.seam_wallet,
            &mut harness.secondary,
            settled_101,
        )?;

        let block_104 = checkpointed_append_block(
            &mut accumulator_reorg,
            104,
            [0xb3; 32],
            [0xb4; 32],
            vec![coinbase_without_transparent_outputs([0xd4; 32])],
        )?;
        let (_canonical, _fence_104) = harness.canonical_store.commit_live_append(
            CanonicalLiveAppend::new(
                harness.fence,
                block_104,
                Vec::new(),
                tip_102_reorg,
                UnixTimestampMillis::new(1_750_000_600_105),
            ),
            &harness.activations,
        )?;
        apply_both_and_assert_identical(
            &mut harness.rocksdb_wallet,
            &mut harness.seam_wallet,
            &mut harness.secondary,
            tip_102_reorg,
        )?;
        assert_eq!(
            harness
                .seam_wallet
                .ready_evidence()
                .row_counts
                .reorg_undo_count,
            2
        );
        assert_seam_wallet_matches_cold_build(
            &mut harness.secondary,
            &harness.seam_wallet,
            harness.temporary.path(),
        )
    }

    fn assert_seam_wallet_matches_cold_build(
        secondary: &mut RocksDbCanonicalSecondary,
        seam_wallet: &RocksDbWalletStore,
        temp_root: &Path,
    ) -> Result<(), Box<dyn std::error::Error>> {
        secondary.try_catch_up()?;
        let cold = build_wallet_from_canonical(
            secondary,
            temp_root.join("wallet_cold"),
            RocksDbWalletBuildOptions {
                supported_reorg_depth: 2,
                ..RocksDbWalletBuildOptions::for_local_tests()
            },
        )?;
        assert_eq!(wallet_rows(&cold.store)?, wallet_rows(seam_wallet)?);
        assert_eq!(
            cold.store.ready_evidence().projection_digest,
            seam_wallet.ready_evidence().projection_digest
        );
        assert_eq!(
            cold.store.ready_evidence().projection_accumulator,
            seam_wallet.ready_evidence().projection_accumulator
        );
        assert_eq!(
            cold.store.ready_evidence().row_counts,
            seam_wallet.ready_evidence().row_counts
        );
        assert_eq!(
            cold.store.ready_evidence().utxo_summary,
            seam_wallet.ready_evidence().utxo_summary
        );
        Ok(())
    }

    #[test]
    #[expect(
        clippy::too_many_lines,
        reason = "end-to-end retained wallet snapshot test covers append retention, deeper-fork reorg invalidation, and owner shutdown"
    )]
    fn wallet_primary_share_retains_pre_append_snapshot_and_clears_on_deeper_reorg()
    -> Result<(), Box<dyn std::error::Error>> {
        let mut harness = start_seam_equivalence_harness()?;
        let share = harness
            .rocksdb_wallet
            .enable_primary_publication_with_retention(
                std::time::Duration::from_secs(30),
                std::time::Duration::from_secs(60),
                16,
            )?;
        let epoch_0 = share.current_epoch();
        let snap_0 = share.snapshot_at(epoch_0).ok_or("epoch_0 must resolve")?;

        let lock_hash_1 = zinder_core::TransparentLockHash::of_script_pub_key(&[0x76, 0x01]);
        let lock_hash_2 = zinder_core::TransparentLockHash::of_script_pub_key(&[0x76, 0x02]);
        assert_eq!(snap_0.address_balance(lock_hash_1)?, 0);
        assert_eq!(snap_0.address_balance(lock_hash_2)?, 0);

        let mut accumulator_101 = checkpoint_accumulator(&harness.activations, harness.fence)?;
        let tx_101 = TransactionId::from_bytes([0x41; 32]);
        let block_101 = checkpointed_append_block(
            &mut accumulator_101,
            101,
            [0xa0; 32],
            [0xa1; 32],
            vec![coinbase_output_transaction(
                tx_101,
                vec![
                    TransparentOutputFact::script(0, 500, [0x76, 0x01]),
                    TransparentOutputFact::script(1, 700, [0x76, 0x02]),
                ],
            )],
        )?;
        (harness.canonical_store, harness.fence) = harness.canonical_store.commit_live_append(
            CanonicalLiveAppend::new(
                harness.fence,
                block_101,
                Vec::new(),
                harness.checkpoint_tip,
                UnixTimestampMillis::new(1_750_000_600_101),
            ),
            &harness.activations,
        )?;
        apply_both_and_assert_identical(
            &mut harness.rocksdb_wallet,
            &mut harness.seam_wallet,
            &mut harness.secondary,
            harness.checkpoint_tip,
        )?;

        assert_eq!(share.active_retained_snapshots(), 1);
        assert_eq!(snap_0.address_balance(lock_hash_1)?, 0);
        assert_eq!(
            snap_0.find_unspent_output(TransparentOutPoint::new(tx_101, 0))?,
            None
        );
        assert_eq!(share.current_snapshot().address_balance(lock_hash_1)?, 500);
        assert_eq!(share.current_snapshot().address_balance(lock_hash_2)?, 700);
        assert!(
            share
                .current_snapshot()
                .find_unspent_output(TransparentOutPoint::new(tx_101, 0))?
                .is_some()
        );

        // Append block 102 advancing settled_tip to 101 so the 2-block reorg
        // suffix (102' + 103') fits within supported_reorg_depth = 2 while
        // ending at a strictly higher tip height than block 102.
        let tip_101 = BlockId::new(BlockHeight::new(101), BlockHash::from_bytes([0xa1; 32]));
        let mut accumulator_102 = accumulator_101.clone();
        let block_102 = checkpointed_append_block(
            &mut accumulator_102,
            102,
            [0xa1; 32],
            [0xa2; 32],
            vec![coinbase_without_transparent_outputs([0xc2; 32])],
        )?;
        (harness.canonical_store, harness.fence) = harness.canonical_store.commit_live_append(
            CanonicalLiveAppend::new(
                harness.fence,
                block_102,
                Vec::new(),
                tip_101,
                UnixTimestampMillis::new(1_750_000_600_102),
            ),
            &harness.activations,
        )?;
        apply_both_and_assert_identical(
            &mut harness.rocksdb_wallet,
            &mut harness.seam_wallet,
            &mut harness.secondary,
            tip_101,
        )?;
        assert_eq!(share.active_retained_snapshots(), 2);

        let mut accumulator_reorg = accumulator_101;
        let block_102_reorg = checkpointed_append_block(
            &mut accumulator_reorg,
            102,
            [0xa1; 32],
            [0xb2; 32],
            vec![coinbase_without_transparent_outputs([0xd2; 32])],
        )?;
        let block_103_reorg = checkpointed_append_block(
            &mut accumulator_reorg,
            103,
            [0xb2; 32],
            [0xb3; 32],
            vec![coinbase_without_transparent_outputs([0xd3; 32])],
        )?;
        (harness.canonical_store, harness.fence) =
            harness.canonical_store.commit_live_replacement(
                CanonicalLiveReplacement::new(
                    harness.fence,
                    vec![
                        zinder_store::CanonicalReplacementBlock::new(block_102_reorg, Vec::new()),
                        zinder_store::CanonicalReplacementBlock::new(block_103_reorg, Vec::new()),
                    ],
                    UnixTimestampMillis::new(1_750_000_600_103),
                ),
                &harness.activations,
            )?;
        apply_both_and_assert_identical(
            &mut harness.rocksdb_wallet,
            &mut harness.seam_wallet,
            &mut harness.secondary,
            tip_101,
        )?;

        assert_eq!(share.active_retained_snapshots(), 0);
        let Err(err) = snap_0.address_balance(lock_hash_1) else {
            return Err("reorg must invalidate retained wallet snapshot".into());
        };
        assert!(matches!(err, RocksDbWalletError::ReaderInvalidated { .. }));
        drop(snap_0);
        drop(share);
        drop(harness);
        Ok(())
    }

    #[test]
    fn wallet_primary_share_expires_retained_snapshot_and_reports_mid_scan_expiry()
    -> Result<(), Box<dyn std::error::Error>> {
        let mut harness = start_seam_equivalence_harness()?;
        let share = harness
            .rocksdb_wallet
            .enable_primary_publication_with_retention(
                std::time::Duration::from_nanos(1),
                std::time::Duration::from_millis(20),
                16,
            )?;
        let lock_hash_1 = zinder_core::TransparentLockHash::of_script_pub_key(&[0x76, 0x01]);
        let page_size = std::num::NonZeroU16::new(8).ok_or("nonzero")?;
        let current = share.current_snapshot();

        let Err(utxo_err) = current.address_unspent_outputs_page(lock_hash_1, None, page_size)
        else {
            return Err("zero-lifetime snapshot must expire".into());
        };
        assert!(matches!(
            utxo_err,
            RocksDbWalletError::SnapshotExpired { .. }
        ));
        let Err(tx_err) = current.address_transaction_history_page(lock_hash_1, None, page_size)
        else {
            return Err("zero-lifetime snapshot must expire".into());
        };
        assert!(matches!(tx_err, RocksDbWalletError::SnapshotExpired { .. }));
        let Err(bal_err) = current.address_balances(&[lock_hash_1]) else {
            return Err("zero-lifetime snapshot must expire".into());
        };
        assert!(matches!(
            bal_err,
            RocksDbWalletError::SnapshotExpired { .. }
        ));

        let epoch_0 = share.current_epoch();
        let snap_0 = share.snapshot_at(epoch_0).ok_or("epoch_0 must resolve")?;
        let mut accumulator_101 = checkpoint_accumulator(&harness.activations, harness.fence)?;
        let tx_101 = TransactionId::from_bytes([0x41; 32]);
        let block_101 = checkpointed_append_block(
            &mut accumulator_101,
            101,
            [0xa0; 32],
            [0xa1; 32],
            vec![coinbase_output_transaction(
                tx_101,
                vec![TransparentOutputFact::script(0, 500, [0x76, 0x01])],
            )],
        )?;
        (harness.canonical_store, harness.fence) = harness.canonical_store.commit_live_append(
            CanonicalLiveAppend::new(
                harness.fence,
                block_101,
                Vec::new(),
                harness.checkpoint_tip,
                UnixTimestampMillis::new(1_750_000_600_101),
            ),
            &harness.activations,
        )?;
        apply_both_and_assert_identical(
            &mut harness.rocksdb_wallet,
            &mut harness.seam_wallet,
            &mut harness.secondary,
            harness.checkpoint_tip,
        )?;

        std::thread::sleep(std::time::Duration::from_millis(45));
        assert_eq!(share.active_retained_snapshots(), 0);
        let Err(ttl_err) = snap_0.address_balance(lock_hash_1) else {
            return Err("expired retained wallet snapshot must fail closed".into());
        };
        assert!(matches!(
            ttl_err,
            RocksDbWalletError::ReaderInvalidated { .. }
        ));
        Ok(())
    }

    #[test]
    fn retained_wallet_read_does_not_stall_concurrent_append()
    -> Result<(), Box<dyn std::error::Error>> {
        let mut harness = start_seam_equivalence_harness()?;
        let share = harness
            .rocksdb_wallet
            .enable_primary_publication(std::time::Duration::from_secs(30))?;
        let snap_0 = share.current_snapshot();
        let entered = std::sync::Arc::new(std::sync::Barrier::new(2));
        let release = std::sync::Arc::new(std::sync::Barrier::new(2));
        let mut acc = checkpoint_accumulator(&harness.activations, harness.fence)?;
        let mut parent = [0xa0; 32];
        let mut slow_handle = None;
        for (n, h) in [(101_u32, 0xa1_u8), (102, 0xa2)] {
            let block = checkpointed_append_block(
                &mut acc,
                n,
                parent,
                [h; 32],
                vec![coinbase_without_transparent_outputs([h + 0x20; 32])],
            )?;
            parent = [h; 32];
            (harness.canonical_store, harness.fence) = harness.canonical_store.commit_live_append(
                CanonicalLiveAppend::new(
                    harness.fence,
                    block,
                    Vec::new(),
                    harness.checkpoint_tip,
                    UnixTimestampMillis::new(1_750_000_600_000 + u64::from(n)),
                ),
                &harness.activations,
            )?;
            let started = std::time::Instant::now();
            apply_both_and_assert_identical(
                &mut harness.rocksdb_wallet,
                &mut harness.seam_wallet,
                &mut harness.secondary,
                harness.checkpoint_tip,
            )?;
            if n == 102 {
                assert!(
                    started.elapsed() < std::time::Duration::from_millis(800),
                    "append 102 must not stall behind slow retained read (took {:?})",
                    started.elapsed()
                );
            }
            if n == 101 {
                let snap = snap_0.clone();
                let entered_w = std::sync::Arc::clone(&entered);
                let release_w = std::sync::Arc::clone(&release);
                slow_handle = Some(std::thread::spawn(move || {
                    snap.with_bounded_snapshot(move |_, _| {
                        entered_w.wait();
                        release_w.wait();
                        Ok(())
                    })
                }));
                entered.wait();
            }
        }
        release.wait();
        let outcome = slow_handle
            .ok_or("slow handle")?
            .join()
            .map_err(|_| "slow thread panicked")?;
        assert!(
            outcome.is_ok(),
            "slow retained read should complete cleanly"
        );
        Ok(())
    }

    #[test]
    fn wallet_overlapping_read_still_records_superseded_deadline_and_releases_snapshots()
    -> Result<(), Box<dyn std::error::Error>> {
        let mut harness = start_seam_equivalence_harness()?;
        let share = harness
            .rocksdb_wallet
            .enable_primary_publication_with_retention(
                std::time::Duration::from_secs(30),
                std::time::Duration::from_millis(120),
                16,
            )?;
        let snap_0 = share.current_snapshot();
        let entered = std::sync::Arc::new(std::sync::Barrier::new(2));
        let release = std::sync::Arc::new(std::sync::Barrier::new(2));
        let mut acc = checkpoint_accumulator(&harness.activations, harness.fence)?;
        let mut parent = [0xa0; 32];
        let mut settled_tip = harness.checkpoint_tip;
        let mut worker_handle = None;
        for (idx, h) in (101_u32..=104).enumerate() {
            let tag = u8::try_from(0xa1 + idx)?;
            let block = checkpointed_append_block(
                &mut acc,
                h,
                parent,
                [tag; 32],
                vec![coinbase_without_transparent_outputs([tag + 0x20; 32])],
            )?;
            if idx > 0 {
                settled_tip = BlockId::new(BlockHeight::new(h - 1), BlockHash::from_bytes(parent));
            }
            parent = [tag; 32];
            (harness.canonical_store, harness.fence) = harness.canonical_store.commit_live_append(
                CanonicalLiveAppend::new(
                    harness.fence,
                    block,
                    Vec::new(),
                    settled_tip,
                    UnixTimestampMillis::new(1_750_000_600_000 + u64::from(h)),
                ),
                &harness.activations,
            )?;
            apply_both_and_assert_identical(
                &mut harness.rocksdb_wallet,
                &mut harness.seam_wallet,
                &mut harness.secondary,
                settled_tip,
            )?;
            if idx == 0 {
                let entered_w = std::sync::Arc::clone(&entered);
                let release_w = std::sync::Arc::clone(&release);
                let snap = snap_0.clone();
                worker_handle = Some(std::thread::spawn(move || {
                    snap.with_bounded_snapshot(move |_, _| {
                        entered_w.wait();
                        release_w.wait();
                        Ok(())
                    })
                }));
                entered.wait();
            }
        }
        // Release overlapping read while MarkSuperseded already ran on outer ring slots.
        release.wait();
        let _ = worker_handle
            .ok_or("worker handle")?
            .join()
            .map_err(|_| "worker panicked")?;
        std::thread::sleep(std::time::Duration::from_millis(200));
        assert_eq!(share.active_retained_snapshots(), 0);
        Ok(())
    }

    #[test]
    fn wallet_abandoned_write_releases_uncommitted_capture_and_rejects_foreign_epoch()
    -> Result<(), Box<dyn std::error::Error>> {
        let mut harness = start_seam_equivalence_harness()?;
        let share = harness
            .rocksdb_wallet
            .enable_primary_publication_with_retention(
                std::time::Duration::from_secs(30),
                std::time::Duration::from_secs(60),
                16,
            )?;
        let mut other = start_seam_equivalence_harness()?;
        let other_share = other
            .rocksdb_wallet
            .enable_primary_publication_with_retention(
                std::time::Duration::from_secs(30),
                std::time::Duration::from_secs(60),
                16,
            )?;
        assert!(share.snapshot_at(other_share.current_epoch()).is_none());
        assert!(
            harness
                .rocksdb_wallet
                .enable_primary_publication_with_retention(
                    std::time::Duration::from_secs(5),
                    std::time::Duration::from_secs(60),
                    16,
                )
                .is_err()
        );

        let publication = harness
            .rocksdb_wallet
            .primary_publication()
            .ok_or("wallet primary publication enabled")?
            .clone();
        let guard = publication.begin_epoch_write_with_retention(true)?;
        // While the write guard is active (odd epoch_gen), reads fail closed immediately.
        let lock_hash = zinder_core::TransparentLockHash::of_script_pub_key(&[0x76, 0x01]);
        assert!(matches!(
            share.current_snapshot().address_balance(lock_hash),
            Err(RocksDbWalletError::ReaderInvalidated { .. })
        ));
        // Dropping the unfinished guard poisons and drops the uncommitted capture.
        drop(guard);
        assert!(publication.is_poisoned());
        assert_eq!(share.active_retained_snapshots(), 0);
        Ok(())
    }

    #[test]
    #[expect(
        clippy::too_many_lines,
        reason = "verifies both unmarked capture rejection and 64-slot queue saturation with barrier-held workers"
    )]
    fn wallet_unmarked_capture_and_queue_saturation_fail_closed()
    -> Result<(), Box<dyn std::error::Error>> {
        let mut harness = start_seam_equivalence_harness()?;
        let share = harness
            .rocksdb_wallet
            .enable_primary_publication(std::time::Duration::from_secs(30))?;
        let publication = harness
            .rocksdb_wallet
            .primary_publication()
            .ok_or("publication")?
            .clone();

        // Unmarked capture (superseded_at == None) must refuse WithSnapshot.
        publication.test_capture_without_supersede(42)?;
        assert!(matches!(
            publication.test_with_snapshot_cmd(42),
            Err(RocksDbWalletError::ReaderInvalidated { .. })
        ));

        // Supersede epoch 0 so we can saturate all 4 workers + 64 queued jobs.
        let snap_0 = share.current_snapshot();
        let mut acc = checkpoint_accumulator(&harness.activations, harness.fence)?;
        let block = checkpointed_append_block(
            &mut acc,
            101,
            [0xa0; 32],
            [0xa1; 32],
            vec![coinbase_without_transparent_outputs([0xc1; 32])],
        )?;
        (harness.canonical_store, harness.fence) = harness.canonical_store.commit_live_append(
            CanonicalLiveAppend::new(
                harness.fence,
                block,
                Vec::new(),
                harness.checkpoint_tip,
                UnixTimestampMillis::new(1_750_000_600_101),
            ),
            &harness.activations,
        )?;
        apply_both_and_assert_identical(
            &mut harness.rocksdb_wallet,
            &mut harness.seam_wallet,
            &mut harness.secondary,
            harness.checkpoint_tip,
        )?;

        let workers_entered = std::sync::Arc::new(std::sync::Barrier::new(5));
        let release_workers = std::sync::Arc::new(std::sync::Barrier::new(5));
        let mut handles = Vec::new();
        for _ in 0..4 {
            let snap = snap_0.clone();
            let entered = std::sync::Arc::clone(&workers_entered);
            let release = std::sync::Arc::clone(&release_workers);
            handles.push(std::thread::spawn(move || {
                snap.with_bounded_snapshot(move |_, _| {
                    entered.wait();
                    release.wait();
                    Ok(())
                })
            }));
        }
        workers_entered.wait();

        // Fill the 64-slot queue + overflow while all 4 workers are blocked at the barrier.
        let rejected = std::sync::Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let mut queued = Vec::with_capacity(68);
        for _ in 0..68 {
            let snap = snap_0.clone();
            let rejected = std::sync::Arc::clone(&rejected);
            queued.push(std::thread::spawn(move || {
                let res = snap.with_bounded_snapshot(|_, _| Ok(()));
                if matches!(res, Err(RocksDbWalletError::ReaderInvalidated { .. })) {
                    rejected.fetch_add(1, std::sync::atomic::Ordering::AcqRel);
                }
            }));
        }
        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(5);
        while rejected.load(std::sync::atomic::Ordering::Acquire) == 0
            && std::time::Instant::now() < deadline
        {
            std::thread::sleep(std::time::Duration::from_millis(5));
        }
        let saw_saturated = rejected.load(std::sync::atomic::Ordering::Acquire) > 0;
        release_workers.wait();
        for h in handles {
            let _ = h.join().map_err(|_| "worker panicked")?;
        }
        for h in queued {
            h.join().map_err(|_| "queued job panicked")?;
        }
        assert!(
            saw_saturated,
            "queue saturation must return ReaderInvalidated"
        );
        Ok(())
    }

    #[test]
    fn wallet_retained_worker_panic_recovers_and_owner_shuts_down_cleanly()
    -> Result<(), Box<dyn std::error::Error>> {
        let mut harness = start_seam_equivalence_harness()?;
        let share = harness
            .rocksdb_wallet
            .enable_primary_publication(std::time::Duration::from_secs(30))?;
        let snap_0 = share.current_snapshot();
        let mut acc = checkpoint_accumulator(&harness.activations, harness.fence)?;
        let block = checkpointed_append_block(
            &mut acc,
            101,
            [0xa0; 32],
            [0xa1; 32],
            vec![coinbase_without_transparent_outputs([0xc1; 32])],
        )?;
        (harness.canonical_store, harness.fence) = harness.canonical_store.commit_live_append(
            CanonicalLiveAppend::new(
                harness.fence,
                block,
                Vec::new(),
                harness.checkpoint_tip,
                UnixTimestampMillis::new(1_750_000_600_101),
            ),
            &harness.activations,
        )?;
        apply_both_and_assert_identical(
            &mut harness.rocksdb_wallet,
            &mut harness.seam_wallet,
            &mut harness.secondary,
            harness.checkpoint_tip,
        )?;
        let err = snap_0.with_bounded_snapshot::<()>(|_, _| {
            #[expect(clippy::panic, reason = "intentionally verifies worker panic recovery")]
            {
                panic!("synthetic retained worker panic");
            }
        });
        assert!(matches!(
            err,
            Err(RocksDbWalletError::ReaderInvalidated { .. })
        ));
        let lock_hash = zinder_core::TransparentLockHash::of_script_pub_key(&[0x76, 0x01]);
        assert_eq!(snap_0.address_balance(lock_hash)?, 0);
        drop(snap_0);
        drop(share);
        drop(harness);
        Ok(())
    }

    #[test]
    fn build_wallet_from_canonical_primary_survives_append_and_tip_reorg()
    -> Result<(), Box<dyn std::error::Error>> {
        let mut harness = start_seam_equivalence_harness()?;
        let share = harness
            .canonical_store
            .enable_primary_publication_with_retention(
                std::time::Duration::from_secs(30),
                std::time::Duration::from_millis(100),
                64,
            )?;
        // Advance past retention window with an append before building.
        let mut acc = checkpoint_accumulator(&harness.activations, harness.fence)?;
        let mut acc_reorg = acc.clone();
        let block_101 = checkpointed_append_block(
            &mut acc,
            101,
            [0xa0; 32],
            [0xa1; 32],
            vec![coinbase_without_transparent_outputs([0xc1; 32])],
        )?;
        (harness.canonical_store, harness.fence) = harness.canonical_store.commit_live_append(
            CanonicalLiveAppend::new(
                harness.fence,
                block_101,
                Vec::new(),
                harness.checkpoint_tip,
                UnixTimestampMillis::new(1_750_000_600_101),
            ),
            &harness.activations,
        )?;
        std::thread::sleep(std::time::Duration::from_millis(150));

        // Now perform a tip reorg above settled_tip before calling primary build.
        let block_101_reorg = checkpointed_append_block(
            &mut acc_reorg,
            101,
            [0xa0; 32],
            [0xb1; 32],
            vec![coinbase_without_transparent_outputs([0xd1; 32])],
        )?;
        (harness.canonical_store, harness.fence) =
            harness.canonical_store.commit_live_replacement(
                CanonicalLiveReplacement::new(
                    harness.fence,
                    vec![zinder_store::CanonicalReplacementBlock::new(
                        block_101_reorg,
                        Vec::new(),
                    )],
                    UnixTimestampMillis::new(1_750_000_600_102),
                ),
                &harness.activations,
            )?;
        let dir = TempDir::new()?;
        let outcome = crate::build_wallet_from_canonical_primary(
            &share,
            dir.path().join("wallet-primary-reorg"),
            crate::RocksDbWalletBuildOptions::for_local_tests(),
            || false,
        )?;
        assert_eq!(
            outcome.store.ready_evidence().source_position.tip.hash,
            BlockHash::from_bytes([0xb1; 32])
        );
        Ok(())
    }

    #[test]
    fn a_primary_share_build_at_a_mounted_wallet_path_stages_nothing()
    -> Result<(), Box<dyn std::error::Error>> {
        let mut harness = start_seam_equivalence_harness()?;
        let share = harness
            .canonical_store
            .enable_primary_publication_with_retention(
                std::time::Duration::from_secs(30),
                std::time::Duration::from_millis(100),
                64,
            )?;
        let ready = share.current_snapshot().ready_evidence();
        let source = crate::build::PrimaryShareReplaySource {
            share: &share,
            checkpoint: ready.sequence_checkpoint,
            ready,
        };
        let sandbox = TempDir::new()?;
        let root = std::fs::canonicalize(sandbox.path())?;
        let wallet_path = root.join("wallet");
        std::fs::create_dir(&wallet_path)?;
        let entries_before = entry_names(&root)?;

        assert!(matches!(
            crate::build::prepare_settled_build(
                &source,
                &wallet_path,
                RocksDbWalletBuildOptions::for_local_tests(),
                &|| false,
                &SimulatedMount::Separate(wallet_path.clone()),
            ),
            Err(RocksDbWalletError::WalletPathIsMountPoint { .. })
        ));
        assert_eq!(entry_names(&root)?, entries_before);
        assert!(entry_names(&wallet_path)?.is_empty());
        Ok(())
    }

    #[test]
    fn build_wallet_from_canonical_primary_survives_mid_build_append_and_reorg()
    -> Result<(), Box<dyn std::error::Error>> {
        let mut harness = start_seam_equivalence_harness()?;
        let share = harness
            .canonical_store
            .enable_primary_publication_with_retention(
                std::time::Duration::from_secs(30),
                std::time::Duration::from_millis(100),
                64,
            )?;
        let initial_ready = share.current_snapshot().ready_evidence();
        let initial = crate::build::PrimaryShareReplaySource {
            share: &share,
            checkpoint: initial_ready.sequence_checkpoint,
            ready: initial_ready,
        };
        let dir = TempDir::new()?;
        let build = crate::build::prepare_settled_build(
            &initial,
            &dir.path().join("wallet-mid-build"),
            crate::RocksDbWalletBuildOptions::for_local_tests(),
            &|| false,
            &SystemMounts,
        )?;

        // Mid-build append followed by sleeping past the 100ms retention window.
        let mut acc = checkpoint_accumulator(&harness.activations, harness.fence)?;
        let mut acc_reorg = acc.clone();
        let block_101 = checkpointed_append_block(
            &mut acc,
            101,
            [0xa0; 32],
            [0xa1; 32],
            vec![coinbase_without_transparent_outputs([0xc1; 32])],
        )?;
        (harness.canonical_store, harness.fence) = harness.canonical_store.commit_live_append(
            CanonicalLiveAppend::new(
                harness.fence,
                block_101,
                Vec::new(),
                harness.checkpoint_tip,
                UnixTimestampMillis::new(1_750_000_600_101),
            ),
            &harness.activations,
        )?;
        std::thread::sleep(std::time::Duration::from_millis(150));

        // Mid-build tip reorg above settled_tip (replaces block 101).
        let block_101_reorg = checkpointed_append_block(
            &mut acc_reorg,
            101,
            [0xa0; 32],
            [0xb1; 32],
            vec![coinbase_without_transparent_outputs([0xd1; 32])],
        )?;
        (harness.canonical_store, harness.fence) =
            harness.canonical_store.commit_live_replacement(
                CanonicalLiveReplacement::new(
                    harness.fence,
                    vec![zinder_store::CanonicalReplacementBlock::new(
                        block_101_reorg,
                        Vec::new(),
                    )],
                    UnixTimestampMillis::new(1_750_000_600_102),
                ),
                &harness.activations,
            )?;

        let refreshed_snap = crate::projection_load::verify_primary_settled_checkpoint_with_retry(
            &share,
            build.checkpoint,
        )?;
        let refreshed = crate::build::PrimaryShareReplaySource {
            share: &share,
            checkpoint: build.checkpoint,
            ready: refreshed_snap.ready_evidence(),
        };
        let outcome = build.publish(&refreshed, &|| false)?;
        assert_eq!(
            outcome.store.ready_evidence().source_position.tip.hash,
            BlockHash::from_bytes([0xb1; 32])
        );
        Ok(())
    }

    #[test]
    fn wallet_abandoned_write_guard_poisons_reads_and_subsequent_writes()
    -> Result<(), Box<dyn std::error::Error>> {
        let mut harness = start_seam_equivalence_harness()?;
        let share = harness
            .rocksdb_wallet
            .enable_primary_publication(std::time::Duration::from_secs(30))?;
        let publication = harness
            .rocksdb_wallet
            .primary_publication()
            .ok_or("wallet primary publication enabled")?
            .clone();
        let guard = publication.begin_epoch_write_with_retention(true)?;
        drop(guard);
        assert!(publication.is_poisoned());
        let lock_hash = zinder_core::TransparentLockHash::of_script_pub_key(&[0x76, 0x01]);
        assert!(matches!(
            share.current_snapshot().address_balance(lock_hash),
            Err(RocksDbWalletError::ReaderInvalidated { .. })
        ));
        assert!(matches!(
            publication.begin_epoch_write_with_retention(true),
            Err(RocksDbWalletError::ReaderInvalidated { .. })
        ));
        assert!(matches!(
            publication.begin_epoch_write_with_retention(false),
            Err(RocksDbWalletError::ReaderInvalidated { .. })
        ));
        Ok(())
    }

    #[test]
    #[expect(
        clippy::too_many_lines,
        reason = "covers both replacement-clock TTL and 16-entry ring overflow eviction"
    )]
    fn wallet_replacement_clock_and_ring_overflow_eviction()
    -> Result<(), Box<dyn std::error::Error>> {
        let mut harness = start_seam_equivalence_harness()?;
        let share = harness
            .rocksdb_wallet
            .enable_primary_publication_with_retention(
                std::time::Duration::from_secs(30),
                std::time::Duration::from_millis(250),
                16,
            )?;
        let lock_hash = zinder_core::TransparentLockHash::of_script_pub_key(&[0x76, 0x01]);
        let snap_0 = share.current_snapshot();
        // Current epoch stays alive past epoch_retention.
        std::thread::sleep(std::time::Duration::from_millis(300));
        assert_eq!(snap_0.address_balance(lock_hash)?, 0);

        // Append starts replacement clock.
        let mut acc = checkpoint_accumulator(&harness.activations, harness.fence)?;
        let block = checkpointed_append_block(
            &mut acc,
            101,
            [0xa0; 32],
            [0xa1; 32],
            vec![coinbase_without_transparent_outputs([0xc1; 32])],
        )?;
        (harness.canonical_store, harness.fence) = harness.canonical_store.commit_live_append(
            CanonicalLiveAppend::new(
                harness.fence,
                block,
                Vec::new(),
                harness.checkpoint_tip,
                UnixTimestampMillis::new(1_750_000_600_101),
            ),
            &harness.activations,
        )?;
        apply_both_and_assert_identical(
            &mut harness.rocksdb_wallet,
            &mut harness.seam_wallet,
            &mut harness.secondary,
            harness.checkpoint_tip,
        )?;
        assert_eq!(snap_0.address_balance(lock_hash)?, 0);
        std::thread::sleep(std::time::Duration::from_millis(300));
        assert!(matches!(
            snap_0.address_balance(lock_hash),
            Err(RocksDbWalletError::ReaderInvalidated { .. })
        ));

        // Ring overflow eviction (16 retained epochs -> 17 appends evict oldest).
        let mut ring_harness = start_seam_equivalence_harness()?;
        let ring_share = ring_harness
            .rocksdb_wallet
            .enable_primary_publication_with_retention(
                std::time::Duration::from_secs(30),
                std::time::Duration::from_secs(60),
                16,
            )?;
        let oldest = ring_share.current_snapshot();
        let mut ring_acc = checkpoint_accumulator(&ring_harness.activations, ring_harness.fence)?;
        let mut parent = [0xa0; 32];
        let mut settled_tip = ring_harness.checkpoint_tip;
        for i in 0_u32..17 {
            let n = 101 + i;
            let tag = u8::try_from(0xa1 + i)?;
            let block_hash = [tag; 32];
            let block = checkpointed_append_block(
                &mut ring_acc,
                n,
                parent,
                block_hash,
                vec![coinbase_without_transparent_outputs(
                    [tag.wrapping_add(0x20); 32],
                )],
            )?;
            if i > 0 {
                settled_tip = BlockId::new(BlockHeight::new(n - 1), BlockHash::from_bytes(parent));
            }
            parent = block_hash;
            (ring_harness.canonical_store, ring_harness.fence) =
                ring_harness.canonical_store.commit_live_append(
                    CanonicalLiveAppend::new(
                        ring_harness.fence,
                        block,
                        Vec::new(),
                        settled_tip,
                        UnixTimestampMillis::new(1_750_000_600_100 + u64::from(n)),
                    ),
                    &ring_harness.activations,
                )?;
            apply_both_and_assert_identical(
                &mut ring_harness.rocksdb_wallet,
                &mut ring_harness.seam_wallet,
                &mut ring_harness.secondary,
                settled_tip,
            )?;
        }
        assert!(ring_share.active_retained_snapshots() <= 16);
        assert!(matches!(
            oldest.address_balance(lock_hash),
            Err(RocksDbWalletError::ReaderInvalidated { .. })
        ));
        Ok(())
    }

    #[test]
    fn build_wallet_from_canonical_primary_matches_secondary()
    -> Result<(), Box<dyn std::error::Error>> {
        let mut harness = start_seam_equivalence_harness()?;
        let share = harness
            .canonical_store
            .enable_primary_publication(std::time::Duration::from_secs(30))?;
        let dir = TempDir::new()?;
        let options = crate::RocksDbWalletBuildOptions::for_local_tests();
        let from_primary = crate::build_wallet_from_canonical_primary(
            &share,
            dir.path().join("wallet-primary"),
            options,
            || false,
        )?;
        let from_secondary = crate::build_wallet_from_canonical_secondary(
            &mut harness.secondary,
            dir.path().join("wallet-secondary"),
            options,
            || false,
        )?;
        assert_eq!(
            from_primary.store.ready_evidence().projection_digest,
            from_secondary.store.ready_evidence().projection_digest
        );
        assert_eq!(
            from_primary.store.ready_evidence().source_sequence_digest,
            from_secondary.store.ready_evidence().source_sequence_digest
        );
        assert_eq!(
            from_primary.store.ready_evidence().row_counts,
            from_secondary.store.ready_evidence().row_counts
        );
        assert_eq!(
            from_primary.store.ready_evidence().utxo_summary,
            from_secondary.store.ready_evidence().utxo_summary
        );
        Ok(())
    }
}
