//! UTC-day rollups for consumers that keep one contribution per canonical block.
//!
//! A rollup consumer owns four column families:
//!
//! - contributions keyed `signed_time(8) ‖ height(4) ‖ block_hash(32)`, so
//!   equal and non-monotonic block times stay distinct;
//! - a height index from each four-byte ascending height to its 44-byte
//!   contribution key, which makes rewinds deterministic;
//! - one aggregate per UTC day keyed by the signed time of its midnight;
//! - backfill and seeded-live-tail coverage rows (see [`super::coverage_codec`]).
//!
//! A half-open `[start, end)` read uses stored day aggregates only for whole
//! UTC days and sums block contributions for a clipped first or last day, so a
//! block exactly at `end` is excluded. Batch-local state lives in ordered maps,
//! so the rows one batch writes never depend on hash iteration order and a
//! reorg followed by its reversal restores identical bytes.

use std::collections::BTreeMap;

use zinder_core::wire::{
    HEIGHT_KEY_LEN, decode_height_key_ascending, decode_internal_block_hash,
    encode_height_key_ascending, encode_internal_block_hash,
};
use zinder_core::{BlockHash, BlockHeight};

use super::coverage_codec::{
    BatchEdge, CoverageFault, TIMED_TAIL_LEN, TimedBackfillCoverage, TimedCoverageSpec,
    TimedTailCoverage, advance_timed_tail, join_timed_tail, validate_tail_seed,
    validate_timed_backfill,
};
use super::{
    BlockCommitContext, MaterializedViewConsumerCtx, MaterializedViewConsumerError,
    MaterializedViewConsumerName,
};
use crate::{
    ConsumerEntry, MaterializedViewRead, MaterializedViewStore, MaterializedViewStoreError,
};

pub(crate) const SECONDS_PER_DAY: i64 = 86_400;
const TIME_KEY_LEN: usize = size_of::<i64>();
const BLOCK_HASH_LEN: usize = 32;
const CONTRIBUTION_KEY_LEN: usize = TIME_KEY_LEN + HEIGHT_KEY_LEN + BLOCK_HASH_LEN;

type ContributionKey = [u8; CONTRIBUTION_KEY_LEN];

/// How finishing a batch rebuilds each UTC-day row the batch touched.
pub(crate) enum DayAggregation<D, E> {
    /// Applies the batch's added and removed contributions, in batch order, to
    /// the stored day row.
    Incremental {
        /// Removes one contribution from an aggregate.
        subtract: fn(&mut D, &D) -> Result<(), E>,
    },
    /// Checks the stored day row against every persisted contribution, then
    /// rebuilds it from those contributions with the batch applied.
    Recompute,
}

/// One rollup consumer's storage layout and aggregate arithmetic.
pub(crate) trait UtcDayRollupSpec {
    /// One block's contribution and one UTC day's aggregate share this type.
    type Day: Clone + Eq;
    /// Encoded row bytes produced by [`Self::encode`].
    type Encoded: AsRef<[u8]>;
    /// The consumer's public error type.
    type Error: From<RollupFault>
        + From<CoverageFault>
        + From<MaterializedViewStoreError>
        + std::error::Error
        + Send
        + Sync
        + 'static;

    const NAME: MaterializedViewConsumerName;
    const CONTRIBUTION_CF: &'static str;
    const INDEX_CF: &'static str;
    const DAY_CF: &'static str;
    const COVERAGE: TimedCoverageSpec;
    /// Whether a backfill batch may extend coverage downward as well as upward.
    const BACKFILL_MAY_PREPEND: bool;
    const AGGREGATION: DayAggregation<Self::Day, Self::Error>;

    /// Derives one block's contribution, dated to the block's UTC day.
    fn contribution(block: &BlockCommitContext) -> Result<Self::Day, Self::Error>;
    fn day_start(day: &Self::Day) -> i64;
    fn empty_day(day_start: i64) -> Self::Day;
    /// Whether a day row holding this aggregate is deleted rather than stored.
    fn is_empty(day: &Self::Day) -> bool;
    fn add(aggregate: &mut Self::Day, day: &Self::Day) -> Result<(), Self::Error>;
    fn encode(day: &Self::Day) -> Result<Self::Encoded, Self::Error>;
    fn decode(payload: &[u8]) -> Result<Self::Day, Self::Error>;
}

/// A rollup row or batch a consumer refuses; each consumer maps these onto
/// its own public error variants.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum RollupFault {
    InvalidTimeRange {
        start: i64,
        end: i64,
    },
    TimeOverflow,
    MalformedContributionKey,
    MalformedTimeKey,
    MalformedHeightIndex {
        height: u32,
        bytes: usize,
    },
    ContributionDayMismatch {
        block_time: i64,
        day_start: i64,
    },
    IndexHeightMismatch {
        requested_height: u32,
        indexed_height: u32,
    },
    MissingIndexedContribution {
        height: u32,
    },
    IncompleteHeightState {
        height: u32,
    },
    ConflictingHeight {
        height: u32,
    },
    DuplicateBatchHeight {
        height: u32,
    },
    /// A stored day row claims another UTC day than its key.
    StoredDayMismatch {
        expected: i64,
        actual: i64,
    },
    /// A stored day row disagrees with the persisted contributions.
    ConflictingDay {
        day_start: i64,
    },
}

enum DayDelta<D> {
    Add(D),
    Subtract(D),
}

/// The batch's effect on one UTC day, keeping only what the configured
/// [`DayAggregation`] reads.
enum DayOverlay<D> {
    Incremental(Vec<DayDelta<D>>),
    Recompute(BTreeMap<ContributionKey, Option<D>>),
}

/// Batch state and storage operations shared by every rollup consumer.
pub(crate) struct UtcDayRollupEngine<S: UtcDayRollupSpec> {
    pending_height_keys: BTreeMap<BlockHeight, Option<ContributionKey>>,
    pending_days: BTreeMap<i64, DayOverlay<S::Day>>,
}

impl<S: UtcDayRollupSpec> Default for UtcDayRollupEngine<S> {
    fn default() -> Self {
        Self::new()
    }
}

impl<S: UtcDayRollupSpec> UtcDayRollupEngine<S> {
    pub(crate) const fn new() -> Self {
        Self {
            pending_height_keys: BTreeMap::new(),
            pending_days: BTreeMap::new(),
        }
    }

    /// Reads exact UTC-day aggregates for the half-open block-time range
    /// `[start, end)`, ascending by day.
    pub(crate) fn days_in_time_range(
        store: &impl MaterializedViewRead,
        start: i64,
        end: i64,
    ) -> Result<Vec<S::Day>, S::Error> {
        if start >= end {
            return Err(RollupFault::InvalidTimeRange { start, end }.into());
        }
        let start_day = utc_day_start(start);
        let last_day = utc_day_start(end.checked_sub(1).ok_or(RollupFault::TimeOverflow)?);
        let mut days = BTreeMap::new();
        if start_day == last_day {
            Self::add_contributions_in_range(store, start, end, &mut days)?;
            return Ok(days.into_values().collect());
        }
        let first_day_end = start_day
            .checked_add(SECONDS_PER_DAY)
            .ok_or(RollupFault::TimeOverflow)?;
        if start == start_day {
            Self::add_stored_day(store, start_day, &mut days)?;
        } else {
            Self::add_contributions_in_range(store, start, first_day_end, &mut days)?;
        }
        if first_day_end < last_day {
            Self::add_stored_days_in_range(store, first_day_end, last_day, &mut days)?;
        }
        let last_day_end = last_day
            .checked_add(SECONDS_PER_DAY)
            .ok_or(RollupFault::TimeOverflow)?;
        if end == last_day_end {
            Self::add_stored_day(store, last_day, &mut days)?;
        } else {
            Self::add_contributions_in_range(store, last_day, end, &mut days)?;
        }
        Ok(days.into_values().collect())
    }

    /// Reads one block's stored contribution.
    pub(crate) fn block_contribution(
        store: &impl MaterializedViewRead,
        block_time_unix_seconds: i64,
        block_height: BlockHeight,
        block_hash: BlockHash,
    ) -> Result<Option<S::Day>, S::Error> {
        let key = encode_contribution_key(block_time_unix_seconds, block_height, block_hash);
        let Some(payload) = store.get_consumer(S::CONTRIBUTION_CF, &key)? else {
            return Ok(None);
        };
        let day = S::decode(&payload)?;
        validate_contribution_key::<S>(&key, &day)?;
        Ok(Some(day))
    }

    pub(crate) fn backfill_coverage(
        store: &impl MaterializedViewRead,
    ) -> Result<Option<TimedBackfillCoverage>, MaterializedViewStoreError> {
        S::COVERAGE.backfill(store)
    }

    pub(crate) fn tail_coverage(
        store: &impl MaterializedViewRead,
    ) -> Result<Option<TimedTailCoverage>, MaterializedViewStoreError> {
        S::COVERAGE.tail(store)
    }

    /// Reads complete coverage: the backfill range extended by a live tail it
    /// touches, or the live tail alone before any backfill.
    pub(crate) fn coverage(
        store: &impl MaterializedViewRead,
    ) -> Result<Option<TimedBackfillCoverage>, MaterializedViewStoreError> {
        let Some(backfill) = Self::backfill_coverage(store)? else {
            return Self::tail_interval_coverage(store);
        };
        join_timed_tail(backfill, Self::tail_coverage(store)?)
            .map(Some)
            .ok_or_else(|| malformed_tail_error::<S>())
    }

    fn tail_interval_coverage(
        store: &impl MaterializedViewRead,
    ) -> Result<Option<TimedBackfillCoverage>, MaterializedViewStoreError> {
        let Some(tail) = Self::tail_coverage(store)? else {
            return Ok(None);
        };
        let Some(through_height) = tail.complete_through_height else {
            return Ok(None);
        };
        let through_time = tail
            .complete_through_time_unix_seconds
            .ok_or_else(malformed_tail_error::<S>)?;
        let from_time = Self::height_time(store, tail.boundary_height)
            .and_then(|time| {
                time.ok_or_else(|| {
                    RollupFault::MissingIndexedContribution {
                        height: tail.boundary_height.value(),
                    }
                    .into()
                })
            })
            .map_err(|error| store_decode_error::<S>(&error))?;
        Ok(Some(TimedBackfillCoverage::new(
            tail.boundary_height,
            through_height,
            from_time,
            through_time,
        )))
    }

    /// Records the first height a seeded live tail owns; repeating the same
    /// boundary is a no-op and a different one is a conflict.
    pub(crate) fn initialize_tail_boundary(
        store: &MaterializedViewStore,
        boundary_height: BlockHeight,
    ) -> Result<(), S::Error> {
        S::COVERAGE.initialize_tail_boundary(store, boundary_height)
    }

    /// Widens the live tail to an earlier boundary, keeping contribution rows
    /// but resetting the tail endpoint so startup seeding revalidates every
    /// height from the new boundary. The same or a later boundary is a no-op.
    pub(crate) fn widen_tail_boundary_for_startup(
        store: &MaterializedViewStore,
        boundary_height: BlockHeight,
    ) -> Result<bool, S::Error> {
        Ok(S::COVERAGE.widen_tail_boundary_for_startup(store, boundary_height)?)
    }

    /// Atomically writes an ordered historical block batch and its coverage,
    /// leaving the chain-event cursor untouched.
    pub(crate) fn write_backfill_batch(
        &mut self,
        store: &MaterializedViewStore,
        blocks: &[BlockCommitContext],
        next_coverage: TimedBackfillCoverage,
    ) -> Result<(), MaterializedViewConsumerError> {
        validate_timed_backfill(
            Self::backfill_coverage(store)?,
            blocks.iter().map(|block| BatchEdge {
                height: block.height,
                time_unix_seconds: block.block_time_unix_seconds,
            }),
            next_coverage,
            S::BACKFILL_MAY_PREPEND,
        )
        .map_err(S::Error::from)?;
        self.write_blocks(store, blocks, |batch| {
            S::COVERAGE.stage_backfill(store, batch, next_coverage)
        })
    }

    /// Atomically seeds canonical blocks starting where the live tail ends,
    /// leaving the chain-event cursor untouched.
    pub(crate) fn write_tail_seed_batch(
        &mut self,
        store: &MaterializedViewStore,
        blocks: &[BlockCommitContext],
    ) -> Result<(), MaterializedViewConsumerError> {
        let tail = Self::tail_coverage(store)?
            .map(|tail| (tail.boundary_height, tail.complete_through_height));
        validate_tail_seed(tail, blocks.iter().map(|block| block.height))
            .map_err(S::Error::from)?;
        self.write_blocks(store, blocks, |_| Ok(()))
    }

    fn write_blocks(
        &mut self,
        store: &MaterializedViewStore,
        blocks: &[BlockCommitContext],
        stage_extra: impl FnOnce(
            &mut rust_rocksdb::WriteBatch,
        ) -> Result<(), MaterializedViewStoreError>,
    ) -> Result<(), MaterializedViewConsumerError> {
        let mut batch = rust_rocksdb::WriteBatch::default();
        let mut ctx = MaterializedViewConsumerCtx {
            store,
            batch: &mut batch,
        };
        self.begin_batch();
        for block in blocks {
            self.apply_block(block, &mut ctx)?;
        }
        self.finish_batch(&mut ctx)?;
        stage_extra(ctx.batch)?;
        store.write_consumer_batch(S::NAME, ctx.batch)?;
        Ok(())
    }

    pub(crate) fn begin_batch(&mut self) {
        self.pending_height_keys.clear();
        self.pending_days.clear();
    }

    pub(crate) fn apply_block(
        &mut self,
        block: &BlockCommitContext,
        ctx: &mut MaterializedViewConsumerCtx<'_>,
    ) -> Result<(), S::Error> {
        let day = S::contribution(block)?;
        let key = encode_contribution_key(
            block.block_time_unix_seconds,
            block.height,
            block.block_hash,
        );
        let is_new = match self.pending_height_keys.get(&block.height) {
            None => Self::validate_apply_state(ctx.store, block.height, &key, &day)?,
            Some(None) => true,
            Some(Some(_)) => {
                return Err(RollupFault::DuplicateBatchHeight {
                    height: block.height.value(),
                }
                .into());
            }
        };
        let contribution_cf = ctx.store.consumer_column_family(S::CONTRIBUTION_CF)?;
        let index_cf = ctx.store.consumer_column_family(S::INDEX_CF)?;
        let encoded_day = S::encode(&day)?;
        ctx.batch
            .put_cf(&contribution_cf, key, encoded_day.as_ref());
        ctx.batch
            .put_cf(&index_cf, encode_height_key_ascending(block.height), key);
        self.pending_height_keys.insert(block.height, Some(key));
        let day_start = S::day_start(&day);
        match S::AGGREGATION {
            DayAggregation::Incremental { .. } => {
                if is_new {
                    let overlay = self
                        .pending_days
                        .entry(day_start)
                        .or_insert_with(|| DayOverlay::Incremental(Vec::new()));
                    if let DayOverlay::Incremental(deltas) = overlay {
                        deltas.push(DayDelta::Add(day));
                    }
                }
            }
            DayAggregation::Recompute => {
                let overlay = self
                    .pending_days
                    .entry(day_start)
                    .or_insert_with(|| DayOverlay::Recompute(BTreeMap::new()));
                if let DayOverlay::Recompute(contributions) = overlay {
                    contributions.insert(key, Some(day));
                }
            }
        }
        Ok(())
    }

    pub(crate) fn revert_block(
        &mut self,
        height: BlockHeight,
        ctx: &mut MaterializedViewConsumerCtx<'_>,
    ) -> Result<(), S::Error> {
        if self.pending_height_keys.contains_key(&height) {
            return Err(RollupFault::DuplicateBatchHeight {
                height: height.value(),
            }
            .into());
        }
        let index_key = encode_height_key_ascending(height);
        let Some(index_payload) = ctx.store.get_consumer(S::INDEX_CF, &index_key)? else {
            self.pending_height_keys.insert(height, None);
            return Ok(());
        };
        let key = decode_index_payload(height, &index_payload)?;
        let (_, indexed_height, _) = decode_contribution_key(&key)?;
        if indexed_height != height {
            return Err(RollupFault::IndexHeightMismatch {
                requested_height: height.value(),
                indexed_height: indexed_height.value(),
            }
            .into());
        }
        let Some(payload) = ctx.store.get_consumer(S::CONTRIBUTION_CF, &key)? else {
            return Err(RollupFault::MissingIndexedContribution {
                height: height.value(),
            }
            .into());
        };
        let day = S::decode(&payload)?;
        validate_contribution_key::<S>(&key, &day)?;
        let contribution_cf = ctx.store.consumer_column_family(S::CONTRIBUTION_CF)?;
        let index_cf = ctx.store.consumer_column_family(S::INDEX_CF)?;
        ctx.batch.delete_cf(&contribution_cf, key);
        ctx.batch.delete_cf(&index_cf, index_key);
        self.pending_height_keys.insert(height, None);
        let day_start = S::day_start(&day);
        match S::AGGREGATION {
            DayAggregation::Incremental { .. } => {
                let overlay = self
                    .pending_days
                    .entry(day_start)
                    .or_insert_with(|| DayOverlay::Incremental(Vec::new()));
                if let DayOverlay::Incremental(deltas) = overlay {
                    deltas.push(DayDelta::Subtract(day));
                }
            }
            DayAggregation::Recompute => {
                let overlay = self
                    .pending_days
                    .entry(day_start)
                    .or_insert_with(|| DayOverlay::Recompute(BTreeMap::new()));
                if let DayOverlay::Recompute(contributions) = overlay {
                    contributions.insert(key, None);
                }
            }
        }
        Ok(())
    }

    /// Stages every touched UTC-day row and the live-tail coverage, then
    /// clears the batch state.
    pub(crate) fn finish_batch(
        &mut self,
        ctx: &mut MaterializedViewConsumerCtx<'_>,
    ) -> Result<(), S::Error> {
        let day_cf = ctx.store.consumer_column_family(S::DAY_CF)?;
        for (day_start, overlay) in &self.pending_days {
            let aggregate = match (S::AGGREGATION, overlay) {
                (DayAggregation::Incremental { subtract }, DayOverlay::Incremental(deltas)) => {
                    if deltas.is_empty() {
                        continue;
                    }
                    let mut aggregate = Self::read_day(ctx.store, *day_start)?
                        .unwrap_or_else(|| S::empty_day(*day_start));
                    for delta in deltas {
                        match delta {
                            DayDelta::Add(day) => S::add(&mut aggregate, day)?,
                            DayDelta::Subtract(day) => subtract(&mut aggregate, day)?,
                        }
                    }
                    aggregate
                }
                (DayAggregation::Recompute, DayOverlay::Recompute(contributions)) => {
                    Self::recompute_day(ctx.store, *day_start, contributions)?
                }
                _ => continue,
            };
            let key = encode_time_key(*day_start);
            if S::is_empty(&aggregate) {
                ctx.batch.delete_cf(&day_cf, key);
            } else {
                let encoded = S::encode(&aggregate)?;
                ctx.batch.put_cf(&day_cf, key, encoded.as_ref());
            }
        }
        self.stage_tail_coverage(ctx)?;
        self.begin_batch();
        Ok(())
    }

    fn recompute_day(
        store: &MaterializedViewStore,
        day_start: i64,
        overlay: &BTreeMap<ContributionKey, Option<S::Day>>,
    ) -> Result<S::Day, S::Error> {
        let day_end = day_start
            .checked_add(SECONDS_PER_DAY)
            .ok_or(RollupFault::TimeOverflow)?;
        let mut contributions = BTreeMap::new();
        for (key, payload) in Self::contribution_entries_in_range(store, day_start, day_end)? {
            let key: ContributionKey = key
                .try_into()
                .map_err(|_| RollupFault::MalformedContributionKey)?;
            let day = S::decode(&payload)?;
            validate_contribution_key::<S>(&key, &day)?;
            contributions.insert(key, day);
        }
        let persisted = Self::fold_days(day_start, contributions.values())?;
        let stored = store.get_consumer(S::DAY_CF, &encode_time_key(day_start))?;
        let stored_matches = match stored {
            None => S::is_empty(&persisted),
            Some(payload) => !S::is_empty(&persisted) && S::decode(&payload)? == persisted,
        };
        if !stored_matches {
            return Err(RollupFault::ConflictingDay { day_start }.into());
        }
        for (key, contribution) in overlay {
            match contribution {
                Some(day) => {
                    contributions.insert(*key, day.clone());
                }
                None => {
                    contributions.remove(key);
                }
            }
        }
        Self::fold_days(day_start, contributions.values())
    }

    fn fold_days<'day>(
        day_start: i64,
        days: impl IntoIterator<Item = &'day S::Day>,
    ) -> Result<S::Day, S::Error>
    where
        S::Day: 'day,
    {
        let mut aggregate = S::empty_day(day_start);
        for day in days {
            S::add(&mut aggregate, day)?;
        }
        Ok(aggregate)
    }

    fn stage_tail_coverage(
        &self,
        ctx: &mut MaterializedViewConsumerCtx<'_>,
    ) -> Result<(), S::Error> {
        let tail = if let Some(tail) = Self::tail_coverage(ctx.store)? {
            tail
        } else {
            let Some(boundary_height) = self
                .pending_height_keys
                .iter()
                .find_map(|(height, key)| key.map(|_| *height))
            else {
                return Ok(());
            };
            TimedTailCoverage::from_boundary(boundary_height)
        };
        let tail = advance_timed_tail(tail, |height| {
            self.height_time_after_batch(ctx.store, height)
        })?;
        S::COVERAGE.stage_tail(ctx.store, ctx.batch, tail)?;
        Ok(())
    }

    /// Block time at `height` once the batch applies, if a contribution
    /// remains there.
    fn height_time_after_batch(
        &self,
        store: &MaterializedViewStore,
        height: BlockHeight,
    ) -> Result<Option<i64>, S::Error> {
        if let Some(pending) = self.pending_height_keys.get(&height) {
            return Ok(pending
                .map(|key| decode_contribution_key(&key).map(|(time, _, _)| time))
                .transpose()?);
        }
        Self::height_time(store, height)
    }

    /// Block time of the contribution indexed at `height`, checking that the
    /// index and its contribution agree.
    fn height_time(
        store: &impl MaterializedViewRead,
        height: BlockHeight,
    ) -> Result<Option<i64>, S::Error> {
        let Some(index_payload) =
            store.get_consumer(S::INDEX_CF, &encode_height_key_ascending(height))?
        else {
            return Ok(None);
        };
        let key = decode_index_payload(height, &index_payload)?;
        let (time, indexed_height, _) = decode_contribution_key(&key)?;
        if indexed_height != height {
            return Err(RollupFault::IndexHeightMismatch {
                requested_height: height.value(),
                indexed_height: indexed_height.value(),
            }
            .into());
        }
        let Some(payload) = store.get_consumer(S::CONTRIBUTION_CF, &key)? else {
            return Err(RollupFault::MissingIndexedContribution {
                height: height.value(),
            }
            .into());
        };
        validate_contribution_key::<S>(&key, &S::decode(&payload)?)?;
        Ok(Some(time))
    }

    /// Returns whether `key` is new at `height`; an identical stored
    /// contribution makes the apply idempotent and any other stored state
    /// conflicts.
    fn validate_apply_state(
        store: &MaterializedViewStore,
        height: BlockHeight,
        key: &ContributionKey,
        day: &S::Day,
    ) -> Result<bool, S::Error> {
        let index = store.get_consumer(S::INDEX_CF, &encode_height_key_ascending(height))?;
        let contribution = store.get_consumer(S::CONTRIBUTION_CF, key)?;
        match (index, contribution) {
            (None, None) => Ok(true),
            (Some(index), Some(payload)) => {
                let stored_key = decode_index_payload(height, &index)?;
                let stored_day = S::decode(&payload)?;
                validate_contribution_key::<S>(&stored_key, &stored_day)?;
                if stored_key == *key && stored_day == *day {
                    Ok(false)
                } else {
                    Err(RollupFault::ConflictingHeight {
                        height: height.value(),
                    }
                    .into())
                }
            }
            (Some(_), None) | (None, Some(_)) => Err(RollupFault::IncompleteHeightState {
                height: height.value(),
            }
            .into()),
        }
    }

    fn read_day(
        store: &impl MaterializedViewRead,
        day_start: i64,
    ) -> Result<Option<S::Day>, S::Error> {
        let Some(payload) = store.get_consumer(S::DAY_CF, &encode_time_key(day_start))? else {
            return Ok(None);
        };
        let day = S::decode(&payload)?;
        check_stored_day::<S>(day_start, &day)?;
        Ok(Some(day))
    }

    fn add_stored_day(
        store: &impl MaterializedViewRead,
        day_start: i64,
        days: &mut BTreeMap<i64, S::Day>,
    ) -> Result<(), S::Error> {
        if let Some(day) = Self::read_day(store, day_start)? {
            Self::add_day(days, &day)?;
        }
        Ok(())
    }

    fn add_stored_days_in_range(
        store: &impl MaterializedViewRead,
        start_day: i64,
        end_day_exclusive: i64,
        days: &mut BTreeMap<i64, S::Day>,
    ) -> Result<(), S::Error> {
        let last_day = end_day_exclusive
            .checked_sub(SECONDS_PER_DAY)
            .ok_or(RollupFault::TimeOverflow)?;
        for (key, payload) in store.range_iterate_consumer(
            S::DAY_CF,
            &encode_time_key(start_day),
            &encode_time_key(last_day),
            usize::MAX,
        )? {
            let day = S::decode(&payload)?;
            check_stored_day::<S>(decode_time_key(&key)?, &day)?;
            Self::add_day(days, &day)?;
        }
        Ok(())
    }

    fn add_contributions_in_range(
        store: &impl MaterializedViewRead,
        start: i64,
        end: i64,
        days: &mut BTreeMap<i64, S::Day>,
    ) -> Result<(), S::Error> {
        for (key, payload) in Self::contribution_entries_in_range(store, start, end)? {
            let day = S::decode(&payload)?;
            validate_contribution_key::<S>(&key, &day)?;
            Self::add_day(days, &day)?;
        }
        Ok(())
    }

    fn contribution_entries_in_range(
        store: &impl MaterializedViewRead,
        start: i64,
        end: i64,
    ) -> Result<Vec<ConsumerEntry>, S::Error> {
        if start >= end {
            return Ok(Vec::new());
        }
        let last_time = end.checked_sub(1).ok_or(RollupFault::TimeOverflow)?;
        Ok(store.range_iterate_consumer(
            S::CONTRIBUTION_CF,
            &encode_contribution_key(
                start,
                BlockHeight::new(0),
                BlockHash::from_bytes([0; BLOCK_HASH_LEN]),
            ),
            &encode_contribution_key(
                last_time,
                BlockHeight::new(u32::MAX),
                BlockHash::from_bytes([u8::MAX; BLOCK_HASH_LEN]),
            ),
            usize::MAX,
        )?)
    }

    fn add_day(days: &mut BTreeMap<i64, S::Day>, day: &S::Day) -> Result<(), S::Error> {
        let day_start = S::day_start(day);
        S::add(
            days.entry(day_start)
                .or_insert_with(|| S::empty_day(day_start)),
            day,
        )
    }
}

fn check_stored_day<S: UtcDayRollupSpec>(day_start: i64, day: &S::Day) -> Result<(), RollupFault> {
    let actual = S::day_start(day);
    if actual == day_start {
        Ok(())
    } else {
        Err(RollupFault::StoredDayMismatch {
            expected: day_start,
            actual,
        })
    }
}

fn validate_contribution_key<S: UtcDayRollupSpec>(
    key: &[u8],
    day: &S::Day,
) -> Result<(), RollupFault> {
    let (block_time, _, _) = decode_contribution_key(key)?;
    let day_start = S::day_start(day);
    if utc_day_start(block_time) == day_start {
        Ok(())
    } else {
        Err(RollupFault::ContributionDayMismatch {
            block_time,
            day_start,
        })
    }
}

fn store_decode_error<S: UtcDayRollupSpec>(error: &S::Error) -> MaterializedViewStoreError {
    MaterializedViewStoreError::ConsumerPayloadDecode {
        name: S::COVERAGE.coverage_cf,
        reason: error.to_string(),
    }
}

fn malformed_tail_error<S: UtcDayRollupSpec>() -> MaterializedViewStoreError {
    (S::COVERAGE.store_error)(CoverageFault::MalformedTail {
        bytes: TIMED_TAIL_LEN,
    })
}

pub(crate) const fn utc_day_start(unix_seconds: i64) -> i64 {
    unix_seconds.div_euclid(SECONDS_PER_DAY) * SECONDS_PER_DAY
}

/// Order-preserving encoding of a signed Unix time.
pub(crate) fn encode_time_key(unix_seconds: i64) -> [u8; TIME_KEY_LEN] {
    (unix_seconds.cast_unsigned() ^ (1_u64 << 63)).to_be_bytes()
}

fn decode_time_key(key: &[u8]) -> Result<i64, RollupFault> {
    let bytes: [u8; TIME_KEY_LEN] = key.try_into().map_err(|_| RollupFault::MalformedTimeKey)?;
    Ok((u64::from_be_bytes(bytes) ^ (1_u64 << 63)).cast_signed())
}

fn encode_contribution_key(
    unix_seconds: i64,
    height: BlockHeight,
    block_hash: BlockHash,
) -> ContributionKey {
    let mut key = [0_u8; CONTRIBUTION_KEY_LEN];
    key[..TIME_KEY_LEN].copy_from_slice(&encode_time_key(unix_seconds));
    key[TIME_KEY_LEN..TIME_KEY_LEN + HEIGHT_KEY_LEN]
        .copy_from_slice(&encode_height_key_ascending(height));
    key[TIME_KEY_LEN + HEIGHT_KEY_LEN..].copy_from_slice(&encode_internal_block_hash(block_hash));
    key
}

fn decode_contribution_key(key: &[u8]) -> Result<(i64, BlockHeight, BlockHash), RollupFault> {
    if key.len() != CONTRIBUTION_KEY_LEN {
        return Err(RollupFault::MalformedContributionKey);
    }
    let time = decode_time_key(&key[..TIME_KEY_LEN])?;
    let height = decode_height_key_ascending(&key[TIME_KEY_LEN..TIME_KEY_LEN + HEIGHT_KEY_LEN])
        .map_err(|_| RollupFault::MalformedContributionKey)?;
    let hash = decode_internal_block_hash(&key[TIME_KEY_LEN + HEIGHT_KEY_LEN..])
        .map_err(|_| RollupFault::MalformedContributionKey)?;
    Ok((time, height, hash))
}

fn decode_index_payload(
    height: BlockHeight,
    payload: &[u8],
) -> Result<ContributionKey, RollupFault> {
    payload
        .try_into()
        .map_err(|_| RollupFault::MalformedHeightIndex {
            height: height.value(),
            bytes: payload.len(),
        })
}

/// Exact fee frequencies of one block contribution or one UTC-day aggregate.
///
/// Frequencies map each positive fee to its positive transaction count; the
/// ordered map keeps the encoded pairs ascending by fee.
#[derive(Clone, Debug, Default, Eq, PartialEq)]
pub(crate) struct FeeDistributionAggregate {
    pub(crate) day_start_unix_seconds: i64,
    pub(crate) frequencies: BTreeMap<u64, u64>,
    pub(crate) unavailable_transaction_count: u64,
}

/// A fee aggregate the paid-fee and conventional-fee consumers refuse.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum FeeAggregateFault {
    CounterOverflow,
    CounterUnderflow,
    DayMismatch { expected: i64, actual: i64 },
    InvalidFrequencies,
    TooManyFrequencies,
    MalformedValue { bytes: usize },
}

const FEE_VALUE_VERSION: u8 = 1;
const FEE_VALUE_HEADER_LEN: usize = 1 + TIME_KEY_LEN + size_of::<u64>() + size_of::<u32>();
const FEE_FREQUENCY_LEN: usize = 2 * size_of::<u64>();

impl FeeDistributionAggregate {
    pub(crate) fn empty(day_start_unix_seconds: i64) -> Self {
        Self {
            day_start_unix_seconds,
            ..Self::default()
        }
    }

    pub(crate) fn is_empty(&self) -> bool {
        self.frequencies.is_empty() && self.unavailable_transaction_count == 0
    }

    /// Counts one transaction at `fee_zat`.
    pub(crate) fn record_fee(&mut self, fee_zat: u64) -> Result<(), FeeAggregateFault> {
        let count = self.frequencies.entry(fee_zat).or_default();
        *count = count
            .checked_add(1)
            .ok_or(FeeAggregateFault::CounterOverflow)?;
        Ok(())
    }

    /// Counts one transaction whose fee is unavailable.
    pub(crate) fn record_unavailable(&mut self) -> Result<(), FeeAggregateFault> {
        self.unavailable_transaction_count = self
            .unavailable_transaction_count
            .checked_add(1)
            .ok_or(FeeAggregateFault::CounterOverflow)?;
        Ok(())
    }

    pub(crate) fn checked_add_assign(&mut self, other: &Self) -> Result<(), FeeAggregateFault> {
        self.require_same_day(other)?;
        for (fee, count) in &other.frequencies {
            let total = self.frequencies.entry(*fee).or_default();
            *total = total
                .checked_add(*count)
                .ok_or(FeeAggregateFault::CounterOverflow)?;
        }
        self.unavailable_transaction_count = self
            .unavailable_transaction_count
            .checked_add(other.unavailable_transaction_count)
            .ok_or(FeeAggregateFault::CounterOverflow)?;
        Ok(())
    }

    pub(crate) fn checked_sub_assign(&mut self, other: &Self) -> Result<(), FeeAggregateFault> {
        self.require_same_day(other)?;
        for (fee, count) in &other.frequencies {
            let total = self
                .frequencies
                .get_mut(fee)
                .ok_or(FeeAggregateFault::CounterUnderflow)?;
            *total = total
                .checked_sub(*count)
                .ok_or(FeeAggregateFault::CounterUnderflow)?;
        }
        self.frequencies.retain(|_, count| *count > 0);
        self.unavailable_transaction_count = self
            .unavailable_transaction_count
            .checked_sub(other.unavailable_transaction_count)
            .ok_or(FeeAggregateFault::CounterUnderflow)?;
        Ok(())
    }

    /// Sums `fee × count` over every frequency.
    pub(crate) fn total_fee_zat(&self) -> Result<u64, FeeAggregateFault> {
        self.frequencies
            .iter()
            .try_fold(0_u64, |total, (fee, count)| {
                fee.checked_mul(*count)
                    .and_then(|subtotal| total.checked_add(subtotal))
                    .ok_or(FeeAggregateFault::CounterOverflow)
            })
    }

    fn require_same_day(&self, other: &Self) -> Result<(), FeeAggregateFault> {
        if self.day_start_unix_seconds == other.day_start_unix_seconds {
            Ok(())
        } else {
            Err(FeeAggregateFault::DayMismatch {
                expected: self.day_start_unix_seconds,
                actual: other.day_start_unix_seconds,
            })
        }
    }

    /// Encodes `version ‖ day_start ‖ unavailable ‖ count ‖ (fee ‖ count)*`.
    pub(crate) fn encode(&self) -> Result<Vec<u8>, FeeAggregateFault> {
        if self
            .frequencies
            .iter()
            .any(|(fee, count)| *fee == 0 || *count == 0)
        {
            return Err(FeeAggregateFault::InvalidFrequencies);
        }
        let count = u32::try_from(self.frequencies.len())
            .map_err(|_| FeeAggregateFault::TooManyFrequencies)?;
        let mut payload =
            Vec::with_capacity(FEE_VALUE_HEADER_LEN + self.frequencies.len() * FEE_FREQUENCY_LEN);
        payload.push(FEE_VALUE_VERSION);
        payload.extend_from_slice(&self.day_start_unix_seconds.to_be_bytes());
        payload.extend_from_slice(&self.unavailable_transaction_count.to_be_bytes());
        payload.extend_from_slice(&count.to_be_bytes());
        for (fee, count) in &self.frequencies {
            payload.extend_from_slice(&fee.to_be_bytes());
            payload.extend_from_slice(&count.to_be_bytes());
        }
        Ok(payload)
    }

    pub(crate) fn decode(payload: &[u8]) -> Result<Self, FeeAggregateFault> {
        let malformed = FeeAggregateFault::MalformedValue {
            bytes: payload.len(),
        };
        if payload.len() < FEE_VALUE_HEADER_LEN || payload[0] != FEE_VALUE_VERSION {
            return Err(malformed);
        }
        let read_u64 = |offset: usize| -> Result<u64, FeeAggregateFault> {
            payload
                .get(offset..offset + size_of::<u64>())
                .and_then(|bytes| bytes.try_into().ok())
                .map(u64::from_be_bytes)
                .ok_or(malformed)
        };
        let day_start_unix_seconds = read_u64(1)?.cast_signed();
        if utc_day_start(day_start_unix_seconds) != day_start_unix_seconds {
            return Err(malformed);
        }
        let unavailable_transaction_count = read_u64(1 + TIME_KEY_LEN)?;
        let count_offset = 1 + TIME_KEY_LEN + size_of::<u64>();
        let frequency_count = payload
            .get(count_offset..count_offset + size_of::<u32>())
            .and_then(|bytes| bytes.try_into().ok())
            .map(u32::from_be_bytes)
            .ok_or(malformed)? as usize;
        let expected_len = frequency_count
            .checked_mul(FEE_FREQUENCY_LEN)
            .and_then(|frequencies_len| FEE_VALUE_HEADER_LEN.checked_add(frequencies_len))
            .ok_or(malformed)?;
        if payload.len() != expected_len {
            return Err(malformed);
        }
        let mut frequencies = BTreeMap::new();
        let mut previous_fee = None;
        for pair in payload[FEE_VALUE_HEADER_LEN..]
            .as_chunks::<FEE_FREQUENCY_LEN>()
            .0
        {
            let (fee, count) = pair.split_at(size_of::<u64>());
            let fee = u64::from_be_bytes(fee.try_into().map_err(|_| malformed)?);
            let count = u64::from_be_bytes(count.try_into().map_err(|_| malformed)?);
            if fee == 0 || count == 0 || previous_fee.is_some_and(|previous| previous >= fee) {
                return Err(malformed);
            }
            previous_fee = Some(fee);
            frequencies.insert(fee, count);
        }
        Ok(Self {
            day_start_unix_seconds,
            frequencies,
            unavailable_transaction_count,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn aggregate(entries: &[(u64, u64)], unavailable: u64) -> FeeDistributionAggregate {
        FeeDistributionAggregate {
            day_start_unix_seconds: SECONDS_PER_DAY,
            frequencies: entries.iter().copied().collect(),
            unavailable_transaction_count: unavailable,
        }
    }

    #[test]
    fn fee_frequencies_merge_and_subtract_exactly() -> Result<(), FeeAggregateFault> {
        let mut day = aggregate(&[(10_000, 2), (30_000, 1)], 2);
        let contribution = aggregate(&[(10_000, 1), (20_000, 4)], 1);
        day.checked_add_assign(&contribution)?;
        assert_eq!(day, aggregate(&[(10_000, 3), (20_000, 4), (30_000, 1)], 3));
        day.checked_sub_assign(&contribution)?;
        assert_eq!(day, aggregate(&[(10_000, 2), (30_000, 1)], 2));
        assert_eq!(
            aggregate(&[(10_000, 1)], 0).checked_sub_assign(&aggregate(&[(10_000, 2)], 0)),
            Err(FeeAggregateFault::CounterUnderflow)
        );
        Ok(())
    }

    #[test]
    fn fee_codec_round_trips_and_rejects_noncanonical_payloads() -> Result<(), FeeAggregateFault> {
        let expected = aggregate(&[(10_000, 2), (25_000, 7)], 3);
        let mut payload = expected.encode()?;
        assert_eq!(FeeDistributionAggregate::decode(&payload)?, expected);

        let second_fee_offset = FEE_VALUE_HEADER_LEN + FEE_FREQUENCY_LEN;
        payload[second_fee_offset..second_fee_offset + size_of::<u64>()]
            .copy_from_slice(&10_000_u64.to_be_bytes());
        assert!(matches!(
            FeeDistributionAggregate::decode(&payload),
            Err(FeeAggregateFault::MalformedValue { .. })
        ));
        payload.pop();
        assert!(FeeDistributionAggregate::decode(&payload).is_err());
        Ok(())
    }

    #[test]
    fn signed_time_keys_sort_chronologically_across_epoch() -> Result<(), RollupFault> {
        assert!(encode_time_key(-1) < encode_time_key(0));
        assert!(encode_time_key(0) < encode_time_key(1));
        assert_eq!(decode_time_key(&encode_time_key(i64::MIN))?, i64::MIN);
        assert_eq!(decode_time_key(&encode_time_key(i64::MAX))?, i64::MAX);
        Ok(())
    }

    #[test]
    fn utc_day_uses_euclidean_division() {
        assert_eq!(utc_day_start(-1), -86_400);
        assert_eq!(utc_day_start(0), 0);
        assert_eq!(utc_day_start(86_399), 0);
        assert_eq!(utc_day_start(86_400), 86_400);
    }
}
