//! Coverage rows shared by consumers that record backfill and live-tail progress.
//!
//! A consumer keeps a historical backfill interval and, when it tails live
//! blocks, a seeded live-tail interval in one of its own column families. The
//! row keys stay consumer-specific; the value layouts are shared:
//!
//! - timed backfill (24 bytes): `from ‖ through ‖ from_time ‖ through_time`
//! - timed tail (17 bytes): `boundary ‖ flag ‖ through ‖ through_time`, or
//!   `flag ‖ boundary ‖ through ‖ through_time` for [`TailFlag::Leading`]
//! - height backfill (8 bytes): `from ‖ through`
//! - height tail (9 bytes): `flag ‖ boundary ‖ through`
//!
//! Heights are four-byte ascending height keys and times are big-endian
//! signed Unix seconds. An absent tail endpoint is a zero flag followed by
//! zero bytes.

use rust_rocksdb::WriteBatch;
use zinder_core::BlockHeight;
use zinder_core::wire::{HEIGHT_KEY_LEN, decode_height_key_ascending, encode_height_key_ascending};

use crate::{MaterializedViewRead, MaterializedViewStore, MaterializedViewStoreError};

const TIME_LEN: usize = size_of::<i64>();
const TIMED_BACKFILL_LEN: usize = 2 * HEIGHT_KEY_LEN + 2 * TIME_LEN;
pub(crate) const TIMED_TAIL_LEN: usize = HEIGHT_KEY_LEN + 1 + HEIGHT_KEY_LEN + TIME_LEN;
const HEIGHT_BACKFILL_LEN: usize = 2 * HEIGHT_KEY_LEN;
const HEIGHT_TAIL_LEN: usize = 1 + 2 * HEIGHT_KEY_LEN;

/// Contiguous canonical history a backfill materialized, with the block time
/// at each end.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct TimedBackfillCoverage {
    /// First height in the contiguous materialized range.
    pub complete_from_height: BlockHeight,
    /// Last height in the contiguous materialized range.
    pub complete_through_height: BlockHeight,
    /// Block time at `complete_from_height`.
    pub complete_from_time_unix_seconds: i64,
    /// Block time at `complete_through_height`.
    pub complete_through_time_unix_seconds: i64,
}

impl TimedBackfillCoverage {
    /// Creates a contiguous coverage record.
    #[must_use]
    pub const fn new(
        complete_from_height: BlockHeight,
        complete_through_height: BlockHeight,
        complete_from_time_unix_seconds: i64,
        complete_through_time_unix_seconds: i64,
    ) -> Self {
        Self {
            complete_from_height,
            complete_through_height,
            complete_from_time_unix_seconds,
            complete_through_time_unix_seconds,
        }
    }
}

/// Durable live-tail interval established at a seed boundary, with the block
/// time at its contiguous end.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct TimedTailCoverage {
    /// First height owned by the live tail.
    pub boundary_height: BlockHeight,
    /// Last contiguous live-tail height, absent before the first block.
    pub complete_through_height: Option<BlockHeight>,
    /// Block time at `complete_through_height`.
    pub complete_through_time_unix_seconds: Option<i64>,
}

impl TimedTailCoverage {
    /// Creates a live tail at `boundary_height` with no materialized block yet.
    #[must_use]
    pub const fn from_boundary(boundary_height: BlockHeight) -> Self {
        Self {
            boundary_height,
            complete_through_height: None,
            complete_through_time_unix_seconds: None,
        }
    }

    fn through(self) -> Option<(BlockHeight, i64)> {
        self.complete_through_height
            .zip(self.complete_through_time_unix_seconds)
    }
}

/// Contiguous canonical height range a backfill materialized.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct HeightBackfillCoverage {
    /// First completely materialized height.
    pub complete_from_height: BlockHeight,
    /// Last completely materialized height.
    pub complete_through_height: BlockHeight,
}

impl HeightBackfillCoverage {
    /// Creates a contiguous coverage record.
    #[must_use]
    pub const fn new(
        complete_from_height: BlockHeight,
        complete_through_height: BlockHeight,
    ) -> Self {
        Self {
            complete_from_height,
            complete_through_height,
        }
    }
}

/// Durable live-tail height interval established at a seed boundary.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct HeightTailCoverage {
    /// First height owned by the live tail.
    pub boundary_height: BlockHeight,
    /// Last contiguous live-tail height, absent before the first block.
    pub complete_through_height: Option<BlockHeight>,
}

impl HeightTailCoverage {
    /// Creates a live tail at `boundary_height` with no materialized block yet.
    #[must_use]
    pub const fn from_boundary(boundary_height: BlockHeight) -> Self {
        Self {
            boundary_height,
            complete_through_height: None,
        }
    }
}

/// Where a timed tail row stores its endpoint-present flag.
#[derive(Clone, Copy)]
pub(crate) enum TailFlag {
    /// `boundary ‖ flag ‖ through ‖ through_time`.
    AfterBoundary,
    /// `flag ‖ boundary ‖ through ‖ through_time`.
    Leading,
}

/// A coverage row or coverage transition a consumer refuses.
///
/// Each consumer maps these onto its own public error variants.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum CoverageFault {
    /// A backfill row had the wrong length or an undecodable height.
    MalformedBackfill { bytes: usize },
    /// A backfill row decoded with its first height after its last height.
    InvertedBackfill { bytes: usize },
    /// A tail row had the wrong length, an undecodable height, or a bad flag.
    MalformedTail { bytes: usize },
    /// A tail row decoded with its endpoint below its boundary.
    InvertedTail { bytes: usize },
    /// A tail boundary was initialized differently from the stored one.
    TailBoundaryConflict { boundary_height: u32 },
    /// A backfill or tail-seed batch carried no block.
    EmptyBatch,
    /// A backfill or tail-seed batch did not extend coverage contiguously.
    Discontinuous,
}

/// Key layout and error mapping of one consumer's timed coverage rows.
pub(crate) struct TimedCoverageSpec {
    pub(crate) coverage_cf: &'static str,
    pub(crate) backfill_key: &'static [u8],
    pub(crate) tail_key: &'static [u8],
    pub(crate) tail_flag: TailFlag,
    /// Reports an undecodable row read through the store.
    pub(crate) store_error: fn(CoverageFault) -> MaterializedViewStoreError,
}

impl TimedCoverageSpec {
    pub(crate) fn backfill(
        &self,
        store: &impl MaterializedViewRead,
    ) -> Result<Option<TimedBackfillCoverage>, MaterializedViewStoreError> {
        store
            .get_consumer(self.coverage_cf, self.backfill_key)?
            .map(|payload| decode_timed_backfill(&payload).map_err(self.store_error))
            .transpose()
    }

    pub(crate) fn tail(
        &self,
        store: &impl MaterializedViewRead,
    ) -> Result<Option<TimedTailCoverage>, MaterializedViewStoreError> {
        store
            .get_consumer(self.coverage_cf, self.tail_key)?
            .map(|payload| self.decode_tail(&payload).map_err(self.store_error))
            .transpose()
    }

    pub(crate) fn stage_backfill(
        &self,
        store: &MaterializedViewStore,
        batch: &mut WriteBatch,
        coverage: TimedBackfillCoverage,
    ) -> Result<(), MaterializedViewStoreError> {
        let coverage_cf = store.consumer_column_family(self.coverage_cf)?;
        batch.put_cf(
            &coverage_cf,
            self.backfill_key,
            encode_timed_backfill(coverage),
        );
        Ok(())
    }

    pub(crate) fn delete_backfill(
        &self,
        store: &MaterializedViewStore,
        batch: &mut WriteBatch,
    ) -> Result<(), MaterializedViewStoreError> {
        let coverage_cf = store.consumer_column_family(self.coverage_cf)?;
        batch.delete_cf(&coverage_cf, self.backfill_key);
        Ok(())
    }

    pub(crate) fn stage_tail(
        &self,
        store: &MaterializedViewStore,
        batch: &mut WriteBatch,
        tail: TimedTailCoverage,
    ) -> Result<(), MaterializedViewStoreError> {
        let coverage_cf = store.consumer_column_family(self.coverage_cf)?;
        batch.put_cf(&coverage_cf, self.tail_key, self.encode_tail(tail));
        Ok(())
    }

    /// Records the first height a seeded live tail owns.
    ///
    /// Repeating the same boundary is a no-op; a different boundary is a
    /// conflict.
    pub(crate) fn initialize_tail_boundary<E>(
        &self,
        store: &MaterializedViewStore,
        boundary_height: BlockHeight,
    ) -> Result<(), E>
    where
        E: From<CoverageFault> + From<MaterializedViewStoreError>,
    {
        let requested = TimedTailCoverage::from_boundary(boundary_height);
        match self.tail(store)? {
            None => store.put_consumer(
                self.coverage_cf,
                self.tail_key,
                &self.encode_tail(requested),
            )?,
            Some(existing) if existing == requested => {}
            Some(_) => {
                return Err(CoverageFault::TailBoundaryConflict {
                    boundary_height: boundary_height.value(),
                }
                .into());
            }
        }
        Ok(())
    }

    /// Moves the tail boundary to an earlier height, resetting its endpoint so
    /// startup seeding revalidates every height from the new boundary.
    ///
    /// A missing tail is initialized; the same or a later boundary is a no-op.
    /// Returns whether the boundary moved.
    pub(crate) fn widen_tail_boundary_for_startup(
        &self,
        store: &MaterializedViewStore,
        boundary_height: BlockHeight,
    ) -> Result<bool, MaterializedViewStoreError> {
        if self
            .tail(store)?
            .is_some_and(|tail| boundary_height >= tail.boundary_height)
        {
            return Ok(false);
        }
        store.put_consumer(
            self.coverage_cf,
            self.tail_key,
            &self.encode_tail(TimedTailCoverage::from_boundary(boundary_height)),
        )?;
        Ok(true)
    }

    fn encode_tail(&self, tail: TimedTailCoverage) -> [u8; TIMED_TAIL_LEN] {
        let (flag_at, boundary_at) = self.tail_offsets();
        let mut payload = [0_u8; TIMED_TAIL_LEN];
        payload[boundary_at..boundary_at + HEIGHT_KEY_LEN]
            .copy_from_slice(&encode_height_key_ascending(tail.boundary_height));
        if let Some((through, time)) = tail.through() {
            let through_at = HEIGHT_KEY_LEN + 1;
            payload[flag_at] = 1;
            payload[through_at..through_at + HEIGHT_KEY_LEN]
                .copy_from_slice(&encode_height_key_ascending(through));
            payload[through_at + HEIGHT_KEY_LEN..].copy_from_slice(&time.to_be_bytes());
        }
        payload
    }

    pub(crate) fn decode_tail(&self, payload: &[u8]) -> Result<TimedTailCoverage, CoverageFault> {
        let malformed = CoverageFault::MalformedTail {
            bytes: payload.len(),
        };
        if payload.len() != TIMED_TAIL_LEN {
            return Err(malformed);
        }
        let (flag_at, boundary_at) = self.tail_offsets();
        let through_at = HEIGHT_KEY_LEN + 1;
        let boundary =
            decode_height_key_ascending(&payload[boundary_at..boundary_at + HEIGHT_KEY_LEN])
                .map_err(|_| malformed)?;
        match payload[flag_at] {
            0 if payload[through_at..].iter().all(|byte| *byte == 0) => {
                Ok(TimedTailCoverage::from_boundary(boundary))
            }
            1 => {
                let through =
                    decode_height_key_ascending(&payload[through_at..through_at + HEIGHT_KEY_LEN])
                        .map_err(|_| malformed)?;
                let time = read_time(&payload[through_at + HEIGHT_KEY_LEN..]).ok_or(malformed)?;
                if through < boundary {
                    return Err(CoverageFault::InvertedTail {
                        bytes: payload.len(),
                    });
                }
                Ok(TimedTailCoverage {
                    boundary_height: boundary,
                    complete_through_height: Some(through),
                    complete_through_time_unix_seconds: Some(time),
                })
            }
            _ => Err(malformed),
        }
    }

    const fn tail_offsets(&self) -> (usize, usize) {
        match self.tail_flag {
            TailFlag::AfterBoundary => (HEIGHT_KEY_LEN, 0),
            TailFlag::Leading => (0, 1),
        }
    }
}

/// Key layout and error mapping of one consumer's height-only coverage rows.
pub(crate) struct HeightCoverageSpec {
    pub(crate) coverage_cf: &'static str,
    pub(crate) backfill_key: &'static [u8],
    pub(crate) tail_key: Option<&'static [u8]>,
    /// Reports an undecodable row read through the store.
    pub(crate) store_error: fn(CoverageFault) -> MaterializedViewStoreError,
}

impl HeightCoverageSpec {
    pub(crate) fn backfill(
        &self,
        store: &impl MaterializedViewRead,
    ) -> Result<Option<HeightBackfillCoverage>, MaterializedViewStoreError> {
        store
            .get_consumer(self.coverage_cf, self.backfill_key)?
            .map(|payload| decode_height_backfill(&payload).map_err(self.store_error))
            .transpose()
    }

    pub(crate) fn tail(
        &self,
        store: &impl MaterializedViewRead,
    ) -> Result<Option<HeightTailCoverage>, MaterializedViewStoreError> {
        let Some(tail_key) = self.tail_key else {
            return Ok(None);
        };
        store
            .get_consumer(self.coverage_cf, tail_key)?
            .map(|payload| decode_height_tail(&payload).map_err(self.store_error))
            .transpose()
    }

    pub(crate) fn stage_backfill(
        &self,
        store: &MaterializedViewStore,
        batch: &mut WriteBatch,
        coverage: HeightBackfillCoverage,
    ) -> Result<(), MaterializedViewStoreError> {
        let coverage_cf = store.consumer_column_family(self.coverage_cf)?;
        batch.put_cf(
            &coverage_cf,
            self.backfill_key,
            encode_height_backfill(coverage),
        );
        Ok(())
    }

    pub(crate) fn stage_tail(
        &self,
        store: &MaterializedViewStore,
        batch: &mut WriteBatch,
        tail: HeightTailCoverage,
    ) -> Result<(), MaterializedViewStoreError> {
        let Some(tail_key) = self.tail_key else {
            return Ok(());
        };
        let coverage_cf = store.consumer_column_family(self.coverage_cf)?;
        batch.put_cf(&coverage_cf, tail_key, encode_height_tail(tail));
        Ok(())
    }

    pub(crate) fn put_tail(
        &self,
        store: &MaterializedViewStore,
        tail: HeightTailCoverage,
    ) -> Result<(), MaterializedViewStoreError> {
        let Some(tail_key) = self.tail_key else {
            return Ok(());
        };
        store.put_consumer(self.coverage_cf, tail_key, &encode_height_tail(tail))
    }

    /// Moves the tail boundary to an earlier height and resets its endpoint.
    ///
    /// A missing tail is initialized; the same or a later boundary is a no-op.
    /// Returns whether the boundary moved.
    pub(crate) fn widen_tail_boundary_for_startup(
        &self,
        store: &MaterializedViewStore,
        boundary_height: BlockHeight,
    ) -> Result<bool, MaterializedViewStoreError> {
        if self
            .tail(store)?
            .is_some_and(|tail| boundary_height >= tail.boundary_height)
        {
            return Ok(false);
        }
        self.put_tail(store, HeightTailCoverage::from_boundary(boundary_height))?;
        Ok(true)
    }
}

/// Extends `backfill` with a live tail whose interval touches or overlaps it.
///
/// Returns `None` for a tail endpoint stored without its block time.
pub(crate) fn join_timed_tail(
    mut backfill: TimedBackfillCoverage,
    tail: Option<TimedTailCoverage>,
) -> Option<TimedBackfillCoverage> {
    let Some(tail) = tail else {
        return Some(backfill);
    };
    let Some(tail_through) = tail.complete_through_height else {
        return Some(backfill);
    };
    let joins = backfill.complete_through_height >= tail.boundary_height
        || backfill.complete_through_height.next() == Some(tail.boundary_height);
    if joins && tail_through > backfill.complete_through_height {
        backfill.complete_through_height = tail_through;
        backfill.complete_through_time_unix_seconds = tail.complete_through_time_unix_seconds?;
    }
    Some(backfill)
}

/// Height and block time of one end of a backfill or seed batch.
#[derive(Clone, Copy)]
pub(crate) struct BatchEdge {
    pub(crate) height: BlockHeight,
    pub(crate) time_unix_seconds: i64,
}

/// Checks that a timed backfill batch extends `existing` contiguously to
/// `next`.
///
/// A first batch must span exactly `next`. Later batches append after the
/// existing range and, when `allow_prepend` holds, may instead prepend before
/// it.
pub(crate) fn validate_timed_backfill(
    existing: Option<TimedBackfillCoverage>,
    heights: impl IntoIterator<Item = BatchEdge>,
    next: TimedBackfillCoverage,
    allow_prepend: bool,
) -> Result<(), CoverageFault> {
    let (first, last) = contiguous_edges(heights)?;
    let starts_at_next = first.height == next.complete_from_height
        && first.time_unix_seconds == next.complete_from_time_unix_seconds;
    let ends_at_next = last.height == next.complete_through_height
        && last.time_unix_seconds == next.complete_through_time_unix_seconds;
    let contiguous = existing.map_or(starts_at_next && ends_at_next, |existing| {
        let appends = existing.complete_from_height == next.complete_from_height
            && existing.complete_from_time_unix_seconds == next.complete_from_time_unix_seconds
            && existing.complete_through_height.next() == Some(first.height)
            && ends_at_next;
        let prepends = starts_at_next
            && last.height.next() == Some(existing.complete_from_height)
            && existing.complete_through_height == next.complete_through_height
            && existing.complete_through_time_unix_seconds
                == next.complete_through_time_unix_seconds;
        appends || (allow_prepend && prepends)
    });
    if contiguous && next.complete_from_height <= next.complete_through_height {
        Ok(())
    } else {
        Err(CoverageFault::Discontinuous)
    }
}

/// Checks that a seed batch starts exactly where the live tail ends and
/// carries consecutive heights.
pub(crate) fn validate_tail_seed(
    tail: Option<(BlockHeight, Option<BlockHeight>)>,
    heights: impl IntoIterator<Item = BlockHeight>,
) -> Result<(), CoverageFault> {
    let (first, _last) = contiguous_edges(heights.into_iter().map(|height| BatchEdge {
        height,
        time_unix_seconds: 0,
    }))?;
    let (boundary, through) = tail.ok_or(CoverageFault::Discontinuous)?;
    let expected = through.map_or(Some(boundary), BlockHeight::next);
    if expected == Some(first.height) {
        Ok(())
    } else {
        Err(CoverageFault::Discontinuous)
    }
}

fn contiguous_edges(
    edges: impl IntoIterator<Item = BatchEdge>,
) -> Result<(BatchEdge, BatchEdge), CoverageFault> {
    let mut edges = edges.into_iter();
    let first = edges.next().ok_or(CoverageFault::EmptyBatch)?;
    let mut last = first;
    for edge in edges {
        if last.height.next() != Some(edge.height) {
            return Err(CoverageFault::Discontinuous);
        }
        last = edge;
    }
    Ok((first, last))
}

/// Recomputes a live tail's contiguous endpoint after one batch.
///
/// `at` reports the value a height holds once the batch applies, or `None`
/// when the height is absent. A persisted endpoint that is still present
/// takes its updated value from `at`; otherwise the endpoint walks back to the
/// highest present height at or above `boundary`. It then advances over every
/// consecutive present height.
pub(crate) fn contiguous_tail_endpoint<T, E>(
    boundary: BlockHeight,
    persisted_through: Option<BlockHeight>,
    mut at: impl FnMut(BlockHeight) -> Result<Option<T>, E>,
) -> Result<Option<(BlockHeight, T)>, E> {
    let mut endpoint = None;
    if let Some(through) = persisted_through {
        if let Some(present_at) = at(through)? {
            endpoint = Some((through, present_at));
        } else {
            let mut height = through;
            while height > boundary {
                height = BlockHeight::new(height.value() - 1);
                if let Some(present_at) = at(height)? {
                    endpoint = Some((height, present_at));
                    break;
                }
            }
        }
    }
    loop {
        let candidate = endpoint
            .as_ref()
            .map_or(Some(boundary), |(height, _)| height.next());
        let Some(candidate) = candidate else {
            break;
        };
        let Some(present_at) = at(candidate)? else {
            break;
        };
        endpoint = Some((candidate, present_at));
    }
    Ok(endpoint)
}

/// Recomputes a timed tail's contiguous endpoint after one batch; see
/// [`contiguous_tail_endpoint`].
pub(crate) fn advance_timed_tail<E>(
    tail: TimedTailCoverage,
    time_at: impl FnMut(BlockHeight) -> Result<Option<i64>, E>,
) -> Result<TimedTailCoverage, E> {
    let endpoint =
        contiguous_tail_endpoint(tail.boundary_height, tail.complete_through_height, time_at)?;
    Ok(TimedTailCoverage {
        boundary_height: tail.boundary_height,
        complete_through_height: endpoint.map(|(height, _)| height),
        complete_through_time_unix_seconds: endpoint.map(|(_, time)| time),
    })
}

/// Recomputes a height tail's contiguous endpoint after one batch; see
/// [`contiguous_tail_endpoint`].
pub(crate) fn advance_height_tail<E>(
    tail: HeightTailCoverage,
    mut present_at: impl FnMut(BlockHeight) -> Result<bool, E>,
) -> Result<HeightTailCoverage, E> {
    let endpoint = contiguous_tail_endpoint(
        tail.boundary_height,
        tail.complete_through_height,
        |height| present_at(height).map(|present| present.then_some(())),
    )?;
    Ok(HeightTailCoverage {
        boundary_height: tail.boundary_height,
        complete_through_height: endpoint.map(|(height, ())| height),
    })
}

fn encode_timed_backfill(coverage: TimedBackfillCoverage) -> [u8; TIMED_BACKFILL_LEN] {
    let mut payload = [0_u8; TIMED_BACKFILL_LEN];
    payload[..HEIGHT_KEY_LEN]
        .copy_from_slice(&encode_height_key_ascending(coverage.complete_from_height));
    payload[HEIGHT_KEY_LEN..2 * HEIGHT_KEY_LEN].copy_from_slice(&encode_height_key_ascending(
        coverage.complete_through_height,
    ));
    payload[2 * HEIGHT_KEY_LEN..2 * HEIGHT_KEY_LEN + TIME_LEN]
        .copy_from_slice(&coverage.complete_from_time_unix_seconds.to_be_bytes());
    payload[2 * HEIGHT_KEY_LEN + TIME_LEN..]
        .copy_from_slice(&coverage.complete_through_time_unix_seconds.to_be_bytes());
    payload
}

pub(crate) fn decode_timed_backfill(
    payload: &[u8],
) -> Result<TimedBackfillCoverage, CoverageFault> {
    let malformed = CoverageFault::MalformedBackfill {
        bytes: payload.len(),
    };
    if payload.len() != TIMED_BACKFILL_LEN {
        return Err(malformed);
    }
    let from = decode_height_key_ascending(&payload[..HEIGHT_KEY_LEN]).map_err(|_| malformed)?;
    let through = decode_height_key_ascending(&payload[HEIGHT_KEY_LEN..2 * HEIGHT_KEY_LEN])
        .map_err(|_| malformed)?;
    let from_time =
        read_time(&payload[2 * HEIGHT_KEY_LEN..2 * HEIGHT_KEY_LEN + TIME_LEN]).ok_or(malformed)?;
    let through_time = read_time(&payload[2 * HEIGHT_KEY_LEN + TIME_LEN..]).ok_or(malformed)?;
    if from > through {
        return Err(CoverageFault::InvertedBackfill {
            bytes: payload.len(),
        });
    }
    Ok(TimedBackfillCoverage::new(
        from,
        through,
        from_time,
        through_time,
    ))
}

fn encode_height_backfill(coverage: HeightBackfillCoverage) -> [u8; HEIGHT_BACKFILL_LEN] {
    let mut payload = [0_u8; HEIGHT_BACKFILL_LEN];
    payload[..HEIGHT_KEY_LEN]
        .copy_from_slice(&encode_height_key_ascending(coverage.complete_from_height));
    payload[HEIGHT_KEY_LEN..].copy_from_slice(&encode_height_key_ascending(
        coverage.complete_through_height,
    ));
    payload
}

fn decode_height_backfill(payload: &[u8]) -> Result<HeightBackfillCoverage, CoverageFault> {
    let malformed = CoverageFault::MalformedBackfill {
        bytes: payload.len(),
    };
    if payload.len() != HEIGHT_BACKFILL_LEN {
        return Err(malformed);
    }
    let from = decode_height_key_ascending(&payload[..HEIGHT_KEY_LEN]).map_err(|_| malformed)?;
    let through = decode_height_key_ascending(&payload[HEIGHT_KEY_LEN..]).map_err(|_| malformed)?;
    if from > through {
        return Err(CoverageFault::InvertedBackfill {
            bytes: payload.len(),
        });
    }
    Ok(HeightBackfillCoverage::new(from, through))
}

fn encode_height_tail(tail: HeightTailCoverage) -> [u8; HEIGHT_TAIL_LEN] {
    let mut payload = [0_u8; HEIGHT_TAIL_LEN];
    payload[1..=HEIGHT_KEY_LEN].copy_from_slice(&encode_height_key_ascending(tail.boundary_height));
    if let Some(through) = tail.complete_through_height {
        payload[0] = 1;
        payload[1 + HEIGHT_KEY_LEN..].copy_from_slice(&encode_height_key_ascending(through));
    }
    payload
}

fn decode_height_tail(payload: &[u8]) -> Result<HeightTailCoverage, CoverageFault> {
    let malformed = CoverageFault::MalformedTail {
        bytes: payload.len(),
    };
    if payload.len() != HEIGHT_TAIL_LEN {
        return Err(malformed);
    }
    let boundary =
        decode_height_key_ascending(&payload[1..=HEIGHT_KEY_LEN]).map_err(|_| malformed)?;
    match payload[0] {
        0 if payload[1 + HEIGHT_KEY_LEN..].iter().all(|byte| *byte == 0) => {
            Ok(HeightTailCoverage::from_boundary(boundary))
        }
        1 => {
            let through = decode_height_key_ascending(&payload[1 + HEIGHT_KEY_LEN..])
                .map_err(|_| malformed)?;
            if through < boundary {
                return Err(CoverageFault::InvertedTail {
                    bytes: payload.len(),
                });
            }
            Ok(HeightTailCoverage {
                boundary_height: boundary,
                complete_through_height: Some(through),
            })
        }
        _ => Err(malformed),
    }
}

fn read_time(bytes: &[u8]) -> Option<i64> {
    bytes.try_into().ok().map(i64::from_be_bytes)
}

#[cfg(test)]
mod tests {
    use super::*;

    const SPEC_AFTER: TimedCoverageSpec = TimedCoverageSpec {
        coverage_cf: "unused",
        backfill_key: b"b",
        tail_key: b"t",
        tail_flag: TailFlag::AfterBoundary,
        store_error: |_| MaterializedViewStoreError::CatchUpStalled,
    };
    const SPEC_LEADING: TimedCoverageSpec = TimedCoverageSpec {
        tail_flag: TailFlag::Leading,
        ..SPEC_AFTER
    };

    #[test]
    fn timed_rows_keep_their_byte_layouts() -> Result<(), CoverageFault> {
        let backfill = TimedBackfillCoverage::new(BlockHeight::new(1), BlockHeight::new(2), -3, 4);
        let encoded = encode_timed_backfill(backfill);
        assert_eq!(&encoded[..8], &[0, 0, 0, 1, 0, 0, 0, 2]);
        assert_eq!(&encoded[8..16], &(-3_i64).to_be_bytes());
        assert_eq!(decode_timed_backfill(&encoded)?, backfill);

        let tail = TimedTailCoverage {
            boundary_height: BlockHeight::new(7),
            complete_through_height: Some(BlockHeight::new(9)),
            complete_through_time_unix_seconds: Some(11),
        };
        let after = SPEC_AFTER.encode_tail(tail);
        assert_eq!(&after[..5], &[0, 0, 0, 7, 1]);
        assert_eq!(SPEC_AFTER.decode_tail(&after)?, tail);
        let leading = SPEC_LEADING.encode_tail(tail);
        assert_eq!(&leading[..5], &[1, 0, 0, 0, 7]);
        assert_eq!(SPEC_LEADING.decode_tail(&leading)?, tail);
        let empty = SPEC_AFTER.encode_tail(TimedTailCoverage::from_boundary(BlockHeight::new(7)));
        assert!(empty[4..].iter().all(|byte| *byte == 0));
        Ok(())
    }

    #[test]
    fn height_rows_keep_their_byte_layouts() -> Result<(), CoverageFault> {
        let tail = HeightTailCoverage {
            boundary_height: BlockHeight::new(3),
            complete_through_height: Some(BlockHeight::new(5)),
        };
        assert_eq!(encode_height_tail(tail), [1, 0, 0, 0, 3, 0, 0, 0, 5]);
        assert_eq!(decode_height_tail(&encode_height_tail(tail))?, tail);
        let backfill = HeightBackfillCoverage::new(BlockHeight::new(3), BlockHeight::new(5));
        assert_eq!(
            decode_height_backfill(&encode_height_backfill(backfill))?,
            backfill
        );
        assert_eq!(
            decode_height_backfill(&encode_height_backfill(HeightBackfillCoverage::new(
                BlockHeight::new(5),
                BlockHeight::new(3)
            ))),
            Err(CoverageFault::InvertedBackfill { bytes: 8 })
        );
        Ok(())
    }

    #[test]
    fn timed_backfill_extends_contiguously_and_prepends_only_when_allowed() {
        let edge = |height: u32, time: i64| BatchEdge {
            height: BlockHeight::new(height),
            time_unix_seconds: time,
        };
        let initial =
            TimedBackfillCoverage::new(BlockHeight::new(10), BlockHeight::new(11), 1_000, 1_100);
        assert_eq!(
            validate_timed_backfill(None, [edge(10, 1_000), edge(11, 1_100)], initial, false),
            Ok(())
        );
        let appended =
            TimedBackfillCoverage::new(BlockHeight::new(10), BlockHeight::new(12), 1_000, 1_200);
        assert_eq!(
            validate_timed_backfill(Some(initial), [edge(12, 1_200)], appended, false),
            Ok(())
        );
        let prepended =
            TimedBackfillCoverage::new(BlockHeight::new(9), BlockHeight::new(11), 900, 1_100);
        assert_eq!(
            validate_timed_backfill(Some(initial), [edge(9, 900)], prepended, true),
            Ok(())
        );
        assert_eq!(
            validate_timed_backfill(Some(initial), [edge(9, 900)], prepended, false),
            Err(CoverageFault::Discontinuous)
        );
        let gap = TimedBackfillCoverage::new(BlockHeight::new(8), BlockHeight::new(11), 800, 1_100);
        assert_eq!(
            validate_timed_backfill(Some(initial), [edge(8, 800)], gap, true),
            Err(CoverageFault::Discontinuous)
        );
        assert_eq!(
            validate_timed_backfill(None, std::iter::empty(), initial, true),
            Err(CoverageFault::EmptyBatch)
        );
    }

    #[test]
    fn tail_endpoint_walks_back_then_forward() -> Result<(), CoverageFault> {
        let present = [10_u32, 11, 13];
        let at = |height: BlockHeight| -> Result<Option<i64>, CoverageFault> {
            Ok(present
                .contains(&height.value())
                .then_some(i64::from(height.value())))
        };
        let shrunk =
            contiguous_tail_endpoint(BlockHeight::new(10), Some(BlockHeight::new(12)), at)?;
        assert_eq!(shrunk, Some((BlockHeight::new(11), 11)));
        let kept = contiguous_tail_endpoint(BlockHeight::new(10), Some(BlockHeight::new(11)), at)?;
        assert_eq!(kept, Some((BlockHeight::new(11), 11)));
        let fresh = contiguous_tail_endpoint(BlockHeight::new(13), None, at)?;
        assert_eq!(fresh, Some((BlockHeight::new(13), 13)));
        Ok(())
    }
}
