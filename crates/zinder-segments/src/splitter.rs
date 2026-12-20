//! Pure, sans-I/O deterministic settled-segment stride splitters.
//!
//! Both `zinder-store` (`RocksDB`) and `zinder-postgres` (`PostgreSQL`) drive
//! segment boundary selection through [`CoreStrideSplitter`] (for paired
//! `ZSHRNG01` and optional `ZSTSUP01` segments) and [`RawStrideSplitter`] (for
//! decoupled `ZSBLKB01` raw-block segments).
//!
//! Rollover decisions depend solely on canonical block metrics and explicit
//! contract constants, never on staging spool budgets, operator tuning knobs,
//! or Zstd compressed output lengths. Every span snaps to the absolute
//! [`aligned_segment_end_height`] grid so both engines and both
//! `RawBlobRetention` modes emit byte-identical `ZSHRNG01` and `ZSTSUP01`
//! objects across all heights.

use thiserror::Error;
use zinder_core::BlockHeight;

use crate::{
    RawBlockCodec, SETTLED_SUPPLEMENT_DEFAULT_CHUNK_BLOCKS, SETTLED_SUPPLEMENT_MAX_CHUNK_BLOCKS,
    SegmentKind, SupplementCompressionCodec, aligned_segment_end_height,
    raw_block::format as raw_format, shielded::format as shielded_format,
    supplement::format as supplement_format,
};

/// Default aligned block stride for settled segments (`4,096` blocks).
pub const DEFAULT_SEGMENT_STRIDE_BLOCKS: u32 = 4_096;

/// Default maximum settled segment size (`128 MiB`) before greedy rollover.
///
/// Sits `4x` under Cloudflare's `512 MiB` cacheable-object ceiling and `2x`
/// under [`HARD_MAX_SETTLED_SEGMENT_BYTES`].
pub const DEFAULT_MAX_SETTLED_SEGMENT_BYTES: u64 = 128 * 1024 * 1024;

/// Hard v1 format admission ceiling (`256 MiB`) for settled segments.
///
/// Readers admit any valid v1 segment up to this byte limit.
pub const HARD_MAX_SETTLED_SEGMENT_BYTES: u64 = 256 * 1024 * 1024;

const ZSTD_BOUND_PER_CHUNK_HEADROOM: u64 = 64;

/// Errors returned when validating a split policy or feeding blocks into a
/// [`CoreStrideSplitter`] or [`RawStrideSplitter`].
#[derive(Clone, Debug, Error, Eq, PartialEq)]
pub enum SegmentSplitError {
    /// Policy configuration violates format bounds.
    #[error("invalid segment split policy: {0}")]
    InvalidPolicy(String),
    /// Incoming block height is not contiguous with the preceding height.
    #[error("non-contiguous block height: expected {}, got {}", expected.value(), actual.value())]
    NonContiguousHeight {
        /// Next expected contiguous height.
        expected: BlockHeight,
        /// Observed incoming block height.
        actual: BlockHeight,
    },
    /// Height arithmetic overflowed `u32`.
    #[error("segment split height arithmetic overflowed at height {}", height.value())]
    HeightOverflow {
        /// Block height at which arithmetic overflowed.
        height: BlockHeight,
    },
    /// A single block alone violates a configured segment byte or entry ceiling.
    #[error(
        "single block at height {} violates {module:?} {limit_name} ({observed} > {limit})",
        height.value()
    )]
    SingleBlockExceedsLimit {
        /// Block height of the oversized block.
        height: BlockHeight,
        /// Segment module whose limit was violated.
        module: SegmentKind,
        /// Name of the violated limit.
        limit_name: &'static str,
        /// Observed single-block size or entry count.
        observed: u64,
        /// Configured ceiling that was exceeded.
        limit: u64,
    },
}

/// Inclusive block-height span `[start_height, end_height]` selected for one
/// settled segment artifact.
#[derive(Clone, Copy, Debug, Eq, Hash, PartialEq)]
pub struct SplitSpan {
    /// First inclusive block height covered by the segment.
    pub start_height: BlockHeight,
    /// Last inclusive block height covered by the segment.
    pub end_height: BlockHeight,
}

impl SplitSpan {
    /// Returns the inclusive number of blocks covered by this span.
    #[must_use]
    pub const fn block_count(self) -> u32 {
        self.end_height
            .value()
            .saturating_sub(self.start_height.value())
            .saturating_add(1)
    }
}

/// Spans emitted by one [`CoreStrideSplitter::push_block`] or
/// [`RawStrideSplitter::push_block`] call.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub struct SplitStep {
    /// Prior accumulated span flushed before accepting the pushed block due to
    /// a byte or transaction-entry rollover.
    pub rollover: Option<SplitSpan>,
    /// Current span completed because the pushed block reached the aligned
    /// stride end height.
    pub completed: Option<SplitSpan>,
}

/// Deterministic per-block metrics for [`CoreStrideSplitter`].
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct CoreBlockSplitMetrics {
    /// Canonical block height.
    pub height: BlockHeight,
    /// Unframed `Slab 0` shielded `CompactBlock` protobuf payload length in bytes.
    pub shielded_payload_bytes: u64,
    /// Uncompressed `ZSTSUP01` block record length in bytes (`0` when supplement is disabled).
    pub supplement_uncompressed_bytes: u64,
}

/// Deterministic per-block metrics for [`RawStrideSplitter`].
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct RawBlockSplitMetrics {
    /// Canonical block height.
    pub height: BlockHeight,
    /// Uncompressed consensus raw block length in bytes.
    pub raw_block_bytes: u64,
    /// Number of transaction slice entries in this block.
    pub raw_tx_entries: u64,
}

/// Policy governing [`CoreStrideSplitter`] rollover and stride alignment.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct CoreSplitPolicy {
    /// Aligned block stride (`DEFAULT_SEGMENT_STRIDE_BLOCKS` by default).
    pub segment_blocks: u32,
    /// Maximum predicted `ZSHRNG01` total segment byte length before rollover.
    pub max_shielded_segment_bytes: u64,
    /// Maximum predicted `ZSTSUP01` total segment byte length before rollover.
    pub max_supplement_segment_bytes: u64,
    /// Whether `ZSTSUP01` supplement segments are paired with `ZSHRNG01`.
    pub include_supplement: bool,
    /// Compression codec for `ZSTSUP01` chunks.
    pub supplement_codec: SupplementCompressionCodec,
    /// Blocks per compressed `ZSTSUP01` chunk (`1..=255`).
    pub supplement_chunk_blocks: u16,
}

impl Default for CoreSplitPolicy {
    fn default() -> Self {
        Self {
            segment_blocks: DEFAULT_SEGMENT_STRIDE_BLOCKS,
            max_shielded_segment_bytes: DEFAULT_MAX_SETTLED_SEGMENT_BYTES,
            max_supplement_segment_bytes: DEFAULT_MAX_SETTLED_SEGMENT_BYTES,
            include_supplement: true,
            supplement_codec: SupplementCompressionCodec::Zstd,
            supplement_chunk_blocks: SETTLED_SUPPLEMENT_DEFAULT_CHUNK_BLOCKS,
        }
    }
}

impl CoreSplitPolicy {
    /// Validates policy bounds against v1 segment format limits.
    ///
    /// # Errors
    ///
    /// Returns [`SegmentSplitError::InvalidPolicy`] when any field is zero or
    /// exceeds hard format ceilings.
    pub fn validate(&self) -> Result<(), SegmentSplitError> {
        if self.segment_blocks == 0 {
            return Err(SegmentSplitError::InvalidPolicy(
                "segment_blocks stride must be positive".to_owned(),
            ));
        }
        if self.max_shielded_segment_bytes == 0
            || self.max_shielded_segment_bytes > HARD_MAX_SETTLED_SEGMENT_BYTES
        {
            return Err(SegmentSplitError::InvalidPolicy(format!(
                "max_shielded_segment_bytes ({}) must be in 1..={HARD_MAX_SETTLED_SEGMENT_BYTES}",
                self.max_shielded_segment_bytes
            )));
        }
        if self.max_supplement_segment_bytes == 0
            || self.max_supplement_segment_bytes > HARD_MAX_SETTLED_SEGMENT_BYTES
        {
            return Err(SegmentSplitError::InvalidPolicy(format!(
                "max_supplement_segment_bytes ({}) must be in 1..={HARD_MAX_SETTLED_SEGMENT_BYTES}",
                self.max_supplement_segment_bytes
            )));
        }
        if self.include_supplement
            && (self.supplement_chunk_blocks == 0
                || self.supplement_chunk_blocks > SETTLED_SUPPLEMENT_MAX_CHUNK_BLOCKS)
        {
            return Err(SegmentSplitError::InvalidPolicy(format!(
                "supplement_chunk_blocks ({}) must be in 1..={SETTLED_SUPPLEMENT_MAX_CHUNK_BLOCKS}",
                self.supplement_chunk_blocks
            )));
        }
        Ok(())
    }
}

/// Policy governing [`RawStrideSplitter`] rollover and stride alignment.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct RawSplitPolicy {
    /// Aligned block stride (`DEFAULT_SEGMENT_STRIDE_BLOCKS` by default).
    pub segment_blocks: u32,
    /// Maximum predicted `ZSBLKB01` total segment byte length before rollover.
    pub max_raw_segment_bytes: u64,
    /// Maximum transaction slice entries per `ZSBLKB01` segment before rollover.
    pub max_raw_tx_entries: u64,
    /// Compression codec for `ZSBLKB01` block frames.
    pub raw_codec: RawBlockCodec,
}

impl Default for RawSplitPolicy {
    fn default() -> Self {
        Self {
            segment_blocks: DEFAULT_SEGMENT_STRIDE_BLOCKS,
            max_raw_segment_bytes: DEFAULT_MAX_SETTLED_SEGMENT_BYTES,
            max_raw_tx_entries: raw_format::MAX_SEGMENT_TX_ENTRIES as u64,
            raw_codec: RawBlockCodec::Zstd,
        }
    }
}

impl RawSplitPolicy {
    /// Validates policy bounds against `ZSBLKB01` v1 format limits.
    ///
    /// # Errors
    ///
    /// Returns [`SegmentSplitError::InvalidPolicy`] when any field is zero or
    /// exceeds hard format ceilings.
    pub fn validate(&self) -> Result<(), SegmentSplitError> {
        if self.segment_blocks == 0 {
            return Err(SegmentSplitError::InvalidPolicy(
                "segment_blocks stride must be positive".to_owned(),
            ));
        }
        if self.max_raw_segment_bytes == 0
            || self.max_raw_segment_bytes > HARD_MAX_SETTLED_SEGMENT_BYTES
        {
            return Err(SegmentSplitError::InvalidPolicy(format!(
                "max_raw_segment_bytes ({}) must be in 1..={HARD_MAX_SETTLED_SEGMENT_BYTES}",
                self.max_raw_segment_bytes
            )));
        }
        let max_txs = raw_format::MAX_SEGMENT_TX_ENTRIES as u64;
        if self.max_raw_tx_entries == 0 || self.max_raw_tx_entries > max_txs {
            return Err(SegmentSplitError::InvalidPolicy(format!(
                "max_raw_tx_entries ({}) must be in 1..={max_txs}",
                self.max_raw_tx_entries
            )));
        }
        Ok(())
    }
}

/// Returns the exact framed `Slab 0` byte length contributed by one shielded block.
#[must_use]
pub const fn shielded_frame_bytes(shielded_payload_bytes: u64) -> u64 {
    shielded_payload_bytes.saturating_add(shielded_format::FRAME_PREFIX_LEN as u64)
}

/// Predicts the exact total byte length of a `ZSHRNG01` segment holding
/// `block_count` blocks whose framed `Slab 0` payloads sum to `slab_bytes`.
#[must_use]
pub const fn predicted_shielded_segment_bytes(block_count: u64, slab_bytes: u64) -> u64 {
    let fixed = (shielded_format::HEADER_LEN + shielded_format::TRAILER_LEN) as u64;
    let row_bytes = block_count.saturating_mul(shielded_format::ROW_INDEX_ENTRY_LEN as u64);
    fixed.saturating_add(slab_bytes).saturating_add(row_bytes)
}

/// Predicts a conservative pre-compression upper bound on the total byte length
/// of a `ZSTSUP01` segment holding `block_count` blocks whose uncompressed
/// block records sum to `uncompressed_bytes`.
///
/// For `Zstd`, uses the deterministic upper bound `len + (len >> 8) + 64 * chunks`.
#[must_use]
pub const fn predicted_supplement_segment_bytes(
    block_count: u64,
    uncompressed_bytes: u64,
    codec: SupplementCompressionCodec,
    chunk_blocks: u16,
) -> u64 {
    let effective_chunk_blocks = if chunk_blocks == 0 {
        1
    } else {
        chunk_blocks as u64
    };
    let chunks = block_count.div_ceil(effective_chunk_blocks);
    let payload_bound = match codec {
        SupplementCompressionCodec::None => uncompressed_bytes,
        SupplementCompressionCodec::Zstd => uncompressed_bytes
            .saturating_add(uncompressed_bytes >> 8)
            .saturating_add(chunks.saturating_mul(ZSTD_BOUND_PER_CHUNK_HEADROOM)),
    };
    let fixed = (supplement_format::HEADER_LEN + supplement_format::TRAILER_LEN) as u64;
    let chunk_index_bytes = chunks.saturating_mul(supplement_format::CHUNK_INDEX_ENTRY_LEN as u64);
    let row_index_bytes = block_count.saturating_mul(supplement_format::ROW_INDEX_ENTRY_LEN as u64);
    fixed
        .saturating_add(payload_bound)
        .saturating_add(chunk_index_bytes)
        .saturating_add(row_index_bytes)
}

/// Predicts a conservative pre-compression upper bound for a `ZSBLKB01` segment.
///
/// Covers `block_count` blocks whose uncompressed consensus raw block bytes sum
/// to `raw_uncompressed_bytes` across `raw_tx_entries` transaction slices.
/// Each block is framed with a 4-byte length prefix and compressed as an
/// independent chunk under `Zstd`, bounded by `len + (len >> 8) + 64 * block_count`.
#[must_use]
pub const fn predicted_raw_segment_bytes(
    block_count: u64,
    raw_uncompressed_bytes: u64,
    raw_tx_entries: u64,
    codec: RawBlockCodec,
) -> u64 {
    let frame_prefixes = block_count.saturating_mul(raw_format::FRAME_PREFIX_LEN as u64);
    let payload_bound = match codec {
        RawBlockCodec::None => raw_uncompressed_bytes,
        RawBlockCodec::Zstd => raw_uncompressed_bytes
            .saturating_add(raw_uncompressed_bytes >> 8)
            .saturating_add(block_count.saturating_mul(ZSTD_BOUND_PER_CHUNK_HEADROOM)),
    };
    let slab_bound = frame_prefixes.saturating_add(payload_bound);
    let fixed = (raw_format::HEADER_LEN + raw_format::TRAILER_LEN) as u64;
    let tx_bytes = raw_tx_entries.saturating_mul(raw_format::TX_SLICE_ENTRY_LEN as u64);
    let row_bytes = block_count.saturating_mul(raw_format::ROW_INDEX_ENTRY_LEN as u64);
    fixed
        .saturating_add(slab_bound)
        .saturating_add(tx_bytes)
        .saturating_add(row_bytes)
}

#[derive(Clone, Copy, Debug)]
struct ActiveCoreSpan {
    start_height: BlockHeight,
    target_end: BlockHeight,
    last_height: BlockHeight,
    block_count: u64,
    shielded_slab_bytes: u64,
    supplement_uncompressed_bytes: u64,
}

/// Deterministic single-pass pre-compression greedy rollover splitter for
/// paired `ZSHRNG01` and optional `ZSTSUP01` settled segments.
#[derive(Clone, Debug)]
pub struct CoreStrideSplitter {
    policy: CoreSplitPolicy,
    last_emitted_end: Option<BlockHeight>,
    active: Option<ActiveCoreSpan>,
}

impl CoreStrideSplitter {
    /// Creates a new splitter governed by `policy`.
    ///
    /// # Errors
    ///
    /// Returns [`SegmentSplitError::InvalidPolicy`] when `policy` violates
    /// format bounds.
    pub fn new(policy: CoreSplitPolicy) -> Result<Self, SegmentSplitError> {
        policy.validate()?;
        Ok(Self {
            policy,
            last_emitted_end: None,
            active: None,
        })
    }

    /// Returns the active [`CoreSplitPolicy`].
    #[must_use]
    pub const fn policy(&self) -> CoreSplitPolicy {
        self.policy
    }

    /// Returns the number of blocks currently buffered in the active span.
    #[must_use]
    pub const fn pending_blocks(&self) -> u64 {
        match self.active {
            Some(span) => span.block_count,
            None => 0,
        }
    }

    /// Feeds the next contiguous block's metrics into the splitter.
    ///
    /// # Errors
    ///
    /// Returns [`SegmentSplitError`] if the height is non-contiguous, overflows
    /// `u32`, or the single block violates a configured segment limit.
    pub fn push_block(
        &mut self,
        metrics: CoreBlockSplitMetrics,
    ) -> Result<SplitStep, SegmentSplitError> {
        self.check_contiguity(metrics.height)?;
        self.check_single_block_fits(metrics)?;

        let frame_bytes = shielded_frame_bytes(metrics.shielded_payload_bytes);
        let sup_bytes = if self.policy.include_supplement {
            metrics.supplement_uncompressed_bytes
        } else {
            0
        };

        let mut step = SplitStep::default();
        if let Some(active) = self.active
            && self.would_overflow(active, frame_bytes, sup_bytes)
        {
            let flushed = SplitSpan {
                start_height: active.start_height,
                end_height: active.last_height,
            };
            self.active = None;
            self.last_emitted_end = Some(flushed.end_height);
            step.rollover = Some(flushed);
        }

        let updated = if let Some(mut active) = self.active {
            active.last_height = metrics.height;
            active.block_count = active.block_count.saturating_add(1);
            active.shielded_slab_bytes = active.shielded_slab_bytes.saturating_add(frame_bytes);
            active.supplement_uncompressed_bytes = active
                .supplement_uncompressed_bytes
                .saturating_add(sup_bytes);
            active
        } else {
            let target_end = aligned_segment_end_height(metrics.height, self.policy.segment_blocks)
                .map_err(|_| SegmentSplitError::HeightOverflow {
                    height: metrics.height,
                })?;
            ActiveCoreSpan {
                start_height: metrics.height,
                target_end,
                last_height: metrics.height,
                block_count: 1,
                shielded_slab_bytes: frame_bytes,
                supplement_uncompressed_bytes: sup_bytes,
            }
        };

        if updated.last_height >= updated.target_end {
            let completed = SplitSpan {
                start_height: updated.start_height,
                end_height: updated.last_height,
            };
            self.active = None;
            self.last_emitted_end = Some(completed.end_height);
            step.completed = Some(completed);
        } else {
            self.active = Some(updated);
        }
        Ok(step)
    }

    /// Flushes any buffered partial span when sealing a non-aligned tail boundary.
    #[must_use]
    pub fn finish_partial(&mut self) -> Option<SplitSpan> {
        let active = self.active.take()?;
        let flushed = SplitSpan {
            start_height: active.start_height,
            end_height: active.last_height,
        };
        self.last_emitted_end = Some(flushed.end_height);
        Some(flushed)
    }

    fn check_contiguity(&self, height: BlockHeight) -> Result<(), SegmentSplitError> {
        let prev = self
            .active
            .map(|span| span.last_height)
            .or(self.last_emitted_end);
        if let Some(prev_height) = prev {
            let expected = prev_height
                .next()
                .ok_or(SegmentSplitError::HeightOverflow {
                    height: prev_height,
                })?;
            if height != expected {
                return Err(SegmentSplitError::NonContiguousHeight {
                    expected,
                    actual: height,
                });
            }
        }
        Ok(())
    }

    fn check_single_block_fits(
        &self,
        metrics: CoreBlockSplitMetrics,
    ) -> Result<(), SegmentSplitError> {
        let frame_bytes = shielded_frame_bytes(metrics.shielded_payload_bytes);
        if frame_bytes > shielded_format::MAX_SLAB_BYTES {
            return Err(SegmentSplitError::SingleBlockExceedsLimit {
                height: metrics.height,
                module: SegmentKind::Shielded,
                limit_name: "max_slab_bytes",
                observed: frame_bytes,
                limit: shielded_format::MAX_SLAB_BYTES,
            });
        }
        let shielded_total = predicted_shielded_segment_bytes(1, frame_bytes);
        if shielded_total > self.policy.max_shielded_segment_bytes {
            return Err(SegmentSplitError::SingleBlockExceedsLimit {
                height: metrics.height,
                module: SegmentKind::Shielded,
                limit_name: "max_shielded_segment_bytes",
                observed: shielded_total,
                limit: self.policy.max_shielded_segment_bytes,
            });
        }
        if self.policy.include_supplement {
            let sup_total = predicted_supplement_segment_bytes(
                1,
                metrics.supplement_uncompressed_bytes,
                self.policy.supplement_codec,
                self.policy.supplement_chunk_blocks,
            );
            if sup_total > self.policy.max_supplement_segment_bytes {
                return Err(SegmentSplitError::SingleBlockExceedsLimit {
                    height: metrics.height,
                    module: SegmentKind::Supplement,
                    limit_name: "max_supplement_segment_bytes",
                    observed: sup_total,
                    limit: self.policy.max_supplement_segment_bytes,
                });
            }
        }
        Ok(())
    }

    fn would_overflow(&self, active: ActiveCoreSpan, frame_bytes: u64, sup_bytes: u64) -> bool {
        let Some(next_blocks) = active.block_count.checked_add(1) else {
            return true;
        };
        let next_slab = active.shielded_slab_bytes.saturating_add(frame_bytes);
        if next_slab > shielded_format::MAX_SLAB_BYTES
            || predicted_shielded_segment_bytes(next_blocks, next_slab)
                > self.policy.max_shielded_segment_bytes
        {
            return true;
        }
        if self.policy.include_supplement {
            let next_sup = active
                .supplement_uncompressed_bytes
                .saturating_add(sup_bytes);
            if predicted_supplement_segment_bytes(
                next_blocks,
                next_sup,
                self.policy.supplement_codec,
                self.policy.supplement_chunk_blocks,
            ) > self.policy.max_supplement_segment_bytes
            {
                return true;
            }
        }
        false
    }
}

#[derive(Clone, Copy, Debug)]
struct ActiveRawSpan {
    start_height: BlockHeight,
    target_end: BlockHeight,
    last_height: BlockHeight,
    block_count: u64,
    raw_uncompressed_bytes: u64,
    raw_tx_entries: u64,
}

/// Deterministic single-pass pre-compression greedy rollover splitter for
/// decoupled `ZSBLKB01` raw-block segments.
#[derive(Clone, Debug)]
pub struct RawStrideSplitter {
    policy: RawSplitPolicy,
    last_emitted_end: Option<BlockHeight>,
    active: Option<ActiveRawSpan>,
}

impl RawStrideSplitter {
    /// Creates a new raw-block splitter governed by `policy`.
    ///
    /// # Errors
    ///
    /// Returns [`SegmentSplitError::InvalidPolicy`] when `policy` violates
    /// format bounds.
    pub fn new(policy: RawSplitPolicy) -> Result<Self, SegmentSplitError> {
        policy.validate()?;
        Ok(Self {
            policy,
            last_emitted_end: None,
            active: None,
        })
    }

    /// Returns the active [`RawSplitPolicy`].
    #[must_use]
    pub const fn policy(&self) -> RawSplitPolicy {
        self.policy
    }

    /// Returns the number of blocks currently buffered in the active span.
    #[must_use]
    pub const fn pending_blocks(&self) -> u64 {
        match self.active {
            Some(span) => span.block_count,
            None => 0,
        }
    }

    /// Feeds the next contiguous block's raw-block metrics into the splitter.
    ///
    /// # Errors
    ///
    /// Returns [`SegmentSplitError`] if the height is non-contiguous, overflows
    /// `u32`, or the single block violates a configured byte or transaction-entry
    /// limit.
    pub fn push_block(
        &mut self,
        metrics: RawBlockSplitMetrics,
    ) -> Result<SplitStep, SegmentSplitError> {
        self.check_contiguity(metrics.height)?;
        self.check_single_block_fits(metrics)?;

        let mut step = SplitStep::default();
        if let Some(active) = self.active
            && self.would_overflow(active, metrics)
        {
            let flushed = SplitSpan {
                start_height: active.start_height,
                end_height: active.last_height,
            };
            self.active = None;
            self.last_emitted_end = Some(flushed.end_height);
            step.rollover = Some(flushed);
        }

        let updated = if let Some(mut active) = self.active {
            active.last_height = metrics.height;
            active.block_count = active.block_count.saturating_add(1);
            active.raw_uncompressed_bytes = active
                .raw_uncompressed_bytes
                .saturating_add(metrics.raw_block_bytes);
            active.raw_tx_entries = active.raw_tx_entries.saturating_add(metrics.raw_tx_entries);
            active
        } else {
            let target_end = aligned_segment_end_height(metrics.height, self.policy.segment_blocks)
                .map_err(|_| SegmentSplitError::HeightOverflow {
                    height: metrics.height,
                })?;
            ActiveRawSpan {
                start_height: metrics.height,
                target_end,
                last_height: metrics.height,
                block_count: 1,
                raw_uncompressed_bytes: metrics.raw_block_bytes,
                raw_tx_entries: metrics.raw_tx_entries,
            }
        };

        if updated.last_height >= updated.target_end {
            let completed = SplitSpan {
                start_height: updated.start_height,
                end_height: updated.last_height,
            };
            self.active = None;
            self.last_emitted_end = Some(completed.end_height);
            step.completed = Some(completed);
        } else {
            self.active = Some(updated);
        }
        Ok(step)
    }

    /// Flushes any buffered partial span when sealing a non-aligned tail boundary.
    #[must_use]
    pub fn finish_partial(&mut self) -> Option<SplitSpan> {
        let active = self.active.take()?;
        let flushed = SplitSpan {
            start_height: active.start_height,
            end_height: active.last_height,
        };
        self.last_emitted_end = Some(flushed.end_height);
        Some(flushed)
    }

    fn check_contiguity(&self, height: BlockHeight) -> Result<(), SegmentSplitError> {
        let prev = self
            .active
            .map(|span| span.last_height)
            .or(self.last_emitted_end);
        if let Some(prev_height) = prev {
            let expected = prev_height
                .next()
                .ok_or(SegmentSplitError::HeightOverflow {
                    height: prev_height,
                })?;
            if height != expected {
                return Err(SegmentSplitError::NonContiguousHeight {
                    expected,
                    actual: height,
                });
            }
        }
        Ok(())
    }

    fn check_single_block_fits(
        &self,
        metrics: RawBlockSplitMetrics,
    ) -> Result<(), SegmentSplitError> {
        if metrics.raw_tx_entries > self.policy.max_raw_tx_entries {
            return Err(SegmentSplitError::SingleBlockExceedsLimit {
                height: metrics.height,
                module: SegmentKind::RawBlock,
                limit_name: "max_raw_tx_entries",
                observed: metrics.raw_tx_entries,
                limit: self.policy.max_raw_tx_entries,
            });
        }
        let raw_total = predicted_raw_segment_bytes(
            1,
            metrics.raw_block_bytes,
            metrics.raw_tx_entries,
            self.policy.raw_codec,
        );
        if raw_total > self.policy.max_raw_segment_bytes {
            return Err(SegmentSplitError::SingleBlockExceedsLimit {
                height: metrics.height,
                module: SegmentKind::RawBlock,
                limit_name: "max_raw_segment_bytes",
                observed: raw_total,
                limit: self.policy.max_raw_segment_bytes,
            });
        }
        Ok(())
    }

    fn would_overflow(&self, active: ActiveRawSpan, metrics: RawBlockSplitMetrics) -> bool {
        let Some(next_blocks) = active.block_count.checked_add(1) else {
            return true;
        };
        if next_blocks > u64::from(raw_format::MAX_SEGMENT_BLOCKS) {
            return true;
        }
        let next_txs = active.raw_tx_entries.saturating_add(metrics.raw_tx_entries);
        if next_txs > self.policy.max_raw_tx_entries {
            return true;
        }
        let next_raw_bytes = active
            .raw_uncompressed_bytes
            .saturating_add(metrics.raw_block_bytes);
        predicted_raw_segment_bytes(next_blocks, next_raw_bytes, next_txs, self.policy.raw_codec)
            > self.policy.max_raw_segment_bytes
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn constants_match_v1_contract() {
        assert_eq!(DEFAULT_SEGMENT_STRIDE_BLOCKS, 4_096);
        assert_eq!(DEFAULT_MAX_SETTLED_SEGMENT_BYTES, 128 * 1024 * 1024);
        assert_eq!(HARD_MAX_SETTLED_SEGMENT_BYTES, 256 * 1024 * 1024);
    }

    #[test]
    fn core_splitter_snaps_to_aligned_grid_from_non_aligned_start() -> Result<(), SegmentSplitError>
    {
        let policy = CoreSplitPolicy {
            segment_blocks: 4,
            ..CoreSplitPolicy::default()
        };
        let mut splitter = CoreStrideSplitter::new(policy)?;
        let mut spans = Vec::new();
        for height in 3..=12 {
            let step = splitter.push_block(CoreBlockSplitMetrics {
                height: BlockHeight::new(height),
                shielded_payload_bytes: 100,
                supplement_uncompressed_bytes: 50,
            })?;
            if let Some(rollover) = step.rollover {
                spans.push(rollover);
            }
            if let Some(completed) = step.completed {
                spans.push(completed);
            }
        }
        assert_eq!(
            spans,
            vec![
                SplitSpan {
                    start_height: BlockHeight::new(3),
                    end_height: BlockHeight::new(4),
                },
                SplitSpan {
                    start_height: BlockHeight::new(5),
                    end_height: BlockHeight::new(8),
                },
                SplitSpan {
                    start_height: BlockHeight::new(9),
                    end_height: BlockHeight::new(12),
                },
            ]
        );
        assert_eq!(splitter.pending_blocks(), 0);
        Ok(())
    }

    #[test]
    fn core_splitter_rolls_over_on_shielded_byte_cap_and_still_snaps_to_stride_end()
    -> Result<(), SegmentSplitError> {
        let one_block = predicted_shielded_segment_bytes(1, shielded_frame_bytes(1_000));
        let two_blocks = predicted_shielded_segment_bytes(2, 2 * shielded_frame_bytes(1_000));
        let policy = CoreSplitPolicy {
            segment_blocks: 4,
            max_shielded_segment_bytes: two_blocks,
            ..CoreSplitPolicy::default()
        };
        assert!(one_block < two_blocks);
        let mut splitter = CoreStrideSplitter::new(policy)?;
        let mut spans = Vec::new();
        for height in 1..=4 {
            let step = splitter.push_block(CoreBlockSplitMetrics {
                height: BlockHeight::new(height),
                shielded_payload_bytes: 1_000,
                supplement_uncompressed_bytes: 64,
            })?;
            if let Some(rollover) = step.rollover {
                spans.push(rollover);
            }
            if let Some(completed) = step.completed {
                spans.push(completed);
            }
        }
        assert_eq!(
            spans,
            vec![
                SplitSpan {
                    start_height: BlockHeight::new(1),
                    end_height: BlockHeight::new(2),
                },
                SplitSpan {
                    start_height: BlockHeight::new(3),
                    end_height: BlockHeight::new(4),
                },
            ]
        );
        Ok(())
    }

    #[test]
    fn raw_splitter_rolls_over_on_tx_entries_and_bytes_independently()
    -> Result<(), SegmentSplitError> {
        let policy = RawSplitPolicy {
            segment_blocks: 4,
            max_raw_segment_bytes: DEFAULT_MAX_SETTLED_SEGMENT_BYTES,
            max_raw_tx_entries: 10,
            raw_codec: RawBlockCodec::Zstd,
        };
        let mut splitter = RawStrideSplitter::new(policy)?;
        let mut spans = Vec::new();
        for height in 1..=4 {
            let step = splitter.push_block(RawBlockSplitMetrics {
                height: BlockHeight::new(height),
                raw_block_bytes: 1_024,
                raw_tx_entries: 6,
            })?;
            if let Some(rollover) = step.rollover {
                spans.push(rollover);
            }
            if let Some(completed) = step.completed {
                spans.push(completed);
            }
        }
        assert_eq!(
            spans,
            vec![
                SplitSpan {
                    start_height: BlockHeight::new(1),
                    end_height: BlockHeight::new(1),
                },
                SplitSpan {
                    start_height: BlockHeight::new(2),
                    end_height: BlockHeight::new(2),
                },
                SplitSpan {
                    start_height: BlockHeight::new(3),
                    end_height: BlockHeight::new(3),
                },
                SplitSpan {
                    start_height: BlockHeight::new(4),
                    end_height: BlockHeight::new(4),
                },
            ]
        );
        Ok(())
    }

    #[test]
    fn oversized_single_block_returns_typed_error_with_height_module_and_limit()
    -> Result<(), SegmentSplitError> {
        let policy = RawSplitPolicy {
            segment_blocks: 4,
            max_raw_segment_bytes: 4_096,
            max_raw_tx_entries: 10,
            raw_codec: RawBlockCodec::Zstd,
        };
        let mut splitter = RawStrideSplitter::new(policy)?;
        let outcome = splitter.push_block(RawBlockSplitMetrics {
            height: BlockHeight::new(42),
            raw_block_bytes: 8_192,
            raw_tx_entries: 1,
        });
        assert!(matches!(
            outcome,
            Err(SegmentSplitError::SingleBlockExceedsLimit {
                height,
                module: SegmentKind::RawBlock,
                limit_name: "max_raw_segment_bytes",
                limit: 4_096,
                ..
            }) if height == BlockHeight::new(42)
        ));
        Ok(())
    }
}
