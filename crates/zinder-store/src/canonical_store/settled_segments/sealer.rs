//! Aligned stride accumulator, unified `CoreStrideSplitter`/`RawStrideSplitter`
//! presplitting, atomic multi-module segment sealing under `.staging/`, and
//! crash-recovery cleanup.

use std::{
    collections::{BTreeMap, BTreeSet},
    fmt,
    fs::File,
    io::{self, BufReader, BufWriter, Read as _, Seek as _, SeekFrom, Write as _},
    path::{Path, PathBuf},
    sync::{Arc, mpsc},
    thread,
};

use parking_lot::Mutex;

use zinder_canonical_facts::{
    CanonicalBlockFacts, CanonicalBlockFactsSequenceDigestBuilder,
    CanonicalBlockFactsSequenceDigestVersion, CanonicalBlockReplayFormatVersion,
    encode_canonical_block_replay,
};
use zinder_core::{BlockHeight, BlockId, CompactBlock, Network, wire::encode_internal_block_hash};
use zinder_segments::{
    CoreBlockSplitMetrics, CoreSplitPolicy, CoreStrideSplitter,
    DEFAULT_MAX_SETTLED_SEGMENT_BYTES as SEGMENTS_DEFAULT_MAX_BYTES, DEFAULT_SEGMENT_STRIDE_BLOCKS,
    RawBlockSplitMetrics, RawSplitPolicy, RawStrideSplitter, SegmentSplitError, SplitStep,
};

use crate::{
    segment_verity,
    settled_raw_block_segment::{
        MAX_RAW_SEGMENT_TX_ENTRIES, RawBlockCodec, RawBlockSegmentIdentity,
        SettledRawBlockSegmentWriter,
    },
    settled_shielded_segment::{SettledShieldedSegmentWriter, ShieldedSegmentIdentity},
    settled_supplement_segment::{
        BlockEnvelopeIdentity, SettledSupplementSegmentWriteOptions,
        SettledSupplementSegmentWriter, SupplementSegmentIdentity, encode_block_record,
    },
};

use super::super::{
    CanonicalSequenceCheckpoint,
    live_tail::{LiveTailBlockRecord, LiveTailRawBlock},
};
use super::{
    EntryKind, SettledSegmentsError, VerifiedDir,
    layout::{
        SEGMENTS_DIR_NAME, SEGMENTS_STAGING_DIR_NAME, SettledSegmentIndexEntry, SettledSegmentKind,
        SettledSegmentModules, format_segment_filename,
    },
};

/// Default number of contiguous blocks sealed per aligned settled segment stride.
pub const DEFAULT_SETTLED_SEGMENT_BLOCKS: u32 = DEFAULT_SEGMENT_STRIDE_BLOCKS;
/// Default sealed segment byte cap (`128 MiB`) across `ZSHRNG01`, `ZSTSUP01`, and `ZSBLKB01`.
pub(crate) const DEFAULT_MAX_SETTLED_SEGMENT_BYTES: u64 = SEGMENTS_DEFAULT_MAX_BYTES;
const DEFAULT_MAX_STAGING_SPOOL_BYTES: u64 = 16 * 1024 * 1024 * 1024;
const MAX_SPOOL_RECORD_BYTES: usize = 64 * 1024 * 1024;
const CORE_SPOOL_HEADER_LEN: usize = 12;
const RAW_SPOOL_HEADER_LEN: usize = 4 + 32 + 32 + 4;
const SPOOL_HASH_CHUNK_BYTES: usize = 64 * 1024;
const TRAILER_DIGEST_LEN: usize = 32;

/// Sealed core and decoupled raw-block segment entries produced by a sealer step.
#[derive(Clone, Debug, Default, Eq, PartialEq)]
pub(crate) struct SealedSegmentBatch {
    /// Sealed core `(ZSHRNG01, optional ZSTSUP01)` entries in ascending height order.
    pub(crate) entries: Vec<SettledSegmentIndexEntry>,
    /// Sealed decoupled `ZSBLKB01` raw-block entries in ascending height order.
    pub(crate) raw_block_entries: Vec<RawBlockSegmentIdentity>,
}

impl SealedSegmentBatch {
    pub(crate) fn extend(&mut self, other: Self) {
        self.entries.extend(other.entries);
        self.raw_block_entries.extend(other.raw_block_entries);
    }
}

/// Sealer configuration controlling stride alignment, compression, and optional modules.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) struct SettledSegmentSealerConfig {
    /// Network identity recorded in segment headers and index entries.
    pub(crate) network: Network,
    /// Schema version of compact block artifacts stored in `ZSHRNG01`/`ZSTSUP01`.
    pub(crate) artifact_schema_version: u16,
    /// Aligned block stride per settled segment (`DEFAULT_SETTLED_SEGMENT_BLOCKS` by default).
    pub(crate) segment_blocks: u32,
    /// Optional external modules enabled alongside `ZSHRNG01`.
    pub(crate) modules: SettledSegmentModules,
    /// Encoding options for `ZSTSUP01` when `modules.supplement` is `true`.
    pub(crate) supplement_options: SettledSupplementSegmentWriteOptions,
    /// Payload codec for `ZSBLKB01` when `modules.raw_bodies` is `true`.
    pub(crate) raw_block_codec: RawBlockCodec,
    /// Hard byte ceiling enforced across one active `.staging/` spool (never triggers a split).
    pub(crate) max_spool_bytes: u64,
    /// Maximum total `ZSHRNG01` segment byte size before presplitting (default `128 MiB`).
    pub(crate) max_shielded_segment_bytes: u64,
    /// Maximum total `ZSTSUP01` segment byte size before presplitting (default `128 MiB`).
    pub(crate) max_supplement_segment_bytes: u64,
    /// Maximum total `ZSBLKB01` segment byte size before presplitting (default `128 MiB`).
    pub(crate) max_raw_segment_bytes: u64,
    /// Explicit ceiling on `ZSBLKB01` transaction slice entries before presplitting.
    pub(crate) max_raw_tx_entries: usize,
}

impl SettledSegmentSealerConfig {
    /// Creates a sealer configuration using the default 4,096-block stride, `Zstd`,
    /// and `128 MiB` total segment byte caps.
    #[must_use]
    pub(crate) fn new(
        network: Network,
        artifact_schema_version: u16,
        modules: SettledSegmentModules,
    ) -> Self {
        Self {
            network,
            artifact_schema_version,
            segment_blocks: DEFAULT_SETTLED_SEGMENT_BLOCKS,
            modules,
            supplement_options: SettledSupplementSegmentWriteOptions::default(),
            raw_block_codec: RawBlockCodec::Zstd,
            max_spool_bytes: DEFAULT_MAX_STAGING_SPOOL_BYTES,
            max_shielded_segment_bytes: DEFAULT_MAX_SETTLED_SEGMENT_BYTES,
            max_supplement_segment_bytes: DEFAULT_MAX_SETTLED_SEGMENT_BYTES,
            max_raw_segment_bytes: DEFAULT_MAX_SETTLED_SEGMENT_BYTES,
            max_raw_tx_entries: MAX_RAW_SEGMENT_TX_ENTRIES,
        }
    }

    #[cfg(test)]
    #[must_use]
    pub(crate) const fn with_segment_blocks(mut self, segment_blocks: u32) -> Self {
        self.segment_blocks = segment_blocks;
        self
    }

    #[cfg(test)]
    #[must_use]
    pub(crate) const fn with_supplement_options(
        mut self,
        supplement_options: SettledSupplementSegmentWriteOptions,
    ) -> Self {
        self.supplement_options = supplement_options;
        self
    }

    #[cfg(test)]
    #[must_use]
    pub(crate) const fn with_raw_block_codec(mut self, raw_block_codec: RawBlockCodec) -> Self {
        self.raw_block_codec = raw_block_codec;
        self
    }

    #[cfg(test)]
    #[must_use]
    pub(crate) const fn with_max_spool_bytes(mut self, max_spool_bytes: u64) -> Self {
        self.max_spool_bytes = max_spool_bytes;
        self
    }

    #[cfg(test)]
    #[must_use]
    pub(crate) const fn with_max_shielded_segment_bytes(
        mut self,
        max_shielded_segment_bytes: u64,
    ) -> Self {
        self.max_shielded_segment_bytes = max_shielded_segment_bytes;
        self
    }

    #[cfg(test)]
    #[must_use]
    pub(crate) const fn with_max_supplement_segment_bytes(
        mut self,
        max_supplement_segment_bytes: u64,
    ) -> Self {
        self.max_supplement_segment_bytes = max_supplement_segment_bytes;
        self
    }

    #[cfg(test)]
    #[must_use]
    pub(crate) const fn with_max_raw_segment_bytes(mut self, max_raw_segment_bytes: u64) -> Self {
        self.max_raw_segment_bytes = max_raw_segment_bytes;
        self
    }

    #[cfg(test)]
    #[must_use]
    pub(crate) const fn with_max_raw_tx_entries(mut self, max_raw_tx_entries: usize) -> Self {
        self.max_raw_tx_entries = max_raw_tx_entries;
        self
    }

    const fn core_split_policy(&self) -> CoreSplitPolicy {
        CoreSplitPolicy {
            segment_blocks: self.segment_blocks,
            max_shielded_segment_bytes: self.max_shielded_segment_bytes,
            max_supplement_segment_bytes: self.max_supplement_segment_bytes,
            include_supplement: self.modules.supplement,
            supplement_codec: self.supplement_options.codec,
            supplement_chunk_blocks: self.supplement_options.chunk_blocks,
        }
    }

    const fn raw_split_policy(&self) -> RawSplitPolicy {
        RawSplitPolicy {
            segment_blocks: self.segment_blocks,
            max_raw_segment_bytes: self.max_raw_segment_bytes,
            max_raw_tx_entries: self.max_raw_tx_entries as u64,
            raw_codec: self.raw_block_codec,
        }
    }

    fn validate(&self) -> Result<(), SettledSegmentsError> {
        if self.max_spool_bytes == 0 {
            return Err(SettledSegmentsError::InvalidLayout(
                "sealer max_spool_bytes budget must be positive".to_owned(),
            ));
        }
        self.core_split_policy()
            .validate()
            .map_err(map_split_error)?;
        self.raw_split_policy()
            .validate()
            .map_err(map_split_error)?;
        Ok(())
    }
}

fn map_split_error(err: SegmentSplitError) -> SettledSegmentsError {
    match err {
        SegmentSplitError::InvalidPolicy(reason) => SettledSegmentsError::InvalidLayout(reason),
        SegmentSplitError::NonContiguousHeight { .. }
        | SegmentSplitError::HeightOverflow { .. } => {
            SettledSegmentsError::ChainLinkage(err.to_string())
        }
        SegmentSplitError::SingleBlockExceedsLimit { .. } => {
            SettledSegmentsError::InvalidFormat(err.to_string())
        }
    }
}

/// One contiguous canonical block supplied to [`SettledSegmentSealer::push_block`].
#[derive(Clone, Debug, Eq, PartialEq)]
pub(crate) struct SettledSegmentBlockInput {
    /// Structured compact block artifact written into `ZSHRNG01`/`ZSTSUP01`.
    pub(crate) compact_block: CompactBlock,
    /// Canonical uncompressed native byte budget tracked in `ZSHRNG01` row index.
    pub(crate) native_bytes: usize,
    /// Full canonical block facts advancing `CanonicalSequenceCheckpoint` and Tag 2 metadata.
    pub(crate) canonical_facts: CanonicalBlockFacts,
    /// Optional raw consensus block payload and tx slices required when `raw_bodies` is enabled.
    pub(crate) raw_block: Option<LiveTailRawBlock>,
}

/// Accumulates contiguous canonical blocks into bounded `.staging/` spools and seals settled segments.
///
/// Advances `CanonicalSequenceCheckpoint` incrementally, presplits core and raw
/// modules independently via [`CoreStrideSplitter`] and [`RawStrideSplitter`],
/// and commits sealed files atomically.
#[derive(Debug)]
pub(crate) struct SettledSegmentSealer {
    accumulator: StrideAccumulator,
}

struct ActiveCoreStrideState {
    start_height: BlockHeight,
    last_block_id: BlockId,
    block_count: usize,
    spool: CoreStagingSpool,
    digest_builder: CanonicalBlockFactsSequenceDigestBuilder,
    retained_count: u64,
    logical_replay_bytes: u64,
}

impl fmt::Debug for ActiveCoreStrideState {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("ActiveCoreStrideState")
            .field("start_height", &self.start_height)
            .field("last_block_id", &self.last_block_id)
            .field("block_count", &self.block_count)
            .field("retained_count", &self.retained_count)
            .field("logical_replay_bytes", &self.logical_replay_bytes)
            .finish_non_exhaustive()
    }
}

struct ActiveRawStrideState {
    start_height: BlockHeight,
    last_block_id: BlockId,
    block_count: usize,
    spool: RawStagingSpool,
}

impl fmt::Debug for ActiveRawStrideState {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("ActiveRawStrideState")
            .field("start_height", &self.start_height)
            .field("last_block_id", &self.last_block_id)
            .field("block_count", &self.block_count)
            .finish_non_exhaustive()
    }
}

struct StrideAccumulator {
    store_root: PathBuf,
    config: SettledSegmentSealerConfig,
    prior_checkpoint: Option<CanonicalSequenceCheckpoint>,
    core_splitter: CoreStrideSplitter,
    raw_splitter: Option<RawStrideSplitter>,
    active_core: Option<ActiveCoreStrideState>,
    active_raw: Option<ActiveRawStrideState>,
    poisoned: bool,
}

impl fmt::Debug for StrideAccumulator {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("StrideAccumulator")
            .field("store_root", &self.store_root)
            .field("config", &self.config)
            .field("prior_checkpoint", &self.prior_checkpoint)
            .field("active_core", &self.active_core)
            .field("active_raw", &self.active_raw)
            .field("poisoned", &self.poisoned)
            .finish_non_exhaustive()
    }
}

impl StrideAccumulator {
    fn new(
        store_root: impl AsRef<Path>,
        config: SettledSegmentSealerConfig,
        prior_checkpoint: Option<CanonicalSequenceCheckpoint>,
    ) -> Result<Self, SettledSegmentsError> {
        config.validate()?;
        if let Some(cp) = prior_checkpoint {
            validate_prior_checkpoint(cp)?;
        }
        let core_splitter =
            CoreStrideSplitter::new(config.core_split_policy()).map_err(map_split_error)?;
        let raw_splitter = config
            .modules
            .raw_bodies
            .then(|| RawStrideSplitter::new(config.raw_split_policy()).map_err(map_split_error))
            .transpose()?;
        let root_path = store_root.as_ref().to_path_buf();
        let _ = VerifiedDir::open_existing_optional(&root_path, &[])?;
        Ok(Self {
            store_root: root_path,
            config,
            prior_checkpoint,
            core_splitter,
            raw_splitter,
            active_core: None,
            active_raw: None,
            poisoned: false,
        })
    }

    const fn pending_len(&self) -> usize {
        let core_pending = match &self.active_core {
            Some(active) => active.block_count,
            None => 0,
        };
        let raw_pending = match &self.active_raw {
            Some(active) => active.block_count,
            None => 0,
        };
        if core_pending >= raw_pending {
            core_pending
        } else {
            raw_pending
        }
    }

    fn poison(&mut self) {
        self.active_core = None;
        self.active_raw = None;
        self.poisoned = true;
    }

    fn push_block_with<FCore, FRaw>(
        &mut self,
        block: &SettledSegmentBlockInput,
        fail_append_for_test: bool,
        mut on_core_ready: FCore,
        mut on_raw_ready: FRaw,
    ) -> Result<(), SettledSegmentsError>
    where
        FCore: FnMut(
            ActiveCoreStrideState,
        ) -> Result<CanonicalSequenceCheckpoint, SettledSegmentsError>,
        FRaw: FnMut(ActiveRawStrideState) -> Result<(), SettledSegmentsError>,
    {
        if self.poisoned {
            return Err(SettledSegmentsError::ChainLinkage(
                "settled segment sealer is poisoned after a post-seal or append failure; reconstruct from the caller's durable checkpoint"
                    .to_owned(),
            ));
        }
        self.validate_incoming_block(block)?;
        let block_id = BlockId::new(
            block.compact_block.height(),
            block.compact_block.block_hash(),
        );
        let prev_hash = block.compact_block.previous_block_hash();
        let checkpoint_step = self.next_incremental_checkpoint(&block.canonical_facts)?;
        let spooled = encode_spool_record(block, &self.config)?;

        let (next_core_splitter, core_step, next_raw_splitter, raw_step) =
            self.plan_split_steps(&spooled)?;
        self.check_spool_budgets(&spooled, core_step, raw_step)?;
        self.core_splitter = next_core_splitter;
        self.raw_splitter = next_raw_splitter;

        let core_outcome = self.apply_core_step(
            block_id,
            checkpoint_step,
            &spooled,
            core_step,
            fail_append_for_test,
            &mut on_core_ready,
        );
        if let Err(err) = core_outcome {
            self.poison();
            return Err(err);
        }
        if let Some(raw_step) = raw_step
            && let Err(err) =
                self.apply_raw_step((block_id, prev_hash), &spooled, raw_step, &mut on_raw_ready)
        {
            self.poison();
            return Err(err);
        }
        Ok(())
    }

    fn check_spool_budgets(
        &self,
        spooled: &SpooledBlockRecord,
        core_step: SplitStep,
        raw_step: Option<SplitStep>,
    ) -> Result<(), SettledSegmentsError> {
        let core_frame =
            16_u64.saturating_add(u64::try_from(spooled.encoded_record.len()).unwrap_or(u64::MAX));
        let core_base = if core_step.rollover.is_some() {
            0
        } else {
            self.active_core
                .as_ref()
                .map_or(0, |active| active.spool.bytes_written)
        };
        if core_base.saturating_add(core_frame) > self.config.max_spool_bytes {
            return Err(SettledSegmentsError::InvalidFormat(format!(
                "settled segment core staging spool would exceed budget ({} + {} > {})",
                core_base, core_frame, self.config.max_spool_bytes
            )));
        }
        if let Some(raw_step) = raw_step {
            let encoded_raw = spooled.encoded_raw_block.as_deref().ok_or_else(|| {
                SettledSegmentsError::ChainLinkage(
                    "raw_bodies module is active but encoded raw block is absent".to_owned(),
                )
            })?;
            let raw_frame =
                4_u64.saturating_add(u64::try_from(encoded_raw.len()).unwrap_or(u64::MAX));
            let raw_base = if raw_step.rollover.is_some() {
                0
            } else {
                self.active_raw
                    .as_ref()
                    .map_or(0, |active| active.spool.bytes_written)
            };
            if raw_base.saturating_add(raw_frame) > self.config.max_spool_bytes {
                return Err(SettledSegmentsError::InvalidFormat(format!(
                    "settled segment raw staging spool would exceed budget ({} + {} > {})",
                    raw_base, raw_frame, self.config.max_spool_bytes
                )));
            }
        }
        Ok(())
    }

    fn plan_split_steps(
        &self,
        spooled: &SpooledBlockRecord,
    ) -> Result<
        (
            CoreStrideSplitter,
            SplitStep,
            Option<RawStrideSplitter>,
            Option<SplitStep>,
        ),
        SettledSegmentsError,
    > {
        let mut next_core = self.core_splitter.clone();
        let core_step = next_core
            .push_block(spooled.core_metrics)
            .map_err(map_split_error)?;
        let (next_raw, raw_step) = if let Some(raw_splitter) = &self.raw_splitter {
            let raw_metrics = spooled.raw_metrics.ok_or_else(|| {
                SettledSegmentsError::ChainLinkage(
                    "raw_bodies module is active but raw split metrics are absent".to_owned(),
                )
            })?;
            let mut cloned = raw_splitter.clone();
            let step = cloned.push_block(raw_metrics).map_err(map_split_error)?;
            (Some(cloned), Some(step))
        } else {
            (None, None)
        };
        Ok((next_core, core_step, next_raw, raw_step))
    }

    #[allow(
        clippy::too_many_arguments,
        reason = "internal helper threads core step state and test-injection flag cleanly"
    )]
    fn apply_core_step<FCore>(
        &mut self,
        block_id: BlockId,
        checkpoint_step: IncrementalCheckpointStep,
        spooled: &SpooledBlockRecord,
        step: SplitStep,
        fail_append_for_test: bool,
        on_core_ready: &mut FCore,
    ) -> Result<(), SettledSegmentsError>
    where
        FCore: FnMut(
            ActiveCoreStrideState,
        ) -> Result<CanonicalSequenceCheckpoint, SettledSegmentsError>,
    {
        if step.rollover.is_some() {
            let prior_active = self.active_core.take().ok_or_else(|| {
                SettledSegmentsError::ChainLinkage(
                    "missing active core stride state on cap presplit".to_owned(),
                )
            })?;
            self.prior_checkpoint = Some(on_core_ready(prior_active)?);
        }
        #[cfg(test)]
        if fail_append_for_test {
            return Err(SettledSegmentsError::Io(io::Error::other(
                "injected post-rollover append failure",
            )));
        }
        #[cfg(not(test))]
        let _ = fail_append_for_test;

        self.append_to_active_core(block_id, checkpoint_step, spooled)?;
        if step.completed.is_some() {
            let active = self.active_core.take().ok_or_else(|| {
                SettledSegmentsError::ChainLinkage(
                    "missing active core stride state on seal".to_owned(),
                )
            })?;
            self.prior_checkpoint = Some(on_core_ready(active)?);
        }
        Ok(())
    }

    fn apply_raw_step<FRaw>(
        &mut self,
        block_link: (BlockId, zinder_core::BlockHash),
        spooled: &SpooledBlockRecord,
        step: SplitStep,
        on_raw_ready: &mut FRaw,
    ) -> Result<(), SettledSegmentsError>
    where
        FRaw: FnMut(ActiveRawStrideState) -> Result<(), SettledSegmentsError>,
    {
        let (block_id, prev_hash) = block_link;
        if step.rollover.is_some() {
            let prior_active = self.active_raw.take().ok_or_else(|| {
                SettledSegmentsError::ChainLinkage(
                    "missing active raw stride state on cap presplit".to_owned(),
                )
            })?;
            on_raw_ready(prior_active)?;
        }
        let encoded_raw = spooled.encoded_raw_block.as_deref().ok_or_else(|| {
            SettledSegmentsError::ChainLinkage(
                "raw_bodies module is active but encoded raw block is absent".to_owned(),
            )
        })?;
        self.append_to_active_raw(block_id, prev_hash, encoded_raw)?;
        if step.completed.is_some() {
            let active = self.active_raw.take().ok_or_else(|| {
                SettledSegmentsError::ChainLinkage(
                    "missing active raw stride state on seal".to_owned(),
                )
            })?;
            on_raw_ready(active)?;
        }
        Ok(())
    }

    fn next_incremental_checkpoint(
        &self,
        facts: &CanonicalBlockFacts,
    ) -> Result<IncrementalCheckpointStep, SettledSegmentsError> {
        let (mut builder, retained_count, logical_replay_bytes) =
            self.active_core.as_ref().map_or_else(
                || init_sequence_accumulator(self.prior_checkpoint),
                |active| {
                    (
                        active.digest_builder.clone(),
                        active.retained_count,
                        active.logical_replay_bytes,
                    )
                },
            );
        let envelope = encode_canonical_block_replay(
            facts,
            CanonicalBlockReplayFormatVersion::CURRENT,
            zinder_canonical_facts::CanonicalBlockFactsDigestVersion::CURRENT,
        )?;
        builder
            .try_append(envelope.reference_digest())
            .map_err(|_| {
                SettledSegmentsError::ChainLinkage(
                    "canonical block sequence count overflow".to_owned(),
                )
            })?;
        let next_retained = retained_count.checked_add(1).ok_or_else(|| {
            SettledSegmentsError::ChainLinkage("retained_block_count overflow".to_owned())
        })?;
        let replay_len = u64::try_from(envelope.as_bytes().len()).map_err(|_| {
            SettledSegmentsError::InvalidFormat("replay envelope length exceeds u64".to_owned())
        })?;
        let next_bytes = logical_replay_bytes
            .checked_add(replay_len)
            .ok_or_else(|| {
                SettledSegmentsError::ChainLinkage("logical_replay_bytes overflow".to_owned())
            })?;
        Ok(IncrementalCheckpointStep {
            digest_builder: builder,
            retained_count: next_retained,
            logical_replay_bytes: next_bytes,
        })
    }

    fn append_to_active_core(
        &mut self,
        block_id: BlockId,
        checkpoint_step: IncrementalCheckpointStep,
        spooled: &SpooledBlockRecord,
    ) -> Result<(), SettledSegmentsError> {
        if self.active_core.is_none() {
            let dirs = prepare_segment_directories(&self.store_root, self.config.modules)?;
            let spool = CoreStagingSpool::create(&dirs.staging, self.config.max_spool_bytes)?;
            let (base_builder, base_retained, base_bytes) =
                init_sequence_accumulator(self.prior_checkpoint);
            self.active_core = Some(ActiveCoreStrideState {
                start_height: block_id.height,
                last_block_id: block_id,
                block_count: 0,
                spool,
                digest_builder: base_builder,
                retained_count: base_retained,
                logical_replay_bytes: base_bytes,
            });
        }
        let Some(active) = self.active_core.as_mut() else {
            return Err(SettledSegmentsError::ChainLinkage(
                "missing active core stride after initialization".to_owned(),
            ));
        };
        if let Err(err) = active
            .spool
            .push_frame(spooled.native_bytes, &spooled.encoded_record)
        {
            self.active_core = None;
            return Err(err);
        }
        active.last_block_id = block_id;
        active.block_count += 1;
        active.digest_builder = checkpoint_step.digest_builder;
        active.retained_count = checkpoint_step.retained_count;
        active.logical_replay_bytes = checkpoint_step.logical_replay_bytes;
        Ok(())
    }

    fn append_to_active_raw(
        &mut self,
        block_id: BlockId,
        prev_hash: zinder_core::BlockHash,
        encoded_raw: &[u8],
    ) -> Result<(), SettledSegmentsError> {
        if self.active_raw.is_none() {
            let dirs = prepare_segment_directories(&self.store_root, self.config.modules)?;
            let spool = RawStagingSpool::create(&dirs.staging, self.config.max_spool_bytes)?;
            self.active_raw = Some(ActiveRawStrideState {
                start_height: block_id.height,
                last_block_id: block_id,
                block_count: 0,
                spool,
            });
        }
        let Some(active) = self.active_raw.as_mut() else {
            return Err(SettledSegmentsError::ChainLinkage(
                "missing active raw stride after initialization".to_owned(),
            ));
        };
        if let Err(err) = active.spool.push_frame(block_id, prev_hash, encoded_raw) {
            self.active_raw = None;
            return Err(err);
        }
        active.last_block_id = block_id;
        active.block_count += 1;
        Ok(())
    }

    fn validate_incoming_block(
        &self,
        block: &SettledSegmentBlockInput,
    ) -> Result<(), SettledSegmentsError> {
        let compact = &block.compact_block;
        let header = &block.canonical_facts.block_header;
        if header.height != compact.height()
            || header.block_hash != compact.block_hash()
            || header.parent_hash != compact.previous_block_hash()
            || header.block_time != i64::from(compact.time())
        {
            return Err(SettledSegmentsError::ChainLinkage(format!(
                "canonical_facts header disagrees with compact block at height {}",
                compact.height().value()
            )));
        }
        if let Some(prev_id) = self.last_committed_or_pending_block_id() {
            let expected_height = prev_id.height.value().checked_add(1).ok_or_else(|| {
                SettledSegmentsError::ChainLinkage("block height overflow".to_owned())
            })?;
            if compact.height().value() != expected_height
                || compact.previous_block_hash() != prev_id.hash
            {
                return Err(SettledSegmentsError::ChainLinkage(format!(
                    "non-contiguous block {} with parent {:?}",
                    compact.height().value(),
                    compact.previous_block_hash()
                )));
            }
        }
        validate_compact_facts_alignment(compact, &block.canonical_facts)?;
        validate_raw_input(
            &block.canonical_facts,
            block.raw_block.as_ref(),
            self.config.modules,
        )
    }

    fn last_committed_or_pending_block_id(&self) -> Option<BlockId> {
        self.active_core
            .as_ref()
            .map(|active| active.last_block_id)
            .or_else(|| {
                self.prior_checkpoint
                    .map(CanonicalSequenceCheckpoint::through)
            })
    }
}

impl SettledSegmentSealer {
    /// Creates a new sealer rooted at `store_root`, optionally resuming after `prior_checkpoint`.
    pub(crate) fn new(
        store_root: impl AsRef<Path>,
        config: SettledSegmentSealerConfig,
        prior_checkpoint: Option<CanonicalSequenceCheckpoint>,
    ) -> Result<Self, SettledSegmentsError> {
        Ok(Self {
            accumulator: StrideAccumulator::new(store_root, config, prior_checkpoint)?,
        })
    }

    /// Returns the number of unsealed blocks currently staged for the active stride.
    #[must_use]
    pub(crate) const fn pending_len(&self) -> usize {
        self.accumulator.pending_len()
    }

    #[cfg(test)]
    #[must_use]
    pub(crate) const fn prior_checkpoint(&self) -> Option<CanonicalSequenceCheckpoint> {
        self.accumulator.prior_checkpoint
    }

    #[cfg(test)]
    #[must_use]
    pub(crate) const fn is_poisoned(&self) -> bool {
        self.accumulator.poisoned
    }

    /// Pushes the next contiguous canonical block. Returns zero or more sealed
    /// core and decoupled raw-block segment entries whenever the block completes
    /// an aligned stride or triggers a deterministic cap rollover.
    #[allow(
        clippy::needless_pass_by_value,
        reason = "Ingest API accepts SettledSegmentBlockInput by value."
    )]
    pub(crate) fn push_block(
        &mut self,
        block: SettledSegmentBlockInput,
    ) -> Result<SealedSegmentBatch, SettledSegmentsError> {
        self.push_block_internal(&block, false)
    }

    #[cfg(test)]
    #[allow(
        clippy::needless_pass_by_value,
        reason = "Test helper mirrors push_block ownership signature."
    )]
    pub(crate) fn push_block_with_injected_append_failure(
        &mut self,
        block: SettledSegmentBlockInput,
    ) -> Result<SealedSegmentBatch, SettledSegmentsError> {
        self.push_block_internal(&block, true)
    }

    fn push_block_internal(
        &mut self,
        block: &SettledSegmentBlockInput,
        fail_append_for_test: bool,
    ) -> Result<SealedSegmentBatch, SettledSegmentsError> {
        let store_root = self.accumulator.store_root.clone();
        let config = self.accumulator.config;
        let mut sealed = SealedSegmentBatch::default();
        self.accumulator.push_block_with(
            block,
            fail_append_for_test,
            |active| {
                let entry = seal_core_stride_in_root(&store_root, &config, active)?;
                let checkpoint = entry.end_sequence_checkpoint;
                sealed.entries.push(entry);
                Ok(checkpoint)
            },
            |active| {
                let raw_id = seal_raw_stride_in_root(&store_root, &config, active)?;
                sealed.raw_block_entries.push(raw_id);
                Ok(())
            },
        )?;
        Ok(sealed)
    }
}

enum BulkSealJob {
    Core {
        seq: usize,
        active: ActiveCoreStrideState,
    },
    Raw {
        seq: usize,
        active: ActiveRawStrideState,
    },
}

enum BulkSealOutcome {
    Core(
        usize,
        Result<Box<SettledSegmentIndexEntry>, SettledSegmentsError>,
    ),
    Raw(usize, Result<RawBlockSegmentIdentity, SettledSegmentsError>),
}

/// Bounded multi-threaded settled-segment sealer (`2..=4` workers) preserving strict
/// ascending height ordering across both core and decoupled raw-block streams.
#[derive(Debug)]
pub(crate) struct BulkSegmentSealer {
    accumulator: StrideAccumulator,
    dispatch_tx: Option<mpsc::SyncSender<BulkSealJob>>,
    result_rx: mpsc::Receiver<BulkSealOutcome>,
    workers: Vec<thread::JoinHandle<()>>,
    next_core_dispatch_seq: usize,
    next_core_emit_seq: usize,
    completed_core: BTreeMap<usize, Result<SettledSegmentIndexEntry, SettledSegmentsError>>,
    next_raw_dispatch_seq: usize,
    next_raw_emit_seq: usize,
    completed_raw: BTreeMap<usize, Result<RawBlockSegmentIdentity, SettledSegmentsError>>,
    worker_panic: bool,
}

impl BulkSegmentSealer {
    /// Creates a bounded multi-threaded sealer (`2..=4` workers) rooted at `store_root`.
    pub(crate) fn new(
        store_root: impl AsRef<Path>,
        config: SettledSegmentSealerConfig,
        prior_checkpoint: Option<CanonicalSequenceCheckpoint>,
    ) -> Result<Self, SettledSegmentsError> {
        let workers = thread::available_parallelism().map_or(2, |count| count.get().clamp(2, 4));
        Self::new_with_worker_count(store_root, config, prior_checkpoint, workers)
    }

    pub(crate) fn new_with_worker_count(
        store_root: impl AsRef<Path>,
        config: SettledSegmentSealerConfig,
        prior_checkpoint: Option<CanonicalSequenceCheckpoint>,
        requested_workers: usize,
    ) -> Result<Self, SettledSegmentsError> {
        let worker_count = requested_workers.clamp(2, 4);
        let accumulator = StrideAccumulator::new(store_root, config, prior_checkpoint)?;
        let _ = prepare_segment_directories(&accumulator.store_root, config.modules)?;
        let (dispatch_tx, work_rx) = mpsc::sync_channel::<BulkSealJob>(worker_count * 2);
        let (result_tx, result_rx) = mpsc::channel::<BulkSealOutcome>();
        let shared_rx = Arc::new(Mutex::new(work_rx));
        let mut workers = Vec::with_capacity(worker_count);
        for idx in 0..worker_count {
            let worker_rx = Arc::clone(&shared_rx);
            let worker_tx = result_tx.clone();
            let root = accumulator.store_root.clone();
            let handle = thread::Builder::new()
                .name(format!("zinder-bulk-sealer-{idx}"))
                .spawn(move || run_bulk_worker(&root, &config, &worker_rx, &worker_tx))
                .map_err(|err| {
                    SettledSegmentsError::Io(io::Error::other(format!(
                        "failed spawning bulk segment sealer worker {idx}: {err}"
                    )))
                })?;
            workers.push(handle);
        }
        Ok(Self {
            accumulator,
            dispatch_tx: Some(dispatch_tx),
            result_rx,
            workers,
            next_core_dispatch_seq: 0,
            next_core_emit_seq: 0,
            completed_core: BTreeMap::new(),
            next_raw_dispatch_seq: 0,
            next_raw_emit_seq: 0,
            completed_raw: BTreeMap::new(),
            worker_panic: false,
        })
    }

    #[cfg(test)]
    #[must_use]
    pub(crate) fn worker_count(&self) -> usize {
        self.workers.len()
    }

    /// Returns the number of unsealed blocks currently staged in the active stride.
    #[must_use]
    pub(crate) const fn pending_len(&self) -> usize {
        self.accumulator.pending_len()
    }

    /// Pushes one contiguous block, dispatching completed core/raw spans to workers
    /// under backpressure and returning any contiguous prefix of newly completed entries.
    #[allow(
        clippy::needless_pass_by_value,
        reason = "Bulk ingest API takes ownership matching SettledSegmentSealer::push_block."
    )]
    pub(crate) fn push_block(
        &mut self,
        block: SettledSegmentBlockInput,
    ) -> Result<SealedSegmentBatch, SettledSegmentsError> {
        let mut emitted = SealedSegmentBatch::default();
        self.poll_ready(&mut emitted)?;
        let dispatch_tx = self.dispatch_tx.as_ref().ok_or_else(|| {
            SettledSegmentsError::ChainLinkage(
                "bulk segment sealer channel closed after failure or finish".to_owned(),
            )
        })?;
        let next_core_seq = &mut self.next_core_dispatch_seq;
        let next_raw_seq = &mut self.next_raw_dispatch_seq;
        let outcome = self.accumulator.push_block_with(
            &block,
            false,
            |active| {
                let checkpoint = checkpoint_from_active(&active);
                let seq = *next_core_seq;
                *next_core_seq += 1;
                dispatch_tx
                    .send(BulkSealJob::Core { seq, active })
                    .map_err(|_| {
                        SettledSegmentsError::Io(io::Error::other(
                            "bulk segment sealer worker exited",
                        ))
                    })?;
                Ok(checkpoint)
            },
            |active| {
                let seq = *next_raw_seq;
                *next_raw_seq += 1;
                dispatch_tx
                    .send(BulkSealJob::Raw { seq, active })
                    .map_err(|_| {
                        SettledSegmentsError::Io(io::Error::other(
                            "bulk segment sealer worker exited",
                        ))
                    })?;
                Ok(())
            },
        );
        if let Err(err) = outcome {
            self.shutdown_workers();
            return Err(err);
        }
        self.poll_ready(&mut emitted)?;
        Ok(emitted)
    }

    /// Drains all in-flight sealing jobs, joins all worker threads cleanly, and returns
    /// remaining sorted entries (or the earliest-stride failure).
    pub(crate) fn finish(mut self) -> Result<SealedSegmentBatch, SettledSegmentsError> {
        self.shutdown_workers();
        let mut emitted = SealedSegmentBatch::default();
        self.poll_ready(&mut emitted)?;
        if self.worker_panic {
            return Err(SettledSegmentsError::Io(io::Error::other(
                "bulk segment sealer worker panicked",
            )));
        }
        if self.next_core_emit_seq < self.next_core_dispatch_seq {
            return Err(SettledSegmentsError::Io(io::Error::other(format!(
                "bulk segment sealer missing completion for core stride {}",
                self.next_core_emit_seq
            ))));
        }
        if self.next_raw_emit_seq < self.next_raw_dispatch_seq {
            return Err(SettledSegmentsError::Io(io::Error::other(format!(
                "bulk segment sealer missing completion for raw stride {}",
                self.next_raw_emit_seq
            ))));
        }
        if self.accumulator.poisoned {
            return Err(SettledSegmentsError::ChainLinkage(
                "bulk segment sealer entered poisoned state prior to finish".to_owned(),
            ));
        }
        if self.accumulator.pending_len() != 0 {
            return Err(SettledSegmentsError::ChainLinkage(
                "bulk segment sealer finished with unsealed trailing blocks".to_owned(),
            ));
        }
        Ok(emitted)
    }

    fn poll_ready(&mut self, emitted: &mut SealedSegmentBatch) -> Result<(), SettledSegmentsError> {
        for outcome in self.result_rx.try_iter() {
            match outcome {
                BulkSealOutcome::Core(seq, res) => {
                    self.completed_core.insert(seq, res.map(|boxed| *boxed));
                }
                BulkSealOutcome::Raw(seq, res) => {
                    self.completed_raw.insert(seq, res);
                }
            }
        }
        while let Some(outcome) = self.completed_core.remove(&self.next_core_emit_seq) {
            self.next_core_emit_seq += 1;
            match outcome {
                Ok(entry) => emitted.entries.push(entry),
                Err(err) => {
                    self.accumulator.poison();
                    self.shutdown_workers();
                    return Err(err);
                }
            }
        }
        while let Some(outcome) = self.completed_raw.remove(&self.next_raw_emit_seq) {
            self.next_raw_emit_seq += 1;
            match outcome {
                Ok(raw_id) => emitted.raw_block_entries.push(raw_id),
                Err(err) => {
                    self.accumulator.poison();
                    self.shutdown_workers();
                    return Err(err);
                }
            }
        }
        Ok(())
    }

    fn shutdown_workers(&mut self) {
        drop(self.dispatch_tx.take());
        for handle in self.workers.drain(..) {
            if handle.join().is_err() {
                self.worker_panic = true;
            }
        }
    }
}

impl Drop for BulkSegmentSealer {
    fn drop(&mut self) {
        self.shutdown_workers();
    }
}

fn run_bulk_worker(
    store_root: &Path,
    config: &SettledSegmentSealerConfig,
    work_rx: &Mutex<mpsc::Receiver<BulkSealJob>>,
    result_tx: &mpsc::Sender<BulkSealOutcome>,
) {
    loop {
        let maybe_job = {
            let guard = work_rx.lock();
            guard.recv()
        };
        let Ok(job) = maybe_job else {
            break;
        };
        let outcome = match job {
            BulkSealJob::Core { seq, active } => BulkSealOutcome::Core(
                seq,
                seal_core_stride_in_root(store_root, config, active).map(Box::new),
            ),
            BulkSealJob::Raw { seq, active } => {
                BulkSealOutcome::Raw(seq, seal_raw_stride_in_root(store_root, config, active))
            }
        };
        if result_tx.send(outcome).is_err() {
            break;
        }
    }
}

fn checkpoint_from_active(active: &ActiveCoreStrideState) -> CanonicalSequenceCheckpoint {
    CanonicalSequenceCheckpoint::from_admitted_parts(
        active.last_block_id,
        active.retained_count,
        active.digest_builder.clone().finish(),
        active.logical_replay_bytes,
    )
}

fn seal_core_stride_in_root(
    store_root: &Path,
    config: &SettledSegmentSealerConfig,
    active: ActiveCoreStrideState,
) -> Result<SettledSegmentIndexEntry, SettledSegmentsError> {
    if active.block_count == 0 {
        return Err(SettledSegmentsError::ChainLinkage(
            "cannot seal empty pending core stride".to_owned(),
        ));
    }
    let dirs = prepare_segment_directories(store_root, config.modules)?;
    let staged = stage_core_stride_files(&dirs.staging, config, active)?;
    let end_checkpoint = staged.end_checkpoint;
    promote_staged_core_stride(
        &dirs,
        staged.start_height,
        staged.end_block,
        &staged,
        end_checkpoint,
    )
}

fn seal_raw_stride_in_root(
    store_root: &Path,
    config: &SettledSegmentSealerConfig,
    active: ActiveRawStrideState,
) -> Result<RawBlockSegmentIdentity, SettledSegmentsError> {
    if active.block_count == 0 {
        return Err(SettledSegmentsError::ChainLinkage(
            "cannot seal empty pending raw stride".to_owned(),
        ));
    }
    let dirs = prepare_segment_directories(store_root, config.modules)?;
    let raw_dir = dirs.raw_block.as_ref().ok_or_else(|| {
        SettledSegmentsError::InvalidLayout(
            "raw_block directory missing while sealing raw block segment".to_owned(),
        )
    })?;
    let staged = stage_raw_stride_file(&dirs.staging, config, active)?;
    let mut cleanup = StagingCleanupGuard::new();
    cleanup.track(&dirs.staging, staged.staged_name.clone())?;
    let final_name = format_segment_filename(
        SettledSegmentKind::RawBlock,
        staged.identity.start_height,
        staged.identity.end_block.height,
    )?;
    promote_single_file(
        &dirs.staging,
        raw_dir,
        &staged.staged_name,
        &final_name,
        staged.identity.sha256,
    )?;
    cleanup.disarm();
    dirs.staging.sync()?;
    Ok(staged.identity)
}

/// Removes orphaned temporary files in `<store_root>/segments/.staging/` on reopen recovery,
/// refusing any symlinks or non-regular entries.
pub(crate) fn cleanup_stale_staging_files(
    store_root: &Path,
) -> Result<usize, SettledSegmentsError> {
    let Some(root_dir) = VerifiedDir::open_existing_optional(store_root, &[])? else {
        return Ok(0);
    };
    let Some(segments_dir) = root_dir.open_child_dir_optional(SEGMENTS_DIR_NAME)? else {
        return Ok(0);
    };
    let Some(staging_dir) = segments_dir.open_child_dir_optional(SEGMENTS_STAGING_DIR_NAME)? else {
        return Ok(0);
    };
    let mut removed = 0_usize;
    for entry_name in staging_dir.list_entry_names()? {
        if staging_dir.stat_entry_nofollow(&entry_name)? != Some(EntryKind::RegularFile) {
            return Err(SettledSegmentsError::InvalidLayout(format!(
                "refusing non-regular entry {entry_name:?} inside segments/.staging"
            )));
        }
        staging_dir.unlink_file(&entry_name)?;
        removed += 1;
    }
    if removed > 0 {
        staging_dir.sync()?;
    }
    Ok(removed)
}

/// Removes orphaned segment files inside `<store_root>/segments/{shielded,supplement,raw_block}`
/// that are not present in `admitted_entries` or `admitted_raw_entries`, refusing symlinks or
/// non-regular entries.
pub(crate) fn cleanup_unreferenced_segment_files(
    store_root: &Path,
    admitted_entries: &[SettledSegmentIndexEntry],
    admitted_raw_entries: &[RawBlockSegmentIdentity],
) -> Result<usize, SettledSegmentsError> {
    let Some(root_dir) = VerifiedDir::open_existing_optional(store_root, &[])? else {
        return Ok(0);
    };
    let Some(segments_dir) = root_dir.open_child_dir_optional(SEGMENTS_DIR_NAME)? else {
        return Ok(0);
    };
    let [keep_shielded, keep_supplement, keep_raw] =
        collect_admitted_filenames(admitted_entries, admitted_raw_entries)?;
    let dirs = [
        (SettledSegmentKind::Shielded, &keep_shielded),
        (SettledSegmentKind::Supplement, &keep_supplement),
        (SettledSegmentKind::RawBlock, &keep_raw),
    ];
    let mut total_removed = 0_usize;
    for (kind, keep_names) in dirs {
        let Some(target_dir) = segments_dir.open_child_dir_optional(kind.subdir_name())? else {
            continue;
        };
        let mut removed = 0_usize;
        for entry_name in target_dir.list_entry_names()? {
            if target_dir.stat_entry_nofollow(&entry_name)? != Some(EntryKind::RegularFile) {
                return Err(SettledSegmentsError::InvalidLayout(format!(
                    "refusing non-regular entry {entry_name:?} inside segments/{}",
                    kind.subdir_name()
                )));
            }
            if keep_names.contains(&entry_name) {
                continue;
            }
            target_dir.unlink_file(&entry_name)?;
            removed += 1;
        }
        if removed > 0 {
            target_dir.sync()?;
        }
        total_removed = total_removed.saturating_add(removed);
    }
    Ok(total_removed)
}

fn collect_admitted_filenames(
    admitted_entries: &[SettledSegmentIndexEntry],
    admitted_raw_entries: &[RawBlockSegmentIdentity],
) -> Result<[BTreeSet<String>; 3], SettledSegmentsError> {
    let mut shielded = BTreeSet::new();
    let mut supplement = BTreeSet::new();
    let mut raw_block = BTreeSet::new();
    for entry in admitted_entries {
        entry.validate()?;
        let start = entry.start_height;
        let end = entry.end_block.height;
        shielded.insert(format_segment_filename(
            SettledSegmentKind::Shielded,
            start,
            end,
        )?);
        if entry.has_supplement {
            supplement.insert(format_segment_filename(
                SettledSegmentKind::Supplement,
                start,
                end,
            )?);
        }
    }
    for raw_entry in admitted_raw_entries {
        let _ = raw_entry.block_count()?;
        raw_block.insert(format_segment_filename(
            SettledSegmentKind::RawBlock,
            raw_entry.start_height,
            raw_entry.end_block.height,
        )?);
    }
    Ok([shielded, supplement, raw_block])
}

struct IncrementalCheckpointStep {
    digest_builder: CanonicalBlockFactsSequenceDigestBuilder,
    retained_count: u64,
    logical_replay_bytes: u64,
}

struct CoreStagingSpool {
    staging_dir: VerifiedDir,
    temp_name: String,
    writer: Option<BufWriter<File>>,
    bytes_written: u64,
    max_bytes: u64,
}

impl CoreStagingSpool {
    fn create(staging_dir: &VerifiedDir, max_bytes: u64) -> Result<Self, SettledSegmentsError> {
        let (temp_name, temp_file) = staging_dir.create_temp_file("core-spool")?;
        Ok(Self {
            staging_dir: staging_dir.try_clone()?,
            temp_name,
            writer: Some(BufWriter::new(temp_file)),
            bytes_written: 0,
            max_bytes,
        })
    }

    fn push_frame(
        &mut self,
        native_bytes: usize,
        encoded_record: &[u8],
    ) -> Result<(), SettledSegmentsError> {
        let record_len_u32 = u32::try_from(encoded_record.len()).map_err(|_| {
            SettledSegmentsError::InvalidFormat("spool record length exceeds u32".to_owned())
        })?;
        let native_u64 = u64::try_from(native_bytes).map_err(|_| {
            SettledSegmentsError::InvalidFormat("native_bytes exceeds u64".to_owned())
        })?;
        let frame_bytes = u64::try_from(CORE_SPOOL_HEADER_LEN)
            .ok()
            .and_then(|hdr| hdr.checked_add(u64::from(record_len_u32)))
            .ok_or_else(|| {
                SettledSegmentsError::InvalidFormat(
                    "core spool frame byte count overflow".to_owned(),
                )
            })?;
        let next_bytes = self.bytes_written.checked_add(frame_bytes).ok_or_else(|| {
            SettledSegmentsError::InvalidFormat("core staging spool byte total overflow".to_owned())
        })?;
        if next_bytes > self.max_bytes {
            return Err(SettledSegmentsError::InvalidFormat(format!(
                "staging spool bytes ({next_bytes}) exceed configured budget ({})",
                self.max_bytes
            )));
        }
        let mut writer = self.writer.take().ok_or_else(|| {
            SettledSegmentsError::Io(io::Error::other("core staging spool writer poisoned"))
        })?;
        writer.write_all(&record_len_u32.to_be_bytes())?;
        writer.write_all(&native_u64.to_be_bytes())?;
        writer.write_all(encoded_record)?;
        self.writer = Some(writer);
        self.bytes_written = next_bytes;
        Ok(())
    }

    fn into_reader(mut self) -> Result<CoreSpoolReader, SettledSegmentsError> {
        let writer = self.writer.take().ok_or_else(|| {
            SettledSegmentsError::Io(io::Error::other("core staging spool writer poisoned"))
        })?;
        let mut file = writer
            .into_inner()
            .map_err(io::IntoInnerError::into_error)?;
        file.seek(SeekFrom::Start(0))?;
        let staging_dir = self.staging_dir.try_clone()?;
        let temp_name = std::mem::take(&mut self.temp_name);
        Ok(CoreSpoolReader {
            staging_dir,
            temp_name,
            reader: Some(BufReader::new(file)),
        })
    }
}

impl Drop for CoreStagingSpool {
    fn drop(&mut self) {
        drop(self.writer.take());
        if !self.temp_name.is_empty() {
            let _ = self.staging_dir.unlink_file(&self.temp_name);
        }
    }
}

struct CoreSpoolReader {
    staging_dir: VerifiedDir,
    temp_name: String,
    reader: Option<BufReader<File>>,
}

impl CoreSpoolReader {
    fn read_next_frame(&mut self) -> Result<(usize, LiveTailBlockRecord), SettledSegmentsError> {
        let Some(reader) = self.reader.as_mut() else {
            return Err(SettledSegmentsError::Io(io::Error::other(
                "core spool stream reader already closed",
            )));
        };
        let mut hdr = [0_u8; CORE_SPOOL_HEADER_LEN];
        reader.read_exact(&mut hdr)?;
        let record_len = usize::try_from(u32::from_be_bytes([hdr[0], hdr[1], hdr[2], hdr[3]]))
            .map_err(|_| {
                SettledSegmentsError::InvalidFormat("spool record length exceeds usize".to_owned())
            })?;
        if record_len > MAX_SPOOL_RECORD_BYTES {
            return Err(SettledSegmentsError::InvalidFormat(format!(
                "core spool frame length ({record_len}) exceeds limit {MAX_SPOOL_RECORD_BYTES}"
            )));
        }
        let native_u64 = u64::from_be_bytes([
            hdr[4], hdr[5], hdr[6], hdr[7], hdr[8], hdr[9], hdr[10], hdr[11],
        ]);
        let native_bytes = usize::try_from(native_u64).map_err(|_| {
            SettledSegmentsError::InvalidFormat("spooled native_bytes exceeds usize".to_owned())
        })?;
        let mut payload = vec![0_u8; record_len];
        reader.read_exact(&mut payload)?;
        let record = LiveTailBlockRecord::decode_v1(&payload)?;
        Ok((native_bytes, record))
    }

    fn finish_eof(mut self) -> Result<(), SettledSegmentsError> {
        let Some(reader) = self.reader.as_mut() else {
            return Err(SettledSegmentsError::Io(io::Error::other(
                "core spool stream reader already closed",
            )));
        };
        let mut extra = [0_u8; 1];
        if reader.read(&mut extra)? != 0 {
            return Err(SettledSegmentsError::InvalidFormat(
                "core staging spool contains unexpected trailing bytes".to_owned(),
            ));
        }
        drop(self.reader.take());
        if !self.temp_name.is_empty() {
            let name = std::mem::take(&mut self.temp_name);
            let _ = self.staging_dir.unlink_file(&name);
        }
        Ok(())
    }
}

impl Drop for CoreSpoolReader {
    fn drop(&mut self) {
        drop(self.reader.take());
        if !self.temp_name.is_empty() {
            let _ = self.staging_dir.unlink_file(&self.temp_name);
        }
    }
}

struct RawStagingSpool {
    staging_dir: VerifiedDir,
    temp_name: String,
    writer: Option<BufWriter<File>>,
    bytes_written: u64,
    max_bytes: u64,
}

impl RawStagingSpool {
    fn create(staging_dir: &VerifiedDir, max_bytes: u64) -> Result<Self, SettledSegmentsError> {
        let (temp_name, temp_file) = staging_dir.create_temp_file("raw-spool")?;
        Ok(Self {
            staging_dir: staging_dir.try_clone()?,
            temp_name,
            writer: Some(BufWriter::new(temp_file)),
            bytes_written: 0,
            max_bytes,
        })
    }

    fn push_frame(
        &mut self,
        block_id: BlockId,
        prev_hash: zinder_core::BlockHash,
        encoded_raw: &[u8],
    ) -> Result<(), SettledSegmentsError> {
        let raw_len_u32 = u32::try_from(encoded_raw.len()).map_err(|_| {
            SettledSegmentsError::InvalidFormat("spool raw block length exceeds u32".to_owned())
        })?;
        let frame_bytes = u64::try_from(RAW_SPOOL_HEADER_LEN)
            .ok()
            .and_then(|hdr| hdr.checked_add(u64::from(raw_len_u32)))
            .ok_or_else(|| {
                SettledSegmentsError::InvalidFormat(
                    "raw spool frame byte count overflow".to_owned(),
                )
            })?;
        let next_bytes = self.bytes_written.checked_add(frame_bytes).ok_or_else(|| {
            SettledSegmentsError::InvalidFormat("raw staging spool byte total overflow".to_owned())
        })?;
        if next_bytes > self.max_bytes {
            return Err(SettledSegmentsError::InvalidFormat(format!(
                "raw staging spool bytes ({next_bytes}) exceed configured budget ({})",
                self.max_bytes
            )));
        }
        let mut writer = self.writer.take().ok_or_else(|| {
            SettledSegmentsError::Io(io::Error::other("raw staging spool writer poisoned"))
        })?;
        writer.write_all(&block_id.height.value().to_be_bytes())?;
        writer.write_all(&encode_internal_block_hash(block_id.hash))?;
        writer.write_all(&encode_internal_block_hash(prev_hash))?;
        writer.write_all(&raw_len_u32.to_be_bytes())?;
        writer.write_all(encoded_raw)?;
        self.writer = Some(writer);
        self.bytes_written = next_bytes;
        Ok(())
    }

    fn into_reader(mut self) -> Result<RawSpoolReader, SettledSegmentsError> {
        let writer = self.writer.take().ok_or_else(|| {
            SettledSegmentsError::Io(io::Error::other("raw staging spool writer poisoned"))
        })?;
        let mut file = writer
            .into_inner()
            .map_err(io::IntoInnerError::into_error)?;
        file.seek(SeekFrom::Start(0))?;
        let staging_dir = self.staging_dir.try_clone()?;
        let temp_name = std::mem::take(&mut self.temp_name);
        Ok(RawSpoolReader {
            staging_dir,
            temp_name,
            reader: Some(BufReader::new(file)),
        })
    }
}

impl Drop for RawStagingSpool {
    fn drop(&mut self) {
        drop(self.writer.take());
        if !self.temp_name.is_empty() {
            let _ = self.staging_dir.unlink_file(&self.temp_name);
        }
    }
}

struct RawSpoolReader {
    staging_dir: VerifiedDir,
    temp_name: String,
    reader: Option<BufReader<File>>,
}

impl RawSpoolReader {
    fn read_next_frame(
        &mut self,
    ) -> Result<(BlockId, zinder_core::BlockHash, LiveTailRawBlock), SettledSegmentsError> {
        let Some(reader) = self.reader.as_mut() else {
            return Err(SettledSegmentsError::Io(io::Error::other(
                "raw spool stream reader already closed",
            )));
        };
        let mut hdr = [0_u8; RAW_SPOOL_HEADER_LEN];
        reader.read_exact(&mut hdr)?;
        let height = BlockHeight::new(u32::from_be_bytes([hdr[0], hdr[1], hdr[2], hdr[3]]));
        let mut hash_bytes = [0_u8; 32];
        hash_bytes.copy_from_slice(&hdr[4..36]);
        let mut prev_bytes = [0_u8; 32];
        prev_bytes.copy_from_slice(&hdr[36..68]);
        let raw_len = usize::try_from(u32::from_be_bytes([hdr[68], hdr[69], hdr[70], hdr[71]]))
            .map_err(|_| {
                SettledSegmentsError::InvalidFormat(
                    "spool raw block length exceeds usize".to_owned(),
                )
            })?;
        if raw_len > MAX_SPOOL_RECORD_BYTES {
            return Err(SettledSegmentsError::InvalidFormat(format!(
                "raw spool frame length ({raw_len}) exceeds limit {MAX_SPOOL_RECORD_BYTES}"
            )));
        }
        let mut payload = vec![0_u8; raw_len];
        reader.read_exact(&mut payload)?;
        let raw_block = LiveTailRawBlock::decode_v1(&payload)?;
        Ok((
            BlockId::new(height, zinder_core::BlockHash::from_bytes(hash_bytes)),
            zinder_core::BlockHash::from_bytes(prev_bytes),
            raw_block,
        ))
    }

    fn finish_eof(mut self) -> Result<(), SettledSegmentsError> {
        let Some(reader) = self.reader.as_mut() else {
            return Err(SettledSegmentsError::Io(io::Error::other(
                "raw spool stream reader already closed",
            )));
        };
        let mut extra = [0_u8; 1];
        if reader.read(&mut extra)? != 0 {
            return Err(SettledSegmentsError::InvalidFormat(
                "raw staging spool contains unexpected trailing bytes".to_owned(),
            ));
        }
        drop(self.reader.take());
        if !self.temp_name.is_empty() {
            let name = std::mem::take(&mut self.temp_name);
            let _ = self.staging_dir.unlink_file(&name);
        }
        Ok(())
    }
}

impl Drop for RawSpoolReader {
    fn drop(&mut self) {
        drop(self.reader.take());
        if !self.temp_name.is_empty() {
            let _ = self.staging_dir.unlink_file(&self.temp_name);
        }
    }
}

struct StagedCoreStrideArtifacts {
    start_height: BlockHeight,
    end_block: BlockId,
    has_supplement: bool,
    shielded_staged_name: String,
    shielded_identity: ShieldedSegmentIdentity,
    supplement_staged_name: Option<String>,
    supplement_identity: Option<SupplementSegmentIdentity>,
    end_checkpoint: CanonicalSequenceCheckpoint,
}

struct StagedRawStrideArtifact {
    staged_name: String,
    identity: RawBlockSegmentIdentity,
}

struct StagingCleanupGuard {
    targets: Vec<(VerifiedDir, String)>,
}

impl StagingCleanupGuard {
    const fn new() -> Self {
        Self {
            targets: Vec::new(),
        }
    }

    fn track(&mut self, dir: &VerifiedDir, name: String) -> Result<(), SettledSegmentsError> {
        self.targets.push((dir.try_clone()?, name));
        Ok(())
    }

    fn disarm(&mut self) {
        self.targets.clear();
    }
}

impl Drop for StagingCleanupGuard {
    fn drop(&mut self) {
        for (dir, name) in &self.targets {
            let _ = dir.unlink_file(name);
        }
    }
}

fn validate_prior_checkpoint(
    checkpoint: CanonicalSequenceCheckpoint,
) -> Result<(), SettledSegmentsError> {
    if checkpoint.retained_block_count() == 0
        || checkpoint.sequence_digest().version() != CanonicalBlockFactsSequenceDigestVersion::V1
        || checkpoint.sequence_digest().block_count() != checkpoint.retained_block_count()
        || checkpoint.logical_replay_bytes() == 0
    {
        return Err(SettledSegmentsError::ChainLinkage(
            "invalid prior sequence checkpoint supplied to sealer".to_owned(),
        ));
    }
    Ok(())
}

fn init_sequence_accumulator(
    prior: Option<CanonicalSequenceCheckpoint>,
) -> (CanonicalBlockFactsSequenceDigestBuilder, u64, u64) {
    prior.map_or_else(
        || {
            (
                CanonicalBlockFactsSequenceDigestBuilder::new(
                    CanonicalBlockFactsSequenceDigestVersion::V1,
                ),
                0_u64,
                0_u64,
            )
        },
        |cp| {
            (
                CanonicalBlockFactsSequenceDigestBuilder::resume_from_prefix(cp.sequence_digest()),
                cp.retained_block_count(),
                cp.logical_replay_bytes(),
            )
        },
    )
}

fn validate_compact_facts_alignment(
    compact: &CompactBlock,
    facts: &CanonicalBlockFacts,
) -> Result<(), SettledSegmentsError> {
    let compact_txs = compact.transactions();
    if compact_txs.len() > facts.transactions.len() {
        return Err(SettledSegmentsError::ChainLinkage(format!(
            "block {} compact tx count {} exceeds canonical_facts tx count {}",
            compact.height().value(),
            compact_txs.len(),
            facts.transactions.len()
        )));
    }
    let mut prev_index: Option<u64> = None;
    for tx in compact_txs {
        if prev_index.is_some_and(|prev| tx.index <= prev) {
            return Err(SettledSegmentsError::ChainLinkage(format!(
                "block {} compact transaction indexes are not strictly ascending",
                compact.height().value()
            )));
        }
        prev_index = Some(tx.index);
        let idx = usize::try_from(tx.index).map_err(|_| {
            SettledSegmentsError::ChainLinkage(
                "compact transaction index exceeds host address space".to_owned(),
            )
        })?;
        let Some(fact_tx) = facts.transactions.get(idx) else {
            return Err(SettledSegmentsError::ChainLinkage(format!(
                "block {} canonical_facts missing compact transaction at index {}",
                compact.height().value(),
                tx.index
            )));
        };
        if fact_tx.public_facts.transaction_id != tx.transaction_id {
            return Err(SettledSegmentsError::ChainLinkage(format!(
                "block {} canonical_facts txid disagrees with compact transaction at index {}",
                compact.height().value(),
                tx.index
            )));
        }
    }
    Ok(())
}

struct SpooledBlockRecord {
    native_bytes: usize,
    encoded_record: Vec<u8>,
    encoded_raw_block: Option<Vec<u8>>,
    core_metrics: CoreBlockSplitMetrics,
    raw_metrics: Option<RawBlockSplitMetrics>,
}

/// Computes the deterministic [`CoreBlockSplitMetrics`] for one canonical block
/// using the exact `ZSHRNG01` shielded payload and `ZSTSUP01` supplement record
/// encoders shared across `RocksDB` and `PostgreSQL`.
///
/// # Errors
///
/// Returns [`super::super::CanonicalStoreError`] if encoding the compact block
/// or supplement record fails.
pub fn core_block_split_metrics(
    compact_block: &CompactBlock,
    canonical_facts: Option<&CanonicalBlockFacts>,
    include_supplement: bool,
) -> Result<CoreBlockSplitMetrics, super::super::CanonicalStoreError> {
    let record = LiveTailBlockRecord::from_compact_block(
        compact_block,
        include_supplement,
        include_supplement
            .then(|| canonical_facts.cloned())
            .flatten(),
    )?;
    core_metrics_from_record(&record).map_err(super::super::CanonicalStoreError::from)
}

fn core_metrics_from_record(
    record: &LiveTailBlockRecord,
) -> Result<CoreBlockSplitMetrics, SettledSegmentsError> {
    let shielded_payload_bytes = u64::try_from(record.shielded_payload.len()).map_err(|_| {
        SettledSegmentsError::InvalidFormat("shielded payload length exceeds u64".to_owned())
    })?;
    let supplement_uncompressed_bytes = match &record.supplement {
        Some(sup) => {
            let identity = BlockEnvelopeIdentity {
                height: record.block_id.height,
                block_hash_wire: encode_internal_block_hash(record.block_id.hash),
                prev_hash_wire: encode_internal_block_hash(record.previous_block_hash),
                block_time: record.block_time,
            };
            let (encoded_sup, _) = encode_block_record(identity, sup)?;
            u64::try_from(encoded_sup.len()).map_err(|_| {
                SettledSegmentsError::InvalidFormat(
                    "supplement block record length exceeds u64".to_owned(),
                )
            })?
        }
        None => 0,
    };
    Ok(CoreBlockSplitMetrics {
        height: record.block_id.height,
        shielded_payload_bytes,
        supplement_uncompressed_bytes,
    })
}

fn encode_spool_record(
    block: &SettledSegmentBlockInput,
    config: &SettledSegmentSealerConfig,
) -> Result<SpooledBlockRecord, SettledSegmentsError> {
    let mut record = LiveTailBlockRecord::from_compact_block(
        &block.compact_block,
        config.modules.supplement,
        config
            .modules
            .supplement
            .then(|| block.canonical_facts.clone()),
    )?;
    record.canonical_facts = None;
    let core_metrics = core_metrics_from_record(&record)?;
    let (encoded_raw_block, raw_metrics) = match &block.raw_block {
        Some(raw) if config.modules.raw_bodies => {
            let raw_block_bytes = u64::try_from(raw.raw_block_bytes.len()).map_err(|_| {
                SettledSegmentsError::InvalidFormat("raw block length exceeds u64".to_owned())
            })?;
            let raw_tx_entries = u64::try_from(raw.tx_slices.len()).map_err(|_| {
                SettledSegmentsError::InvalidFormat("raw tx entry count exceeds u64".to_owned())
            })?;
            let encoded_raw = raw.encode_v1()?;
            (
                Some(encoded_raw),
                Some(RawBlockSplitMetrics {
                    height: record.block_id.height,
                    raw_block_bytes,
                    raw_tx_entries,
                }),
            )
        }
        _ => (None, None),
    };
    let encoded_record = record.encode_v1()?;
    Ok(SpooledBlockRecord {
        native_bytes: block.native_bytes,
        encoded_record,
        encoded_raw_block,
        core_metrics,
        raw_metrics,
    })
}

fn validate_raw_input(
    facts: &CanonicalBlockFacts,
    raw_block: Option<&LiveTailRawBlock>,
    modules: SettledSegmentModules,
) -> Result<(), SettledSegmentsError> {
    if modules.raw_bodies && raw_block.is_none() {
        return Err(SettledSegmentsError::ChainLinkage(format!(
            "raw_bodies module is active but block {} lacks raw_block",
            facts.block_header.height.value()
        )));
    }
    if let Some(raw) = raw_block {
        raw.validate()?;
        raw.validate_against_facts(facts)?;
    }
    Ok(())
}

struct PreparedDirs {
    staging: VerifiedDir,
    shielded: VerifiedDir,
    supplement: Option<VerifiedDir>,
    raw_block: Option<VerifiedDir>,
}

fn prepare_segment_directories(
    store_root: &Path,
    modules: SettledSegmentModules,
) -> Result<PreparedDirs, SettledSegmentsError> {
    let root = VerifiedDir::create_or_open(store_root, &[])?;
    let segments = root.create_or_open_child_dir(SEGMENTS_DIR_NAME)?;
    let staging = segments.create_or_open_child_dir(SEGMENTS_STAGING_DIR_NAME)?;
    let shielded = segments.create_or_open_child_dir(SettledSegmentKind::Shielded.subdir_name())?;
    let supplement = modules
        .supplement
        .then(|| segments.create_or_open_child_dir(SettledSegmentKind::Supplement.subdir_name()))
        .transpose()?;
    let raw_block = modules
        .raw_bodies
        .then(|| segments.create_or_open_child_dir(SettledSegmentKind::RawBlock.subdir_name()))
        .transpose()?;
    Ok(PreparedDirs {
        staging,
        shielded,
        supplement,
        raw_block,
    })
}

struct StagedCoreWriters {
    shielded_name: String,
    shielded_writer: SettledShieldedSegmentWriter,
    supplement_name: Option<String>,
    supplement_writer: Option<SettledSupplementSegmentWriter>,
}

impl StagedCoreWriters {
    fn open(
        staging_dir: &VerifiedDir,
        config: &SettledSegmentSealerConfig,
        start_height: BlockHeight,
        end_block: BlockId,
        cleanup: &mut StagingCleanupGuard,
    ) -> Result<Self, SettledSegmentsError> {
        let (shielded_name, shielded_writer) =
            open_staged_shielded_writer(staging_dir, config, start_height, end_block, cleanup)?;
        let (supplement_name, supplement_writer) = if config.modules.supplement {
            let (name, writer) = open_staged_supplement_writer(
                staging_dir,
                config,
                start_height,
                end_block,
                cleanup,
            )?;
            (Some(name), Some(writer))
        } else {
            (None, None)
        };
        Ok(Self {
            shielded_name,
            shielded_writer,
            supplement_name,
            supplement_writer,
        })
    }

    fn push_spooled_block(
        &mut self,
        native_bytes: usize,
        record: &LiveTailBlockRecord,
    ) -> Result<(), SettledSegmentsError> {
        let compact = record.reconstruct_compact_block()?;
        if self.supplement_writer.is_some() {
            self.shielded_writer
                .push_with_supplement(&compact, native_bytes)?;
        } else {
            self.shielded_writer.push(&compact, native_bytes)?;
        }
        if let Some(sup_writer) = &mut self.supplement_writer {
            let sup_record = record.supplement.as_ref().ok_or_else(|| {
                SettledSegmentsError::ChainLinkage(
                    "supplement disappeared from staging spool while sealing".to_owned(),
                )
            })?;
            sup_writer.push_record(
                record.block_id,
                record.previous_block_hash,
                record.block_time,
                sup_record,
            )?;
        }
        Ok(())
    }

    fn finish_all(
        self,
        staging_dir: &VerifiedDir,
        config: &SettledSegmentSealerConfig,
    ) -> Result<StagedCoreIdentities, SettledSegmentsError> {
        let (shielded_dev_ino, shielded_identity) = self.shielded_writer.finish_staged_file()?;
        let shielded_ro =
            staging_dir.open_regular_matching_inode(&self.shielded_name, shielded_dev_ino)?;
        enforce_staged_segment_size(&shielded_ro, config.max_shielded_segment_bytes, "shielded")?;
        segment_verity::protect_new_segment(
            &shielded_ro,
            shielded_identity.fs_verity_sha256,
            "shielded segment",
        )?;
        drop(shielded_ro);

        let supplement_identity = match (self.supplement_name.as_deref(), self.supplement_writer) {
            (Some(name), Some(writer)) => {
                let (dev_ino, sup_id) = writer.finish_staged_file()?;
                let sup_ro = staging_dir.open_regular_matching_inode(name, dev_ino)?;
                enforce_staged_segment_size(
                    &sup_ro,
                    config.max_supplement_segment_bytes,
                    "supplement",
                )?;
                segment_verity::protect_new_segment(
                    &sup_ro,
                    sup_id.fs_verity_sha256,
                    "supplement segment",
                )?;
                drop(sup_ro);
                Some(sup_id)
            }
            _ => None,
        };

        Ok(StagedCoreIdentities {
            shielded_name: self.shielded_name,
            shielded_identity,
            supplement_name: self.supplement_name,
            supplement_identity,
        })
    }
}

fn enforce_staged_segment_size(
    file: &File,
    max_bytes: u64,
    label: &str,
) -> Result<(), SettledSegmentsError> {
    let observed = file.metadata()?.len();
    if observed > max_bytes {
        return Err(SettledSegmentsError::InvalidFormat(format!(
            "staged {label} segment ({observed} bytes) exceeds cap ({max_bytes} bytes)"
        )));
    }
    Ok(())
}

struct StagedCoreIdentities {
    shielded_name: String,
    shielded_identity: ShieldedSegmentIdentity,
    supplement_name: Option<String>,
    supplement_identity: Option<SupplementSegmentIdentity>,
}

fn prepare_staged_file(
    staging_dir: &VerifiedDir,
    staged_name: &str,
    cleanup: &mut StagingCleanupGuard,
) -> Result<File, SettledSegmentsError> {
    cleanup.track(staging_dir, staged_name.to_owned())?;
    match staging_dir.stat_entry_nofollow(staged_name)? {
        Some(EntryKind::RegularFile) => staging_dir.unlink_file(staged_name)?,
        Some(_) => {
            return Err(SettledSegmentsError::InvalidLayout(format!(
                "refusing non-regular entry {staged_name:?} inside segments/.staging"
            )));
        }
        None => {}
    }
    staging_dir.create_named_exclusive_rw(staged_name)
}

fn open_staged_shielded_writer(
    staging_dir: &VerifiedDir,
    config: &SettledSegmentSealerConfig,
    start_height: BlockHeight,
    end_block: BlockId,
    cleanup: &mut StagingCleanupGuard,
) -> Result<(String, SettledShieldedSegmentWriter), SettledSegmentsError> {
    let filename =
        format_segment_filename(SettledSegmentKind::Shielded, start_height, end_block.height)?;
    let staged_name = format!("staged-{filename}");
    let staged_file = prepare_staged_file(staging_dir, &staged_name, cleanup)?;
    let span = ShieldedSegmentIdentity::span(
        config.network,
        config.artifact_schema_version,
        start_height,
        end_block,
    );
    let writer = SettledShieldedSegmentWriter::create_in_file(staged_file, span)?;
    Ok((staged_name, writer))
}

fn open_staged_supplement_writer(
    staging_dir: &VerifiedDir,
    config: &SettledSegmentSealerConfig,
    start_height: BlockHeight,
    end_block: BlockId,
    cleanup: &mut StagingCleanupGuard,
) -> Result<(String, SettledSupplementSegmentWriter), SettledSegmentsError> {
    let filename = format_segment_filename(
        SettledSegmentKind::Supplement,
        start_height,
        end_block.height,
    )?;
    let staged_name = format!("staged-{filename}");
    let staged_file = prepare_staged_file(staging_dir, &staged_name, cleanup)?;
    let span = SupplementSegmentIdentity::span(
        config.network,
        config.artifact_schema_version,
        start_height,
        end_block,
    );
    let writer = SettledSupplementSegmentWriter::create_in_file(
        staged_file,
        span,
        config.supplement_options,
    )?;
    Ok((staged_name, writer))
}

fn open_staged_raw_block_writer(
    staging_dir: &VerifiedDir,
    config: &SettledSegmentSealerConfig,
    start_height: BlockHeight,
    end_block: BlockId,
    cleanup: &mut StagingCleanupGuard,
) -> Result<(String, SettledRawBlockSegmentWriter), SettledSegmentsError> {
    let filename =
        format_segment_filename(SettledSegmentKind::RawBlock, start_height, end_block.height)?;
    let staged_name = format!("staged-{filename}");
    let staged_file = prepare_staged_file(staging_dir, &staged_name, cleanup)?;
    let span = RawBlockSegmentIdentity::span(
        config.network,
        config.raw_block_codec,
        start_height,
        end_block,
    );
    let writer = SettledRawBlockSegmentWriter::create_in_file(staged_file, span)?;
    Ok((staged_name, writer))
}

fn stage_core_stride_files(
    staging_dir: &VerifiedDir,
    config: &SettledSegmentSealerConfig,
    active: ActiveCoreStrideState,
) -> Result<StagedCoreStrideArtifacts, SettledSegmentsError> {
    let mut cleanup = StagingCleanupGuard::new();
    let mut spool_reader = active.spool.into_reader()?;
    let mut writers = StagedCoreWriters::open(
        staging_dir,
        config,
        active.start_height,
        active.last_block_id,
        &mut cleanup,
    )?;

    for _ in 0..active.block_count {
        let (native_bytes, record) = spool_reader.read_next_frame()?;
        writers.push_spooled_block(native_bytes, &record)?;
    }
    spool_reader.finish_eof()?;

    let identities = writers.finish_all(staging_dir, config)?;
    let end_checkpoint = CanonicalSequenceCheckpoint::from_admitted_parts(
        active.last_block_id,
        active.retained_count,
        active.digest_builder.finish(),
        active.logical_replay_bytes,
    );
    staging_dir.sync()?;
    cleanup.disarm();
    Ok(StagedCoreStrideArtifacts {
        start_height: active.start_height,
        end_block: active.last_block_id,
        has_supplement: config.modules.supplement,
        shielded_staged_name: identities.shielded_name,
        shielded_identity: identities.shielded_identity,
        supplement_staged_name: identities.supplement_name,
        supplement_identity: identities.supplement_identity,
        end_checkpoint,
    })
}

fn stage_raw_stride_file(
    staging_dir: &VerifiedDir,
    config: &SettledSegmentSealerConfig,
    active: ActiveRawStrideState,
) -> Result<StagedRawStrideArtifact, SettledSegmentsError> {
    let mut cleanup = StagingCleanupGuard::new();
    let mut spool_reader = active.spool.into_reader()?;
    let (staged_name, mut raw_writer) = open_staged_raw_block_writer(
        staging_dir,
        config,
        active.start_height,
        active.last_block_id,
        &mut cleanup,
    )?;
    for _ in 0..active.block_count {
        let (block_id, prev_hash, raw_block) = spool_reader.read_next_frame()?;
        let slices = raw_block.raw_slices();
        raw_writer.push(block_id, prev_hash, &raw_block.raw_block_bytes, &slices)?;
    }
    spool_reader.finish_eof()?;
    let (dev_ino, identity) = raw_writer.finish_staged_file()?;
    let raw_ro = staging_dir.open_regular_matching_inode(&staged_name, dev_ino)?;
    enforce_staged_segment_size(&raw_ro, config.max_raw_segment_bytes, "raw block")?;
    segment_verity::protect_new_segment(&raw_ro, identity.fs_verity_sha256, "raw block segment")?;
    drop(raw_ro);
    staging_dir.sync()?;
    cleanup.disarm();
    Ok(StagedRawStrideArtifact {
        staged_name,
        identity,
    })
}

fn promote_staged_core_stride(
    dirs: &PreparedDirs,
    start_height: BlockHeight,
    end_block: BlockId,
    staged: &StagedCoreStrideArtifacts,
    end_sequence_checkpoint: CanonicalSequenceCheckpoint,
) -> Result<SettledSegmentIndexEntry, SettledSegmentsError> {
    let mut cleanup = StagingCleanupGuard::new();
    cleanup.track(&dirs.staging, staged.shielded_staged_name.clone())?;
    if let Some(sup_name) = &staged.supplement_staged_name {
        cleanup.track(&dirs.staging, sup_name.clone())?;
    }

    let range = (start_height, end_block.height);
    let shielded_final = format_segment_filename(SettledSegmentKind::Shielded, range.0, range.1)?;
    promote_single_file(
        &dirs.staging,
        &dirs.shielded,
        &staged.shielded_staged_name,
        &shielded_final,
        staged.shielded_identity.sha256,
    )?;

    if let (Some(sup_dir), Some(sup_staged), Some(sup_id)) = (
        dirs.supplement.as_ref(),
        staged.supplement_staged_name.as_deref(),
        staged.supplement_identity.as_ref(),
    ) {
        let sup_final = format_segment_filename(SettledSegmentKind::Supplement, range.0, range.1)?;
        promote_single_file(
            &dirs.staging,
            sup_dir,
            sup_staged,
            &sup_final,
            sup_id.sha256,
        )?;
    }

    cleanup.disarm();
    dirs.staging.sync()?;

    let entry = SettledSegmentIndexEntry {
        start_height,
        end_block,
        has_supplement: staged.has_supplement,
        shielded_identity: staged.shielded_identity,
        supplement_identity: staged.supplement_identity,
        end_sequence_checkpoint,
    };
    entry.validate()?;
    Ok(entry)
}

fn promote_single_file(
    staging_dir: &VerifiedDir,
    dest_dir: &VerifiedDir,
    staged_name: &str,
    final_name: &str,
    expected_body_sha256: [u8; 32],
) -> Result<(), SettledSegmentsError> {
    match dest_dir.stat_entry_nofollow(final_name)? {
        Some(EntryKind::RegularFile) => {
            verify_existing_regular_destination(
                staging_dir,
                dest_dir,
                staged_name,
                final_name,
                expected_body_sha256,
            )?;
        }
        Some(_) => {
            return Err(SettledSegmentsError::InvalidLayout(format!(
                "refusing non-regular settled segment destination {final_name}"
            )));
        }
        None => match staging_dir.rename_noclobber_to_dir(staged_name, dest_dir, final_name) {
            Ok(()) => {}
            Err(err) if err.kind() == io::ErrorKind::AlreadyExists => {
                match dest_dir.stat_entry_nofollow(final_name)? {
                    Some(EntryKind::RegularFile) => {
                        verify_existing_regular_destination(
                            staging_dir,
                            dest_dir,
                            staged_name,
                            final_name,
                            expected_body_sha256,
                        )?;
                    }
                    _ => {
                        return Err(SettledSegmentsError::InvalidLayout(format!(
                            "refusing non-regular settled segment destination {final_name}"
                        )));
                    }
                }
            }
            Err(err) => return Err(SettledSegmentsError::Io(err)),
        },
    }
    dest_dir.sync()
}

fn verify_existing_regular_destination(
    staging_dir: &VerifiedDir,
    dest_dir: &VerifiedDir,
    staged_name: &str,
    final_name: &str,
    expected_body_sha256: [u8; 32],
) -> Result<(), SettledSegmentsError> {
    let mut staged_file = staging_dir.open_regular_file_nofollow(staged_name)?;
    let (staged_len, staged_full_sha) =
        measure_segment_file(&mut staged_file, staged_name, expected_body_sha256)?;
    let mut final_file = dest_dir.open_regular_file_nofollow(final_name)?;
    let (final_len, final_full_sha) =
        measure_segment_file(&mut final_file, final_name, expected_body_sha256)?;
    if final_len != staged_len || final_full_sha != staged_full_sha {
        return Err(SettledSegmentsError::Integrity(format!(
            "existing settled segment destination {final_name} differs from staged segment"
        )));
    }
    staging_dir.unlink_file(staged_name)?;
    final_file.sync_all()?;
    Ok(())
}

fn measure_segment_file(
    file: &mut File,
    label: &str,
    expected_body_sha256: [u8; 32],
) -> Result<(u64, [u8; 32]), SettledSegmentsError> {
    use sha2::Digest as _;
    use sha2::Sha256;

    let total_len = file.metadata()?.len();
    let trailer_len_u64 = u64::try_from(TRAILER_DIGEST_LEN).unwrap_or(32);
    if total_len < trailer_len_u64 {
        return Err(SettledSegmentsError::Integrity(format!(
            "settled segment file {label} truncated before SHA-256 trailer"
        )));
    }
    let body_len = total_len - trailer_len_u64;
    let mut body_hasher = Sha256::new();
    let mut full_hasher = Sha256::new();
    let mut chunk = vec![0_u8; SPOOL_HASH_CHUNK_BYTES];
    let chunk_cap = u64::try_from(chunk.len()).unwrap_or(u64::MAX);
    let mut remaining = body_len;
    while remaining > 0 {
        let chunk_len = remaining.min(chunk_cap);
        let to_read = usize::try_from(chunk_len).map_err(|_| {
            SettledSegmentsError::InvalidFormat(
                "segment hash chunk exceeds address space".to_owned(),
            )
        })?;
        file.read_exact(&mut chunk[..to_read])?;
        body_hasher.update(&chunk[..to_read]);
        full_hasher.update(&chunk[..to_read]);
        remaining -= chunk_len;
    }
    let mut trailer = [0_u8; TRAILER_DIGEST_LEN];
    file.read_exact(&mut trailer)?;
    let mut trailing = [0_u8; 1];
    if file.read(&mut trailing)? != 0 {
        return Err(SettledSegmentsError::Integrity(format!(
            "settled segment file {label} grew during digest verification"
        )));
    }
    let computed_body: [u8; 32] = body_hasher.finalize().into();
    if computed_body != expected_body_sha256 || trailer != expected_body_sha256 {
        return Err(SettledSegmentsError::Integrity(format!(
            "settled segment file {label} failed SHA-256 trailer verification"
        )));
    }
    full_hasher.update(trailer);
    Ok((total_len, full_hasher.finalize().into()))
}
