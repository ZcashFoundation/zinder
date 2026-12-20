mod codec;

use std::{
    collections::VecDeque,
    path::{Path, PathBuf},
    time::Instant,
};

use metrics::Histogram;

use rust_rocksdb::{DB, IngestExternalFileOptions, IteratorMode};
use zinder_canonical_facts::{
    CanonicalBlockFacts, CanonicalBlockFactsDigestVersion, CanonicalBlockFactsSequenceDigest,
    CanonicalBlockFactsSequenceDigestBuilder, CanonicalBlockFactsSequenceDigestVersion,
    CanonicalBlockReplayEnvelope, CanonicalBlockReplayFormatVersion, SerializedBytesDigest,
};
use zinder_core::{
    BlockBlobArtifact, BlockHash, BlockHeight, ChainTipMetadata, CommitmentTreeCheckpoint,
    CommitmentTreeFrontiers, CompactBlock, Network, NetworkUpgradeActivations,
    TransactionBlobArtifact, TransactionLocation, history::HistoryTree,
};
use zinder_rocksdb_bulk_load::{
    FixedRecordSorter, OrderedSstWriter, SstFileEvidence, SstFileSet, fixed_record_capacity,
};

use self::codec::{BLOCK_HASH_INDEX_RECORD_LEN, TRANSACTION_LOCATION_RECORD_LEN};

pub(super) use self::codec::{
    BLOCK_HEADER_VALUE_LEN, CanonicalFamilyValueDecodeError, StoredTreeStateRoots,
    TRANSACTION_LOCATION_VALUE_LEN, decode_served_tree_state_checkpoint,
    decode_stored_tree_state_checkpoint, decode_stored_tree_state_roots,
    decode_tree_state_checkpoint, encode_block_hash_location, encode_block_header,
    encode_block_position, encode_transaction_location, encode_tree_state_checkpoint,
};

use super::{
    CanonicalSequenceCheckpoint, CanonicalStoreBuildError, CanonicalStoreBuildPlan,
    CanonicalStoreError, CanonicalStoredData, CanonicalStoredSet, TREE_STATE_CHECKPOINT_STRIDE,
    TreeStateCheckpointSelection,
    construction_manifest::CanonicalConstructionFamilyEvidence,
    frontier_presence_mismatch,
    rocksdb::{
        BLOCK_HASH_INDEX_COLUMN_FAMILY, BLOCK_HEADER_COLUMN_FAMILY, CanonicalColumnFamilyOptions,
        LIGHT_CLIENT_PROOF_COLUMN_FAMILY, LIVE_TAIL_BLOCK_COLUMN_FAMILY,
        LIVE_TAIL_RAW_BLOCK_COLUMN_FAMILY, SETTLED_RAW_BLOCK_SEGMENT_INDEX_COLUMN_FAMILY,
        SETTLED_SEGMENT_INDEX_COLUMN_FAMILY, TRANSACTION_LOCATION_COLUMN_FAMILY,
        TREE_STATE_CHECKPOINT_COLUMN_FAMILY,
    },
    settled_segments::{
        layout::{
            SettledSegmentIndexEntry, aligned_segment_end_height, encode_raw_block_index_entry_v1,
        },
        sealer::{
            BulkSegmentSealer, DEFAULT_SETTLED_SEGMENT_BLOCKS, SettledSegmentBlockInput,
            SettledSegmentSealerConfig,
        },
        store_access::{
            EncodedLiveTail, SegmentStoreContext, encode_live_tail_from_build_block,
            live_tail_raw_block_from_blobs, read_compact_block_split,
            read_persisted_tip_metadata as read_persisted_tip_metadata_v2,
            segment_modules_for_stored_set, sync_segments_manifest_from_db,
        },
    },
    tree_state_replay::recorded_tree_sizes,
};

/// Policy used to place tree-state checkpoints during fresh canonical construction.
#[derive(Clone, Copy, Debug, Eq, PartialEq, serde::Deserialize, serde::Serialize)]
#[non_exhaustive]
#[serde(
    tag = "selection",
    content = "commitment_budget",
    rename_all = "kebab-case",
    deny_unknown_fields
)]
pub enum ConstructionTreeStateCheckpointPolicy {
    /// Store checkpoints on the global cadence and at the build tip.
    CadenceAndTip,
    /// Store a checkpoint for every loaded block.
    EveryBlock,
    /// Also store a checkpoint when this many note commitments have been appended.
    CommitmentBudget(std::num::NonZeroU32),
}

impl ConstructionTreeStateCheckpointPolicy {
    pub(super) const fn from_selection(selection: TreeStateCheckpointSelection) -> Self {
        match selection {
            TreeStateCheckpointSelection::EveryBlock => Self::EveryBlock,
            TreeStateCheckpointSelection::CommitmentBudget(budget) => {
                Self::CommitmentBudget(budget)
            }
        }
    }

    pub(super) const fn selection(self) -> Option<TreeStateCheckpointSelection> {
        match self {
            Self::CadenceAndTip => None,
            Self::EveryBlock => Some(TreeStateCheckpointSelection::EveryBlock),
            Self::CommitmentBudget(budget) => {
                Some(TreeStateCheckpointSelection::CommitmentBudget(budget))
            }
        }
    }

    const fn max_persisted_gap(self) -> u32 {
        match self {
            Self::EveryBlock => 1,
            Self::CadenceAndTip | Self::CommitmentBudget(_) => TREE_STATE_CHECKPOINT_STRIDE,
        }
    }
}

pub(super) const CANONICAL_BLOCK_SST_TARGET_LOGICAL_BYTES: u64 = 256 * 1024 * 1024;
pub(super) const REVERSE_INDEX_SORT_MEMORY_BYTES: usize = 64 * 1024 * 1024;
const BLOCK_LOAD_STAGE_DURATION_METRIC: &str =
    "zinder_store_canonical_block_load_stage_duration_seconds";
const BLOCK_LOAD_FINISH_DURATION_METRIC: &str =
    "zinder_store_canonical_block_load_finish_duration_seconds";

/// All source-derived values for one block in a fresh canonical construction.
///
/// This value deliberately does not implement `Clone`: raw transaction and
/// block bytes have one owner and move directly into bounded SST staging.
#[derive(Debug)]
pub struct CanonicalBuildBlock {
    /// Roots and any separately retained solution for opt-in history proofs.
    pub proof_input: Option<Box<crate::light_client_proofs::ProofInput>>,
    /// Backend-neutral semantic facts used by every later projection.
    pub facts: CanonicalBlockFacts,
    /// Stable version-1 recovery representation of `facts`.
    pub replay_envelope: CanonicalBlockReplayEnvelope,
    /// Wallet protocol bytes derived while the source block is already parsed.
    pub compact_block: CompactBlock,
    /// Commitment-tree positions after applying this block.
    pub tip_metadata: ChainTipMetadata,
    /// Typed commitment-tree state when required by the build's checkpoint coverage,
    /// or for every live block.
    pub tree_state_checkpoint: Option<CommitmentTreeCheckpoint>,
    /// Raw transactions in exact block order.
    pub transaction_blobs: Vec<TransactionBlobArtifact>,
    /// Raw block bytes required under full-block retention.
    pub block_blob: Option<BlockBlobArtifact>,
}

/// Prepared identity and bounded-load measurements for ingested block families.
///
/// This value proves what was staged and that every staged SST was accepted by
/// `RocksDB`; it is not cache-bypassing persisted readback evidence and cannot
/// by itself publish a canonical store as READY.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct CanonicalBlockLoadEvidence {
    /// First retained block height.
    pub first_height: BlockHeight,
    /// Parent of the first retained block.
    pub first_parent_hash: BlockHash,
    /// First retained block hash.
    pub first_hash: BlockHash,
    /// Last retained block height.
    pub tip_height: BlockHeight,
    /// Last retained block hash.
    pub tip_hash: BlockHash,
    /// Commitment-tree positions after the last retained block.
    pub tip_metadata: ChainTipMetadata,
    /// Number of contiguous source blocks.
    pub block_count: u64,
    /// Number of source transactions.
    pub transaction_count: u64,
    /// Number of height-addressed header rows.
    pub block_header_count: u64,
    /// Number of hash-addressed block-location rows.
    pub block_hash_index_count: u64,
    /// Number of aligned settled-segment index entries emitted before the reorg tail.
    pub settled_segment_index_count: u64,
    /// Number of unsealed per-block live-tail records staged in `live_tail_block`.
    pub live_tail_block_count: u64,
    /// Number of unsealed raw-block records staged in `live_tail_raw_block`.
    pub live_tail_raw_block_count: u64,
    /// Number of transaction-id-addressed location rows.
    pub transaction_location_count: u64,
    /// Number of retained raw transaction blobs across settled segments and live tail.
    pub transaction_blob_count: u64,
    /// Number of retained raw block blobs across settled segments and live tail.
    pub block_blob_count: u64,
    /// Number of typed commitment-tree checkpoints, including the history predecessor.
    pub tree_state_checkpoint_count: u64,
    /// Number of height-addressed light-client proof rows, zero unless the plan retains them.
    pub light_client_proof_count: u64,
    /// Header-family key and value bytes submitted to the SST writers.
    pub block_header_logical_bytes: u64,
    /// Block-hash-index key and value bytes submitted to the SST writers.
    pub block_hash_index_logical_bytes: u64,
    /// Cumulative canonical replay-envelope bytes across every retained block.
    pub logical_replay_bytes: u64,
    /// Settled-segment-index key and value bytes submitted to the SST writers.
    pub settled_segment_index_logical_bytes: u64,
    /// Live-tail block key and value bytes submitted to the SST writers.
    pub live_tail_block_logical_bytes: u64,
    /// Live-tail raw-block key and value bytes submitted to the SST writers.
    pub live_tail_raw_block_logical_bytes: u64,
    /// Transaction-location key and value bytes submitted to the SST writers.
    pub transaction_location_logical_bytes: u64,
    /// Retained raw transaction blob bytes (including 8-byte position framing) under retention.
    pub transaction_blob_logical_bytes: u64,
    /// Retained raw block blob bytes (including 4-byte height framing) under retention.
    pub block_blob_logical_bytes: u64,
    /// Tree-checkpoint key and value bytes submitted to the SST writers.
    pub tree_state_checkpoint_logical_bytes: u64,
    /// Physical bytes occupied by the staged tree-state checkpoint SSTs.
    pub tree_state_checkpoint_sst_bytes: u64,
    /// Light-client proof key and value bytes submitted to the SST writers.
    pub light_client_proof_logical_bytes: u64,
    /// Total key and value bytes submitted across the 8 staged `RocksDB` SST families.
    pub logical_bytes: u64,
    /// Physical bytes occupied by every staged SST.
    pub sst_file_bytes: u64,
    /// Number of staged SST files.
    pub sst_file_count: u64,
    /// Canonical replay-envelope contract validated for every block.
    pub replay_format_version: CanonicalBlockReplayFormatVersion,
    /// Semantic fact-digest contract validated for every block.
    pub block_digest_version: CanonicalBlockFactsDigestVersion,
    /// Ordered fact-sequence digest contract.
    pub sequence_digest_version: CanonicalBlockFactsSequenceDigestVersion,
    /// Ordered digest of every block's semantic facts.
    pub sequence_digest: CanonicalBlockFactsSequenceDigest,
}

pub(super) struct PreparedCanonicalBlockLoad {
    network: Network,
    families: Vec<PreparedColumnFamily>,
    pub(super) evidence: CanonicalBlockLoadEvidence,
    trusted_fresh_evidence: CanonicalTrustedFreshBlockEvidence,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub(super) struct CanonicalTrustedFreshBlockEvidence {
    pub(super) family_evidence: Vec<CanonicalConstructionFamilyEvidence>,
    pub(super) retained_sequence_checkpoints: VecDeque<CanonicalSequenceCheckpoint>,
    pub(super) logical_replay_bytes: u64,
}

/// Per-file physical evidence emitted by the bounded staging writers.
#[derive(Clone, Debug, Eq, PartialEq)]
pub(super) struct CanonicalStagedSstEvidence {
    pub(super) family: &'static str,
    pub(super) file: SstFileEvidence,
}

#[derive(Clone, Copy)]
pub(super) struct CanonicalBlockSstConfig<'options> {
    pub(super) store_path: &'options Path,
    pub(super) staging_path: &'options Path,
    pub(super) options: &'options CanonicalColumnFamilyOptions,
    pub(super) build_plan: &'options CanonicalStoreBuildPlan,
    /// The activation table the build plan fingerprints, which decides the
    /// pools each checkpoint carries a frontier for.
    pub(super) network_upgrade_activations: &'options NetworkUpgradeActivations,
    pub(super) tree_state_checkpoint_policy: ConstructionTreeStateCheckpointPolicy,
    pub(super) sst_target_logical_bytes: u64,
    pub(super) reverse_index_sort_memory_bytes: usize,
}

struct PreparedColumnFamily {
    name: &'static str,
    paths: Vec<PathBuf>,
    staged_ssts: Vec<CanonicalStagedSstEvidence>,
    family_evidence: CanonicalConstructionFamilyEvidence,
}

pub(super) fn write_canonical_block_ssts<SourceError>(
    config: CanonicalBlockSstConfig<'_>,
    blocks: impl IntoIterator<Item = Result<CanonicalBuildBlock, SourceError>>,
) -> Result<PreparedCanonicalBlockLoad, CanonicalStoreBuildError<SourceError>> {
    let mut stager = CanonicalBlockSstStager::new(config)?;
    for source_block in blocks {
        let block = source_block.map_err(|source| CanonicalStoreBuildError::Source { source })?;
        stager.stage(block)?;
    }
    Ok(stager.finish()?)
}

struct CanonicalBlockSstStager<'options> {
    config: CanonicalBlockSstConfig<'options>,
    stored_set: CanonicalStoredSet,
    header_writer: OrderedSstWriter<'options>,
    #[cfg(zinder_migration_rehearsal)]
    block_summary_writer: OrderedSstWriter<'options>,
    live_tail_block_writer: OrderedSstWriter<'options>,
    live_tail_raw_block_writer: OrderedSstWriter<'options>,
    settled_segment_index_writer: OrderedSstWriter<'options>,
    settled_raw_block_segment_index_writer: OrderedSstWriter<'options>,
    tree_state_checkpoint_writer: OrderedSstWriter<'options>,
    light_client_proof_writer: OrderedSstWriter<'options>,
    /// Present exactly when the plan retains light-client proofs.
    history_tree: Option<HistoryTree>,
    block_hash_sorter: FixedRecordSorter<BLOCK_HASH_INDEX_RECORD_LEN>,
    transaction_location_sorter: FixedRecordSorter<TRANSACTION_LOCATION_RECORD_LEN>,
    sealer: BulkSegmentSealer,
    sealable_ceiling: Option<BlockHeight>,
    sequence: Option<BlockSequence>,
    predecessor_checkpoint_logical_bytes: u64,
    checkpoint_tree_sizes: ChainTipMetadata,
    stage_timers: BlockStageTimers,
}

/// Per-block durations of the serial store stage, resolved once per load.
struct BlockStageTimers {
    validate: Histogram,
    encode: Histogram,
    sequence: Histogram,
    write: Histogram,
}

impl BlockStageTimers {
    fn register() -> Self {
        Self {
            validate: metrics::histogram!(BLOCK_LOAD_STAGE_DURATION_METRIC, "stage" => "validate"),
            encode: metrics::histogram!(BLOCK_LOAD_STAGE_DURATION_METRIC, "stage" => "encode"),
            sequence: metrics::histogram!(BLOCK_LOAD_STAGE_DURATION_METRIC, "stage" => "sequence"),
            write: metrics::histogram!(BLOCK_LOAD_STAGE_DURATION_METRIC, "stage" => "write"),
        }
    }
}

/// Runs one once-per-load finish step for `family` and records the duration
/// of a successful step.
fn timed_finish_step<T, E>(
    step: &'static str,
    family: &'static str,
    finish: impl FnOnce() -> Result<T, E>,
) -> Result<T, E> {
    let started_at = Instant::now();
    let finished = finish()?;
    metrics::histogram!(BLOCK_LOAD_FINISH_DURATION_METRIC, "step" => step, "family" => family)
        .record(started_at.elapsed());
    Ok(finished)
}

impl<'options> CanonicalBlockSstStager<'options> {
    fn new(config: CanonicalBlockSstConfig<'options>) -> Result<Self, CanonicalStoreError> {
        if config.sst_target_logical_bytes == 0 {
            return Err(CanonicalStoreError::block_load_sequence(
                "SST target logical bytes must be greater than zero",
            ));
        }
        let block_hash_capacity = fixed_record_capacity::<BLOCK_HASH_INDEX_RECORD_LEN>(
            config.reverse_index_sort_memory_bytes,
        )?;
        let transaction_location_capacity = fixed_record_capacity::<TRANSACTION_LOCATION_RECORD_LEN>(
            config.reverse_index_sort_memory_bytes,
        )?;
        let mut tree_state_checkpoint_writer =
            config.ordered_writer("tree-state-checkpoint", TREE_STATE_CHECKPOINT_COLUMN_FAMILY)?;
        let predecessor = config.build_plan.history_predecessor();
        let predecessor_key = encode_block_position(predecessor.block_id.height);
        let predecessor_value =
            encode_tree_state_checkpoint(predecessor.block_time_seconds, &predecessor.frontiers);
        tree_state_checkpoint_writer.put(&predecessor_key, &predecessor_value)?;
        let predecessor_checkpoint_logical_bytes =
            checked_row_bytes(predecessor_key.len(), predecessor_value.len())?;
        let stored_set = config.build_plan.stored_set();
        let modules = segment_modules_for_stored_set(stored_set);
        let sealer_config = SettledSegmentSealerConfig::new(
            config.build_plan.network(),
            super::CURRENT_ARTIFACT_SCHEMA_VERSION.value(),
            modules,
        );
        let sealer = BulkSegmentSealer::new(config.store_path, sealer_config, None)?;
        let sealable_ceiling = config
            .build_plan
            .build_tip()
            .height
            .value()
            .checked_sub(config.build_plan.reorg_policy().reorg_window_blocks())
            .map(BlockHeight::new);
        Ok(Self {
            stored_set,
            header_writer: config.ordered_writer("block-header", BLOCK_HEADER_COLUMN_FAMILY)?,
            #[cfg(zinder_migration_rehearsal)]
            block_summary_writer: config.ordered_writer(
                "rehearsal-block-summary",
                super::rehearsal_step::BLOCK_SUMMARY_COLUMN_FAMILY,
            )?,
            live_tail_block_writer: config
                .ordered_writer("live-tail-block", LIVE_TAIL_BLOCK_COLUMN_FAMILY)?,
            live_tail_raw_block_writer: config
                .ordered_writer("live-tail-raw-block", LIVE_TAIL_RAW_BLOCK_COLUMN_FAMILY)?,
            settled_segment_index_writer: config
                .ordered_writer("settled-segment-index", SETTLED_SEGMENT_INDEX_COLUMN_FAMILY)?,
            settled_raw_block_segment_index_writer: config.ordered_writer(
                "settled-raw-block-segment-index",
                SETTLED_RAW_BLOCK_SEGMENT_INDEX_COLUMN_FAMILY,
            )?,
            tree_state_checkpoint_writer,
            light_client_proof_writer: config
                .ordered_writer("light-client-proof", LIGHT_CLIENT_PROOF_COLUMN_FAMILY)?,
            history_tree: stored_set.light_client_proofs().then(HistoryTree::default),
            block_hash_sorter: FixedRecordSorter::new(
                config.staging_path,
                "block-hash-index",
                block_hash_capacity,
            )?,
            transaction_location_sorter: FixedRecordSorter::new(
                config.staging_path,
                "transaction-location",
                transaction_location_capacity,
            )?,
            sealer,
            sealable_ceiling,
            checkpoint_tree_sizes: predecessor.tip_metadata(),
            config,
            sequence: None,
            predecessor_checkpoint_logical_bytes,
            stage_timers: BlockStageTimers::register(),
        })
    }

    fn stage(&mut self, block: CanonicalBuildBlock) -> Result<(), CanonicalStoreError> {
        let started_at = Instant::now();
        let checkpoint_required = self.validate_stage_block(&block)?;
        let validated_at = Instant::now();
        self.stage_timers
            .validate
            .record(validated_at.duration_since(started_at));
        let stride_end = aligned_segment_end_height(
            block.facts.block_header.height,
            DEFAULT_SETTLED_SEGMENT_BLOCKS,
        )?;
        let goes_to_sealer = self
            .sealable_ceiling
            .is_some_and(|ceiling| stride_end <= ceiling);
        let mut encoded = EncodedBlockValues::encode(&block, self.stored_set, goes_to_sealer)?;
        encoded.light_client_proof = self.encode_light_client_proof(&block)?;
        let encoded_at = Instant::now();
        self.stage_timers
            .encode
            .record(encoded_at.duration_since(validated_at));
        let row = BlockSequenceRow::from_validated_block(&block, &encoded)?;
        self.record_sequence_row(row)?;
        let sequenced_at = Instant::now();
        self.stage_timers
            .sequence
            .record(sequenced_at.duration_since(encoded_at));
        self.write_staged_block(block, encoded)?;
        if checkpoint_required {
            self.checkpoint_tree_sizes = row.tip_metadata;
        }
        self.stage_timers.write.record(sequenced_at.elapsed());
        Ok(())
    }

    fn validate_stage_block(
        &self,
        block: &CanonicalBuildBlock,
    ) -> Result<bool, CanonicalStoreError> {
        let checkpoint_required = tree_state_checkpoint_required(
            block.facts.block_header.height,
            self.config.build_plan.build_tip().height,
        ) || self
            .config
            .tree_state_checkpoint_policy
            .selection()
            .is_some_and(|selection| {
                selection.requires_checkpoint_since(self.checkpoint_tree_sizes, block.tip_metadata)
            });
        validate_block(&self.stored_set, block)?;
        validate_tree_state_checkpoint_pools(self.config.network_upgrade_activations, block)?;
        validate_tree_state_checkpoint(checkpoint_required, block)?;
        Ok(checkpoint_required)
    }

    fn encode_light_client_proof(
        &mut self,
        block: &CanonicalBuildBlock,
    ) -> Result<Option<Vec<u8>>, CanonicalStoreError> {
        let Some(tree) = &mut self.history_tree else {
            return Ok(None);
        };
        crate::light_client_proofs::encode_proof_row(
            tree,
            self.config.network_upgrade_activations,
            block,
            self.stored_set.raw_blob_retention(),
        )
        .map(Some)
        .map_err(|source| {
            CanonicalStoreError::block_load_sequence(format!(
                "block {} light-client proof row is invalid: {source}",
                block.facts.block_header.height.value()
            ))
        })
    }

    fn record_sequence_row(&mut self, row: BlockSequenceRow) -> Result<(), CanonicalStoreError> {
        if let Some(sequence) = &mut self.sequence {
            sequence.append(row)?;
        } else {
            let retained_checkpoint_count = usize::try_from(
                u64::from(self.config.build_plan.reorg_policy().reorg_window_blocks()) + 1,
            )
            .map_err(|_| CanonicalStoreError::block_load_sequence("reorg window exceeds usize"))?;
            self.sequence = Some(BlockSequence::new(row, retained_checkpoint_count)?);
        }
        Ok(())
    }

    fn write_staged_block(
        &mut self,
        block: CanonicalBuildBlock,
        encoded: EncodedBlockValues,
    ) -> Result<(), CanonicalStoreError> {
        let height_key = encode_block_position(block.facts.block_header.height);
        self.write_common_index_rows(&block.facts, &encoded)?;
        match encoded.tail_or_seal {
            TailOrSeal::LiveTail(split) => {
                self.live_tail_block_writer
                    .put(&height_key, &split.block_bytes)?;
                if let Some(raw_bytes) = split.raw_block_bytes {
                    self.live_tail_raw_block_writer
                        .put(&height_key, &raw_bytes)?;
                }
            }
            TailOrSeal::Seal(native_bytes) => {
                let raw_block = live_tail_raw_block_from_blobs(
                    &block.facts,
                    block.block_blob.as_ref(),
                    &block.transaction_blobs,
                    self.stored_set.raw_blob_retention(),
                )?;
                let sealer_input = SettledSegmentBlockInput {
                    compact_block: block.compact_block,
                    native_bytes,
                    canonical_facts: block.facts,
                    raw_block,
                };
                let sealed = self.sealer.push_block(sealer_input)?;
                for entry in sealed.entries {
                    write_settled_segment_index_entry(
                        &mut self.settled_segment_index_writer,
                        self.sequence.as_mut(),
                        &entry,
                    )?;
                }
                for raw_entry in sealed.raw_block_entries {
                    write_settled_raw_block_segment_index_entry(
                        &mut self.settled_raw_block_segment_index_writer,
                        self.sequence.as_mut(),
                        &raw_entry,
                    )?;
                }
            }
        }
        Ok(())
    }

    fn write_common_index_rows(
        &mut self,
        facts: &CanonicalBlockFacts,
        encoded: &EncodedBlockValues,
    ) -> Result<(), CanonicalStoreError> {
        let height = facts.block_header.height;
        let height_key = encode_block_position(height);
        let header_bytes = encode_block_header(&facts.block_header);
        self.header_writer.put(&height_key, &header_bytes)?;
        #[cfg(zinder_migration_rehearsal)]
        self.block_summary_writer.put(
            &height_key,
            &super::rehearsal_step::encode(&facts.block_header),
        )?;
        let block_hash_record = encode_block_hash_location(facts.block_header.block_hash, height);
        self.block_hash_sorter.push(block_hash_record)?;
        for (transaction_index, transaction) in facts.transactions.iter().enumerate() {
            let transaction_index = u32::try_from(transaction_index).map_err(|_| {
                CanonicalStoreError::block_load_sequence(format!(
                    "block {} transaction count exceeds u32::MAX",
                    height.value()
                ))
            })?;
            let location_record = encode_transaction_location(
                TransactionLocation::new(
                    transaction.public_facts.transaction_id,
                    height,
                    facts.block_header.block_hash,
                    transaction_index,
                ),
                transaction.serialized_bytes_digest.as_bytes(),
            );
            self.transaction_location_sorter.push(location_record)?;
        }
        if let Some(checkpoint_bytes) = &encoded.tree_state_checkpoint {
            self.tree_state_checkpoint_writer
                .put(&height_key, checkpoint_bytes)?;
        }
        if let Some(proof_bytes) = &encoded.light_client_proof {
            self.light_client_proof_writer
                .put(&height_key, proof_bytes)?;
        }
        Ok(())
    }

    #[expect(
        clippy::too_many_lines,
        reason = "finishing drains the sealer and closes every staged family in one ordered pass"
    )]
    fn finish(self) -> Result<PreparedCanonicalBlockLoad, CanonicalStoreError> {
        let Self {
            config,
            header_writer,
            #[cfg(zinder_migration_rehearsal)]
            block_summary_writer,
            live_tail_block_writer,
            live_tail_raw_block_writer,
            mut settled_segment_index_writer,
            mut settled_raw_block_segment_index_writer,
            tree_state_checkpoint_writer,
            light_client_proof_writer,
            block_hash_sorter,
            transaction_location_sorter,
            sealer,
            mut sequence,
            predecessor_checkpoint_logical_bytes,
            ..
        } = self;
        if sealer.pending_len() != 0 {
            return Err(CanonicalStoreError::block_load_sequence(
                "unsealed blocks remained in settled segment sealer at finish",
            ));
        }
        let sealed = sealer.finish()?;
        for entry in sealed.entries {
            write_settled_segment_index_entry(
                &mut settled_segment_index_writer,
                sequence.as_mut(),
                &entry,
            )?;
        }
        for raw_entry in sealed.raw_block_entries {
            write_settled_raw_block_segment_index_entry(
                &mut settled_raw_block_segment_index_writer,
                sequence.as_mut(),
                &raw_entry,
            )?;
        }
        let sequence = sequence.ok_or_else(|| {
            CanonicalStoreError::block_load_sequence(
                "a canonical block load must contain at least one block",
            )
        })?;
        let options = config.options;
        let sst_target_logical_bytes = config.sst_target_logical_bytes;
        let artifacts = CanonicalBlockSstArtifacts {
            header: timed_finish_step("sst_finish", BLOCK_HEADER_COLUMN_FAMILY, || {
                header_writer.finish()
            })?,
            #[cfg(zinder_migration_rehearsal)]
            block_summary: timed_finish_step(
                "sst_finish",
                super::rehearsal_step::BLOCK_SUMMARY_COLUMN_FAMILY,
                || block_summary_writer.finish(),
            )?,
            block_hash: timed_finish_step("sort_merge", BLOCK_HASH_INDEX_COLUMN_FAMILY, || {
                block_hash_sorter.finish::<32>(
                    options.for_family(BLOCK_HASH_INDEX_COLUMN_FAMILY),
                    sst_target_logical_bytes,
                )
            })?,
            live_tail_block: timed_finish_step(
                "sst_finish",
                LIVE_TAIL_BLOCK_COLUMN_FAMILY,
                || live_tail_block_writer.finish(),
            )?,
            live_tail_raw_block: timed_finish_step(
                "sst_finish",
                LIVE_TAIL_RAW_BLOCK_COLUMN_FAMILY,
                || live_tail_raw_block_writer.finish(),
            )?,
            settled_segment_index: timed_finish_step(
                "sst_finish",
                SETTLED_SEGMENT_INDEX_COLUMN_FAMILY,
                || settled_segment_index_writer.finish(),
            )?,
            settled_raw_block_segment_index: timed_finish_step(
                "sst_finish",
                SETTLED_RAW_BLOCK_SEGMENT_INDEX_COLUMN_FAMILY,
                || settled_raw_block_segment_index_writer.finish(),
            )?,
            transaction_location: timed_finish_step(
                "sort_merge",
                TRANSACTION_LOCATION_COLUMN_FAMILY,
                || {
                    transaction_location_sorter.finish::<32>(
                        options.for_family(TRANSACTION_LOCATION_COLUMN_FAMILY),
                        sst_target_logical_bytes,
                    )
                },
            )?,
            tree_state_checkpoint: timed_finish_step(
                "sst_finish",
                TREE_STATE_CHECKPOINT_COLUMN_FAMILY,
                || tree_state_checkpoint_writer.finish(),
            )?,
            light_client_proof: timed_finish_step(
                "sst_finish",
                LIGHT_CLIENT_PROOF_COLUMN_FAMILY,
                || light_client_proof_writer.finish(),
            )?,
        };
        prepare_canonical_block_load(
            config.build_plan.network(),
            sequence,
            artifacts,
            predecessor_checkpoint_logical_bytes,
        )
    }
}

fn write_settled_segment_index_entry(
    writer: &mut OrderedSstWriter<'_>,
    sequence: Option<&mut BlockSequence>,
    entry: &SettledSegmentIndexEntry,
) -> Result<(), CanonicalStoreError> {
    let index_key = encode_block_position(entry.start_height);
    let index_bytes = entry.encode_v1()?;
    writer.put(&index_key, &index_bytes)?;
    let index_row_bytes = checked_row_bytes(index_key.len(), index_bytes.len())?;
    if let Some(seq) = sequence {
        seq.record_sealed_segment(index_row_bytes)?;
    }
    Ok(())
}

fn write_settled_raw_block_segment_index_entry(
    writer: &mut OrderedSstWriter<'_>,
    sequence: Option<&mut BlockSequence>,
    entry: &crate::settled_raw_block_segment::RawBlockSegmentIdentity,
) -> Result<(), CanonicalStoreError> {
    let index_key = encode_block_position(entry.start_height);
    let index_bytes = encode_raw_block_index_entry_v1(entry)?;
    writer.put(&index_key, &index_bytes)?;
    let index_row_bytes = checked_row_bytes(index_key.len(), index_bytes.len())?;
    if let Some(seq) = sequence {
        seq.record_sealed_raw_block_segment(index_row_bytes)?;
    }
    Ok(())
}

impl<'options> CanonicalBlockSstConfig<'options> {
    fn ordered_writer(
        self,
        artifact_label: &'static str,
        family: &'static str,
    ) -> Result<OrderedSstWriter<'options>, CanonicalStoreError> {
        Ok(OrderedSstWriter::new(
            self.staging_path,
            artifact_label,
            self.options.for_family(family),
            self.sst_target_logical_bytes,
        )?)
    }
}

struct CanonicalBlockSstArtifacts {
    header: SstFileSet,
    #[cfg(zinder_migration_rehearsal)]
    block_summary: SstFileSet,
    block_hash: SstFileSet,
    live_tail_block: SstFileSet,
    live_tail_raw_block: SstFileSet,
    settled_segment_index: SstFileSet,
    settled_raw_block_segment_index: SstFileSet,
    transaction_location: SstFileSet,
    tree_state_checkpoint: SstFileSet,
    light_client_proof: SstFileSet,
}

fn prepare_canonical_block_load(
    network: Network,
    sequence: BlockSequence,
    artifacts: CanonicalBlockSstArtifacts,
    predecessor_checkpoint_logical_bytes: u64,
) -> Result<PreparedCanonicalBlockLoad, CanonicalStoreError> {
    let CanonicalBlockSstArtifacts {
        header,
        #[cfg(zinder_migration_rehearsal)]
        block_summary,
        block_hash,
        live_tail_block,
        live_tail_raw_block,
        settled_segment_index,
        settled_raw_block_segment_index,
        transaction_location,
        tree_state_checkpoint,
        light_client_proof,
    } = artifacts;
    let sst_file_bytes = [
        header.file_bytes,
        #[cfg(zinder_migration_rehearsal)]
        block_summary.file_bytes,
        block_hash.file_bytes,
        live_tail_block.file_bytes,
        live_tail_raw_block.file_bytes,
        settled_segment_index.file_bytes,
        settled_raw_block_segment_index.file_bytes,
        transaction_location.file_bytes,
        tree_state_checkpoint.file_bytes,
        light_client_proof.file_bytes,
    ]
    .into_iter()
    .try_fold(0_u64, checked_add_sst_bytes)?;
    let tree_state_checkpoint_sst_bytes = tree_state_checkpoint.file_bytes;
    let families = vec![
        PreparedColumnFamily::new(BLOCK_HEADER_COLUMN_FAMILY, header),
        #[cfg(zinder_migration_rehearsal)]
        PreparedColumnFamily::new(
            super::rehearsal_step::BLOCK_SUMMARY_COLUMN_FAMILY,
            block_summary,
        ),
        PreparedColumnFamily::new(BLOCK_HASH_INDEX_COLUMN_FAMILY, block_hash),
        PreparedColumnFamily::new(LIVE_TAIL_BLOCK_COLUMN_FAMILY, live_tail_block),
        PreparedColumnFamily::new(LIVE_TAIL_RAW_BLOCK_COLUMN_FAMILY, live_tail_raw_block),
        PreparedColumnFamily::new(SETTLED_SEGMENT_INDEX_COLUMN_FAMILY, settled_segment_index),
        PreparedColumnFamily::new(
            SETTLED_RAW_BLOCK_SEGMENT_INDEX_COLUMN_FAMILY,
            settled_raw_block_segment_index,
        ),
        PreparedColumnFamily::new(TRANSACTION_LOCATION_COLUMN_FAMILY, transaction_location),
        PreparedColumnFamily::new(TREE_STATE_CHECKPOINT_COLUMN_FAMILY, tree_state_checkpoint),
        PreparedColumnFamily::new(LIGHT_CLIENT_PROOF_COLUMN_FAMILY, light_client_proof),
    ];
    let sst_file_count = families.iter().try_fold(0_u64, |count, family| {
        let family_count = u64::try_from(family.paths.len()).map_err(|_| {
            CanonicalStoreError::block_load_sequence("SST file count exceeds u64::MAX")
        })?;
        count.checked_add(family_count).ok_or_else(|| {
            CanonicalStoreError::block_load_sequence("SST file count exceeds u64::MAX")
        })
    })?;
    let family_evidence = families
        .iter()
        .map(|family| family.family_evidence.clone())
        .collect();

    let finished_sequence = sequence.finish(
        sst_file_bytes,
        sst_file_count,
        predecessor_checkpoint_logical_bytes,
        tree_state_checkpoint_sst_bytes,
    )?;
    Ok(PreparedCanonicalBlockLoad {
        network,
        families,
        evidence: finished_sequence.evidence,
        trusted_fresh_evidence: CanonicalTrustedFreshBlockEvidence {
            family_evidence,
            retained_sequence_checkpoints: finished_sequence.retained_sequence_checkpoints,
            logical_replay_bytes: finished_sequence.logical_replay_bytes,
        },
    })
}

enum TailOrSeal {
    LiveTail(EncodedLiveTail),
    Seal(usize),
}

/// Stored values encoded once per block for both the logical-byte accounting
/// and the SST/segment writers.
struct EncodedBlockValues {
    tail_or_seal: TailOrSeal,
    tree_state_checkpoint: Option<Vec<u8>>,
    light_client_proof: Option<Vec<u8>>,
}

impl EncodedBlockValues {
    fn encode(
        block: &CanonicalBuildBlock,
        stored_set: CanonicalStoredSet,
        goes_to_sealer: bool,
    ) -> Result<Self, CanonicalStoreError> {
        let tail_or_seal = if goes_to_sealer {
            let native_bytes =
                crate::proto_codec::encoded_compact_block_artifact_len(&block.compact_block);
            TailOrSeal::Seal(native_bytes)
        } else {
            TailOrSeal::LiveTail(encode_live_tail_from_build_block(block, stored_set)?)
        };
        Ok(Self {
            tail_or_seal,
            tree_state_checkpoint: block.tree_state_checkpoint.as_ref().map(|checkpoint| {
                encode_tree_state_checkpoint(checkpoint.block_time_seconds, &checkpoint.frontiers)
            }),
            light_client_proof: None,
        })
    }
}

pub(super) fn ingest_canonical_block_ssts(
    db: &DB,
    prepared: PreparedCanonicalBlockLoad,
) -> Result<IngestedCanonicalBlockLoad, CanonicalStoreError> {
    let mut staged_ssts = Vec::new();
    for family in prepared.families {
        if family.paths.is_empty() {
            continue;
        }
        let column_family = db.cf_handle(family.name).ok_or_else(|| {
            CanonicalStoreError::block_load_sequence(format!(
                "{} column family is absent",
                family.name
            ))
        })?;
        let mut options = IngestExternalFileOptions::default();
        options.set_move_files(true);
        options.set_snapshot_consistency(true);
        options.set_allow_global_seqno(false);
        options.set_allow_blocking_flush(false);
        timed_finish_step("ingest", family.name, || {
            db.ingest_external_file_cf_opts(&column_family, &options, family.paths)
        })
        .map_err(|source| CanonicalStoreError::RocksDbOperation {
            operation: "canonical block-family external SST ingestion",
            source,
        })?;
        staged_ssts.extend(family.staged_ssts);
    }
    let _manifest = sync_segments_manifest_from_db(db, prepared.network)?;
    Ok(IngestedCanonicalBlockLoad {
        evidence: prepared.evidence,
        staged_ssts,
        trusted_fresh_evidence: prepared.trusted_fresh_evidence,
    })
}

pub(super) struct IngestedCanonicalBlockLoad {
    pub(super) evidence: CanonicalBlockLoadEvidence,
    pub(super) staged_ssts: Vec<CanonicalStagedSstEvidence>,
    pub(super) trusted_fresh_evidence: CanonicalTrustedFreshBlockEvidence,
}

pub(super) fn canonical_block_families_are_empty(db: &DB) -> Result<bool, CanonicalStoreError> {
    for name in super::stored_set::CANONICAL_STAGED_SST_FAMILIES {
        let column_family = db.cf_handle(name).ok_or_else(|| {
            CanonicalStoreError::block_load_sequence(format!("{name} column family is absent"))
        })?;
        let mut iterator = db.raw_iterator_cf(&column_family);
        iterator.seek_to_first();
        if iterator.valid() {
            return Ok(false);
        }
        iterator
            .status()
            .map_err(|source| CanonicalStoreError::RocksDbOperation {
                operation: "canonical block-family empty-state validation",
                source,
            })?;
    }
    Ok(true)
}

pub(super) fn validate_persisted_commitment_tree_families(
    ctx: SegmentStoreContext<'_>,
    build_plan: &CanonicalStoreBuildPlan,
    tree_state_checkpoint_policy: ConstructionTreeStateCheckpointPolicy,
    evidence: &CanonicalBlockLoadEvidence,
) -> Result<(), CanonicalStoreError> {
    validate_persisted_tree_state_checkpoints(
        ctx,
        build_plan,
        tree_state_checkpoint_policy,
        evidence,
    )
}

pub(super) fn validate_source_tip_checkpoint(
    db: &DB,
    build_plan: &CanonicalStoreBuildPlan,
    evidence: &CanonicalBlockLoadEvidence,
    source_checkpoint: &CommitmentTreeCheckpoint,
) -> Result<(), CanonicalStoreError> {
    let expected_tip = build_plan.build_tip();
    if source_checkpoint.block_id != expected_tip
        || source_checkpoint.tip_metadata() != evidence.tip_metadata
    {
        return Err(CanonicalStoreError::source_tip_checkpoint(
            "source checkpoint identity or tree positions differ from the fixed canonical tip",
        ));
    }
    let family = db
        .cf_handle(TREE_STATE_CHECKPOINT_COLUMN_FAMILY)
        .ok_or_else(|| {
            CanonicalStoreError::source_tip_checkpoint(
                "tree_state_checkpoint column family is absent",
            )
        })?;
    let encoded_checkpoint = db
        .get_cf(&family, encode_block_position(expected_tip.height))
        .map_err(|source| CanonicalStoreError::RocksDbOperation {
            operation: "read fixed-tip tree-state checkpoint",
            source,
        })?
        .ok_or_else(|| {
            CanonicalStoreError::source_tip_checkpoint("fixed-tip tree-state checkpoint is absent")
        })?;
    let (block_time_seconds, frontiers) = decode_tree_state_checkpoint(&encoded_checkpoint)
        .map_err(|source| {
            CanonicalStoreError::source_tip_checkpoint(format!(
                "fixed-tip tree-state checkpoint is invalid: {source}"
            ))
        })?;
    if block_time_seconds != source_checkpoint.block_time_seconds
        || frontiers != source_checkpoint.frontiers
    {
        return Err(CanonicalStoreError::source_tip_checkpoint(
            "persisted fixed-tip checkpoint differs from the source-authenticated checkpoint",
        ));
    }
    Ok(())
}

pub(super) fn read_persisted_tip_metadata(
    ctx: SegmentStoreContext<'_>,
    tip: zinder_core::BlockId,
) -> Result<ChainTipMetadata, CanonicalStoreError> {
    read_persisted_tip_metadata_v2(ctx, tip)
}

pub(super) fn read_persisted_tip_checkpoint(
    db: &DB,
    tip: zinder_core::BlockId,
) -> Result<CommitmentTreeCheckpoint, CanonicalStoreError> {
    let family = db
        .cf_handle(TREE_STATE_CHECKPOINT_COLUMN_FAMILY)
        .ok_or_else(|| {
            CanonicalStoreError::live_commit("tree_state_checkpoint column family is absent")
        })?;
    let encoded_checkpoint = db
        .get_cf(&family, encode_block_position(tip.height))
        .map_err(|source| CanonicalStoreError::RocksDbOperation {
            operation: "read live append tip checkpoint",
            source,
        })?
        .ok_or_else(|| {
            CanonicalStoreError::live_commit(
                "authenticated visible tip has no persisted tree-state checkpoint",
            )
        })?;
    let (block_time_seconds, frontiers) = decode_tree_state_checkpoint(&encoded_checkpoint)
        .map_err(|source| {
            CanonicalStoreError::live_commit(format!(
                "authenticated visible-tip checkpoint is invalid: {source}"
            ))
        })?;
    Ok(CommitmentTreeCheckpoint::new(
        tip,
        block_time_seconds,
        frontiers,
    ))
}

fn validate_persisted_tree_state_checkpoints(
    ctx: SegmentStoreContext<'_>,
    build_plan: &CanonicalStoreBuildPlan,
    coverage: ConstructionTreeStateCheckpointPolicy,
    evidence: &CanonicalBlockLoadEvidence,
) -> Result<(), CanonicalStoreError> {
    let db = ctx.db;
    let family = db
        .cf_handle(TREE_STATE_CHECKPOINT_COLUMN_FAMILY)
        .ok_or_else(|| {
            CanonicalStoreError::block_load_sequence(
                "tree_state_checkpoint column family is absent",
            )
        })?;
    let predecessor = build_plan.history_predecessor();
    let mut previous_height: Option<BlockHeight> = None;
    let mut row_count = 0_u64;
    let mut tip_frontiers = None;
    for row in db.iterator_cf_opt(&family, super::uncached_read_options(), IteratorMode::Start) {
        let (key, encoded_checkpoint) =
            row.map_err(|source| CanonicalStoreError::RocksDbOperation {
                operation: "tree-state checkpoint persisted readback",
                source,
            })?;
        let height = zinder_core::wire::decode_height_key_ascending(&key).map_err(|source| {
            CanonicalStoreError::block_load_sequence(format!(
                "tree_state_checkpoint has an invalid height key: {source}"
            ))
        })?;
        let (block_time_seconds, frontiers) = decode_tree_state_checkpoint(&encoded_checkpoint)
            .map_err(|source| {
                CanonicalStoreError::block_load_sequence(format!(
                    "tree_state_checkpoint at height {} is invalid: {source}",
                    height.value()
                ))
            })?;
        match previous_height {
            None if height != predecessor.block_id.height
                || block_time_seconds != predecessor.block_time_seconds
                || frontiers != predecessor.frontiers =>
            {
                return Err(CanonicalStoreError::block_load_sequence(
                    "first persisted tree-state checkpoint does not match the history predecessor",
                ));
            }
            Some(previous) => {
                validate_persisted_checkpoint_step(
                    coverage,
                    previous,
                    height,
                    build_plan.build_tip().height,
                )?;
                if let Some(selection @ TreeStateCheckpointSelection::CommitmentBudget(_)) =
                    coverage.selection()
                {
                    validate_persisted_budget_step(ctx, build_plan, selection, previous, height)?;
                }
            }
            None => {}
        }
        if height == build_plan.build_tip().height {
            tip_frontiers = Some(frontiers);
        }
        previous_height = Some(height);
        row_count = row_count.checked_add(1).ok_or_else(|| {
            CanonicalStoreError::block_load_sequence(
                "persisted tree-state checkpoint count exceeds u64::MAX",
            )
        })?;
    }
    validate_tree_state_checkpoint_readback(
        row_count,
        previous_height,
        tip_frontiers.as_ref(),
        build_plan,
        evidence,
    )
}

fn validate_persisted_checkpoint_step(
    coverage: ConstructionTreeStateCheckpointPolicy,
    previous: BlockHeight,
    height: BlockHeight,
    build_tip_height: BlockHeight,
) -> Result<(), CanonicalStoreError> {
    let gap = height
        .value()
        .checked_sub(previous.value())
        .ok_or_else(|| {
            CanonicalStoreError::block_load_sequence(
                "persisted tree-state checkpoint heights do not increase",
            )
        })?;
    let max_gap = coverage.max_persisted_gap();
    if gap == 0 || gap > max_gap {
        return Err(CanonicalStoreError::block_load_sequence(format!(
            "persisted tree-state checkpoint gap {gap} exceeds {max_gap} blocks"
        )));
    }
    let crossed_cadence = previous.value() / TREE_STATE_CHECKPOINT_STRIDE
        != (height.value() - 1) / TREE_STATE_CHECKPOINT_STRIDE;
    if crossed_cadence
        || height > build_tip_height
        || (coverage == ConstructionTreeStateCheckpointPolicy::CadenceAndTip
            && !tree_state_checkpoint_required(height, build_tip_height))
    {
        return Err(CanonicalStoreError::block_load_sequence(format!(
            "persisted tree-state checkpoint at height {} is outside the selected construction coverage",
            height.value()
        )));
    }
    Ok(())
}

fn validate_persisted_budget_step(
    ctx: SegmentStoreContext<'_>,
    build_plan: &CanonicalStoreBuildPlan,
    selection: TreeStateCheckpointSelection,
    previous: BlockHeight,
    height: BlockHeight,
) -> Result<(), CanonicalStoreError> {
    let predecessor = build_plan.history_predecessor();
    let tree_sizes = |height: BlockHeight| {
        if height == predecessor.block_id.height {
            return Ok(predecessor.tip_metadata());
        }
        let compact = read_compact_block_split(ctx, height)?.ok_or_else(|| {
            CanonicalStoreError::block_load_sequence(format!(
                "compact block at height {} is absent during checkpoint validation",
                height.value(),
            ))
        })?;
        Ok(recorded_tree_sizes(&compact))
    };
    let anchored = tree_sizes(previous)?;
    if !selection.gap_satisfies(previous, height, &mut 0, |at| {
        if at == previous {
            Ok(anchored)
        } else {
            tree_sizes(at)
        }
    })? {
        return Err(CanonicalStoreError::block_load_sequence(format!(
            "the budget was already reached before height {}",
            height.value(),
        )));
    }
    if !tree_state_checkpoint_required(height, build_plan.build_tip().height)
        && !selection.requires_checkpoint_since(anchored, tree_sizes(height)?)
    {
        return Err(CanonicalStoreError::block_load_sequence(format!(
            "persisted tree-state checkpoint at height {} is outside the selected construction coverage: the budget has not been reached",
            height.value(),
        )));
    }
    Ok(())
}

fn validate_tree_state_checkpoint_readback(
    row_count: u64,
    last_height: Option<BlockHeight>,
    tip_frontiers: Option<&CommitmentTreeFrontiers>,
    build_plan: &CanonicalStoreBuildPlan,
    evidence: &CanonicalBlockLoadEvidence,
) -> Result<(), CanonicalStoreError> {
    if row_count == evidence.tree_state_checkpoint_count
        && last_height == Some(build_plan.build_tip().height)
        && tip_frontiers.map(CommitmentTreeFrontiers::tip_metadata) == Some(evidence.tip_metadata)
    {
        return Ok(());
    }
    Err(CanonicalStoreError::BlockLoadReadbackMismatch)
}

/// Requires a loaded checkpoint to carry a frontier for exactly the pools
/// active at its height.
///
/// A live commit derives its checkpoint by seeding an accumulator that checks
/// the same rule, so only the bulk loader, which takes checkpoints as given,
/// checks it here.
fn validate_tree_state_checkpoint_pools(
    network_upgrade_activations: &NetworkUpgradeActivations,
    block: &CanonicalBuildBlock,
) -> Result<(), CanonicalStoreError> {
    let Some(checkpoint) = &block.tree_state_checkpoint else {
        return Ok(());
    };
    frontier_presence_mismatch(
        network_upgrade_activations,
        checkpoint.block_id.height,
        &checkpoint.frontiers,
    )
    .map_or(Ok(()), |mismatch| {
        Err(CanonicalStoreError::block_load_sequence(format!(
            "block {} tree-state checkpoint {}",
            checkpoint.block_id.height.value(),
            mismatch.describe()
        )))
    })
}

pub(super) fn validate_live_block(
    stored_set: &CanonicalStoredSet,
    block: &CanonicalBuildBlock,
) -> Result<(), CanonicalStoreError> {
    validate_block(stored_set, block)?;
    validate_tree_state_checkpoint(true, block)
}

fn validate_block(
    stored_set: &CanonicalStoredSet,
    block: &CanonicalBuildBlock,
) -> Result<(), CanonicalStoreError> {
    let header = &block.facts.block_header;
    let height = header.height;
    if block.replay_envelope.block_height() != height
        || block.replay_envelope.block_hash() != header.block_hash
        || block.replay_envelope.parent_hash() != header.parent_hash
        || block.replay_envelope.reference_digest()
            != block
                .facts
                .digest(CanonicalBlockFactsDigestVersion::CURRENT)
    {
        return Err(CanonicalStoreError::block_load_sequence(format!(
            "block {} replay envelope does not match its canonical facts",
            height.value()
        )));
    }
    if block.compact_block.height() != height
        || block.compact_block.block_hash() != header.block_hash
    {
        return Err(CanonicalStoreError::block_load_sequence(format!(
            "block {} compact artifact does not match its canonical facts",
            height.value()
        )));
    }
    validate_compact_block_payload(block)?;
    validate_transaction_blobs(stored_set, block)?;
    validate_block_blob(stored_set, block)?;
    if block.proof_input.is_some() != stored_set.light_client_proofs() {
        return Err(CanonicalStoreError::block_load_sequence(format!(
            "block {} light-client proof input presence does not match the store's proof retention",
            height.value()
        )));
    }
    Ok(())
}

pub(super) fn validate_compact_block_payload(
    block: &CanonicalBuildBlock,
) -> Result<(), CanonicalStoreError> {
    let header = &block.facts.block_header;
    let compact = &block.compact_block;
    let metadata = compact.chain_metadata();
    if compact.height() != header.height
        || compact.block_hash() != header.block_hash
        || compact.previous_block_hash() != header.parent_hash
        || u32::try_from(header.block_time).ok() != Some(compact.time())
        || metadata.sapling_commitment_tree_size != block.tip_metadata.sapling_commitment_tree_size
        || metadata.orchard_commitment_tree_size != block.tip_metadata.orchard_commitment_tree_size
        || metadata.ironwood_commitment_tree_size
            != block.tip_metadata.ironwood_commitment_tree_size
    {
        return Err(CanonicalStoreError::block_load_sequence(format!(
            "block {} compact payload identity or tree positions do not match canonical facts",
            header.height.value()
        )));
    }
    for compact_transaction in compact.transactions() {
        let transaction = usize::try_from(compact_transaction.index)
            .ok()
            .and_then(|index| block.facts.transactions.get(index))
            .ok_or_else(|| {
                CanonicalStoreError::block_load_sequence(format!(
                    "block {} compact transaction index {} is absent from canonical facts",
                    header.height.value(),
                    compact_transaction.index
                ))
            })?;
        if transaction.public_facts.transaction_id != compact_transaction.transaction_id {
            return Err(CanonicalStoreError::block_load_sequence(format!(
                "block {} compact transaction {} has the wrong transaction id",
                header.height.value(),
                compact_transaction.index
            )));
        }
    }
    Ok(())
}

fn validate_transaction_blobs(
    stored_set: &CanonicalStoredSet,
    block: &CanonicalBuildBlock,
) -> Result<(), CanonicalStoreError> {
    let height = block.facts.block_header.height;
    let expected_blob_count = if stored_set.contains(CanonicalStoredData::TransactionBodies) {
        block.facts.transactions.len()
    } else {
        0
    };
    if block.transaction_blobs.len() != expected_blob_count {
        return Err(CanonicalStoreError::block_load_sequence(format!(
            "block {} requires {} raw transaction blobs under {} retention but contains {}",
            height.value(),
            expected_blob_count,
            stored_set.raw_blob_retention(),
            block.transaction_blobs.len()
        )));
    }
    for (transaction_index, (transaction, blob)) in block
        .facts
        .transactions
        .iter()
        .zip(&block.transaction_blobs)
        .enumerate()
    {
        let transaction_index = u32::try_from(transaction_index).map_err(|_| {
            CanonicalStoreError::block_load_sequence(format!(
                "block {} transaction count exceeds u32::MAX",
                height.value()
            ))
        })?;
        let location = blob.location;
        if location.transaction_id != transaction.public_facts.transaction_id
            || location.block_height != height
            || location.block_hash != block.facts.block_header.block_hash
            || location.tx_index_in_block != transaction_index
        {
            return Err(CanonicalStoreError::block_load_sequence(format!(
                "block {} transaction {transaction_index} raw blob has the wrong location",
                height.value()
            )));
        }
        if SerializedBytesDigest::from_serialized_bytes(&blob.raw_transaction_bytes)
            != transaction.serialized_bytes_digest
        {
            return Err(CanonicalStoreError::block_load_sequence(format!(
                "block {} transaction {transaction_index} raw bytes do not match canonical facts",
                height.value()
            )));
        }
    }
    Ok(())
}

fn validate_block_blob(
    stored_set: &CanonicalStoredSet,
    block: &CanonicalBuildBlock,
) -> Result<(), CanonicalStoreError> {
    let header = &block.facts.block_header;
    let height = header.height;
    match (
        stored_set.contains(CanonicalStoredData::BlockBodies),
        &block.block_blob,
    ) {
        (false, Some(_)) => {
            return Err(CanonicalStoreError::block_load_sequence(format!(
                "block {} unexpectedly contains a raw block under {} retention",
                height.value(),
                stored_set.raw_blob_retention()
            )));
        }
        (true, None) => {
            return Err(CanonicalStoreError::block_load_sequence(format!(
                "block {} is missing its raw block under {} retention",
                height.value(),
                stored_set.raw_blob_retention()
            )));
        }
        (true, Some(blob))
            if blob.height != height
                || blob.block_hash != header.block_hash
                || blob.parent_hash != header.parent_hash =>
        {
            return Err(CanonicalStoreError::block_load_sequence(format!(
                "block {} raw block identity does not match its canonical facts",
                height.value()
            )));
        }
        (true, Some(blob))
            if SerializedBytesDigest::from_serialized_bytes(&blob.raw_block_bytes)
                != block.facts.serialized_bytes_digest =>
        {
            return Err(CanonicalStoreError::block_load_sequence(format!(
                "block {} raw bytes do not match canonical facts",
                height.value()
            )));
        }
        (false, None) | (true, Some(_)) => {}
    }
    Ok(())
}

fn validate_tree_state_checkpoint(
    checkpoint_required: bool,
    block: &CanonicalBuildBlock,
) -> Result<(), CanonicalStoreError> {
    let header = &block.facts.block_header;
    let height = header.height;
    match (checkpoint_required, &block.tree_state_checkpoint) {
        (true, None) => {
            return Err(CanonicalStoreError::block_load_sequence(format!(
                "block {} is missing its required tree-state checkpoint",
                height.value()
            )));
        }
        (false, Some(_)) => {
            return Err(CanonicalStoreError::block_load_sequence(format!(
                "block {} has a tree-state checkpoint outside the selected construction coverage",
                height.value()
            )));
        }
        (true, Some(checkpoint))
            if checkpoint.block_id.height != height
                || checkpoint.block_id.hash != header.block_hash
                || i64::from(checkpoint.block_time_seconds) != header.block_time
                || checkpoint.tip_metadata() != block.tip_metadata =>
        {
            return Err(CanonicalStoreError::block_load_sequence(format!(
                "block {} tree-state checkpoint does not match its canonical identity and tree positions",
                height.value()
            )));
        }
        (true, Some(_)) | (false, None) => {}
    }
    Ok(())
}

fn tree_state_checkpoint_required(height: BlockHeight, build_tip_height: BlockHeight) -> bool {
    height == build_tip_height || height.value().is_multiple_of(TREE_STATE_CHECKPOINT_STRIDE)
}

struct BlockSequence {
    first_height: BlockHeight,
    first_parent_hash: BlockHash,
    first_hash: BlockHash,
    tip_height: BlockHeight,
    tip_hash: BlockHash,
    tip_metadata: ChainTipMetadata,
    block_count: u64,
    transaction_count: u64,
    settled_segment_index_count: u64,
    live_tail_block_count: u64,
    live_tail_raw_block_count: u64,
    transaction_blob_count: u64,
    block_blob_count: u64,
    tree_state_checkpoint_count: u64,
    light_client_proof_count: u64,
    family_logical_bytes: BlockFamilyLogicalBytes,
    settled_segment_index_logical_bytes: u64,
    settled_raw_block_segment_index_logical_bytes: u64,
    transaction_blob_logical_bytes: u64,
    block_blob_logical_bytes: u64,
    logical_replay_bytes: u64,
    sequence_digest: CanonicalBlockFactsSequenceDigestBuilder,
    retained_checkpoint_count: usize,
    retained_sequence_checkpoints: VecDeque<CanonicalSequenceCheckpoint>,
}

#[derive(Clone, Copy)]
#[allow(
    clippy::struct_excessive_bools,
    reason = "per-block presence flags retained for cold readiness evidence"
)]
struct BlockSequenceRow {
    height: BlockHeight,
    block_hash: BlockHash,
    parent_hash: BlockHash,
    tip_metadata: ChainTipMetadata,
    transaction_count: u64,
    has_live_tail_block: bool,
    has_live_tail_raw_block: bool,
    transaction_blob_count: u64,
    has_block_blob: bool,
    has_tree_state_checkpoint: bool,
    has_light_client_proof: bool,
    family_logical_bytes: BlockFamilyLogicalBytes,
    transaction_blob_logical_bytes: u64,
    block_blob_logical_bytes: u64,
    replay_value_bytes: u64,
    facts_digest: zinder_canonical_facts::CanonicalBlockFactsDigest,
}

#[derive(Clone, Copy)]
struct BlockFamilyLogicalBytes {
    block_header: u64,
    #[cfg(zinder_migration_rehearsal)]
    block_summary: u64,
    block_hash_index: u64,
    live_tail_block: u64,
    live_tail_raw_block: u64,
    transaction_location: u64,
    tree_state_checkpoint: u64,
    light_client_proof: u64,
}

impl BlockSequenceRow {
    /// Measures a block that already passed `validate_block`, which requires
    /// its replay envelope's reference digest to equal its facts digest.
    fn from_validated_block(
        block: &CanonicalBuildBlock,
        encoded: &EncodedBlockValues,
    ) -> Result<Self, CanonicalStoreError> {
        let transaction_count = u64::try_from(block.facts.transactions.len()).map_err(|_| {
            CanonicalStoreError::block_load_sequence("transaction count exceeds u64::MAX")
        })?;
        let transaction_blob_count =
            u64::try_from(block.transaction_blobs.len()).map_err(|_| {
                CanonicalStoreError::block_load_sequence("transaction blob count exceeds u64::MAX")
            })?;
        let mut transaction_location_logical_bytes = 0;
        for _ in &block.facts.transactions {
            transaction_location_logical_bytes = checked_add_row_bytes(
                transaction_location_logical_bytes,
                32,
                TRANSACTION_LOCATION_VALUE_LEN,
            )?;
        }
        let mut transaction_blob_logical_bytes = 0;
        for transaction_blob in &block.transaction_blobs {
            transaction_blob_logical_bytes = checked_add_row_bytes(
                transaction_blob_logical_bytes,
                8,
                transaction_blob.raw_transaction_bytes.len(),
            )?;
        }
        let block_blob_logical_bytes = block.block_blob.as_ref().map_or(Ok(0), |block_blob| {
            checked_row_bytes(4, block_blob.raw_block_bytes.len())
        })?;
        let (
            has_live_tail_block,
            live_tail_block_logical_bytes,
            has_live_tail_raw_block,
            live_tail_raw_block_logical_bytes,
        ) = match &encoded.tail_or_seal {
            TailOrSeal::LiveTail(split) => {
                let raw = match &split.raw_block_bytes {
                    Some(bytes) => (true, checked_row_bytes(4, bytes.len())?),
                    None => (false, 0),
                };
                (
                    true,
                    checked_row_bytes(4, split.block_bytes.len())?,
                    raw.0,
                    raw.1,
                )
            }
            TailOrSeal::Seal(_) => (false, 0, false, 0),
        };
        let tree_state_checkpoint_logical_bytes =
            optional_height_row_bytes(encoded.tree_state_checkpoint.as_deref())?;
        let light_client_proof_logical_bytes =
            optional_height_row_bytes(encoded.light_client_proof.as_deref())?;
        let family_logical_bytes = BlockFamilyLogicalBytes::for_row(
            live_tail_block_logical_bytes,
            live_tail_raw_block_logical_bytes,
            transaction_location_logical_bytes,
            tree_state_checkpoint_logical_bytes,
            light_client_proof_logical_bytes,
        )?;
        Ok(Self {
            height: block.facts.block_header.height,
            block_hash: block.facts.block_header.block_hash,
            parent_hash: block.facts.block_header.parent_hash,
            tip_metadata: block.tip_metadata,
            transaction_count,
            has_live_tail_block,
            has_live_tail_raw_block,
            transaction_blob_count,
            has_block_blob: block.block_blob.is_some(),
            has_tree_state_checkpoint: block.tree_state_checkpoint.is_some(),
            has_light_client_proof: encoded.light_client_proof.is_some(),
            family_logical_bytes,
            transaction_blob_logical_bytes,
            block_blob_logical_bytes,
            replay_value_bytes: u64::try_from(block.replay_envelope.as_bytes().len()).map_err(
                |_| CanonicalStoreError::block_load_sequence("replay byte length exceeds u64::MAX"),
            )?,
            facts_digest: block.replay_envelope.reference_digest(),
        })
    }
}

impl BlockFamilyLogicalBytes {
    fn for_row(
        live_tail_block: u64,
        live_tail_raw_block: u64,
        transaction_location: u64,
        tree_state_checkpoint: u64,
        light_client_proof: u64,
    ) -> Result<Self, CanonicalStoreError> {
        Ok(Self {
            block_header: checked_row_bytes(4, BLOCK_HEADER_VALUE_LEN)?,
            #[cfg(zinder_migration_rehearsal)]
            block_summary: checked_row_bytes(4, super::rehearsal_step::BLOCK_SUMMARY_VALUE_LEN)?,
            block_hash_index: checked_row_bytes(32, 4)?,
            live_tail_block,
            live_tail_raw_block,
            transaction_location,
            tree_state_checkpoint,
            light_client_proof,
        })
    }

    fn checked_add(self, row: Self) -> Result<Self, CanonicalStoreError> {
        Ok(Self {
            block_header: checked_add_logical_bytes(self.block_header, row.block_header)?,
            #[cfg(zinder_migration_rehearsal)]
            block_summary: checked_add_logical_bytes(self.block_summary, row.block_summary)?,
            block_hash_index: checked_add_logical_bytes(
                self.block_hash_index,
                row.block_hash_index,
            )?,
            live_tail_block: checked_add_logical_bytes(self.live_tail_block, row.live_tail_block)?,
            live_tail_raw_block: checked_add_logical_bytes(
                self.live_tail_raw_block,
                row.live_tail_raw_block,
            )?,
            transaction_location: checked_add_logical_bytes(
                self.transaction_location,
                row.transaction_location,
            )?,
            tree_state_checkpoint: checked_add_logical_bytes(
                self.tree_state_checkpoint,
                row.tree_state_checkpoint,
            )?,
            light_client_proof: checked_add_logical_bytes(
                self.light_client_proof,
                row.light_client_proof,
            )?,
        })
    }

    fn checked_sum(self) -> Result<u64, CanonicalStoreError> {
        [
            self.block_header,
            #[cfg(zinder_migration_rehearsal)]
            self.block_summary,
            self.block_hash_index,
            self.live_tail_block,
            self.live_tail_raw_block,
            self.transaction_location,
            self.tree_state_checkpoint,
            self.light_client_proof,
        ]
        .into_iter()
        .try_fold(0_u64, checked_add_logical_bytes)
    }
}

impl BlockSequence {
    fn new(
        row: BlockSequenceRow,
        retained_checkpoint_count: usize,
    ) -> Result<Self, CanonicalStoreError> {
        let mut sequence_digest = CanonicalBlockFactsSequenceDigestBuilder::new(
            CanonicalBlockFactsSequenceDigestVersion::V1,
        );
        sequence_digest.try_append(row.facts_digest).map_err(|_| {
            CanonicalStoreError::block_load_sequence("block sequence count exceeds u64::MAX")
        })?;
        let mut sequence = Self {
            first_height: row.height,
            first_parent_hash: row.parent_hash,
            first_hash: row.block_hash,
            tip_height: row.height,
            tip_hash: row.block_hash,
            tip_metadata: row.tip_metadata,
            block_count: 1,
            transaction_count: row.transaction_count,
            settled_segment_index_count: 0,
            live_tail_block_count: u64::from(row.has_live_tail_block),
            live_tail_raw_block_count: u64::from(row.has_live_tail_raw_block),
            transaction_blob_count: row.transaction_blob_count,
            block_blob_count: u64::from(row.has_block_blob),
            tree_state_checkpoint_count: u64::from(row.has_tree_state_checkpoint),
            light_client_proof_count: u64::from(row.has_light_client_proof),
            family_logical_bytes: row.family_logical_bytes,
            settled_segment_index_logical_bytes: 0,
            settled_raw_block_segment_index_logical_bytes: 0,
            transaction_blob_logical_bytes: row.transaction_blob_logical_bytes,
            block_blob_logical_bytes: row.block_blob_logical_bytes,
            logical_replay_bytes: row.replay_value_bytes,
            sequence_digest,
            retained_checkpoint_count,
            retained_sequence_checkpoints: VecDeque::new(),
        };
        sequence.retain_checkpoint();
        Ok(sequence)
    }

    fn record_sealed_segment(&mut self, row_bytes: u64) -> Result<(), CanonicalStoreError> {
        self.settled_segment_index_count = self
            .settled_segment_index_count
            .checked_add(1)
            .ok_or_else(|| {
                CanonicalStoreError::block_load_sequence(
                    "settled segment index count exceeds u64::MAX",
                )
            })?;
        self.settled_segment_index_logical_bytes =
            checked_add_logical_bytes(self.settled_segment_index_logical_bytes, row_bytes)?;
        Ok(())
    }

    fn record_sealed_raw_block_segment(
        &mut self,
        row_bytes: u64,
    ) -> Result<(), CanonicalStoreError> {
        self.settled_raw_block_segment_index_logical_bytes = checked_add_logical_bytes(
            self.settled_raw_block_segment_index_logical_bytes,
            row_bytes,
        )?;
        Ok(())
    }

    fn append(&mut self, row: BlockSequenceRow) -> Result<(), CanonicalStoreError> {
        if self.tip_height.next() != Some(row.height) {
            return Err(CanonicalStoreError::block_load_sequence(format!(
                "height {} does not immediately follow height {}",
                row.height.value(),
                self.tip_height.value()
            )));
        }
        if row.parent_hash != self.tip_hash {
            return Err(CanonicalStoreError::block_load_sequence(format!(
                "block {} parent does not match the preceding block",
                row.height.value()
            )));
        }
        if row.tip_metadata.sapling_commitment_tree_size
            < self.tip_metadata.sapling_commitment_tree_size
            || row.tip_metadata.orchard_commitment_tree_size
                < self.tip_metadata.orchard_commitment_tree_size
            || row.tip_metadata.ironwood_commitment_tree_size
                < self.tip_metadata.ironwood_commitment_tree_size
        {
            return Err(CanonicalStoreError::block_load_sequence(format!(
                "block {} commitment-tree positions move backwards",
                row.height.value()
            )));
        }
        self.block_count = self.block_count.checked_add(1).ok_or_else(|| {
            CanonicalStoreError::block_load_sequence("block count exceeds u64::MAX")
        })?;
        self.append_family_counts(&row)?;
        self.family_logical_bytes = self
            .family_logical_bytes
            .checked_add(row.family_logical_bytes)?;
        self.logical_replay_bytes = self
            .logical_replay_bytes
            .checked_add(row.replay_value_bytes)
            .ok_or_else(|| {
                CanonicalStoreError::block_load_sequence("replay bytes exceed u64::MAX")
            })?;
        self.sequence_digest
            .try_append(row.facts_digest)
            .map_err(|_| {
                CanonicalStoreError::block_load_sequence("block sequence count exceeds u64::MAX")
            })?;
        self.tip_height = row.height;
        self.tip_hash = row.block_hash;
        self.tip_metadata = row.tip_metadata;
        self.retain_checkpoint();
        Ok(())
    }

    fn append_family_counts(&mut self, row: &BlockSequenceRow) -> Result<(), CanonicalStoreError> {
        self.transaction_count = self
            .transaction_count
            .checked_add(row.transaction_count)
            .ok_or_else(|| {
                CanonicalStoreError::block_load_sequence("transaction count exceeds u64::MAX")
            })?;
        self.live_tail_block_count = self
            .live_tail_block_count
            .checked_add(u64::from(row.has_live_tail_block))
            .ok_or_else(|| {
                CanonicalStoreError::block_load_sequence("live tail block count exceeds u64::MAX")
            })?;
        self.live_tail_raw_block_count = self
            .live_tail_raw_block_count
            .checked_add(u64::from(row.has_live_tail_raw_block))
            .ok_or_else(|| {
                CanonicalStoreError::block_load_sequence(
                    "live tail raw block count exceeds u64::MAX",
                )
            })?;
        self.transaction_blob_count = self
            .transaction_blob_count
            .checked_add(row.transaction_blob_count)
            .ok_or_else(|| {
                CanonicalStoreError::block_load_sequence("transaction blob count exceeds u64::MAX")
            })?;
        self.block_blob_count = self
            .block_blob_count
            .checked_add(u64::from(row.has_block_blob))
            .ok_or_else(|| {
                CanonicalStoreError::block_load_sequence("block blob count exceeds u64::MAX")
            })?;
        self.tree_state_checkpoint_count = self
            .tree_state_checkpoint_count
            .checked_add(u64::from(row.has_tree_state_checkpoint))
            .ok_or_else(|| {
                CanonicalStoreError::block_load_sequence(
                    "tree-state checkpoint count exceeds u64::MAX",
                )
            })?;
        self.light_client_proof_count = self
            .light_client_proof_count
            .checked_add(u64::from(row.has_light_client_proof))
            .ok_or_else(|| {
                CanonicalStoreError::block_load_sequence(
                    "light-client proof count exceeds u64::MAX",
                )
            })?;
        self.transaction_blob_logical_bytes = checked_add_logical_bytes(
            self.transaction_blob_logical_bytes,
            row.transaction_blob_logical_bytes,
        )?;
        self.block_blob_logical_bytes =
            checked_add_logical_bytes(self.block_blob_logical_bytes, row.block_blob_logical_bytes)?;
        Ok(())
    }

    fn retain_checkpoint(&mut self) {
        self.retained_sequence_checkpoints.push_back(
            CanonicalSequenceCheckpoint::from_admitted_parts(
                zinder_core::BlockId::new(self.tip_height, self.tip_hash),
                self.block_count,
                self.sequence_digest.clone().finish(),
                self.logical_replay_bytes,
            ),
        );
        if self.retained_sequence_checkpoints.len() > self.retained_checkpoint_count {
            self.retained_sequence_checkpoints.pop_front();
        }
    }

    fn finish(
        self,
        sst_file_bytes: u64,
        sst_file_count: u64,
        predecessor_checkpoint_logical_bytes: u64,
        tree_state_checkpoint_sst_bytes: u64,
    ) -> Result<FinishedBlockSequence, CanonicalStoreError> {
        let mut family_logical_bytes = self.family_logical_bytes;
        family_logical_bytes.tree_state_checkpoint = checked_add_logical_bytes(
            family_logical_bytes.tree_state_checkpoint,
            predecessor_checkpoint_logical_bytes,
        )?;
        let logical_bytes = checked_add_logical_bytes(
            checked_add_logical_bytes(
                family_logical_bytes.checked_sum()?,
                self.settled_segment_index_logical_bytes,
            )?,
            self.settled_raw_block_segment_index_logical_bytes,
        )?;
        let evidence = CanonicalBlockLoadEvidence {
            first_height: self.first_height,
            first_parent_hash: self.first_parent_hash,
            first_hash: self.first_hash,
            tip_height: self.tip_height,
            tip_hash: self.tip_hash,
            tip_metadata: self.tip_metadata,
            block_count: self.block_count,
            transaction_count: self.transaction_count,
            block_header_count: self.block_count,
            block_hash_index_count: self.block_count,
            settled_segment_index_count: self.settled_segment_index_count,
            live_tail_block_count: self.live_tail_block_count,
            live_tail_raw_block_count: self.live_tail_raw_block_count,
            transaction_location_count: self.transaction_count,
            transaction_blob_count: self.transaction_blob_count,
            block_blob_count: self.block_blob_count,
            tree_state_checkpoint_count: self
                .tree_state_checkpoint_count
                .checked_add(1)
                .ok_or_else(|| {
                    CanonicalStoreError::block_load_sequence(
                        "tree-state checkpoint count exceeds u64::MAX",
                    )
                })?,
            block_header_logical_bytes: family_logical_bytes.block_header,
            block_hash_index_logical_bytes: family_logical_bytes.block_hash_index,
            logical_replay_bytes: self.logical_replay_bytes,
            settled_segment_index_logical_bytes: self.settled_segment_index_logical_bytes,
            live_tail_block_logical_bytes: family_logical_bytes.live_tail_block,
            live_tail_raw_block_logical_bytes: family_logical_bytes.live_tail_raw_block,
            transaction_location_logical_bytes: family_logical_bytes.transaction_location,
            transaction_blob_logical_bytes: self.transaction_blob_logical_bytes,
            block_blob_logical_bytes: self.block_blob_logical_bytes,
            tree_state_checkpoint_logical_bytes: family_logical_bytes.tree_state_checkpoint,
            tree_state_checkpoint_sst_bytes,
            light_client_proof_count: self.light_client_proof_count,
            light_client_proof_logical_bytes: family_logical_bytes.light_client_proof,
            logical_bytes,
            sst_file_bytes,
            sst_file_count,
            replay_format_version: CanonicalBlockReplayFormatVersion::CURRENT,
            block_digest_version: CanonicalBlockFactsDigestVersion::CURRENT,
            sequence_digest_version: CanonicalBlockFactsSequenceDigestVersion::V1,
            sequence_digest: self.sequence_digest.finish(),
        };
        Ok(FinishedBlockSequence {
            evidence,
            retained_sequence_checkpoints: self.retained_sequence_checkpoints,
            logical_replay_bytes: self.logical_replay_bytes,
        })
    }
}

struct FinishedBlockSequence {
    evidence: CanonicalBlockLoadEvidence,
    retained_sequence_checkpoints: VecDeque<CanonicalSequenceCheckpoint>,
    logical_replay_bytes: u64,
}

impl PreparedColumnFamily {
    fn new(name: &'static str, files: SstFileSet) -> Self {
        let family_evidence = CanonicalConstructionFamilyEvidence::from_ordered_writer(
            name,
            files.logical_family_evidence,
        );
        let staged_ssts = files
            .files
            .into_iter()
            .map(|file| CanonicalStagedSstEvidence { family: name, file })
            .collect();
        Self {
            name,
            paths: files.paths,
            staged_ssts,
            family_evidence,
        }
    }
}

fn checked_row_bytes(key_len: usize, value_len: usize) -> Result<u64, CanonicalStoreError> {
    let row_len = key_len.checked_add(value_len).ok_or_else(|| {
        CanonicalStoreError::block_load_sequence("logical row byte count exceeds usize::MAX")
    })?;
    u64::try_from(row_len).map_err(|_| {
        CanonicalStoreError::block_load_sequence("logical row byte count exceeds u64::MAX")
    })
}

/// Logical bytes of an optional value keyed by a four-byte block height.
fn optional_height_row_bytes(encoded: Option<&[u8]>) -> Result<u64, CanonicalStoreError> {
    encoded.map_or(Ok(0), |bytes| checked_row_bytes(4, bytes.len()))
}

fn checked_add_row_bytes(
    total: u64,
    key_len: usize,
    value_len: usize,
) -> Result<u64, CanonicalStoreError> {
    total
        .checked_add(checked_row_bytes(key_len, value_len)?)
        .ok_or_else(|| {
            CanonicalStoreError::block_load_sequence("logical byte count exceeds u64::MAX")
        })
}

fn checked_add_sst_bytes(total: u64, file_bytes: u64) -> Result<u64, CanonicalStoreError> {
    total.checked_add(file_bytes).ok_or_else(|| {
        CanonicalStoreError::block_load_sequence("physical SST byte count exceeds u64::MAX")
    })
}

fn checked_add_logical_bytes(total: u64, bytes: u64) -> Result<u64, CanonicalStoreError> {
    total.checked_add(bytes).ok_or_else(|| {
        CanonicalStoreError::block_load_sequence("logical byte count exceeds u64::MAX")
    })
}
