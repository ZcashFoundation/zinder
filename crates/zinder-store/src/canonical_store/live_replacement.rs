//! Atomic canonical suffix replacement.

use std::collections::HashSet;

use rust_rocksdb::{DB, WriteBatch, WriteOptions};
use zinder_canonical_facts::{
    CanonicalBlockFactsDigestVersion, CanonicalBlockFactsSequenceDigestBuilder,
    CanonicalBlockReplayFormatVersion, encode_canonical_block_replay,
};
use zinder_core::{
    BlockCommitmentBatchInput, BlockFinalNoteCommitmentRoots, BlockHeight, BlockHeightRange,
    BlockId, ChainEpochId, CommitmentTreeAccumulator, CommitmentTreeCheckpoint,
    CommitmentTreeSnapshot, NetworkUpgradeActivations, SubtreeRootArtifact, SubtreeRootHash,
    UnixTimestampMillis,
    history::HistoryTree,
    wire::{encode_internal_block_hash, encode_internal_transaction_id},
};

use super::{
    CanonicalBuildBlock, CanonicalBuildSubtreeRoot, CanonicalEventFence, CanonicalStoreError,
    CanonicalStoreReadyEvidence, CanonicalStoredData, RocksDbCanonicalStore,
    block_load::{
        decode_stored_tree_state_roots, encode_block_position, read_persisted_tip_metadata,
        validate_live_block,
    },
    block_replay::{read_persisted_replay, resume_persisted_sequence_checkpoint},
    control::encode_ready_store_control_with_revisions,
    displaced_archive::{
        CanonicalDisplacedBlock, DisplacedArchiveEvent, PreparedDisplacedArchiveWrite,
    },
    light_client_proof_rows::{encode_live_proof_row, resume_history_tree},
    live_commit::{PreparedLiveBlockRows, event_fence_from_ready, next_live_fence},
    publication::{
        advance_ready_replay_tail, column_family, encode_live_chain_epoch, encode_live_event,
        validate_live_replacement_publication,
    },
    rocksdb::{
        BLOCK_HASH_INDEX_COLUMN_FAMILY, BLOCK_HEADER_COLUMN_FAMILY,
        BLOCK_SPENT_OUTPUT_SCRIPTS_COLUMN_FAMILY, BLOCK_SPENT_OUTPUTS_COLUMN_FAMILY,
        CHAIN_EPOCH_COLUMN_FAMILY, CHAIN_EVENT_COLUMN_FAMILY, LIGHT_CLIENT_PROOF_COLUMN_FAMILY,
        LIVE_TAIL_BLOCK_COLUMN_FAMILY, LIVE_TAIL_RAW_BLOCK_COLUMN_FAMILY, STORE_CONTROL_KEY,
        SUBTREE_ROOT_COLUMN_FAMILY, TRANSACTION_LOCATION_COLUMN_FAMILY,
        TREE_STATE_CHECKPOINT_COLUMN_FAMILY,
    },
    settled_segments::store_access,
    stored_set::required_subtree_root_ranges,
    subtree_load::encode_subtree_root_key,
};

/// One replacement block and the caller-authenticated roots of the subtrees it completes.
#[derive(Debug)]
pub struct CanonicalReplacementBlock {
    block: CanonicalBuildBlock,
    subtree_roots: Vec<CanonicalBuildSubtreeRoot>,
}

impl CanonicalReplacementBlock {
    /// Creates one ordered replacement block.
    #[must_use]
    pub const fn new(
        block: CanonicalBuildBlock,
        subtree_roots: Vec<CanonicalBuildSubtreeRoot>,
    ) -> Self {
        Self {
            block,
            subtree_roots,
        }
    }
}

/// A nonempty canonical suffix replacement against one authenticated fence.
#[derive(Debug)]
pub struct CanonicalLiveReplacement {
    expected_fence: CanonicalEventFence,
    blocks: Vec<CanonicalReplacementBlock>,
    created_at: UnixTimestampMillis,
}

impl CanonicalLiveReplacement {
    /// Creates one replacement command. Admission rejects an empty or non-suffix range.
    #[must_use]
    pub const fn new(
        expected_fence: CanonicalEventFence,
        blocks: Vec<CanonicalReplacementBlock>,
        created_at: UnixTimestampMillis,
    ) -> Self {
        Self {
            expected_fence,
            blocks,
            created_at,
        }
    }
}

impl RocksDbCanonicalStore {
    /// Reconstructs the exact local tree checkpoint at a candidate replacement parent.
    ///
    /// The candidate must be part of the admitted canonical suffix at or above
    /// the authenticated settled anchor. Reconstruction reads at most the
    /// persisted reorg window and never contacts an upstream source.
    pub fn replacement_parent_checkpoint(
        &self,
        parent: BlockId,
        network_upgrade_activations: &NetworkUpgradeActivations,
    ) -> Result<CommitmentTreeCheckpoint, CanonicalStoreError> {
        validate_activation_identity(self, network_upgrade_activations)?;
        let anchor = self.append_anchor()?;
        if parent.height < anchor.settled_tip().height
            || parent.height >= anchor.event_fence().visible_tip().height
        {
            return Err(CanonicalStoreError::live_commit(
                "replacement parent must be within the admitted canonical suffix before the visible tip",
            ));
        }
        let distance = anchor
            .event_fence()
            .visible_tip()
            .height
            .value()
            .checked_sub(parent.height.value())
            .ok_or_else(|| CanonicalStoreError::live_commit("replacement parent exceeds tip"))?;
        if distance > self.reorg_policy().reorg_window_blocks() {
            return Err(CanonicalStoreError::live_commit(format!(
                "replacement parent is {distance} blocks behind the visible tip; maximum is {}",
                self.reorg_policy().reorg_window_blocks()
            )));
        }
        checkpoint_at(self, parent, network_upgrade_activations)
    }

    /// Atomically archives and replaces the complete unsettled canonical suffix.
    ///
    /// The method consumes the admitted handle. Every canonical deletion and
    /// replacement row, permanent displaced-archive row, epoch, reorg event,
    /// and READY control record is committed by one synced batch. Only exact
    /// readback returns a new admitted handle.
    pub fn commit_live_replacement(
        mut self,
        replacement: CanonicalLiveReplacement,
        network_upgrade_activations: &NetworkUpgradeActivations,
    ) -> Result<(Self, CanonicalEventFence), CanonicalStoreError> {
        let prepared =
            PreparedLiveReplacement::new(&self, replacement, network_upgrade_activations)?;
        let mut batch = WriteBatch::default();
        prepared
            .deletions
            .delete_from(&self.bounded_open.db, &mut batch)?;
        for block_rows in &prepared.replacement_rows {
            block_rows.put_into(&self.bounded_open.db, &mut batch)?;
        }
        prepared.archive.put_into(&self, &mut batch)?;
        batch.put_cf(
            &column_family(&self.bounded_open.db, CHAIN_EPOCH_COLUMN_FAMILY)?,
            prepared.outcome.chain_epoch_id().value().to_be_bytes(),
            &prepared.encoded_epoch,
        );
        batch.put_cf(
            &column_family(&self.bounded_open.db, CHAIN_EVENT_COLUMN_FAMILY)?,
            prepared.outcome.chain_event_sequence().to_be_bytes(),
            &prepared.encoded_event,
        );
        batch.put(STORE_CONTROL_KEY, &prepared.encoded_control);
        let mut write_options = WriteOptions::default();
        write_options.disable_wal(false);
        write_options.set_sync(true);
        super::crash_point("canonical.live_replacement.before_atomic_write");
        let epoch_write_guard = self
            .primary_publication
            .as_ref()
            .map(super::CanonicalPrimaryPublication::begin_epoch_write)
            .transpose()?;
        self.bounded_open
            .db
            .write_opt(&batch, &write_options)
            .map_err(
                |source| CanonicalStoreError::LiveCommitWriteOutcomeUnknown {
                    path: self.bounded_open.db.path().to_path_buf(),
                    source,
                },
            )?;
        super::crash_point("canonical.live_replacement.after_atomic_write");
        prepared.validate_readback(&mut self).map_err(|source| {
            CanonicalStoreError::LiveCommitCompletedButUnverified {
                path: self.bounded_open.db.path().to_path_buf(),
                reason: source.to_string(),
            }
        })?;
        self.ready_evidence = prepared.ready_evidence;
        self.light_client_history = prepared
            .history_tree
            .map(|tree| (self.ready_evidence.visible_tip, tree));
        self.announce_canonical_event_head();
        if let (Some(publication), Some(guard)) =
            (self.primary_publication.clone(), epoch_write_guard)
        {
            let next_epoch = self.build_published_epoch(0).map_err(|source| {
                CanonicalStoreError::LiveCommitCompletedButUnverified {
                    path: self.bounded_open.db.path().to_path_buf(),
                    reason: format!("canonical primary epoch publication failed: {source}"),
                }
            })?;
            publication.finish_epoch_reorg(guard, next_epoch);
        }
        Ok((self, prepared.outcome))
    }
}

struct PreparedLiveReplacement {
    deletions: PreparedCanonicalDeletions,
    replacement_rows: Vec<PreparedLiveBlockRows>,
    archive: PreparedDisplacedArchiveWrite,
    encoded_epoch: Vec<u8>,
    encoded_event: Vec<u8>,
    encoded_control: Vec<u8>,
    ready_evidence: CanonicalStoreReadyEvidence,
    previous_epoch_id: ChainEpochId,
    reverted_range: BlockHeightRange,
    committed_range: BlockHeightRange,
    outcome: CanonicalEventFence,
    /// The history tree through the new tip, kept once the commit is verified.
    history_tree: Option<HistoryTree>,
}

impl PreparedLiveReplacement {
    #[expect(
        clippy::too_many_lines,
        reason = "one preparation pass binds every deletion, replacement, archive, event, and READY invariant before the atomic batch"
    )]
    fn new(
        store: &RocksDbCanonicalStore,
        replacement: CanonicalLiveReplacement,
        network_upgrade_activations: &NetworkUpgradeActivations,
    ) -> Result<Self, CanonicalStoreError> {
        validate_activation_identity(store, network_upgrade_activations)?;
        if replacement.expected_fence != store.event_fence() {
            return Err(CanonicalStoreError::live_commit(
                "expected canonical event fence is stale",
            ));
        }
        let anchor = store.append_anchor()?;
        let first = replacement.blocks.first().ok_or_else(|| {
            CanonicalStoreError::live_commit(
                "canonical replacement must contain at least one block",
            )
        })?;
        let first_height = first.block.facts.block_header.height;
        if first_height <= anchor.settled_tip().height
            || first_height > store.ready_evidence.visible_tip.height
        {
            return Err(CanonicalStoreError::live_commit(
                "canonical replacement must begin after the settled tip within the visible suffix",
            ));
        }
        let reverted_range =
            BlockHeightRange::inclusive(first_height, store.ready_evidence.visible_tip.height);
        let displaced_count = inclusive_count(reverted_range)?;
        if displaced_count > store.reorg_policy().reorg_window_blocks() {
            return Err(CanonicalStoreError::live_commit(format!(
                "canonical replacement displaces {displaced_count} blocks; maximum is {}",
                store.reorg_policy().reorg_window_blocks()
            )));
        }
        let parent_height =
            BlockHeight::new(first_height.value().checked_sub(1).ok_or_else(|| {
                CanonicalStoreError::live_commit(
                    "canonical replacement cannot begin at height zero",
                )
            })?);
        let parent_replay = read_persisted_replay(store.segment_context(), parent_height)?;
        let parent_id = BlockId::new(
            parent_height,
            parent_replay.replay.facts().block_header.block_hash,
        );
        let parent_metadata = read_persisted_tip_metadata(store.segment_context(), parent_id)?;
        validate_replacement_blocks(
            store,
            &replacement.blocks,
            parent_id,
            anchor.settled_tip(),
            network_upgrade_activations,
        )?;
        let last = replacement.blocks.last().ok_or_else(|| {
            CanonicalStoreError::live_commit("canonical replacement lost its final block")
        })?;
        let visible_tip = BlockId::new(
            last.block.facts.block_header.height,
            last.block.facts.block_header.block_hash,
        );
        let committed_range = BlockHeightRange::inclusive(first_height, visible_tip.height);
        let visible_lag = visible_tip
            .height
            .value()
            .checked_sub(anchor.settled_tip().height.value())
            .ok_or_else(|| {
                CanonicalStoreError::live_commit("replacement tip precedes settlement")
            })?;
        if visible_lag > store.reorg_policy().reorg_window_blocks() {
            return Err(CanonicalStoreError::live_commit(format!(
                "replacement tip exceeds its {}-block settlement window",
                store.reorg_policy().reorg_window_blocks()
            )));
        }

        let (chain_epoch_id, chain_event_sequence) = next_live_fence(&store.ready_evidence)?;
        let displaced = capture_displaced_blocks(store, reverted_range)?;
        let old_tip_metadata =
            read_persisted_tip_metadata(store.segment_context(), store.ready_evidence.visible_tip)?;
        let deletions = PreparedCanonicalDeletions::new(
            store,
            reverted_range,
            parent_metadata,
            old_tip_metadata,
            &displaced,
        )?;
        let archive = PreparedDisplacedArchiveWrite::new(
            store,
            DisplacedArchiveEvent {
                event_sequence: chain_event_sequence,
                displacement_epoch: chain_epoch_id,
                reverted_range,
                displaced_at: replacement.created_at,
            },
            displaced,
        )?;
        let visible_sequence = replacement_visible_sequence(
            store,
            anchor.settled_tip(),
            parent_height,
            &replacement.blocks,
        )?;
        let ready_evidence = CanonicalStoreReadyEvidence {
            visible_tip,
            visible_epoch: chain_epoch_id,
            visible_event_sequence: chain_event_sequence,
            visible_block_count: visible_sequence.retained_block_count(),
            visible_sequence_digest: visible_sequence.sequence_digest().as_bytes(),
            visible_logical_replay_bytes: visible_sequence.logical_replay_bytes(),
            ..store.ready_evidence
        };
        let encoded_control = encode_ready_store_control_with_revisions(
            &store.build_plan,
            store.cursor_auth_key,
            &ready_evidence,
            store.control_revisions(),
        )
        .map_err(|source| CanonicalStoreError::live_commit(source.to_string()))?;
        let tip_metadata = last.block.tip_metadata;
        let mut previous_metadata = parent_metadata;
        let mut replacement_rows = Vec::with_capacity(replacement.blocks.len());
        let mut history_tree = resume_history_tree(
            &store.bounded_open.db,
            store.stored_set,
            network_upgrade_activations,
            parent_height,
        )?;
        for replacement_block in replacement.blocks {
            let next_metadata = replacement_block.block.tip_metadata;
            let height = replacement_block.block.facts.block_header.height;
            let light_client_proof = encode_live_proof_row(
                history_tree.as_mut(),
                network_upgrade_activations,
                &replacement_block.block,
                store.stored_set,
            )?;
            let mut rows = PreparedLiveBlockRows::from_block(
                replacement_block.block,
                store.stored_set,
                previous_metadata,
                replacement_block.subtree_roots,
                true,
            )?;
            if let Some(encoded) = light_client_proof {
                rows.push_light_client_proof(height, encoded);
            }
            replacement_rows.push(rows);
            previous_metadata = next_metadata;
        }
        let previous_epoch_id = store.ready_evidence.visible_epoch;
        let outcome = event_fence_from_ready(&ready_evidence);
        Ok(Self {
            history_tree,
            deletions,
            replacement_rows,
            archive,
            encoded_epoch: encode_live_chain_epoch(
                visible_tip,
                anchor.settled_tip(),
                tip_metadata,
                replacement.created_at,
            )
            .to_vec(),
            encoded_event: encode_live_event(
                chain_epoch_id,
                previous_epoch_id,
                Some(reverted_range),
                committed_range,
                outcome,
            )
            .to_vec(),
            encoded_control,
            ready_evidence,
            previous_epoch_id,
            reverted_range,
            committed_range,
            outcome,
        })
    }

    fn validate_readback(
        &self,
        store: &mut RocksDbCanonicalStore,
    ) -> Result<(), CanonicalStoreError> {
        let replacement_keys = self
            .replacement_rows
            .iter()
            .flat_map(|rows| rows.rows.iter().map(|row| (row.family, row.key.as_slice())))
            .collect::<HashSet<_>>();
        self.deletions
            .validate_readback(&store.bounded_open.db, &replacement_keys)?;
        for rows in &self.replacement_rows {
            rows.validate_readback(&store.bounded_open.db)?;
        }
        self.archive.validate_readback(store)?;
        let observed_epoch = store
            .bounded_open
            .db
            .get_cf(
                &column_family(&store.bounded_open.db, CHAIN_EPOCH_COLUMN_FAMILY)?,
                self.outcome.chain_epoch_id().value().to_be_bytes(),
            )
            .map_err(|source| CanonicalStoreError::RocksDbOperation {
                operation: "replacement chain epoch readback",
                source,
            })?;
        let observed_event = store
            .bounded_open
            .db
            .get_cf(
                &column_family(&store.bounded_open.db, CHAIN_EVENT_COLUMN_FAMILY)?,
                self.outcome.chain_event_sequence().to_be_bytes(),
            )
            .map_err(|source| CanonicalStoreError::RocksDbOperation {
                operation: "replacement chain event readback",
                source,
            })?;
        let observed_control = store
            .bounded_open
            .db
            .get(STORE_CONTROL_KEY)
            .map_err(|source| CanonicalStoreError::RocksDbOperation {
                operation: "replacement READY control readback",
                source,
            })?;
        if observed_epoch.as_deref() != Some(self.encoded_epoch.as_slice())
            || observed_event.as_deref() != Some(self.encoded_event.as_slice())
            || observed_control.as_deref() != Some(self.encoded_control.as_slice())
        {
            return Err(CanonicalStoreError::live_commit(
                "epoch, reorg event, or READY control differs after atomic replacement write",
            ));
        }
        validate_live_replacement_publication(
            store.segment_context(),
            &self.ready_evidence,
            self.previous_epoch_id,
            self.reverted_range,
            self.committed_range,
        )?;
        let reorg_policy = store.reorg_policy();
        let common_parent_height = self
            .reverted_range
            .start
            .value()
            .checked_sub(1)
            .map(BlockHeight::new)
            .ok_or_else(|| CanonicalStoreError::live_commit("replacement has no parent"))?;
        let ctx = super::settled_segments::store_access::SegmentStoreContext {
            db: &store.bounded_open.db,
            segment_cache: Some(&store.segment_cache),
            sealed_segments: Some(&store.sealed_segments),
            sealed_raw_block_segments: Some(&store.sealed_raw_block_segments),
            snapshot: None,
        };
        advance_ready_replay_tail(
            ctx,
            reorg_policy,
            &self.ready_evidence,
            common_parent_height,
            &mut store.replay_tail,
        )?;
        Ok(())
    }
}

fn validate_activation_identity(
    store: &RocksDbCanonicalStore,
    activations: &NetworkUpgradeActivations,
) -> Result<(), CanonicalStoreError> {
    if !store.activation_table_is_admitted(activations) {
        return Err(CanonicalStoreError::live_commit(
            "live replacement activation table differs from the admitted store identity",
        ));
    }
    Ok(())
}

fn validate_replacement_blocks(
    store: &RocksDbCanonicalStore,
    blocks: &[CanonicalReplacementBlock],
    parent_id: BlockId,
    settled_tip: BlockId,
    activations: &NetworkUpgradeActivations,
) -> Result<(), CanonicalStoreError> {
    let parent_checkpoint = checkpoint_at(store, parent_id, activations)?;
    let mut accumulator = CommitmentTreeAccumulator::from_validated_frontiers(
        parent_id.height,
        &parent_checkpoint.frontiers,
        activations,
    )
    .map_err(|source| {
        CanonicalStoreError::live_commit(format!(
            "replacement parent frontier cannot seed following: {source}"
        ))
    })?;
    let mut expected_parent = parent_id;
    let mut extracted = Vec::with_capacity(blocks.len());
    for replacement in blocks {
        validate_live_block(&store.stored_set, &replacement.block)?;
        let header = &replacement.block.facts.block_header;
        let expected_height = expected_parent.height.next().ok_or_else(|| {
            CanonicalStoreError::live_commit("replacement height exceeds u32::MAX")
        })?;
        if header.height != expected_height || header.parent_hash != expected_parent.hash {
            return Err(CanonicalStoreError::live_commit(format!(
                "replacement block {} does not extend its admitted parent",
                header.height.value()
            )));
        }
        if replacement.block.tree_state_checkpoint.is_none() {
            return Err(CanonicalStoreError::live_commit(
                "replacement block has no exact transition tree checkpoint",
            ));
        }
        extracted.push(super::tree_state_replay::extract_compact_block_commitments(
            &replacement.block.compact_block,
        ));
        expected_parent = BlockId::new(header.height, header.block_hash);
    }
    verify_replacement_commitments(&mut accumulator, blocks, &extracted)?;
    if expected_parent.height < settled_tip.height {
        return Err(CanonicalStoreError::live_commit(
            "replacement visible tip precedes the settled anchor",
        ));
    }
    Ok(())
}

fn verify_replacement_commitments(
    accumulator: &mut CommitmentTreeAccumulator,
    blocks: &[CanonicalReplacementBlock],
    extracted: &[super::tree_state_replay::ExtractedCompactBlockCommitments],
) -> Result<(), CanonicalStoreError> {
    match (blocks, extracted) {
        ([], _) => Ok(()),
        ([replacement], [single]) => {
            accumulator
                .append_block_commitments(
                    single.block_id.height,
                    &single.sapling,
                    &single.orchard,
                    &single.ironwood,
                )
                .map_err(|source| CanonicalStoreError::live_commit(source.to_string()))?;
            let derived_frontiers = accumulator.validated_frontiers().map_err(|source| {
                CanonicalStoreError::live_commit(format!(
                    "replacement commitment frontiers cannot be authenticated: {source}"
                ))
            })?;
            require_replacement_checkpoint_matches(
                replacement,
                single.block_id,
                &derived_frontiers,
                accumulator.tip_metadata(),
            )
        }
        (many_blocks, many_extracted) => {
            let inputs: Vec<BlockCommitmentBatchInput<'_>> = many_extracted
                .iter()
                .map(|block| BlockCommitmentBatchInput {
                    block_height: block.block_id.height,
                    sapling_cmus: &block.sapling,
                    orchard_cmxs: &block.orchard,
                    ironwood_cmxs: &block.ironwood,
                })
                .collect();
            let outcome = accumulator
                .append_block_batch_in_parallel(&inputs)
                .map_err(|source| CanonicalStoreError::live_commit(source.to_string()))?;
            let snapshots: Vec<&CommitmentTreeSnapshot> =
                outcome.blocks.iter().map(|block| &block.snapshot).collect();
            let derived_frontiers = CommitmentTreeSnapshot::cross_checked_frontiers_batch(
                &snapshots,
            )
            .map_err(|(_, source)| {
                CanonicalStoreError::live_commit(format!(
                    "replacement commitment frontiers cannot be authenticated: {source}"
                ))
            })?;
            for ((replacement, extracted_block), (appended, frontiers)) in many_blocks
                .iter()
                .zip(many_extracted)
                .zip(outcome.blocks.iter().zip(derived_frontiers))
            {
                require_replacement_checkpoint_matches(
                    replacement,
                    extracted_block.block_id,
                    &frontiers,
                    appended.snapshot.tip_metadata(),
                )?;
            }
            Ok(())
        }
    }
}

fn require_replacement_checkpoint_matches(
    replacement: &CanonicalReplacementBlock,
    block_id: BlockId,
    derived_frontiers: &zinder_core::CommitmentTreeFrontiers,
    derived_tip_metadata: zinder_core::ChainTipMetadata,
) -> Result<(), CanonicalStoreError> {
    let checkpoint = replacement
        .block
        .tree_state_checkpoint
        .as_ref()
        .ok_or_else(|| {
            CanonicalStoreError::live_commit(
                "replacement block has no exact transition tree checkpoint",
            )
        })?;
    if checkpoint.block_id != block_id
        || checkpoint.tip_metadata() != replacement.block.tip_metadata
        || &checkpoint.frontiers != derived_frontiers
        || derived_tip_metadata != replacement.block.tip_metadata
    {
        return Err(CanonicalStoreError::live_commit(
            "replacement checkpoint is not derived from its admitted parent frontier",
        ));
    }
    Ok(())
}

/// Reads or reconstructs the local tree checkpoint of the canonical block `target`.
fn checkpoint_at(
    store: &RocksDbCanonicalStore,
    target: BlockId,
    activations: &NetworkUpgradeActivations,
) -> Result<CommitmentTreeCheckpoint, CanonicalStoreError> {
    let checkpoint = store
        .tree_state_checkpoint_at(target.height, activations)?
        .ok_or_else(|| {
            CanonicalStoreError::live_commit("replacement parent has no rewind checkpoint")
        })?;
    if checkpoint.block_id != target {
        return Err(CanonicalStoreError::live_commit(
            "replacement parent checkpoint has the wrong canonical hash",
        ));
    }
    Ok(checkpoint)
}

fn replacement_visible_sequence(
    store: &RocksDbCanonicalStore,
    settled_tip: BlockId,
    parent_height: BlockHeight,
    blocks: &[CanonicalReplacementBlock],
) -> Result<super::CanonicalSequenceCheckpoint, CanonicalStoreError> {
    let prefix = resume_persisted_sequence_checkpoint(
        store.segment_context(),
        store.ready_evidence.sequence_checkpoint,
        parent_height,
        store.reorg_policy().reorg_window_blocks(),
    )?;
    if prefix.through().height < settled_tip.height {
        return Err(CanonicalStoreError::live_commit(
            "replacement sequence prefix precedes settled anchor",
        ));
    }
    let mut digest =
        CanonicalBlockFactsSequenceDigestBuilder::resume_from_prefix(prefix.sequence_digest());
    let mut count = prefix.retained_block_count();
    let mut logical_bytes = prefix.logical_replay_bytes();
    let mut through = prefix.through();
    for replacement in blocks {
        digest
            .try_append(
                replacement
                    .block
                    .facts
                    .digest(CanonicalBlockFactsDigestVersion::CURRENT),
            )
            .map_err(|source| CanonicalStoreError::live_commit(source.to_string()))?;
        count = count.checked_add(1).ok_or_else(|| {
            CanonicalStoreError::live_commit("replacement block count exceeds u64")
        })?;
        logical_bytes = logical_bytes
            .checked_add(
                u64::try_from(replacement.block.replay_envelope.as_bytes().len()).map_err(
                    |_| CanonicalStoreError::live_commit("replacement replay bytes exceed u64"),
                )?,
            )
            .ok_or_else(|| {
                CanonicalStoreError::live_commit("replacement replay bytes exceed u64")
            })?;
        through = BlockId::new(
            replacement.block.facts.block_header.height,
            replacement.block.facts.block_header.block_hash,
        );
    }
    Ok(super::CanonicalSequenceCheckpoint::from_admitted_parts(
        through,
        count,
        digest.finish(),
        logical_bytes,
    ))
}

fn capture_displaced_blocks(
    store: &RocksDbCanonicalStore,
    reverted_range: BlockHeightRange,
) -> Result<Vec<CanonicalDisplacedBlock>, CanonicalStoreError> {
    let retains_raw_blocks = store.stored_set.contains(CanonicalStoredData::BlockBodies);
    reverted_range
        .into_iter()
        .map(|height| {
            let validated = read_persisted_replay(store.segment_context(), height)?;
            let replay_bytes = encode_canonical_block_replay(
                validated.replay.facts(),
                CanonicalBlockReplayFormatVersion::CURRENT,
                CanonicalBlockFactsDigestVersion::CURRENT,
            )?
            .into_bytes();
            let block_id = BlockId::new(height, validated.replay.facts().block_header.block_hash);
            let raw_block_bytes =
                store_access::read_live_tail_raw_block(&store.bounded_open.db, height)?
                    .map(|raw_block| raw_block.raw_block_bytes);
            if raw_block_bytes.is_some() != retains_raw_blocks {
                return Err(CanonicalStoreError::live_commit(
                    "canonical suffix raw block rows do not match admitted retention",
                ));
            }
            let final_note_commitment_roots =
                capture_displaced_block_roots(&store.bounded_open.db, block_id)?;
            Ok(CanonicalDisplacedBlock {
                block_id,
                replay_bytes,
                raw_block_bytes,
                final_note_commitment_roots,
            })
        })
        .collect()
}

fn capture_displaced_block_roots(
    db: &DB,
    block_id: BlockId,
) -> Result<Option<BlockFinalNoteCommitmentRoots>, CanonicalStoreError> {
    let Some(encoded_checkpoint) = read_family_optional(
        db,
        TREE_STATE_CHECKPOINT_COLUMN_FAMILY,
        &encode_block_position(block_id.height),
        "displaced tree-state checkpoint read",
    )?
    else {
        return Ok(None);
    };
    let roots = decode_stored_tree_state_roots(&encoded_checkpoint)
        .map_err(|source| CanonicalStoreError::live_commit(source.to_string()))?
        .into_block_roots(block_id.height, block_id.hash);
    Ok(
        (roots.sapling.is_some() || roots.orchard.is_some() || roots.ironwood.is_some())
            .then_some(roots),
    )
}

struct PreparedCanonicalDeletions {
    rows: Vec<(&'static str, Vec<u8>)>,
}

impl PreparedCanonicalDeletions {
    fn new(
        store: &RocksDbCanonicalStore,
        reverted_range: BlockHeightRange,
        parent_metadata: zinder_core::ChainTipMetadata,
        old_tip_metadata: zinder_core::ChainTipMetadata,
        displaced: &[CanonicalDisplacedBlock],
    ) -> Result<Self, CanonicalStoreError> {
        let mut rows = Vec::new();
        for (height, block) in reverted_range.into_iter().zip(displaced) {
            let persisted = read_persisted_replay(store.segment_context(), height)?;
            let facts = persisted.replay.facts();
            if facts.block_header.block_hash != block.block_id.hash {
                return Err(CanonicalStoreError::live_commit(
                    "displaced replay changed while preparing canonical deletion",
                ));
            }
            let height_key = encode_block_position(height).to_vec();
            for family in [
                BLOCK_HEADER_COLUMN_FAMILY,
                LIVE_TAIL_BLOCK_COLUMN_FAMILY,
                LIVE_TAIL_RAW_BLOCK_COLUMN_FAMILY,
                TREE_STATE_CHECKPOINT_COLUMN_FAMILY,
                BLOCK_SPENT_OUTPUTS_COLUMN_FAMILY,
                #[cfg(zinder_migration_rehearsal)]
                super::rehearsal_step::BLOCK_SUMMARY_COLUMN_FAMILY,
            ] {
                rows.push((family, height_key.clone()));
            }
            for key in super::spent_outputs::recorded_script_chunk_keys(store, height)? {
                rows.push((BLOCK_SPENT_OUTPUT_SCRIPTS_COLUMN_FAMILY, key.to_vec()));
            }
            if store.stored_set.light_client_proofs() {
                rows.push((LIGHT_CLIENT_PROOF_COLUMN_FAMILY, height_key));
            }
            rows.push((
                BLOCK_HASH_INDEX_COLUMN_FAMILY,
                encode_internal_block_hash(facts.block_header.block_hash).to_vec(),
            ));
            for transaction in &facts.transactions {
                rows.push((
                    TRANSACTION_LOCATION_COLUMN_FAMILY,
                    encode_internal_transaction_id(transaction.public_facts.transaction_id)
                        .to_vec(),
                ));
            }
        }
        for range in required_subtree_root_ranges(parent_metadata, old_tip_metadata)? {
            for index in range {
                let probe = SubtreeRootArtifact::new(
                    range.protocol,
                    index,
                    SubtreeRootHash::from_bytes([0; 32]),
                    BlockHeight::new(0),
                    zinder_core::BlockHash::from_bytes([0; 32]),
                );
                rows.push((
                    SUBTREE_ROOT_COLUMN_FAMILY,
                    encode_subtree_root_key(&probe).to_vec(),
                ));
            }
        }
        Ok(Self { rows })
    }

    fn delete_from(&self, db: &DB, batch: &mut WriteBatch) -> Result<(), CanonicalStoreError> {
        for (family, key) in &self.rows {
            batch.delete_cf(&column_family(db, family)?, key);
        }
        Ok(())
    }

    fn validate_readback(
        &self,
        db: &DB,
        replacement_keys: &HashSet<(&'static str, &[u8])>,
    ) -> Result<(), CanonicalStoreError> {
        for (family, key) in &self.rows {
            if replacement_keys.contains(&(*family, key.as_slice())) {
                continue;
            }
            if read_family_optional(db, family, key, "canonical replacement deletion readback")?
                .is_some()
            {
                return Err(CanonicalStoreError::live_commit(format!(
                    "stale {family} row remains after canonical replacement"
                )));
            }
        }
        Ok(())
    }
}

fn read_family_optional(
    db: &DB,
    family: &'static str,
    key: &[u8],
    operation: &'static str,
) -> Result<Option<Vec<u8>>, CanonicalStoreError> {
    db.get_cf(&column_family(db, family)?, key)
        .map_err(|source| CanonicalStoreError::RocksDbOperation { operation, source })
}

fn inclusive_count(range: BlockHeightRange) -> Result<u32, CanonicalStoreError> {
    range
        .end
        .value()
        .checked_sub(range.start.value())
        .and_then(|difference| difference.checked_add(1))
        .ok_or_else(|| CanonicalStoreError::live_commit("canonical replacement range is empty"))
}
