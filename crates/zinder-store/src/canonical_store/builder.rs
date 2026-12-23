use std::{ffi::OsString, fs, path::PathBuf};

use zinder_core::{Network, NetworkUpgradeActivations, NetworkUpgradeActivationsFingerprint};

use crate::{
    BoundedRocksDbOpen, RocksDbIoMode, RocksDbOpenRole, RocksDbResourceBudget,
    open_bounded_rocksdb, schema_admission::AdmittedSchema,
};

use super::{
    CanonicalBuildLock, CanonicalStoreBuildError, CanonicalStoreBuildPlan, CanonicalStoreError,
    TreeStateCheckpointSelection,
    activation_schedule::admits_activation_table,
    block_load::{
        CANONICAL_BLOCK_SST_TARGET_LOGICAL_BYTES, CanonicalBlockLoadEvidence,
        CanonicalBlockSstConfig, CanonicalBuildBlock, CanonicalStagedSstEvidence,
        CanonicalTrustedFreshBlockEvidence, ConstructionTreeStateCheckpointPolicy,
        REVERSE_INDEX_SORT_MEMORY_BYTES, canonical_block_families_are_empty,
        ingest_canonical_block_ssts, validate_source_tip_checkpoint, write_canonical_block_ssts,
    },
    rocksdb::{
        CanonicalColumnFamilyOptions, canonical_column_family_descriptors, canonical_store_path,
        create_fresh_directory, initialize_store_identity, validate_resource_budget,
    },
    schema_open::{admit_fresh, record_fresh_header},
    subtree_load::{
        CanonicalBuildSubtreeRoot, CanonicalSubtreeRootLoadEvidence,
        load_complete_subtree_root_prefix, load_subtree_roots,
    },
};

/// Exclusive owner of one fresh, unpublished canonical build.
///
/// A builder cannot open an existing path. Any crash residue or partially
/// populated family requires deletion of the whole build before retrying.
pub struct RocksDbCanonicalBuilder {
    pub(super) store_path: PathBuf,
    pub(super) bounded_open: BoundedRocksDbOpen,
    pub(super) resource_budget: RocksDbResourceBudget,
    pub(super) network: Network,
    pub(super) build_plan: CanonicalStoreBuildPlan,
    pub(super) tree_state_checkpoint_policy: ConstructionTreeStateCheckpointPolicy,
    pub(super) construction_activations: Option<NetworkUpgradeActivations>,
    pub(super) canonical_block_evidence: Option<CanonicalBlockLoadEvidence>,
    pub(super) canonical_block_staged_ssts: Option<Vec<CanonicalStagedSstEvidence>>,
    pub(super) trusted_fresh_block_evidence: Option<CanonicalTrustedFreshBlockEvidence>,
    pub(super) subtree_root_evidence: Option<CanonicalSubtreeRootLoadEvidence>,
    pub(super) trusted_fresh_subtree_family_evidence:
        Option<super::construction_manifest::CanonicalConstructionFamilyEvidence>,
    pub(super) confirmed_source_tip_checkpoint: Option<zinder_core::CommitmentTreeCheckpoint>,
    pub(super) construction_id: [u8; 16],
    pub(super) cursor_auth_key: [u8; 32],
    /// The header this build recorded.
    pub(super) admitted_schema: AdmittedSchema,
    /// Shared handle to the advisory build lock guarding this build through
    /// construction, reopen, and publication even if the caller drops its own handle.
    pub(super) build_lock: CanonicalBuildLock,
}

impl RocksDbCanonicalBuilder {
    /// Creates an unpublished canonical store at a path that does not exist.
    ///
    /// Identity, schema version, network, raw-blob retention, source
    /// range, and cursor authentication material are synced before any data
    /// family is created.
    ///
    /// Creating the directory fails if it exists, so this build alone owns it
    /// before `RocksDB` has a lock. The store header is recorded there before
    /// `RocksDB` creates its first file. A crash before that leaves an empty
    /// directory, which a later build refuses as not fresh.
    pub fn create_fresh(
        path: impl AsRef<std::path::Path>,
        build_plan: CanonicalStoreBuildPlan,
        resource_budget: RocksDbResourceBudget,
    ) -> Result<Self, CanonicalStoreError> {
        let path = path.as_ref();
        let build_lock = CanonicalBuildLock::acquire(path)?;
        Self::create_fresh_inner(path, build_plan, resource_budget, build_lock)
    }

    /// Creates an unpublished canonical store while the caller holds the
    /// destination store's [`CanonicalBuildLock`].
    ///
    /// Retains shared ownership of `build_lock` so the lock stays held for
    /// the lifetime of the builder and its publication capability even if the
    /// caller drops its handle early.
    pub fn create_fresh_with_lock(
        path: impl AsRef<std::path::Path>,
        build_plan: CanonicalStoreBuildPlan,
        resource_budget: RocksDbResourceBudget,
        build_lock: &CanonicalBuildLock,
    ) -> Result<Self, CanonicalStoreError> {
        let path = path.as_ref();
        build_lock.verify_protects(path)?;
        Self::create_fresh_inner(path, build_plan, resource_budget, build_lock.clone())
    }

    fn create_fresh_inner(
        path: &std::path::Path,
        build_plan: CanonicalStoreBuildPlan,
        resource_budget: RocksDbResourceBudget,
        build_lock: CanonicalBuildLock,
    ) -> Result<Self, CanonicalStoreError> {
        let network = build_plan.network();
        validate_resource_budget(resource_budget)?;
        let mut construction_id = [0; 16];
        getrandom::fill(&mut construction_id)
            .map_err(|source| CanonicalStoreError::EntropyUnavailable { source })?;
        let mut cursor_auth_key = [0; 32];
        getrandom::fill(&mut cursor_auth_key)
            .map_err(|source| CanonicalStoreError::EntropyUnavailable { source })?;
        let header = admit_fresh(path, network)?;
        create_fresh_directory(path)?;
        let store_path = canonical_store_path(path)?;
        let admitted_schema = record_fresh_header(&store_path, network, header)?;
        super::crash_point("canonical.builder.after_header");
        initialize_store_identity(path, &build_plan, cursor_auth_key, resource_budget)?;
        let bounded_open = open_bounded_rocksdb(
            RocksDbOpenRole::Primary { path },
            resource_budget,
            canonical_column_family_descriptors,
        )
        .map_err(|source| CanonicalStoreError::RocksDbOperation {
            operation: "create builder",
            source,
        })?;
        Ok(Self {
            store_path,
            bounded_open,
            resource_budget,
            network,
            build_plan,
            tree_state_checkpoint_policy: ConstructionTreeStateCheckpointPolicy::CadenceAndTip,
            construction_activations: None,
            canonical_block_evidence: None,
            canonical_block_staged_ssts: None,
            trusted_fresh_block_evidence: None,
            subtree_root_evidence: None,
            trusted_fresh_subtree_family_evidence: None,
            confirmed_source_tip_checkpoint: None,
            construction_id,
            cursor_auth_key,
            admitted_schema,
            build_lock,
        })
    }

    /// Discards the deterministic block-load staging sibling for a build that
    /// the caller has already proved is unpublished.
    ///
    /// Acquires the path's [`CanonicalBuildLock`] before deleting anything.
    /// This operation must not be used to infer whether a build is safe to
    /// discard. Runtime admission owns that decision; the store owns the
    /// staging-path contract and filesystem error mapping.
    pub fn discard_unpublished_block_load_staging(
        store_path: impl AsRef<std::path::Path>,
    ) -> Result<bool, CanonicalStoreError> {
        let store_path = store_path.as_ref();
        let build_lock = CanonicalBuildLock::acquire(store_path)?;
        Self::discard_unpublished_block_load_staging_with_lock(store_path, &build_lock)
    }

    /// Discards the deterministic block-load staging sibling while the caller
    /// holds the canonical store's [`CanonicalBuildLock`].
    pub fn discard_unpublished_block_load_staging_with_lock(
        store_path: impl AsRef<std::path::Path>,
        build_lock: &CanonicalBuildLock,
    ) -> Result<bool, CanonicalStoreError> {
        let store_path = store_path.as_ref();
        build_lock.verify_protects(store_path)?;
        let staging_path = canonical_block_staging_path(store_path);
        match fs::remove_dir_all(&staging_path) {
            Ok(()) => Ok(true),
            Err(source) if source.kind() == std::io::ErrorKind::NotFound => Ok(false),
            Err(source) => Err(CanonicalStoreError::PathUnavailable {
                path: staging_path,
                source,
            }),
        }
    }

    /// Returns the immutable network persisted by this build.
    #[must_use]
    pub const fn network(&self) -> Network {
        self.network
    }

    /// Returns the retained block data and historical floor.
    #[must_use]
    pub const fn stored_set(&self) -> super::CanonicalStoredSet {
        self.build_plan.stored_set()
    }

    /// Returns the immutable raw-blob retention persisted by this build.
    #[must_use]
    pub const fn raw_blob_retention(&self) -> crate::RawBlobRetention {
        self.build_plan.raw_blob_retention()
    }

    /// Returns the immutable activation-table identity persisted by this build.
    #[must_use]
    pub const fn network_upgrade_activations_fingerprint(
        &self,
    ) -> NetworkUpgradeActivationsFingerprint {
        self.build_plan.network_upgrade_activations_fingerprint()
    }

    /// Returns the exact predecessor-to-tip source range persisted by this build.
    #[must_use]
    pub const fn build_plan(&self) -> &CanonicalStoreBuildPlan {
        &self.build_plan
    }

    /// Requires and stores a tree-state checkpoint for every loaded block
    /// instead of only on the global cadence and at the build tip.
    pub fn with_every_block_tree_state_checkpoints(self) -> Result<Self, CanonicalStoreError> {
        self.with_tree_state_checkpoint_selection(TreeStateCheckpointSelection::EveryBlock)
    }

    /// Requires the selected checkpoints in addition to the global cadence
    /// and build tip. Set this before passing any blocks to the loader.
    pub fn with_tree_state_checkpoint_selection(
        mut self,
        selection: TreeStateCheckpointSelection,
    ) -> Result<Self, CanonicalStoreError> {
        if self.canonical_block_evidence.is_some() {
            return Err(CanonicalStoreError::BlockLoadAlreadyLoaded);
        }
        self.tree_state_checkpoint_policy =
            ConstructionTreeStateCheckpointPolicy::from_selection(selection);
        Ok(self)
    }

    /// Returns whether this fresh build requires and stores a tree-state
    /// checkpoint for every loaded block.
    #[must_use]
    pub const fn stores_every_block_tree_state_checkpoints(&self) -> bool {
        matches!(
            self.tree_state_checkpoint_policy,
            ConstructionTreeStateCheckpointPolicy::EveryBlock
        )
    }

    /// Returns the optional selection applied beyond the cadence and build tip.
    #[must_use]
    pub const fn tree_state_checkpoint_selection(&self) -> Option<TreeStateCheckpointSelection> {
        self.tree_state_checkpoint_policy.selection()
    }

    /// Bulk-loads every source-derived canonical block family.
    ///
    /// All seven families are completely staged before any column family is
    /// ingested. Reverse indexes use fixed-record bounded sort runs and a
    /// capped merge fan-in; raw transaction bytes remain source-position keyed
    /// and never enter the random-key sort.
    /// The returned evidence describes the prepared rows accepted by `RocksDB`;
    /// READY publication additionally requires cache-bypassing family readback.
    ///
    /// `network_upgrade_activations` must be the table the build plan was
    /// made from. Every tree-state checkpoint must carry a frontier for
    /// exactly the pools that table activates at or below its height.
    ///
    /// A source error leaves the block-load staging in place, so a source
    /// that stops for shutdown returns without deleting it. Discard it with
    /// [`Self::discard_unpublished_block_load_staging`] along with the
    /// unpublished build. Other failures remove the staging before returning.
    pub fn bulk_load_blocks<SourceError>(
        &mut self,
        network_upgrade_activations: &NetworkUpgradeActivations,
        blocks: impl IntoIterator<Item = Result<CanonicalBuildBlock, SourceError>>,
    ) -> Result<CanonicalBlockLoadEvidence, CanonicalStoreBuildError<SourceError>> {
        self.bulk_load_blocks_with_limits(
            network_upgrade_activations,
            blocks,
            CANONICAL_BLOCK_SST_TARGET_LOGICAL_BYTES,
            REVERSE_INDEX_SORT_MEMORY_BYTES,
        )
    }

    pub(super) fn bulk_load_blocks_with_limits<SourceError>(
        &mut self,
        network_upgrade_activations: &NetworkUpgradeActivations,
        blocks: impl IntoIterator<Item = Result<CanonicalBuildBlock, SourceError>>,
        sst_target_logical_bytes: u64,
        reverse_index_sort_memory_bytes: usize,
    ) -> Result<CanonicalBlockLoadEvidence, CanonicalStoreBuildError<SourceError>> {
        if self.canonical_block_evidence.is_some()
            || !canonical_block_families_are_empty(&self.bounded_open.db)?
        {
            return Err(CanonicalStoreError::BlockLoadAlreadyLoaded.into());
        }
        if !admits_activation_table(&self.build_plan, None, network_upgrade_activations) {
            return Err(CanonicalStoreError::block_load_sequence(
                "the activation table differs from the one the build plan was made from",
            )
            .into());
        }
        let staging_path = canonical_block_staging_path(&self.store_path);
        let staging = FreshCanonicalBlockStaging::create(staging_path)?;
        let sst_options =
            CanonicalColumnFamilyOptions::new(&self.bounded_open.block_cache, self.resource_budget);
        let prepared = match write_canonical_block_ssts(
            CanonicalBlockSstConfig {
                store_path: &self.store_path,
                staging_path: staging.path(),
                options: &sst_options,
                build_plan: &self.build_plan,
                network_upgrade_activations,
                tree_state_checkpoint_policy: self.tree_state_checkpoint_policy,
                sst_target_logical_bytes,
                reverse_index_sort_memory_bytes,
            },
            blocks,
        ) {
            Ok(prepared) => prepared,
            Err(error @ CanonicalStoreBuildError::Source { .. }) => {
                // A source that stops, for example on shutdown, must not wait
                // for a large staging deletion. The owner discards the staging
                // with the unpublished build.
                staging.keep_for_discard();
                return Err(error);
            }
            Err(error) => return Err(error),
        };
        validate_block_load_range(&self.build_plan, &prepared.evidence)?;
        let ingested = ingest_canonical_block_ssts(&self.bounded_open.db, prepared)?;
        staging.remove()?;
        self.construction_activations = Some(network_upgrade_activations.clone());
        self.canonical_block_evidence = Some(ingested.evidence);
        self.canonical_block_staged_ssts = Some(ingested.staged_ssts);
        self.trusted_fresh_block_evidence = Some(ingested.trusted_fresh_evidence);
        Ok(ingested.evidence)
    }

    /// Returns the exact non-empty source ranges required after the block load.
    pub fn required_subtree_root_ranges(
        &self,
    ) -> Result<Vec<zinder_core::SubtreeRootRange>, CanonicalStoreError> {
        let block_evidence = self
            .canonical_block_evidence
            .as_ref()
            .ok_or(CanonicalStoreError::CanonicalBlocksNotLoaded)?;
        self.build_plan.subtree_root_ranges(
            super::CanonicalSubtreeRootLoadCoverage::RetainedRange,
            block_evidence.tip_metadata,
        )
    }

    /// Atomically loads every caller-authenticated completed subtree root.
    pub fn load_subtree_roots(
        &mut self,
        subtree_roots: impl IntoIterator<Item = CanonicalBuildSubtreeRoot>,
    ) -> Result<CanonicalSubtreeRootLoadEvidence, CanonicalStoreError> {
        if self.subtree_root_evidence.is_some() {
            return Err(CanonicalStoreError::SubtreeRootLoadAlreadyLoaded);
        }
        let block_evidence = self
            .canonical_block_evidence
            .as_ref()
            .ok_or(CanonicalStoreError::CanonicalBlocksNotLoaded)?;
        let loaded = load_subtree_roots(
            &self.bounded_open.db,
            &self.build_plan,
            block_evidence,
            subtree_roots,
        )?;
        self.subtree_root_evidence = Some(loaded.evidence);
        self.trusted_fresh_subtree_family_evidence = Some(loaded.family_evidence);
        Ok(loaded.evidence)
    }

    /// Loads a caller-authenticated complete subtree-root prefix for a fresh build.
    ///
    /// Every protocol must cover exactly index zero through the completed count
    /// at the fixed tip. Roots completed before retained history carry their
    /// exact source-authenticated block identity; the store preserves that
    /// identity but does not claim to authenticate a block header it does not
    /// retain. Completion blocks inside retained history are checked against
    /// the retained canonical header before any rows are written.
    pub fn load_complete_subtree_root_prefix(
        &mut self,
        subtree_roots: impl IntoIterator<Item = zinder_core::SubtreeRootArtifact>,
    ) -> Result<CanonicalSubtreeRootLoadEvidence, CanonicalStoreError> {
        if self.subtree_root_evidence.is_some() {
            return Err(CanonicalStoreError::SubtreeRootLoadAlreadyLoaded);
        }
        let block_evidence = self
            .canonical_block_evidence
            .as_ref()
            .ok_or(CanonicalStoreError::CanonicalBlocksNotLoaded)?;
        let loaded = load_complete_subtree_root_prefix(
            &self.bounded_open.db,
            &self.build_plan,
            block_evidence,
            subtree_roots,
        )?;
        self.subtree_root_evidence = Some(loaded.evidence);
        self.trusted_fresh_subtree_family_evidence = Some(loaded.family_evidence);
        Ok(loaded.evidence)
    }

    /// Confirms that the persisted exact-tip frontier matches a final source observation.
    pub fn confirm_source_tip_checkpoint(
        &mut self,
        source_checkpoint: &zinder_core::CommitmentTreeCheckpoint,
    ) -> Result<(), CanonicalStoreError> {
        let block_evidence = self
            .canonical_block_evidence
            .as_ref()
            .ok_or(CanonicalStoreError::CanonicalBlocksNotLoaded)?;
        validate_source_tip_checkpoint(
            &self.bounded_open.db,
            &self.build_plan,
            block_evidence,
            source_checkpoint,
        )?;
        self.confirmed_source_tip_checkpoint = Some(source_checkpoint.clone());
        Ok(())
    }

    /// Returns whether the exact fixed tip was authenticated against the source.
    #[must_use]
    pub const fn is_source_tip_checkpoint_confirmed(&self) -> bool {
        self.confirmed_source_tip_checkpoint.is_some()
    }

    /// Publishes throttled resource gauges for the canonical writer.
    pub fn record_resource_gauges(&self) {
        self.bounded_open.record_resource_gauges(
            crate::StoreRole::CanonicalPrimary,
            &super::stored_set::CANONICAL_DATA_COLUMN_FAMILIES,
        );
    }

    /// Returns the filesystem I/O mode selected by the bounded `RocksDB` open.
    #[must_use]
    pub const fn io_mode(&self) -> RocksDbIoMode {
        self.bounded_open.io_mode
    }
}

fn validate_block_load_range(
    build_plan: &CanonicalStoreBuildPlan,
    evidence: &CanonicalBlockLoadEvidence,
) -> Result<(), CanonicalStoreError> {
    let expected_first_height = build_plan.first_retained_height();
    if evidence.first_height != expected_first_height {
        return Err(CanonicalStoreError::block_load_sequence(format!(
            "expected first available height {}, observed {}",
            expected_first_height.value(),
            evidence.first_height.value()
        )));
    }
    if evidence.first_parent_hash != build_plan.history_predecessor().block_id.hash {
        return Err(CanonicalStoreError::block_load_sequence(format!(
            "block {} parent does not match the persisted history predecessor",
            evidence.first_height.value()
        )));
    }
    let expected_tip = build_plan.build_tip();
    if evidence.tip_height != expected_tip.height || evidence.tip_hash != expected_tip.hash {
        return Err(CanonicalStoreError::block_load_sequence(format!(
            "expected build tip {expected_tip:?}, observed height {} hash {:?}",
            evidence.tip_height.value(),
            evidence.tip_hash
        )));
    }
    Ok(())
}

pub(super) fn canonical_block_staging_path(store_path: &std::path::Path) -> PathBuf {
    let mut staging_path = OsString::from(store_path.as_os_str());
    staging_path.push(".block-load-staging");
    PathBuf::from(staging_path)
}

struct FreshCanonicalBlockStaging {
    path: PathBuf,
    remove_on_drop: bool,
}

impl FreshCanonicalBlockStaging {
    fn create(path: PathBuf) -> Result<Self, CanonicalStoreError> {
        match fs::create_dir(&path) {
            Ok(()) => Ok(Self {
                path,
                remove_on_drop: true,
            }),
            Err(source) if source.kind() == std::io::ErrorKind::AlreadyExists => {
                Err(CanonicalStoreError::BlockLoadStagingExists { path })
            }
            Err(source) => Err(CanonicalStoreError::PathUnavailable { path, source }),
        }
    }

    fn path(&self) -> &std::path::Path {
        &self.path
    }

    fn keep_for_discard(mut self) {
        self.remove_on_drop = false;
    }

    fn remove(mut self) -> Result<(), CanonicalStoreError> {
        fs::remove_dir_all(&self.path).map_err(|source| CanonicalStoreError::PathUnavailable {
            path: self.path.clone(),
            source,
        })?;
        self.remove_on_drop = false;
        Ok(())
    }
}

impl Drop for FreshCanonicalBlockStaging {
    fn drop(&mut self) {
        if self.remove_on_drop {
            let _ = fs::remove_dir_all(&self.path);
        }
    }
}

#[cfg(test)]
mod tests {
    use std::{num::NonZeroU32, path::Path};

    use metrics_exporter_prometheus::PrometheusBuilder;
    use rust_rocksdb::DB;
    use tempfile::TempDir;
    use zinder_canonical_facts::{
        CanonicalBlockFacts, CanonicalBlockFactsDigestVersion, CanonicalBlockFactsSequenceDigest,
        CanonicalBlockFactsSequenceDigestBuilder, CanonicalBlockFactsSequenceDigestVersion,
        CanonicalBlockReplayEnvelope, CanonicalBlockReplayFormatVersion, CanonicalTransactionFacts,
        SerializedBytesDigest, encode_canonical_block_replay,
    };
    use zinder_core::{
        BlockFinalNoteCommitmentRoots, BlockHash, BlockHeaderArtifact, BlockHeight, BlockId,
        CanonicalHistoryBounds, ChainEpochId, ChainTipMetadata, CompactBlock, CompactTransaction,
        CompactTransactionData, ConsensusBranchId, DisplacedBlockArchiveCoverage,
        FinalNoteCommitmentRoot, LockTime, NetworkUpgradeActivation, NetworkUpgradeActivations,
        PrivacyShape, TransactionBlobArtifact, TransactionComponentCounts, TransactionId,
        TransactionIntrinsicValueBalances, TransactionLocation, TransactionPublicFacts,
        TransactionVersion, TransparentOutputFact, UnixTimestampMillis, UnsupportedSection,
    };
    use zinder_testkit::process_crash;

    use super::*;
    use crate::canonical_store::{
        block_load::{
            canonical_block_families_are_empty, encode_block_position,
            validate_compact_block_payload,
        },
        block_replay::validate_persisted_block_replays,
        control::{decode_store_control, encode_ready_store_control_with_revisions},
        displaced_archive::{
            encode_test_archive_record, encode_test_archive_state, encode_test_event_context,
            encode_test_hash_pointer_rows, encode_test_order_key,
        },
        live_replacement_tests::replacement_block,
        live_tail::{LiveTailBlockRecord, LiveTailEncodeOptions, LiveTailRawBlock},
        note_commitment_trees_tests::NoteCommitmentTrees,
        publication::{encode_live_chain_epoch, encode_live_event},
        rocksdb::{
            BLOCK_HASH_INDEX_COLUMN_FAMILY, BLOCK_HEADER_COLUMN_FAMILY, CHAIN_EPOCH_COLUMN_FAMILY,
            CHAIN_EVENT_COLUMN_FAMILY, DISPLACED_BLOCK_FACTS_COLUMN_FAMILY,
            LIVE_TAIL_BLOCK_COLUMN_FAMILY, LIVE_TAIL_RAW_BLOCK_COLUMN_FAMILY, STORE_CONTROL_KEY,
            TRANSACTION_LOCATION_COLUMN_FAMILY, TREE_STATE_CHECKPOINT_COLUMN_FAMILY,
        },
        settled_segments::store_access::SegmentStoreContext,
        stored_set::CANONICAL_DATA_COLUMN_FAMILIES,
    };
    use crate::{
        CanonicalEventFence, CanonicalReorgPolicy, CanonicalStoreBuildState, RawBlobRetention,
        RocksDbCanonicalSecondary, RocksDbCanonicalStore,
    };

    #[cfg(unix)]
    const PUBLICATION_CRASH_CHILD: &str =
        "canonical_store::builder::tests::publication_crash_child_process";
    #[cfg(unix)]
    const LIVE_COMMIT_CRASH_CHILD: &str =
        "canonical_store::builder::tests::live_commit_crash_child_process";
    #[cfg(unix)]
    const ACTIVATION_SCHEDULE_CRASH_CHILD: &str =
        "canonical_store::builder::tests::activation_schedule_crash_child_process";

    mod settled_segment_tamper;

    #[test]
    fn builder_refuses_every_existing_path() -> Result<(), Box<dyn std::error::Error>> {
        let temporary = TempDir::new()?;
        let error = RocksDbCanonicalBuilder::create_fresh(
            temporary.path(),
            complete_build_plan()?,
            RocksDbResourceBudget::for_local_tests(),
        )
        .err()
        .ok_or("existing path should be rejected")?;
        assert!(matches!(error, CanonicalStoreError::PathNotFresh { .. }));
        Ok(())
    }

    #[test]
    fn unpublished_block_load_staging_discard_preserves_build_directory()
    -> Result<(), Box<dyn std::error::Error>> {
        let temporary = TempDir::new()?;
        let store_path = temporary.path().join("canonical.building");
        let marker_path = store_path.join("CURRENT");
        let block_load_staging_path = canonical_block_staging_path(&store_path);
        std::fs::create_dir(&store_path)?;
        std::fs::write(&marker_path, b"MANIFEST-000001\n")?;
        std::fs::create_dir(&block_load_staging_path)?;
        std::fs::write(block_load_staging_path.join("partial.sst"), b"partial")?;

        assert!(RocksDbCanonicalBuilder::discard_unpublished_block_load_staging(&store_path)?);
        assert!(store_path.exists());
        assert_eq!(std::fs::read(marker_path)?, b"MANIFEST-000001\n");
        assert!(!block_load_staging_path.exists());
        assert!(!RocksDbCanonicalBuilder::discard_unpublished_block_load_staging(&store_path)?);
        Ok(())
    }

    #[test]
    fn held_canonical_build_lock_refuses_create_fresh_and_staging_discard()
    -> Result<(), Box<dyn std::error::Error>> {
        let temporary = TempDir::new()?;
        let store_path = temporary.path().join("canonical");
        let block_load_staging_path = canonical_block_staging_path(&store_path);
        std::fs::create_dir(&block_load_staging_path)?;
        let marker_path = block_load_staging_path.join("partial.sst");
        std::fs::write(&marker_path, b"partial")?;

        let held = CanonicalBuildLock::acquire(&store_path)?;
        let expected_lock = std::fs::canonicalize(temporary.path())?.join("canonical.build-lock");

        let create_error = RocksDbCanonicalBuilder::create_fresh(
            &store_path,
            complete_build_plan()?,
            RocksDbResourceBudget::for_local_tests(),
        )
        .err()
        .ok_or("create_fresh must refuse while the canonical build lock is held")?;
        assert!(matches!(
            &create_error,
            CanonicalStoreError::BuildInProgress { lock_path, .. } if lock_path == &expected_lock
        ));
        assert!(create_error.to_string().contains("canonical build lock"));
        assert!(!store_path.exists());

        let discard_error =
            RocksDbCanonicalBuilder::discard_unpublished_block_load_staging(&store_path)
                .err()
                .ok_or("staging discard must refuse while the canonical build lock is held")?;
        assert!(matches!(
            &discard_error,
            CanonicalStoreError::BuildInProgress { lock_path, .. } if lock_path == &expected_lock
        ));
        assert!(marker_path.is_file());

        drop(held);
        assert!(RocksDbCanonicalBuilder::discard_unpublished_block_load_staging(&store_path)?);
        assert!(!block_load_staging_path.exists());
        Ok(())
    }

    #[test]
    fn final_store_lock_refuses_staging_discard_and_builder_creation()
    -> Result<(), Box<dyn std::error::Error>> {
        let temporary = TempDir::new()?;
        let canonical_path = temporary.path().join("canonical");
        let staging_store = temporary.path().join("canonical.building");
        let block_load_staging_path = canonical_block_staging_path(&staging_store);
        std::fs::create_dir(&block_load_staging_path)?;
        let marker_path = block_load_staging_path.join("marker.sst");
        std::fs::write(&marker_path, b"partial")?;

        let held = CanonicalBuildLock::acquire(&canonical_path)?;
        let expected_lock = std::fs::canonicalize(temporary.path())?.join("canonical.build-lock");

        let discard_error =
            RocksDbCanonicalBuilder::discard_unpublished_block_load_staging(&staging_store)
                .err()
                .ok_or("staging discard must contend on the final canonical build lock")?;
        assert!(matches!(
            &discard_error,
            CanonicalStoreError::BuildInProgress { lock_path, .. } if lock_path == &expected_lock
        ));
        assert!(marker_path.is_file());

        let create_error = RocksDbCanonicalBuilder::create_fresh(
            &staging_store,
            complete_build_plan()?,
            RocksDbResourceBudget::for_local_tests(),
        )
        .err()
        .ok_or("create_fresh on .building must contend on the final canonical build lock")?;
        assert!(matches!(
            &create_error,
            CanonicalStoreError::BuildInProgress { lock_path, .. } if lock_path == &expected_lock
        ));
        assert!(!staging_store.exists());

        drop(held);
        assert!(RocksDbCanonicalBuilder::discard_unpublished_block_load_staging(&staging_store)?);
        assert!(!block_load_staging_path.exists());
        Ok(())
    }

    #[test]
    fn create_fresh_with_lock_retains_guard_until_worker_finishes_publication()
    -> Result<(), Box<dyn std::error::Error>> {
        let temporary = TempDir::new()?;
        let canonical_path = temporary.path().join("canonical");
        let staging_path = temporary.path().join("canonical.building");
        let expected_lock = std::fs::canonicalize(temporary.path())?.join("canonical.build-lock");
        let caller_lock = CanonicalBuildLock::acquire(&canonical_path)?;
        let activations = testnet_activations()?;
        let mut builder = RocksDbCanonicalBuilder::create_fresh_with_lock(
            &staging_path,
            complete_build_plan()?,
            RocksDbResourceBudget::for_local_tests(),
            &caller_lock,
        )?;
        let mut blocks = chain_with_checkpoints(BlockHeight::new(2), |_| {})?;
        if let Some(Ok(tip)) = blocks.last_mut() {
            add_tree_state_checkpoint(tip)?;
        }
        builder.bulk_load_blocks(&activations, blocks)?;
        builder.load_subtree_roots(std::iter::empty())?;
        builder.confirm_source_tip_checkpoint(&zinder_core::CommitmentTreeCheckpoint::new(
            BlockId::new(BlockHeight::new(2), BlockHash::from_bytes([2; 32])),
            2,
            crate::canonical_store::test_checkpoint_frontiers(&activations, BlockHeight::new(2))?,
        ))?;

        let (entered_tx, entered_rx) = std::sync::mpsc::channel();
        let (reopen_tx, reopen_rx) = std::sync::mpsc::channel();
        let (release_builder_tx, release_builder_rx) = std::sync::mpsc::channel();
        let (release_validated_tx, release_validated_rx) = std::sync::mpsc::channel();
        let worker = std::thread::spawn(move || -> Result<(), CanonicalStoreError> {
            entered_tx.send(()).ok();
            release_builder_rx.recv().ok();
            let validated = builder.prepare_trusted_fresh_publication()?;
            reopen_tx.send(()).ok();
            release_validated_rx.recv().ok();
            let prepared = validated.prepare_baseline(crate::CanonicalBaselinePublication::new(
                BlockId::new(BlockHeight::new(2), BlockHash::from_bytes([2; 32])),
                UnixTimestampMillis::new(1),
            ))?;
            let _published = validated.publish_baseline(prepared)?;
            Ok(())
        });

        entered_rx.recv()?;
        drop(caller_lock);

        let while_building = CanonicalBuildLock::acquire(&canonical_path)
            .err()
            .ok_or("lock must remain held after caller drops its guard during build")?;
        assert!(matches!(
            &while_building,
            CanonicalStoreError::BuildInProgress { lock_path, .. } if lock_path == &expected_lock
        ));

        release_builder_tx.send(())?;
        reopen_rx.recv()?;
        let while_validated = CanonicalBuildLock::acquire(&canonical_path)
            .err()
            .ok_or("lock must remain held while ValidatedRocksDbCanonicalBuild is alive")?;
        assert!(matches!(
            &while_validated,
            CanonicalStoreError::BuildInProgress { lock_path, .. } if lock_path == &expected_lock
        ));

        release_validated_tx.send(())?;
        worker.join().map_err(|_| "publication worker panicked")??;
        let reacquired = CanonicalBuildLock::acquire(&canonical_path)?;
        assert_eq!(reacquired.lock_path(), expected_lock);
        Ok(())
    }

    #[test]
    fn with_lock_helpers_reject_unrelated_canonical_build_lock()
    -> Result<(), Box<dyn std::error::Error>> {
        let temporary = TempDir::new()?;
        let store_path = temporary.path().join("canonical");
        let staging_path = temporary.path().join("canonical.building");
        let other_lock = CanonicalBuildLock::acquire(temporary.path().join("other"))?;
        let block_load_staging_path = canonical_block_staging_path(&staging_path);
        std::fs::create_dir(&block_load_staging_path)?;
        let marker_path = block_load_staging_path.join("partial.sst");
        std::fs::write(&marker_path, b"partial")?;

        let create_error = RocksDbCanonicalBuilder::create_fresh_with_lock(
            &store_path,
            complete_build_plan()?,
            RocksDbResourceBudget::for_local_tests(),
            &other_lock,
        )
        .err()
        .ok_or("create_fresh_with_lock must reject an unrelated lock")?;
        assert!(matches!(
            create_error,
            CanonicalStoreError::BuildLockMismatch { .. }
        ));
        assert!(!store_path.exists());

        let create_staging_error = RocksDbCanonicalBuilder::create_fresh_with_lock(
            &staging_path,
            complete_build_plan()?,
            RocksDbResourceBudget::for_local_tests(),
            &other_lock,
        )
        .err()
        .ok_or("create_fresh_with_lock must reject an unrelated lock for staging")?;
        assert!(matches!(
            create_staging_error,
            CanonicalStoreError::BuildLockMismatch { .. }
        ));
        assert!(!staging_path.exists());

        let discard_error =
            RocksDbCanonicalBuilder::discard_unpublished_block_load_staging_with_lock(
                &staging_path,
                &other_lock,
            )
            .err()
            .ok_or(
                "discard_unpublished_block_load_staging_with_lock must reject an unrelated lock",
            )?;
        assert!(matches!(
            discard_error,
            CanonicalStoreError::BuildLockMismatch { .. }
        ));
        assert!(marker_path.is_file());
        Ok(())
    }

    #[test]
    fn bulk_load_blocks_stages_and_ingests_every_wallet_block_family()
    -> Result<(), Box<dyn std::error::Error>> {
        let temporary = TempDir::new()?;
        let store_path = temporary.path().join("canonical");
        let mut store = create_building_store(&store_path, CanonicalHistoryBounds::complete())?;
        let blocks = vec![
            Ok::<_, std::io::Error>(canonical_build_block(
                BlockHeight::new(1),
                [1; 32],
                Network::ZcashTestnet.genesis_hash().as_bytes(),
            )?),
            Ok(canonical_build_block(
                BlockHeight::new(2),
                [2; 32],
                [1; 32],
            )?),
        ];
        let mut blocks = blocks;
        if let Some(Ok(tip)) = blocks.last_mut() {
            add_tree_state_checkpoint(tip)?;
        }

        let evidence = store.bulk_load_blocks(&testnet_activations()?, blocks)?;

        assert_eq!(evidence.block_count, 2);
        assert_eq!(evidence.block_header_count, 2);
        assert_eq!(evidence.block_hash_index_count, 2);
        assert_eq!(evidence.settled_segment_index_count, 0);
        assert_eq!(evidence.live_tail_block_count, 2);
        assert_eq!(evidence.live_tail_raw_block_count, 0);
        assert_eq!(evidence.transaction_location_count, 0);
        assert_eq!(evidence.transaction_blob_count, 0);
        assert_eq!(evidence.block_blob_count, 0);
        assert_eq!(evidence.tip_metadata, ChainTipMetadata::new(0, 0, 0));
        assert_eq!(evidence.tree_state_checkpoint_count, 2);
        Ok(())
    }

    #[test]
    fn every_block_tree_state_checkpoints_stages_and_cold_validates_each_block()
    -> Result<(), Box<dyn std::error::Error>> {
        let temporary = TempDir::new()?;
        let store_path = temporary.path().join("canonical");
        let activations = testnet_activations()?;
        let mut store = RocksDbCanonicalBuilder::create_fresh(
            &store_path,
            complete_build_plan()?,
            RocksDbResourceBudget::for_local_tests(),
        )?
        .with_every_block_tree_state_checkpoints()?;
        let mut blocks = chain_with_checkpoints(BlockHeight::new(2), |_| {})?;
        for block in blocks.iter_mut().flatten() {
            add_tree_state_checkpoint(block)?;
        }

        let evidence = store.bulk_load_blocks(&activations, blocks)?;
        assert!(store.stores_every_block_tree_state_checkpoints());
        assert_eq!(evidence.tree_state_checkpoint_count, 3);
        store.load_subtree_roots(std::iter::empty())?;
        store.confirm_source_tip_checkpoint(&zinder_core::CommitmentTreeCheckpoint::new(
            BlockId::new(BlockHeight::new(2), BlockHash::from_bytes([2; 32])),
            2,
            crate::canonical_store::test_checkpoint_frontiers(&activations, BlockHeight::new(2))?,
        ))?;

        store.prepare_cold_certified_publication()?;
        Ok(())
    }

    #[test]
    fn every_block_tree_state_checkpoints_preserves_checkpointed_history_bounds()
    -> Result<(), Box<dyn std::error::Error>> {
        let temporary = TempDir::new()?;
        let store_path = temporary.path().join("canonical");
        let activations = testnet_activations()?;
        let predecessor = zinder_core::CommitmentTreeCheckpoint::new(
            BlockId::new(BlockHeight::new(37), BlockHash::from_bytes([37; 32])),
            37,
            crate::canonical_store::test_checkpoint_frontiers(&activations, BlockHeight::new(37))?,
        );
        let build_plan = CanonicalStoreBuildPlan::checkpointed(
            &activations,
            predecessor,
            BlockId::new(BlockHeight::new(40), BlockHash::from_bytes([40; 32])),
            RawBlobRetention::None,
            CanonicalReorgPolicy::new(100)?,
        )?;
        let mut store = RocksDbCanonicalBuilder::create_fresh(
            &store_path,
            build_plan,
            RocksDbResourceBudget::for_local_tests(),
        )?
        .with_every_block_tree_state_checkpoints()?;
        let mut blocks = Vec::new();
        for height in 38_u32..=40 {
            let block_byte = u8::try_from(height)?;
            let parent_byte = u8::try_from(height - 1)?;
            let mut block = canonical_build_block(
                BlockHeight::new(height),
                [block_byte; 32],
                [parent_byte; 32],
            )?;
            add_tree_state_checkpoint(&mut block)?;
            blocks.push(Ok::<_, std::io::Error>(block));
        }

        let evidence = store.bulk_load_blocks(&activations, blocks)?;
        assert_eq!(evidence.tree_state_checkpoint_count, 4);
        store.load_subtree_roots(std::iter::empty())?;
        store.confirm_source_tip_checkpoint(&zinder_core::CommitmentTreeCheckpoint::new(
            BlockId::new(BlockHeight::new(40), BlockHash::from_bytes([40; 32])),
            40,
            crate::canonical_store::test_checkpoint_frontiers(&activations, BlockHeight::new(40))?,
        ))?;

        store.prepare_cold_certified_publication()?;
        Ok(())
    }

    #[test]
    fn every_block_tree_state_checkpoints_rejects_a_missing_input_checkpoint()
    -> Result<(), Box<dyn std::error::Error>> {
        let temporary = TempDir::new()?;
        let store_path = temporary.path().join("canonical");
        let activations = testnet_activations()?;
        let mut store = RocksDbCanonicalBuilder::create_fresh(
            &store_path,
            complete_build_plan()?,
            RocksDbResourceBudget::for_local_tests(),
        )?
        .with_every_block_tree_state_checkpoints()?;
        let blocks = chain_with_checkpoints(BlockHeight::new(2), |_| {})?;

        let error = store
            .bulk_load_blocks(&activations, blocks)
            .err()
            .ok_or("every-block construction must reject a missing checkpoint")?;

        assert!(matches!(
            error,
            CanonicalStoreBuildError::Store(CanonicalStoreError::BlockLoadSequenceInvalid { ref reason })
                if reason.contains("missing its required tree-state checkpoint")
        ));
        assert!(canonical_block_families_are_empty(&store.bounded_open.db)?);
        Ok(())
    }

    #[test]
    fn every_block_tree_state_checkpoints_cold_readback_rejects_a_missing_persisted_checkpoint()
    -> Result<(), Box<dyn std::error::Error>> {
        let temporary = TempDir::new()?;
        let store_path = temporary.path().join("canonical");
        let activations = testnet_activations()?;
        let mut store = RocksDbCanonicalBuilder::create_fresh(
            &store_path,
            complete_build_plan()?,
            RocksDbResourceBudget::for_local_tests(),
        )?
        .with_every_block_tree_state_checkpoints()?;
        let mut blocks = chain_with_checkpoints(BlockHeight::new(2), |_| {})?;
        for block in blocks.iter_mut().flatten() {
            add_tree_state_checkpoint(block)?;
        }
        store.bulk_load_blocks(&activations, blocks)?;
        store.load_subtree_roots(std::iter::empty())?;
        store.confirm_source_tip_checkpoint(&zinder_core::CommitmentTreeCheckpoint::new(
            BlockId::new(BlockHeight::new(2), BlockHash::from_bytes([2; 32])),
            2,
            crate::canonical_store::test_checkpoint_frontiers(&activations, BlockHeight::new(2))?,
        ))?;
        let family = store
            .bounded_open
            .db
            .cf_handle(super::super::rocksdb::TREE_STATE_CHECKPOINT_COLUMN_FAMILY)
            .ok_or("tree-state checkpoint family must exist")?;
        let first_height_key = super::super::block_load::encode_block_position(BlockHeight::new(1));
        store.bounded_open.db.delete_cf(&family, first_height_key)?;
        drop(family);

        let error = store
            .prepare_cold_certified_publication()
            .err()
            .ok_or("cold readback must reject a missing dense checkpoint")?;
        assert!(matches!(
            error,
            CanonicalStoreError::BlockLoadSequenceInvalid { ref reason }
                if reason.contains("gap 2 exceeds 1 blocks")
        ));
        Ok(())
    }

    #[test]
    fn construction_manifest_records_the_policy_used_to_load_checkpoints()
    -> Result<(), Box<dyn std::error::Error>> {
        use serde_json::json;

        let activations = testnet_activations()?;
        let tip = BlockHeight::new(3);
        let budget = NonZeroU32::new(2).ok_or("budget must be positive")?;
        for (policy, heights, expected_json) in [
            (
                ConstructionTreeStateCheckpointPolicy::CadenceAndTip,
                &[3][..],
                json!({"selection": "cadence-and-tip"}),
            ),
            (
                ConstructionTreeStateCheckpointPolicy::EveryBlock,
                &[1, 2, 3][..],
                json!({"selection": "every-block"}),
            ),
            (
                ConstructionTreeStateCheckpointPolicy::CommitmentBudget(budget),
                &[2, 3][..],
                json!({"selection": "commitment-budget", "commitment_budget": 2}),
            ),
        ] {
            let temporary = TempDir::new()?;
            let path = temporary.path().join("canonical");
            let mut builder = building_store_through(&path, tip)?;
            if let Some(selection) = policy.selection() {
                builder = builder.with_tree_state_checkpoint_selection(selection)?;
            }
            let blocks = shielded_chain_with_checkpoints(&activations, tip, heights)?;
            let source_tip = blocks
                .last()
                .and_then(|block| block.as_ref().ok())
                .and_then(|block| block.tree_state_checkpoint.clone())
                .ok_or("missing tip checkpoint")?;
            builder.bulk_load_blocks(&activations, blocks)?;
            builder.load_subtree_roots(std::iter::empty())?;
            builder.confirm_source_tip_checkpoint(&source_tip)?;
            let validated = if policy == ConstructionTreeStateCheckpointPolicy::EveryBlock {
                builder.prepare_cold_certified_publication()?
            } else {
                builder.prepare_trusted_fresh_publication()?
            };
            let publication =
                validated.prepare_baseline(crate::CanonicalBaselinePublication::new(
                    BlockId::new(BlockHeight::new(1), BlockHash::from_bytes([1; 32])),
                    zinder_core::UnixTimestampMillis::new(1_750_000_000_000),
                ))?;
            let published = validated.publish_baseline(publication)?;
            assert_eq!(
                published.construction_tree_state_checkpoint_policy(),
                policy
            );

            let manifest: serde_json::Value = serde_json::from_slice(&fs::read(
                path.join("canonical-construction-manifest.v1.json"),
            )?)?;
            assert_eq!(manifest["tree_state_checkpoint_policy"], expected_json);
            let expected_id = manifest["construction_id"]
                .as_str()
                .ok_or("manifest must record construction_id as a string")?;
            assert_eq!(expected_id.len(), 32);
            assert_eq!(
                format!("{:032x}", u128::from_be_bytes(published.construction_id())),
                expected_id,
            );
            let secondary = RocksDbCanonicalSecondary::open_ready(
                &path,
                temporary.path().join("secondary"),
                &activations,
                crate::CanonicalStoreRequirements::for_blob_retention(RawBlobRetention::None),
                CanonicalReorgPolicy::new(100)?,
                RocksDbResourceBudget::for_local_tests(),
            )?;
            assert_eq!(
                secondary.construction_tree_state_checkpoint_policy(),
                policy
            );
            assert_eq!(secondary.construction_id(), published.construction_id());
        }
        Ok(())
    }

    #[test]
    fn commitment_budget_rejects_missing_and_unexpected_input_checkpoints()
    -> Result<(), Box<dyn std::error::Error>> {
        let activations = testnet_activations()?;
        let tip = BlockHeight::new(3);
        // Sapling contributes two commitments at activation height 2.
        for (budget, heights, expected) in [
            (
                2,
                &[3][..],
                "block 2 is missing its required tree-state checkpoint",
            ),
            (
                3,
                &[2, 3][..],
                "block 2 has a tree-state checkpoint outside the selected construction coverage",
            ),
        ] {
            let temporary = TempDir::new()?;
            let mut builder = building_store_through(&temporary.path().join("canonical"), tip)?
                .with_tree_state_checkpoint_selection(
                    TreeStateCheckpointSelection::CommitmentBudget(
                        NonZeroU32::new(budget).ok_or("budget must be positive")?,
                    ),
                )?;
            let blocks = shielded_chain_with_checkpoints(&activations, tip, heights)?;
            let error = builder
                .bulk_load_blocks(&activations, blocks)
                .err()
                .ok_or("the loader must reject invalid commitment-budget coverage")?;
            assert!(
                matches!(
                    error,
                    CanonicalStoreBuildError::Store(CanonicalStoreError::BlockLoadSequenceInvalid { ref reason })
                        if reason == expected
                ),
                "{error}"
            );
            assert!(canonical_block_families_are_empty(
                &builder.bounded_open.db
            )?);
        }
        Ok(())
    }

    #[test]
    fn commitment_budget_cold_readback_rejects_misplaced_checkpoints()
    -> Result<(), Box<dyn std::error::Error>> {
        let activations = testnet_activations()?;
        let tip = BlockHeight::new(102);
        for (original, moved, expected) in [
            (85, 84, "the budget has not been reached"),
            (85, 86, "the budget was already reached before height 86"),
            (100, 101, "outside the selected construction coverage"),
        ] {
            let temporary = TempDir::new()?;
            let mut builder = building_store_through(&temporary.path().join("canonical"), tip)?
                .with_tree_state_checkpoint_selection(
                    TreeStateCheckpointSelection::CommitmentBudget(
                        NonZeroU32::new(203).ok_or("budget must be positive")?,
                    ),
                )?;
            let blocks = shielded_chain_with_checkpoints(&activations, tip, &[85, 100, 102])?;
            let source_tip = blocks
                .last()
                .and_then(|block| block.as_ref().ok())
                .and_then(|block| block.tree_state_checkpoint.clone())
                .ok_or("missing tip checkpoint")?;
            let evidence = builder.bulk_load_blocks(&activations, blocks)?;
            assert_eq!(evidence.tree_state_checkpoint_count, 4);
            builder.load_subtree_roots(std::iter::empty())?;
            builder.confirm_source_tip_checkpoint(&source_tip)?;
            let db = &builder.bounded_open.db;
            let family = db
                .cf_handle(TREE_STATE_CHECKPOINT_COLUMN_FAMILY)
                .ok_or("tree-state checkpoint family must exist")?;
            // Moving the key preserves the number of rows and logical bytes.
            let key = encode_block_position(BlockHeight::new(original));
            let encoded = db.get_cf(&family, key)?.ok_or("checkpoint row absent")?;
            db.delete_cf(&family, key)?;
            db.put_cf(
                &family,
                encode_block_position(BlockHeight::new(moved)),
                encoded,
            )?;
            drop(family);

            let error = builder
                .prepare_cold_certified_publication()
                .err()
                .ok_or_else(|| {
                    format!("cold readback accepted a checkpoint moved from {original} to {moved}")
                })?;
            assert!(
                matches!(
                    error,
                    CanonicalStoreError::BlockLoadSequenceInvalid { ref reason }
                        if reason.contains(expected)
                ),
                "{original} -> {moved}: {error}"
            );
        }
        Ok(())
    }

    #[test]
    fn every_block_tree_state_checkpoints_cannot_be_enabled_after_block_load()
    -> Result<(), Box<dyn std::error::Error>> {
        let temporary = TempDir::new()?;
        let store_path = temporary.path().join("canonical");
        let mut store = create_building_store(&store_path, CanonicalHistoryBounds::complete())?;
        let blocks = chain_with_checkpoints(BlockHeight::new(2), |_| {})?;
        store.bulk_load_blocks(&testnet_activations()?, blocks)?;

        let error = store
            .with_every_block_tree_state_checkpoints()
            .err()
            .ok_or("enabling every-block checkpoints after bulk_load_blocks must fail")?;
        assert!(matches!(error, CanonicalStoreError::BlockLoadAlreadyLoaded));
        Ok(())
    }

    #[test]
    fn bulk_load_blocks_times_every_block_stage_and_family_finish_step()
    -> Result<(), Box<dyn std::error::Error>> {
        let temporary = TempDir::new()?;
        let store_path = temporary.path().join("canonical");
        let mut store = create_building_store(&store_path, CanonicalHistoryBounds::complete())?;
        let mut blocks = vec![
            Ok::<_, std::io::Error>(canonical_build_block(
                BlockHeight::new(1),
                [1; 32],
                Network::ZcashTestnet.genesis_hash().as_bytes(),
            )?),
            Ok(canonical_build_block(
                BlockHeight::new(2),
                [2; 32],
                [1; 32],
            )?),
        ];
        if let Some(Ok(tip)) = blocks.last_mut() {
            add_tree_state_checkpoint(tip)?;
        }
        let recorder = PrometheusBuilder::new().build_recorder();
        let recorder_handle = recorder.handle();

        let activations = testnet_activations()?;
        metrics::with_local_recorder(&recorder, || store.bulk_load_blocks(&activations, blocks))?;

        let rendered = recorder_handle.render();
        for stage in ["validate", "encode", "sequence", "write"] {
            let series = format!(
                "zinder_store_canonical_block_load_stage_duration_seconds_count{{stage=\"{stage}\"}} 2"
            );
            assert!(
                rendered.lines().any(|line| line == series),
                "missing {series}"
            );
        }
        let finish_series = |step: &str, family: &str| {
            format!(
                "zinder_store_canonical_block_load_finish_duration_seconds_count{{step=\"{step}\",family=\"{family}\"}} 1"
            )
        };
        for (step, family) in [
            ("sst_finish", BLOCK_HEADER_COLUMN_FAMILY),
            ("sst_finish", LIVE_TAIL_BLOCK_COLUMN_FAMILY),
            ("sort_merge", BLOCK_HASH_INDEX_COLUMN_FAMILY),
            ("sort_merge", TRANSACTION_LOCATION_COLUMN_FAMILY),
            ("ingest", BLOCK_HEADER_COLUMN_FAMILY),
            ("ingest", BLOCK_HASH_INDEX_COLUMN_FAMILY),
        ] {
            let series = finish_series(step, family);
            assert!(
                rendered.lines().any(|line| line == series),
                "missing {series}"
            );
        }
        // A family that staged no rows has nothing to ingest.
        assert!(
            !rendered.contains(&format!(
                "step=\"ingest\",family=\"{TRANSACTION_LOCATION_COLUMN_FAMILY}\""
            )),
            "an empty family must not record an ingest"
        );
        Ok(())
    }

    #[test]
    fn subtree_root_load_requires_blocks_and_is_atomic_and_single_use()
    -> Result<(), Box<dyn std::error::Error>> {
        let temporary = TempDir::new()?;
        let store_path = temporary.path().join("canonical");
        let mut store = create_building_store(&store_path, CanonicalHistoryBounds::complete())?;
        assert!(matches!(
            store.required_subtree_root_ranges(),
            Err(CanonicalStoreError::CanonicalBlocksNotLoaded)
        ));

        let first = canonical_build_block(
            BlockHeight::new(1),
            [1; 32],
            Network::ZcashTestnet.genesis_hash().as_bytes(),
        )?;
        let mut tip = canonical_build_block(BlockHeight::new(2), [2; 32], [1; 32])?;
        add_tree_state_checkpoint(&mut tip)?;
        store.bulk_load_blocks(
            &testnet_activations()?,
            [Ok::<_, std::io::Error>(first), Ok(tip)],
        )?;
        assert_eq!(store.required_subtree_root_ranges()?, []);

        let unexpected_root = CanonicalBuildSubtreeRoot {
            protocol: zinder_core::ShieldedProtocol::Sapling,
            subtree_index: zinder_core::SubtreeRootIndex::new(0),
            root_hash: zinder_core::SubtreeRootHash::from_bytes([7; 32]),
            completing_block_height: BlockHeight::new(1),
        };
        assert!(matches!(
            store.load_subtree_roots([unexpected_root]),
            Err(CanonicalStoreError::SubtreeRootSequenceInvalid { .. })
        ));

        let evidence = store.load_subtree_roots(std::iter::empty())?;
        assert_eq!(evidence.subtree_root_count, 0);
        assert_eq!(evidence.subtree_root_logical_bytes, 0);
        let wrong_tip = zinder_core::CommitmentTreeCheckpoint::new(
            BlockId::new(BlockHeight::new(2), BlockHash::from_bytes([9; 32])),
            2,
            zinder_core::CommitmentTreeFrontiers::default(),
        );
        assert!(matches!(
            store.confirm_source_tip_checkpoint(&wrong_tip),
            Err(CanonicalStoreError::SourceTipCheckpointMismatch { .. })
        ));
        assert!(!store.is_source_tip_checkpoint_confirmed());
        let source_tip = zinder_core::CommitmentTreeCheckpoint::new(
            BlockId::new(BlockHeight::new(2), BlockHash::from_bytes([2; 32])),
            2,
            crate::canonical_store::test_checkpoint_frontiers(
                &crate::canonical_store::test_network_upgrade_activations(Network::ZcashTestnet)?,
                BlockHeight::new(2),
            )?,
        );
        store.confirm_source_tip_checkpoint(&source_tip)?;
        assert!(store.is_source_tip_checkpoint_confirmed());
        assert!(matches!(
            store.load_subtree_roots(std::iter::empty()),
            Err(CanonicalStoreError::SubtreeRootLoadAlreadyLoaded)
        ));
        Ok(())
    }

    #[test]
    fn publication_requires_every_authenticated_build_phase()
    -> Result<(), Box<dyn std::error::Error>> {
        let temporary = TempDir::new()?;
        let store_path = temporary.path().join("canonical");
        let store = create_building_store(&store_path, CanonicalHistoryBounds::complete())?;

        let error = store
            .prepare_cold_certified_publication()
            .err()
            .ok_or("an empty BUILDING store must not validate")?;

        assert!(matches!(
            error,
            CanonicalStoreError::PublicationRefused { .. }
        ));
        let error = RocksDbCanonicalStore::open_ready(
            &store_path,
            &crate::canonical_store::test_network_upgrade_activations(Network::ZcashTestnet)?,
            RawBlobRetention::None,
            CanonicalReorgPolicy::new(100)?,
            RocksDbResourceBudget::for_local_tests(),
        )
        .err()
        .ok_or("failed validation must leave the store BUILDING")?;
        assert!(matches!(error, CanonicalStoreError::StoreNotReady { .. }));
        Ok(())
    }

    #[test]
    fn cold_validation_publishes_and_reopens_exact_baseline()
    -> Result<(), Box<dyn std::error::Error>> {
        let temporary = TempDir::new()?;
        let store_path = temporary.path().join("canonical");
        let store = complete_loaded_builder(&store_path)?;

        let validated = store.prepare_cold_certified_publication()?;
        let publication = validated.prepare_baseline(crate::CanonicalBaselinePublication::new(
            BlockId::new(BlockHeight::new(1), BlockHash::from_bytes([1; 32])),
            zinder_core::UnixTimestampMillis::new(1_750_000_000_000),
        ))?;
        let published = validated.publish_baseline(publication)?;

        assert_ready_construction_manifest_binding(&store_path, &published)?;
        let manifest =
            fs::read_to_string(store_path.join("canonical-construction-manifest.v1.json"))?;
        assert!(manifest.contains("\"evidence_provenance\":\"cold-certification\""));

        assert_eq!(published.ready_evidence().visible_epoch.value(), 1);
        assert_eq!(published.ready_evidence().visible_block_count, 2);
        assert_eq!(
            published.sequence_checkpoint().through(),
            BlockId::new(BlockHeight::new(1), BlockHash::from_bytes([1; 32]))
        );
        assert_eq!(published.sequence_checkpoint().retained_block_count(), 1);
        assert_eq!(published.displaced_block_count()?, 0);
        assert_eq!(published.displaced_block_archive_coverage()?, None);
        assert_eq!(
            published.ready_evidence().visible_tip.height,
            BlockHeight::new(2)
        );
        drop(published);

        let activations =
            crate::canonical_store::test_network_upgrade_activations(Network::ZcashTestnet)?;
        let mismatch = RocksDbCanonicalStore::open_ready(
            &store_path,
            &activations,
            RawBlobRetention::None,
            CanonicalReorgPolicy::new(101)?,
            RocksDbResourceBudget::for_local_tests(),
        )
        .err()
        .ok_or("reorg-window mismatch must fail closed")?;
        assert!(
            mismatch
                .to_string()
                .contains("persisted reorg window 100 does not equal requested reorg window 101")
        );

        let reopened = RocksDbCanonicalStore::open_ready(
            &store_path,
            &activations,
            RawBlobRetention::None,
            CanonicalReorgPolicy::new(100)?,
            RocksDbResourceBudget::for_local_tests(),
        )?;
        assert_eq!(reopened.ready_evidence().visible_epoch.value(), 1);
        assert_eq!(reopened.reorg_policy().reorg_window_blocks(), 100);
        assert_eq!(
            reopened.ready_evidence().visible_tip.hash,
            BlockHash::from_bytes([2; 32])
        );
        let replayed_blocks = reopened
            .scan_canonical_replay()?
            .collect::<Result<Vec<_>, _>>()?;
        assert_eq!(replayed_blocks.len(), 2);
        assert_eq!(
            replayed_blocks[0].facts().block_header.block_hash,
            BlockHash::from_bytes([1; 32])
        );
        assert_eq!(
            replayed_blocks[1].facts().block_header.block_hash,
            BlockHash::from_bytes([2; 32])
        );
        Ok(())
    }

    #[test]
    #[expect(
        clippy::too_many_lines,
        reason = "one end-to-end proof keeps publication, fail-closed readmission, batch reads, and secondary admission together"
    )]
    fn wallet_all_retention_survives_publication_reopen_and_secondary_batch_reads()
    -> Result<(), Box<dyn std::error::Error>> {
        let temporary = TempDir::new()?;
        let store_path = temporary.path().join("canonical");
        let activations =
            crate::canonical_store::test_network_upgrade_activations(Network::ZcashTestnet)?;
        let build_tip = BlockId::new(BlockHeight::new(2), BlockHash::from_bytes([2; 32]));
        let build_plan = CanonicalStoreBuildPlan::complete(
            &activations,
            0,
            build_tip,
            RawBlobRetention::All,
            CanonicalReorgPolicy::new(100)?,
        )?;
        let mut builder = RocksDbCanonicalBuilder::create_fresh(
            &store_path,
            build_plan,
            RocksDbResourceBudget::for_local_tests(),
        )?;
        let first = canonical_build_block_with_block_blob(
            BlockHeight::new(1),
            [1; 32],
            Network::ZcashTestnet.genesis_hash().as_bytes(),
            vec![11],
        )?;
        let mut second =
            canonical_build_block_with_block_blob(BlockHeight::new(2), [2; 32], [1; 32], vec![22])?;
        add_tree_state_checkpoint(&mut second)?;
        builder.bulk_load_blocks(
            &testnet_activations()?,
            [
                Ok::<_, std::io::Error>(first),
                Ok::<_, std::io::Error>(second),
            ],
        )?;
        builder.load_subtree_roots(std::iter::empty())?;
        builder.confirm_source_tip_checkpoint(&zinder_core::CommitmentTreeCheckpoint::new(
            build_tip,
            2,
            crate::canonical_store::test_checkpoint_frontiers(&activations, BlockHeight::new(2))?,
        ))?;
        let validated = builder.prepare_cold_certified_publication()?;
        let publication = validated.prepare_baseline(crate::CanonicalBaselinePublication::new(
            BlockId::new(BlockHeight::new(1), BlockHash::from_bytes([1; 32])),
            zinder_core::UnixTimestampMillis::new(1_750_000_000_000),
        ))?;
        let published = validated.publish_baseline(publication)?;
        assert_eq!(published.raw_blob_retention(), RawBlobRetention::All);
        assert_eq!(
            published
                .block_blob_at(BlockHeight::new(1))?
                .ok_or("published block blob must be retained")?
                .raw_block_bytes,
            vec![11]
        );
        drop(published);

        let mismatch = RocksDbCanonicalStore::open_ready(
            &store_path,
            &activations,
            RawBlobRetention::None,
            CanonicalReorgPolicy::new(100)?,
            RocksDbResourceBudget::for_local_tests(),
        )
        .err()
        .ok_or("raw blob retention mismatch must fail closed")?;
        assert!(mismatch.to_string().contains(
            "persisted raw blob retention all does not equal requested raw blob retention none"
        ));

        let reopened = RocksDbCanonicalStore::open_ready(
            &store_path,
            &activations,
            RawBlobRetention::All,
            CanonicalReorgPolicy::new(100)?,
            RocksDbResourceBudget::for_local_tests(),
        )?;
        assert_eq!(
            reopened
                .block_blobs_in_range(zinder_core::BlockHeightRange::inclusive(
                    BlockHeight::new(1),
                    BlockHeight::new(2),
                ))?
                .into_iter()
                .map(|blob| blob.map(|blob| blob.raw_block_bytes))
                .collect::<Vec<_>>(),
            vec![Some(vec![11]), Some(vec![22])]
        );
        let secondary = RocksDbCanonicalSecondary::open_ready(
            &store_path,
            temporary.path().join("canonical-secondary"),
            &activations,
            crate::CanonicalStoreRequirements::for_blob_retention(RawBlobRetention::All),
            CanonicalReorgPolicy::new(100)?,
            RocksDbResourceBudget::for_local_tests(),
        )?;
        assert_eq!(secondary.raw_blob_retention(), RawBlobRetention::All);
        assert_eq!(
            secondary
                .block_blob_at(BlockHeight::new(2))?
                .ok_or("secondary block blob must be retained")?
                .raw_block_bytes,
            vec![22]
        );
        Ok(())
    }

    #[test]
    fn compact_block_range_refuses_a_missing_row_inside_retained_history()
    -> Result<(), Box<dyn std::error::Error>> {
        use crate::HeightOrder::{Ascending, Descending};

        // Deleting the first, an interior, and the last row covers a gap in
        // the first batch of a byte-bounded read in either order, and one in
        // a later batch.
        for missing in [1, 2, 3] {
            let temporary = TempDir::new()?;
            let store_path = temporary.path().join("canonical");
            let store = published_loaded_store(&store_path, BlockHeight::new(3))?;
            let range =
                zinder_core::BlockHeightRange::inclusive(BlockHeight::new(1), BlockHeight::new(3));
            let family = store
                .bounded_open
                .db
                .cf_handle(LIVE_TAIL_BLOCK_COLUMN_FAMILY)
                .ok_or("live-tail-block family is absent")?;
            store.bounded_open.db.delete_cf(
                &family,
                crate::canonical_store::block_load::encode_block_position(BlockHeight::new(
                    missing,
                )),
            )?;

            let expected_reason = format!("compact block at height {missing} is absent");
            for (read, outcome) in [
                ("unbounded", store.compact_blocks_in_range(range)),
                (
                    "ascending",
                    store.compact_blocks_in_range_up_to(range, Ascending, usize::MAX),
                ),
                (
                    "descending",
                    store.compact_blocks_in_range_up_to(range, Descending, usize::MAX),
                ),
            ] {
                let error = outcome
                    .err()
                    .ok_or("a compact-block gap inside retained history must fail closed")?;
                assert!(
                    matches!(
                        &error,
                        CanonicalStoreError::PublicationRefused { reason }
                            if reason.contains(&expected_reason)
                    ),
                    "{read} read with height {missing} missing must stay an integrity failure: \
                     {error:?}"
                );
            }
        }
        Ok(())
    }

    #[test]
    fn compact_block_range_reads_only_compact_block_rows() -> Result<(), Box<dyn std::error::Error>>
    {
        use crate::HeightOrder::{Ascending, Descending};

        let temporary = TempDir::new()?;
        let store_path = temporary.path().join("canonical");
        let store = published_loaded_store(&store_path, BlockHeight::new(3))?;
        let range =
            zinder_core::BlockHeightRange::inclusive(BlockHeight::new(1), BlockHeight::new(3));
        let before = store.compact_blocks_in_range(range)?;
        let family = store
            .bounded_open
            .db
            .cf_handle(BLOCK_HEADER_COLUMN_FAMILY)
            .ok_or("block-header family is absent")?;
        store.bounded_open.db.delete_cf(
            &family,
            crate::canonical_store::block_load::encode_block_position(BlockHeight::new(2)),
        )?;

        assert_eq!(store.compact_blocks_in_range(range)?, before);
        for order in [Ascending, Descending] {
            assert_eq!(
                store.compact_blocks_in_range_up_to(range, order, usize::MAX)?,
                before,
                "{order:?} read"
            );
        }
        Ok(())
    }

    #[test]
    fn compact_block_range_refuses_a_stored_row_above_the_visible_tip()
    -> Result<(), Box<dyn std::error::Error>> {
        use crate::HeightOrder::{Ascending, Descending};

        let temporary = TempDir::new()?;
        let store_path = temporary.path().join("canonical");
        let store = published_loaded_store(&store_path, BlockHeight::new(3))?;
        let tip = store
            .compact_block_at(BlockHeight::new(3))?
            .ok_or("the tip compact block is absent")?;
        let stray_height = BlockHeight::new(4);
        let stray = CompactBlock::new(
            BlockId::new(stray_height, BlockHash::from_bytes([4; 32])),
            tip.block_hash(),
            tip.time(),
            Vec::new(),
            tip.chain_metadata(),
        )?;
        let family = store
            .bounded_open
            .db
            .cf_handle(LIVE_TAIL_BLOCK_COLUMN_FAMILY)
            .ok_or("live-tail-block family is absent")?;
        let (encoded_stray, _) = LiveTailBlockRecord::encode_from_compact_block_v1(
            &stray,
            None,
            LiveTailEncodeOptions {
                include_supplement: true,
                retain_canonical_facts: false,
            },
        )?;
        store.bounded_open.db.put_cf(
            &family,
            crate::canonical_store::block_load::encode_block_position(stray_height),
            encoded_stray,
        )?;
        drop(family);
        assert_eq!(
            store.compact_block_at(stray_height)?,
            Some(stray),
            "the stray row must decode as a block at its height"
        );

        for (start, end) in [(4, 4), (3, 4)] {
            let range = zinder_core::BlockHeightRange::inclusive(
                BlockHeight::new(start),
                BlockHeight::new(end),
            );
            for (read, outcome) in [
                ("unbounded", store.compact_blocks_in_range(range)),
                (
                    "ascending",
                    store.compact_blocks_in_range_up_to(range, Ascending, usize::MAX),
                ),
                (
                    "descending",
                    store.compact_blocks_in_range_up_to(range, Descending, usize::MAX),
                ),
            ] {
                let error = outcome
                    .err()
                    .ok_or("a row above the visible tip must not be served")?;
                assert!(
                    matches!(
                        error,
                        CanonicalStoreError::ArtifactUnavailable {
                            family: crate::ArtifactFamily::CompactBlock,
                            height,
                        } if height == stray_height
                    ),
                    "{read} read of {start}..={end}: unexpected error {error:?}"
                );
            }
        }
        Ok(())
    }

    /// A range read fetches its rows with one multi-get per batch and moves no
    /// iterator, so it opens no table file beyond those its point lookups
    /// open.
    #[test]
    fn compact_block_range_reads_fetch_rows_with_multi_gets_and_no_iterator()
    -> Result<(), Box<dyn std::error::Error>> {
        use crate::HeightOrder::{Ascending, Descending};
        use rust_rocksdb::statistics::Ticker;

        let temporary = TempDir::new()?;
        let store_path = temporary.path().join("canonical");
        let store = published_loaded_store(&store_path, BlockHeight::new(3))?;
        let range =
            zinder_core::BlockHeightRange::inclusive(BlockHeight::new(1), BlockHeight::new(3));
        let tickers = || {
            let statistics = &store.bounded_open.statistics;
            [
                Ticker::NumberMultigetCalls,
                Ticker::NumberMultigetKeysRead,
                Ticker::NumberDbSeek,
                Ticker::NumberDbNext,
                Ticker::NumberDbPrev,
            ]
            .map(|ticker| statistics.get_ticker_count(ticker))
        };
        let lookups_of = |read: &dyn Fn() -> Result<Vec<CompactBlock>, CanonicalStoreError>,
                          expected_blocks: usize|
         -> Result<[u64; 5], CanonicalStoreError> {
            let before = tickers();
            assert_eq!(read()?.len(), expected_blocks);
            let after = tickers();
            Ok([0, 1, 2, 3, 4].map(|ticker| after[ticker] - before[ticker]))
        };

        // Each entry counts multi-get calls, keys requested, and iterator
        // seeks, nexts, and prevs.
        assert_eq!(
            lookups_of(&|| store.compact_blocks_in_range(range), 3)?,
            [1, 3, 0, 0, 0]
        );
        // A byte-bounded read fetches one row to learn its size, then the
        // rest of the range in one batch.
        for order in [Ascending, Descending] {
            assert_eq!(
                lookups_of(
                    &|| store.compact_blocks_in_range_up_to(range, order, usize::MAX),
                    3
                )?,
                [2, 3, 0, 0, 0],
                "a {order:?} read of the whole range"
            );
            assert_eq!(
                lookups_of(&|| store.compact_blocks_in_range_up_to(range, order, 0), 1)?,
                [1, 1, 0, 0, 0],
                "a {order:?} read its first block fills"
            );
        }
        Ok(())
    }

    #[test]
    fn compact_block_range_outside_stored_history_is_an_unavailable_artifact()
    -> Result<(), Box<dyn std::error::Error>> {
        let temporary = TempDir::new()?;
        let store_path = temporary.path().join("canonical");
        let store = published_loaded_store(&store_path, BlockHeight::new(3))?;

        for (start, end, first_absent) in [(4, 5, 4), (0, 1, 0), (0, 0, 0), (3, 4, 4)] {
            let range = zinder_core::BlockHeightRange::inclusive(
                BlockHeight::new(start),
                BlockHeight::new(end),
            );
            let error = store
                .compact_blocks_in_range(range)
                .err()
                .ok_or("a range outside stored history must fail")?;
            assert!(
                matches!(
                    error,
                    CanonicalStoreError::ArtifactUnavailable {
                        family: crate::ArtifactFamily::CompactBlock,
                        height,
                    } if height == BlockHeight::new(first_absent)
                ),
                "range {start}..={end}: unexpected error {error:?}"
            );
        }
        Ok(())
    }

    #[test]
    fn bounded_compact_block_read_keeps_the_blocks_at_its_starting_end_within_the_budget()
    -> Result<(), Box<dyn std::error::Error>> {
        use crate::HeightOrder::{Ascending, Descending};

        let temporary = TempDir::new()?;
        let store_path = temporary.path().join("canonical");
        let store = published_loaded_store(&store_path, BlockHeight::new(3))?;
        let range = |start, end| {
            zinder_core::BlockHeightRange::inclusive(BlockHeight::new(start), BlockHeight::new(end))
        };
        let read_heights = |order, max_bytes| -> Result<Vec<u32>, CanonicalStoreError> {
            Ok(store
                .compact_blocks_in_range_up_to(range(1, 3), order, max_bytes)?
                .iter()
                .map(|block| block.height().value())
                .collect())
        };
        let all = store.compact_blocks_in_range(range(1, 3))?;
        let row_bytes = all
            .iter()
            .map(|block| crate::encode_compact_block_artifact(block).len())
            .collect::<Vec<_>>();
        let [low_row, middle_row, high_row] = row_bytes[..] else {
            return Err("the test store must hold three compact blocks".into());
        };

        for order in [Ascending, Descending] {
            assert_eq!(
                store.compact_blocks_in_range_up_to(range(1, 3), order, usize::MAX)?,
                all,
                "an unbounded {order:?} read returns the whole range in ascending order"
            );
        }
        assert_eq!(read_heights(Ascending, 0)?, [1]);
        assert_eq!(read_heights(Descending, 0)?, [3]);
        assert_eq!(read_heights(Ascending, low_row + middle_row)?, [1, 2]);
        assert_eq!(read_heights(Ascending, low_row + middle_row - 1)?, [1]);
        assert_eq!(read_heights(Descending, middle_row + high_row)?, [2, 3]);
        assert_eq!(read_heights(Descending, middle_row + high_row - 1)?, [3]);

        // Retained history is checked for the whole range before the budget
        // can stop the read, so the outcome matches an unbounded read.
        for (start, end, first_absent) in [(4, 5, 4), (0, 1, 0), (3, 4, 4), (2, 4, 4)] {
            for order in [Ascending, Descending] {
                let error = store
                    .compact_blocks_in_range_up_to(range(start, end), order, 0)
                    .err()
                    .ok_or("a range outside stored history must fail")?;
                assert!(
                    matches!(
                        error,
                        CanonicalStoreError::ArtifactUnavailable {
                            family: crate::ArtifactFamily::CompactBlock,
                            height,
                        } if height == BlockHeight::new(first_absent)
                    ),
                    "{order:?} range {start}..={end}: unexpected error {error:?}"
                );
            }
        }
        Ok(())
    }

    /// A missing row inside retained history fails a bounded read once the
    /// read reaches it.
    ///
    /// A read whose kept blocks leave budget looks at the next row to learn
    /// whether it fits, so it reaches a gap there even when too little budget
    /// is left for any block to fit.
    #[test]
    fn bounded_compact_block_read_fails_closed_at_a_missing_row_it_reaches()
    -> Result<(), Box<dyn std::error::Error>> {
        use crate::HeightOrder::{Ascending, Descending};

        let temporary = TempDir::new()?;
        let store_path = temporary.path().join("canonical");
        let store = published_loaded_store(&store_path, BlockHeight::new(3))?;
        let range =
            zinder_core::BlockHeightRange::inclusive(BlockHeight::new(1), BlockHeight::new(3));
        let read_heights = |order, max_bytes| -> Result<Vec<u32>, CanonicalStoreError> {
            Ok(store
                .compact_blocks_in_range_up_to(range, order, max_bytes)?
                .iter()
                .map(|block| block.height().value())
                .collect())
        };
        let row_bytes = |height| -> Result<usize, Box<dyn std::error::Error>> {
            let block = store
                .compact_block_at(BlockHeight::new(height))?
                .ok_or("the test store must hold heights 1 through 3")?;
            Ok(crate::encode_compact_block_artifact(&block).len())
        };
        let (low_row, high_row) = (row_bytes(1)?, row_bytes(3)?);
        let family = store
            .bounded_open
            .db
            .cf_handle(LIVE_TAIL_BLOCK_COLUMN_FAMILY)
            .ok_or("live-tail-block family is absent")?;
        store.bounded_open.db.delete_cf(
            &family,
            crate::canonical_store::block_load::encode_block_position(BlockHeight::new(2)),
        )?;

        for max_bytes in [0, low_row] {
            assert_eq!(read_heights(Ascending, max_bytes)?, [1]);
        }
        for max_bytes in [0, high_row] {
            assert_eq!(read_heights(Descending, max_bytes)?, [3]);
        }
        for (order, max_bytes) in [
            (Ascending, usize::MAX),
            (Descending, usize::MAX),
            (Ascending, low_row + 1),
            (Descending, high_row + 1),
        ] {
            let error = read_heights(order, max_bytes)
                .err()
                .ok_or("an interior compact-block gap must fail closed")?;
            assert!(
                matches!(
                    &error,
                    CanonicalStoreError::PublicationRefused { reason }
                        if reason.contains("compact block at height 2 is absent")
                ),
                "{order:?} read of {max_bytes} bytes: unexpected error {error:?}"
            );
        }
        Ok(())
    }

    #[test]
    fn trusted_fresh_writer_publishes_without_cold_family_certification()
    -> Result<(), Box<dyn std::error::Error>> {
        let temporary = TempDir::new()?;
        let store_path = temporary.path().join("canonical");
        let builder = complete_loaded_builder(&store_path)?;
        let recorder = PrometheusBuilder::new().build_recorder();
        let recorder_handle = recorder.handle();

        let published = metrics::with_local_recorder(&recorder, || {
            let validated = builder.prepare_trusted_fresh_publication()?;
            let publication =
                validated.prepare_baseline(crate::CanonicalBaselinePublication::new(
                    BlockId::new(BlockHeight::new(1), BlockHash::from_bytes([1; 32])),
                    zinder_core::UnixTimestampMillis::new(1_750_000_000_000),
                ))?;
            validated.publish_baseline(publication)
        })?;

        assert_ready_construction_manifest_binding(&store_path, &published)?;
        assert!(
            !recorder_handle
                .render()
                .contains("zinder_store_canonical_publication_family_scan")
        );
        let manifest =
            fs::read_to_string(store_path.join("canonical-construction-manifest.v1.json"))?;
        assert!(manifest.contains("\"evidence_provenance\":\"trusted-fresh-writer\""));
        assert_eq!(published.ready_evidence().visible_block_count, 2);
        assert_eq!(
            published.ready_evidence().visible_tip.height,
            BlockHeight::new(2)
        );
        let missing_subtree_root = published.subtree_roots(zinder_core::SubtreeRootRange::new(
            zinder_core::ShieldedProtocol::Sapling,
            zinder_core::SubtreeRootIndex::new(0),
            std::num::NonZeroU32::new(1).ok_or("subtree range must be nonzero")?,
        ));
        assert!(missing_subtree_root.is_err());
        Ok(())
    }

    #[test]
    fn ready_admission_fails_closed_on_missing_or_tampered_construction_manifest()
    -> Result<(), Box<dyn std::error::Error>> {
        let temporary = TempDir::new()?;
        let store_path = temporary.path().join("canonical");
        let validated =
            complete_loaded_builder(&store_path)?.prepare_cold_certified_publication()?;
        let publication = validated.prepare_baseline(crate::CanonicalBaselinePublication::new(
            BlockId::new(BlockHeight::new(1), BlockHash::from_bytes([1; 32])),
            zinder_core::UnixTimestampMillis::new(1_750_000_000_000),
        ))?;
        let published = validated.publish_baseline(publication)?;
        let binding = published.ready_evidence().construction_manifest_sha256;
        drop(published);

        let manifest_path = store_path.join("canonical-construction-manifest.v1.json");
        std::fs::remove_file(&manifest_path)?;
        std::fs::write(
            store_path.join("canonical-construction-manifest.v2.json"),
            b"{}",
        )?;
        let activations =
            crate::canonical_store::test_network_upgrade_activations(Network::ZcashTestnet)?;
        let missing = RocksDbCanonicalStore::open_ready(
            &store_path,
            &activations,
            RawBlobRetention::None,
            CanonicalReorgPolicy::new(100)?,
            RocksDbResourceBudget::for_local_tests(),
        )
        .err()
        .ok_or("READY admission must reject a missing construction manifest")?;
        assert!(
            missing
                .to_string()
                .contains("canonical-construction-manifest.v1.json")
        );

        std::fs::write(&manifest_path, b"{}")?;
        let tampered = RocksDbCanonicalStore::open_ready(
            &store_path,
            &activations,
            RawBlobRetention::None,
            CanonicalReorgPolicy::new(100)?,
            RocksDbResourceBudget::for_local_tests(),
        )
        .err()
        .ok_or("READY admission must reject a tampered construction manifest")?;
        assert!(tampered.to_string().contains("construction manifest"));
        let secondary_tampered = RocksDbCanonicalSecondary::open_ready(
            &store_path,
            temporary.path().join("canonical-secondary"),
            &activations,
            crate::CanonicalStoreRequirements::for_blob_retention(RawBlobRetention::None),
            CanonicalReorgPolicy::new(100)?,
            RocksDbResourceBudget::for_local_tests(),
        )
        .err()
        .ok_or("secondary admission must reject a tampered construction manifest")?;
        assert!(
            secondary_tampered
                .to_string()
                .contains("construction manifest")
        );
        assert_ne!(binding, [0; 32]);
        Ok(())
    }

    #[test]
    fn primary_reopen_heals_segments_staging_and_manifest_while_cold_checkpoint_fails_closed()
    -> Result<(), Box<dyn std::error::Error>> {
        let temporary = TempDir::new()?;
        let store_path = temporary.path().join("canonical");
        let validated =
            complete_loaded_builder(&store_path)?.prepare_cold_certified_publication()?;
        let publication = validated.prepare_baseline(crate::CanonicalBaselinePublication::new(
            BlockId::new(BlockHeight::new(1), BlockHash::from_bytes([1; 32])),
            zinder_core::UnixTimestampMillis::new(1_750_000_000_000),
        ))?;
        let mut published = validated.publish_baseline(publication)?;
        let checkpoint_path = temporary.path().join("checkpoint");
        let admission = published.create_owner_checkpoint_physical(&checkpoint_path)?;
        drop(published);

        // Cold admission must fail closed without mutating the checkpoint when
        // segments-manifest.json is missing or stray .staging/orphan files exist.
        fs::remove_file(checkpoint_path.join(crate::SEGMENTS_MANIFEST_FILE_NAME))?;
        let cp_staging = checkpoint_path
            .join(crate::SEGMENTS_DIR_NAME)
            .join(crate::SEGMENTS_STAGING_DIR_NAME);
        let cp_shielded = checkpoint_path
            .join(crate::SEGMENTS_DIR_NAME)
            .join(crate::SHIELDED_SEGMENT_DIR);
        fs::create_dir_all(&cp_staging)?;
        fs::create_dir_all(&cp_shielded)?;
        let cp_staging_file = cp_staging.join("orphan.tmp");
        let cp_orphan_file = cp_shielded.join("0000000001-0000004096.zshrng01");
        fs::write(&cp_staging_file, b"partial")?;
        fs::write(&cp_orphan_file, b"orphan")?;
        assert!(
            RocksDbCanonicalStore::cold_admit_owner_checkpoint(
                &checkpoint_path,
                &admission,
                RocksDbResourceBudget::for_local_tests(),
            )
            .is_err()
        );
        assert!(cp_staging_file.exists());
        assert!(cp_orphan_file.exists());
        assert!(
            !checkpoint_path
                .join(crate::SEGMENTS_MANIFEST_FILE_NAME)
                .exists()
        );

        // Primary reopen (HealPrimary) cleans .staging and orphan segment files
        // and regenerates segments-manifest.json.
        fs::remove_file(store_path.join(crate::SEGMENTS_MANIFEST_FILE_NAME))?;
        let primary_staging = store_path
            .join(crate::SEGMENTS_DIR_NAME)
            .join(crate::SEGMENTS_STAGING_DIR_NAME);
        let primary_shielded = store_path
            .join(crate::SEGMENTS_DIR_NAME)
            .join(crate::SHIELDED_SEGMENT_DIR);
        fs::create_dir_all(&primary_staging)?;
        fs::create_dir_all(&primary_shielded)?;
        let primary_staging_file = primary_staging.join("orphan.tmp");
        let primary_orphan_file = primary_shielded.join("0000000001-0000004096.zshrng01");
        fs::write(&primary_staging_file, b"partial")?;
        fs::write(&primary_orphan_file, b"orphan")?;

        let mut reopened = RocksDbCanonicalStore::open_ready(
            &store_path,
            &testnet_activations()?,
            RawBlobRetention::None,
            CanonicalReorgPolicy::new(100)?,
            RocksDbResourceBudget::for_local_tests(),
        )?;
        assert!(!primary_staging_file.exists());
        assert!(!primary_orphan_file.exists());
        assert!(
            store_path
                .join(crate::SEGMENTS_MANIFEST_FILE_NAME)
                .is_file()
        );

        let healed_cp = temporary.path().join("healed-checkpoint");
        reopened.create_owner_checkpoint(&healed_cp, RocksDbResourceBudget::for_local_tests())?;
        Ok(())
    }

    #[test]
    fn displaced_archive_public_reads_derive_facts_and_preserve_exact_newest_order()
    -> Result<(), Box<dyn std::error::Error>> {
        let temporary = TempDir::new()?;
        let store_path = temporary.path().join("canonical");
        let store = published_store_with_displaced_archive(&store_path)?;
        for family_name in [CHAIN_EVENT_COLUMN_FAMILY, CHAIN_EPOCH_COLUMN_FAMILY] {
            let family = store
                .bounded_open
                .db
                .cf_handle(family_name)
                .ok_or("canonical transition family absent")?;
            store
                .bounded_open
                .db
                .delete_cf(&family, 2_u64.to_be_bytes())?;
        }
        store.bounded_open.db.flush_wal(true)?;
        let coverage = DisplacedBlockArchiveCoverage {
            activation_event_sequence: 2,
            activation_epoch: ChainEpochId::new(2),
            activated_at: UnixTimestampMillis::new(1_750_000_000_002),
        };

        assert_eq!(store.displaced_block_count()?, 2);
        assert_eq!(store.displaced_block_archive_coverage()?, Some(coverage));

        let page =
            store.displaced_block_summary_page(None, NonZeroU32::new(1).ok_or("zero limit")?)?;
        assert_eq!(page.blocks.len(), 1);
        assert!(page.has_more);
        let newest = &store
            .displaced_block_by_hash(page.blocks[0].block_hash)?
            .ok_or("newest displaced block absent")?;
        assert_eq!(newest.header.height, BlockHeight::new(2));
        assert_eq!(newest.block_hash, BlockHash::from_bytes([22; 32]));
        assert_eq!(
            newest.transaction_ids,
            vec![TransactionId::from_bytes([9; 32])]
        );
        assert_keeps_both_coinbase_payout_kinds(newest, &page.blocks[0].coinbase_outputs);
        assert_eq!(newest.raw_block_bytes, Some(vec![6, 7, 8, 1, 2, 3, 4, 5]));
        assert_eq!(
            newest
                .final_note_commitment_roots
                .ok_or("final roots absent")?
                .sapling,
            Some(FinalNoteCommitmentRoot::from_bytes([31; 32]))
        );

        let cursor = page.next_cursor.ok_or("lookahead page cursor absent")?;
        let older = store
            .displaced_block_summary_page(Some(&cursor), NonZeroU32::new(1).ok_or("zero limit")?)?;
        assert_eq!(older.blocks.len(), 1);
        assert_eq!(older.blocks[0].header.height, BlockHeight::new(1));
        assert!(!older.has_more);
        assert!(older.next_cursor.is_none());

        assert_eq!(
            store
                .displaced_block_by_hash(BlockHash::from_bytes([11; 32]))?
                .ok_or("hash detail absent")?
                .header
                .height,
            BlockHeight::new(1)
        );
        assert!(
            store
                .displaced_block_summary_page(
                    None,
                    NonZeroU32::new(4_097).ok_or("zero oversized limit")?
                )
                .is_err()
        );
        Ok(())
    }

    fn assert_keeps_both_coinbase_payout_kinds(
        block: &zinder_core::DisplacedBlock,
        summary_coinbase_outputs: &[zinder_core::TransparentOutputFact],
    ) {
        assert_eq!(
            block.coinbase_outputs,
            [
                zinder_core::TransparentOutputFact::script(0, 42, [0x51]),
                zinder_core::TransparentOutputFact::post_quantum(1, 77, 1, 1, [0x5a; 32]),
            ]
        );
        assert_eq!(summary_coinbase_outputs, block.coinbase_outputs);
    }

    #[test]
    #[expect(
        clippy::too_many_lines,
        reason = "the corruption matrix keeps independent fail-closed archive mutations together"
    )]
    fn displaced_archive_public_reads_fail_closed_on_pointer_and_raw_corruption()
    -> Result<(), Box<dyn std::error::Error>> {
        let temporary = TempDir::new()?;
        let store_path = temporary.path().join("canonical");
        let store = published_store_with_displaced_archive(&store_path)?;
        let archive_family = store
            .bounded_open
            .db
            .cf_handle(DISPLACED_BLOCK_FACTS_COLUMN_FAMILY)
            .ok_or("archive family absent")?;
        let (pointer_key, original_pointer) =
            encode_test_hash_pointer_rows(2, BlockHeight::new(1), BlockHash::from_bytes([11; 32]));
        let (_, wrong_pointer) =
            encode_test_hash_pointer_rows(2, BlockHeight::new(2), BlockHash::from_bytes([11; 32]));
        store
            .bounded_open
            .db
            .put_cf(&archive_family, &pointer_key, wrong_pointer)?;
        let pointer_error = store
            .displaced_block_by_hash(BlockHash::from_bytes([11; 32]))
            .err()
            .ok_or("mislinked hash pointer must fail")?;
        assert!(pointer_error.to_string().contains("pointer"));
        store
            .bounded_open
            .db
            .put_cf(&archive_family, &pointer_key, original_pointer)?;

        let event_range =
            zinder_core::BlockHeightRange::inclusive(BlockHeight::new(1), BlockHeight::new(2));
        let (context_key, original_context) = encode_test_event_context(
            2,
            event_range,
            ChainEpochId::new(2),
            UnixTimestampMillis::new(1_750_000_000_002),
            2,
        );
        store
            .bounded_open
            .db
            .delete_cf(&archive_family, &context_key)?;
        let context_error = store
            .displaced_block_archive_coverage()
            .err()
            .ok_or("missing event context must fail")?;
        assert!(context_error.to_string().contains("context row is absent"));
        store
            .bounded_open
            .db
            .put_cf(&archive_family, &context_key, &original_context)?;

        let (_, swapped_context) = encode_test_event_context(
            3,
            event_range,
            ChainEpochId::new(3),
            UnixTimestampMillis::new(1_750_000_000_002),
            2,
        );
        store
            .bounded_open
            .db
            .put_cf(&archive_family, &context_key, swapped_context)?;
        let swapped_error = store
            .displaced_block_archive_coverage()
            .err()
            .ok_or("context moved under a different sequence must fail")?;
        assert!(swapped_error.to_string().contains("matching nonzero"));
        store
            .bounded_open
            .db
            .put_cf(&archive_family, &context_key, &original_context)?;

        let coverage = DisplacedBlockArchiveCoverage {
            activation_event_sequence: 2,
            activation_epoch: ChainEpochId::new(2),
            activated_at: UnixTimestampMillis::new(1_750_000_000_002),
        };
        let original_state = encode_test_archive_state(coverage, 2);
        store.bounded_open.db.put_cf(
            &archive_family,
            [0x00],
            encode_test_archive_state(coverage, 1),
        )?;
        let state_error = store
            .displaced_block_count()
            .err()
            .ok_or("state count below activation rows must fail")?;
        assert!(state_error.to_string().contains("smaller"));
        store
            .bounded_open
            .db
            .put_cf(&archive_family, [0x00], original_state)?;

        let (raw_mismatch_replay, _) = displaced_archive_block_two()?;
        let roots = displaced_archive_roots();
        let second_key =
            encode_test_order_key(2, BlockHeight::new(2), BlockHash::from_bytes([22; 32]));
        store.bounded_open.db.put_cf(
            &archive_family,
            &second_key,
            encode_test_archive_record(
                raw_mismatch_replay,
                ChainEpochId::new(2),
                UnixTimestampMillis::new(1_750_000_000_002),
                Some(vec![0]),
                Some(roots),
            )?,
        )?;
        let raw_error = store
            .displaced_block_by_hash(BlockHash::from_bytes([22; 32]))
            .err()
            .ok_or("raw digest mismatch must fail")?;
        assert!(raw_error.to_string().contains("raw block bytes"));
        let (second_replay, second_raw_block_bytes) = displaced_archive_block_two()?;
        store.bounded_open.db.put_cf(
            &archive_family,
            second_key,
            encode_test_archive_record(
                second_replay,
                ChainEpochId::new(2),
                UnixTimestampMillis::new(1_750_000_000_002),
                Some(second_raw_block_bytes),
                Some(roots),
            )?,
        )?;

        overwrite_second_archive_replay(
            &store,
            replay(BlockHeight::new(2), [22; 32], [11; 32])?.into_bytes(),
        )?;
        let zero_coinbase_error = store
            .displaced_block_by_hash(BlockHash::from_bytes([22; 32]))
            .err()
            .ok_or("archive replay without coinbase must fail")?;
        assert!(
            zero_coinbase_error
                .to_string()
                .contains("no first coinbase")
        );

        overwrite_second_archive_replay(&store, displaced_archive_late_coinbase_replay()?)?;
        let late_coinbase_error = store
            .displaced_block_by_hash(BlockHash::from_bytes([22; 32]))
            .err()
            .ok_or("archive replay with a late coinbase must fail")?;
        assert!(late_coinbase_error.to_string().contains("tx[0]"));
        Ok(())
    }

    #[test]
    fn ready_store_reads_history_predecessor_without_a_retained_header()
    -> Result<(), Box<dyn std::error::Error>> {
        let temporary = TempDir::new()?;
        let store_path = temporary.path().join("canonical");
        let validated =
            complete_loaded_builder(&store_path)?.prepare_cold_certified_publication()?;
        let publication = validated.prepare_baseline(crate::CanonicalBaselinePublication::new(
            BlockId::new(BlockHeight::new(1), BlockHash::from_bytes([1; 32])),
            zinder_core::UnixTimestampMillis::new(1_750_000_000_000),
        ))?;
        let store = validated.publish_baseline(publication)?;
        let predecessor = store.build_plan().history_predecessor();

        assert_eq!(store.block_header_at(predecessor.block_id.height)?, None);
        assert_eq!(
            store.tree_state_checkpoint_at_or_before(BlockHeight::new(1))?,
            Some(crate::ServedTreeState::from(predecessor))
        );
        Ok(())
    }

    #[test]
    fn ready_store_atomically_appends_one_live_canonical_epoch_and_reopens()
    -> Result<(), Box<dyn std::error::Error>> {
        let temporary = TempDir::new()?;
        let store_path = temporary.path().join("canonical");
        let validated =
            complete_loaded_builder(&store_path)?.prepare_cold_certified_publication()?;
        let publication = validated.prepare_baseline(crate::CanonicalBaselinePublication::new(
            BlockId::new(BlockHeight::new(1), BlockHash::from_bytes([1; 32])),
            zinder_core::UnixTimestampMillis::new(1_750_000_000_000),
        ))?;
        let mut store = validated.publish_baseline(publication)?;
        let mut live_block = canonical_build_block(BlockHeight::new(3), [3; 32], [2; 32])?;
        add_tree_state_checkpoint(&mut live_block)?;
        let expected_fence = store.event_fence();
        let activations =
            crate::canonical_store::test_network_upgrade_activations(Network::ZcashTestnet)?;

        let (next_store, outcome) = store.commit_live_append(
            crate::CanonicalLiveAppend::new(
                expected_fence,
                live_block,
                Vec::new(),
                BlockId::new(BlockHeight::new(1), BlockHash::from_bytes([1; 32])),
                zinder_core::UnixTimestampMillis::new(1_750_000_001_000),
            ),
            &activations,
        )?;
        store = next_store;

        assert_eq!(outcome.chain_epoch_id(), zinder_core::ChainEpochId::new(2));
        assert_eq!(outcome.chain_event_sequence(), 2);
        assert_eq!(outcome.visible_tip().height, BlockHeight::new(3));
        assert_eq!(outcome.sequence_digest().block_count(), 3);
        assert_ne!(
            outcome.sequence_digest().as_bytes(),
            expected_fence.sequence_digest().as_bytes()
        );
        drop(store);

        let reopened = RocksDbCanonicalStore::open_ready(
            &store_path,
            &activations,
            RawBlobRetention::None,
            CanonicalReorgPolicy::new(100)?,
            RocksDbResourceBudget::for_local_tests(),
        )?;
        assert_eq!(
            reopened.ready_evidence().visible_epoch,
            outcome.chain_epoch_id()
        );
        assert_eq!(canonical_replay_count(&reopened)?, 3);
        let expected_fence = reopened.event_fence();
        let mut block_four = canonical_build_block(BlockHeight::new(4), [4; 32], [3; 32])?;
        add_tree_state_checkpoint(&mut block_four)?;
        let (store, second_outcome) = reopened.commit_live_append(
            crate::CanonicalLiveAppend::new(
                expected_fence,
                block_four,
                Vec::new(),
                BlockId::new(BlockHeight::new(1), BlockHash::from_bytes([1; 32])),
                zinder_core::UnixTimestampMillis::new(1_750_000_002_000),
            ),
            &activations,
        )?;
        assert_eq!(second_outcome.chain_epoch_id(), ChainEpochId::new(3));
        assert_eq!(second_outcome.sequence_digest().block_count(), 4);
        drop(store);
        let reopened = RocksDbCanonicalStore::open_ready(
            &store_path,
            &activations,
            RawBlobRetention::None,
            CanonicalReorgPolicy::new(100)?,
            RocksDbResourceBudget::for_local_tests(),
        )?;
        assert_eq!(canonical_replay_count(&reopened)?, 4);
        Ok(())
    }

    #[test]
    #[allow(
        clippy::too_many_lines,
        reason = "one durable store lifecycle verifies schedule admission across append, checkpoint, and secondary convergence"
    )]
    fn activation_schedule_admission_is_future_only_journaled_and_survives_append()
    -> Result<(), Box<dyn std::error::Error>> {
        let temporary = TempDir::new()?;
        let store_path = temporary.path().join("canonical");
        let validated =
            complete_loaded_builder_with_reorg_window(&store_path, 100, BlockHeight::new(10))?
                .prepare_cold_certified_publication()?;
        let publication = validated.prepare_baseline(crate::CanonicalBaselinePublication::new(
            BlockId::new(BlockHeight::new(1), BlockHash::from_bytes([1; 32])),
            UnixTimestampMillis::new(1_750_000_000_000),
        ))?;
        let mut store = validated.publish_baseline(publication)?;
        let baseline =
            crate::canonical_store::test_network_upgrade_activations(Network::ZcashTestnet)?;
        let mut unprovable_entries = baseline.activations().to_vec();
        unprovable_entries[0].name = "Changed historical upgrade".to_owned();
        let unprovable = NetworkUpgradeActivations::new(Network::ZcashTestnet, unprovable_entries)?;
        let error = store
            .admit_network_upgrade_schedule(&unprovable)
            .err()
            .ok_or("historical schedule change must be rejected")?;
        assert!(error.to_string().contains("at or below canonical tip"));
        assert_eq!(
            store
                .network_upgrade_schedule()
                .map(crate::CanonicalActivationSchedule::revision),
            Some(1)
        );

        let mut extended_entries = baseline.activations().to_vec();
        extended_entries.push(NetworkUpgradeActivation {
            branch_id: ConsensusBranchId::new(99),
            activation_height: BlockHeight::new(11),
            name: "Future".to_owned(),
        });
        extended_entries.push(NetworkUpgradeActivation {
            branch_id: ConsensusBranchId::new(100),
            activation_height: BlockHeight::new(12),
            name: "Future after append".to_owned(),
        });
        let extended = NetworkUpgradeActivations::new(Network::ZcashTestnet, extended_entries)?;

        store.admit_network_upgrade_schedule(&extended)?;
        assert_eq!(
            store
                .network_upgrade_schedule()
                .map(crate::CanonicalActivationSchedule::revision),
            Some(2)
        );
        let mut secondary = RocksDbCanonicalSecondary::open_ready(
            &store_path,
            temporary.path().join("canonical-secondary"),
            &baseline,
            crate::CanonicalStoreRequirements::for_blob_retention(RawBlobRetention::None),
            CanonicalReorgPolicy::new(100)?,
            RocksDbResourceBudget::for_local_tests(),
        )?;
        assert_eq!(
            secondary
                .network_upgrade_schedule()
                .map(crate::CanonicalActivationSchedule::revision),
            Some(2)
        );
        assert_eq!(secondary.network_upgrade_activations(), Some(&extended));
        let expected_fence = store.event_fence();
        let mut block = canonical_build_block(BlockHeight::new(11), [11; 32], [10; 32])?;
        add_tree_state_checkpoint(&mut block)?;
        let (store, _) = store.commit_live_append(
            crate::CanonicalLiveAppend::new(
                expected_fence,
                block,
                Vec::new(),
                BlockId::new(BlockHeight::new(1), BlockHash::from_bytes([1; 32])),
                UnixTimestampMillis::new(1_750_000_001_000),
            ),
            &extended,
        )?;
        drop(store);

        let mut store = RocksDbCanonicalStore::open_ready(
            &store_path,
            &extended,
            RawBlobRetention::None,
            CanonicalReorgPolicy::new(100)?,
            RocksDbResourceBudget::for_local_tests(),
        )?;
        assert_eq!(
            store
                .network_upgrade_schedule()
                .map(crate::CanonicalActivationSchedule::revision),
            Some(2)
        );
        assert_eq!(store.network_upgrade_activations(), Some(&extended));
        let mut changed_at_new_tip = extended.activations().to_vec();
        let boundary_activation = changed_at_new_tip
            .iter_mut()
            .find(|activation| activation.branch_id == ConsensusBranchId::new(99))
            .ok_or("height-eleven activation must remain in the schedule")?;
        boundary_activation.name = "Changed after reaching activation height".to_owned();
        let changed_at_new_tip =
            NetworkUpgradeActivations::new(Network::ZcashTestnet, changed_at_new_tip)?;
        let error = store
            .admit_network_upgrade_schedule(&changed_at_new_tip)
            .err()
            .ok_or("a schedule change at the locked tip must be refused")?;
        assert!(error.to_string().contains("at or below canonical tip"));
        let checkpoint_path = temporary.path().join("canonical-checkpoint");
        let checkpoint_admission = store.create_owner_checkpoint_physical(&checkpoint_path)?;
        let checkpoint_evidence = RocksDbCanonicalStore::cold_admit_owner_checkpoint(
            &checkpoint_path,
            &checkpoint_admission,
            RocksDbResourceBudget::for_local_tests(),
        )?;
        let checkpoint_schedule = checkpoint_evidence
            .activation_schedule
            .as_ref()
            .ok_or("cold checkpoint must expose its admitted schedule")?;
        assert_eq!(checkpoint_schedule.revision(), 2);
        assert_eq!(checkpoint_schedule.activations(), &extended);

        let mut revised_entries = extended.activations().to_vec();
        let revised_future = revised_entries
            .iter_mut()
            .find(|activation| activation.branch_id == ConsensusBranchId::new(100))
            .ok_or("extended schedule should have a future activation")?;
        revised_future.activation_height = BlockHeight::new(13);
        revised_future.name = "Future revised".to_owned();
        let revised = NetworkUpgradeActivations::new(Network::ZcashTestnet, revised_entries)?;
        store.admit_network_upgrade_schedule(&revised)?;
        assert_eq!(
            store
                .network_upgrade_schedule()
                .map(crate::CanonicalActivationSchedule::revision),
            Some(3)
        );
        secondary.try_catch_up()?;
        assert_eq!(
            secondary
                .network_upgrade_schedule()
                .map(crate::CanonicalActivationSchedule::revision),
            Some(3)
        );
        assert_eq!(secondary.network_upgrade_activations(), Some(&revised));
        let old_checkpoint_evidence = RocksDbCanonicalStore::cold_admit_owner_checkpoint(
            &checkpoint_path,
            &checkpoint_admission,
            RocksDbResourceBudget::for_local_tests(),
        )?;
        assert_eq!(
            old_checkpoint_evidence
                .activation_schedule
                .as_ref()
                .map(crate::CanonicalActivationSchedule::revision),
            Some(2)
        );

        let mut historical_entries = revised.activations().to_vec();
        historical_entries[0].name = "Changed history".to_owned();
        let historical_edit =
            NetworkUpgradeActivations::new(Network::ZcashTestnet, historical_entries)?;
        let error = store
            .admit_network_upgrade_schedule(&historical_edit)
            .err()
            .ok_or("historical activation edit must be rejected")?;
        assert!(error.to_string().contains("at or below canonical tip"));
        drop(store);

        let reopened = RocksDbCanonicalStore::open_ready(
            &store_path,
            &revised,
            RawBlobRetention::None,
            CanonicalReorgPolicy::new(100)?,
            RocksDbResourceBudget::for_local_tests(),
        )?;
        assert_eq!(
            reopened
                .network_upgrade_schedule()
                .map(crate::CanonicalActivationSchedule::revision),
            Some(3)
        );
        assert_eq!(reopened.network_upgrade_activations(), Some(&revised));
        Ok(())
    }

    #[cfg(unix)]
    #[test]
    fn activation_schedule_crash_recovers_before_or_after_atomic_record_and_control_write()
    -> Result<(), Box<dyn std::error::Error>> {
        let temporary = TempDir::new()?;
        let store_path = temporary.path().join("canonical");
        let baseline =
            crate::canonical_store::test_network_upgrade_activations(Network::ZcashTestnet)?;
        let mut extended_entries = baseline.activations().to_vec();
        extended_entries.push(NetworkUpgradeActivation {
            branch_id: ConsensusBranchId::new(99),
            activation_height: BlockHeight::new(11),
            name: "Future".to_owned(),
        });
        let extended = NetworkUpgradeActivations::new(Network::ZcashTestnet, extended_entries)?;
        drop(published_loaded_store(&store_path, BlockHeight::new(2))?);

        process_crash::run_crash_child(
            ACTIVATION_SCHEDULE_CRASH_CHILD,
            &store_path,
            "canonical.control_revision.before_atomic_write",
        )?;
        let before = RocksDbCanonicalStore::open_ready(
            &store_path,
            &baseline,
            RawBlobRetention::None,
            CanonicalReorgPolicy::new(100)?,
            RocksDbResourceBudget::for_local_tests(),
        )?;
        assert_eq!(
            before
                .network_upgrade_schedule()
                .map(crate::CanonicalActivationSchedule::revision),
            Some(1)
        );
        drop(before);

        process_crash::run_crash_child(
            ACTIVATION_SCHEDULE_CRASH_CHILD,
            &store_path,
            "canonical.control_revision.after_atomic_write",
        )?;
        let after = RocksDbCanonicalStore::open_ready(
            &store_path,
            &baseline,
            RawBlobRetention::None,
            CanonicalReorgPolicy::new(100)?,
            RocksDbResourceBudget::for_local_tests(),
        )?;
        assert_eq!(
            after
                .network_upgrade_schedule()
                .map(crate::CanonicalActivationSchedule::revision),
            Some(2)
        );
        assert_eq!(after.network_upgrade_activations(), Some(&extended));
        Ok(())
    }

    #[test]
    fn settled_sequence_checkpoint_advances_with_window_two_and_resumes_after_reopen()
    -> Result<(), Box<dyn std::error::Error>> {
        let temporary = TempDir::new()?;
        let store_path = temporary.path().join("canonical");
        let validated =
            complete_loaded_builder_with_reorg_window(&store_path, 2, BlockHeight::new(2))?
                .prepare_cold_certified_publication()?;
        let publication = validated.prepare_baseline(crate::CanonicalBaselinePublication::new(
            BlockId::new(BlockHeight::new(1), BlockHash::from_bytes([1; 32])),
            zinder_core::UnixTimestampMillis::new(1_750_000_000_000),
        ))?;
        let mut store = validated.publish_baseline(publication)?;
        let activations =
            crate::canonical_store::test_network_upgrade_activations(Network::ZcashTestnet)?;

        for (height, settled_height) in [(3_u32, 1_u32), (4, 2), (5, 3)] {
            let height_byte = u8::try_from(height)?;
            let parent_byte = u8::try_from(height.saturating_sub(1))?;
            let mut block = canonical_build_block(
                BlockHeight::new(height),
                [height_byte; 32],
                [parent_byte; 32],
            )?;
            add_tree_state_checkpoint(&mut block)?;
            let expected_fence = store.event_fence();
            let (next, _) = store.commit_live_append(
                crate::CanonicalLiveAppend::new(
                    expected_fence,
                    block,
                    Vec::new(),
                    BlockId::new(
                        BlockHeight::new(settled_height),
                        BlockHash::from_bytes([u8::try_from(settled_height)?; 32]),
                    ),
                    zinder_core::UnixTimestampMillis::new(1_750_000_000_000 + u64::from(height)),
                ),
                &activations,
            )?;
            store = next;
        }
        assert_eq!(
            store.sequence_checkpoint().through(),
            BlockId::new(BlockHeight::new(3), BlockHash::from_bytes([3; 32]))
        );
        assert_eq!(store.sequence_checkpoint().retained_block_count(), 3);
        drop(store);
        assert_reopened_window_two_checkpoint(&store_path, &activations)?;
        Ok(())
    }

    #[test]
    fn live_append_rejects_a_hash_change_at_the_unchanged_settled_height()
    -> Result<(), Box<dyn std::error::Error>> {
        let temporary = TempDir::new()?;
        let store_path = temporary.path().join("canonical");
        let validated =
            complete_loaded_builder_with_reorg_window(&store_path, 2, BlockHeight::new(2))?
                .prepare_cold_certified_publication()?;
        let publication = validated.prepare_baseline(crate::CanonicalBaselinePublication::new(
            BlockId::new(BlockHeight::new(1), BlockHash::from_bytes([1; 32])),
            zinder_core::UnixTimestampMillis::new(1_750_000_000_000),
        ))?;
        let store = validated.publish_baseline(publication)?;
        let expected_fence = store.event_fence();
        let mut block = canonical_build_block(BlockHeight::new(3), [3; 32], [2; 32])?;
        add_tree_state_checkpoint(&mut block)?;
        let activations =
            crate::canonical_store::test_network_upgrade_activations(Network::ZcashTestnet)?;

        let error = store
            .commit_live_append(
                crate::CanonicalLiveAppend::new(
                    expected_fence,
                    block,
                    Vec::new(),
                    BlockId::new(BlockHeight::new(1), BlockHash::from_bytes([9; 32])),
                    zinder_core::UnixTimestampMillis::new(1_750_000_000_003),
                ),
                &activations,
            )
            .err()
            .ok_or("unchanged settled height with a different hash must fail")?;
        assert!(error.to_string().contains("retain its canonical hash"));

        let reopened = RocksDbCanonicalStore::open_ready(
            &store_path,
            &activations,
            RawBlobRetention::None,
            CanonicalReorgPolicy::new(2)?,
            RocksDbResourceBudget::for_local_tests(),
        )?;
        assert_eq!(reopened.event_fence(), expected_fence);
        Ok(())
    }

    #[test]
    fn baseline_rejects_settlement_beyond_the_reorg_window_without_rebuilding()
    -> Result<(), Box<dyn std::error::Error>> {
        let temporary = TempDir::new()?;
        let store_path = temporary.path().join("canonical");
        let validated =
            complete_loaded_builder_with_reorg_window(&store_path, 1, BlockHeight::new(3))?
                .prepare_cold_certified_publication()?;

        let error = validated
            .prepare_baseline(crate::CanonicalBaselinePublication::new(
                BlockId::new(BlockHeight::new(1), BlockHash::from_bytes([1; 32])),
                zinder_core::UnixTimestampMillis::new(1_750_000_000_000),
            ))
            .err()
            .ok_or("baseline settlement beyond the reorg window must fail")?;

        assert!(error.to_string().contains("reorg window is 1"));
        Ok(())
    }

    #[test]
    fn checkpointed_history_sequence_checkpoint_counts_only_retained_rows()
    -> Result<(), Box<dyn std::error::Error>> {
        let temporary = TempDir::new()?;
        let store_path = temporary.path().join("canonical");
        let predecessor = BlockId::new(BlockHeight::new(99), BlockHash::from_bytes([9; 32]));
        let mut builder = create_building_store(
            &store_path,
            CanonicalHistoryBounds::checkpointed(predecessor)?,
        )?;
        let mut block = canonical_build_block(BlockHeight::new(100), [10; 32], [9; 32])?;
        add_tree_state_checkpoint(&mut block)?;
        let expected_replay_bytes = u64::try_from(block.replay_envelope.as_bytes().len())?;
        builder.bulk_load_blocks(&testnet_activations()?, [Ok::<_, std::io::Error>(block)])?;
        builder.load_subtree_roots(std::iter::empty())?;
        let activations =
            crate::canonical_store::test_network_upgrade_activations(Network::ZcashTestnet)?;
        builder.confirm_source_tip_checkpoint(&zinder_core::CommitmentTreeCheckpoint::new(
            BlockId::new(BlockHeight::new(100), BlockHash::from_bytes([10; 32])),
            100,
            crate::canonical_store::test_checkpoint_frontiers(&activations, BlockHeight::new(100))?,
        ))?;
        let validated = builder.prepare_cold_certified_publication()?;
        let publication = validated.prepare_baseline(crate::CanonicalBaselinePublication::new(
            BlockId::new(BlockHeight::new(100), BlockHash::from_bytes([10; 32])),
            zinder_core::UnixTimestampMillis::new(1_750_000_000_000),
        ))?;
        let store = validated.publish_baseline(publication)?;

        assert_eq!(store.sequence_checkpoint().retained_block_count(), 1);
        assert_eq!(
            store.sequence_checkpoint().logical_replay_bytes(),
            expected_replay_bytes
        );
        Ok(())
    }

    #[test]
    fn ready_open_bounded_proof_rejects_every_checkpoint_field_corruption()
    -> Result<(), Box<dyn std::error::Error>> {
        let temporary = TempDir::new()?;
        let activations =
            crate::canonical_store::test_network_upgrade_activations(Network::ZcashTestnet)?;
        for corruption in 0_u8..4 {
            let store_path = temporary.path().join(format!("canonical-{corruption}"));
            let validated =
                complete_loaded_builder_with_reorg_window(&store_path, 2, BlockHeight::new(2))?
                    .prepare_cold_certified_publication()?;
            let publication =
                validated.prepare_baseline(crate::CanonicalBaselinePublication::new(
                    BlockId::new(BlockHeight::new(1), BlockHash::from_bytes([1; 32])),
                    zinder_core::UnixTimestampMillis::new(1_750_000_000_000),
                ))?;
            drop(validated.publish_baseline(publication)?);

            rewrite_corrupted_sequence_checkpoint(&store_path, corruption)?;

            assert!(
                RocksDbCanonicalStore::open_ready(
                    &store_path,
                    &activations,
                    RawBlobRetention::None,
                    CanonicalReorgPolicy::new(2)?,
                    RocksDbResourceBudget::for_local_tests(),
                )
                .is_err(),
                "checkpoint corruption {corruption} must fail admission"
            );
        }
        Ok(())
    }

    #[test]
    fn ready_store_append_anchor_survives_reopen() -> Result<(), Box<dyn std::error::Error>> {
        let temporary = TempDir::new()?;
        let store_path = temporary.path().join("canonical");
        let validated =
            complete_loaded_builder(&store_path)?.prepare_cold_certified_publication()?;
        let publication = validated.prepare_baseline(crate::CanonicalBaselinePublication::new(
            BlockId::new(BlockHeight::new(1), BlockHash::from_bytes([1; 32])),
            zinder_core::UnixTimestampMillis::new(1_750_000_000_000),
        ))?;
        let store = validated.publish_baseline(publication)?;
        let expected_anchor = store.append_anchor()?;
        assert_eq!(expected_anchor.event_fence(), store.event_fence());
        assert_eq!(
            expected_anchor.tip_checkpoint().block_id,
            store.event_fence().visible_tip()
        );
        drop(store);

        let activations =
            crate::canonical_store::test_network_upgrade_activations(Network::ZcashTestnet)?;
        let reopened = RocksDbCanonicalStore::open_ready(
            &store_path,
            &activations,
            RawBlobRetention::None,
            CanonicalReorgPolicy::new(100)?,
            RocksDbResourceBudget::for_local_tests(),
        )?;
        assert_eq!(reopened.append_anchor()?, expected_anchor);
        Ok(())
    }

    #[test]
    fn ready_store_rejects_incomplete_live_wallet_artifacts_without_advancing()
    -> Result<(), Box<dyn std::error::Error>> {
        let temporary = TempDir::new()?;
        let store_path = temporary.path().join("canonical");
        let store = published_loaded_store(&store_path, BlockHeight::new(2))?;
        let expected_fence = store.event_fence();
        let activations =
            crate::canonical_store::test_network_upgrade_activations(Network::ZcashTestnet)?;
        let error = store
            .commit_live_append(
                crate::CanonicalLiveAppend::new(
                    expected_fence,
                    canonical_build_block(BlockHeight::new(3), [3; 32], [2; 32])?,
                    Vec::new(),
                    BlockId::new(BlockHeight::new(1), BlockHash::from_bytes([1; 32])),
                    zinder_core::UnixTimestampMillis::new(1_750_000_001_000),
                ),
                &activations,
            )
            .err()
            .ok_or("a live tip without its tree state must be rejected")?;
        assert!(matches!(
            error,
            CanonicalStoreError::BlockLoadSequenceInvalid { .. }
        ));

        let store = RocksDbCanonicalStore::open_ready(
            &store_path,
            &crate::canonical_store::test_network_upgrade_activations(Network::ZcashTestnet)?,
            RawBlobRetention::None,
            CanonicalReorgPolicy::new(100)?,
            RocksDbResourceBudget::for_local_tests(),
        )?;
        let mut block_three = canonical_build_block(BlockHeight::new(3), [3; 32], [2; 32])?;
        add_tree_state_checkpoint(&mut block_three)?;
        let expected_fence = store.event_fence();
        let unexpected_root = CanonicalBuildSubtreeRoot {
            protocol: zinder_core::ShieldedProtocol::Sapling,
            subtree_index: zinder_core::SubtreeRootIndex::new(0),
            root_hash: zinder_core::SubtreeRootHash::from_bytes([7; 32]),
            completing_block_height: BlockHeight::new(3),
        };
        let error = store
            .commit_live_append(
                crate::CanonicalLiveAppend::new(
                    expected_fence,
                    block_three,
                    vec![unexpected_root],
                    BlockId::new(BlockHeight::new(1), BlockHash::from_bytes([1; 32])),
                    zinder_core::UnixTimestampMillis::new(1_750_000_001_000),
                ),
                &activations,
            )
            .err()
            .ok_or("an unexpected live subtree root must be rejected")?;
        assert!(matches!(
            error,
            CanonicalStoreError::LiveCommitRefused { .. }
        ));

        let reopened = RocksDbCanonicalStore::open_ready(
            &store_path,
            &crate::canonical_store::test_network_upgrade_activations(Network::ZcashTestnet)?,
            RawBlobRetention::None,
            CanonicalReorgPolicy::new(100)?,
            RocksDbResourceBudget::for_local_tests(),
        )?;
        assert_eq!(
            reopened.ready_evidence().visible_epoch,
            ChainEpochId::new(1)
        );
        assert_eq!(
            reopened
                .scan_canonical_replay()?
                .collect::<Result<Vec<_>, _>>()?
                .len(),
            2
        );
        Ok(())
    }

    #[test]
    fn ready_store_rejects_disconnected_live_append_without_advancing()
    -> Result<(), Box<dyn std::error::Error>> {
        let temporary = TempDir::new()?;
        let store_path = temporary.path().join("canonical");
        let validated =
            complete_loaded_builder(&store_path)?.prepare_cold_certified_publication()?;
        let publication = validated.prepare_baseline(crate::CanonicalBaselinePublication::new(
            BlockId::new(BlockHeight::new(1), BlockHash::from_bytes([1; 32])),
            zinder_core::UnixTimestampMillis::new(1_750_000_000_000),
        ))?;
        let store = validated.publish_baseline(publication)?;
        let expected_fence = store.event_fence();
        let activations =
            crate::canonical_store::test_network_upgrade_activations(Network::ZcashTestnet)?;

        let mut disconnected_block = canonical_build_block(BlockHeight::new(3), [3; 32], [9; 32])?;
        add_tree_state_checkpoint(&mut disconnected_block)?;
        let error = store
            .commit_live_append(
                crate::CanonicalLiveAppend::new(
                    expected_fence,
                    disconnected_block,
                    Vec::new(),
                    BlockId::new(BlockHeight::new(1), BlockHash::from_bytes([1; 32])),
                    zinder_core::UnixTimestampMillis::new(1_750_000_001_000),
                ),
                &activations,
            )
            .err()
            .ok_or("a disconnected live block must be rejected")?;

        assert!(matches!(
            error,
            CanonicalStoreError::LiveCommitRefused { .. }
        ));
        let reopened = RocksDbCanonicalStore::open_ready(
            &store_path,
            &crate::canonical_store::test_network_upgrade_activations(Network::ZcashTestnet)?,
            RawBlobRetention::None,
            CanonicalReorgPolicy::new(100)?,
            RocksDbResourceBudget::for_local_tests(),
        )?;
        assert_eq!(
            reopened.ready_evidence().visible_epoch,
            ChainEpochId::new(1)
        );
        assert_eq!(
            reopened
                .scan_canonical_replay()?
                .collect::<Result<Vec<_>, _>>()?
                .len(),
            2
        );
        Ok(())
    }

    #[test]
    fn ready_store_rejects_stale_live_fence_without_advancing()
    -> Result<(), Box<dyn std::error::Error>> {
        let temporary = TempDir::new()?;
        let store_path = temporary.path().join("canonical");
        let validated =
            complete_loaded_builder(&store_path)?.prepare_cold_certified_publication()?;
        let publication = validated.prepare_baseline(crate::CanonicalBaselinePublication::new(
            BlockId::new(BlockHeight::new(1), BlockHash::from_bytes([1; 32])),
            zinder_core::UnixTimestampMillis::new(1_750_000_000_000),
        ))?;
        let mut store = validated.publish_baseline(publication)?;
        let stale_fence = store.event_fence();
        let mut block_three = canonical_build_block(BlockHeight::new(3), [3; 32], [2; 32])?;
        add_tree_state_checkpoint(&mut block_three)?;
        let activations =
            crate::canonical_store::test_network_upgrade_activations(Network::ZcashTestnet)?;
        let (next_store, _) = store.commit_live_append(
            crate::CanonicalLiveAppend::new(
                stale_fence,
                block_three,
                Vec::new(),
                BlockId::new(BlockHeight::new(1), BlockHash::from_bytes([1; 32])),
                zinder_core::UnixTimestampMillis::new(1_750_000_001_000),
            ),
            &activations,
        )?;
        store = next_store;

        let error = store
            .commit_live_append(
                crate::CanonicalLiveAppend::new(
                    stale_fence,
                    canonical_build_block(BlockHeight::new(4), [4; 32], [3; 32])?,
                    Vec::new(),
                    BlockId::new(BlockHeight::new(1), BlockHash::from_bytes([1; 32])),
                    zinder_core::UnixTimestampMillis::new(1_750_000_002_000),
                ),
                &activations,
            )
            .err()
            .ok_or("a stale canonical event fence must be rejected")?;

        assert!(matches!(
            error,
            CanonicalStoreError::LiveCommitRefused { .. }
        ));
        let reopened = RocksDbCanonicalStore::open_ready(
            &store_path,
            &crate::canonical_store::test_network_upgrade_activations(Network::ZcashTestnet)?,
            RawBlobRetention::None,
            CanonicalReorgPolicy::new(100)?,
            RocksDbResourceBudget::for_local_tests(),
        )?;
        assert_eq!(
            reopened
                .scan_canonical_replay()?
                .collect::<Result<Vec<_>, _>>()?
                .len(),
            3
        );
        Ok(())
    }

    #[test]
    fn ready_store_rejects_live_checkpoint_not_derived_from_the_persisted_frontier()
    -> Result<(), Box<dyn std::error::Error>> {
        let temporary = TempDir::new()?;
        let store_path = temporary.path().join("canonical");
        let validated =
            complete_loaded_builder(&store_path)?.prepare_cold_certified_publication()?;
        let publication = validated.prepare_baseline(crate::CanonicalBaselinePublication::new(
            BlockId::new(BlockHeight::new(1), BlockHash::from_bytes([1; 32])),
            zinder_core::UnixTimestampMillis::new(1_750_000_000_000),
        ))?;
        let store = validated.publish_baseline(publication)?;
        let activations =
            crate::canonical_store::test_network_upgrade_activations(Network::ZcashTestnet)?;
        let mut block = canonical_build_block(BlockHeight::new(3), [3; 32], [2; 32])?;
        block.tree_state_checkpoint = Some(zinder_core::CommitmentTreeCheckpoint::new(
            BlockId::new(BlockHeight::new(3), BlockHash::from_bytes([3; 32])),
            3,
            zinder_core::CommitmentTreeFrontiers::default(),
        ));
        let expected_fence = store.event_fence();

        let error = store
            .commit_live_append(
                crate::CanonicalLiveAppend::new(
                    expected_fence,
                    block,
                    Vec::new(),
                    BlockId::new(BlockHeight::new(1), BlockHash::from_bytes([1; 32])),
                    zinder_core::UnixTimestampMillis::new(1_750_000_001_000),
                ),
                &activations,
            )
            .err()
            .ok_or("an invented live frontier must be rejected")?;

        assert!(matches!(
            error,
            CanonicalStoreError::LiveCommitRefused { .. }
        ));
        let reopened = RocksDbCanonicalStore::open_ready(
            &store_path,
            &activations,
            RawBlobRetention::None,
            CanonicalReorgPolicy::new(100)?,
            RocksDbResourceBudget::for_local_tests(),
        )?;
        assert_eq!(
            reopened.event_fence().chain_epoch_id(),
            ChainEpochId::new(1)
        );
        Ok(())
    }

    #[test]
    fn live_commit_crash_child_process() -> Result<(), Box<dyn std::error::Error>> {
        let Some(child) = process_crash::crash_child() else {
            return Ok(());
        };
        let store_path = child.store_path();
        let validated =
            complete_loaded_builder(store_path)?.prepare_cold_certified_publication()?;
        let publication = validated.prepare_baseline(crate::CanonicalBaselinePublication::new(
            BlockId::new(BlockHeight::new(1), BlockHash::from_bytes([1; 32])),
            zinder_core::UnixTimestampMillis::new(1_750_000_000_000),
        ))?;
        let store = validated.publish_baseline(publication)?;
        let mut block = canonical_build_block(BlockHeight::new(3), [3; 32], [2; 32])?;
        add_tree_state_checkpoint(&mut block)?;
        let activations =
            crate::canonical_store::test_network_upgrade_activations(Network::ZcashTestnet)?;
        let expected_fence = store.event_fence();
        let _ = store.commit_live_append(
            crate::CanonicalLiveAppend::new(
                expected_fence,
                block,
                Vec::new(),
                BlockId::new(BlockHeight::new(1), BlockHash::from_bytes([1; 32])),
                zinder_core::UnixTimestampMillis::new(1_750_000_001_000),
            ),
            &activations,
        )?;
        Err("live-commit failpoint did not abort the child process".into())
    }

    #[test]
    fn activation_schedule_crash_child_process() -> Result<(), Box<dyn std::error::Error>> {
        let Some(child) = process_crash::crash_child() else {
            return Ok(());
        };
        let baseline =
            crate::canonical_store::test_network_upgrade_activations(Network::ZcashTestnet)?;
        let mut entries = baseline.activations().to_vec();
        entries.push(NetworkUpgradeActivation {
            branch_id: ConsensusBranchId::new(99),
            activation_height: BlockHeight::new(11),
            name: "Future".to_owned(),
        });
        let extended = NetworkUpgradeActivations::new(Network::ZcashTestnet, entries)?;
        let _store = RocksDbCanonicalStore::open_ready_with_network_upgrade_schedule(
            child.store_path(),
            &extended,
            RawBlobRetention::None,
            CanonicalReorgPolicy::new(100)?,
            RocksDbResourceBudget::for_local_tests(),
        )?;
        Err("activation-schedule crash point did not abort the child process".into())
    }

    #[cfg(unix)]
    #[test]
    fn live_commit_crashes_reopen_at_one_complete_atomic_fence()
    -> Result<(), Box<dyn std::error::Error>> {
        let temporary = TempDir::new()?;
        let activations =
            crate::canonical_store::test_network_upgrade_activations(Network::ZcashTestnet)?;
        let before_path = temporary.path().join("before-atomic-write");
        process_crash::run_crash_child(
            LIVE_COMMIT_CRASH_CHILD,
            &before_path,
            "canonical.live_commit.before_atomic_write",
        )?;
        let before = RocksDbCanonicalStore::open_ready(
            &before_path,
            &activations,
            RawBlobRetention::None,
            CanonicalReorgPolicy::new(100)?,
            RocksDbResourceBudget::for_local_tests(),
        )?;
        assert_eq!(before.event_fence().chain_epoch_id(), ChainEpochId::new(1));
        drop(before);

        let after_path = temporary.path().join("after-atomic-write");
        process_crash::run_crash_child(
            LIVE_COMMIT_CRASH_CHILD,
            &after_path,
            "canonical.live_commit.after_atomic_write",
        )?;
        let after = RocksDbCanonicalStore::open_ready(
            &after_path,
            &activations,
            RawBlobRetention::None,
            CanonicalReorgPolicy::new(100)?,
            RocksDbResourceBudget::for_local_tests(),
        )?;
        assert_eq!(after.event_fence().chain_epoch_id(), ChainEpochId::new(2));
        assert_eq!(after.event_fence().chain_event_sequence(), 2);
        assert_eq!(
            after.event_fence().visible_tip().height,
            BlockHeight::new(3)
        );
        Ok(())
    }

    #[test]
    fn cold_validation_rejects_replay_corruption_after_bulk_load()
    -> Result<(), Box<dyn std::error::Error>> {
        let temporary = TempDir::new()?;
        let store_path = temporary.path().join("canonical");
        let store = complete_loaded_builder(&store_path)?;
        let replay_family = store
            .bounded_open
            .db
            .cf_handle(LIVE_TAIL_BLOCK_COLUMN_FAMILY)
            .ok_or("live_tail_block family should exist")?;
        store.bounded_open.db.put_cf(
            &replay_family,
            zinder_core::wire::encode_height_key_ascending(BlockHeight::new(1)),
            [0_u8],
        )?;
        drop(replay_family);

        let error = store
            .prepare_cold_certified_publication()
            .err()
            .ok_or("cold publication must reject replay corruption")?;

        assert!(matches!(
            error,
            CanonicalStoreError::SettledSegment { .. }
                | CanonicalStoreError::BlockReplayInvalid { height: 1, .. }
        ));
        let error = RocksDbCanonicalStore::open_ready(
            &store_path,
            &crate::canonical_store::test_network_upgrade_activations(Network::ZcashTestnet)?,
            RawBlobRetention::None,
            CanonicalReorgPolicy::new(100)?,
            RocksDbResourceBudget::for_local_tests(),
        )
        .err()
        .ok_or("corrupt BUILDING store must not open READY")?;
        assert!(matches!(error, CanonicalStoreError::StoreNotReady { .. }));
        Ok(())
    }
    /// No intermediate checkpoint whose root its frontier does not derive is
    /// published.
    ///
    /// A bulk load takes every checkpoint as a validated
    /// `CommitmentTreeCheckpoint`. A frontier built from stored `finalState`
    /// bytes must derive the root it is given, so bytes paired with a root
    /// they do not derive never reach the loader, and a served tree state,
    /// which carries no roots, has no conversion into one. A row that holds
    /// such a root anyway is refused by the cold-certified readback before
    /// publication.
    #[test]
    fn bulk_load_refuses_an_intermediate_checkpoint_whose_root_does_not_match()
    -> Result<(), Box<dyn std::error::Error>> {
        let stored =
            zinder_core::CommitmentTreeFrontier::empty(zinder_core::ShieldedProtocol::Sapling);
        assert_eq!(
            zinder_core::CommitmentTreeFrontier::from_canonical_final_state(
                zinder_core::ShieldedProtocol::Sapling,
                FinalNoteCommitmentRoot::from_bytes([0xff; 32]),
                stored.final_state_bytes(),
            ),
            Err(zinder_core::CommitmentTreeFrontierValidationError::RootMismatch)
        );

        let temporary = TempDir::new()?;
        let store_path = temporary.path().join("canonical");
        let builder =
            complete_loaded_builder_with_reorg_window(&store_path, 100, BlockHeight::new(150))?;
        let family = builder
            .bounded_open
            .db
            .cf_handle(crate::canonical_store::rocksdb::TREE_STATE_CHECKPOINT_COLUMN_FAMILY)
            .ok_or("tree-state checkpoint family should exist")?;
        let key = zinder_core::wire::encode_height_key_ascending(BlockHeight::new(100));
        let mut row = builder
            .bounded_open
            .db
            .get_cf(&family, key)?
            .ok_or("height 100 holds a cadence checkpoint")?;
        // The Sapling root follows the block time and the presence bitmap.
        let root_byte = row
            .get_mut(5)
            .ok_or("checkpoint row holds no Sapling root")?;
        *root_byte ^= 0xff;
        builder.bounded_open.db.put_cf(&family, key, &row)?;
        drop(family);

        let error = builder
            .prepare_cold_certified_publication()
            .err()
            .ok_or("cold publication must refuse a checkpoint whose root does not match")?;

        let CanonicalStoreError::BlockLoadSequenceInvalid { reason } = &error else {
            return Err(error.into());
        };
        assert!(
            reason.contains("height 100") && reason.contains("root does not match"),
            "{reason}"
        );
        Ok(())
    }

    /// No intermediate checkpoint holding another pool's frontier is
    /// published by the trusted-fresh path, which serves intermediate
    /// checkpoints without re-deriving their roots.
    ///
    /// Empty Sapling and Orchard frontiers encode as the same bytes, and
    /// Orchard and Ironwood frontiers share a hash function, so the loader's
    /// tree-size check cannot tell the pools apart. A frontier keeps the pool
    /// it was validated for, so a checkpoint with a frontier in another
    /// pool's position cannot be built for the loader, and the checkpoint it
    /// takes at height 100 is served there exactly as a replay seeded from
    /// it reads it.
    #[test]
    fn trusted_fresh_bulk_load_cannot_take_a_frontier_of_another_pool()
    -> Result<(), Box<dyn std::error::Error>> {
        use zinder_core::{
            CommitmentTreeFrontier, CommitmentTreeFrontiers, CommitmentTreeFrontiersError,
            ShieldedProtocol,
        };

        let pools = [
            ShieldedProtocol::Sapling,
            ShieldedProtocol::Orchard,
            ShieldedProtocol::Ironwood,
        ];
        let height = BlockHeight::new(100);
        for pool in pools {
            for frontier_protocol in pools.into_iter().filter(|protocol| *protocol != pool) {
                let frontier = |position| {
                    Some(CommitmentTreeFrontier::empty(if position == pool {
                        frontier_protocol
                    } else {
                        position
                    }))
                };
                assert_eq!(
                    CommitmentTreeFrontiers::from_validated_parts(
                        frontier(ShieldedProtocol::Sapling),
                        frontier(ShieldedProtocol::Orchard),
                        frontier(ShieldedProtocol::Ironwood),
                    ),
                    Err(CommitmentTreeFrontiersError::PoolMismatch {
                        pool,
                        frontier_protocol,
                    }),
                    "{frontier_protocol:?} frontier in the {pool:?} position at {height:?}"
                );
            }
        }

        let temporary = TempDir::new()?;
        let store_path = temporary.path().join("canonical");
        let builder =
            complete_loaded_builder_with_reorg_window(&store_path, 100, BlockHeight::new(150))?;
        let validated = builder.prepare_trusted_fresh_publication()?;
        let publication = validated.prepare_baseline(crate::CanonicalBaselinePublication::new(
            BlockId::new(BlockHeight::new(149), BlockHash::from_bytes([149; 32])),
            UnixTimestampMillis::new(1_750_000_000_000),
        ))?;
        let store = validated.publish_baseline(publication)?;
        let activations =
            crate::canonical_store::test_network_upgrade_activations(Network::ZcashTestnet)?;

        let served = store
            .tree_state_checkpoint_at_or_before(height)?
            .ok_or("height 100 holds a cadence checkpoint")?;
        let revalidated = store
            .tree_state_checkpoint_at(height, &activations)?
            .ok_or("height 100 holds a cadence checkpoint")?;
        assert_eq!(served, crate::ServedTreeState::from(&revalidated));
        assert_eq!(
            pools.map(|protocol| revalidated
                .frontiers
                .get(protocol)
                .map(CommitmentTreeFrontier::protocol)),
            pools.map(Some)
        );
        assert!(
            store
                .tree_state_checkpoint_at(BlockHeight::new(101), &activations)?
                .is_some(),
            "a replay seeded from height 100 reconstructs height 101"
        );
        Ok(())
    }

    /// A loaded checkpoint carries a frontier for exactly the pools active at
    /// its height.
    ///
    /// An omitted pool and an empty active one both have tree size zero, so
    /// the loader's tree-size check alone accepts a checkpoint that omits an
    /// active pool whose tree is still empty.
    #[test]
    fn bulk_load_refuses_a_checkpoint_whose_frontiers_differ_from_the_active_pools()
    -> Result<(), Box<dyn std::error::Error>> {
        use zinder_core::{CommitmentTreeFrontier, CommitmentTreeFrontiers, ShieldedProtocol};

        let empty = |protocol| Some(CommitmentTreeFrontier::empty(protocol));
        let cases = [
            // Every pool is active at the cadence checkpoint at height 100.
            (
                BlockHeight::new(150),
                BlockHeight::new(100),
                CommitmentTreeFrontiers::from_validated_parts(
                    empty(ShieldedProtocol::Sapling),
                    empty(ShieldedProtocol::Orchard),
                    None,
                )?,
                "block 100 tree-state checkpoint has no frontier for the Ironwood pool although it is active",
            ),
            // Ironwood activates at height 10, after the build tip at 8.
            (
                BlockHeight::new(8),
                BlockHeight::new(8),
                CommitmentTreeFrontiers::from_validated_parts(
                    empty(ShieldedProtocol::Sapling),
                    empty(ShieldedProtocol::Orchard),
                    empty(ShieldedProtocol::Ironwood),
                )?,
                "block 8 tree-state checkpoint carries a frontier for the Ironwood pool before it activates",
            ),
        ];
        for (build_tip_height, checkpoint_height, frontiers, expected) in cases {
            let temporary = TempDir::new()?;
            let mut builder =
                building_store_through(&temporary.path().join("canonical"), build_tip_height)?;
            let blocks = chain_with_checkpoints(build_tip_height, |block| {
                if block.facts.block_header.height == checkpoint_height
                    && let Some(checkpoint) = block.tree_state_checkpoint.as_mut()
                {
                    checkpoint.frontiers = frontiers.clone();
                }
            })?;

            let error = builder
                .bulk_load_blocks(&testnet_activations()?, blocks)
                .err()
                .ok_or("the loader must refuse frontiers that differ from the active pools")?;

            let CanonicalStoreBuildError::Store(CanonicalStoreError::BlockLoadSequenceInvalid {
                reason,
            }) = &error
            else {
                return Err(error.into());
            };
            assert_eq!(reason, expected);
        }
        Ok(())
    }

    #[test]
    fn bulk_load_refuses_an_activation_table_other_than_the_build_plans()
    -> Result<(), Box<dyn std::error::Error>> {
        let temporary = TempDir::new()?;
        let mut builder =
            building_store_through(&temporary.path().join("canonical"), BlockHeight::new(2))?;
        let blocks = chain_with_checkpoints(BlockHeight::new(2), |_| {})?;
        let mut later_ironwood = testnet_activations()?.activations().to_vec();
        for activation in &mut later_ironwood {
            if activation.name == "NU6.3" {
                activation.activation_height = BlockHeight::new(20);
            }
        }
        let other = NetworkUpgradeActivations::new(Network::ZcashTestnet, later_ironwood)?;

        let error = builder
            .bulk_load_blocks(&other, blocks)
            .err()
            .ok_or("the loader must refuse another activation table")?;

        assert!(
            error
                .to_string()
                .contains("activation table differs from the one the build plan was made from"),
            "{error}"
        );
        Ok(())
    }

    #[test]
    fn publication_crash_child_process() -> Result<(), Box<dyn std::error::Error>> {
        let Some(child) = process_crash::crash_child() else {
            return Ok(());
        };
        let store_path = child.store_path();
        let validated =
            complete_loaded_builder(store_path)?.prepare_cold_certified_publication()?;
        let publication = validated.prepare_baseline(crate::CanonicalBaselinePublication::new(
            BlockId::new(BlockHeight::new(1), BlockHash::from_bytes([1; 32])),
            zinder_core::UnixTimestampMillis::new(1_750_000_000_000),
        ))?;
        let _published = validated.publish_baseline(publication)?;
        Err("publication failpoint did not abort the child process".into())
    }

    #[cfg(unix)]
    #[test]
    fn publication_crashes_preserve_the_atomic_build_state()
    -> Result<(), Box<dyn std::error::Error>> {
        let temporary = TempDir::new()?;
        for crash_point in [
            "after_flush",
            "after_builder_drop",
            "after_cold_validation",
            "after_construction_manifest",
            "before_atomic_write",
        ] {
            let store_path = temporary.path().join(crash_point);
            process_crash::run_crash_child(
                PUBLICATION_CRASH_CHILD,
                &store_path,
                &format!("canonical.publication.{crash_point}"),
            )?;
            assert_building_without_baseline(&store_path)?;
            if crash_point == "after_construction_manifest"
                && !store_path
                    .join(crate::canonical_store::construction_manifest::CANONICAL_CONSTRUCTION_MANIFEST_FILE_NAME)
                    .is_file()
            {
                return Err("sidecar must be durable before the READY transition".into());
            }
        }

        let committed_path = temporary.path().join("after_atomic_write");
        process_crash::run_crash_child(
            PUBLICATION_CRASH_CHILD,
            &committed_path,
            "canonical.publication.after_atomic_write",
        )?;
        let reopened = RocksDbCanonicalStore::open_ready(
            &committed_path,
            &crate::canonical_store::test_network_upgrade_activations(Network::ZcashTestnet)?,
            RawBlobRetention::None,
            CanonicalReorgPolicy::new(100)?,
            RocksDbResourceBudget::for_local_tests(),
        )?;
        assert_eq!(reopened.ready_evidence().visible_epoch.value(), 1);
        assert_eq!(reopened.ready_evidence().visible_event_sequence, 1);
        assert_eq!(
            reopened
                .network_upgrade_schedule()
                .map(crate::CanonicalActivationSchedule::revision),
            Some(1)
        );
        Ok(())
    }

    #[test]
    #[allow(
        clippy::disallowed_methods,
        reason = "test inspects or mutates raw RocksDB column families outside the bounded production open path"
    )]
    fn ready_open_rejects_missing_atomic_baseline_member() -> Result<(), Box<dyn std::error::Error>>
    {
        let temporary = TempDir::new()?;
        let store_path = temporary.path().join("canonical");
        let store = complete_loaded_builder(&store_path)?;
        let validated = store.prepare_cold_certified_publication()?;
        let publication = validated.prepare_baseline(crate::CanonicalBaselinePublication::new(
            BlockId::new(BlockHeight::new(1), BlockHash::from_bytes([1; 32])),
            zinder_core::UnixTimestampMillis::new(1_750_000_000_000),
        ))?;
        let published = validated.publish_baseline(publication)?;
        drop(published);

        let column_families = DB::list_cf(&rust_rocksdb::Options::default(), &store_path)?;
        assert_eq!(
            column_families.len(),
            CANONICAL_DATA_COLUMN_FAMILIES.len() + 1
        );
        let db = DB::open_cf(
            &rust_rocksdb::Options::default(),
            &store_path,
            &column_families,
        )?;
        let event_family = db
            .cf_handle(CHAIN_EVENT_COLUMN_FAMILY)
            .ok_or("chain event family must exist")?;
        db.delete_cf(&event_family, 1_u64.to_be_bytes())?;
        drop(event_family);
        db.flush_wal(true)?;
        drop(db);

        let error = RocksDbCanonicalStore::open_ready(
            &store_path,
            &crate::canonical_store::test_network_upgrade_activations(Network::ZcashTestnet)?,
            RawBlobRetention::None,
            CanonicalReorgPolicy::new(100)?,
            RocksDbResourceBudget::for_local_tests(),
        )
        .err()
        .ok_or("READY without event 1 must fail admission")?;
        assert!(matches!(
            error,
            CanonicalStoreError::PublicationRefused { .. }
        ));
        Ok(())
    }

    #[test]
    #[allow(
        clippy::disallowed_methods,
        reason = "test inspects or mutates raw RocksDB column families outside the bounded production open path"
    )]
    fn ready_open_rejects_wrong_first_retained_block_hash() -> Result<(), Box<dyn std::error::Error>>
    {
        let temporary = TempDir::new()?;
        let store_path = temporary.path().join("canonical");
        let validated =
            complete_loaded_builder(&store_path)?.prepare_cold_certified_publication()?;
        let publication = validated.prepare_baseline(crate::CanonicalBaselinePublication::new(
            BlockId::new(BlockHeight::new(1), BlockHash::from_bytes([1; 32])),
            zinder_core::UnixTimestampMillis::new(1_750_000_000_000),
        ))?;
        drop(validated.publish_baseline(publication)?);

        let column_families = DB::list_cf(&rust_rocksdb::Options::default(), &store_path)?;
        let db = DB::open_cf(
            &rust_rocksdb::Options::default(),
            &store_path,
            &column_families,
        )?;
        let encoded_control = db
            .get(STORE_CONTROL_KEY)?
            .ok_or("READY control must exist")?;
        let decoded_control = decode_store_control(&store_path, &encoded_control)?;
        let CanonicalStoreBuildState::Ready(mut wrong_evidence) = decoded_control.build_state
        else {
            return Err("published control must be READY".into());
        };
        wrong_evidence.first_retained_block =
            BlockId::new(BlockHeight::new(1), BlockHash::from_bytes([9; 32]));
        db.put(
            STORE_CONTROL_KEY,
            encode_ready_store_control_with_revisions(
                &decoded_control.build_plan,
                decoded_control.cursor_auth_key,
                &wrong_evidence,
                decoded_control.revisions(),
            )?,
        )?;
        db.flush_wal(true)?;
        drop(db);

        let error = RocksDbCanonicalStore::open_ready(
            &store_path,
            &crate::canonical_store::test_network_upgrade_activations(Network::ZcashTestnet)?,
            RawBlobRetention::None,
            CanonicalReorgPolicy::new(100)?,
            RocksDbResourceBudget::for_local_tests(),
        )
        .err()
        .ok_or("wrong first retained block hash must fail admission")?;
        assert!(error.to_string().contains("first retained block"));
        Ok(())
    }

    #[test]
    fn invalid_baseline_input_can_be_corrected_without_rebuilding()
    -> Result<(), Box<dyn std::error::Error>> {
        let temporary = TempDir::new()?;
        let store_path = temporary.path().join("canonical");
        let store = complete_loaded_builder(&store_path)?;

        let validated = store.prepare_cold_certified_publication()?;
        let error = validated
            .prepare_baseline(crate::CanonicalBaselinePublication::new(
                BlockId::new(BlockHeight::new(1), BlockHash::from_bytes([9; 32])),
                zinder_core::UnixTimestampMillis::new(1_750_000_000_000),
            ))
            .err()
            .ok_or("a settled tip with the wrong hash must be rejected")?;

        assert!(matches!(
            error,
            CanonicalStoreError::PublicationRefused { .. }
        ));
        let publication = validated.prepare_baseline(crate::CanonicalBaselinePublication::new(
            BlockId::new(BlockHeight::new(1), BlockHash::from_bytes([1; 32])),
            zinder_core::UnixTimestampMillis::new(1_750_000_000_000),
        ))?;
        let published = validated.publish_baseline(publication)?;
        drop(published);
        RocksDbCanonicalStore::open_ready(
            &store_path,
            &crate::canonical_store::test_network_upgrade_activations(Network::ZcashTestnet)?,
            RawBlobRetention::None,
            CanonicalReorgPolicy::new(100)?,
            RocksDbResourceBudget::for_local_tests(),
        )?;
        Ok(())
    }

    #[test]
    fn bulk_load_blocks_reports_exact_per_family_logical_bytes()
    -> Result<(), Box<dyn std::error::Error>> {
        let temporary = TempDir::new()?;
        let store_path = temporary.path().join("canonical");
        let activations =
            crate::canonical_store::test_network_upgrade_activations(Network::ZcashTestnet)?;
        let build_plan = CanonicalStoreBuildPlan::complete(
            &activations,
            0,
            BlockId::new(BlockHeight::new(1), BlockHash::from_bytes([1; 32])),
            RawBlobRetention::All,
            CanonicalReorgPolicy::new(100)?,
        )?;
        let stored_set = build_plan.stored_set();
        let mut store = RocksDbCanonicalBuilder::create_fresh(
            &store_path,
            build_plan,
            RocksDbResourceBudget::for_local_tests(),
        )?;
        let mut block = canonical_build_block_with_raw_blobs(
            BlockHeight::new(1),
            [1; 32],
            Network::ZcashTestnet.genesis_hash().as_bytes(),
        )?;
        add_tree_state_checkpoint(&mut block)?;
        let expected_tail = crate::canonical_store::settled_segments::store_access::encode_live_tail_from_build_block(
            &block,
            stored_set,
        )?;
        let expected_live_tail_block_logical_bytes =
            4_u64 + u64::try_from(expected_tail.block_bytes.len())?;
        let expected_live_tail_raw_block_logical_bytes = 4_u64
            + u64::try_from(
                expected_tail
                    .raw_block_bytes
                    .as_ref()
                    .ok_or("raw tail must be present under All")?
                    .len(),
            )?;

        let evidence = store.bulk_load_blocks(
            &testnet_activations()?,
            vec![Ok::<_, std::io::Error>(block)],
        )?;

        assert_eq!(evidence.block_header_logical_bytes, 4 + 184);
        assert_eq!(evidence.block_hash_index_logical_bytes, 32 + 4);
        assert_eq!(evidence.settled_segment_index_logical_bytes, 0);
        assert_eq!(
            evidence.live_tail_block_logical_bytes,
            expected_live_tail_block_logical_bytes
        );
        assert_eq!(
            evidence.live_tail_raw_block_logical_bytes,
            expected_live_tail_raw_block_logical_bytes
        );
        assert_eq!(evidence.transaction_location_logical_bytes, 32 + 72);
        assert_eq!(evidence.transaction_blob_logical_bytes, 8 + 5);
        assert_eq!(evidence.block_blob_logical_bytes, 4 + 8);
        assert!(evidence.tree_state_checkpoint_logical_bytes > 0);
        let checked_family_logical_bytes = [
            evidence.block_header_logical_bytes,
            #[cfg(zinder_migration_rehearsal)]
            crate::canonical_store::rehearsal_step::summary_logical_bytes(
                evidence.block_header_count,
            )?,
            evidence.block_hash_index_logical_bytes,
            evidence.settled_segment_index_logical_bytes,
            evidence.live_tail_block_logical_bytes,
            evidence.live_tail_raw_block_logical_bytes,
            evidence.transaction_location_logical_bytes,
            evidence.tree_state_checkpoint_logical_bytes,
        ]
        .into_iter()
        .try_fold(0_u64, u64::checked_add)
        .ok_or("family logical byte sum must fit in u64")?;
        assert_eq!(evidence.logical_bytes, checked_family_logical_bytes);
        assert_eq!(evidence.transaction_count, 1);
        assert_eq!(evidence.transaction_location_count, 1);
        assert_eq!(evidence.transaction_blob_count, 1);
        assert_eq!(evidence.block_blob_count, 1);
        Ok(())
    }

    #[test]
    fn bulk_load_stores_reference_encodings_and_fact_digests()
    -> Result<(), Box<dyn std::error::Error>> {
        use crate::canonical_store::{
            block_load::{encode_block_position, encode_tree_state_checkpoint},
            rocksdb::TREE_STATE_CHECKPOINT_COLUMN_FAMILY,
            settled_segments::store_access::encode_live_tail_from_build_block,
        };

        let temporary = TempDir::new()?;
        let mut store = explorer_all_blobs_builder(&temporary.path().join("canonical"))?;
        let stored_set = store.build_plan.stored_set();
        let reference = explorer_block_with_every_family()?;
        let expected_tail = encode_live_tail_from_build_block(&reference, stored_set)?;
        let checkpoint = reference
            .tree_state_checkpoint
            .as_ref()
            .ok_or("reference block must carry a checkpoint")?;
        let expected_checkpoint =
            encode_tree_state_checkpoint(checkpoint.block_time_seconds, &checkpoint.frontiers);
        let mut expected_sequence_digest = CanonicalBlockFactsSequenceDigestBuilder::new(
            CanonicalBlockFactsSequenceDigestVersion::V1,
        );
        expected_sequence_digest.try_append(
            reference
                .facts
                .digest(CanonicalBlockFactsDigestVersion::CURRENT),
        )?;

        let evidence = store.bulk_load_blocks(
            &testnet_activations()?,
            [Ok::<_, std::io::Error>(explorer_block_with_every_family()?)],
        )?;

        let db = &store.bounded_open.db;
        let height_key = encode_block_position(BlockHeight::new(1));
        let stored = |family: &str| -> Result<Option<Vec<u8>>, Box<dyn std::error::Error>> {
            let handle = db.cf_handle(family).ok_or("column family is absent")?;
            Ok(db.get_cf(&handle, height_key)?)
        };
        let stored_live_tail =
            stored(LIVE_TAIL_BLOCK_COLUMN_FAMILY)?.ok_or("live_tail_block row must exist")?;
        assert_eq!(stored_live_tail, expected_tail.block_bytes);
        let (decoded_compact, _) =
            LiveTailBlockRecord::decode_compact_block_v1(&stored_live_tail, BlockHeight::new(1))?;
        assert_eq!(decoded_compact, reference.compact_block);
        let stored_live_raw = stored(LIVE_TAIL_RAW_BLOCK_COLUMN_FAMILY)?
            .ok_or("live_tail_raw_block row must exist")?;
        assert_eq!(Some(stored_live_raw.clone()), expected_tail.raw_block_bytes);
        let decoded_raw = LiveTailRawBlock::decode_v1(&stored_live_raw)?;
        assert_eq!(
            decoded_raw.raw_block_bytes,
            reference
                .block_blob
                .ok_or("reference block must carry raw_block_bytes")?
                .raw_block_bytes
        );
        assert_eq!(
            stored(TREE_STATE_CHECKPOINT_COLUMN_FAMILY)?,
            Some(expected_checkpoint.clone())
        );
        assert_eq!(
            evidence.live_tail_block_logical_bytes,
            4 + u64::try_from(expected_tail.block_bytes.len())?
        );
        assert_eq!(
            evidence.live_tail_raw_block_logical_bytes,
            4 + u64::try_from(stored_live_raw.len())?
        );
        let predecessor = store.build_plan.history_predecessor();
        let predecessor_checkpoint =
            encode_tree_state_checkpoint(predecessor.block_time_seconds, &predecessor.frontiers);
        assert_eq!(
            evidence.tree_state_checkpoint_logical_bytes,
            4 + u64::try_from(predecessor_checkpoint.len())?
                + 4
                + u64::try_from(expected_checkpoint.len())?
        );
        assert_eq!(evidence.sequence_digest, expected_sequence_digest.finish());
        Ok(())
    }

    /// The sequence digest reuses each envelope's reference digest, so a block
    /// whose envelope encodes other facts must be refused before staging.
    #[test]
    fn bulk_load_rejects_a_replay_envelope_digest_of_other_facts()
    -> Result<(), Box<dyn std::error::Error>> {
        let temporary = TempDir::new()?;
        let store_path = temporary.path().join("canonical");
        let mut store = create_building_store(&store_path, CanonicalHistoryBounds::complete())?;
        let mut block = canonical_build_block(
            BlockHeight::new(1),
            [1; 32],
            Network::ZcashTestnet.genesis_hash().as_bytes(),
        )?;
        add_tree_state_checkpoint(&mut block)?;
        // Height, hash, and parent still match the envelope; only the digest differs.
        block.facts.serialized_bytes_digest = SerializedBytesDigest::from_serialized_bytes(&[1]);

        let error = store
            .bulk_load_blocks(&testnet_activations()?, [Ok::<_, std::io::Error>(block)])
            .err()
            .ok_or("an envelope digest of other facts must be rejected")?;

        assert!(matches!(
            error,
            CanonicalStoreBuildError::Store(CanonicalStoreError::BlockLoadSequenceInvalid { ref reason })
                if reason.contains("replay envelope does not match its canonical facts")
        ));
        assert!(canonical_block_families_are_empty(&store.bounded_open.db)?);
        Ok(())
    }

    fn explorer_all_blobs_builder(
        store_path: &Path,
    ) -> Result<RocksDbCanonicalBuilder, Box<dyn std::error::Error>> {
        let activations =
            crate::canonical_store::test_network_upgrade_activations(Network::ZcashTestnet)?;
        let build_plan = CanonicalStoreBuildPlan::complete(
            &activations,
            0,
            BlockId::new(BlockHeight::new(1), BlockHash::from_bytes([1; 32])),
            RawBlobRetention::All,
            CanonicalReorgPolicy::new(100)?,
        )?;
        Ok(RocksDbCanonicalBuilder::create_fresh(
            store_path,
            build_plan,
            RocksDbResourceBudget::for_local_tests(),
        )?)
    }

    /// Block 1 with raw blobs and a tip checkpoint, so it
    /// stages a row in every active live-tail family.
    fn explorer_block_with_every_family()
    -> Result<crate::CanonicalBuildBlock, Box<dyn std::error::Error>> {
        let mut block = canonical_build_block_with_raw_blobs(
            BlockHeight::new(1),
            [1; 32],
            Network::ZcashTestnet.genesis_hash().as_bytes(),
        )?;
        add_tree_state_checkpoint(&mut block)?;
        Ok(block)
    }

    #[test]
    fn no_blob_bulk_load_counts_semantic_locations_independently_from_optional_bytes()
    -> Result<(), Box<dyn std::error::Error>> {
        let temporary = TempDir::new()?;
        let store_path = temporary.path().join("canonical");
        let activations =
            crate::canonical_store::test_network_upgrade_activations(Network::ZcashTestnet)?;
        let build_plan = CanonicalStoreBuildPlan::complete(
            &activations,
            0,
            BlockId::new(BlockHeight::new(1), BlockHash::from_bytes([1; 32])),
            RawBlobRetention::None,
            CanonicalReorgPolicy::new(100)?,
        )?;
        let mut store = RocksDbCanonicalBuilder::create_fresh(
            &store_path,
            build_plan,
            RocksDbResourceBudget::for_local_tests(),
        )?;
        let mut block = canonical_build_block_with_raw_blobs(
            BlockHeight::new(1),
            [1; 32],
            Network::ZcashTestnet.genesis_hash().as_bytes(),
        )?;
        block.transaction_blobs.clear();
        block.block_blob = None;
        add_tree_state_checkpoint(&mut block)?;

        let evidence =
            store.bulk_load_blocks(&testnet_activations()?, [Ok::<_, std::io::Error>(block)])?;

        assert_eq!(evidence.transaction_count, 1);
        assert_eq!(evidence.transaction_location_count, 1);
        assert_eq!(evidence.transaction_blob_count, 0);
        assert_eq!(evidence.block_blob_count, 0);
        assert_eq!(evidence.transaction_location_logical_bytes, 32 + 72);
        assert_eq!(evidence.transaction_blob_logical_bytes, 0);
        assert_eq!(evidence.block_blob_logical_bytes, 0);
        Ok(())
    }

    #[test]
    fn bulk_load_blocks_merges_tiny_reverse_index_runs_in_key_order()
    -> Result<(), Box<dyn std::error::Error>> {
        let temporary = TempDir::new()?;
        let store_path = temporary.path().join("canonical");
        let activations =
            crate::canonical_store::test_network_upgrade_activations(Network::ZcashTestnet)?;
        let build_plan = CanonicalStoreBuildPlan::complete(
            &activations,
            0,
            BlockId::new(BlockHeight::new(3), BlockHash::from_bytes([2; 32])),
            RawBlobRetention::None,
            CanonicalReorgPolicy::new(100)?,
        )?;
        let mut store = RocksDbCanonicalBuilder::create_fresh(
            &store_path,
            build_plan,
            RocksDbResourceBudget::for_local_tests(),
        )?;
        let blocks = vec![
            Ok::<_, std::io::Error>(canonical_build_block(
                BlockHeight::new(1),
                [3; 32],
                Network::ZcashTestnet.genesis_hash().as_bytes(),
            )?),
            Ok(canonical_build_block(
                BlockHeight::new(2),
                [1; 32],
                [3; 32],
            )?),
            Ok(canonical_build_block(
                BlockHeight::new(3),
                [2; 32],
                [1; 32],
            )?),
        ];
        let mut blocks = blocks;
        if let Some(Ok(tip)) = blocks.last_mut() {
            add_tree_state_checkpoint(tip)?;
        }

        let evidence =
            store.bulk_load_blocks_with_limits(&testnet_activations()?, blocks, 1, 104)?;

        assert_eq!(evidence.block_hash_index_count, 3);
        assert!(evidence.sst_file_count > 7);
        let block_hash_index = store
            .bounded_open
            .db
            .cf_handle(BLOCK_HASH_INDEX_COLUMN_FAMILY)
            .ok_or("block hash index must exist")?;
        let keys = store
            .bounded_open
            .db
            .iterator_cf(&block_hash_index, rust_rocksdb::IteratorMode::Start)
            .map(|row| row.map(|(key, _)| key[0]))
            .collect::<Result<Vec<_>, _>>()?;
        assert_eq!(keys, vec![1, 2, 3]);
        Ok(())
    }

    #[test]
    fn bulk_load_blocks_source_error_leaves_families_empty_and_staging_for_discard()
    -> Result<(), Box<dyn std::error::Error>> {
        let temporary = TempDir::new()?;
        let store_path = temporary.path().join("canonical");
        let mut store = create_building_store(&store_path, CanonicalHistoryBounds::complete())?;
        let blocks = vec![
            Ok(canonical_build_block(
                BlockHeight::new(1),
                [1; 32],
                Network::ZcashTestnet.genesis_hash().as_bytes(),
            )?),
            Err(std::io::Error::other("source stopped")),
        ];

        let error = store
            .bulk_load_blocks(&testnet_activations()?, blocks)
            .err()
            .ok_or("source failure must abort every family")?;

        assert!(matches!(error, CanonicalStoreBuildError::Source { .. }));
        assert!(canonical_block_families_are_empty(&store.bounded_open.db)?);
        assert!(canonical_block_staging_path(&store.store_path).exists());
        drop(store);
        assert!(RocksDbCanonicalBuilder::discard_unpublished_block_load_staging(&store_path)?);
        Ok(())
    }

    #[test]
    fn bulk_load_blocks_rejects_workload_and_compact_payload_mismatches()
    -> Result<(), Box<dyn std::error::Error>> {
        let temporary = TempDir::new()?;
        let wallet_path = temporary.path().join("wallet");
        let mut wallet = create_building_store(&wallet_path, CanonicalHistoryBounds::complete())?;
        let mut wallet_block = canonical_build_block(
            BlockHeight::new(1),
            [1; 32],
            Network::ZcashTestnet.genesis_hash().as_bytes(),
        )?;
        wallet_block.block_blob = Some(zinder_core::BlockBlobArtifact::new(
            wallet_block.facts.block_header.height,
            wallet_block.facts.block_header.block_hash,
            wallet_block.facts.block_header.parent_hash,
            [],
        ));
        let error = wallet
            .bulk_load_blocks(
                &testnet_activations()?,
                vec![Ok::<_, std::io::Error>(wallet_block)],
            )
            .err()
            .ok_or("wallet raw block must be rejected")?;
        assert!(matches!(
            error,
            CanonicalStoreBuildError::Store(CanonicalStoreError::BlockLoadSequenceInvalid { .. })
        ));
        assert!(canonical_block_families_are_empty(&wallet.bounded_open.db)?);

        let compact_path = temporary.path().join("compact");
        let mut compact_store =
            create_building_store(&compact_path, CanonicalHistoryBounds::complete())?;
        let mut compact_block = canonical_build_block(
            BlockHeight::new(1),
            [1; 32],
            Network::ZcashTestnet.genesis_hash().as_bytes(),
        )?;
        compact_block.compact_block = CompactBlock::empty(
            zinder_core::BlockId::new(BlockHeight::new(1), BlockHash::from_bytes([0xff; 32])),
            Network::ZcashTestnet.genesis_hash(),
            0,
            zinder_core::CompactChainMetadata {
                sapling_commitment_tree_size: 0,
                orchard_commitment_tree_size: 0,
                ironwood_commitment_tree_size: 0,
            },
        );
        let error = compact_store
            .bulk_load_blocks(
                &testnet_activations()?,
                vec![Ok::<_, std::io::Error>(compact_block)],
            )
            .err()
            .ok_or("divergent compact payload must be rejected")?;
        assert!(matches!(
            error,
            CanonicalStoreBuildError::Store(CanonicalStoreError::BlockLoadSequenceInvalid { .. })
        ));
        assert!(canonical_block_families_are_empty(
            &compact_store.bounded_open.db
        )?);
        Ok(())
    }

    #[test]
    fn compact_payload_validation_rejects_parent_time_index_and_transaction_id_mismatches()
    -> Result<(), Box<dyn std::error::Error>> {
        let height = BlockHeight::new(1);
        let block_hash = [1; 32];
        let parent_hash = Network::ZcashTestnet.genesis_hash().as_bytes();

        for (parent, time) in [
            (BlockHash::from_bytes([99; 32]), height.value()),
            (BlockHash::from_bytes(parent_hash), height.value() + 1),
        ] {
            let mut block = canonical_build_block(height, block_hash, parent_hash)?;
            block.compact_block = CompactBlock::empty(
                BlockId::new(height, BlockHash::from_bytes(block_hash)),
                parent,
                time,
                zinder_core::CompactChainMetadata {
                    sapling_commitment_tree_size: 0,
                    orchard_commitment_tree_size: 0,
                    ironwood_commitment_tree_size: 0,
                },
            );
            assert!(validate_compact_block_payload(&block).is_err());
        }

        for (index, transaction_id) in [
            (1, TransactionId::from_bytes([9; 32])),
            (0, TransactionId::from_bytes([10; 32])),
        ] {
            let mut block = canonical_build_block_with_raw_blobs(height, block_hash, parent_hash)?;
            block.compact_block = CompactBlock::new(
                BlockId::new(height, BlockHash::from_bytes(block_hash)),
                BlockHash::from_bytes(parent_hash),
                height.value(),
                vec![CompactTransaction {
                    index,
                    transaction_id,
                    data: CompactTransactionData::default(),
                }],
                zinder_core::CompactChainMetadata {
                    sapling_commitment_tree_size: 0,
                    orchard_commitment_tree_size: 0,
                    ironwood_commitment_tree_size: 0,
                },
            )?;
            assert!(validate_compact_block_payload(&block).is_err());
        }
        Ok(())
    }

    #[test]
    fn bulk_load_blocks_rejects_missing_tip_checkpoint() -> Result<(), Box<dyn std::error::Error>> {
        let temporary = TempDir::new()?;
        let activations =
            crate::canonical_store::test_network_upgrade_activations(Network::ZcashTestnet)?;
        let tip = BlockId::new(BlockHeight::new(1), BlockHash::from_bytes([1; 32]));

        let missing_checkpoint_path = temporary.path().join("missing-checkpoint");
        let mut missing_checkpoint_store = RocksDbCanonicalBuilder::create_fresh(
            &missing_checkpoint_path,
            CanonicalStoreBuildPlan::complete(
                &activations,
                0,
                tip,
                RawBlobRetention::None,
                CanonicalReorgPolicy::new(100)?,
            )?,
            RocksDbResourceBudget::for_local_tests(),
        )?;
        let missing_checkpoint = canonical_build_block(
            BlockHeight::new(1),
            [1; 32],
            Network::ZcashTestnet.genesis_hash().as_bytes(),
        )?;
        let error = missing_checkpoint_store
            .bulk_load_blocks(
                &testnet_activations()?,
                vec![Ok::<_, std::io::Error>(missing_checkpoint)],
            )
            .err()
            .ok_or("tip without a tree-state checkpoint must be rejected")?;
        assert!(matches!(
            error,
            CanonicalStoreBuildError::Store(CanonicalStoreError::BlockLoadSequenceInvalid { .. })
        ));
        Ok(())
    }

    #[test]
    fn persisted_readback_rejects_miskeyed_replay() -> Result<(), Box<dyn std::error::Error>> {
        let temporary = TempDir::new()?;
        let store_path = temporary.path().join("canonical");
        let store = create_building_store(&store_path, CanonicalHistoryBounds::complete())?;
        let live_tail_family = store
            .bounded_open
            .db
            .cf_handle(LIVE_TAIL_BLOCK_COLUMN_FAMILY)
            .ok_or("live_tail_block family should exist")?;
        let build_block = canonical_build_block(
            BlockHeight::new(1),
            [1; 32],
            Network::ZcashTestnet.genesis_hash().as_bytes(),
        )?;
        let (encoded_live_tail, _) = LiveTailBlockRecord::encode_from_compact_block_v1(
            &build_block.compact_block,
            Some(build_block.facts),
            LiveTailEncodeOptions {
                include_supplement: true,
                retain_canonical_facts: true,
            },
        )?;
        store.bounded_open.db.put_cf(
            &live_tail_family,
            zinder_core::wire::encode_height_key_ascending(BlockHeight::new(2)),
            encoded_live_tail,
        )?;
        drop(live_tail_family);

        let error = validate_persisted_block_replays(SegmentStoreContext {
            db: &store.bounded_open.db,
            segment_cache: None,
            sealed_segments: None,
            sealed_raw_block_segments: None,
            snapshot: None,
        })
        .err()
        .ok_or("a miskeyed replay must be rejected")?;
        assert!(matches!(error, CanonicalStoreError::SettledSegment { .. }));
        Ok(())
    }

    #[test]
    fn persisted_readback_rejects_malformed_height_key() -> Result<(), Box<dyn std::error::Error>> {
        let temporary = TempDir::new()?;
        let store_path = temporary.path().join("canonical");
        let store = create_building_store(&store_path, CanonicalHistoryBounds::complete())?;
        let live_tail_family = store
            .bounded_open
            .db
            .cf_handle(LIVE_TAIL_BLOCK_COLUMN_FAMILY)
            .ok_or("live_tail_block family should exist")?;
        let build_block = canonical_build_block(
            BlockHeight::new(1),
            [1; 32],
            Network::ZcashTestnet.genesis_hash().as_bytes(),
        )?;
        let (encoded_live_tail, _) = LiveTailBlockRecord::encode_from_compact_block_v1(
            &build_block.compact_block,
            Some(build_block.facts),
            LiveTailEncodeOptions {
                include_supplement: true,
                retain_canonical_facts: true,
            },
        )?;
        store
            .bounded_open
            .db
            .put_cf(&live_tail_family, b"bad", encoded_live_tail)?;
        drop(live_tail_family);

        let error = validate_persisted_block_replays(SegmentStoreContext {
            db: &store.bounded_open.db,
            segment_cache: None,
            sealed_segments: None,
            sealed_raw_block_segments: None,
            snapshot: None,
        })
        .err()
        .ok_or("a malformed replay key must be rejected")?;
        assert!(matches!(
            error,
            CanonicalStoreError::BlockReplayKeyInvalid { .. }
        ));
        Ok(())
    }

    #[test]
    fn persisted_readback_rejects_non_version_one_replay() -> Result<(), Box<dyn std::error::Error>>
    {
        let temporary = TempDir::new()?;
        let store_path = temporary.path().join("canonical");
        let store = create_building_store(&store_path, CanonicalHistoryBounds::complete())?;
        let live_tail_family = store
            .bounded_open
            .db
            .cf_handle(LIVE_TAIL_BLOCK_COLUMN_FAMILY)
            .ok_or("live_tail_block family should exist")?;
        let build_block = canonical_build_block(
            BlockHeight::new(1),
            [1; 32],
            Network::ZcashTestnet.genesis_hash().as_bytes(),
        )?;
        let (mut encoded_live_tail, _) = LiveTailBlockRecord::encode_from_compact_block_v1(
            &build_block.compact_block,
            Some(build_block.facts),
            LiveTailEncodeOptions {
                include_supplement: true,
                retain_canonical_facts: true,
            },
        )?;
        encoded_live_tail[8] = 0x02;
        store.bounded_open.db.put_cf(
            &live_tail_family,
            zinder_core::wire::encode_height_key_ascending(BlockHeight::new(1)),
            encoded_live_tail,
        )?;
        drop(live_tail_family);

        let error = validate_persisted_block_replays(SegmentStoreContext {
            db: &store.bounded_open.db,
            segment_cache: None,
            sealed_segments: None,
            sealed_raw_block_segments: None,
            snapshot: None,
        })
        .err()
        .ok_or("a non-version-one replay must be rejected")?;
        assert!(matches!(error, CanonicalStoreError::SettledSegment { .. }));
        Ok(())
    }

    fn create_building_store(
        path: &Path,
        history_bounds: CanonicalHistoryBounds,
    ) -> Result<RocksDbCanonicalBuilder, Box<dyn std::error::Error>> {
        let build_plan = match history_bounds.preceding_checkpoint() {
            None => complete_build_plan()?,
            Some(checkpoint) => {
                let activations = crate::canonical_store::test_network_upgrade_activations(
                    Network::ZcashTestnet,
                )?;
                CanonicalStoreBuildPlan::checkpointed(
                    &activations,
                    zinder_core::CommitmentTreeCheckpoint::new(
                        checkpoint,
                        0,
                        crate::canonical_store::test_checkpoint_frontiers(
                            &activations,
                            checkpoint.height,
                        )?,
                    ),
                    BlockId::new(BlockHeight::new(100), BlockHash::from_bytes([10; 32])),
                    RawBlobRetention::None,
                    CanonicalReorgPolicy::new(100)?,
                )?
            }
        };
        Ok(RocksDbCanonicalBuilder::create_fresh(
            path,
            build_plan,
            RocksDbResourceBudget::for_local_tests(),
        )?)
    }

    fn assert_ready_construction_manifest_binding(
        store_path: &Path,
        store: &RocksDbCanonicalStore,
    ) -> Result<(), Box<dyn std::error::Error>> {
        assert_eq!(
            store.ready_evidence().construction_manifest_version,
            crate::CANONICAL_CONSTRUCTION_MANIFEST_FORMAT_VERSION
        );
        assert!(
            store
                .ready_evidence()
                .construction_manifest_sha256
                .iter()
                .any(|byte| *byte != 0)
        );
        assert!(
            store_path
                .join("canonical-construction-manifest.v1.json")
                .is_file()
        );
        let manifest_binding =
            RocksDbCanonicalStore::read_construction_manifest_binding(store_path)?;
        assert_eq!(
            manifest_binding.version,
            crate::CANONICAL_CONSTRUCTION_MANIFEST_FORMAT_VERSION
        );
        assert_eq!(
            manifest_binding.sha256,
            store.ready_evidence().construction_manifest_sha256
        );
        Ok(())
    }

    fn complete_loaded_builder(
        path: &Path,
    ) -> Result<RocksDbCanonicalBuilder, Box<dyn std::error::Error>> {
        complete_loaded_builder_with_reorg_window(path, 100, BlockHeight::new(2))
    }

    fn published_loaded_store(
        path: &Path,
        build_tip_height: BlockHeight,
    ) -> Result<RocksDbCanonicalStore, Box<dyn std::error::Error>> {
        let builder = complete_loaded_builder_with_reorg_window(path, 100, build_tip_height)?;
        let settled_height = BlockHeight::new(
            build_tip_height
                .value()
                .checked_sub(1)
                .ok_or("published test store requires a non-genesis tip")?,
        );
        let settled_hash_byte = u8::try_from(settled_height.value())?;
        let validated = builder.prepare_cold_certified_publication()?;
        let publication = validated.prepare_baseline(crate::CanonicalBaselinePublication::new(
            BlockId::new(
                settled_height,
                BlockHash::from_bytes([settled_hash_byte; 32]),
            ),
            zinder_core::UnixTimestampMillis::new(1_750_000_000_000),
        ))?;
        Ok(validated.publish_baseline(publication)?)
    }

    fn complete_loaded_builder_with_reorg_window(
        path: &Path,
        reorg_window_blocks: u32,
        build_tip_height: BlockHeight,
    ) -> Result<RocksDbCanonicalBuilder, Box<dyn std::error::Error>> {
        let activations = testnet_activations()?;
        let build_tip_byte = u8::try_from(build_tip_height.value())?;
        let mut store = RocksDbCanonicalBuilder::create_fresh(
            path,
            complete_build_plan_through(build_tip_height, reorg_window_blocks)?,
            RocksDbResourceBudget::for_local_tests(),
        )?;
        store.bulk_load_blocks(
            &activations,
            chain_with_checkpoints(build_tip_height, |_| {})?,
        )?;
        store.load_subtree_roots(std::iter::empty())?;
        store.confirm_source_tip_checkpoint(&zinder_core::CommitmentTreeCheckpoint::new(
            BlockId::new(
                build_tip_height,
                BlockHash::from_bytes([build_tip_byte; 32]),
            ),
            build_tip_height.value(),
            crate::canonical_store::test_checkpoint_frontiers(&activations, build_tip_height)?,
        ))?;
        Ok(store)
    }

    #[cfg(unix)]
    #[allow(
        clippy::disallowed_methods,
        reason = "test inspects raw RocksDB column families in read-only mode outside the bounded production open path"
    )]
    fn assert_building_without_baseline(
        store_path: &Path,
    ) -> Result<(), Box<dyn std::error::Error>> {
        let error = RocksDbCanonicalStore::open_ready(
            store_path,
            &crate::canonical_store::test_network_upgrade_activations(Network::ZcashTestnet)?,
            RawBlobRetention::None,
            CanonicalReorgPolicy::new(100)?,
            RocksDbResourceBudget::for_local_tests(),
        )
        .err()
        .ok_or("pre-publication crash must not open READY")?;
        if !matches!(error, CanonicalStoreError::StoreNotReady { .. }) {
            return Err(error.into());
        }
        let column_families = DB::list_cf(&rust_rocksdb::Options::default(), store_path)?;
        let db = DB::open_cf_for_read_only(
            &rust_rocksdb::Options::default(),
            store_path,
            &column_families,
            false,
        )?;
        for name in [CHAIN_EPOCH_COLUMN_FAMILY, CHAIN_EVENT_COLUMN_FAMILY] {
            let family = db.cf_handle(name).ok_or("baseline family must exist")?;
            if db
                .iterator_cf(&family, rust_rocksdb::IteratorMode::Start)
                .next()
                .is_some()
            {
                return Err(format!("{name} must remain empty before atomic publication").into());
            }
        }
        assert!(
            db.get(super::super::activation_schedule::schedule_key(1))?
                .is_none()
        );
        Ok(())
    }

    fn complete_build_plan() -> Result<CanonicalStoreBuildPlan, Box<dyn std::error::Error>> {
        let activations =
            crate::canonical_store::test_network_upgrade_activations(Network::ZcashTestnet)?;
        Ok(CanonicalStoreBuildPlan::complete(
            &activations,
            0,
            BlockId::new(BlockHeight::new(2), BlockHash::from_bytes([2; 32])),
            RawBlobRetention::None,
            CanonicalReorgPolicy::new(100)?,
        )?)
    }

    fn canonical_replay_count(
        store: &RocksDbCanonicalStore,
    ) -> Result<usize, Box<dyn std::error::Error>> {
        Ok(store
            .scan_canonical_replay()?
            .collect::<Result<Vec<_>, _>>()?
            .len())
    }

    fn assert_reopened_window_two_checkpoint(
        store_path: &Path,
        activations: &zinder_core::NetworkUpgradeActivations,
    ) -> Result<(), Box<dyn std::error::Error>> {
        let reopened = RocksDbCanonicalStore::open_ready(
            store_path,
            activations,
            RawBlobRetention::None,
            CanonicalReorgPolicy::new(2)?,
            RocksDbResourceBudget::for_local_tests(),
        )?;
        let checkpoint = reopened.sequence_checkpoint();
        let replayed = reopened
            .scan_canonical_replay()?
            .collect::<Result<Vec<_>, _>>()?;
        let mut serial_prefix = CanonicalBlockFactsSequenceDigestBuilder::new(
            CanonicalBlockFactsSequenceDigestVersion::V1,
        );
        let mut prefix_bytes = 0_u64;
        for replay in replayed.iter().take(3) {
            serial_prefix.try_append(replay.reference_digest())?;
            let encoded = encode_canonical_block_replay(
                replay.facts(),
                replay.format_version(),
                replay.reference_digest().version(),
            )?;
            prefix_bytes = prefix_bytes
                .checked_add(u64::try_from(encoded.as_bytes().len())?)
                .ok_or("serial prefix bytes overflow")?;
        }
        assert_eq!(checkpoint.sequence_digest(), serial_prefix.finish());
        assert_eq!(checkpoint.logical_replay_bytes(), prefix_bytes);

        let mut resumed = CanonicalBlockFactsSequenceDigestBuilder::resume_from_prefix(
            checkpoint.sequence_digest(),
        );
        for replay in replayed.iter().skip(3) {
            resumed.try_append(replay.reference_digest())?;
        }
        assert_eq!(resumed.finish(), reopened.event_fence().sequence_digest());
        Ok(())
    }

    #[allow(
        clippy::disallowed_methods,
        reason = "test inspects or mutates raw RocksDB column families outside the bounded production open path"
    )]
    fn rewrite_corrupted_sequence_checkpoint(
        store_path: &Path,
        corruption: u8,
    ) -> Result<(), Box<dyn std::error::Error>> {
        let column_families = DB::list_cf(&rust_rocksdb::Options::default(), store_path)?;
        let db = DB::open_cf(
            &rust_rocksdb::Options::default(),
            store_path,
            &column_families,
        )?;
        let encoded = db
            .get(STORE_CONTROL_KEY)?
            .ok_or("READY control is absent")?;
        let decoded = decode_store_control(store_path, &encoded)?;
        let CanonicalStoreBuildState::Ready(mut evidence) = decoded.build_state else {
            return Err("published control must be READY".into());
        };
        evidence.sequence_checkpoint =
            corrupted_sequence_checkpoint(evidence.sequence_checkpoint, corruption);
        db.put(
            STORE_CONTROL_KEY,
            encode_ready_store_control_with_revisions(
                &decoded.build_plan,
                decoded.cursor_auth_key,
                &evidence,
                decoded.revisions(),
            )?,
        )?;
        db.flush_wal(true)?;
        Ok(())
    }

    fn corrupted_sequence_checkpoint(
        checkpoint: crate::CanonicalSequenceCheckpoint,
        corruption: u8,
    ) -> crate::CanonicalSequenceCheckpoint {
        let (through, retained_count, digest, logical_bytes) = match corruption {
            0 => (
                BlockId::new(checkpoint.through().height, BlockHash::from_bytes([9; 32])),
                checkpoint.retained_block_count(),
                checkpoint.sequence_digest(),
                checkpoint.logical_replay_bytes(),
            ),
            1 => {
                let count = checkpoint.retained_block_count() + 1;
                (
                    checkpoint.through(),
                    count,
                    CanonicalBlockFactsSequenceDigest::from_admitted_checkpoint_parts(
                        checkpoint.sequence_digest().version(),
                        count,
                        checkpoint.sequence_digest().as_bytes(),
                    ),
                    checkpoint.logical_replay_bytes(),
                )
            }
            2 => (
                checkpoint.through(),
                checkpoint.retained_block_count(),
                CanonicalBlockFactsSequenceDigest::from_admitted_checkpoint_parts(
                    checkpoint.sequence_digest().version(),
                    checkpoint.retained_block_count(),
                    [9; 32],
                ),
                checkpoint.logical_replay_bytes(),
            ),
            _ => (
                checkpoint.through(),
                checkpoint.retained_block_count(),
                checkpoint.sequence_digest(),
                checkpoint.logical_replay_bytes() + 1,
            ),
        };
        crate::CanonicalSequenceCheckpoint::from_admitted_parts(
            through,
            retained_count,
            digest,
            logical_bytes,
        )
    }

    fn replay(
        height: BlockHeight,
        block_hash: [u8; 32],
        parent_hash: [u8; 32],
    ) -> Result<CanonicalBlockReplayEnvelope, zinder_canonical_facts::CanonicalBlockReplayEncodeError>
    {
        let facts = CanonicalBlockFacts {
            block_header: BlockHeaderArtifact::new(
                height,
                BlockHash::from_bytes(block_hash),
                BlockHash::from_bytes(parent_hash),
                [3; 32],
                [4; 32],
                i64::from(height.value()),
                0x1d00_ffff,
                [5; 32],
                4,
                128,
            ),
            serialized_bytes_digest: SerializedBytesDigest::from_serialized_bytes(&[]),
            transactions: Vec::new(),
        };
        encode_canonical_block_replay(
            &facts,
            CanonicalBlockReplayFormatVersion::CURRENT,
            CanonicalBlockFactsDigestVersion::CURRENT,
        )
    }

    fn canonical_build_block(
        height: BlockHeight,
        block_hash: [u8; 32],
        parent_hash: [u8; 32],
    ) -> Result<crate::CanonicalBuildBlock, zinder_canonical_facts::CanonicalBlockReplayEncodeError>
    {
        let facts = CanonicalBlockFacts {
            block_header: BlockHeaderArtifact::new(
                height,
                BlockHash::from_bytes(block_hash),
                BlockHash::from_bytes(parent_hash),
                [3; 32],
                [4; 32],
                i64::from(height.value()),
                0x1d00_ffff,
                [5; 32],
                4,
                128,
            ),
            serialized_bytes_digest: SerializedBytesDigest::from_serialized_bytes(&[]),
            transactions: Vec::new(),
        };
        let replay_envelope = encode_canonical_block_replay(
            &facts,
            CanonicalBlockReplayFormatVersion::CURRENT,
            CanonicalBlockFactsDigestVersion::CURRENT,
        )?;
        Ok(crate::CanonicalBuildBlock {
            proof_input: None,
            compact_block: CompactBlock::empty(
                zinder_core::BlockId::new(height, facts.block_header.block_hash),
                facts.block_header.parent_hash,
                height.value(),
                zinder_core::CompactChainMetadata {
                    sapling_commitment_tree_size: 0,
                    orchard_commitment_tree_size: 0,
                    ironwood_commitment_tree_size: 0,
                },
            ),
            replay_envelope,
            tip_metadata: ChainTipMetadata::new(0, 0, 0),
            tree_state_checkpoint: None,
            transaction_blobs: Vec::new(),
            block_blob: None,
            facts,
        })
    }

    fn canonical_build_block_with_raw_blobs(
        height: BlockHeight,
        block_hash: [u8; 32],
        parent_hash: [u8; 32],
    ) -> Result<crate::CanonicalBuildBlock, zinder_canonical_facts::CanonicalBlockReplayEncodeError>
    {
        let mut block = canonical_build_block(height, block_hash, parent_hash)?;
        let raw_transaction_bytes = vec![1, 2, 3, 4, 5];
        let raw_block_bytes = vec![6, 7, 8, 1, 2, 3, 4, 5];
        let transaction_id = TransactionId::from_bytes([9; 32]);
        block.facts.transactions.push(CanonicalTransactionFacts {
            public_facts: TransactionPublicFacts {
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
                size_bytes: u32::try_from(raw_transaction_bytes.len()).unwrap_or(u32::MAX),
                counts: TransactionComponentCounts::EMPTY,
                orchard_value_balance_zat: None,
                orchard_anchor: None,
                ironwood_value_balance_zat: None,
                privacy_shape: PrivacyShape::Unclassified,
                is_coinbase: false,
                unsupported_sections: vec![UnsupportedSection::FutureVersionHeader],
                explicit_fee_zat: None,
                zip233_amount_zat: None,
            },
            serialized_bytes_digest: SerializedBytesDigest::from_serialized_bytes(
                &raw_transaction_bytes,
            ),
            intrinsic_value_balances: TransactionIntrinsicValueBalances::default(),
            transparent_inputs: Vec::new(),
            transparent_outputs: Vec::new(),
            post_quantum_inputs: Vec::new(),
            lockbox_deposits: Vec::new(),
        });
        block.facts.serialized_bytes_digest =
            SerializedBytesDigest::from_serialized_bytes(&raw_block_bytes);
        block.transaction_blobs.push(TransactionBlobArtifact::new(
            TransactionLocation::new(
                transaction_id,
                height,
                block.facts.block_header.block_hash,
                0,
            ),
            raw_transaction_bytes,
        ));
        block.block_blob = Some(zinder_core::BlockBlobArtifact::new(
            height,
            block.facts.block_header.block_hash,
            block.facts.block_header.parent_hash,
            raw_block_bytes,
        ));
        block.replay_envelope = encode_canonical_block_replay(
            &block.facts,
            CanonicalBlockReplayFormatVersion::CURRENT,
            CanonicalBlockFactsDigestVersion::CURRENT,
        )?;
        Ok(block)
    }

    fn canonical_build_block_with_block_blob(
        height: BlockHeight,
        block_hash: [u8; 32],
        parent_hash: [u8; 32],
        raw_block_bytes: Vec<u8>,
    ) -> Result<crate::CanonicalBuildBlock, zinder_canonical_facts::CanonicalBlockReplayEncodeError>
    {
        let mut block = canonical_build_block(height, block_hash, parent_hash)?;
        block.facts.serialized_bytes_digest =
            SerializedBytesDigest::from_serialized_bytes(&raw_block_bytes);
        block.block_blob = Some(zinder_core::BlockBlobArtifact::new(
            height,
            block.facts.block_header.block_hash,
            block.facts.block_header.parent_hash,
            raw_block_bytes,
        ));
        block.replay_envelope = encode_canonical_block_replay(
            &block.facts,
            CanonicalBlockReplayFormatVersion::CURRENT,
            CanonicalBlockFactsDigestVersion::CURRENT,
        )?;
        Ok(block)
    }

    #[expect(
        clippy::too_many_lines,
        reason = "the exact archive fixture writes every versioned row explicitly"
    )]
    fn published_store_with_displaced_archive(
        store_path: &Path,
    ) -> Result<RocksDbCanonicalStore, Box<dyn std::error::Error>> {
        let validated =
            complete_loaded_builder(store_path)?.prepare_cold_certified_publication()?;
        let publication = validated.prepare_baseline(crate::CanonicalBaselinePublication::new(
            BlockId::new(BlockHeight::new(1), BlockHash::from_bytes([1; 32])),
            UnixTimestampMillis::new(1_750_000_000_000),
        ))?;
        let store = validated.publish_baseline(publication)?;
        let epoch = ChainEpochId::new(2);
        let displaced_at = UnixTimestampMillis::new(1_750_000_000_002);
        let event_range =
            zinder_core::BlockHeightRange::inclusive(BlockHeight::new(1), BlockHeight::new(2));
        let epoch_family = store
            .bounded_open
            .db
            .cf_handle(CHAIN_EPOCH_COLUMN_FAMILY)
            .ok_or("chain epoch family absent")?;
        let event_family = store
            .bounded_open
            .db
            .cf_handle(CHAIN_EVENT_COLUMN_FAMILY)
            .ok_or("chain event family absent")?;
        let archive_family = store
            .bounded_open
            .db
            .cf_handle(DISPLACED_BLOCK_FACTS_COLUMN_FAMILY)
            .ok_or("archive family absent")?;
        store.bounded_open.db.put_cf(
            &epoch_family,
            epoch.value().to_be_bytes(),
            encode_live_chain_epoch(
                BlockId::new(BlockHeight::new(2), BlockHash::from_bytes([32; 32])),
                BlockId::new(BlockHeight::new(1), BlockHash::from_bytes([31; 32])),
                ChainTipMetadata::new(7, 8, 9),
                displaced_at,
            ),
        )?;
        store.bounded_open.db.put_cf(
            &event_family,
            epoch.value().to_be_bytes(),
            encode_live_event(
                epoch,
                ChainEpochId::new(1),
                Some(event_range),
                event_range,
                CanonicalEventFence::from_persisted_event(
                    epoch,
                    epoch.value(),
                    BlockId::new(BlockHeight::new(2), BlockHash::from_bytes([32; 32])),
                    2,
                    [9; 32],
                ),
            ),
        )?;
        let coverage = DisplacedBlockArchiveCoverage {
            activation_event_sequence: 2,
            activation_epoch: epoch,
            activated_at: displaced_at,
        };
        store.bounded_open.db.put_cf(
            &archive_family,
            [0x00],
            encode_test_archive_state(coverage, 2),
        )?;
        let (event_context_key, event_context) =
            encode_test_event_context(2, event_range, epoch, displaced_at, 2);
        store
            .bounded_open
            .db
            .put_cf(&archive_family, event_context_key, event_context)?;

        let first_replay = displaced_archive_block_one()?;
        let first_key =
            encode_test_order_key(2, BlockHeight::new(1), BlockHash::from_bytes([11; 32]));
        store.bounded_open.db.put_cf(
            &archive_family,
            first_key,
            encode_test_archive_record(first_replay, epoch, displaced_at, None, None)?,
        )?;
        let (first_pointer_key, first_pointer) =
            encode_test_hash_pointer_rows(2, BlockHeight::new(1), BlockHash::from_bytes([11; 32]));
        store
            .bounded_open
            .db
            .put_cf(&archive_family, first_pointer_key, first_pointer)?;

        let (second_replay, raw_block_bytes) = displaced_archive_block_two()?;
        let second_key =
            encode_test_order_key(2, BlockHeight::new(2), BlockHash::from_bytes([22; 32]));
        store.bounded_open.db.put_cf(
            &archive_family,
            second_key,
            encode_test_archive_record(
                second_replay,
                epoch,
                displaced_at,
                Some(raw_block_bytes),
                Some(displaced_archive_roots()),
            )?,
        )?;
        let (second_pointer_key, second_pointer) =
            encode_test_hash_pointer_rows(2, BlockHeight::new(2), BlockHash::from_bytes([22; 32]));
        store
            .bounded_open
            .db
            .put_cf(&archive_family, second_pointer_key, second_pointer)?;
        store.bounded_open.db.flush_wal(true)?;
        drop(archive_family);
        drop(event_family);
        drop(epoch_family);
        Ok(store)
    }

    fn displaced_archive_block_two() -> Result<(Vec<u8>, Vec<u8>), Box<dyn std::error::Error>> {
        let mut block =
            canonical_build_block_with_raw_blobs(BlockHeight::new(2), [22; 32], [11; 32])?;
        let transaction = block
            .facts
            .transactions
            .first_mut()
            .ok_or("archive transaction fixture absent")?;
        transaction.public_facts.is_coinbase = true;
        transaction
            .transparent_outputs
            .push(TransparentOutputFact::script(0, 42, [0x51]));
        transaction.public_facts.version = TransactionVersion::V7;
        transaction
            .transparent_outputs
            .push(TransparentOutputFact::post_quantum(1, 77, 1, 1, [0x5a; 32]));
        let replay = encode_canonical_block_replay(
            &block.facts,
            CanonicalBlockReplayFormatVersion::CURRENT,
            CanonicalBlockFactsDigestVersion::CURRENT,
        )?
        .into_bytes();
        let raw_block_bytes = block
            .block_blob
            .ok_or("archive raw block fixture absent")?
            .raw_block_bytes;
        Ok((replay, raw_block_bytes))
    }

    fn displaced_archive_block_one() -> Result<Vec<u8>, Box<dyn std::error::Error>> {
        displaced_archive_coinbase_replay(BlockHeight::new(1), [11; 32], [0; 32])
    }

    fn displaced_archive_coinbase_replay(
        height: BlockHeight,
        block_hash: [u8; 32],
        parent_hash: [u8; 32],
    ) -> Result<Vec<u8>, Box<dyn std::error::Error>> {
        let mut block = canonical_build_block_with_raw_blobs(height, block_hash, parent_hash)?;
        block
            .facts
            .transactions
            .first_mut()
            .ok_or("archive transaction fixture absent")?
            .public_facts
            .is_coinbase = true;
        Ok(encode_canonical_block_replay(
            &block.facts,
            CanonicalBlockReplayFormatVersion::CURRENT,
            CanonicalBlockFactsDigestVersion::CURRENT,
        )?
        .into_bytes())
    }

    fn displaced_archive_late_coinbase_replay() -> Result<Vec<u8>, Box<dyn std::error::Error>> {
        let mut block =
            canonical_build_block_with_raw_blobs(BlockHeight::new(2), [22; 32], [11; 32])?;
        let mut late_coinbase = block
            .facts
            .transactions
            .first()
            .cloned()
            .ok_or("archive transaction fixture absent")?;
        late_coinbase.public_facts.transaction_id = TransactionId::from_bytes([10; 32]);
        late_coinbase.public_facts.is_coinbase = true;
        block.facts.transactions.push(late_coinbase);
        Ok(encode_canonical_block_replay(
            &block.facts,
            CanonicalBlockReplayFormatVersion::CURRENT,
            CanonicalBlockFactsDigestVersion::CURRENT,
        )?
        .into_bytes())
    }

    fn overwrite_second_archive_replay(
        store: &RocksDbCanonicalStore,
        replay_bytes: Vec<u8>,
    ) -> Result<(), Box<dyn std::error::Error>> {
        let archive_family = store
            .bounded_open
            .db
            .cf_handle(DISPLACED_BLOCK_FACTS_COLUMN_FAMILY)
            .ok_or("archive family absent")?;
        store.bounded_open.db.put_cf(
            &archive_family,
            encode_test_order_key(2, BlockHeight::new(2), BlockHash::from_bytes([22; 32])),
            encode_test_archive_record(
                replay_bytes,
                ChainEpochId::new(2),
                UnixTimestampMillis::new(1_750_000_000_002),
                None,
                None,
            )?,
        )?;
        Ok(())
    }

    fn displaced_archive_roots() -> BlockFinalNoteCommitmentRoots {
        BlockFinalNoteCommitmentRoots::new(
            BlockHeight::new(2),
            BlockHash::from_bytes([22; 32]),
            Some(FinalNoteCommitmentRoot::from_bytes([31; 32])),
            None,
            Some(FinalNoteCommitmentRoot::from_bytes([33; 32])),
        )
    }

    /// A complete build plan whose tip at `build_tip_height` has every hash
    /// byte equal to the height.
    fn complete_build_plan_through(
        build_tip_height: BlockHeight,
        reorg_window_blocks: u32,
    ) -> Result<CanonicalStoreBuildPlan, Box<dyn std::error::Error>> {
        let build_tip_byte = u8::try_from(build_tip_height.value())?;
        Ok(CanonicalStoreBuildPlan::complete(
            &testnet_activations()?,
            0,
            BlockId::new(
                build_tip_height,
                BlockHash::from_bytes([build_tip_byte; 32]),
            ),
            RawBlobRetention::None,
            CanonicalReorgPolicy::new(reorg_window_blocks)?,
        )?)
    }

    fn building_store_through(
        path: &Path,
        build_tip_height: BlockHeight,
    ) -> Result<RocksDbCanonicalBuilder, Box<dyn std::error::Error>> {
        Ok(RocksDbCanonicalBuilder::create_fresh(
            path,
            complete_build_plan_through(build_tip_height, 100)?,
            RocksDbResourceBudget::for_local_tests(),
        )?)
    }

    /// Blocks 1 through `build_tip_height`, each hash byte equal to its
    /// height, with a checkpoint at every cadence height and at the tip.
    /// `adjust` sees each block before it is returned.
    fn chain_with_checkpoints(
        build_tip_height: BlockHeight,
        mut adjust: impl FnMut(&mut crate::CanonicalBuildBlock),
    ) -> Result<Vec<Result<crate::CanonicalBuildBlock, std::io::Error>>, Box<dyn std::error::Error>>
    {
        let mut blocks = Vec::new();
        for height in 1..=build_tip_height.value() {
            let block_hash = u8::try_from(height)?;
            let parent_hash = if height == 1 {
                Network::ZcashTestnet.genesis_hash().as_bytes()
            } else {
                [u8::try_from(height - 1)?; 32]
            };
            let mut block =
                canonical_build_block(BlockHeight::new(height), [block_hash; 32], parent_hash)?;
            if height == build_tip_height.value()
                || height.is_multiple_of(crate::TREE_STATE_CHECKPOINT_STRIDE)
            {
                add_tree_state_checkpoint(&mut block)?;
            }
            adjust(&mut block);
            blocks.push(Ok(block));
        }
        Ok(blocks)
    }

    fn testnet_activations() -> Result<NetworkUpgradeActivations, Box<dyn std::error::Error>> {
        Ok(crate::canonical_store::test_network_upgrade_activations(
            Network::ZcashTestnet,
        )?)
    }

    fn shielded_chain_with_checkpoints(
        activations: &NetworkUpgradeActivations,
        tip: BlockHeight,
        checkpoint_heights: &[u32],
    ) -> Result<Vec<Result<crate::CanonicalBuildBlock, std::io::Error>>, Box<dyn std::error::Error>>
    {
        let mut trees = NoteCommitmentTrees::new(activations)?;
        let mut blocks = Vec::new();
        let mut parent = Network::ZcashTestnet.genesis_hash().as_bytes();
        for height in 1..=tip.value() {
            let tag = u8::try_from(height)?;
            let hash = [tag; 32];
            let mut block = replacement_block(BlockHeight::new(height), hash, parent, tag)?;
            block.transaction_blobs.clear();
            block.block_blob = None;
            trees.append_block(&mut block)?;
            block.tree_state_checkpoint = checkpoint_heights
                .contains(&height)
                .then(|| trees.checkpoint(&block))
                .transpose()?;
            blocks.push(Ok(block));
            parent = hash;
        }
        Ok(blocks)
    }

    fn add_tree_state_checkpoint(
        block: &mut crate::CanonicalBuildBlock,
    ) -> Result<(), Box<dyn std::error::Error>> {
        let header = &block.facts.block_header;
        let activations =
            crate::canonical_store::test_network_upgrade_activations(Network::ZcashTestnet)?;
        block.tree_state_checkpoint = Some(zinder_core::CommitmentTreeCheckpoint::new(
            BlockId::new(header.height, header.block_hash),
            u32::try_from(header.block_time)?,
            crate::canonical_store::test_checkpoint_frontiers(&activations, header.height)?,
        ));
        Ok(())
    }
}
