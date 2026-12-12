//! Explicit, writer-only repair of bundled views inside an admitted container.

use super::VIEWS_HEADER;
use super::{
    BUNDLED_CONSUMERS, CHAIN_EVENT_TRANSITION_KEY, ChainEventBatchProgress,
    ChainEventWriteProgress, ConsumerManifestEntry, ManifestAdmission,
    MaterializedViewBlockCheckpoint, MaterializedViewConsumerName, MaterializedViewConsumerSchema,
    MaterializedViewStore, MaterializedViewStoreError, MaterializedViewStoreOptions,
    MaterializedViewStoreTable, ROCKSDB_DEFAULT_COLUMN_FAMILY, column_family_options,
    consumer_schema_manifest_key, consumer_state_key, encode_manifest_entry, event_coverage_key,
    fresh_column_family_names, materialized_view_state_decode_error, take_block_id,
    transition_progress_decode_error, validate_column_family_identity,
};
use crate::{
    ChainEventBlockJoin, MaterializedViewDispatch, MaterializedViewRead,
    bundled_materialized_view_consumer_definitions,
};
use prost::Message as _;
use rust_rocksdb::{IteratorMode, WriteBatch};
use std::{
    collections::{BTreeMap, BTreeSet},
    path::Path,
};
use zinder_core::{BlockHeight, BlockId, wire::decode_rpc_block_hash_hex};
use zinder_proto::v1::explorer::RecentTransactionEntry;
use zinder_store::{CanonicalEventCursor, MIGRATION_JOURNAL_KEY, StoreAdmissionError, StoreHeader};

const REPAIR_V1: &[u8] = b"explorer_view_repair\x01";
pub(super) const REPAIR_TRANSITION: &[u8] = b"\x00\x0arepair_transition";
const SHARED_HEAD: &[u8] = b"\x00\x0bshared_head";

// This floor applies only to the unpublished repair state. A header-only
// reader must refuse it even if it skips the migration journal.
const REPAIR_FLOOR: u16 = 2;

fn guarded_header(original: StoreHeader) -> StoreHeader {
    StoreHeader {
        schema_version: original.schema_version.max(REPAIR_FLOOR),
        compat_floor: REPAIR_FLOOR,
        ..original
    }
}

fn decode_journal(journal: &[u8]) -> Option<(StoreHeader, &[u8])> {
    let [sh, sl, fh, fl, names @ ..] = journal.strip_prefix(REPAIR_V1)? else {
        return None;
    };
    let original = StoreHeader {
        schema_version: u16::from_be_bytes([*sh, *sl]),
        compat_floor: u16::from_be_bytes([*fh, *fl]),
        ..VIEWS_HEADER
    };
    VIEWS_HEADER
        .admit(
            original.identity,
            original.schema_version,
            original.compat_floor,
            false,
        )
        .ok()?;
    Some((original, names))
}

pub(super) fn journal_header(journal: &[u8]) -> Option<StoreHeader> {
    decode_journal(journal).map(|(original, _)| guarded_header(original))
}

/// Names and progress come from the same catch-up so an Explorer call
/// never has to open a second snapshot to explain a refusal.
#[derive(Default)]
pub(super) struct PendingViews {
    pub(super) names: Vec<MaterializedViewConsumerName>,
    heights: Option<(u32, u32)>,
}

impl PendingViews {
    pub(super) fn record_progress(&mut self, progress: &super::MaterializedViewTransitionProgress) {
        self.heights = Some((
            progress.surviving_tip.height.value(),
            progress.target.tip.height.value(),
        ));
    }

    pub(super) fn check_ready(
        &self,
        name: MaterializedViewConsumerName,
    ) -> Result<(), MaterializedViewStoreError> {
        if self.names.contains(&name) {
            let (applied_height, target_height) = self.heights.unzip();
            return Err(MaterializedViewStoreError::ConsumerRebuilding {
                consumer: name.as_str(),
                applied_height,
                target_height,
            });
        }
        Ok(())
    }
}

impl MaterializedViewStore {
    /// Resets missing, incompatible, or out-of-sync bundled views under the primary lock.
    /// Unknown identities and incompatible container headers remain refusals.
    pub fn repair_explorer_views(
        path: impl AsRef<Path>,
        mut options: MaterializedViewStoreOptions,
    ) -> Result<Self, MaterializedViewStoreError> {
        options.consumers = &BUNDLED_CONSUMERS;
        Self::open_primary(path.as_ref(), options, ManifestAdmission::RepairBundled)
    }

    pub(super) fn repair_locked_views(&self) -> Result<(), MaterializedViewStoreError> {
        let schema_version = self.store_format_version()?;
        let recorded = self.read_consumer_manifest()?;
        Self::reject_unknown_consumer_identities(&recorded)?;
        if Self::validate_declared_consumer_schemas(self.consumers, &recorded).is_ok() {
            return validate_column_family_identity(&self.db.cf_names(), self.consumers);
        }
        let original = self.refresh_repair_set()?.unwrap_or(StoreHeader {
            schema_version,
            ..VIEWS_HEADER
        });
        let mut changed = self
            .consumers
            .iter()
            .filter(|schema| {
                self.pending.read().names.contains(&schema.name)
                    || !recorded
                        .get(schema.name.as_str())
                        .is_some_and(|entry| Self::consumer_manifest_is_exact(schema, entry))
            })
            .copied()
            .collect::<Vec<_>>();
        let mut pending = Vec::new();
        let metadata = self.column_family(MaterializedViewStoreTable::ConsumerMetadata)?;
        let chain = self.column_family(MaterializedViewStoreTable::ChainEventCursor)?;
        let mempool = self.column_family(MaterializedViewStoreTable::MempoolEventCursor)?;
        let mut batch = WriteBatch::default();
        // A partial page advances the head before its cursors. Leave its
        // checkpoint and transition record together for the tailer to validate.
        if self
            .get(
                MaterializedViewStoreTable::ConsumerMetadata,
                CHAIN_EVENT_TRANSITION_KEY,
            )?
            .is_none()
        {
            match self.recover_shared_head(&mut changed)? {
                Some(head) => {
                    batch.put_cf(&metadata, SHARED_HEAD, encode_head(head.height, head.hash));
                }
                None => batch.delete_cf(&metadata, SHARED_HEAD),
            }
        }
        for schema in &changed {
            let name = schema.name;
            batch.delete_cf(&chain, name.as_ref());
            batch.delete_cf(&mempool, name.as_ref());
            batch.delete_cf(&metadata, consumer_state_key(name.as_str()));
            batch.delete_cf(&metadata, event_coverage_key(name));
            let payload = encode_manifest_entry(schema.schema_version, schema.column_families)
                .map_err(|reason| MaterializedViewStoreError::ConsumerManifest {
                    operation: "repair_manifest",
                    reason,
                })?;
            batch.put_cf(
                &metadata,
                consumer_schema_manifest_key(name.as_str()),
                payload,
            );
            if follows_blocks(name) {
                pending.push(name.as_str());
            }
        }
        // Until this final batch commits, the old manifest still selects the
        // same repair set after a crash between column-family operations.
        batch.delete_cf(&metadata, REPAIR_TRANSITION);
        if pending.is_empty() {
            original.initialize(&mut batch);
            batch.delete(MIGRATION_JOURNAL_KEY);
        }
        self.replace_changed_families(&recorded, &changed, &pending, original)?;
        super::crash_point("materialized_view.repair.before_commit");
        self.write_batch(&batch)?;
        super::crash_point("materialized_view.repair.after_commit");
        self.validate_consumer_schemas()
    }

    // SDK page writes can advance the shared head for only a subset of views.
    // Keep the earliest group in replay without applying its events over later rows.
    fn recover_shared_head(
        &self,
        changed: &mut Vec<MaterializedViewConsumerSchema>,
    ) -> Result<Option<BlockId>, MaterializedViewStoreError> {
        let mut positions = Vec::new();
        for schema in self.consumers {
            if changed.contains(schema) || !follows_blocks(schema.name) {
                continue;
            }
            let sequence = self
                .get_chain_event_cursor(schema.name)?
                .as_deref()
                .map(CanonicalEventCursor::from_persisted)
                .transpose()
                .map_err(|_| materialized_view_state_decode_error("invalid surviving view cursor"))?
                .map(CanonicalEventCursor::event_sequence);
            positions.push((*schema, sequence));
        }
        let recorded = self.replay_head()?;
        let Some(earliest) = positions.iter().map(|(_, sequence)| *sequence).min() else {
            return Ok(recorded);
        };
        let mut head = None;
        for &(schema, sequence) in &positions {
            if sequence != earliest {
                continue;
            }
            if let Some(tip) = self.consumer_tip(schema.name)? {
                if head.is_some_and(|previous| previous != tip) {
                    changed.extend(positions.iter().map(|(schema, _)| *schema));
                    return Ok(None);
                }
                head = Some(tip);
            }
        }
        // A shared page can be the only tip evidence for consumers without
        // their own checkpoints. It cannot attest an earlier cursor group.
        if head.is_none() && positions.iter().all(|(_, sequence)| *sequence == earliest) {
            head = recorded;
        }
        // A fresh view has neither a cursor nor a tip. An advanced cursor
        // without any corresponding tip cannot attest a replay position.
        let cursor_without_tip = matches!((earliest, head), (Some(_), None));
        for (schema, sequence) in positions {
            if sequence != earliest || cursor_without_tip {
                changed.push(schema);
            }
        }
        Ok(head)
    }

    fn consumer_tip(
        &self,
        name: MaterializedViewConsumerName,
    ) -> Result<Option<BlockId>, MaterializedViewStoreError> {
        if let Some(state) = self.consumer_state(name)? {
            return Ok(Some(BlockId::new(state.tip_height, state.tip_hash)));
        }
        // Summaries sort oldest first. Recent transactions sort newest first,
        // with the coinbase at position zero of every materialized block.
        let invalid = || materialized_view_state_decode_error("invalid block view tip row");
        let (height, hash) = match name {
            crate::BLOCK_SUMMARY_CONSUMER_NAME => {
                let Some((key, bytes)) =
                    self.last_consumer_entry(crate::BLOCK_SUMMARY_COLUMN_FAMILY)?
                else {
                    return Ok(None);
                };
                let summary = crate::decode_stored_record(&bytes)
                    .map_err(|_| invalid())?
                    .summary
                    .ok_or_else(invalid)?;
                let height = BlockHeight::new(summary.block_height);
                if key != crate::BlockSummaryConsumer::key_for_height(height) {
                    return Err(invalid());
                }
                (height, summary.block_hash)
            }
            crate::RECENT_TRANSACTIONS_CONSUMER_NAME => {
                let (_settled, reader) = self.reader()?;
                let Some((key, bytes)) = reader.consumer_edge_entry(
                    crate::RECENT_TRANSACTIONS_COLUMN_FAMILY,
                    IteratorMode::Start,
                    "first_entry",
                )?
                else {
                    return Ok(None);
                };
                let entry =
                    RecentTransactionEntry::decode(bytes.as_slice()).map_err(|_| invalid())?;
                let height = BlockHeight::new(entry.block_height);
                if key != crate::RecentTransactionsConsumer::key_for_row(height, 0) {
                    return Err(invalid());
                }
                (height, entry.block_hash)
            }
            _ => return Ok(None),
        };
        let hash = decode_rpc_block_hash_hex(&hash).map_err(|_| invalid())?;
        Ok(Some(BlockId::new(height, hash)))
    }

    /// Resets a displaced repair page without touching shared replay or its readers.
    /// Returns false for a shared transition, which still requires terminal handling.
    pub fn restart_displaced_repair(&self) -> Result<bool, MaterializedViewStoreError> {
        if !self.repair || !self.repair_pending() {
            return Ok(false);
        }
        let metadata = self.column_family(MaterializedViewStoreTable::ConsumerMetadata)?;
        let chain = self.column_family(MaterializedViewStoreTable::ChainEventCursor)?;
        let mempool = self.column_family(MaterializedViewStoreTable::MempoolEventCursor)?;
        let mut batch = WriteBatch::default();
        for schema in self
            .consumers
            .iter()
            .filter(|schema| self.has_consumer(schema.name))
        {
            let name = schema.name;
            batch.delete_cf(&chain, name.as_ref());
            batch.delete_cf(&mempool, name.as_ref());
            batch.delete_cf(&metadata, consumer_state_key(name.as_str()));
            batch.delete_cf(&metadata, event_coverage_key(name));
            for family in schema.column_families {
                let cf = self.consumer_column_family(family)?;
                let mut rows = self.db.raw_iterator_cf(&cf);
                rows.seek_to_last();
                rows.status()
                    .map_err(|source| MaterializedViewStoreError::Open {
                        path: self.storage_path.clone(),
                        source,
                    })?;
                if let Some(last) = rows.key() {
                    // Range tombstones exclude their upper bound.
                    if !last.is_empty() {
                        batch.delete_range_cf(&cf, b"".as_slice(), last);
                    }
                    batch.delete_cf(&cf, last);
                }
            }
        }
        batch.delete_cf(&metadata, REPAIR_TRANSITION);
        self.write_batch(&batch)?;
        self.pending.write().heights = None;
        Ok(true)
    }

    fn replace_changed_families(
        &self,
        recorded: &BTreeMap<String, ConsumerManifestEntry>,
        changed: &[MaterializedViewConsumerSchema],
        pending: &[&str],
        original: StoreHeader,
    ) -> Result<(), MaterializedViewStoreError> {
        let mut replace = BTreeSet::new();
        for schema in changed {
            replace.extend(schema.column_families.iter().copied());
            if let Some(old) = recorded.get(schema.name.as_str()) {
                replace.extend(old.column_families.iter().map(String::as_str));
            }
        }
        let protected = self
            .consumers
            .iter()
            .filter(|schema| !changed.contains(schema))
            .copied()
            .collect::<Vec<_>>();
        let mut keep = fresh_column_family_names(&protected);
        keep.push(ROCKSDB_DEFAULT_COLUMN_FAMILY.to_owned());
        let existing = self.db.cf_names();
        if keep
            .iter()
            .any(|name| !existing.contains(name) || replace.contains(name.as_str()))
            || existing
                .iter()
                .any(|name| !keep.contains(name) && !replace.contains(name.as_str()))
        {
            return Err(MaterializedViewStoreError::ColumnFamilyIdentityMismatch {
                persisted: existing,
                expected: fresh_column_family_names(self.consumers),
            });
        }
        // Fence readers that do not understand scoped repairs before the first
        // destructive change, even when normal replay uses an unsynced WAL.
        let mut journal = WriteBatch::default();
        guarded_header(original).initialize(&mut journal);
        journal.put(
            MIGRATION_JOURNAL_KEY,
            [
                REPAIR_V1,
                &original.schema_version.to_be_bytes(),
                &original.compat_floor.to_be_bytes(),
                pending.join("\n").as_bytes(),
            ]
            .concat(),
        );
        self.write_batch(&journal)?;
        self.flush_wal_to_disk()?;
        super::crash_point("materialized_view.repair.journal_synced");
        let open_error = |source| MaterializedViewStoreError::Open {
            path: self.storage_path.clone(),
            source,
        };
        for name in replace {
            if self.db.cf_handle(name).is_some() {
                self.db.drop_cf(name).map_err(open_error)?;
                super::crash_point("materialized_view.repair.after_drop");
            }
        }
        let names = changed
            .iter()
            .flat_map(|schema| schema.column_families.iter().copied())
            .collect::<Vec<_>>();
        if !names.is_empty() {
            super::crash_point("materialized_view.repair.before_create");
            self.db
                .create_cfs(
                    names,
                    &column_family_options(&self.block_cache, self.rocksdb_resource_budget),
                )
                .map_err(open_error)?;
            super::crash_point("materialized_view.repair.after_create");
        }
        validate_column_family_identity(&self.db.cf_names(), self.consumers)
    }

    fn repair_journal(&self) -> Result<Option<Vec<u8>>, MaterializedViewStoreError> {
        self.db
            .get(MIGRATION_JOURNAL_KEY)
            .map_err(|source| MaterializedViewStoreError::Open {
                path: self.storage_path.clone(),
                source,
            })
    }

    pub(super) fn refresh_repair_set(
        &self,
    ) -> Result<Option<StoreHeader>, MaterializedViewStoreError> {
        let Some(journal) = self.repair_journal()? else {
            *self.pending.write() = PendingViews::default();
            return Ok(None);
        };
        let (original, bytes) =
            decode_journal(&journal).ok_or(StoreAdmissionError::MigrationInProgress)?;
        let names = std::str::from_utf8(bytes)
            .map_err(|_| materialized_view_state_decode_error("invalid view repair set"))?;
        let names = names
            .lines()
            .map(|name| {
                self.consumers
                    .iter()
                    .find(|schema| schema.name.as_str() == name && follows_blocks(schema.name))
                    .map(|schema| schema.name)
                    .ok_or_else(|| {
                        materialized_view_state_decode_error("unknown view under repair")
                    })
            })
            .collect::<Result<Vec<_>, _>>()?;
        let mut pending = PendingViews {
            names,
            heights: None,
        };
        if let Some(record) = self.get(
            MaterializedViewStoreTable::ConsumerMetadata,
            REPAIR_TRANSITION,
        )? {
            pending.record_progress(&super::decode_transition_progress(&record)?);
        }
        *self.pending.write() = pending;
        Ok(Some(original))
    }

    /// Returns only the block consumers rebuilding from canonical history.
    /// Their progress is independent until the final page joins shared replay.
    #[must_use]
    pub fn rebuilding_views(&self) -> Option<Self> {
        (!self.is_secondary && !self.repair && !self.pending.read().names.is_empty()).then(|| {
            Self {
                repair: true,
                ..self.clone()
            }
        })
    }

    /// Whether this handle replays only the pending group.
    #[must_use]
    pub const fn is_repairing_views(&self) -> bool {
        self.repair
    }

    /// Reports whether a subset of block views is still catching up.
    #[must_use]
    pub fn repair_pending(&self) -> bool {
        !self.pending.read().names.is_empty()
    }

    pub(super) fn transition_key(&self) -> &'static [u8] {
        if self.repair {
            REPAIR_TRANSITION
        } else {
            CHAIN_EVENT_TRANSITION_KEY
        }
    }

    /// Returns the applied head for the selected replay group. The shared
    /// checkpoint survives replacement of the outpoint-spend view itself.
    pub fn replay_head(&self) -> Result<Option<BlockId>, MaterializedViewStoreError> {
        if self.repair {
            return Ok(self
                .chain_event_transition()?
                .map(|progress| progress.surviving_tip));
        }
        self.get(MaterializedViewStoreTable::ConsumerMetadata, SHARED_HEAD)?
            .map(|bytes| match take_block_id(&bytes)? {
                (head, []) => Ok(head),
                _ => Err(transition_progress_decode_error(
                    "invalid shared replay head",
                )),
            })
            .transpose()
    }

    pub(super) fn stage_replay_head(
        &self,
        batch: &mut WriteBatch,
        checkpoint: MaterializedViewBlockCheckpoint<'_>,
        progress: ChainEventBatchProgress<'_>,
    ) -> Result<(), MaterializedViewStoreError> {
        let ChainEventBatchProgress::Page(page) = progress else {
            return Ok(());
        };
        let metadata = self.column_family(MaterializedViewStoreTable::ConsumerMetadata)?;
        if self.repair {
            if matches!(page, ChainEventWriteProgress::Complete) {
                let (original, _) = self
                    .repair_journal()?
                    .as_deref()
                    .and_then(decode_journal)
                    .ok_or(StoreAdmissionError::MigrationInProgress)?;
                original.initialize(batch);
                batch.delete(MIGRATION_JOURNAL_KEY);
            }
        } else if let (Some(height), Some(hash)) = (checkpoint.tip_height, checkpoint.tip_hash) {
            batch.put_cf(&metadata, SHARED_HEAD, encode_head(height, hash));
        }
        Ok(())
    }
}

fn encode_head(height: zinder_core::BlockHeight, hash: zinder_core::BlockHash) -> [u8; 36] {
    let mut bytes = [0; 36];
    bytes[..4].copy_from_slice(&height.value().to_be_bytes());
    bytes[4..].copy_from_slice(&hash.as_bytes());
    bytes
}

fn follows_blocks(name: MaterializedViewConsumerName) -> bool {
    bundled_materialized_view_consumer_definitions()
        .iter()
        .any(|definition| {
            definition.schema.name == name
                && matches!(
                    definition.dispatch,
                    MaterializedViewDispatch::ChainEventBlocks {
                        join: ChainEventBlockJoin::Replay | ChainEventBlockJoin::CanonicalBackfill,
                        ..
                    }
                )
        })
}

#[cfg(all(test, unix))]
mod tests {
    use super::*;
    use zinder_store::RocksDbResourceBudget;
    use zinder_testkit::process_crash;

    #[test]
    fn partial_manifest_recovers_head_from_a_surviving_block_view() -> eyre::Result<()> {
        let dir = tempfile::tempdir()?;
        let options = MaterializedViewStoreOptions {
            rocksdb_resource_budget: RocksDbResourceBudget::for_local_tests(),
            ..Default::default()
        };
        let original = MaterializedViewStore::open(
            dir.path(),
            MaterializedViewStoreOptions {
                consumers: &[crate::BLOCK_SUMMARY_SCHEMA],
                ..options
            },
        )?;
        let state = super::super::MaterializedViewState {
            chain_epoch_id: zinder_core::ChainEpochId::new(1),
            tip_height: zinder_core::BlockHeight::new(8),
            tip_hash: zinder_core::BlockHash::from_bytes([7; 32]),
            revision: 1,
            coverage: None,
        };
        original.put_consumer_state(crate::BLOCK_SUMMARY_CONSUMER_NAME, state)?;
        assert!(original.replay_head()?.is_none());
        drop(original);
        let writer = MaterializedViewStore::repair_explorer_views(dir.path(), options)?;
        assert!(writer.repair_pending());
        assert_eq!(
            writer.replay_head()?,
            Some(BlockId::new(state.tip_height, state.tip_hash))
        );
        assert_eq!(
            writer.consumer_state(crate::BLOCK_SUMMARY_CONSUMER_NAME)?,
            Some(state)
        );
        Ok(())
    }

    #[test]
    fn repair_journal_fences_the_preceding_reader_before_replacement() -> eyre::Result<()> {
        let options = MaterializedViewStoreOptions {
            rocksdb_resource_budget: RocksDbResourceBudget::for_local_tests(),
            ..Default::default()
        };
        if let Some(child) = process_crash::crash_child() {
            MaterializedViewStore::repair_explorer_views(child.store_path(), options)?;
            return Err(eyre::eyre!("repair returned before the crash point"));
        }

        let dir = tempfile::tempdir()?;
        let root = dir.path();
        let original = MaterializedViewStore::open(
            root,
            MaterializedViewStoreOptions {
                consumers: &[crate::TRANSPARENT_OUTPOINT_SPEND_SCHEMA],
                ..options
            },
        )?;
        let families = original.db.cf_names();
        drop(original);
        process_crash::run_crash_child(
            "store::repair::tests::repair_journal_fences_the_preceding_reader_before_replacement",
            root,
            "materialized_view.repair.journal_synced",
        )?;
        let probe = zinder_store::open_bounded_rocksdb_read_only_probe(
            root,
            &families,
            options.rocksdb_resource_budget,
        )?;
        let guarded = probe
            .db
            .get(zinder_store::STORE_HEADER_KEY)?
            .ok_or_else(|| eyre::eyre!("missing repair header"))?;
        let (identity, versions) = guarded.split_at(VIEWS_HEADER.identity.len());
        let [sh, sl, fh, fl] = versions else {
            return Err(eyre::eyre!("invalid repair header"));
        };
        let schema = u16::from_be_bytes([*sh, *sl]);
        let floor = u16::from_be_bytes([*fh, *fl]);
        assert_eq!((schema, floor), (2, 2));
        assert_eq!(
            VIEWS_HEADER.admit(identity, schema, floor, false),
            Err(StoreAdmissionError::StoreNewerThanBinary)
        );
        let previous =
            VIEWS_HEADER.admit_rocksdb(&probe.db, |source| MaterializedViewStoreError::Open {
                path: root.to_owned(),
                source,
            });
        assert!(matches!(
            previous,
            Err(MaterializedViewStoreError::Header(
                StoreAdmissionError::MigrationInProgress
            ))
        ));
        drop(probe);

        let writer = MaterializedViewStore::repair_explorer_views(root, options)?;
        assert!(writer.repair_pending());
        assert!(writer.has_consumer(crate::TRANSPARENT_OUTPOINT_SPEND_CONSUMER_NAME));
        assert!(!writer.has_consumer(crate::BLOCK_SUMMARY_CONSUMER_NAME));

        let mut mismatch = WriteBatch::default();
        VIEWS_HEADER.initialize(&mut mismatch);
        writer.write_batch(&mismatch)?;
        assert!(matches!(
            writer.store_format_version(),
            Err(MaterializedViewStoreError::Header(
                StoreAdmissionError::MigrationInProgress
            ))
        ));
        Ok(())
    }

    #[test]
    fn repair_restores_the_original_header_only_with_the_completed_replay() -> eyre::Result<()> {
        let options = MaterializedViewStoreOptions {
            rocksdb_resource_budget: RocksDbResourceBudget::for_local_tests(),
            ..Default::default()
        };
        for version in [1, 3] {
            let dir = tempfile::tempdir()?;
            seed_view_replacements(dir.path(), options)?;
            let original = MaterializedViewStore::open(
                dir.path(),
                MaterializedViewStoreOptions {
                    consumers: INTERRUPTED_VIEWS,
                    ..options
                },
            )?;
            let mut batch = WriteBatch::default();
            zinder_store::StoreHeader {
                schema_version: version,
                ..VIEWS_HEADER
            }
            .initialize(&mut batch);
            original.write_batch(&batch)?;
            let before = original.db.get(zinder_store::STORE_HEADER_KEY)?;
            drop(original);

            let writer = MaterializedViewStore::repair_explorer_views(dir.path(), options)?;
            let guarded = writer
                .db
                .get(zinder_store::STORE_HEADER_KEY)?
                .ok_or_else(|| eyre::eyre!("missing guarded header"))?;
            assert_eq!(
                &guarded[VIEWS_HEADER.identity.len()..],
                &[0, u8::try_from(version.max(2))?, 0, 2]
            );
            drop(writer);
            let resumed = MaterializedViewStore::open_explorer_views(dir.path(), options)?;
            let group = resumed
                .rebuilding_views()
                .ok_or_else(|| eyre::eyre!("missing repair"))?;
            commit_final_page(&group)?;
            assert_eq!(resumed.db.get(zinder_store::STORE_HEADER_KEY)?, before);
            assert!(resumed.db.get(MIGRATION_JOURNAL_KEY)?.is_none());
            assert_eq!(resumed.store_format_version()?, version);
        }
        Ok(())
    }

    const INTERRUPTED_VIEWS: &[MaterializedViewConsumerSchema] = &[
        crate::REORG_INCIDENTS_SCHEMA,
        MaterializedViewConsumerSchema {
            schema_version: 0,
            ..crate::BLOCK_SUMMARY_SCHEMA
        },
        MaterializedViewConsumerSchema {
            schema_version: 0,
            ..crate::RECENT_TRANSACTIONS_SCHEMA
        },
    ];

    fn seed_view_replacements(
        path: &Path,
        options: MaterializedViewStoreOptions,
    ) -> eyre::Result<()> {
        let original = MaterializedViewStore::open(
            path,
            MaterializedViewStoreOptions {
                consumers: INTERRUPTED_VIEWS,
                ..options
            },
        )?;
        let kept = crate::REORG_INCIDENTS_CONSUMER_NAME;
        original.put_consumer(crate::REORG_INCIDENTS_COLUMN_FAMILY, b"k", b"incident")?;
        original.put_chain_event_cursor(kept, b"saved")?;
        let replaced = &INTERRUPTED_VIEWS[1..];
        for schema in replaced {
            original.put_chain_event_cursor(schema.name, b"obsolete")?;
            for family in schema.column_families {
                original.put_consumer(family, b"k", b"obsolete")?;
            }
        }
        Ok(())
    }

    #[test]
    fn view_repair_preserves_matching_rows_and_resumes_across_process_abort() -> eyre::Result<()> {
        let options = MaterializedViewStoreOptions {
            rocksdb_resource_budget: RocksDbResourceBudget::for_local_tests(),
            ..Default::default()
        };
        if let Some(child) = process_crash::crash_child() {
            MaterializedViewStore::repair_explorer_views(child.store_path(), options)?;
            return Err(eyre::eyre!("repair returned before the crash point"));
        }
        for point in [
            "materialized_view.repair.journal_synced",
            "materialized_view.repair.after_drop",
            "materialized_view.repair.before_create",
            "materialized_view.repair.after_create",
            "materialized_view.repair.before_commit",
            "materialized_view.repair.after_commit",
        ] {
            let dir = tempfile::tempdir()?;
            seed_view_replacements(dir.path(), options)?;
            let kept = crate::REORG_INCIDENTS_CONSUMER_NAME;
            let replaced = &INTERRUPTED_VIEWS[1..];
            process_crash::run_crash_child(
                "store::repair::tests::view_repair_preserves_matching_rows_and_resumes_across_process_abort",
                dir.path(),
                point,
            )?;
            let writer = if point == "materialized_view.repair.after_commit" {
                MaterializedViewStore::open_explorer_views(dir.path(), options)?
            } else {
                MaterializedViewStore::repair_explorer_views(dir.path(), options)?
            };
            assert_eq!(
                writer
                    .get_consumer(crate::REORG_INCIDENTS_COLUMN_FAMILY, b"k")?
                    .as_deref(),
                Some(b"incident".as_slice())
            );
            assert_eq!(
                writer.get_chain_event_cursor(kept)?.as_deref(),
                Some(b"saved".as_slice())
            );
            let repair = writer
                .rebuilding_views()
                .ok_or_else(|| eyre::eyre!("missing repair after {point}"))?;
            for schema in replaced {
                assert!(repair.get_chain_event_cursor(schema.name)?.is_none());
                for family in schema.column_families {
                    assert!(repair.get_consumer(family, b"k")?.is_none());
                }
            }
            commit_final_page(&repair)?;
            drop(repair);
            drop(writer);
            let reader = MaterializedViewStore::open_explorer_views(dir.path(), options)?;
            assert!(!reader.repair_pending());
            for schema in replaced {
                assert_eq!(
                    reader.get_chain_event_cursor(schema.name)?.as_deref(),
                    Some(b"replayed".as_slice())
                );
            }
            assert_eq!(
                reader.get_chain_event_cursor(kept)?.as_deref(),
                Some(b"saved".as_slice())
            );
        }
        Ok(())
    }

    fn commit_final_page(repair: &MaterializedViewStore) -> eyre::Result<()> {
        let epoch = zinder_testkit::ChainFixture::new(zinder_core::Network::ZcashRegtest)
            .extend_blocks(1)
            .chain_epoch(zinder_core::ChainEpochId::new(1))
            .ok_or_else(|| eyre::eyre!("empty fixture"))?;
        let event = zinder_store::ChainEvent::ChainCommitted {
            committed: zinder_store::ChainEpochCommitted {
                chain_epoch: epoch,
                block_range: zinder_core::BlockHeightRange::inclusive(
                    epoch.visible_tip_height,
                    epoch.visible_tip_height,
                ),
            },
        };
        let mut batch = WriteBatch::default();
        for name in repair.chain_event_consumer_names() {
            repair.stage_chain_event_cursor(&mut batch, name, b"replayed")?;
        }
        repair.commit_chain_event_batch(
            &mut batch,
            MaterializedViewBlockCheckpoint {
                chain_epoch: epoch,
                chain_event: &event,
                tip_height: Some(epoch.visible_tip_height),
                tip_hash: Some(epoch.visible_tip_hash),
            },
            ChainEventBatchProgress::Page(ChainEventWriteProgress::Complete),
        )?;
        Ok(())
    }

    #[test]
    fn an_unknown_repair_journal_still_fences_a_repair_aware_reader() -> eyre::Result<()> {
        let dir = tempfile::tempdir()?;
        let options = MaterializedViewStoreOptions {
            rocksdb_resource_budget: RocksDbResourceBudget::for_local_tests(),
            ..Default::default()
        };
        let writer = MaterializedViewStore::open_explorer_views(dir.path(), options)?;
        let mut batch = WriteBatch::default();
        batch.put(
            MIGRATION_JOURNAL_KEY,
            b"explorer_view_repair\x02block_summary",
        );
        writer.write_batch(&batch)?;
        drop(writer);
        assert!(matches!(
            MaterializedViewStore::repair_explorer_views(dir.path(), options),
            Err(MaterializedViewStoreError::Header(
                StoreAdmissionError::MigrationInProgress
            ))
        ));
        Ok(())
    }
}
