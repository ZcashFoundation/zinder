//! Explicit, writer-only repair of bundled views inside an admitted container.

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
use rust_rocksdb::WriteBatch;
use std::{
    collections::{BTreeMap, BTreeSet},
    path::Path,
};
use zinder_core::BlockId;

const REPAIR_SET: &[u8] = b"\x00\x09repair_set";
const REPAIR_TRANSITION: &[u8] = b"\x00\x0arepair_transition";
const SHARED_HEAD: &[u8] = b"\x00\x0bshared_head";

impl MaterializedViewStore {
    /// Resets only missing or incompatible bundled views under the primary lock.
    /// Unknown identities and incompatible container headers remain refusals.
    pub fn repair_explorer_views(
        path: impl AsRef<Path>,
        mut options: MaterializedViewStoreOptions,
    ) -> Result<Self, MaterializedViewStoreError> {
        options.consumers = &BUNDLED_CONSUMERS;
        Self::open_primary(path.as_ref(), options, ManifestAdmission::RepairBundled)
    }

    pub(super) fn repair_locked_views(&self) -> Result<(), MaterializedViewStoreError> {
        self.store_format_version()?;
        let recorded = self.read_consumer_manifest()?;
        Self::reject_unknown_consumer_identities(&recorded)?;
        if Self::validate_declared_consumer_schemas(self.consumers, &recorded).is_ok() {
            return validate_column_family_identity(&self.db.cf_names(), self.consumers);
        }
        self.refresh_repair_set()?;
        let changed = self
            .consumers
            .iter()
            .filter(|schema| {
                self.pending.read().contains(&schema.name)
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
        if self.replay_head()?.is_none()
            && let Some(state) =
                self.consumer_state(crate::TRANSPARENT_OUTPOINT_SPEND_CONSUMER_NAME)?
        {
            batch.put_cf(
                &metadata,
                SHARED_HEAD,
                encode_head(state.tip_height, state.tip_hash),
            );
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
        batch.put_cf(&metadata, REPAIR_SET, pending.join("\n").as_bytes());
        self.replace_changed_families(&recorded, &changed)?;
        self.write_batch(&batch)?;
        self.validate_consumer_schemas()
    }

    fn replace_changed_families(
        &self,
        recorded: &BTreeMap<String, ConsumerManifestEntry>,
        changed: &[MaterializedViewConsumerSchema],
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
        let open_error = |source| MaterializedViewStoreError::Open {
            path: self.storage_path.clone(),
            source,
        };
        for name in replace {
            if self.db.cf_handle(name).is_some() {
                self.db.drop_cf(name).map_err(open_error)?;
            }
        }
        let names = changed
            .iter()
            .flat_map(|schema| schema.column_families.iter().copied())
            .collect::<Vec<_>>();
        if !names.is_empty() {
            self.db
                .create_cfs(
                    names,
                    &column_family_options(&self.block_cache, self.rocksdb_resource_budget),
                )
                .map_err(open_error)?;
        }
        validate_column_family_identity(&self.db.cf_names(), self.consumers)
    }

    pub(super) fn refresh_repair_set(&self) -> Result<(), MaterializedViewStoreError> {
        let bytes = self
            .get(MaterializedViewStoreTable::ConsumerMetadata, REPAIR_SET)?
            .unwrap_or_default();
        let names = std::str::from_utf8(&bytes)
            .map_err(|_| materialized_view_state_decode_error("invalid view repair set"))?;
        let pending = names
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
        *self.pending.write() = pending;
        Ok(())
    }

    /// Returns only the block consumers rebuilding from canonical history.
    /// Their progress is independent until the final page joins shared replay.
    #[must_use]
    pub fn rebuilding_views(&self) -> Option<Self> {
        (!self.is_secondary && !self.repair && !self.pending.read().is_empty()).then(|| Self {
            repair: true,
            ..self.clone()
        })
    }

    /// Reports whether a subset of block views is still catching up.
    #[must_use]
    pub fn repair_pending(&self) -> bool {
        !self.pending.read().is_empty()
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
                batch.delete_cf(&metadata, REPAIR_SET);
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
