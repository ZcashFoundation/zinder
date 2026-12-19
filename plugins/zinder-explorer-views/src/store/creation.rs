//! Creation of the view store's `RocksDB` directory.
//!
//! Creating a store records an unfinished header before `RocksDB` creates a
//! file, and the finished one only once the column families and the consumer
//! manifest are durable. A store whose header is unfinished therefore holds
//! nothing to keep, and its next writer starts over.

use std::{
    fs::{self, File, TryLockError},
    io,
    path::{Path, PathBuf},
};

use rust_rocksdb::{WriteBatch, WriteOptions};
use zinder_core::Network;
use zinder_store::{
    RocksDbOpenRole,
    header_admission::HeaderAdmissionError,
    open_bounded_rocksdb,
    schema_admission::StoreHeader,
    store_header_file::{Rebuild, STORE_HEADER_FILE_NAME, StoreLocationError},
};

use super::{
    MaterializedViewStoreOptions, MaterializedViewStoreTable, column_family_options,
    consumer_schema_manifest_key, encode_manifest_entry, fresh_column_family_names,
    schema_open::{owed_header, record},
};
use crate::error::{MaterializedViewStoreColumnFamily, MaterializedViewStoreError};

/// Creates the store at `path` unless a finished one is already there.
pub(super) fn create_if_missing(
    path: &Path,
    options: MaterializedViewStoreOptions,
) -> Result<(), MaterializedViewStoreError> {
    let Some(creation) = StoreCreation::claim(path, options.network)? else {
        return Ok(());
    };
    create_empty_store(path, options)?;
    creation.finish()
}

/// One writer's claim on a location that holds no finished store.
///
/// `RocksDB` has no lock before it opens the store, so the claim is an
/// operating-system lock on the store directory itself. It leaves no file
/// behind, works when the directory is a mount point, and ends with the
/// process.
#[derive(Debug)]
struct StoreCreation {
    path: PathBuf,
    header: StoreHeader,
    _directory_lock: File,
}

impl StoreCreation {
    /// Claims `path` and leaves nothing in it but an unfinished header.
    ///
    /// Returns `None` when a finished store is already there. A location that
    /// another process is creating, or that this binary does not own, is an
    /// error, and is not changed.
    fn claim(path: &Path, network: Network) -> Result<Option<Self>, MaterializedViewStoreError> {
        if owed_header(path, network)?.is_none() {
            return Ok(None);
        }
        create_directory(path)?;
        let directory_lock = lock_directory(path)?;
        // Another writer can have finished a store since the first read.
        let Some(header) = owed_header(path, network)? else {
            return Ok(None);
        };
        record(path, header, Rebuild::Unfinished)?;
        remove_unfinished_files(path).map_err(|source| location_error(path, source))?;
        Ok(Some(Self {
            path: path.to_path_buf(),
            header,
            _directory_lock: directory_lock,
        }))
    }

    /// Records that the store exists. Its contents must be durable already.
    fn finish(self) -> Result<(), MaterializedViewStoreError> {
        record(&self.path, self.header, Rebuild::Finished)
    }
}

/// Creates the database of a claimed store: every column family, and the full
/// consumer manifest. Both are durable, and the database is closed, when this
/// returns.
fn create_empty_store(
    path: &Path,
    options: MaterializedViewStoreOptions,
) -> Result<(), MaterializedViewStoreError> {
    let open_error = |source| MaterializedViewStoreError::Open {
        path: path.to_path_buf(),
        source,
    };
    let bounded_open = open_bounded_rocksdb(
        RocksDbOpenRole::Primary { path },
        options.rocksdb_resource_budget,
        |_, _| Vec::new(),
    )
    .map_err(open_error)?;
    let db = bounded_open.db;
    // One call creates every family and persists the options once, instead of
    // once per family.
    db.create_cfs(
        fresh_column_family_names(options.consumers),
        &column_family_options(&bounded_open.block_cache, options.rocksdb_resource_budget),
    )
    .map_err(open_error)?;
    let metadata = db
        .cf_handle(MaterializedViewStoreTable::ConsumerMetadata.column_family_name())
        .ok_or(MaterializedViewStoreError::ColumnFamilyMissing {
            column_family: MaterializedViewStoreColumnFamily::ConsumerMetadata,
        })?;
    let mut manifest = WriteBatch::default();
    for consumer in options.consumers {
        let payload = encode_manifest_entry(consumer.schema_version, consumer.column_families)
            .map_err(|reason| MaterializedViewStoreError::ConsumerManifest {
                operation: "encode_manifest_entry",
                reason,
            })?;
        manifest.put_cf(
            &metadata,
            consumer_schema_manifest_key(consumer.name.as_str()),
            payload,
        );
    }
    let mut synced = WriteOptions::default();
    synced.set_sync(true);
    db.write_opt(&manifest, &synced)
        .map_err(|source| MaterializedViewStoreError::Operation {
            operation: "create_manifest",
            column_family: MaterializedViewStoreColumnFamily::ConsumerMetadata,
            source,
        })
}

fn create_directory(path: &Path) -> Result<(), MaterializedViewStoreError> {
    if path.is_dir() {
        return Ok(());
    }
    let parent = path
        .parent()
        .filter(|parent| !parent.as_os_str().is_empty())
        .unwrap_or_else(|| Path::new("."));
    fs::create_dir_all(path)
        .and_then(|()| File::open(parent)?.sync_all())
        .map_err(|source| location_error(path, source))
}

fn lock_directory(path: &Path) -> Result<File, MaterializedViewStoreError> {
    let directory = File::open(path).map_err(|source| location_error(path, source))?;
    match directory.try_lock() {
        Ok(()) => Ok(directory),
        Err(TryLockError::WouldBlock) => Err(location_error(
            path,
            io::Error::new(
                io::ErrorKind::WouldBlock,
                "another process is creating this materialized-view store",
            ),
        )),
        Err(TryLockError::Error(source)) => Err(location_error(path, source)),
    }
}

fn remove_unfinished_files(path: &Path) -> io::Result<()> {
    for entry in fs::read_dir(path)? {
        let entry = entry?;
        if entry.file_name() == STORE_HEADER_FILE_NAME {
            continue;
        }
        if entry.file_type()?.is_dir() {
            fs::remove_dir_all(entry.path())?;
        } else {
            fs::remove_file(entry.path())?;
        }
    }
    Ok(())
}

fn location_error(path: &Path, source: io::Error) -> MaterializedViewStoreError {
    HeaderAdmissionError::from(StoreLocationError {
        path: path.to_path_buf(),
        source,
    })
    .into()
}

#[cfg(test)]
mod tests {
    use std::{collections::BTreeSet, ffi::OsString, fs, io, path::Path};

    use eyre::Result;
    use zinder_core::Network;
    use zinder_store::{
        header_admission::HeaderAdmissionError, store_header_file::STORE_HEADER_FILE_NAME,
    };

    use super::{StoreCreation, create_empty_store};
    use crate::{
        error::MaterializedViewStoreError,
        store::{MaterializedViewRead as _, MaterializedViewStore, MaterializedViewStoreOptions},
    };

    const NETWORK: Network = Network::ZcashRegtest;
    const CURSOR_OWNER: crate::MaterializedViewConsumerName = crate::BLOCK_SUMMARY_CONSUMER_NAME;

    fn options() -> MaterializedViewStoreOptions {
        MaterializedViewStoreOptions::new(NETWORK)
    }

    fn claim(path: &Path) -> Result<StoreCreation> {
        StoreCreation::claim(path, NETWORK)?
            .ok_or_else(|| eyre::eyre!("the location already holds a store"))
    }

    fn file_names(path: &Path) -> io::Result<BTreeSet<OsString>> {
        fs::read_dir(path)?
            .map(|entry| entry.map(|entry| entry.file_name()))
            .collect()
    }

    #[test]
    fn an_interrupted_creation_is_hidden_from_readers_and_restarted_by_a_writer() -> Result<()> {
        let directory = tempfile::tempdir()?;
        let path = directory.path().join("views");
        let interrupted = claim(&path)?;
        create_empty_store(
            &path,
            MaterializedViewStoreOptions {
                consumers: MaterializedViewStore::bundled_consumers(),
                ..options()
            },
        )?;
        fs::create_dir(path.join("partial"))?;
        drop(interrupted);

        assert!(!MaterializedViewStore::exists_at_path(&path, NETWORK)?);
        assert!(matches!(
            MaterializedViewStore::open_secondary(
                &path,
                directory.path().join("secondary"),
                options(),
            ),
            Err(MaterializedViewStoreError::StoreNotReady { .. })
        ));

        // The restarted creation declares no consumer, so a leftover family
        // from the first one would fail this open.
        let store = MaterializedViewStore::open(&path, options())?;
        assert!(!path.join("partial").exists());
        drop(store);
        assert!(MaterializedViewStore::exists_at_path(&path, NETWORK)?);
        Ok(())
    }

    #[test]
    fn a_second_writer_neither_clears_nor_relabels_a_store_being_created() -> Result<()> {
        let directory = tempfile::tempdir()?;
        let path = directory.path().join("views");
        let creation = claim(&path)?;
        create_empty_store(&path, options())?;
        let before = file_names(&path)?;

        let outcome = MaterializedViewStore::open(&path, options());
        assert!(
            matches!(&outcome, Err(error @ MaterializedViewStoreError::SchemaAdmission(_))
                if error.may_heal_on_retry()),
            "{outcome:?}"
        );
        assert_eq!(file_names(&path)?, before);

        creation.finish()?;
        assert!(StoreCreation::claim(&path, NETWORK)?.is_none());
        MaterializedViewStore::open(&path, options())?;
        Ok(())
    }

    #[test]
    fn a_store_without_its_header_or_on_another_network_is_refused_unchanged() -> Result<()> {
        let directory = tempfile::tempdir()?;
        let path = directory.path();
        MaterializedViewStore::open(path, options())?
            .put_chain_event_cursor(CURSOR_OWNER, b"cursor")?;

        let refused = |network| {
            let outcome =
                MaterializedViewStore::open(path, MaterializedViewStoreOptions::new(network));
            matches!(
                outcome,
                Err(MaterializedViewStoreError::SchemaAdmission(
                    HeaderAdmissionError::NotAdmitted { .. }
                ))
            )
        };
        let before = file_names(path)?;
        assert!(refused(Network::ZcashTestnet));
        assert_eq!(file_names(path)?, before);

        let header = path.join(STORE_HEADER_FILE_NAME);
        let saved = fs::read(&header)?;
        fs::remove_file(&header)?;
        let before = file_names(path)?;
        assert!(refused(NETWORK));
        assert_eq!(file_names(path)?, before);

        fs::write(&header, saved)?;
        assert_eq!(
            MaterializedViewStore::open(path, options())?.get_chain_event_cursor(CURSOR_OWNER)?,
            Some(b"cursor".to_vec())
        );
        Ok(())
    }

    /// A v0.44.0 view-store header file (`store-header.bin`, `ZNDRSTHD`) without
    /// `store-header.v1.bin` is refused with `REBUILD_REQUIRED` and left
    /// untouched.
    #[test]
    fn a_pre_baseline_view_store_with_legacy_header_is_refused_unchanged() -> Result<()> {
        use zinder_store::schema_admission::{Disposition, ReasonCode};

        let directory = tempfile::tempdir()?;
        let path = directory.path();
        MaterializedViewStore::open(path, options())?
            .put_chain_event_cursor(CURSOR_OWNER, b"cursor")?;
        fs::remove_file(path.join(STORE_HEADER_FILE_NAME))?;

        let identity = b"materialized-views";
        let mut legacy_bytes = b"ZNDRSTHD".to_vec();
        legacy_bytes.push(u8::try_from(identity.len())?);
        legacy_bytes.extend_from_slice(identity);
        legacy_bytes.extend_from_slice(&NETWORK.id().to_be_bytes());
        legacy_bytes.extend_from_slice(&1_u16.to_be_bytes());
        legacy_bytes.extend_from_slice(&1_u16.to_be_bytes());
        let legacy_path = path.join("store-header.bin");
        fs::write(&legacy_path, &legacy_bytes)?;

        let snapshot = || -> io::Result<Vec<(OsString, u64)>> {
            let mut entries = fs::read_dir(path)?
                .map(|entry| {
                    let entry = entry?;
                    Ok((entry.file_name(), entry.metadata()?.len()))
                })
                .collect::<io::Result<Vec<_>>>()?;
            entries.sort();
            Ok(entries)
        };
        let before = snapshot()?;

        let outcome = MaterializedViewStore::open(path, options());
        assert!(
            matches!(
                &outcome,
                Err(MaterializedViewStoreError::SchemaAdmission(
                    HeaderAdmissionError::NotAdmitted { disposition, .. }
                )) if matches!(&**disposition, Disposition::Refuse(reason)
                    if reason.code() == ReasonCode::RebuildRequired)
            ),
            "{outcome:?}"
        );
        assert!(!path.join(STORE_HEADER_FILE_NAME).exists());
        assert_eq!(fs::read(&legacy_path)?, legacy_bytes);
        assert_eq!(snapshot()?, before);
        Ok(())
    }

    #[test]
    fn a_checkpoint_carries_the_header_and_opens() -> Result<()> {
        let directory = tempfile::tempdir()?;
        let store = MaterializedViewStore::open(directory.path().join("views"), options())?;
        store.put_chain_event_cursor(CURSOR_OWNER, b"cursor")?;
        let copy = directory.path().join("copy");
        store.create_checkpoint(&copy)?;

        assert_eq!(
            MaterializedViewStore::observe_schema(&copy)?,
            MaterializedViewStore::observe_schema(store.storage_path())?
        );
        assert_eq!(
            MaterializedViewStore::open(&copy, options())?.get_chain_event_cursor(CURSOR_OWNER)?,
            Some(b"cursor".to_vec())
        );
        Ok(())
    }
}
