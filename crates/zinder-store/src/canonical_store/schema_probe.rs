//! Read-only schema admission inspection for the canonical `RocksDB` store.
//!
//! The probe reads only the frozen header, the migration journal, and, when
//! neither exists, the leading identity and schema of a 0.x control record.
//! It opens the store through the bounded read-only admission probe that
//! ADR-0005 requires, never
//! creates, repairs, locks, or logs into the store, and decodes no
//! layout-specific record. The shared
//! [`schema_admission`](crate::schema_admission) decision runs on what it
//! reports; only an admitted store has its column-family inventory checked.

use std::{
    fs::{File, Metadata},
    io::{self, Read},
    path::Path,
};

use rust_rocksdb::{DB, DEFAULT_COLUMN_FAMILY_NAME, ReadOptions};

use super::{
    CANONICAL_STORE_IDENTITY, CanonicalStoreError, RocksDbCanonicalStore,
    rocksdb::STORE_CONTROL_KEY, stored_set::CANONICAL_DATA_COLUMN_FAMILIES,
};
use crate::{
    RocksDbOpenResources, RocksDbResourceBudget,
    kv::list_rocksdb_column_families,
    open_bounded_rocksdb_read_only_probe,
    schema_admission::{
        AdmittedSchema, HeaderDefect, JournalState, MigrationJournal, STORE_HEADER_MAGIC,
        SchemaSupport, SchemaVersion, StepProgress, StoreContents, StoreEngine, StoreIdentity,
        StoreObservation,
    },
};

/// Default-family key of the frozen [`StoreHeader`](crate::schema_admission::StoreHeader) record.
pub(super) const STORE_HEADER_KEY: &[u8] = b"store_header";
/// Default-family key of an unfinished blocking step's journal record.
pub(super) const MIGRATION_JOURNAL_KEY: &[u8] = b"migration_journal";
/// Leading bytes of every encoded journal record.
const MIGRATION_JOURNAL_MAGIC: [u8; 8] = *b"ZNDRMJNL";
const PROGRESS_ABSENT: u8 = 0;
const PROGRESS_PRESENT: u8 = 1;

/// The column families a binary opens on a store its schema admits.
///
/// [`Self::column_families`] lists every family the store holds, because a
/// `RocksDB` writer must open each existing family and a compatible older
/// writer must keep the newer schema's families. [`Self::preserved`] names the
/// families this binary does not use.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct CanonicalSchemaInventory {
    column_families: Vec<String>,
    preserved: Vec<String>,
}

impl CanonicalSchemaInventory {
    /// Returns every column family to open, sorted.
    #[must_use]
    pub fn column_families(&self) -> &[String] {
        &self.column_families
    }

    /// Returns the families a newer admitted schema added, sorted. A writer
    /// opens and keeps them without reading or changing them.
    #[must_use]
    pub fn preserved(&self) -> &[String] {
        &self.preserved
    }
}

impl RocksDbCanonicalStore {
    /// Returns the canonical `RocksDB` schema this binary supports: the 1.x
    /// baseline, with no upgrade steps.
    #[must_use]
    pub const fn schema_support() -> SchemaSupport {
        SchemaSupport::baseline(StoreEngine::RocksDb, StoreIdentity::Canonical)
    }

    /// Observes the store at `path` for schema admission without changing it.
    ///
    /// Only a missing path and an empty directory are
    /// [`StoreContents::Empty`]. A path is missing only when its last
    /// component is absent from a directory, or from a parent that is itself
    /// missing this way. A `RocksDB` store is never empty, even one that holds
    /// no record, and neither is a directory with any other entry. A symbolic
    /// link is followed; one whose target is missing, as the path or as any
    /// of its parents, is an error, never a missing path.
    ///
    /// A directory that lost its `CURRENT` file but still holds a numbered
    /// `RocksDB` file, such as a `MANIFEST-<n>` or a `<n>.ldb` table,
    /// directly or through a link,
    /// is an incomplete store: the read-only open reports it as an error,
    /// never as [`StoreContents::Unrecognized`]. A numbered link whose target
    /// is missing is an error. Before the open, the probe reads `CURRENT`
    /// without blocking and requires that it and the manifest it names are
    /// regular files, so it never opens a FIFO or device the directory holds
    /// in their place. It also requires that every file the engine would
    /// open by a name in the directory, each `<n>.log`, `<n>.sst`, `<n>.ldb`,
    /// and `<n>.blob`, and `IDENTITY`, is a regular file or a link to one.
    /// Any other such entry is a permanent error. One that disappears during
    /// the check, or a link to a missing file, is left to the open. When the
    /// open needs a log or table it cannot find, the failure depends on how
    /// the engine reports it and on the manifest. A missing-file I/O error is
    /// a transient read error. Recovery that reports the file as corruption
    /// while the manifest reads the same before and after the open is a
    /// permanent error, because the store has lost a file its manifest still
    /// names. A manifest that changed around the open makes either failure
    /// [`CanonicalStoreError::ChangedDuringOpen`], which a caller retries.
    ///
    /// The engine reads the manifest before it lists the logs to replay, so a
    /// live writer that flushes in between could delete a log the open still
    /// needs and hide its records. The probe therefore reads `CURRENT` and
    /// the manifest's device, inode, and length before the open and again
    /// after it, and any difference is
    /// [`CanonicalStoreError::ChangedDuringOpen`], never an observation.
    ///
    /// The probe needs a non-blocking open and the device and inode of a
    /// file, which only Unix targets provide. On any other target, a
    /// directory with a `CURRENT` file is a permanent
    /// [`CanonicalStoreError::PathUnavailable`] error of kind
    /// [`io::ErrorKind::Unsupported`] before `RocksDB` opens anything, and
    /// the probe never compares a weaker file identity instead. A missing
    /// path, an empty directory, and a location that holds no `RocksDB` file
    /// are observed the same way on every target.
    ///
    /// In a `RocksDB` store, a header decides the contents, classified by
    /// [`StoreContents::from_encoded_header`]: a record whose frame is intact
    /// but whose fields are defective is [`StoreContents::DefectiveHeader`]
    /// and keeps the identity and network it names, so admission refuses a
    /// foreign one as foreign, and a broken frame is
    /// [`StoreContents::InvalidHeader`]. Without a header, a
    /// migration journal, readable or not, is 1.x metadata, so the store is
    /// [`StoreContents::InvalidHeader`] with [`HeaderDefect::MissingHeader`]
    /// and keeps its journal state, whatever control record it also holds.
    /// With neither, a control record that names the canonical identity and
    /// a nonzero schema is [`StoreContents::PreBaseline`], including 0.x
    /// stores that recorded schema 1. Every other location is
    /// [`StoreContents::Unrecognized`]. A canonical store never reports a
    /// rebuild.
    ///
    /// The probe opens only the `default` family through
    /// [`open_bounded_rocksdb_read_only_probe`], so it writes no file, not
    /// even an info log, takes no lock, and runs beside a live writer, whose
    /// unflushed writes it reads from the write-ahead log. A damaged record
    /// in the middle of a log fails the open instead of ending the replay.
    /// An incomplete record at the end of a log file, any log file and not
    /// only the newest, still ends that file's replay, as when the writer is
    /// appending it, so a journal whose logged record was cut short there is
    /// observed as absent. A store with no log file is a permanent
    /// corruption error, never an observation. So is a log a later log
    /// records as its predecessor, unless the manifest marks it obsolete,
    /// when it is missing or differs from the recorded size or last
    /// sequence number, and a log the manifest records with a synced size
    /// when it is missing or shorter than that size. Zinder's writers record
    /// neither, and no writer records the newest log, so while another log
    /// file remains, the loss of an untracked log, including the newest
    /// under any writer, reads as a store without that log's records. A
    /// store whose only log is lost is still refused. An observation
    /// therefore cannot by itself authorize destructive work. A runner that
    /// mutates data on its strength must first durably sync the log and
    /// flush the `default` family's journal to a table file, then observe
    /// again while it holds writer exclusivity; no runtime does this yet.
    ///
    /// The probe reads each record through a pinned `RocksDB` buffer, one at
    /// a time, without filling the block cache, and never copies one: a
    /// header or journal longer than its frozen shape allows is a defect
    /// without being decoded, and only the identity and schema prefix of a
    /// control record is read. These limits bound the probe's own work, not
    /// its memory. The 4 MiB budget of the bounded open limits the block
    /// cache only. A read-only open cannot flush, so it replays the `default`
    /// family's logged writes into memtables, and that memory follows the
    /// writer's unflushed writes. `RocksDB` also allocates each whole record
    /// it returns and each whole table block it reads before the probe sees
    /// a length, so one oversized record or block is loaded in full before
    /// it is refused.
    ///
    /// # Callers
    ///
    /// Call this only on a trusted store that the process is configured to
    /// open, as part of opening it, or inside a process whose resource limits
    /// cover both the open and every read. Inspecting an arbitrary path
    /// without opening it as a configured store requires such a confined
    /// process; without one, refuse the path. Nothing here bounds the
    /// memory a direct call allocates, and no production code calls it yet.
    /// The workspace `clippy.toml` disallows every direct call, so a new
    /// caller must state, in an `expect` reason, which of these conditions
    /// it meets.
    ///
    /// # Errors
    ///
    /// Returns [`CanonicalStoreError::PathUnavailable`] when the filesystem
    /// cannot be read or, outside Unix, holds a `RocksDB` directory, and [`CanonicalStoreError::RocksDbOperation`] when
    /// `RocksDB` cannot open or read a store directory, including a corrupt,
    /// incomplete, or unsupported one, and
    /// [`CanonicalStoreError::ChangedDuringOpen`] when the manifest changed
    /// while the store was opened. None is an observation.
    /// [`CanonicalStoreError::is_transient_read_failure`] tells the caller
    /// whether a bounded retry can help or it must stop.
    pub fn observe_schema(path: impl AsRef<Path>) -> Result<StoreObservation, CanonicalStoreError> {
        let path = path.as_ref();
        match location_contents(path)? {
            Location::Empty => Ok(StoreObservation::new(StoreContents::Empty)),
            Location::Unrecognized => Ok(StoreObservation::new(StoreContents::Unrecognized)),
            Location::RocksDb(manifest) => observe_rocksdb_store(path, manifest.as_ref()),
        }
    }

    /// Checks the column-family inventory of a store whose schema
    /// `admitted` opens, before any row is decoded.
    ///
    /// Every family of the binary's schema must exist. A family the binary
    /// does not know is refused unless the store's schema is newer than the
    /// binary's, in which case the admitted floor promises it is safe to
    /// keep, and it is preserved.
    ///
    /// `admitted` binds the engine, the header, and the binary schema, not a
    /// location: the caller passes the path of the same store whose
    /// observation the admission came from.
    ///
    /// # Errors
    ///
    /// Returns [`CanonicalStoreError::AdmissionRefused`] when `admitted` is not
    /// a `RocksDB` canonical admission for [`Self::schema_support`], which is
    /// refused before the location is read, including one another engine's
    /// assessment granted for the same identity and schema, a required family
    /// is missing, or an unknown family appears at the binary's own schema.
    /// Returns [`CanonicalStoreError::PathUnavailable`] when the guard on
    /// `CURRENT` refuses the location, with one of two outcomes:
    ///
    /// - Retryable, which [`CanonicalStoreError::is_transient_read_failure`]
    ///   reports as [`Self::observe_schema`] does: a symbolic link whose
    ///   target is missing, whether the link is `CURRENT`, the store path,
    ///   or one of its parents, and, on Unix, a missing manifest. Outside
    ///   Unix, a dangling link reports this not-found error before the
    ///   unsupported refusal below.
    /// - Permanent: on Unix, [`io::ErrorKind::InvalidData`] when `CURRENT` or
    ///   the manifest it names resolves to anything but a regular file, a
    ///   directory included, or `CURRENT` names no manifest. Outside Unix,
    ///   [`io::ErrorKind::Unsupported`] when `CURRENT` resolves to any
    ///   existing entry, a directory included.
    ///
    /// Returns [`CanonicalStoreError::RocksDbOperation`] when the families
    /// cannot be listed, including a location with no `CURRENT`, not even a
    /// link, which is permanent: a missing path, whose parents are present or
    /// missing the same way, an empty directory, and a store that lost
    /// `CURRENT`. The listing creates no directory at a missing path.
    ///
    /// # Callers
    ///
    /// `RocksDB` lists the families by reading all of `CURRENT` and then
    /// every record of the manifest it names, each with a blocking open, so
    /// this checks both first through the observation's own guard: `CURRENT`
    /// is opened without blocking, read only up to the longest manifest name,
    /// and checked as a regular file through the open handle, and the
    /// manifest it names must be a regular file, following links. The check
    /// does not depend on `admitted`, which binds no location, and runs even
    /// in a directory that holds no other `RocksDB` file. Outside Unix the
    /// non-blocking open is unavailable, so any `CURRENT` that resolves to an
    /// existing entry, a regular file or a directory alike, fails closed with
    /// [`io::ErrorKind::Unsupported`] before the listing. A dangling link
    /// still reports the retryable not-found error first there, and a
    /// location with nothing at `CURRENT` still goes to the listing.
    /// The check classifies `CURRENT` the way the observation classifies the
    /// store path, so a link with a missing target anywhere on the way to
    /// `CURRENT` stops before the listing, which would report it as a
    /// permanent missing `CURRENT`.
    /// The listing opens no write-ahead log, table, or `IDENTITY`, so none is
    /// checked. A `CURRENT` or manifest replaced by a special file after the
    /// check is not detected.
    ///
    /// The check bounds what the listing opens, not what it allocates.
    /// `RocksDB` allocates each manifest record it reads and the name of
    /// every family the manifest creates and has not dropped before the
    /// inventory sees a count or a length, so the listing's memory follows
    /// the manifest's size, and nothing here sets a hard bound on it. The
    /// listing is therefore a raw probe under [`Self::observe_schema`]'s
    /// caller rules: pass the location the admission's observation came
    /// from, of a trusted store the process is configured to open, as part
    /// of opening it, or call this inside a process whose resource limits
    /// cover the listing, never on an arbitrary path outside such a process.
    /// The workspace `clippy.toml` disallows every direct call, so a new
    /// caller must state, in an `expect` reason, which condition it meets.
    pub fn admitted_inventory(
        path: impl AsRef<Path>,
        admitted: AdmittedSchema,
    ) -> Result<CanonicalSchemaInventory, CanonicalStoreError> {
        let path = path.as_ref();
        if admitted.engine() != StoreEngine::RocksDb
            || admitted.store().identity() != StoreIdentity::Canonical
            || admitted.binary_schema() != SchemaVersion::BASELINE
        {
            return Err(CanonicalStoreError::admission(
                path,
                format!(
                    "no canonical RocksDB inventory for a {:?} admission at binary schema {} of a {} store",
                    admitted.engine(),
                    admitted.binary_schema(),
                    admitted.store().identity().as_str()
                ),
            ));
        }
        let current_path = path.join("CURRENT");
        // With nothing at `CURRENT`, not even a link, in a location that is
        // itself present or missing, the listing fails on it before opening
        // anything, with the engine's permanent error. Any entry there, of any
        // type, goes through the guard first. A link whose target is missing, at
        // `CURRENT`, at the store, or at a parent such as `volume` of
        // `volume/canonical`, is a not-found path error a caller retries, as
        // it is for an observation.
        if existing_metadata(&current_path)
            .map_err(unavailable(&current_path))?
            .is_some()
        {
            ManifestIdentity::read(path)?;
        }
        let mut column_families = list_rocksdb_column_families(path)
            .map_err(|source| rocksdb_error("schema inventory family discovery", source))?;
        column_families.sort_unstable();
        let required = || {
            CANONICAL_DATA_COLUMN_FAMILIES
                .into_iter()
                .chain([DEFAULT_COLUMN_FAMILY_NAME])
        };
        let missing: Vec<&str> = required()
            .filter(|family| !column_families.iter().any(|found| found == family))
            .collect();
        if !missing.is_empty() {
            return Err(CanonicalStoreError::admission(
                path,
                format!("admitted canonical store lacks column families {missing:?}"),
            ));
        }
        let preserved: Vec<String> = column_families
            .iter()
            .filter(|found| !required().any(|family| family == found.as_str()))
            .cloned()
            .collect();
        if !preserved.is_empty() && !admitted.has_newer_additions() {
            return Err(CanonicalStoreError::admission(
                path,
                format!(
                    "canonical schema {} holds unknown column families {preserved:?}",
                    admitted.store().schema()
                ),
            ));
        }
        Ok(CanonicalSchemaInventory {
            column_families,
            preserved,
        })
    }
}

/// Opens the `RocksDB` store at `path` read-only and observes its schema
/// records, provided `CURRENT` and the live manifest still match `before`
/// once the open returns.
///
/// The pinned engine reads the manifest before it lists the write-ahead logs
/// to replay. A writer that flushes between the two appends the flush to the
/// manifest and may then delete a log that the manifest the open read still
/// needs, so the open would miss that log's records without reporting it.
/// The engine deletes a log only after a manifest append or a new manifest
/// covers it, so a `CURRENT` and manifest that read the same before and after
/// the open, by contents, device, inode, and length, prove that no log the
/// open needed was deleted while it ran. Any change, or a `before` of `None`
/// for a directory that had no `CURRENT`, is
/// [`CanonicalStoreError::ChangedDuringOpen`], which a caller retries, even
/// when the open happened to read a consistent state. A failed open of a
/// store whose manifest changed meanwhile, such as one that found a table a
/// compaction deleted, is that error too, instead of the engine's
/// corruption report. A recheck that fails permanently, such as a `CURRENT`
/// that no longer names a manifest, returns that error after a failed open as
/// after a successful one, even when the engine's error is retryable. The
/// check spans both attempts of a direct-I/O open that falls back to buffered
/// reads.
pub(super) fn observe_rocksdb_store(
    path: &Path,
    before: Option<&ManifestIdentity>,
) -> Result<StoreObservation, CanonicalStoreError> {
    let changed = || CanonicalStoreError::ChangedDuringOpen {
        path: path.to_path_buf(),
    };
    let probe = match open_bounded_rocksdb_read_only_probe(
        path,
        &[DEFAULT_COLUMN_FAMILY_NAME],
        RocksDbOpenResources::for_schema_inspection(
            RocksDbResourceBudget::read_only_probe_defaults(),
        ),
    ) {
        Ok(_) if manifest_changed(path, before)? => return Err(changed()),
        Ok(probe) => probe,
        // A failed open of a store whose manifest changed meanwhile, such
        // as one that found a compacted table gone, is the same race.
        Err(_) if before.is_some() && manifest_changed(path, before)? => return Err(changed()),
        Err(source) => return Err(rocksdb_error("schema probe read-only open", source)),
    };
    let db = &probe.db;
    // Each record is inspected in place and released before the next
    // read, so the probe never holds more than one pinned value.
    let header = read_pinned(
        db,
        STORE_HEADER_KEY,
        "schema probe header read",
        classify_header,
    )?;
    let journal = read_pinned(
        db,
        MIGRATION_JOURNAL_KEY,
        "schema probe journal read",
        decode_bounded_journal,
    )?;
    let contents = match (header, journal) {
        (Some(contents), _) => contents,
        (None, Some(_)) => StoreContents::InvalidHeader {
            defect: HeaderDefect::MissingHeader,
        },
        (None, None) => {
            if read_pinned(
                db,
                STORE_CONTROL_KEY,
                "schema probe control read",
                is_pre_baseline_control,
            )?
            .unwrap_or(false)
            {
                StoreContents::PreBaseline
            } else {
                StoreContents::Unrecognized
            }
        }
    };
    Ok(StoreObservation::new(contents).with_journal(journal.unwrap_or(JournalState::Absent)))
}

/// Reports whether `CURRENT` and its manifest no longer match `before`.
///
/// A `before` of `None`, and a `CURRENT` or manifest that is gone now, a
/// failure a caller retries anyway, count as a change.
fn manifest_changed(
    path: &Path,
    before: Option<&ManifestIdentity>,
) -> Result<bool, CanonicalStoreError> {
    let Some(before) = before else {
        return Ok(true);
    };
    match ManifestIdentity::read(path) {
        Ok(after) => Ok(after != *before),
        Err(error) if error.is_transient_read_failure() => Ok(true),
        Err(error) => Err(error),
    }
}

enum Location {
    Empty,
    Unrecognized,
    /// A `RocksDB` directory, with the manifest identity read before the
    /// open, or `None` when the directory had no `CURRENT`.
    RocksDb(Option<ManifestIdentity>),
}

/// Classifies the filesystem location without opening `RocksDB`.
///
/// A directory with a regular `CURRENT` file is a `RocksDB` store, once
/// `CURRENT` names a manifest that is a regular file and every file the open
/// would read by name is a regular file; it carries the manifest identity
/// the open is later checked against. One whose `CURRENT` is missing but
/// that still holds numbered `RocksDB` files is an incomplete store, never
/// an unrecognized one, so it goes to the read-only open, which reports the
/// missing `CURRENT` as a read error.
fn location_contents(path: &Path) -> Result<Location, CanonicalStoreError> {
    let Some(metadata) = existing_metadata(path).map_err(unavailable(path))? else {
        return Ok(Location::Empty);
    };
    if !metadata.is_dir() {
        return Ok(Location::Unrecognized);
    }
    let mut entries = std::fs::read_dir(path).map_err(unavailable(path))?;
    if entries
        .next()
        .transpose()
        .map_err(unavailable(path))?
        .is_none()
    {
        return Ok(Location::Empty);
    }
    // `CURRENT` names the live manifest of every `RocksDB` directory.
    let current_path = path.join("CURRENT");
    let current = existing_metadata(&current_path).map_err(unavailable(&current_path))?;
    if current.as_ref().is_some_and(Metadata::is_file) {
        let manifest = ManifestIdentity::read(path)?;
        check_engine_read_files(path)?;
        return Ok(Location::RocksDb(Some(manifest)));
    }
    if !holds_numbered_rocksdb_file(path)? {
        return Ok(Location::Unrecognized);
    }
    match current {
        None => Ok(Location::RocksDb(None)),
        // `RocksDB` would open a FIFO or device named `CURRENT` and could
        // block on it, so the probe stops before the open.
        Some(_) => Err(invalid_data(
            &current_path,
            "CURRENT of a RocksDB directory is not a regular file",
        )),
    }
}

fn unavailable(path: &Path) -> impl FnOnce(io::Error) -> CanonicalStoreError {
    let path = path.to_path_buf();
    move |source| CanonicalStoreError::PathUnavailable { path, source }
}

fn invalid_data(path: &Path, reason: &'static str) -> CanonicalStoreError {
    unavailable(path)(io::Error::new(io::ErrorKind::InvalidData, reason))
}

/// The longest `CURRENT` `RocksDB` writes: `MANIFEST-`, the twenty digits of
/// the largest u64 file number, and the newline.
const CURRENT_MAXIMUM_LENGTH: usize = "MANIFEST-".len() + 20 + 1;
const CURRENT_READ_LIMIT: u64 = CURRENT_MAXIMUM_LENGTH as u64 + 1;

/// `CURRENT` and the live manifest it names, as one read-only open sees them.
///
/// The bytes of `CURRENT` name the manifest; the device, inode, and length
/// identify the manifest file and how much of it was written. A writer only
/// appends to a manifest or replaces it with a higher-numbered one that
/// `CURRENT` then names, so two equal identities read at different times
/// prove no manifest edit was written between them.
#[derive(Debug, Eq, PartialEq)]
pub(super) struct ManifestIdentity {
    current: Vec<u8>,
    device: u64,
    inode: u64,
    length: u64,
}

impl ManifestIdentity {
    /// Reads the identity of the store at `path`, checking, before `RocksDB`
    /// opens anything, that `CURRENT` names a manifest and that both are
    /// regular files, following symbolic links.
    ///
    /// `CURRENT` is opened without blocking and checked through the open
    /// handle, so a FIFO or device swapped in after the directory scan is
    /// refused instead of blocking the probe, and at most
    /// [`CURRENT_MAXIMUM_LENGTH`] bytes of it are read. The manifest is only
    /// checked by type, never opened. A manifest that is missing, or a link
    /// to one, fails with [`io::ErrorKind::NotFound`], which a caller
    /// retries: a live writer deletes its previous manifest once `CURRENT`
    /// names the next one. Every other defect is permanent, including
    /// [`io::ErrorKind::Unsupported`] on a target without Unix file identity.
    pub(super) fn read(path: &Path) -> Result<Self, CanonicalStoreError> {
        let current_path = path.join("CURRENT");
        let current = read_current(&current_path)?;
        let manifest = current
            .strip_suffix(b"\n")
            .and_then(|name| std::str::from_utf8(name).ok())
            .filter(|name| {
                name.strip_prefix("MANIFEST-")
                    .is_some_and(|number| is_decimal(number) && number.parse::<u64>().is_ok())
            })
            .ok_or_else(|| {
                invalid_data(&current_path, "CURRENT does not name a RocksDB manifest")
            })?;
        let manifest_path = path.join(manifest);
        let metadata = std::fs::metadata(&manifest_path).map_err(unavailable(&manifest_path))?;
        if !metadata.is_file() {
            return Err(invalid_data(
                &manifest_path,
                "the manifest CURRENT names is not a regular file",
            ));
        }
        let (device, inode) = file_identity(&metadata).map_err(unavailable(&manifest_path))?;
        Ok(Self {
            current,
            device,
            inode,
            length: metadata.len(),
        })
    }
}

/// Returns the device and inode `metadata` records.
#[cfg(unix)]
#[expect(
    clippy::unnecessary_wraps,
    reason = "the non-Unix variant of this function fails"
)]
fn file_identity(metadata: &Metadata) -> io::Result<(u64, u64)> {
    use std::os::unix::fs::MetadataExt as _;

    Ok((metadata.dev(), metadata.ino()))
}

/// Refuses: only Unix exposes a stable device and inode, and no weaker
/// identity proves that a manifest stayed the same file.
#[cfg(not(unix))]
fn file_identity(_metadata: &Metadata) -> io::Result<(u64, u64)> {
    Err(unsupported_on_this_target())
}

#[cfg(not(unix))]
fn unsupported_on_this_target() -> io::Error {
    io::Error::new(
        io::ErrorKind::Unsupported,
        "the RocksDB schema probe needs Unix file identity and non-blocking opens",
    )
}

/// Checks, before `RocksDB` opens anything, that every file the open or the
/// probe's reads would open by a name in the store directory is a regular
/// file, following symbolic links.
///
/// Those are the entries directly in the store directory whose names the
/// pinned engine parses as a file it reads: a write-ahead log `<n>.log`, a
/// table `<n>.sst`, the `<n>.ldb` table name it tries when `<n>.sst` is
/// missing, a blob file `<n>.blob`, where `<n>` is a decimal u64 with any
/// number of leading zeros, and `IDENTITY`. The engine opens each one with a
/// blocking open, so a FIFO there would block the probe; one that resolves to
/// anything but a regular file is a permanent error naming the entry, even
/// a table no manifest references. Entries stream one at a time and are
/// judged by name first, so every other entry costs no metadata call, and
/// a regular file needs none beyond its directory entry. An entry that
/// vanishes during the scan, or a link whose target is missing, is skipped,
/// because a live writer deletes a log once a flush covers it and a table
/// once a compaction replaces it. The open then decides whether a missing
/// file matters. If it still needs one, a missing-file I/O error is a
/// transient read error, recovery corruption with an unchanged manifest is a
/// permanent error, and a manifest that changed around the open is
/// [`CanonicalStoreError::ChangedDuringOpen`], which a caller retries. A file
/// replaced by a special file after this scan is not detected.
fn check_engine_read_files(path: &Path) -> Result<(), CanonicalStoreError> {
    for entry in std::fs::read_dir(path).map_err(unavailable(path))? {
        let entry = entry.map_err(unavailable(path))?;
        if !entry.file_name().to_str().is_some_and(is_engine_read_name) {
            continue;
        }
        let entry_path = entry.path();
        // `DirEntry::file_type` does not follow a symbolic link, and needs no
        // metadata call where the directory entry records the type.
        let file_type = match entry.file_type() {
            Ok(file_type) => file_type,
            Err(error) if error.kind() == io::ErrorKind::NotFound => continue,
            Err(error) => return Err(unavailable(&entry_path)(error)),
        };
        let regular = if file_type.is_symlink() {
            match std::fs::metadata(&entry_path) {
                Ok(target) => target.is_file(),
                Err(error) if error.kind() == io::ErrorKind::NotFound => continue,
                Err(error) => return Err(unavailable(&entry_path)(error)),
            }
        } else {
            file_type.is_file()
        };
        if !regular {
            return Err(invalid_data(
                &entry_path,
                "a file the RocksDB open reads is not a regular file",
            ));
        }
    }
    Ok(())
}

/// Reports whether `name` is one the pinned `RocksDB` parses as a file the
/// read-only open or a read opens: `IDENTITY`, or decimal digits that fit a
/// u64 followed by one of [`NUMBERED_FILE_SUFFIXES`].
fn is_engine_read_name(name: &str) -> bool {
    name == "IDENTITY"
        || NUMBERED_FILE_SUFFIXES.into_iter().any(|suffix| {
            name.strip_suffix(suffix)
                .is_some_and(|number| is_decimal(number) && number.parse::<u64>().is_ok())
        })
}

/// The suffixes of the numbered files a `RocksDB` directory holds by a
/// `<n>` name: a write-ahead log, a table, the `.ldb` table name the engine
/// tries when a `.sst` is missing, and a blob file.
const NUMBERED_FILE_SUFFIXES: [&str; 4] = [".log", ".sst", ".ldb", ".blob"];

/// Reads the `CURRENT` file at `path`, refusing anything but a regular file
/// and any file longer than [`CURRENT_MAXIMUM_LENGTH`].
pub(super) fn read_current(path: &Path) -> Result<Vec<u8>, CanonicalStoreError> {
    let file = open_without_blocking(path).map_err(unavailable(path))?;
    if !file.metadata().map_err(unavailable(path))?.is_file() {
        return Err(invalid_data(path, "CURRENT is not a regular file"));
    }
    let mut contents = Vec::with_capacity(CURRENT_MAXIMUM_LENGTH + 1);
    // Reading one byte past the limit tells a longer file from one that
    // fits exactly.
    file.take(CURRENT_READ_LIMIT)
        .read_to_end(&mut contents)
        .map_err(unavailable(path))?;
    if contents.len() > CURRENT_MAXIMUM_LENGTH {
        return Err(invalid_data(path, "CURRENT is longer than a manifest name"));
    }
    Ok(contents)
}

/// Opens `path` read-only without blocking, so a FIFO or device fails or
/// returns at once instead of blocking the probe.
#[cfg(unix)]
fn open_without_blocking(path: &Path) -> io::Result<File> {
    use rustix::fs::{Mode, OFlags, open};

    open(
        path,
        OFlags::RDONLY | OFlags::NONBLOCK | OFlags::CLOEXEC,
        Mode::empty(),
    )
    .map(File::from)
    .map_err(io::Error::from)
}

/// Refuses: the standard library offers no open that cannot block on a
/// special file outside Unix.
#[cfg(not(unix))]
fn open_without_blocking(_path: &Path) -> io::Result<File> {
    Err(unsupported_on_this_target())
}

fn is_decimal(digits: &str) -> bool {
    !digits.is_empty() && digits.bytes().all(|byte| byte.is_ascii_digit())
}

/// Reports whether the directory at `path` holds a numbered `RocksDB` file.
///
/// Those are the regular files named `MANIFEST-<n>`, `OPTIONS-<n>`, or `<n>`
/// followed by one of [`NUMBERED_FILE_SUFFIXES`], such as `<n>.ldb`, where
/// `<n>` is any run of decimal digits, reached directly or through a
/// symbolic link. Entries are judged by name and type alone; none is opened.
/// A numbered link whose target is missing is an error naming the link,
/// whatever else the directory holds.
fn holds_numbered_rocksdb_file(path: &Path) -> Result<bool, CanonicalStoreError> {
    let mut found = false;
    for entry in std::fs::read_dir(path).map_err(unavailable(path))? {
        let entry = entry.map_err(unavailable(path))?;
        let file_name = entry.file_name();
        let Some(name) = file_name.to_str() else {
            continue;
        };
        let rocksdb_name = name
            .strip_prefix("MANIFEST-")
            .or_else(|| name.strip_prefix("OPTIONS-"))
            .or_else(|| {
                NUMBERED_FILE_SUFFIXES
                    .into_iter()
                    .find_map(|suffix| name.strip_suffix(suffix))
            })
            .is_some_and(is_decimal);
        if !rocksdb_name {
            continue;
        }
        // `DirEntry::file_type` does not follow a symbolic link.
        let entry_path = entry.path();
        let file_type = entry.file_type().map_err(unavailable(&entry_path))?;
        let regular = if file_type.is_symlink() {
            std::fs::metadata(&entry_path)
                .map_err(unavailable(&entry_path))?
                .is_file()
        } else {
            file_type.is_file()
        };
        found |= regular;
    }
    Ok(found)
}

/// Returns the metadata `path` resolves to, or `None` when nothing, not even
/// a symbolic link, exists there and its parent resolves to a directory or is
/// itself absent this way.
///
/// A link whose target is missing, anywhere in the path, is an error, even
/// when the OS reports it as `NotFound` for a later component, as it does for
/// `volume/canonical` and for `volume/` when `volume` is such a link.
fn existing_metadata(path: &Path) -> io::Result<Option<Metadata>> {
    match std::fs::symlink_metadata(path) {
        Ok(link) if link.is_symlink() => std::fs::metadata(path).map(Some),
        Ok(metadata) => Ok(Some(metadata)),
        Err(error) if error.kind() == io::ErrorKind::NotFound => {
            if is_absent(path)? {
                Ok(None)
            } else {
                Err(error)
            }
        }
        Err(error) => Err(error),
    }
}

/// Reports whether the `NotFound` the OS returned for `path` means nothing is
/// there: its last component is not present in a parent that resolves to a
/// directory, or in a parent that is absent the same way.
///
/// Each component is checked with the same call the OS makes, so links keep
/// their OS meaning: an entry that exists, including a link whose target is
/// missing, is not absent, and neither is a path that ends in `..` or the
/// root, which names no entry.
fn is_absent(path: &Path) -> io::Result<bool> {
    let (Some(parent), Some(name)) = (path.parent(), path.file_name()) else {
        return Ok(false);
    };
    let parent = if parent.as_os_str().is_empty() {
        Path::new(".")
    } else {
        parent
    };
    // Rejoining drops a trailing separator or `.`, which would make the OS
    // follow a link in the last component.
    match std::fs::symlink_metadata(parent.join(name)) {
        Ok(_) => Ok(false),
        Err(error) if error.kind() == io::ErrorKind::NotFound => match std::fs::metadata(parent) {
            Ok(parent) => Ok(parent.is_dir()),
            Err(error) if error.kind() == io::ErrorKind::NotFound => is_absent(parent),
            Err(error) => Err(error),
        },
        Err(error) => Err(error),
    }
}

/// The longest header the frozen shape encodes: the magic, a one-byte
/// identity length, the longest identity that length allows, the network, the
/// schema, and the floor. A longer record is a header defect.
const STORE_HEADER_MAXIMUM_LENGTH: usize =
    STORE_HEADER_MAGIC.len() + 1 + u8::MAX as usize + 4 + 2 + 2;
/// The longest journal record: the magic, three schemas, the checksum, the
/// progress tag, and both progress units. A longer record is unreadable.
const MIGRATION_JOURNAL_MAXIMUM_LENGTH: usize = MIGRATION_JOURNAL_MAGIC.len() + 6 + 32 + 1 + 16;
/// The part of a 0.x control record the probe reads: the identity and the
/// little-endian u16 schema every 0.x layout starts with.
const PRE_BASELINE_CONTROL_PREFIX_LENGTH: usize = CANONICAL_STORE_IDENTITY.len() + 2;

/// Reads `key` from the `default` family into `RocksDB`'s pinned buffer,
/// passes the bytes to `inspect` without copying them, and releases the
/// buffer before returning.
///
/// The read does not fill the block cache, so a table block that held an
/// oversized record is released with the buffer instead of staying cached.
fn read_pinned<T>(
    db: &DB,
    key: &[u8],
    operation: &'static str,
    inspect: impl FnOnce(&[u8]) -> T,
) -> Result<Option<T>, CanonicalStoreError> {
    let mut read_options = ReadOptions::default();
    read_options.fill_cache(false);
    let pinned = db
        .get_pinned_opt(key, &read_options)
        .map_err(|source| rocksdb_error(operation, source))?;
    Ok(pinned.map(|encoded| inspect(&encoded)))
}

/// Classifies a header record within [`STORE_HEADER_MAXIMUM_LENGTH`] with
/// [`StoreContents::from_encoded_header`].
///
/// A longer record cannot hold an intact frame, so it is
/// [`StoreContents::InvalidHeader`] before decoding, with the defect
/// [`StoreHeader::decode`](crate::schema_admission::StoreHeader::decode) reports for it: [`HeaderDefect::MissingMagic`]
/// first, then [`HeaderDefect::Length`].
pub(super) fn classify_header(encoded: &[u8]) -> StoreContents {
    if encoded.len() <= STORE_HEADER_MAXIMUM_LENGTH {
        return StoreContents::from_encoded_header(encoded);
    }
    let defect = if encoded.starts_with(&STORE_HEADER_MAGIC) {
        HeaderDefect::Length {
            found: encoded.len(),
        }
    } else {
        HeaderDefect::MissingMagic
    };
    StoreContents::InvalidHeader { defect }
}

/// Decodes a journal record, refusing one longer than
/// [`MIGRATION_JOURNAL_MAXIMUM_LENGTH`] as unreadable before decoding it.
fn decode_bounded_journal(encoded: &[u8]) -> JournalState {
    if encoded.len() > MIGRATION_JOURNAL_MAXIMUM_LENGTH {
        return JournalState::Unreadable;
    }
    decode_journal(encoded)
}

fn is_pre_baseline_control(control: &[u8]) -> bool {
    // A 0.x control record starts with the identity and a little-endian u16
    // schema. Every nonzero 0.x schema, including 1, predates the frozen
    // header; no Zinder release wrote schema zero. The rest of the record
    // changed across 0.x schemas, so only this prefix is read, whatever the
    // record's length.
    control
        .get(..PRE_BASELINE_CONTROL_PREFIX_LENGTH)
        .and_then(|prefix| prefix.strip_prefix(CANONICAL_STORE_IDENTITY.as_bytes()))
        .and_then(|rest| rest.first_chunk::<2>())
        .is_some_and(|schema| u16::from_le_bytes(*schema) != 0)
}

const fn rocksdb_error(
    operation: &'static str,
    source: rust_rocksdb::Error,
) -> CanonicalStoreError {
    CanonicalStoreError::RocksDbOperation { operation, source }
}

/// Encodes a journal record.
///
/// The record is [`MIGRATION_JOURNAL_MAGIC`], the source, target, and floor
/// as big-endian u16s, the 32-byte step checksum, then a progress tag
/// followed, when present, by the completed and total units as big-endian
/// u64s.
#[cfg_attr(
    not(all(test, unix)),
    expect(
        dead_code,
        reason = "the 1.x upgrade runner writes journals; only the Unix probe tests write them today"
    )
)]
pub(super) fn encode_journal(journal: MigrationJournal) -> Vec<u8> {
    let mut encoded = Vec::with_capacity(MIGRATION_JOURNAL_MAGIC.len() + 6 + 32 + 1 + 16);
    encoded.extend_from_slice(&MIGRATION_JOURNAL_MAGIC);
    for schema in [journal.from(), journal.to(), journal.compat_floor()] {
        encoded.extend_from_slice(&schema.get().to_be_bytes());
    }
    encoded.extend_from_slice(&journal.checksum());
    match journal.progress() {
        None => encoded.push(PROGRESS_ABSENT),
        Some(progress) => {
            encoded.push(PROGRESS_PRESENT);
            encoded.extend_from_slice(&progress.completed_units().to_be_bytes());
            encoded.extend_from_slice(&progress.total_units().to_be_bytes());
        }
    }
    encoded
}

/// Decodes a journal record exactly. Any defect is
/// [`JournalState::Unreadable`]: the record exists but cannot be resumed.
pub(super) fn decode_journal(encoded: &[u8]) -> JournalState {
    decode_recorded_journal(encoded).map_or(JournalState::Unreadable, JournalState::Recorded)
}

fn decode_recorded_journal(encoded: &[u8]) -> Option<MigrationJournal> {
    let rest = encoded.strip_prefix(&MIGRATION_JOURNAL_MAGIC)?;
    let (schemas, rest) = rest.split_first_chunk::<6>()?;
    let (checksum, rest) = rest.split_first_chunk::<32>()?;
    let [f0, f1, t0, t1, c0, c1] = *schemas;
    let schema = |bytes| SchemaVersion::new(u16::from_be_bytes(bytes));
    let journal = MigrationJournal::new(
        schema([f0, f1])?,
        schema([t0, t1])?,
        schema([c0, c1])?,
        *checksum,
    )?;
    match rest.split_first()? {
        (&PROGRESS_ABSENT, []) => Some(journal),
        (&PROGRESS_PRESENT, units) => {
            let (completed, total) = units.split_first_chunk::<8>()?;
            let total: [u8; 8] = total.try_into().ok()?;
            let progress =
                StepProgress::new(u64::from_be_bytes(*completed), u64::from_be_bytes(total))?;
            Some(journal.with_progress(progress))
        }
        _ => None,
    }
}
