//! Read-only schema admission inspection for the canonical `RocksDB` store.
//!
//! The probe reads only the frozen header, the migration journal, the
//! readiness key, and, when none exists, the leading identity and schema of a
//! 0.x control record, without an explicit listing of the store's column
//! families.
//! It opens the store through the bounded read-only admission probe that
//! ADR-0005 requires, never
//! creates, repairs, locks, or logs into the store, and decodes no
//! layout-specific record. The shared
//! [`schema_admission`](crate::schema_admission) decision runs on what it
//! reports; only an admitted store has its column-family inventory checked.

use std::path::Path;

use rust_rocksdb::{DB, DEFAULT_COLUMN_FAMILY_NAME};

use super::{
    CANONICAL_STORE_IDENTITY, CanonicalStoreError, RocksDbCanonicalStore,
    rocksdb::STORE_CONTROL_KEY, stored_set::CANONICAL_DATA_COLUMN_FAMILIES,
};
#[cfg(all(test, unix))]
pub(super) use crate::rocksdb_schema_probe::{
    MIGRATION_JOURNAL_KEY, ManifestIdentity, STORE_HEADER_KEY, classify_header, decode_journal,
    encode_journal,
};
use crate::{
    BoundedRocksDbOpen, RocksDbOpenResources,
    rocksdb_schema_probe::{
        ProbeRecord, RocksDbSchemaLayout, RocksDbSchemaProbe, RocksDbSchemaProbeError,
        classify_schema_records, observe_rocksdb_schema, open_inventoried_rocksdb_store,
        rocksdb_column_families,
    },
    schema_admission::{
        AdmittedSchema, SchemaSupport, SchemaVersion, StoreContents, StoreEngine, StoreIdentity,
        StoreObservation,
    },
};

/// The canonical layout's addition to the shared `RocksDB` observation: a
/// 0.x `store_control` record that names the canonical identity.
const CANONICAL_LAYOUT: RocksDbSchemaLayout = RocksDbSchemaLayout {
    identity: StoreIdentity::Canonical,
    pre_baseline_families: &[],
    pre_baseline_reads: &[],
    recognize_pre_baseline: canonical_pre_baseline,
};

/// The part of a 0.x control record the probe reads: the identity and the
/// little-endian u16 schema every 0.x layout starts with.
const PRE_BASELINE_CONTROL_PREFIX_LENGTH: usize = CANONICAL_STORE_IDENTITY.len() + 2;

/// The column families of a store whose schema the binary admits.
///
/// [`Self::column_families`] lists every family the store holds.
/// [`Self::preserved`] names the families a newer admitted schema added that
/// this binary does not compile in. They are preservation obligations: any
/// writer of the store would have to open and keep them. The canonical
/// writer and secondary opens open exactly the families this binary compiles
/// in, so they refuse a store whose inventory lists any.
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

    /// Returns the families a newer admitted schema added, sorted.
    ///
    /// Each one is a preservation obligation, not a family this binary
    /// opens: a writer may change the store only if it keeps every one
    /// unread and unchanged. The canonical opens cannot, so they refuse a
    /// store for which this list is not empty.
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
    /// Locations, headers, journals, and readiness records classify exactly
    /// as [`observe_rocksdb_schema`] describes, so the probe opens only the
    /// `default` family, lists no column family, writes no file, not even an
    /// info log, takes no lock, runs beside a live writer, and fails on a
    /// damaged write-ahead log record. Every file the open reads by name must
    /// be a regular file, and `CURRENT` and the manifest must read the same
    /// before and after the open. With no header,
    /// journal, or readiness record, a
    /// `store_control` record that starts with the canonical identity and a
    /// nonzero little-endian schema is
    /// [`PreBaseline`](crate::schema_admission::StoreContents::PreBaseline),
    /// including 0.x stores that recorded schema 1; only that prefix is
    /// read, whatever the record's length. A canonical store has no
    /// readiness, so any record under the readiness key beside its header is
    /// unreadable; otherwise it never reports a rebuild.
    ///
    /// The probe needs a non-blocking open and the device and inode of a
    /// file, which only Unix targets provide. On any other target, a
    /// directory whose `CURRENT` is a regular file, directly or through a
    /// link, is a permanent [`CanonicalStoreError::PathUnavailable`] error of
    /// kind [`std::io::ErrorKind::Unsupported`] before `RocksDB` opens
    /// anything, and the probe never compares a weaker file identity instead.
    /// A `CURRENT` that is not a regular file is classified as on Unix. A
    /// missing path, an empty directory, and a location that holds no
    /// `RocksDB` file are observed the same way on every target.
    ///
    /// # Callers
    ///
    /// This forwards to [`observe_rocksdb_schema`], a raw probe whose memory
    /// follows the store's unflushed writes and record sizes, and its caller
    /// rules apply unchanged: call it only on a trusted configured store
    /// while opening it, or inside a process whose resource limits cover the
    /// open and every read. No 0.x release calls it. The `zinder migrate`
    /// inspection worker, built only with the `zinder` crate's `migrate`
    /// feature that 0.x releases omit, caps its own address space and core
    /// dumps before it calls this, and the internal candidate 1.x canonical
    /// opens, which no runtime selects, call it on the store they open or
    /// create. The workspace `clippy.toml`
    /// disallows every direct call, so a caller states in an `expect` reason
    /// which condition it meets.
    ///
    /// # Errors
    ///
    /// Returns [`CanonicalStoreError::PathUnavailable`] when the filesystem
    /// cannot be read or, outside Unix, holds a `RocksDB` directory whose
    /// `CURRENT` is a regular file, [`CanonicalStoreError::RocksDbOperation`] when
    /// `RocksDB` cannot open or read a store directory, including a corrupt,
    /// incomplete, or unsupported one, and
    /// [`CanonicalStoreError::ChangedDuringOpen`] when the manifest changed
    /// while the store was opened. None is an observation.
    /// [`CanonicalStoreError::is_transient_read_failure`] tells the caller
    /// whether a bounded retry can help or it must stop.
    #[expect(
        clippy::disallowed_methods,
        reason = "forwards to the raw shared observation with the canonical layout; this method is disallowed in turn, so its own callers meet the trust or confinement condition"
    )]
    pub fn observe_schema(path: impl AsRef<Path>) -> Result<StoreObservation, CanonicalStoreError> {
        let path = path.as_ref();
        observe_rocksdb_schema(path, &CANONICAL_LAYOUT).map_err(|error| probe_error(path, error))
    }

    /// Checks the column-family inventory of a store whose schema
    /// `admitted` opens, before any row is decoded.
    ///
    /// Every family of the binary's schema must exist. A family the binary
    /// does not know is refused unless the store's schema is newer than the
    /// binary's. In that case the inventory lists it in
    /// [`CanonicalSchemaInventory::preserved`] as an obligation for any
    /// writer to keep it. Listing it opens nothing, and the canonical opens
    /// refuse such a store because they open only the families this binary
    /// compiles in.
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
    /// is missing, an unknown family appears at the binary's own schema, or
    /// the store lists more families than any Zinder layout.
    /// Returns [`CanonicalStoreError::PathUnavailable`] when the location
    /// cannot be read or the guard on `CURRENT` refuses it, which
    /// [`rocksdb_column_families`] applies before `RocksDB` lists anything,
    /// with one of two outcomes:
    ///
    /// - Retryable, which [`CanonicalStoreError::is_transient_read_failure`]
    ///   reports as [`Self::observe_schema`] does: a symbolic link whose
    ///   target is missing, whether the link is `CURRENT`, the store path,
    ///   or one of its parents, and, on Unix, a missing manifest. Outside
    ///   Unix, a dangling link reports this not-found error before the
    ///   unsupported refusal below.
    /// - Permanent: on Unix, [`std::io::ErrorKind::InvalidData`] when `CURRENT` or
    ///   the manifest it names resolves to anything but a regular file, a
    ///   directory included, or `CURRENT` names no manifest. Outside Unix,
    ///   [`std::io::ErrorKind::Unsupported`] when `CURRENT` resolves to any
    ///   existing entry, a directory included. A store path that is not a
    ///   directory fails the lookup of its `CURRENT`, such as with
    ///   [`std::io::ErrorKind::NotADirectory`], before the listing.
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
    /// [`rocksdb_column_families`] checks both first through the
    /// observation's own guard: `CURRENT` is opened without blocking, read
    /// only up to the longest manifest name, and checked as a regular file
    /// through the open handle, and the manifest it names must be a regular
    /// file, following links. The check does not depend on `admitted`, which
    /// binds no location, and runs even in a directory that holds no other
    /// `RocksDB` file. Outside Unix the non-blocking open is unavailable, so
    /// any `CURRENT` that resolves to an existing entry, a regular file or a
    /// directory alike, fails closed with [`std::io::ErrorKind::Unsupported`]
    /// before the listing. A dangling link still reports the retryable
    /// not-found error first there, and a location with nothing at `CURRENT`
    /// still goes to the listing. Unlike an observation, the check never
    /// scans the directory for numbered `RocksDB` files, so a numbered link
    /// whose target is missing beside a missing `CURRENT` cannot turn the
    /// listing's permanent error into a retryable one. The listing opens no
    /// write-ahead log, table, or `IDENTITY`, so none is checked. A
    /// `CURRENT` or manifest replaced by a special file after the check is
    /// not detected.
    ///
    /// The check bounds what the listing opens, not what it allocates:
    /// `RocksDB` allocates each manifest record it reads and the name of
    /// every family the manifest creates and has not dropped before a count
    /// or a length is checked, so the listing's memory follows the manifest's
    /// size. [`observe_rocksdb_schema`]'s caller rules therefore apply: pass
    /// the location the admission's observation came from, of a trusted
    /// store the process is configured to open, as part of opening it, or
    /// call this inside a process whose resource limits cover the listing,
    /// never on an arbitrary path outside such a process. The workspace
    /// `clippy.toml` disallows every direct call, so a new caller must state,
    /// in an `expect` reason, which condition it meets.
    #[expect(
        clippy::disallowed_methods,
        reason = "lists the admitted store's families through the shared listing; this method is disallowed in turn, so its own callers meet the trust or confinement condition"
    )]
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
        let column_families =
            rocksdb_column_families(path).map_err(|error| probe_error(path, error))?;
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

fn canonical_pre_baseline(probe: &RocksDbSchemaProbe) -> Result<bool, RocksDbSchemaProbeError> {
    let recognized = probe.read(
        DEFAULT_COLUMN_FAMILY_NAME,
        STORE_CONTROL_KEY,
        usize::MAX,
        is_pre_baseline_control,
    )?;
    Ok(matches!(recognized, ProbeRecord::Inspected(true)))
}

/// Whether `control` is a 0.x canonical control record.
///
/// A 0.x control record starts with the identity and a little-endian u16
/// schema. Every nonzero 0.x schema, including 1, predates the frozen
/// header; no Zinder release wrote schema zero. The rest of the record
/// changed across 0.x schemas, so only this prefix is read, whatever the
/// record's length.
fn is_pre_baseline_control(control: &[u8]) -> bool {
    control
        .get(..PRE_BASELINE_CONTROL_PREFIX_LENGTH)
        .and_then(|prefix| prefix.strip_prefix(CANONICAL_STORE_IDENTITY.as_bytes()))
        .and_then(|rest| rest.first_chunk::<2>())
        .is_some_and(|schema| u16::from_le_bytes(*schema) != 0)
}

/// Observes the canonical store through a handle a runtime already opened,
/// classifying its records as [`RocksDbCanonicalStore::observe_schema`]
/// classifies them at the path.
///
/// A writer calls it under the exclusive ownership its open took, and a
/// secondary after it caught up, so the admission they act on is the one the
/// handle they read through holds, not only what a separate read-only open of
/// the path saw before. It reads only the header, the journal, the readiness
/// key, and, when none exists, the prefix of `store_control`.
pub(super) fn observe_opened_schema(
    path: &Path,
    db: &DB,
) -> Result<StoreObservation, CanonicalStoreError> {
    if let Some(observation) =
        classify_schema_records(db, &CANONICAL_LAYOUT).map_err(|error| probe_error(path, error))?
    {
        return Ok(observation);
    }
    let control = db.get_pinned(STORE_CONTROL_KEY).map_err(|source| {
        CanonicalStoreError::RocksDbOperation {
            operation: "opened schema control read",
            source,
        }
    })?;
    let contents = if control.is_some_and(|control| is_pre_baseline_control(&control)) {
        StoreContents::PreBaseline
    } else {
        StoreContents::Unrecognized
    };
    Ok(StoreObservation::new(contents))
}

/// Opens the read-only admission probe of the store at `path` with exactly
/// the families `inventory` verified there, through the shared probe's
/// guards.
///
/// The bounded open still lists the store once inside those guards, as
/// `open_inventoried_rocksdb_store` describes, but opens the inventory.
#[expect(
    clippy::disallowed_methods,
    reason = "opens the configured canonical store this process is opening, at the location its verified inventory came from"
)]
pub(super) fn open_admitted_probe(
    path: &Path,
    inventory: &CanonicalSchemaInventory,
    resources: impl Into<RocksDbOpenResources>,
) -> Result<BoundedRocksDbOpen, CanonicalStoreError> {
    open_inventoried_rocksdb_store(path, inventory.column_families(), resources)
        .map_err(|error| probe_error(path, error))
}

/// Reads `CURRENT` the way the probe does, with the canonical store's error.
#[cfg(all(test, unix))]
pub(super) fn read_current(path: &Path) -> Result<Vec<u8>, CanonicalStoreError> {
    crate::rocksdb_schema_probe::read_current(path).map_err(|error| probe_error(path, error))
}

/// Observes the store at `path` as [`RocksDbCanonicalStore::observe_schema`]
/// does, against a manifest identity `before` read earlier, or `None` for a
/// directory that had no `CURRENT`.
#[cfg(all(test, unix))]
pub(super) fn observe_rocksdb_store(
    path: &Path,
    before: Option<ManifestIdentity>,
) -> Result<StoreObservation, CanonicalStoreError> {
    crate::rocksdb_schema_probe::observe_rocksdb_store(
        &crate::rocksdb_schema_probe::PinnedManifest { path, before },
        &CANONICAL_LAYOUT,
    )
    .map_err(|error| probe_error(path, error))
}

/// Keeps the canonical store's error for a shared probe failure.
///
/// Read failures keep their kind, so
/// [`CanonicalStoreError::is_transient_read_failure`] classifies them as the
/// probe does; a store past the probe's bounds is refused.
fn probe_error(path: &Path, error: RocksDbSchemaProbeError) -> CanonicalStoreError {
    match error {
        RocksDbSchemaProbeError::PathUnavailable { path, source } => {
            CanonicalStoreError::PathUnavailable { path, source }
        }
        RocksDbSchemaProbeError::RocksDb { operation, source } => {
            CanonicalStoreError::RocksDbOperation { operation, source }
        }
        RocksDbSchemaProbeError::ChangedDuringOpen { path } => {
            CanonicalStoreError::ChangedDuringOpen { path }
        }
        refused @ (RocksDbSchemaProbeError::BoundExceeded { .. }
        | RocksDbSchemaProbeError::FamilyNotOpened { .. }) => {
            CanonicalStoreError::admission(path, refused.to_string())
        }
    }
}
