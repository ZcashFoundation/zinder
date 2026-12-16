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

use std::{fs::Metadata, io, path::Path};

use rust_rocksdb::{DB, DEFAULT_COLUMN_FAMILY_NAME, Options};

use super::{
    CANONICAL_STORE_IDENTITY, CanonicalStoreError, RocksDbCanonicalStore,
    rocksdb::STORE_CONTROL_KEY, stored_set::CANONICAL_DATA_COLUMN_FAMILIES,
};
use crate::{
    RocksDbResourceBudget, open_bounded_rocksdb_read_only_probe,
    schema_admission::{
        AdmittedSchema, HeaderDefect, JournalState, MigrationJournal, SchemaSupport, SchemaVersion,
        StepProgress, StoreContents, StoreEngine, StoreHeader, StoreIdentity, StoreObservation,
    },
};

/// Default-family key of the frozen [`StoreHeader`] record.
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
    /// [`StoreContents::Empty`]. A `RocksDB` store is never empty, even one
    /// that holds no record, and neither is a directory with any other entry.
    /// A symbolic link is followed; one whose target is missing is an error,
    /// never a missing path.
    ///
    /// In a `RocksDB` store, a header decides the contents. Without one, a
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
    /// unflushed writes it reads from the write-ahead log.
    ///
    /// # Errors
    ///
    /// Returns [`CanonicalStoreError::PathUnavailable`] when the filesystem
    /// cannot be read, and [`CanonicalStoreError::RocksDbOperation`] when
    /// `RocksDB` cannot open or read a store directory, including a corrupt,
    /// incomplete, or unsupported one. Neither is an observation.
    /// [`CanonicalStoreError::is_transient_read_failure`] tells the caller
    /// whether a bounded retry can help or it must stop.
    pub fn observe_schema(path: impl AsRef<Path>) -> Result<StoreObservation, CanonicalStoreError> {
        let path = path.as_ref();
        match location_contents(path)? {
            Location::Empty => return Ok(StoreObservation::new(StoreContents::Empty)),
            Location::Unrecognized => {
                return Ok(StoreObservation::new(StoreContents::Unrecognized));
            }
            Location::RocksDb => {}
        }
        let probe = open_bounded_rocksdb_read_only_probe(
            path,
            &[DEFAULT_COLUMN_FAMILY_NAME],
            RocksDbResourceBudget::read_only_probe_defaults(),
        )
        .map_err(|source| rocksdb_error("schema probe read-only open", source))?;
        let read = |key: &[u8], operation| {
            probe
                .db
                .get(key)
                .map_err(|source| rocksdb_error(operation, source))
        };
        let header = read(STORE_HEADER_KEY, "schema probe header read")?;
        let journal = read(MIGRATION_JOURNAL_KEY, "schema probe journal read")?
            .map(|encoded| decode_journal(&encoded));
        let contents = match (header, journal) {
            (Some(encoded), _) => StoreHeader::decode(&encoded).map_or_else(
                |defect| StoreContents::InvalidHeader { defect },
                StoreContents::Header,
            ),
            (None, Some(_)) => StoreContents::InvalidHeader {
                defect: HeaderDefect::MissingHeader,
            },
            (None, None) => {
                if read(STORE_CONTROL_KEY, "schema probe control read")?
                    .is_some_and(|control| is_pre_baseline_control(&control))
                {
                    StoreContents::PreBaseline
                } else {
                    StoreContents::Unrecognized
                }
            }
        };
        Ok(StoreObservation::new(contents).with_journal(journal.unwrap_or(JournalState::Absent)))
    }

    /// Checks the column-family inventory of a store whose schema
    /// `admitted` opens, before any row is decoded.
    ///
    /// Every family of the binary's schema must exist. A family the binary
    /// does not know is refused unless the store's schema is newer than the
    /// binary's, in which case the admitted floor promises it is safe to
    /// keep, and it is preserved.
    ///
    /// # Errors
    ///
    /// Returns [`CanonicalStoreError::AdmissionRefused`] when `admitted` is not
    /// a canonical admission for [`Self::schema_support`], a required family
    /// is missing, or an unknown family appears at the binary's own schema.
    /// Returns [`CanonicalStoreError::RocksDbOperation`] when the families
    /// cannot be listed.
    pub fn admitted_inventory(
        path: impl AsRef<Path>,
        admitted: AdmittedSchema,
    ) -> Result<CanonicalSchemaInventory, CanonicalStoreError> {
        let path = path.as_ref();
        if admitted.store().identity() != StoreIdentity::Canonical
            || admitted.binary_schema() != SchemaVersion::BASELINE
        {
            return Err(CanonicalStoreError::admission(
                path,
                format!(
                    "no canonical inventory for binary schema {} of a {} store",
                    admitted.binary_schema(),
                    admitted.store().identity().as_str()
                ),
            ));
        }
        let mut column_families = DB::list_cf(&Options::default(), path)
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

enum Location {
    Empty,
    Unrecognized,
    RocksDb,
}

/// Classifies the filesystem location without opening `RocksDB`.
fn location_contents(path: &Path) -> Result<Location, CanonicalStoreError> {
    let unavailable = |source| CanonicalStoreError::PathUnavailable {
        path: path.to_path_buf(),
        source,
    };
    let Some(metadata) = existing_metadata(path).map_err(unavailable)? else {
        return Ok(Location::Empty);
    };
    if !metadata.is_dir() {
        return Ok(Location::Unrecognized);
    }
    let mut entries = std::fs::read_dir(path).map_err(unavailable)?;
    if entries.next().transpose().map_err(unavailable)?.is_none() {
        return Ok(Location::Empty);
    }
    // `CURRENT` names the live manifest of every `RocksDB` directory.
    match existing_metadata(&path.join("CURRENT")).map_err(unavailable)? {
        Some(current) if current.is_file() => Ok(Location::RocksDb),
        Some(_) | None => Ok(Location::Unrecognized),
    }
}

/// Returns the metadata `path` resolves to, or `None` when nothing, not even
/// a symbolic link, exists there. A link whose target is missing is an error.
fn existing_metadata(path: &Path) -> io::Result<Option<Metadata>> {
    match std::fs::symlink_metadata(path) {
        Ok(link) if link.is_symlink() => std::fs::metadata(path).map(Some),
        Ok(metadata) => Ok(Some(metadata)),
        Err(error) if error.kind() == io::ErrorKind::NotFound => Ok(None),
        Err(error) => Err(error),
    }
}

fn is_pre_baseline_control(control: &[u8]) -> bool {
    // A 0.x control record starts with the identity and a little-endian u16
    // schema. Every nonzero 0.x schema, including 1, predates the frozen
    // header; no Zinder release wrote schema zero.
    control
        .strip_prefix(CANONICAL_STORE_IDENTITY.as_bytes())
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
    not(test),
    expect(
        dead_code,
        reason = "the 1.x upgrade runner writes journals; only tests write them today"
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
