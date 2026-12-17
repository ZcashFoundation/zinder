//! Read-only schema observation shared by every `RocksDB` store layout.
//!
//! Canonical, wallet, and materialized-view stores keep the frozen
//! [`StoreHeader`] in their `default` family under [`STORE_HEADER_KEY`] and an
//! unfinished blocking step's journal under [`MIGRATION_JOURNAL_KEY`]. A
//! derived store also keeps its build readiness there under
//! [`STORE_READINESS_KEY`], in the schema-independent form
//! [`DerivedStoreReadiness`] defines. [`observe_rocksdb_schema`] reads those
//! keys through the bounded read-only admission probe and applies the
//! classification every layout shares. A [`RocksDbSchemaLayout`] adds only how
//! a store written before the 1.0 baseline is positively recognized.
//!
//! The probe never creates, repairs, locks, or logs into the store, and runs
//! beside a live writer, whose unflushed records it reads from the write-ahead
//! log. A failure to read the location is a [`RocksDbSchemaProbeError`] and
//! never an observation.

use std::{
    fs::{File, Metadata},
    io::{self, Read},
    path::{Path, PathBuf},
};

use rust_rocksdb::{DB, DEFAULT_COLUMN_FAMILY_NAME, ReadOptions};
use thiserror::Error;

use crate::{
    BoundedRocksDbOpen, RocksDbOpenResources, RocksDbResourceBudget,
    kv::{is_missing_rotated_file_status, list_rocksdb_column_families},
    open_bounded_rocksdb_read_only_probe,
    schema_admission::{
        HeaderDefect, JournalState, MigrationJournal, RebuildState, STORE_HEADER_MAGIC,
        SchemaVersion, StepProgress, StoreContents, StoreHeader, StoreIdentity, StoreObservation,
    },
};

/// Default-family key of the frozen [`StoreHeader`] record.
pub const STORE_HEADER_KEY: &[u8] = b"store_header";
/// Default-family key of an unfinished blocking step's journal record.
pub const MIGRATION_JOURNAL_KEY: &[u8] = b"migration_journal";
/// Default-family key of a derived store's [`DerivedStoreReadiness`] record.
pub const STORE_READINESS_KEY: &[u8] = b"store_readiness";
/// Leading bytes of every encoded journal record.
const MIGRATION_JOURNAL_MAGIC: [u8; 8] = *b"ZNDRMJNL";
const PROGRESS_ABSENT: u8 = 0;
const PROGRESS_PRESENT: u8 = 1;
/// Leading bytes of every encoded readiness record.
const STORE_READINESS_MAGIC: [u8; 8] = *b"ZNDRSRDY";
const READINESS_BUILDING: u8 = 1;
const READINESS_READY: u8 = 2;
/// The only length a readiness record has: the magic and one state byte.
const STORE_READINESS_LENGTH: usize = STORE_READINESS_MAGIC.len() + 1;

/// The longest header the frozen shape encodes: the magic, a one-byte
/// identity length, the longest identity that length allows, the network, the
/// schema, and the floor. A longer record is a header defect.
const STORE_HEADER_MAXIMUM_LENGTH: usize =
    STORE_HEADER_MAGIC.len() + 1 + u8::MAX as usize + 4 + 2 + 2;
/// The longest journal record: the magic, three schemas, the checksum, the
/// progress tag, and both progress units. A longer record is unreadable.
const MIGRATION_JOURNAL_MAXIMUM_LENGTH: usize = MIGRATION_JOURNAL_MAGIC.len() + 6 + 32 + 1 + 16;

/// The most column families a probed store may list. A store that lists more
/// matches no layout Zinder wrote.
pub const MAXIMUM_PROBED_COLUMN_FAMILIES: usize = 1024;
/// The longest column-family name a probed store may list.
pub const MAXIMUM_PROBED_COLUMN_FAMILY_NAME_BYTES: usize = 255;

/// A failure to read a `RocksDB` store location. It is never an observation.
#[derive(Debug, Error)]
#[non_exhaustive]
pub enum RocksDbSchemaProbeError {
    /// The filesystem could not be read at the store location.
    #[error("store path {path} is unavailable: {source}")]
    PathUnavailable {
        /// The path that failed.
        path: PathBuf,
        /// The filesystem failure.
        #[source]
        source: io::Error,
    },
    /// `RocksDB` could not open or read the store, including a corrupt,
    /// incomplete, or unsupported one.
    #[error("rocksdb {operation} failed: {source}")]
    RocksDb {
        /// The probe step that failed.
        operation: &'static str,
        /// The `RocksDB` failure.
        #[source]
        source: rust_rocksdb::Error,
    },
    /// The store holds more metadata than any layout Zinder wrote, so the
    /// probe stopped before reading it all.
    #[error("store metadata exceeds the probe bound: {bound}")]
    BoundExceeded {
        /// The bound the store exceeded.
        bound: &'static str,
    },
    /// The store holds a column family that this probe did not open, so it
    /// cannot read it.
    #[error("schema probe did not open column family {family}")]
    FamilyNotOpened {
        /// The family the caller tried to read.
        family: String,
    },
    /// `CURRENT` or the live manifest of the store changed while the probe
    /// listed or opened it, or a record the probe read in one open changed
    /// before a later open, so what it read may join two states of the store
    /// and is not an observation.
    #[error("store {path} changed while the schema probe read it")]
    ChangedDuringOpen {
        /// The store directory that changed.
        path: PathBuf,
    },
}

impl RocksDbSchemaProbeError {
    /// Reports whether a small, fixed number of retries can clear this
    /// failure.
    ///
    /// Only these are transient: an interrupted, timed-out, would-block, or
    /// busy filesystem call; a symbolic link whose target is missing, as when
    /// its volume is not mounted yet; a busy, timed-out, or try-again
    /// `RocksDB` status; a `MANIFEST-*`, table (`<n>.sst` or `<n>.ldb`), or
    /// numbered write-ahead log file that `RocksDB` reports missing; and [`Self::ChangedDuringOpen`],
    /// a store that a live writer changed while the probe read it. A live
    /// writer deletes its previous manifest once `CURRENT` names the next
    /// one, deletes the table files its compaction replaced, and deletes a
    /// log once a flush covers it, so a read-only open beside it can lose
    /// that race and succeed on the next attempt. The same failures also
    /// report a file or link target that is gone for good, so a caller
    /// retries a fixed number of times and then reports the failure as
    /// permanent. Every other failure, including [`Self::BoundExceeded`] and
    /// [`Self::FamilyNotOpened`], is permanent.
    #[must_use]
    pub fn is_transient_read_failure(&self) -> bool {
        match self {
            Self::PathUnavailable { source, .. } => is_transient_path_failure(source.kind()),
            Self::RocksDb { source, .. } => {
                is_transient_rocksdb_status(&source.kind(), source.as_ref())
            }
            Self::ChangedDuringOpen { .. } => true,
            Self::BoundExceeded { .. } | Self::FamilyNotOpened { .. } => false,
        }
    }
}

/// The filesystem failures a bounded retry of a store read can clear. A
/// missing path here is a symbolic link whose target is missing, since a
/// location that does not exist at all observes as empty.
pub(crate) const fn is_transient_path_failure(kind: io::ErrorKind) -> bool {
    matches!(
        kind,
        io::ErrorKind::NotFound
            | io::ErrorKind::Interrupted
            | io::ErrorKind::TimedOut
            | io::ErrorKind::WouldBlock
            | io::ErrorKind::ResourceBusy
    )
}

/// The `RocksDB` statuses a bounded retry of a store read can clear.
pub(crate) fn is_transient_rocksdb_status(kind: &rust_rocksdb::ErrorKind, message: &str) -> bool {
    matches!(
        kind,
        rust_rocksdb::ErrorKind::Busy
            | rust_rocksdb::ErrorKind::TimedOut
            | rust_rocksdb::ErrorKind::TryAgain
    ) || is_missing_rotated_file_status(kind, message)
}

/// The build readiness a derived `RocksDB` store records beside its header.
///
/// Its byte form is independent of the store's schema, so a binary of any
/// schema reads the readiness of a store of any other: the magic `ZNDRSRDY`
/// and one state byte, `1` for [`Self::Building`] and `2` for
/// [`Self::Ready`]. Any other record under [`STORE_READINESS_KEY`] is
/// [`RebuildState::Unreadable`]. It says nothing else about the build; the
/// layout's own control records hold that.
///
/// The record is 1.x metadata. In a store without a header, or beside a
/// canonical header, any record under the key, even a READY one, contradicts
/// the store and is never read as readiness.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum DerivedStoreReadiness {
    /// The store's header is recorded and its data is not yet READY.
    Building,
    /// The store's data is READY.
    Ready,
}

impl DerivedStoreReadiness {
    /// Encodes the readiness record a derived writer stores under
    /// [`STORE_READINESS_KEY`].
    #[must_use]
    pub const fn encode(self) -> [u8; STORE_READINESS_LENGTH] {
        let [m0, m1, m2, m3, m4, m5, m6, m7] = STORE_READINESS_MAGIC;
        let state = match self {
            Self::Building => READINESS_BUILDING,
            Self::Ready => READINESS_READY,
        };
        [m0, m1, m2, m3, m4, m5, m6, m7, state]
    }
}

/// Projects a readiness record into the rebuild state. Only the exact byte
/// forms [`DerivedStoreReadiness::encode`] writes are readable.
fn decode_readiness(encoded: &[u8]) -> RebuildState {
    match encoded {
        [magic @ .., state]
            if encoded.len() == STORE_READINESS_LENGTH && magic == STORE_READINESS_MAGIC =>
        {
            match *state {
                READINESS_BUILDING => RebuildState::Unfinished,
                READINESS_READY => RebuildState::Absent,
                _ => RebuildState::Unreadable,
            }
        }
        _ => RebuildState::Unreadable,
    }
}

/// What one `RocksDB` store layout adds to the shared observation: how a store
/// it wrote before the 1.0 baseline is positively recognized.
#[derive(Clone, Copy, Debug)]
pub struct RocksDbSchemaLayout {
    /// The identity this layout's 1.x header records. A derived identity's
    /// header has its [`DerivedStoreReadiness`] read.
    pub identity: StoreIdentity,
    /// Column families every 0.x store of this layout holds. A store without
    /// one of them is unrecognized before [`Self::recognize_pre_baseline`]
    /// runs. When this and [`Self::pre_baseline_reads`] are both empty, the
    /// probe does not list the store's families.
    pub pre_baseline_families: &'static [&'static str],
    /// The families besides `default` that [`Self::recognize_pre_baseline`]
    /// reads. Each must also be in [`Self::pre_baseline_families`]. A read of
    /// any other family the store lists fails with
    /// [`RocksDbSchemaProbeError::FamilyNotOpened`].
    pub pre_baseline_reads: &'static [&'static str],
    /// Whether a store with no header, journal, or readiness record, holding
    /// every
    /// [`Self::pre_baseline_families`] entry, positively matches a layout
    /// this store kind wrote before the 1.0 baseline. Anything it does not
    /// recognize is unrecognized, never empty or rebuildable.
    pub recognize_pre_baseline: fn(&RocksDbSchemaProbe) -> Result<bool, RocksDbSchemaProbeError>,
}

/// A read-only `RocksDB` record that a probe inspected in place.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum ProbeRecord<T> {
    /// No record exists under the key, or the store lacks the family.
    Absent,
    /// The record is longer than the caller's bound, so it was not inspected.
    Oversized,
    /// What the caller's inspection returned.
    Inspected(T),
}

/// Bounds on a probe's prefix scan. Each is checked before the caller sees
/// an entry, and none allocates.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct ProbeScanBounds {
    /// The most entries the prefix may hold.
    pub entries: usize,
    /// The longest key suffix after the prefix, the part the visitor
    /// receives.
    pub key_bytes: usize,
    /// The longest value.
    pub value_bytes: usize,
    /// The most bytes all entries may hold together, counting each whole
    /// key, prefix included, and each value. A key equal to the prefix with
    /// an empty value still counts the prefix's length.
    pub total_bytes: usize,
}

/// The end of a bounded prefix scan.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum ProbeScan {
    /// Every entry under the prefix was within the bounds and visited.
    Complete {
        /// How many entries were visited.
        entries: usize,
    },
    /// An entry exceeded a bound, so the scan stopped before visiting it.
    Exceeded,
}

/// A bounded read-only open of one store with the requested column families
/// opened. It exposes only bounded, in-place reads.
///
/// A probe [`Self::open`] returns has the store's families listed. One that
/// [`observe_rocksdb_schema`] hands to a layout with no
/// [`RocksDbSchemaLayout::pre_baseline_families`] and no
/// [`RocksDbSchemaLayout::pre_baseline_reads`] opens only `default` and lists
/// nothing, so that recognition never pays for a listing it does not use.
pub struct RocksDbSchemaProbe {
    open: BoundedRocksDbOpen,
    /// The store's families, sorted, or `None` when the probe did not list
    /// them.
    column_families: Option<Vec<String>>,
}

impl RocksDbSchemaProbe {
    /// Opens the `RocksDB` store at `path` read-only through the bounded
    /// admission probe, with `default` and each of `families` the store
    /// holds. It creates no file, writes no info log, and takes no lock.
    ///
    /// Before `RocksDB` reads anything, the location passes the guards
    /// [`observe_rocksdb_schema`] applies: `CURRENT` is read without blocking
    /// and it and the manifest it names must be regular files, and every file
    /// the open reads by name must be a regular file, so the open never
    /// blocks on a FIFO or device in their place. The store's column families
    /// then get one explicit listing, as [`rocksdb_column_families`] lists
    /// them, and the open reuses that listing instead of listing again; the
    /// engine still reads the manifest and allocates every family name it
    /// records as it opens, and a failed direct open that retries with
    /// buffered I/O can repeat that. A missing path or a directory with no
    /// `CURRENT` goes to that listing, which fails without creating anything,
    /// and a path that is not a directory is refused before it. The listing
    /// and the open must find the `CURRENT` and manifest the guards read, as
    /// an observation's opens must. Outside Unix, a `CURRENT` that resolves
    /// to any existing entry, a directory included, is refused before the
    /// listing, as [`rocksdb_column_families`] describes.
    ///
    /// # Callers
    ///
    /// The open replays the logged writes of `default` and each opened
    /// family into memtables, so its memory follows the writer's unflushed
    /// writes to them. It is therefore a raw probe
    /// that [`observe_rocksdb_schema`]'s caller rules govern, and the
    /// workspace `clippy.toml` disallows every direct call.
    ///
    /// # Errors
    ///
    /// Returns [`RocksDbSchemaProbeError::PathUnavailable`] when the location
    /// cannot be read or fails a guard, including the permanent
    /// [`io::ErrorKind::Unsupported`] refusal outside Unix,
    /// [`RocksDbSchemaProbeError::RocksDb`] when `RocksDB` cannot list the
    /// families or open the store,
    /// [`RocksDbSchemaProbeError::BoundExceeded`] when the store lists more
    /// families, or longer names, than any Zinder layout, and
    /// [`RocksDbSchemaProbeError::ChangedDuringOpen`] when `CURRENT` or the
    /// manifest changed while the store was listed or opened.
    pub fn open(path: &Path, families: &[&str]) -> Result<Self, RocksDbSchemaProbeError> {
        let pinned = PinnedManifest {
            path,
            before: guard_engine_access(path, EngineAccess::Open)?,
        };
        let column_families = pinned.confirm(list_column_families(path))?;
        Self::open_listed(&pinned, families, column_families)
    }

    /// Opens `default` and each of `families` that `column_families`, the
    /// store's listing, holds, without listing the store again, provided the
    /// manifest is still the one `pinned` recorded.
    fn open_listed(
        pinned: &PinnedManifest<'_>,
        families: &[&str],
        column_families: Vec<String>,
    ) -> Result<Self, RocksDbSchemaProbeError> {
        let opened: Vec<&str> = std::iter::once(DEFAULT_COLUMN_FAMILY_NAME)
            .chain(
                families
                    .iter()
                    .copied()
                    .filter(|family| *family != DEFAULT_COLUMN_FAMILY_NAME)
                    .filter(|family| column_families.iter().any(|found| found == family)),
            )
            .collect();
        let open = pinned.open(&opened)?;
        Ok(Self {
            open,
            column_families: Some(column_families),
        })
    }

    /// Returns every column family the store lists, sorted, or `None` when
    /// this probe did not list them.
    #[must_use]
    pub fn column_families(&self) -> Option<&[String]> {
        self.column_families.as_deref()
    }

    /// Reports whether the store lists `family`, or `None` when this probe
    /// did not list the store's families.
    #[must_use]
    pub fn has_family(&self, family: &str) -> Option<bool> {
        self.column_families()
            .map(|listed| listed.iter().any(|found| found == family))
    }

    /// Reads `key` from `family` into `RocksDB`'s pinned buffer and, when the
    /// record is at most `maximum_bytes` long, passes it to `inspect` without
    /// copying it. The buffer is released before this returns.
    ///
    /// # Errors
    ///
    /// Returns [`RocksDbSchemaProbeError::RocksDb`] when the read fails, and
    /// [`RocksDbSchemaProbeError::FamilyNotOpened`] when this probe did not
    /// open `family` and the store holds it or was not listed.
    pub fn read<T>(
        &self,
        family: &str,
        key: &[u8],
        maximum_bytes: usize,
        inspect: impl FnOnce(&[u8]) -> T,
    ) -> Result<ProbeRecord<T>, RocksDbSchemaProbeError> {
        let read_options = uncached_read_options();
        let pinned = if family == DEFAULT_COLUMN_FAMILY_NAME {
            self.open.db.get_pinned_opt(key, &read_options)
        } else {
            let Some(handle) = self.open.db.cf_handle(family) else {
                return self.absent_family(family);
            };
            self.open.db.get_pinned_cf_opt(&handle, key, &read_options)
        }
        .map_err(|source| rocksdb_error("schema probe layout read", source))?;
        Ok(match pinned {
            None => ProbeRecord::Absent,
            Some(record) if record.len() > maximum_bytes => ProbeRecord::Oversized,
            Some(record) => ProbeRecord::Inspected(inspect(&record)),
        })
    }

    /// Visits each entry of `family` whose key starts with `prefix`, in key
    /// order, passing the key after the prefix and the value in place.
    ///
    /// The scan stops with [`ProbeScan::Exceeded`] before visiting an entry
    /// past any of `bounds`: one entry more than [`ProbeScanBounds::entries`],
    /// a key suffix longer than [`ProbeScanBounds::key_bytes`], a value
    /// longer than [`ProbeScanBounds::value_bytes`], or an entry that brings
    /// the whole keys, `prefix` included, and values visited so far past
    /// [`ProbeScanBounds::total_bytes`]. An entry that stops the scan is
    /// never visited.
    ///
    /// # Errors
    ///
    /// Returns [`RocksDbSchemaProbeError::RocksDb`] when the iteration fails,
    /// and [`RocksDbSchemaProbeError::FamilyNotOpened`] when this probe did
    /// not open `family` and the store holds it or was not listed.
    pub fn scan_prefix(
        &self,
        family: &str,
        prefix: &[u8],
        bounds: ProbeScanBounds,
        mut visit: impl FnMut(&[u8], &[u8]),
    ) -> Result<ProbeScan, RocksDbSchemaProbeError> {
        let mut iterator = if family == DEFAULT_COLUMN_FAMILY_NAME {
            self.open.db.raw_iterator_opt(uncached_read_options())
        } else {
            let Some(handle) = self.open.db.cf_handle(family) else {
                return self
                    .absent_family(family)
                    .map(|_: ProbeRecord<()>| ProbeScan::Complete { entries: 0 });
            };
            self.open
                .db
                .raw_iterator_cf_opt(&handle, uncached_read_options())
        };
        iterator.seek(prefix);
        let mut entries = 0usize;
        let mut total_bytes = 0usize;
        let mut exceeded = false;
        while iterator.valid() {
            let (Some(key), Some(record)) = (iterator.key(), iterator.value()) else {
                break;
            };
            let Some(suffix) = key.strip_prefix(prefix) else {
                break;
            };
            // The whole key counts toward the total, prefix included, and a
            // sum past `usize::MAX` is past every bound.
            let total = key
                .len()
                .checked_add(record.len())
                .and_then(|entry_bytes| total_bytes.checked_add(entry_bytes));
            let within = entries < bounds.entries
                && suffix.len() <= bounds.key_bytes
                && record.len() <= bounds.value_bytes;
            match total {
                Some(total) if within && total <= bounds.total_bytes => total_bytes = total,
                _ => {
                    exceeded = true;
                    break;
                }
            }
            visit(suffix, record);
            entries += 1;
            iterator.next();
        }
        iterator
            .status()
            .map_err(|source| rocksdb_error("schema probe layout scan", source))?;
        Ok(if exceeded {
            ProbeScan::Exceeded
        } else {
            ProbeScan::Complete { entries }
        })
    }

    /// A family this probe holds no handle for reads as absent only when the
    /// store's listing lacks it. Without a listing the probe cannot tell, so
    /// the read fails.
    fn absent_family<T>(&self, family: &str) -> Result<ProbeRecord<T>, RocksDbSchemaProbeError> {
        if self.has_family(family) == Some(false) {
            Ok(ProbeRecord::Absent)
        } else {
            Err(RocksDbSchemaProbeError::FamilyNotOpened {
                family: family.to_owned(),
            })
        }
    }
}

/// Observes the `RocksDB` store at `path` for schema admission without
/// changing it.
///
/// Only a missing path and an empty directory are [`StoreContents::Empty`]. A
/// path is missing only when its last component is absent from a directory,
/// or from a parent that is itself missing this way. A `RocksDB` store is
/// never empty, even one that holds no record, and neither is a directory
/// with any other entry. A symbolic link is followed; one whose target is
/// missing, as the path or as any of its parents, is an error, never a
/// missing path. A directory that lost its `CURRENT` file but still holds a
/// numbered `RocksDB` file, such as a `MANIFEST-<n>` or a `<n>.ldb` table,
/// directly or through a link, is an incomplete store: the read-only open
/// reports it as an error, never as [`StoreContents::Unrecognized`]. A numbered link whose target is
/// missing is an error. Before the open, the probe reads `CURRENT` without
/// blocking and requires that it and the manifest it names are regular
/// files, so it never opens a FIFO or device the directory holds in their
/// place. It also requires that every file the engine would open by a name
/// in the directory, each `<n>.log`, `<n>.sst`, `<n>.ldb`, and `<n>.blob`, and
/// `IDENTITY`, is a regular file or a link to one. Any other such entry is a
/// permanent error. One that disappears during the check, or a link to a
/// missing file, is left to the open. When the open needs a log or table it
/// cannot find, the failure depends on how the engine reports it and on the
/// manifest. A missing-file I/O error is a transient read error. Recovery
/// that reports the file as corruption while the manifest reads the same
/// before and after the open is a permanent error, because the store has
/// lost a file its manifest still names. A manifest that changed around the
/// open makes either failure [`RocksDbSchemaProbeError::ChangedDuringOpen`],
/// which a caller retries. One observation scans the directory for these
/// guards once; the listing and opens that follow do not repeat them.
///
/// The engine reads the manifest before it lists the logs to replay, so a
/// live writer that flushes in between could delete a log the open still
/// needs and hide its records. The guards therefore record `CURRENT` and the
/// manifest's device, inode, and length, and every listing and open the
/// observation makes must find them unchanged once it returns, so all of
/// them read one manifest state. A store whose header, journal, and
/// readiness keys the first open found absent must still lack them in the
/// open that recognizes a 0.x layout. Any difference is
/// [`RocksDbSchemaProbeError::ChangedDuringOpen`], never an observation.
///
/// The guards need a non-blocking open and the device and inode of a file,
/// which only Unix targets provide. On any other target, a directory whose
/// `CURRENT` is a regular file, directly or through a link, is a permanent
/// [`RocksDbSchemaProbeError::PathUnavailable`] error of kind
/// [`io::ErrorKind::Unsupported`] naming `CURRENT`, before `RocksDB` opens
/// anything, and the probe never compares a weaker file identity instead. A
/// `CURRENT` that is not a regular file is classified as on Unix, so the
/// directory is unrecognized without numbered `RocksDB` files and refused as
/// invalid data with them. [`RocksDbSchemaProbe::open`] and
/// [`rocksdb_column_families`] refuse any `CURRENT` that resolves to an
/// existing entry, a directory included, with the same unsupported error. A
/// link whose target is missing still reports its retryable not-found error
/// first. A missing path, an empty directory, and a location that holds no
/// `RocksDB` file are observed, and an incomplete store refused, the same way
/// on every target.
///
/// The probe first opens only the `default` family and reads the header, the
/// journal, and the readiness record, so they classify the store before
/// anything specific to a schema or a layout is read. A header decides the
/// contents whatever else the store holds, classified by
/// [`StoreContents::from_encoded_header`]: a record whose frame is intact but
/// whose fields are defective is [`StoreContents::DefectiveHeader`] and keeps
/// the identity and network it names, so the decision refuses a foreign one
/// as foreign, and a broken frame is [`StoreContents::InvalidHeader`]. Neither
/// has its readiness read, and both report [`RebuildState::Absent`]. A
/// decoded header that names
/// `layout`'s derived identity has its [`DerivedStoreReadiness`] read whatever
/// its schema or network: a missing or malformed record is
/// [`RebuildState::Unreadable`], never READY. A canonical header has no
/// readiness, so any record under [`STORE_READINESS_KEY`] beside it, even a
/// READY one, is [`RebuildState::Unreadable`]; without one it reports
/// [`RebuildState::Absent`]. A header of another derived identity reports
/// [`RebuildState::Absent`]. The decision refuses a foreign lineage or
/// network before it consults readiness, so neither changes that refusal.
///
/// Without a header, a migration journal or a readiness record, readable or
/// not, is 1.x metadata, so the store is [`StoreContents::InvalidHeader`]
/// with [`HeaderDefect::MissingHeader`] whatever earlier layout it also
/// resembles. It keeps its journal state, and a readiness record, which no
/// header explains, is [`RebuildState::Unreadable`]. Only with none of the
/// three keys does `layout` recognize a 0.x store, which is then
/// [`StoreContents::PreBaseline`]; any other location is
/// [`StoreContents::Unrecognized`]. The probe makes an explicit listing of
/// the store's column families for that only when the layout requires or
/// reads a family besides `default`, and then only once.
///
/// Every open is a schema inspection of the bounded read-only probe, so it
/// makes no explicit family listing of a directory, though the engine still
/// reads the manifest and allocates every family name it records, with no
/// hard bound on that memory, and writes no file, not even an info log, takes no lock, and
/// runs beside a live writer, whose unflushed writes it reads from the
/// write-ahead log. A damaged record in the middle of a log fails the open
/// instead of ending the replay. An incomplete record at the end of a log
/// file, any log file and not only the newest, still ends that file's replay,
/// as when the writer is appending it, so a journal or readiness record whose
/// logged write was cut short there is observed as absent. A store with no
/// log file is a permanent corruption error, never an observation. So is a
/// log a later log records as its predecessor, unless the manifest marks it
/// obsolete, when it is missing or differs from the recorded size or last
/// sequence number, and a log the manifest records with a synced size when
/// it is missing or shorter than that size. Zinder's writers record neither,
/// and no writer records the newest log, so while another log file remains,
/// the loss of an untracked log, including the newest under any writer,
/// reads as a store without that log's records. A store whose only log is
/// lost is still refused. An observation therefore cannot by itself
/// authorize destructive work. A runner that
/// mutates data on its strength must first durably sync the log and flush
/// the `default` family's records to a table file, then observe again while
/// it holds writer exclusivity; no runtime does this yet.
///
/// Each record is read through a pinned `RocksDB` buffer, one at a time,
/// without filling the block cache, and never copied. A header or journal
/// longer than its frozen shape allows is a defect without being decoded.
/// These bounds limit the probe's own work, not its memory. The 4 MiB budget
/// of the bounded open limits the block cache only. A read-only open cannot
/// flush, so it replays the logged writes of every family it opens into
/// memtables: `default`, and the families a layout's 0.x recognition reads,
/// such as the view container's `consumer_metadata`. That memory follows
/// the writer's unflushed writes to those families. `RocksDB` also
/// allocates each whole record it returns and each whole table block it
/// reads before the probe sees a length, so one oversized record or block is
/// loaded in full before it is refused.
///
/// # Callers
///
/// This and every public entry that opens a store through it or through
/// [`RocksDbSchemaProbe::open`] are raw probes: nothing here bounds the
/// memory a call allocates. Call one only on a trusted store that the
/// process is configured to open, as part of opening it, or inside a
/// process whose resource limits cover both the open and every read.
/// Inspecting an arbitrary path without opening it as a configured store
/// requires such a confined process; without one, refuse the path. The
/// workspace `clippy.toml` disallows every direct call, so a caller states
/// in an `expect` reason which condition it meets, and a public wrapper that
/// forwards to one is disallowed in turn so the obligation reaches its own
/// callers. No 0.x release calls such an entry. The `zinder migrate`
/// inspection worker, built only with the `zinder` crate's `migrate`
/// feature that 0.x releases omit, caps its own address space and core
/// dumps before it calls `RocksDbCanonicalStore::observe_schema`. The
/// canonical builder, writer, and secondary opens also call one, under an
/// internal candidate 1.x admission that no runtime selects.
///
/// [`rocksdb_column_families`] and the canonical and wallet inventories
/// built on it never open the store or replay a write-ahead log, but they
/// fall under the same rules. `RocksDB` allocates each manifest record it
/// reads and the name of every family the manifest creates and has not
/// dropped before a count or length can be checked, so a listing's memory
/// follows the manifest's size. The workspace `clippy.toml` disallows them
/// too: pass the location an admission's observation came from, of a trusted
/// configured store while opening it, or list inside a resource-confined
/// process.
///
/// # Errors
///
/// Returns [`RocksDbSchemaProbeError::PathUnavailable`] when the filesystem
/// cannot be read or, outside Unix, holds a `RocksDB` directory whose
/// `CURRENT` is a regular file, [`RocksDbSchemaProbeError::RocksDb`] when `RocksDB` cannot
/// open or read the store, including a corrupt, incomplete, or unsupported
/// one, and [`RocksDbSchemaProbeError::ChangedDuringOpen`] when the store
/// changed while it was read. None is an observation.
pub fn observe_rocksdb_schema(
    path: &Path,
    layout: &RocksDbSchemaLayout,
) -> Result<StoreObservation, RocksDbSchemaProbeError> {
    match location_contents(path, EngineAccess::Open)? {
        Location::Empty => Ok(StoreObservation::new(StoreContents::Empty)),
        Location::Unrecognized => Ok(StoreObservation::new(StoreContents::Unrecognized)),
        Location::RocksDb(before) => {
            observe_rocksdb_store(&PinnedManifest { path, before }, layout)
        }
    }
}

/// Observes the `RocksDB` directory `pinned` names, whose guards passed and
/// recorded `pinned`'s manifest identity, as [`observe_rocksdb_schema`]
/// describes.
pub(crate) fn observe_rocksdb_store(
    pinned: &PinnedManifest<'_>,
    layout: &RocksDbSchemaLayout,
) -> Result<StoreObservation, RocksDbSchemaProbeError> {
    let default_only = pinned.open(&[DEFAULT_COLUMN_FAMILY_NAME])?;
    if let Some(observation) = classify_schema_records(&default_only.db, layout)? {
        return Ok(observation);
    }
    let contents = if recognize_pre_baseline(pinned, default_only, layout)? {
        StoreContents::PreBaseline
    } else {
        StoreContents::Unrecognized
    };
    Ok(StoreObservation::new(contents))
}

/// Classifies the schema records of an open `db` as
/// [`observe_rocksdb_schema`] does.
///
/// It returns `None` when the store holds no header, journal, or readiness
/// record, so only the layout's 0.x recognition can classify it.
///
/// `db` may be any open handle of the store: the probe's own read-only open,
/// or a writer or secondary handle a runtime opened after admitting the
/// store, which rechecks the records it is about to use through the handle
/// it uses them with. The records are read in place through pinned buffers,
/// one at a time, without filling the block cache.
pub(crate) fn classify_schema_records(
    db: &DB,
    layout: &RocksDbSchemaLayout,
) -> Result<Option<StoreObservation>, RocksDbSchemaProbeError> {
    // Each record is inspected in place and released before the next read,
    // so the probe never holds more than one pinned value.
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
    let (contents, rebuild) = match header {
        Some(StoreContents::Header(header)) => {
            let rebuild = header_readiness(db, header, layout)?;
            (StoreContents::Header(header), rebuild)
        }
        // A header that cannot be admitted is refused, as foreign when it
        // names another lineage or network, before readiness could matter.
        Some(contents) => (contents, RebuildState::Absent),
        None => {
            // Only presence matters: no header can explain the record.
            let readiness = read_pinned(
                db,
                STORE_READINESS_KEY,
                "schema probe readiness read",
                |_| RebuildState::Unreadable,
            )?;
            if journal.is_none() && readiness.is_none() {
                return Ok(None);
            }
            (
                StoreContents::InvalidHeader {
                    defect: HeaderDefect::MissingHeader,
                },
                readiness.unwrap_or(RebuildState::Absent),
            )
        }
    };
    Ok(Some(
        StoreObservation::new(contents)
            .with_journal(journal.unwrap_or(JournalState::Absent))
            .with_rebuild(rebuild),
    ))
}

/// Projects the readiness record beside a decoded `header` into the rebuild
/// state.
///
/// A header of `layout`'s own derived identity has its record decoded, and a
/// missing record is unreadable. A canonical header has no readiness, so any
/// record beside it is unreadable, READY included, which [`decode_readiness`]
/// would report as absent. A header of another derived identity is refused
/// for its lineage first, so its record is not read.
fn header_readiness(
    db: &DB,
    header: StoreHeader,
    layout: &RocksDbSchemaLayout,
) -> Result<RebuildState, RocksDbSchemaProbeError> {
    let own_derived = header.identity() == layout.identity && layout.identity.is_derived();
    if header.identity().is_derived() && !own_derived {
        return Ok(RebuildState::Absent);
    }
    let readiness = read_pinned(
        db,
        STORE_READINESS_KEY,
        "schema probe readiness read",
        |encoded| {
            if own_derived {
                decode_readiness(encoded)
            } else {
                RebuildState::Unreadable
            }
        },
    )?;
    Ok(match readiness {
        Some(rebuild) => rebuild,
        None if own_derived => RebuildState::Unreadable,
        None => RebuildState::Absent,
    })
}

/// Asks `layout` to recognize a store with no header, journal, or readiness
/// record.
///
/// A layout that requires and reads no family besides `default` gets
/// `default_only` without a listing. Otherwise the store's families get one
/// explicit listing: a store that lacks a family every 0.x store of the layout
/// holds, or lists more families than any Zinder layout, is not recognized,
/// and the open of the families recognition reads reuses that listing. The
/// listing and that open must find `pinned`'s manifest unchanged, and that
/// open must still find no header, journal, or readiness record, so the
/// recognition reads the store the first open classified.
fn recognize_pre_baseline(
    pinned: &PinnedManifest<'_>,
    default_only: BoundedRocksDbOpen,
    layout: &RocksDbSchemaLayout,
) -> Result<bool, RocksDbSchemaProbeError> {
    if layout.pre_baseline_families.is_empty() && layout.pre_baseline_reads.is_empty() {
        let probe = RocksDbSchemaProbe {
            open: default_only,
            column_families: None,
        };
        return (layout.recognize_pre_baseline)(&probe);
    }
    // `location_contents` already guarded this location for the open, which
    // covers the listing too.
    let column_families = match pinned.confirm(list_column_families(pinned.path)) {
        Ok(families) => families,
        Err(RocksDbSchemaProbeError::BoundExceeded { .. }) => return Ok(false),
        Err(error) => return Err(error),
    };
    if !layout
        .pre_baseline_families
        .iter()
        .all(|family| column_families.iter().any(|found| found == family))
    {
        return Ok(false);
    }
    let probe = if layout.pre_baseline_reads.is_empty() {
        RocksDbSchemaProbe {
            open: default_only,
            column_families: Some(column_families),
        }
    } else {
        drop(default_only);
        let probe =
            RocksDbSchemaProbe::open_listed(pinned, layout.pre_baseline_reads, column_families)?;
        // A writer may append records to its log without touching the
        // manifest, so this open, which replays the log again, must still
        // see the store the first open classified.
        for key in [STORE_HEADER_KEY, MIGRATION_JOURNAL_KEY, STORE_READINESS_KEY] {
            if read_pinned(&probe.open.db, key, "schema probe recheck read", |_| ())?.is_some() {
                return Err(pinned.changed());
            }
        }
        probe
    };
    (layout.recognize_pre_baseline)(&probe)
}

/// Lists the column families of the `RocksDB` store at `path`, sorted,
/// without opening it.
///
/// Before `RocksDB` lists anything, `CURRENT` is read without blocking, and
/// it and the manifest it names must be regular files, following links, as
/// [`observe_rocksdb_schema`] requires; the listing reads both with blocking
/// opens. A `CURRENT` that is not a regular file is refused even in a
/// directory that holds no other `RocksDB` file. Listing replays no
/// write-ahead log, so logs are not checked. A missing path or a directory
/// with no `CURRENT` goes to the listing, which fails without creating
/// anything. A path that is not a directory fails the lookup of its
/// `CURRENT`, such as with [`io::ErrorKind::NotADirectory`], before the
/// listing. Outside Unix the non-blocking open is unavailable, so a
/// `CURRENT` that resolves to any existing entry, a regular file or a
/// directory alike, is refused with [`io::ErrorKind::Unsupported`] before
/// the listing; a link whose target is missing still reports its retryable
/// not-found error first.
///
/// `RocksDB` reads every name from the manifest before this checks them, so
/// the bounds limit what the caller handles, not what `RocksDB` reads or
/// allocates.
///
/// # Callers
///
/// A listing never opens the store and replays no write-ahead log, but its
/// memory follows the manifest's size, so [`observe_rocksdb_schema`]'s
/// caller rules apply: list only a trusted store the process is configured
/// to open, as part of opening it, or inside a process whose resource limits
/// cover the listing. The workspace `clippy.toml` disallows every direct
/// call, so a caller states in an `expect` reason which condition it meets.
///
/// # Errors
///
/// Returns [`RocksDbSchemaProbeError::PathUnavailable`] when the location
/// cannot be read or fails a guard, including the permanent
/// [`io::ErrorKind::Unsupported`] refusal outside Unix,
/// [`RocksDbSchemaProbeError::RocksDb`] when the families cannot be listed, and
/// [`RocksDbSchemaProbeError::BoundExceeded`] when the store lists more than
/// [`MAXIMUM_PROBED_COLUMN_FAMILIES`] families or a name longer than
/// [`MAXIMUM_PROBED_COLUMN_FAMILY_NAME_BYTES`].
pub fn rocksdb_column_families(path: &Path) -> Result<Vec<String>, RocksDbSchemaProbeError> {
    guard_engine_access(path, EngineAccess::List)?;
    list_column_families(path)
}

/// Opens the store at `path` read-only through the bounded admission probe
/// with exactly `column_families`, the inventory an admission verified at
/// the same location.
///
/// The location passes the guards [`RocksDbSchemaProbe::open`] applies first:
/// `CURRENT` is read without blocking, and it, the manifest it names, and
/// every file the open reads by name must be regular files. The open must
/// find the `CURRENT` and manifest those guards read, or it is
/// [`RocksDbSchemaProbeError::ChangedDuringOpen`]. Unlike a schema
/// inspection, the open uses `resources`, the caller's own budget and
/// recovery mode, because the caller goes on to read the store's own records
/// through it.
///
/// Those resources are not a schema inspection's, so the bounded open still
/// makes its own family listing before it opens, as every read-only probe
/// outside a schema inspection does. That listing runs after the guards
/// and inside the pinned-manifest check, so it reads the `CURRENT` and
/// manifest the guards read or the open is refused as changed, and it
/// decides nothing: the open uses `column_families`, not that listing.
/// Neither the listing nor the open's own manifest read is bounded by
/// [`MAXIMUM_PROBED_COLUMN_FAMILIES`]; their memory follows the manifest's
/// size, which the admission's own bounded listing already checked.
///
/// # Callers
///
/// The open replays the logged writes of every family it opens, so
/// [`observe_rocksdb_schema`]'s caller rules apply: open only the trusted
/// store the process is configured to open, as part of opening it, at the
/// location the verified inventory came from. The workspace `clippy.toml`
/// disallows every direct call.
///
/// # Errors
///
/// Returns [`RocksDbSchemaProbeError::PathUnavailable`] when the location
/// cannot be read or fails a guard, [`RocksDbSchemaProbeError::RocksDb`] when
/// `RocksDB` cannot open the store, and
/// [`RocksDbSchemaProbeError::ChangedDuringOpen`] when `CURRENT` or the
/// manifest changed while it was opened.
pub(crate) fn open_inventoried_rocksdb_store(
    path: &Path,
    column_families: &[String],
    resources: impl Into<RocksDbOpenResources>,
) -> Result<BoundedRocksDbOpen, RocksDbSchemaProbeError> {
    let pinned = PinnedManifest {
        path,
        before: guard_engine_access(path, EngineAccess::Open)?,
    };
    pinned.confirm(
        open_bounded_rocksdb_read_only_probe(path, column_families, resources)
            .map_err(|source| rocksdb_error("admitted inventory read-only open", source)),
    )
}

/// Lists and bounds the column families of a location whose guards already
/// passed for at least a listing.
fn list_column_families(path: &Path) -> Result<Vec<String>, RocksDbSchemaProbeError> {
    let mut families = list_rocksdb_column_families(path)
        .map_err(|source| rocksdb_error("schema probe family discovery", source))?;
    if families.len() > MAXIMUM_PROBED_COLUMN_FAMILIES {
        return Err(RocksDbSchemaProbeError::BoundExceeded {
            bound: "column family count",
        });
    }
    if families
        .iter()
        .any(|family| family.len() > MAXIMUM_PROBED_COLUMN_FAMILY_NAME_BYTES)
    {
        return Err(RocksDbSchemaProbeError::BoundExceeded {
            bound: "column family name length",
        });
    }
    families.sort_unstable();
    Ok(families)
}

/// What `RocksDB` is about to do with a location, which decides what the
/// guards check first.
#[derive(Clone, Copy, PartialEq, Eq)]
enum EngineAccess {
    /// List the column families, which reads `CURRENT` and the manifest.
    List,
    /// Open the store, which also replays every live write-ahead log.
    Open,
}

enum Location {
    Empty,
    /// Not a `RocksDB` store.
    Unrecognized,
    /// A `RocksDB` directory, with the manifest identity read before the
    /// engine touches it, or `None` when the directory had no `CURRENT`.
    RocksDb(Option<ManifestIdentity>),
}

/// What a directory holds under the name `CURRENT`.
enum CurrentFile {
    /// Nothing, not even a symbolic link.
    Absent,
    /// Something that is not a regular file, such as a FIFO or a device,
    /// which `RocksDB` would open and could block on.
    Special,
    /// A regular file, with the identity of the manifest it names.
    Regular(ManifestIdentity),
}

impl CurrentFile {
    /// Classifies the `CURRENT` of the directory at `path` without opening
    /// anything but a regular `CURRENT`.
    ///
    /// A regular `CURRENT` must name a manifest that is a regular file and,
    /// for [`EngineAccess::Open`], every file the open would read by name
    /// must be a regular file. A `CURRENT` link whose target is missing is a
    /// not-found error naming `CURRENT`.
    fn read(path: &Path, access: EngineAccess) -> Result<Self, RocksDbSchemaProbeError> {
        let current_path = path.join("CURRENT");
        match existing_metadata(&current_path).map_err(unavailable(&current_path))? {
            None => Ok(Self::Absent),
            Some(metadata) if metadata.is_file() => {
                let manifest = ManifestIdentity::read(path)?;
                if access == EngineAccess::Open {
                    check_engine_read_files(path)?;
                }
                Ok(Self::Regular(manifest))
            }
            Some(_) => Ok(Self::Special),
        }
    }
}

/// The permanent refusal of a `CURRENT` that is not a regular file.
fn special_current(path: &Path) -> RocksDbSchemaProbeError {
    invalid_data(
        &path.join("CURRENT"),
        "CURRENT of a RocksDB directory is not a regular file",
    )
}

/// Classifies the filesystem location without opening `RocksDB`.
///
/// A directory with a regular `CURRENT` file is a `RocksDB` store, once
/// [`CurrentFile::read`] passes it for `access`; it carries the manifest
/// identity later listings and opens are checked against. One whose
/// `CURRENT` is missing but that still holds numbered `RocksDB` files is an
/// incomplete store, never an unrecognized one, so it goes to the read-only
/// open, which reports the missing `CURRENT` as a read error. One whose
/// `CURRENT` is not a regular file beside numbered files is refused before
/// the open.
fn location_contents(
    path: &Path,
    access: EngineAccess,
) -> Result<Location, RocksDbSchemaProbeError> {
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
    match CurrentFile::read(path, access)? {
        CurrentFile::Regular(manifest) => Ok(Location::RocksDb(Some(manifest))),
        CurrentFile::Absent | CurrentFile::Special if !holds_numbered_rocksdb_file(path)? => {
            Ok(Location::Unrecognized)
        }
        CurrentFile::Absent => Ok(Location::RocksDb(None)),
        CurrentFile::Special => Err(special_current(path)),
    }
}

/// Applies the location guards before `RocksDB` lists or opens a location a
/// public entry point names directly, outside an observation.
///
/// The path itself and its `CURRENT` decide, through [`CurrentFile::read`].
/// Unlike an observation, this guard never scans the directory for numbered
/// `RocksDB` files when `CURRENT` is missing or not a regular file, so a
/// numbered file there, even a link whose target is missing, cannot change
/// the outcome. A regular `CURRENT` must still name a manifest that is a
/// regular file, and for [`EngineAccess::Open`] the directory is also
/// scanned for `IDENTITY` and the numbered files the engine reads, through
/// [`check_engine_read_files`]. A missing path and a directory with no
/// `CURRENT` go to the engine, which reports them as its own error without
/// creating anything. A path that exists but is not a directory fails the
/// lookup of its `CURRENT` with the error the OS reports for it, such as
/// [`io::ErrorKind::NotADirectory`], before anything is listed. A `CURRENT`
/// that exists but is not a regular file is refused, because the engine
/// would open it with a blocking read. A link whose target is missing, at
/// the path, in a parent, or at `CURRENT`, is a not-found error.
///
/// Outside Unix the non-blocking open is unavailable, so a `CURRENT` that
/// resolves to any existing entry, a directory included, meets the same
/// [`io::ErrorKind::Unsupported`] refusal of that open, after a link whose
/// target is missing has reported its not-found error.
///
/// Returns the manifest identity of a `RocksDB` directory with a `CURRENT`,
/// and `None` for any other location the engine gets to report on.
fn guard_engine_access(
    path: &Path,
    access: EngineAccess,
) -> Result<Option<ManifestIdentity>, RocksDbSchemaProbeError> {
    if existing_metadata(path)
        .map_err(unavailable(path))?
        .is_none()
    {
        return Ok(None);
    }
    match CurrentFile::read(path, access)? {
        CurrentFile::Absent => Ok(None),
        CurrentFile::Special => Err(refuse_special_current(path)),
        CurrentFile::Regular(manifest) => Ok(Some(manifest)),
    }
}

/// The refusal of a `CURRENT` that exists but is not a regular file before a
/// direct listing or open.
///
/// Outside Unix this is the refusal of the non-blocking open
/// [`read_current`] needs, the error a regular `CURRENT` meets there, so
/// every `CURRENT` that resolves to an entry fails the same way. On Unix it
/// is [`special_current`], without opening the entry.
fn refuse_special_current(path: &Path) -> RocksDbSchemaProbeError {
    #[cfg(not(unix))]
    {
        let current_path = path.join("CURRENT");
        if let Err(source) = open_without_blocking(&current_path) {
            return unavailable(&current_path)(source);
        }
    }
    special_current(path)
}

fn unavailable(path: &Path) -> impl FnOnce(io::Error) -> RocksDbSchemaProbeError {
    let path = path.to_path_buf();
    move |source| RocksDbSchemaProbeError::PathUnavailable { path, source }
}

fn invalid_data(path: &Path, reason: &'static str) -> RocksDbSchemaProbeError {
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
pub(crate) struct ManifestIdentity {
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
    /// checked by type, never opened. On Unix, a manifest that is missing,
    /// or a link to one, fails with [`io::ErrorKind::NotFound`], which a
    /// caller retries: a live writer deletes its previous manifest once
    /// `CURRENT` names the next one. Every other defect is permanent. On a
    /// target without Unix file identity, the read of `CURRENT` already
    /// fails with the permanent [`io::ErrorKind::Unsupported`], so a missing
    /// manifest is never reached there.
    pub(crate) fn read(path: &Path) -> Result<Self, RocksDbSchemaProbeError> {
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

/// A store directory and the manifest identity its guards read before the
/// engine first touched it, which every later listing and open of the same
/// observation or public entry point must still find.
///
/// The pinned engine reads the manifest before it lists the write-ahead logs
/// to replay. A writer that flushes between the two appends the flush to the
/// manifest and may then delete a log that the manifest the open read still
/// needs, so the open would miss that log's records without reporting it.
/// The engine deletes a log only after a manifest append or a new manifest
/// covers it, so a `CURRENT` and manifest that read the same before and after
/// an open, by contents, device, inode, and length, prove that no log the
/// open needed was deleted while it ran. Comparing every engine call with the
/// identity read before the first one also keeps two opens, or a listing and
/// an open, from joining two manifest states.
pub(crate) struct PinnedManifest<'path> {
    /// The store directory.
    pub(crate) path: &'path Path,
    /// The identity read before the first engine call, or `None` for a
    /// location that had no `CURRENT` then.
    pub(crate) before: Option<ManifestIdentity>,
}

impl PinnedManifest<'_> {
    /// Opens `default` and `families` for inspection, provided the manifest
    /// is unchanged once the open returns.
    ///
    /// The check spans both attempts of a direct-I/O open that falls back to
    /// buffered reads.
    fn open(&self, families: &[&str]) -> Result<BoundedRocksDbOpen, RocksDbSchemaProbeError> {
        self.confirm(open_schema_inspection(self.path, families))
    }

    /// Passes on the `outcome` of an engine call made after the identity was
    /// read, provided `CURRENT` and its manifest still match it.
    ///
    /// Any change, or a `before` of `None` for a call that succeeded, is
    /// [`RocksDbSchemaProbeError::ChangedDuringOpen`], which a caller retries,
    /// even when the call happened to read a consistent state. A failed call
    /// on a store whose manifest changed meanwhile, such as an open that
    /// found a table a compaction deleted and reported corruption, is that
    /// error too, instead of the engine's report. A recheck that fails
    /// permanently, such as a `CURRENT` that no longer names a manifest,
    /// returns that error after a failed call as after a successful one, even
    /// when the engine's error is retryable. A failed call with no identity
    /// before it keeps its own error.
    fn confirm<T>(
        &self,
        outcome: Result<T, RocksDbSchemaProbeError>,
    ) -> Result<T, RocksDbSchemaProbeError> {
        match outcome {
            Ok(_) if self.manifest_changed()? => Err(self.changed()),
            Ok(found) => Ok(found),
            Err(_) if self.before.is_some() && self.manifest_changed()? => Err(self.changed()),
            Err(error) => Err(error),
        }
    }

    /// Reports whether `CURRENT` and its manifest no longer match `before`.
    ///
    /// A `before` of `None`, and a `CURRENT` or manifest that is gone now, a
    /// failure a caller retries anyway, count as a change.
    fn manifest_changed(&self) -> Result<bool, RocksDbSchemaProbeError> {
        let Some(before) = &self.before else {
            return Ok(true);
        };
        match ManifestIdentity::read(self.path) {
            Ok(after) => Ok(after != *before),
            Err(error) if error.is_transient_read_failure() => Ok(true),
            Err(error) => Err(error),
        }
    }

    fn changed(&self) -> RocksDbSchemaProbeError {
        RocksDbSchemaProbeError::ChangedDuringOpen {
            path: self.path.to_path_buf(),
        }
    }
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
/// [`RocksDbSchemaProbeError::ChangedDuringOpen`], which a caller retries. A
/// file replaced by a special file after this scan is not detected.
fn check_engine_read_files(path: &Path) -> Result<(), RocksDbSchemaProbeError> {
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
pub(crate) fn read_current(path: &Path) -> Result<Vec<u8>, RocksDbSchemaProbeError> {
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
fn holds_numbered_rocksdb_file(path: &Path) -> Result<bool, RocksDbSchemaProbeError> {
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
) -> Result<Option<T>, RocksDbSchemaProbeError> {
    let pinned = db
        .get_pinned_opt(key, &uncached_read_options())
        .map_err(|source| rocksdb_error(operation, source))?;
    Ok(pinned.map(|encoded| inspect(&encoded)))
}

/// Classifies a header record within [`STORE_HEADER_MAXIMUM_LENGTH`] with
/// [`StoreContents::from_encoded_header`].
///
/// A longer record cannot hold an intact frame, so it is
/// [`StoreContents::InvalidHeader`] before decoding, with the defect
/// [`StoreHeader::decode`] reports for it: [`HeaderDefect::MissingMagic`]
/// first, then [`HeaderDefect::Length`].
pub(crate) fn classify_header(encoded: &[u8]) -> StoreContents {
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

/// Opens `default` and `families` of the store at `path` for inspection.
///
/// The bounded read-only probe opens with
/// [`RocksDbOpenResources::for_schema_inspection`]: a damaged write-ahead log
/// record fails the open, and the open lists no column family. Every caller
/// first runs [`CurrentFile::read`] for [`EngineAccess::Open`], through
/// [`location_contents`] or [`guard_engine_access`], so the location is a
/// `RocksDB` directory whose `CURRENT`, manifest, and every file the engine
/// reads by name are regular files, and opens through
/// [`PinnedManifest::open`].
fn open_schema_inspection(
    path: &Path,
    families: &[&str],
) -> Result<BoundedRocksDbOpen, RocksDbSchemaProbeError> {
    open_bounded_rocksdb_read_only_probe(
        path,
        families,
        RocksDbOpenResources::for_schema_inspection(
            RocksDbResourceBudget::read_only_probe_defaults(),
        ),
    )
    .map_err(|source| rocksdb_error("schema probe read-only open", source))
}

/// Read options for every probe read: a block the read loads is released
/// with it instead of filling the block cache.
fn uncached_read_options() -> ReadOptions {
    let mut read_options = ReadOptions::default();
    read_options.fill_cache(false);
    read_options
}

const fn rocksdb_error(
    operation: &'static str,
    source: rust_rocksdb::Error,
) -> RocksDbSchemaProbeError {
    RocksDbSchemaProbeError::RocksDb { operation, source }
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
pub(crate) fn encode_journal(journal: MigrationJournal) -> Vec<u8> {
    let mut encoded = Vec::with_capacity(MIGRATION_JOURNAL_MAXIMUM_LENGTH);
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
pub(crate) fn decode_journal(encoded: &[u8]) -> JournalState {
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

// The guards observe a `RocksDB` directory only where Unix file identity
// exists, so the behavior suites run there, and the refusal elsewhere.
#[cfg(all(test, unix))]
#[path = "rocksdb_schema_probe_bound_tests.rs"]
#[expect(
    clippy::disallowed_methods,
    reason = "probe bound tests call the raw probe and the family listing on throwaway stores they create"
)]
mod bound_tests;
#[cfg(all(test, unix))]
#[path = "rocksdb_schema_probe_manifest_tests.rs"]
#[expect(
    clippy::disallowed_methods,
    reason = "probe behavior tests call the raw probe on throwaway stores they create"
)]
mod manifest_tests;
#[cfg(all(test, not(unix)))]
#[path = "rocksdb_schema_probe_non_unix_tests.rs"]
#[expect(
    clippy::disallowed_methods,
    reason = "probe behavior tests call the raw probe and the family listing on throwaway stores they create"
)]
mod non_unix_tests;

#[cfg(all(test, unix))]
#[expect(
    clippy::disallowed_methods,
    reason = "probe behavior tests call the raw probe and the family listing on throwaway stores they create"
)]
mod tests {
    use std::path::Path;

    use rust_rocksdb::{DB, Options};
    use tempfile::TempDir;

    use super::{
        DerivedStoreReadiness, MIGRATION_JOURNAL_KEY, ProbeRecord, RocksDbSchemaLayout,
        RocksDbSchemaProbe, RocksDbSchemaProbeError, STORE_HEADER_KEY, STORE_READINESS_KEY,
        STORE_READINESS_MAGIC, decode_journal, decode_readiness, encode_journal,
        observe_rocksdb_schema, open_inventoried_rocksdb_store, rocksdb_column_families,
    };
    use crate::schema_admission::{
        HeaderDefect, JournalState, MigrationJournal, RebuildState, SchemaVersion,
        StepCompatibility, StoreContents, StoreHeader, StoreIdentity, StoreObservation,
    };
    use crate::{RocksDbResourceBudget, kv::column_family_listings};

    type TestResult<T = ()> = Result<T, Box<dyn std::error::Error>>;

    const ROWS: &str = "rows";
    const ROW_KEY: &[u8] = b"row";
    const MARKER_KEY: &[u8] = b"marker";

    /// Recognizes a store only when the probe listed nothing, as a layout
    /// that requires and reads only `default` receives it.
    fn unlisted(probe: &RocksDbSchemaProbe) -> Result<bool, RocksDbSchemaProbeError> {
        let marker = probe.read("default", MARKER_KEY, 8, |_| ())?;
        Ok(probe.column_families().is_none()
            && probe.has_family(ROWS).is_none()
            && marker == ProbeRecord::Inspected(()))
    }

    /// Reads a family the probe did not open.
    fn reads_unopened(probe: &RocksDbSchemaProbe) -> Result<bool, RocksDbSchemaProbeError> {
        probe
            .read(ROWS, ROW_KEY, 8, |_| ())
            .map(|row| row == ProbeRecord::Inspected(()))
    }

    /// Recognizes a store whose listing holds `rows`.
    #[expect(
        clippy::unnecessary_wraps,
        reason = "a layout's recognizer has the fallible signature"
    )]
    fn listed(probe: &RocksDbSchemaProbe) -> Result<bool, RocksDbSchemaProbeError> {
        Ok(probe.has_family(ROWS) == Some(true))
    }

    /// Recognizes a store whose opened `rows` family holds its row.
    fn reads_rows(probe: &RocksDbSchemaProbe) -> Result<bool, RocksDbSchemaProbeError> {
        let row = probe.read(ROWS, ROW_KEY, 8, |_| ())?;
        Ok(listed(probe)? && row == ProbeRecord::Inspected(()))
    }

    const fn layout(
        families: &'static [&'static str],
        reads: &'static [&'static str],
        recognize: fn(&RocksDbSchemaProbe) -> Result<bool, RocksDbSchemaProbeError>,
    ) -> RocksDbSchemaLayout {
        RocksDbSchemaLayout {
            identity: StoreIdentity::Wallet,
            pre_baseline_families: families,
            pre_baseline_reads: reads,
            recognize_pre_baseline: recognize,
        }
    }

    /// Creates a closed store at `path` with `families`, a row in `rows` when
    /// it exists, and `records` in `default`.
    fn seed(path: &Path, families: &[&str], records: &[(&[u8], Vec<u8>)]) -> TestResult {
        let mut options = Options::default();
        options.create_if_missing(true);
        options.create_missing_column_families(true);
        let db = DB::open_cf(&options, path, families)?;
        if let Some(rows) = db.cf_handle(ROWS) {
            db.put_cf(&rows, ROW_KEY, b"1")?;
        }
        for (key, record) in records {
            db.put(key, record)?;
        }
        db.flush()?;
        Ok(())
    }

    /// Observes `path` with `layout` and returns the observation with how
    /// many explicit `RocksDB` family listings it made, the bounded open's
    /// included. The open's own manifest reads are not counted.
    fn observe_counting(
        path: &Path,
        layout: &RocksDbSchemaLayout,
    ) -> Result<(StoreObservation, u64), RocksDbSchemaProbeError> {
        let before = column_family_listings();
        let observation = observe_rocksdb_schema(path, layout)?;
        Ok((observation, column_family_listings() - before))
    }

    fn marker() -> (&'static [u8], Vec<u8>) {
        (MARKER_KEY, b"0.x".to_vec())
    }

    #[test]
    fn a_layout_that_reads_only_default_never_lists_families() -> TestResult {
        let temporary = TempDir::new()?;
        let path = temporary.path().join("store");
        seed(&path, &[ROWS], &[marker()])?;
        assert_eq!(
            observe_counting(&path, &layout(&[], &[], unlisted))?,
            (StoreObservation::new(StoreContents::PreBaseline), 0)
        );
        // Without a listing, a family the probe did not open is never absent.
        match observe_counting(&path, &layout(&[], &[], reads_unopened)) {
            Err(RocksDbSchemaProbeError::FamilyNotOpened { family }) => assert_eq!(family, ROWS),
            other => return Err(format!("expected FamilyNotOpened, found {other:?}").into()),
        }
        Ok(())
    }

    #[test]
    fn a_layout_that_needs_families_lists_them_once() -> TestResult {
        let temporary = TempDir::new()?;
        let with_rows = temporary.path().join("with-rows");
        seed(&with_rows, &[ROWS], &[marker()])?;
        let without_rows = temporary.path().join("without-rows");
        seed(&without_rows, &[], &[marker()])?;
        let required = layout(&[ROWS], &[], listed);
        let read = layout(&[ROWS], &[ROWS], reads_rows);
        for (path, layout, contents) in [
            (&with_rows, &required, StoreContents::PreBaseline),
            (&with_rows, &read, StoreContents::PreBaseline),
            (&without_rows, &required, StoreContents::Unrecognized),
            (&without_rows, &read, StoreContents::Unrecognized),
        ] {
            assert_eq!(
                observe_counting(path, layout)?,
                (StoreObservation::new(contents), 1),
                "{}",
                path.display()
            );
        }
        // The public open lists the families for its own caller.
        let before = column_family_listings();
        let probe = RocksDbSchemaProbe::open(&with_rows, &[ROWS])?;
        assert_eq!(column_family_listings() - before, 1);
        // The listing behind a wallet or view admitted inventory is one too.
        let before = column_family_listings();
        assert_eq!(rocksdb_column_families(&with_rows)?, ["default", ROWS]);
        assert_eq!(column_family_listings() - before, 1);
        assert_eq!(probe.has_family(ROWS), Some(true));
        assert_eq!(probe.has_family("missing"), Some(false));
        assert_eq!(
            probe.read("missing", ROW_KEY, 8, |_| ())?,
            ProbeRecord::Absent
        );
        Ok(())
    }

    #[test]
    fn an_inventoried_open_lists_once_inside_its_guards_and_opens_the_inventory() -> TestResult {
        let temporary = TempDir::new()?;
        let path = temporary.path().join("store");
        seed(&path, &[ROWS], &[marker()])?;
        let inventory = vec!["default".to_owned()];
        // The caller's resources are not a schema inspection's, so the
        // bounded open lists the store once before it opens. The listing,
        // which also holds `rows`, decides nothing: only the inventory opens.
        let before = column_family_listings();
        let opened = open_inventoried_rocksdb_store(
            &path,
            &inventory,
            RocksDbResourceBudget::for_local_tests(),
        )?;
        assert_eq!(column_family_listings() - before, 1);
        assert_eq!(opened.db.cf_names(), inventory);
        Ok(())
    }

    #[test]
    fn readiness_without_a_header_stops_before_any_listing_or_recognition() -> TestResult {
        let temporary = TempDir::new()?;
        let header = StoreHeader::new(
            StoreIdentity::Wallet,
            zinder_core::Network::ZcashRegtest,
            SchemaVersion::BASELINE,
            SchemaVersion::BASELINE,
        )
        .ok_or("invalid header")?;
        let read = layout(&[ROWS], &[ROWS], reads_rows);
        for (case, record) in [
            DerivedStoreReadiness::Building.encode().to_vec(),
            DerivedStoreReadiness::Ready.encode().to_vec(),
            b"corrupt".to_vec(),
            Vec::new(),
        ]
        .into_iter()
        .enumerate()
        {
            let path = temporary.path().join(format!("headless-{case}"));
            seed(&path, &[ROWS], &[marker(), (STORE_READINESS_KEY, record)])?;
            assert_eq!(
                observe_counting(&path, &read)?,
                (
                    StoreObservation::new(StoreContents::InvalidHeader {
                        defect: HeaderDefect::MissingHeader,
                    })
                    .with_rebuild(RebuildState::Unreadable),
                    0
                ),
                "case {case}"
            );
        }
        // A header classifies the store without a listing either.
        let path = temporary.path().join("header");
        seed(
            &path,
            &[ROWS],
            &[
                (STORE_HEADER_KEY, header.encode()),
                (
                    STORE_READINESS_KEY,
                    DerivedStoreReadiness::Ready.encode().to_vec(),
                ),
            ],
        )?;
        assert_eq!(
            observe_counting(&path, &read)?,
            (StoreObservation::new(StoreContents::Header(header)), 0)
        );
        Ok(())
    }

    /// A recorded `RocksDB` journal is always observed as blocking.
    ///
    /// The record has no compatibility field, so every journal a store
    /// holds, written before or after the class existed, is observed as
    /// [`StepCompatibility::Blocking`]. A runner that declares an online
    /// step cannot record it in this format, and a binary declaring one
    /// refuses the observed journal as a mismatch.
    #[test]
    fn recorded_journals_carry_no_class_and_stay_blocking() -> TestResult {
        let baseline = SchemaVersion::BASELINE;
        let next = SchemaVersion::new(2).ok_or("schema zero")?;
        let blocking =
            MigrationJournal::new(baseline, next, baseline, [7; 32]).ok_or("invalid journal")?;
        let online = blocking.with_compatibility(StepCompatibility::Online);
        assert_eq!(blocking.compatibility(), StepCompatibility::Blocking);
        assert_eq!(encode_journal(online), encode_journal(blocking));
        assert_eq!(
            decode_journal(&encode_journal(online)),
            JournalState::Recorded(blocking)
        );

        let temporary = TempDir::new()?;
        let path = temporary.path().join("journaled");
        let header = StoreHeader::new(
            StoreIdentity::Wallet,
            zinder_core::Network::ZcashRegtest,
            baseline,
            baseline,
        )
        .ok_or("invalid header")?;
        seed(
            &path,
            &[],
            &[
                (STORE_HEADER_KEY, header.encode()),
                (MIGRATION_JOURNAL_KEY, encode_journal(online)),
                (
                    STORE_READINESS_KEY,
                    DerivedStoreReadiness::Ready.encode().to_vec(),
                ),
            ],
        )?;
        let observation = observe_rocksdb_schema(&path, &layout(&[], &[], unlisted))?;
        assert_eq!(
            observation,
            StoreObservation::new(StoreContents::Header(header))
                .with_journal(JournalState::Recorded(blocking))
        );
        Ok(())
    }

    #[test]
    fn readiness_reads_only_its_exact_forms() {
        assert_eq!(
            decode_readiness(&DerivedStoreReadiness::Building.encode()),
            RebuildState::Unfinished
        );
        assert_eq!(
            decode_readiness(&DerivedStoreReadiness::Ready.encode()),
            RebuildState::Absent
        );
        let mut trailing = DerivedStoreReadiness::Ready.encode().to_vec();
        trailing.push(0);
        let mut foreign_magic = DerivedStoreReadiness::Ready.encode();
        foreign_magic[0] ^= 1;
        for unreadable in [
            Vec::new(),
            STORE_READINESS_MAGIC.to_vec(),
            [STORE_READINESS_MAGIC.as_slice(), &[0]].concat(),
            [STORE_READINESS_MAGIC.as_slice(), &[3]].concat(),
            trailing,
            foreign_magic.to_vec(),
            b"wallet".to_vec(),
        ] {
            assert_eq!(
                decode_readiness(&unreadable),
                RebuildState::Unreadable,
                "{unreadable:?}"
            );
        }
    }
}
