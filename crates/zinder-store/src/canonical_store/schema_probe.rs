//! Schema admission inspection for the canonical `RocksDB` store.

use std::{io, path::Path};

use super::{CanonicalStoreError, RocksDbCanonicalStore};
use crate::{
    schema_admission::{
        SchemaSupport, StoreContents, StoreEngine, StoreIdentity, StoreObservation,
    },
    store_header_file::{self, StoreLocation, StoreLocationError},
};

impl RocksDbCanonicalStore {
    /// Returns the canonical `RocksDB` schema this binary supports: the 1.x
    /// baseline, with no upgrade steps.
    #[must_use]
    pub const fn schema_support() -> SchemaSupport {
        SchemaSupport::baseline(StoreEngine::RocksDb, StoreIdentity::Canonical)
    }

    /// Observes the store at `path` for schema admission.
    ///
    /// It reads the store's header file and never opens the database, so it
    /// changes nothing, takes no lock, uses a fixed amount of memory, and can
    /// run beside a live writer.
    ///
    /// Without a header file, a missing path or an empty directory, or one
    /// with only the remains of an interrupted first header, is
    /// [`StoreContents::Empty`], a directory with a 0.x construction manifest
    /// is [`StoreContents::PreBaseline`], and anything else is
    /// [`StoreContents::Unrecognized`].
    ///
    /// An observation says what the header records, not that the database
    /// beside it is intact. The open that follows still validates the store.
    ///
    /// # Errors
    ///
    /// Returns [`CanonicalStoreError::PathUnavailable`] when the location
    /// cannot be read. [`CanonicalStoreError::is_transient_read_failure`]
    /// tells the caller whether a bounded retry can help.
    pub fn observe_schema(path: impl AsRef<Path>) -> Result<StoreObservation, CanonicalStoreError> {
        let location = store_header_file::observe(path.as_ref(), is_construction_manifest)
            .map_err(|StoreLocationError { path, source }| {
                CanonicalStoreError::PathUnavailable { path, source }
            })?;
        Ok(match location {
            StoreLocation::Empty => StoreObservation::new(StoreContents::Empty),
            StoreLocation::Headerless {
                earlier_layout: true,
            } => StoreObservation::new(StoreContents::PreBaseline),
            StoreLocation::Headerless {
                earlier_layout: false,
            } => StoreObservation::new(StoreContents::Unrecognized),
            StoreLocation::Recorded { contents, journal } => {
                StoreObservation::new(contents).with_journal(journal)
            }
        })
    }
}

impl CanonicalStoreError {
    /// Reports whether a bounded retry can clear this failure to read a store
    /// location.
    ///
    /// These are an interrupted, timed-out, would-block, or busy filesystem
    /// call, and a path that is not found. A location that does not exist is
    /// an empty store, not an error, so not found means a symbolic link whose
    /// target is missing, such as an unmounted volume, or a store moved while
    /// it was read. Every other failure is permanent.
    #[must_use]
    pub fn is_transient_read_failure(&self) -> bool {
        matches!(
            self,
            Self::PathUnavailable { source, .. } if matches!(
                source.kind(),
                io::ErrorKind::NotFound
                    | io::ErrorKind::Interrupted
                    | io::ErrorKind::TimedOut
                    | io::ErrorKind::WouldBlock
                    | io::ErrorKind::ResourceBusy
            )
        )
    }
}

/// Whether `name` is the construction manifest a published canonical store has
/// kept since v0.5.0, in any of its formats.
fn is_construction_manifest(name: &str) -> bool {
    name.strip_prefix("canonical-construction-manifest.v")
        .and_then(|rest| rest.strip_suffix(".json"))
        .is_some_and(|format| !format.is_empty() && format.bytes().all(|b| b.is_ascii_digit()))
}

#[cfg(test)]
#[path = "schema_probe_tests.rs"]
mod tests;
