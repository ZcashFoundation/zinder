//! Schema admission inspection for the canonical `RocksDB` store.

use std::path::Path;

use super::{CanonicalStoreError, RocksDbCanonicalStore};
use crate::{
    schema_admission::{SchemaSupport, StoreEngine, StoreIdentity, StoreObservation},
    store_header_file::{self, StoreLocationError},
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
    /// [`Empty`](crate::schema_admission::StoreContents::Empty), and anything else is
    /// [`Unrecognized`](crate::schema_admission::StoreContents::Unrecognized).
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
        store_header_file::observe(path.as_ref()).map_err(|StoreLocationError { path, source }| {
            CanonicalStoreError::PathUnavailable { path, source }
        })
    }
}

impl CanonicalStoreError {
    /// Reports whether a bounded retry can clear this failure to read a store
    /// location, such as an unmounted volume behind a symbolic link.
    #[must_use]
    pub fn is_transient_read_failure(&self) -> bool {
        matches!(
            self,
            Self::PathUnavailable { source, .. } if StoreLocationError::is_transient(source)
        )
    }
}

#[cfg(test)]
#[path = "schema_probe_tests.rs"]
mod tests;
