//! Schema admission inspection for the materialized-view store.

use std::path::Path;

use zinder_store::{
    schema_admission::{SchemaSupport, StoreEngine, StoreIdentity, StoreObservation},
    store_header_file::{self, StoreLocationError},
};

use super::MaterializedViewStore;

impl MaterializedViewStore {
    /// Returns the view store schema this binary supports: the 1.x baseline, with
    /// no upgrade steps.
    #[must_use]
    pub const fn schema_support() -> SchemaSupport {
        SchemaSupport::baseline(StoreEngine::RocksDb, StoreIdentity::MaterializedViews)
    }

    /// Observes the view store at `path` for schema admission.
    ///
    /// It reads the store's header file and never opens the database, so it
    /// changes nothing, takes no lock, and can run beside a live writer. A
    /// store still being rebuilt is reported as unfinished. A 0.x store has no
    /// file that names its layout, so it is
    /// [`Unrecognized`](zinder_store::schema_admission::StoreContents::Unrecognized).
    ///
    /// # Errors
    ///
    /// Returns [`StoreLocationError`] when the location cannot be read.
    pub fn observe_schema(path: impl AsRef<Path>) -> Result<StoreObservation, StoreLocationError> {
        store_header_file::observe(path.as_ref(), |_| false)
    }
}

#[cfg(test)]
mod tests {
    use std::{error::Error, path::Path};

    use zinder_core::Network;
    use zinder_store::{
        schema_admission::{
            AdmissionContext, AdmissionRole, Disposition, ReasonCode, SchemaVersion, StoreHeader,
            StoreIdentity,
        },
        store_header_file::{Rebuild, replace},
    };

    use super::MaterializedViewStore;
    use crate::store::MaterializedViewStoreOptions;

    const ROLES: [AdmissionRole; 2] = [AdmissionRole::Writer, AdmissionRole::Reader];

    fn header(identity: StoreIdentity) -> Result<StoreHeader, Box<dyn Error>> {
        let schema = SchemaVersion::BASELINE;
        StoreHeader::new(identity, Network::ZcashRegtest, schema, schema)
            .ok_or_else(|| "invalid baseline header".into())
    }

    fn disposition(path: &Path, role: AdmissionRole) -> Result<Disposition, Box<dyn Error>> {
        Ok(AdmissionContext::new(
            MaterializedViewStore::schema_support(),
            Network::ZcashRegtest,
        )
        .assess(MaterializedViewStore::observe_schema(path)?)
        .disposition(role))
    }

    #[test]
    fn a_store_opens_only_after_its_rebuild_finishes() -> Result<(), Box<dyn Error>> {
        let directory = tempfile::tempdir()?;
        let path = directory.path();
        let own = header(StoreIdentity::MaterializedViews)?;

        replace(path, own, Rebuild::Unfinished, None)?;
        for role in ROLES {
            let found = disposition(path, role)?;
            assert!(
                !matches!(found, Disposition::Open(_)),
                "{role:?}: {found:?}"
            );
        }

        replace(path, own, Rebuild::Finished, None)?;
        for role in ROLES {
            let found = disposition(path, role)?;
            assert!(matches!(found, Disposition::Open(_)), "{role:?}: {found:?}");
        }
        Ok(())
    }

    #[test]
    fn another_store_s_header_is_refused() -> Result<(), Box<dyn Error>> {
        let directory = tempfile::tempdir()?;
        for other in [StoreIdentity::Canonical, StoreIdentity::Wallet] {
            replace(directory.path(), header(other)?, Rebuild::Finished, None)?;
            for role in ROLES {
                let found = disposition(directory.path(), role)?;
                assert!(
                    matches!(found, Disposition::Refuse(_)),
                    "{role:?}: {found:?}"
                );
            }
        }
        Ok(())
    }

    #[test]
    fn a_store_this_release_writes_needs_a_rebuild() -> Result<(), Box<dyn Error>> {
        let directory = tempfile::tempdir()?;
        let path = directory.path();
        let _writer = MaterializedViewStore::open_explorer_views(
            path,
            MaterializedViewStoreOptions::default(),
        )?;
        for role in ROLES {
            let found = disposition(path, role)?;
            assert!(
                matches!(&found, Disposition::Refuse(refusal)
                    if refusal.code() == ReasonCode::RebuildRequired),
                "{role:?}: {found:?}"
            );
        }
        Ok(())
    }
}
