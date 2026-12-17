//! Schema admission inspection for the wallet `RocksDB` store.

use std::path::Path;

use zinder_store::{
    schema_admission::{SchemaSupport, StoreEngine, StoreIdentity, StoreObservation},
    store_header_file::{self, StoreLocationError},
};

use crate::RocksDbWalletStore;

impl RocksDbWalletStore {
    /// Returns the wallet store schema this binary supports: the 1.x baseline, with
    /// no upgrade steps.
    #[must_use]
    pub const fn schema_support() -> SchemaSupport {
        SchemaSupport::baseline(StoreEngine::RocksDb, StoreIdentity::Wallet)
    }

    /// Observes the wallet store at `path` for schema admission.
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

    use zinder_core::{BlockHeight, BlockId, Network};
    use zinder_store::{
        RocksDbResourceBudget,
        schema_admission::{
            AdmissionContext, AdmissionRole, Disposition, ReasonCode, SchemaVersion, StoreHeader,
            StoreIdentity,
        },
        store_header_file::{Rebuild, replace},
    };

    use zinder_wallet_projection::WalletProjectionBuildPlan;

    use super::RocksDbWalletStore;
    use crate::RocksDbWalletBuildStore;

    const ROLES: [AdmissionRole; 2] = [AdmissionRole::Writer, AdmissionRole::Reader];

    fn header(identity: StoreIdentity) -> Result<StoreHeader, Box<dyn Error>> {
        let schema = SchemaVersion::BASELINE;
        StoreHeader::new(identity, Network::ZcashRegtest, schema, schema)
            .ok_or_else(|| "invalid baseline header".into())
    }

    fn disposition(path: &Path, role: AdmissionRole) -> Result<Disposition, Box<dyn Error>> {
        Ok(
            AdmissionContext::new(RocksDbWalletStore::schema_support(), Network::ZcashRegtest)
                .assess(RocksDbWalletStore::observe_schema(path)?)
                .disposition(role),
        )
    }

    #[test]
    fn a_store_opens_only_after_its_rebuild_finishes() -> Result<(), Box<dyn Error>> {
        let directory = tempfile::tempdir()?;
        let path = directory.path();
        let own = header(StoreIdentity::Wallet)?;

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
        for other in [StoreIdentity::Canonical, StoreIdentity::MaterializedViews] {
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
        let path = &directory.path().join("wallet");
        let genesis = BlockId::new(BlockHeight::new(0), Network::ZcashRegtest.genesis_hash());
        let _builder = RocksDbWalletBuildStore::create_fresh(
            path,
            Network::ZcashRegtest,
            WalletProjectionBuildPlan::new(genesis),
            1,
            RocksDbResourceBudget::for_local_tests(),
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
