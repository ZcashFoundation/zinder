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
    /// store still being rebuilt is reported as unfinished. A store
    /// without a header file is
    /// [`Unrecognized`](zinder_store::schema_admission::StoreContents::Unrecognized).
    ///
    /// # Errors
    ///
    /// Returns [`StoreLocationError`] when the location cannot be read.
    pub fn observe_schema(path: impl AsRef<Path>) -> Result<StoreObservation, StoreLocationError> {
        store_header_file::observe(path.as_ref())
    }
}

#[cfg(test)]
mod tests {
    use std::{error::Error, path::Path};

    use zinder_core::{BlockHeight, BlockId, Network};
    use zinder_store::{
        RocksDbResourceBudget,
        header_admission::HeaderAdmissionError,
        schema_admission::{
            AdmissionContext, AdmissionRole, Disposition, ReasonCode, RebuildState, SchemaVersion,
            StoreContents, StoreHeader, StoreIdentity, StoreObservation,
        },
        store_header_file::{Rebuild, STORE_HEADER_FILE_NAME, replace},
    };

    use zinder_wallet_projection::WalletProjectionBuildPlan;

    use super::RocksDbWalletStore;
    use crate::{RocksDbWalletBuildStore, RocksDbWalletError, RocksDbWalletSecondary};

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

    fn create_build(path: &Path) -> Result<RocksDbWalletBuildStore, RocksDbWalletError> {
        let genesis = BlockId::new(BlockHeight::new(0), Network::ZcashRegtest.genesis_hash());
        RocksDbWalletBuildStore::create_fresh(
            path,
            Network::ZcashRegtest,
            WalletProjectionBuildPlan::new(genesis),
            1,
            RocksDbResourceBudget::for_local_tests(),
        )
    }

    fn open_build(path: &Path) -> Result<RocksDbWalletBuildStore, RocksDbWalletError> {
        RocksDbWalletBuildStore::open(
            path,
            Network::ZcashRegtest,
            RocksDbResourceBudget::for_local_tests(),
        )
    }

    #[test]
    fn a_fresh_build_records_an_unfinished_header() -> Result<(), Box<dyn Error>> {
        let directory = tempfile::tempdir()?;
        let path = &directory.path().join("wallet");
        drop(create_build(path)?);
        assert_eq!(
            RocksDbWalletStore::observe_schema(path)?,
            StoreObservation::new(StoreContents::Header(header(StoreIdentity::Wallet)?))
                .with_rebuild(RebuildState::Unfinished)
        );
        assert!(!RocksDbWalletSecondary::primary_is_ready(
            path,
            Network::ZcashRegtest
        )?);
        Ok(())
    }

    /// Without its header, a wallet is refused by every entry point, and
    /// nothing removes it.
    #[test]
    fn a_wallet_without_its_header_is_refused_and_kept() -> Result<(), Box<dyn Error>> {
        let directory = tempfile::tempdir()?;
        let path = &directory.path().join("wallet");
        let build = create_build(path)?;
        std::fs::remove_file(path.join(STORE_HEADER_FILE_NAME))?;
        let entries = || std::fs::read_dir(path).map(Iterator::count);
        let before = entries()?;

        let network = Network::ZcashRegtest;
        let refusals = [
            RocksDbWalletSecondary::primary_is_ready(path, network).map(drop),
            RocksDbWalletStore::open_ready_for_following(
                path,
                network,
                RocksDbResourceBudget::for_local_tests(),
            )
            .map(drop),
            RocksDbWalletSecondary::open_ready(
                path,
                directory.path().join("secondary"),
                network,
                RocksDbResourceBudget::for_local_tests(),
            )
            .map(drop),
            open_build(path).map(drop),
            build.discard_unpublished(),
        ];
        for refusal in refusals {
            assert!(
                matches!(
                    &refusal,
                    Err(RocksDbWalletError::SchemaAdmission(
                        HeaderAdmissionError::NotAdmitted { disposition, .. }
                    )) if matches!(&**disposition, Disposition::Refuse(reason)
                        if reason.code() == ReasonCode::RebuildRequired)
                ),
                "{refusal:?}"
            );
        }
        assert_eq!(entries()?, before);
        Ok(())
    }

    /// A finished wallet is never discarded as an unfinished build, whatever
    /// its control record says.
    #[test]
    fn a_finished_wallet_is_not_discarded() -> Result<(), Box<dyn Error>> {
        let directory = tempfile::tempdir()?;
        let path = &directory.path().join("wallet");
        let build = create_build(path)?;
        replace(
            path,
            header(StoreIdentity::Wallet)?,
            Rebuild::Finished,
            None,
        )?;
        assert!(open_build(path).is_err());
        assert!(build.discard_unpublished().is_err());
        assert!(path.join("CURRENT").is_file());
        Ok(())
    }

    /// A discard that stopped after it removed the database still names an
    /// unfinished build, so the next start can finish it.
    #[test]
    fn an_interrupted_discard_can_be_repeated() -> Result<(), Box<dyn Error>> {
        let directory = tempfile::tempdir()?;
        let path = &directory.path().join("wallet");
        drop(create_build(path)?);
        for entry in std::fs::read_dir(path)? {
            let entry = entry?;
            if entry.file_name() != STORE_HEADER_FILE_NAME {
                std::fs::remove_file(entry.path())?;
            }
        }
        open_build(path)?.discard_unpublished()?;
        assert!(!path.exists());
        Ok(())
    }
}
