//! Process-local secondary access to an admitted wallet projection.

use std::{
    num::NonZeroU16,
    path::{Path, PathBuf},
};

use rust_rocksdb::ErrorKind;
use zinder_core::{
    BlockHeight, BlockHeightRange, Network, TransparentLockHash, TransparentOutPoint,
};
use zinder_store::{
    RocksDbInstanceMemory, RocksDbIoMode, RocksDbOpenResources, RocksDbOpenRole,
    RocksDbResourceBudget, open_bounded_rocksdb,
};
use zinder_wallet_projection::{
    WalletAddressTransactionHistoryPage, WalletAddressTransactionKey,
    WalletAddressUnspentOutputKey, WalletAddressUnspentOutputsPage, WalletCanonicalSourceIdentity,
    WalletProjectionReadyEvidence, WalletSpentOutput, WalletUnspentOutput,
};

use crate::{
    RocksDbWalletError, RocksDbWalletStore,
    store::{
        WALLET_DATA_COLUMN_FAMILIES, admit_control, ready_evidence_from_control,
        require_exact_column_families, wallet_column_family_descriptors,
    },
};

/// Result of one explicit wallet-secondary catch-up barrier.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct WalletSecondaryCatchupOutcome {
    before: WalletCanonicalSourceIdentity,
    after: WalletCanonicalSourceIdentity,
}

impl WalletSecondaryCatchupOutcome {
    /// Returns the authenticated wallet source visible before catch-up.
    #[must_use]
    pub const fn before(self) -> WalletCanonicalSourceIdentity {
        self.before
    }

    /// Returns the authenticated wallet source visible after catch-up.
    #[must_use]
    pub const fn after(self) -> WalletCanonicalSourceIdentity {
        self.after
    }

    /// Reports whether catch-up advanced the durable event sequence.
    #[must_use]
    pub const fn advanced(self) -> bool {
        self.before.source_position().event_sequence < self.after.source_position().event_sequence
    }
}

/// One admitted read-only `RocksDB` secondary for a wallet-projection primary.
///
/// The reader owns a process-local secondary metadata path and exposes only
/// typed query reads. It never opens the wallet primary as a database handle,
/// writes a row, or follows a primary while it is held by a serving pair.
/// Callers catch up only inactive candidates, validate their exact canonical
/// source separately, and publish the immutable reader behind a new pair.
pub struct RocksDbWalletSecondary {
    store: RocksDbWalletStore,
    generation: zinder_store::SecondaryGeneration,
    secondary_path: PathBuf,
    resources: RocksDbOpenResources,
    expected_network: Network,
    reopen_pending: bool,
}

impl RocksDbWalletSecondary {
    /// Checks whether the primary has published a READY control record for
    /// the expected network, without opening a secondary or taking a writer lock.
    ///
    /// Returns `false` during initial construction and [`RocksDbWalletError::Rebuilding`]
    /// when the projector has reserved a replacement for an incompatible wallet.
    /// Full reader admission still requires [`Self::open_ready`].
    pub fn primary_is_ready(
        primary_path: impl AsRef<Path>,
        expected_network: Network,
    ) -> Result<bool, RocksDbWalletError> {
        let selected = crate::store::active_wallet_path(primary_path.as_ref())?;
        selected_primary_is_ready(&selected, expected_network)
            .map_err(|error| reader_refusal(primary_path.as_ref(), error))
    }

    /// Opens one READY wallet secondary and catches it up to the primary's
    /// current publication without opening the primary for reads or writes.
    ///
    /// A [`zinder_store::RocksDbResourceBudget`] opens the secondary on a
    /// block cache of its own;
    /// [`RocksDbOpenResources::with_shared_block_cache`] opens it on a cache
    /// other wallet secondaries read through.
    pub fn open_ready(
        primary_path: impl AsRef<Path>,
        secondary_path: impl AsRef<Path>,
        expected_network: Network,
        resources: impl Into<RocksDbOpenResources>,
    ) -> Result<Self, RocksDbWalletError> {
        let resources = resources.into();
        resources
            .validate()
            .map_err(|reason| RocksDbWalletError::InvalidResourceBudget { reason })?;
        let root = primary_path.as_ref();
        let secondary_path = secondary_path.as_ref();
        let generation = zinder_store::SecondaryGeneration::open_derived(root, secondary_path)
            .map_err(|source| RocksDbWalletError::PathUnavailable {
                path: root.to_owned(),
                source,
            })?;
        let primary_path = generation.primary_path();
        require_exact_column_families(primary_path)
            .map_err(|error| reader_refusal(generation.root(), error))?;
        let bounded_open = open_bounded_rocksdb(
            RocksDbOpenRole::Secondary {
                primary_path,
                secondary_path: generation.secondary_path(secondary_path),
            },
            resources.clone(),
            wallet_column_family_descriptors,
        )
        .map_err(|source| RocksDbWalletError::rocksdb("open wallet secondary", source))?;
        bounded_open
            .db
            .try_catch_up_with_primary()
            .map_err(|source| {
                RocksDbWalletError::rocksdb("initial wallet secondary catch-up", source)
            })?;
        let control = admit_control(&bounded_open)
            .map_err(|error| reader_refusal(generation.root(), error))?;
        let ready_evidence = ready_evidence_from_control(&control, primary_path, expected_network)?;
        let block_hash_cache = super::store::BlockHashChunkCache::for_bounded_open(&bounded_open);
        let mut reader = Self {
            generation,
            store: RocksDbWalletStore {
                bounded_open,
                control,
                ready_evidence,
                block_hash_cache,
                verified_undo_suffix_generation: None,
                last_transition_footprint: None,
            },
            secondary_path: secondary_path.to_owned(),
            resources,
            expected_network,
            reopen_pending: false,
        };
        reader.check_generation()?;
        Ok(reader)
    }

    fn check_generation(&mut self) -> Result<(), RocksDbWalletError> {
        if self
            .generation
            .is_current()
            .map_err(|source| RocksDbWalletError::PathUnavailable {
                path: self.generation.root().to_owned(),
                source,
            })?
        {
            return Ok(());
        }
        self.reopen_pending = true;
        Err(RocksDbWalletError::GenerationChanged)
    }

    /// Catches up this inactive secondary and authenticates its new READY
    /// control. A source regression or same-sequence replacement is refused.
    pub fn try_catch_up(&mut self) -> Result<WalletSecondaryCatchupOutcome, RocksDbWalletError> {
        if self.reopen_pending {
            let fresh = Self::open_ready(
                self.generation.root(),
                &self.secondary_path,
                self.expected_network,
                self.resources.clone(),
            )?;
            let outcome = self.validate_successor(
                fresh.store.control.supported_reorg_depth,
                fresh.ready_evidence(),
            )?;
            *self = fresh;
            return Ok(outcome);
        }
        self.check_generation()?;
        self.store
            .bounded_open
            .db
            .try_catch_up_with_primary()
            .map_err(|source| RocksDbWalletError::rocksdb("wallet secondary catch-up", source))?;
        let control = admit_control(&self.store.bounded_open)
            .map_err(|error| reader_refusal(self.generation.root(), error))?;
        let ready_evidence = ready_evidence_from_control(
            &control,
            self.generation.primary_path(),
            self.expected_network,
        )?;
        let outcome = self.validate_successor(control.supported_reorg_depth, &ready_evidence)?;
        self.check_generation()?;
        self.store.control = control;
        self.store.ready_evidence = ready_evidence;
        if outcome.advanced() {
            self.store
                .block_hash_cache
                .invalidate_from(outcome.before.settled_tip().height);
        }
        Ok(outcome)
    }

    fn validate_successor(
        &self,
        depth: u32,
        ready_evidence: &WalletProjectionReadyEvidence,
    ) -> Result<WalletSecondaryCatchupOutcome, RocksDbWalletError> {
        let before =
            WalletCanonicalSourceIdentity::from_ready_evidence(self.store.ready_evidence());
        // The projector raises the depth in place when the canonical window
        // is raised; it never lowers it.
        if depth < self.store.control.supported_reorg_depth {
            return Err(RocksDbWalletError::AdmissionChanged {
                reason: "wallet supported reorg depth regressed during secondary catch-up",
            });
        }
        let after = WalletCanonicalSourceIdentity::from_ready_evidence(ready_evidence);
        let before_sequence = before.source_position().event_sequence;
        let after_sequence = after.source_position().event_sequence;
        if after_sequence < before_sequence {
            return Err(RocksDbWalletError::AdmissionChanged {
                reason: "wallet source event sequence regressed during secondary catch-up",
            });
        }
        if after_sequence == before_sequence
            && (after != before || ready_evidence != self.store.ready_evidence())
        {
            return Err(RocksDbWalletError::AdmissionChanged {
                reason: "wallet READY publication changed without advancing its event sequence",
            });
        }
        Ok(WalletSecondaryCatchupOutcome { before, after })
    }

    /// Returns the decoded READY evidence admitted from the secondary.
    #[must_use]
    pub const fn ready_evidence(&self) -> &WalletProjectionReadyEvidence {
        self.store.ready_evidence()
    }

    /// Returns the wallet network admitted from the secondary control record.
    #[must_use]
    pub const fn network(&self) -> Network {
        self.store.network()
    }

    /// Returns one current output by exact outpoint.
    pub fn find_unspent_output(
        &self,
        outpoint: TransparentOutPoint,
    ) -> Result<Option<WalletUnspentOutput>, RocksDbWalletError> {
        self.store.find_unspent_output(outpoint)
    }

    /// Returns one historical spent output by exact outpoint.
    pub fn find_spent_output(
        &self,
        outpoint: TransparentOutPoint,
    ) -> Result<Option<WalletSpentOutput>, RocksDbWalletError> {
        self.store.find_spent_output(outpoint)
    }

    /// Returns one bounded page of current outputs for an address.
    pub fn address_unspent_outputs_page(
        &self,
        lock_hash: TransparentLockHash,
        after: Option<WalletAddressUnspentOutputKey>,
        page_size: NonZeroU16,
    ) -> Result<WalletAddressUnspentOutputsPage, RocksDbWalletError> {
        self.store
            .address_unspent_outputs_page(lock_hash, after, page_size)
    }

    /// Returns one bounded page of current outputs for an address at or above
    /// `start_height`.
    pub fn address_unspent_outputs_page_from_height(
        &self,
        lock_hash: TransparentLockHash,
        start_height: BlockHeight,
        after: Option<WalletAddressUnspentOutputKey>,
        page_size: NonZeroU16,
    ) -> Result<WalletAddressUnspentOutputsPage, RocksDbWalletError> {
        self.store.address_unspent_outputs_page_from_height(
            lock_hash,
            start_height,
            after,
            page_size,
        )
    }

    /// Returns one bounded page of transaction history for an address.
    pub fn address_transaction_history_page(
        &self,
        lock_hash: TransparentLockHash,
        after: Option<WalletAddressTransactionKey>,
        page_size: NonZeroU16,
    ) -> Result<WalletAddressTransactionHistoryPage, RocksDbWalletError> {
        self.store
            .address_transaction_history_page(lock_hash, after, page_size)
    }

    /// Returns one bounded page of address-touching transactions within an
    /// inclusive height range.
    pub fn address_transaction_history_range_page(
        &self,
        lock_hash: TransparentLockHash,
        height_range: BlockHeightRange,
        after: Option<WalletAddressTransactionKey>,
        page_size: NonZeroU16,
    ) -> Result<WalletAddressTransactionHistoryPage, RocksDbWalletError> {
        self.store
            .address_transaction_history_range_page(lock_hash, height_range, after, page_size)
    }

    /// Returns one address's current balance, with an absent row represented as zero.
    pub fn address_balance(
        &self,
        lock_hash: TransparentLockHash,
    ) -> Result<u64, RocksDbWalletError> {
        self.store.address_balance(lock_hash)
    }

    /// Returns the filesystem I/O mode selected for this secondary.
    #[must_use]
    pub const fn io_mode(&self) -> RocksDbIoMode {
        self.store.io_mode()
    }

    /// Returns this secondary's cumulative ticker, or zero with statistics off.
    #[must_use]
    pub fn rocksdb_ticker_count(&self, ticker: rust_rocksdb::statistics::Ticker) -> u64 {
        self.store.bounded_open.statistics.get_ticker_count(ticker)
    }

    /// Publishes cache composition through one serving generation.
    pub fn record_block_cache_entry_gauges(&self) {
        self.store
            .bounded_open
            .record_block_cache_entry_gauges(zinder_store::StoreRole::WalletSecondary);
    }

    /// Publishes per-column-family integer properties and level file counts
    /// for one serving generation under the `wallet_secondary` store role.
    pub fn record_column_family_property_gauges(&self) {
        self.store
            .bounded_open
            .record_column_family_property_gauges(
                zinder_store::StoreRole::WalletSecondary,
                &WALLET_DATA_COLUMN_FAMILIES.map(|(name, _)| name),
            );
    }

    /// Reads one engine property at this secondary's view of a column family.
    /// An unsupported property returns `None`.
    pub fn rocksdb_property_value_cf(
        &self,
        family: &'static str,
        property: &str,
    ) -> Result<Option<String>, RocksDbWalletError> {
        let db = &self.store.bounded_open.db;
        let cf = db
            .cf_handle(family)
            .ok_or(RocksDbWalletError::ColumnFamilyUnavailable { name: family })?;
        db.property_value_cf(&cf, property).map_err(|source| {
            RocksDbWalletError::rocksdb("read wallet secondary column family property", source)
        })
    }

    /// Samples the memory this secondary holds outside its block cache.
    #[must_use]
    pub fn instance_memory(&self) -> RocksDbInstanceMemory {
        self.store.bounded_open.instance_memory()
    }
}

fn reader_refusal(root: &Path, error: RocksDbWalletError) -> RocksDbWalletError {
    if !matches!(
        error,
        RocksDbWalletError::Header(zinder_store::StoreAdmissionError::RebuildRequired)
    ) {
        return error;
    }
    match zinder_store::DerivedStoreRebuild::is_pending(root) {
        Ok(true) => RocksDbWalletError::Rebuilding,
        Ok(false) => error,
        Err(source) => RocksDbWalletError::PathUnavailable {
            path: root.to_owned(),
            source,
        },
    }
}

// A restarting projector needs the original header refusal to resume its
// reservation. Only a reader waits for another process to publish it.
pub(crate) fn selected_primary_is_ready(
    path: &Path,
    network: Network,
) -> Result<bool, RocksDbWalletError> {
    if !primary_current_exists(path)? {
        return Ok(false);
    }
    probe_published_primary(path, network)
}

fn primary_current_exists(path: &Path) -> Result<bool, RocksDbWalletError> {
    path.join("CURRENT")
        .try_exists()
        .map_err(|source| RocksDbWalletError::PathUnavailable {
            path: path.to_path_buf(),
            source,
        })
}

fn probe_published_primary(path: &Path, network: Network) -> Result<bool, RocksDbWalletError> {
    let probe = || {
        require_exact_column_families(path)?;
        let opened = open_bounded_rocksdb(
            RocksDbOpenRole::ReadOnlyProbe { path },
            RocksDbResourceBudget::read_only_probe_defaults(),
            wallet_column_family_descriptors,
        )
        .map_err(|source| RocksDbWalletError::rocksdb("wallet readiness probe", source))?;
        admit_control(&opened)
    };
    let control = match probe() {
        // Recovery can discard a BUILDING primary between the existence check and the open.
        Err(RocksDbWalletError::RocksDbOperation { ref source, .. })
            if matches!(source.kind(), ErrorKind::NotFound | ErrorKind::IOError)
                && !primary_current_exists(path)? =>
        {
            return Ok(false);
        }
        outcome => outcome?,
    };
    match ready_evidence_from_control(&control, path, network) {
        Ok(_) => Ok(true),
        Err(RocksDbWalletError::StoreNotReady { .. }) => Ok(false),
        Err(error) => Err(error),
    }
}

#[cfg(test)]
mod tests {
    use super::{primary_current_exists, probe_published_primary};
    use zinder_core::Network;

    #[test]
    fn rebuilding_wallet_blocks_readers_without_hiding_the_projectors_resume_signal()
    -> Result<(), Box<dyn std::error::Error>> {
        use super::{RocksDbWalletError, RocksDbWalletSecondary, RocksDbWalletStore};
        use zinder_store::{
            DerivedStoreRebuild, RocksDbOpenRole, RocksDbResourceBudget, StoreAdmissionError,
            open_bounded_rocksdb,
        };
        let directory = tempfile::tempdir()?;
        let wallet = directory.path().join("wallet");
        let network = Network::ZcashRegtest;
        let budget = RocksDbResourceBudget::for_local_tests();
        drop(open_bounded_rocksdb(
            RocksDbOpenRole::Primary { path: &wallet },
            budget,
            |_, _| Vec::new(),
        )?);
        let reservation = DerivedStoreRebuild::begin(&wallet, &wallet)?;
        assert!(matches!(
            RocksDbWalletSecondary::open_ready(
                &wallet,
                directory.path().join("reader"),
                network,
                budget
            ),
            Err(RocksDbWalletError::Rebuilding)
        ));
        drop(reservation);
        assert!(matches!(
            RocksDbWalletStore::open_ready_for_following(&wallet, network, budget),
            Err(RocksDbWalletError::Header(
                StoreAdmissionError::RebuildRequired
            ))
        ));
        Ok(())
    }

    #[test]
    fn primary_discarded_after_current_check_is_not_ready() -> Result<(), Box<dyn std::error::Error>>
    {
        let directory = tempfile::tempdir()?;
        let path = directory.path().to_path_buf();
        std::fs::write(path.join("CURRENT"), "MANIFEST-000001\n")?;
        assert!(primary_current_exists(&path)?);
        assert!(probe_published_primary(&path, Network::ZcashRegtest).is_err());
        directory.close()?;
        assert!(!probe_published_primary(&path, Network::ZcashRegtest)?);
        Ok(())
    }
}
