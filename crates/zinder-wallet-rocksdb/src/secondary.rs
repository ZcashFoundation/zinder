//! Process-local secondary access to an admitted wallet projection.

use std::{
    fs,
    num::NonZeroU16,
    path::{Path, PathBuf},
};

use rust_rocksdb::{DB, ErrorKind, Options};
use zinder_core::{
    BlockHeight, BlockHeightRange, Network, TransparentAddressScriptHash, TransparentOutPoint,
};
use zinder_store::{
    RocksDbInstanceMemory, RocksDbIoMode, RocksDbOpenResources, RocksDbOpenRole,
    RocksDbResourceBudget, open_bounded_rocksdb,
};
use zinder_wallet_projection::{
    WalletAddressTransaction, WalletAddressTransactionHistoryPage, WalletAddressTransactionKey,
    WalletAddressUnspentOutputKey, WalletAddressUnspentOutputsPage, WalletCanonicalSourceIdentity,
    WalletProjectionBuildState, WalletProjectionReadyEvidence, WalletReorgUndo, WalletSettledFence,
    WalletSpentOutput, WalletUnspentOutput, WalletUtxoSetSummary,
};

use crate::{
    RocksDbWalletError, RocksDbWalletStore,
    store::{
        WALLET_DATA_COLUMN_FAMILIES, decode_only_control, required_column_family_names,
        wallet_column_family_descriptors,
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
    primary_path: PathBuf,
    expected_network: Network,
}

/// Publication state of a wallet primary as a reader observes it.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
#[non_exhaustive]
pub enum WalletPrimaryState {
    /// Nothing published yet: the store is absent, initializing, or BUILDING.
    Unpublished,
    /// Complete through a settled fence but without canonical epoch or event
    /// evidence. Readers report it and never serve from it; the wallet writer
    /// advances it to READY.
    Fenced(WalletSettledFence),
    /// READY evidence that [`RocksDbWalletSecondary::open_ready`] may admit.
    Ready,
}

impl RocksDbWalletSecondary {
    /// Checks whether the primary has published a READY control record for
    /// the expected network, without opening a secondary or taking a writer lock.
    ///
    /// Returns `false` while the store is absent, still building, or FENCED.
    /// [`Self::primary_state`] tells those apart. Full reader admission still
    /// requires [`Self::open_ready`].
    pub fn primary_is_ready(
        primary_path: impl AsRef<Path>,
        expected_network: Network,
    ) -> Result<bool, RocksDbWalletError> {
        Ok(Self::primary_state(primary_path, expected_network)? == WalletPrimaryState::Ready)
    }

    /// Reports the primary's publication state for the expected network,
    /// without opening a secondary or taking a writer lock.
    pub fn primary_state(
        primary_path: impl AsRef<Path>,
        expected_network: Network,
    ) -> Result<WalletPrimaryState, RocksDbWalletError> {
        let path = primary_path.as_ref();
        if !primary_current_exists(path)? {
            return Ok(WalletPrimaryState::Unpublished);
        }
        probe_published_primary(path, expected_network)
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
        let primary_path = fs::canonicalize(primary_path.as_ref()).map_err(|source| {
            RocksDbWalletError::PathUnavailable {
                path: primary_path.as_ref().to_path_buf(),
                source,
            }
        })?;
        let secondary_path = secondary_path.as_ref();
        if secondary_path == primary_path.as_path() {
            return Err(RocksDbWalletError::AdmissionChanged {
                reason: "secondary metadata path must differ from the wallet primary path",
            });
        }
        require_exact_primary_column_family_metadata(&primary_path)?;
        let bounded_open = open_bounded_rocksdb(
            RocksDbOpenRole::Secondary {
                primary_path: &primary_path,
                secondary_path,
            },
            resources,
            wallet_column_family_descriptors,
        )
        .map_err(|source| RocksDbWalletError::rocksdb("open wallet secondary", source))?;
        bounded_open
            .db
            .try_catch_up_with_primary()
            .map_err(|source| {
                RocksDbWalletError::rocksdb("initial wallet secondary catch-up", source)
            })?;
        require_exact_secondary_column_families(&bounded_open.db)?;
        let control = decode_only_control(&bounded_open)?;
        let ready_evidence =
            ready_evidence_from_control(&control, &primary_path, expected_network)?;
        let block_hash_cache = super::store::BlockHashChunkCache::for_bounded_open(&bounded_open);
        Ok(Self {
            store: RocksDbWalletStore {
                bounded_open,
                control,
                ready_evidence,
                block_hash_cache,
                verified_undo_suffix_generation: None,
                last_transition_footprint: None,
            },
            primary_path,
            expected_network,
        })
    }

    /// Catches up this inactive secondary and authenticates its new READY
    /// control. A source regression or same-sequence replacement is refused.
    pub fn try_catch_up(&mut self) -> Result<WalletSecondaryCatchupOutcome, RocksDbWalletError> {
        let before =
            WalletCanonicalSourceIdentity::from_ready_evidence(self.store.ready_evidence());
        self.store
            .bounded_open
            .db
            .try_catch_up_with_primary()
            .map_err(|source| RocksDbWalletError::rocksdb("wallet secondary catch-up", source))?;
        require_exact_secondary_column_families(&self.store.bounded_open.db)?;
        let control = decode_only_control(&self.store.bounded_open)?;
        let ready_evidence =
            ready_evidence_from_control(&control, &self.primary_path, self.expected_network)?;
        // The projector raises the depth in place when the canonical window
        // is raised; it never lowers it.
        if control.supported_reorg_depth < self.store.control.supported_reorg_depth {
            return Err(RocksDbWalletError::AdmissionChanged {
                reason: "wallet supported reorg depth regressed during secondary catch-up",
            });
        }
        let after = WalletCanonicalSourceIdentity::from_ready_evidence(&ready_evidence);
        let before_sequence = before.source_position().event_sequence;
        let after_sequence = after.source_position().event_sequence;
        if after_sequence < before_sequence {
            return Err(RocksDbWalletError::AdmissionChanged {
                reason: "wallet source event sequence regressed during secondary catch-up",
            });
        }
        if after_sequence == before_sequence
            && (after != before || ready_evidence != *self.store.ready_evidence())
        {
            return Err(RocksDbWalletError::AdmissionChanged {
                reason: "wallet READY publication changed without advancing its event sequence",
            });
        }
        self.store.control = control;
        self.store.ready_evidence = ready_evidence;
        if after != before {
            self.store
                .block_hash_cache
                .invalidate_from(before.settled_tip().height);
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

    /// Resolves one exact address-ordered unspent-output index key.
    pub fn find_unspent_output_by_address_key(
        &self,
        key: WalletAddressUnspentOutputKey,
    ) -> Result<Option<WalletUnspentOutput>, RocksDbWalletError> {
        self.store.find_unspent_output_by_address_key(key)
    }

    /// Returns one bounded page of current outputs for an address.
    pub fn address_unspent_outputs_page(
        &self,
        address_script_hash: TransparentAddressScriptHash,
        after: Option<WalletAddressUnspentOutputKey>,
        page_size: NonZeroU16,
    ) -> Result<WalletAddressUnspentOutputsPage, RocksDbWalletError> {
        self.store
            .address_unspent_outputs_page(address_script_hash, after, page_size)
    }

    /// Returns one bounded page of current outputs for an address at or above
    /// `start_height`.
    pub fn address_unspent_outputs_page_from_height(
        &self,
        address_script_hash: TransparentAddressScriptHash,
        start_height: BlockHeight,
        after: Option<WalletAddressUnspentOutputKey>,
        page_size: NonZeroU16,
    ) -> Result<WalletAddressUnspentOutputsPage, RocksDbWalletError> {
        self.store.address_unspent_outputs_page_from_height(
            address_script_hash,
            start_height,
            after,
            page_size,
        )
    }

    /// Returns one exact address-transaction row.
    pub fn find_address_transaction(
        &self,
        key: WalletAddressTransactionKey,
    ) -> Result<Option<WalletAddressTransaction>, RocksDbWalletError> {
        self.store.find_address_transaction(key)
    }

    /// Returns one bounded page of transaction history for an address.
    pub fn address_transaction_history_page(
        &self,
        address_script_hash: TransparentAddressScriptHash,
        after: Option<WalletAddressTransactionKey>,
        page_size: NonZeroU16,
    ) -> Result<WalletAddressTransactionHistoryPage, RocksDbWalletError> {
        self.store
            .address_transaction_history_page(address_script_hash, after, page_size)
    }

    /// Returns one bounded page of address-touching transactions within an
    /// inclusive height range.
    pub fn address_transaction_history_range_page(
        &self,
        address_script_hash: TransparentAddressScriptHash,
        height_range: BlockHeightRange,
        after: Option<WalletAddressTransactionKey>,
        page_size: NonZeroU16,
    ) -> Result<WalletAddressTransactionHistoryPage, RocksDbWalletError> {
        self.store.address_transaction_history_range_page(
            address_script_hash,
            height_range,
            after,
            page_size,
        )
    }

    /// Returns one retained reorg-undo record by block height.
    pub fn find_reorg_undo(
        &self,
        block_height: BlockHeight,
    ) -> Result<Option<WalletReorgUndo>, RocksDbWalletError> {
        self.store.find_reorg_undo(block_height)
    }

    /// Returns one address's current balance, with an absent row represented as zero.
    pub fn address_balance(
        &self,
        address_script_hash: TransparentAddressScriptHash,
    ) -> Result<u64, RocksDbWalletError> {
        self.store.address_balance(address_script_hash)
    }

    /// Returns the complete current UTXO aggregate committed by READY.
    #[must_use]
    pub const fn utxo_summary(&self) -> &WalletUtxoSetSummary {
        self.store.utxo_summary()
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

fn primary_current_exists(path: &Path) -> Result<bool, RocksDbWalletError> {
    path.join("CURRENT")
        .try_exists()
        .map_err(|source| RocksDbWalletError::PathUnavailable {
            path: path.to_path_buf(),
            source,
        })
}

fn probe_published_primary(
    path: &Path,
    network: Network,
) -> Result<WalletPrimaryState, RocksDbWalletError> {
    let probe = || {
        require_exact_primary_column_family_metadata(path)?;
        let opened = open_bounded_rocksdb(
            RocksDbOpenRole::ReadOnlyProbe { path },
            RocksDbResourceBudget::read_only_probe_defaults(),
            wallet_column_family_descriptors,
        )
        .map_err(|source| RocksDbWalletError::rocksdb("wallet readiness probe", source))?;
        decode_only_control(&opened)
    };
    let control = match probe() {
        // Recovery can discard a BUILDING primary between the existence check and the open.
        Err(RocksDbWalletError::RocksDbOperation { ref source, .. })
            if matches!(source.kind(), ErrorKind::NotFound | ErrorKind::IOError)
                && !primary_current_exists(path)? =>
        {
            return Ok(WalletPrimaryState::Unpublished);
        }
        outcome => outcome?,
    };
    match ready_evidence_from_control(&control, path, network) {
        Ok(_) => Ok(WalletPrimaryState::Ready),
        Err(RocksDbWalletError::StoreNotReady { .. }) => Ok(WalletPrimaryState::Unpublished),
        Err(RocksDbWalletError::StoreFenced { .. }) => {
            let WalletProjectionBuildState::Fenced(fenced) = &control.build_state else {
                return Err(RocksDbWalletError::AdmissionChanged {
                    reason: "wallet control changed while its readiness was probed",
                });
            };
            Ok(WalletPrimaryState::Fenced(fenced.fence))
        }
        Err(error) => Err(error),
    }
}

fn ready_evidence_from_control(
    control: &zinder_wallet_projection::WalletStoreControlRecord,
    primary_path: &Path,
    expected_network: Network,
) -> Result<WalletProjectionReadyEvidence, RocksDbWalletError> {
    if control.network != expected_network {
        return Err(RocksDbWalletError::NetworkMismatch {
            expected: expected_network,
            observed: control.network,
        });
    }
    if let WalletProjectionBuildState::Fenced(fenced) = &control.build_state {
        return Err(RocksDbWalletError::StoreFenced {
            path: primary_path.to_path_buf(),
            fence_height: fenced.fence.through().height.value(),
        });
    }
    let WalletProjectionBuildState::Ready(ready_evidence) = &control.build_state else {
        return Err(RocksDbWalletError::StoreNotReady {
            path: primary_path.to_path_buf(),
        });
    };
    Ok(ready_evidence.clone())
}

fn require_exact_primary_column_family_metadata(path: &Path) -> Result<(), RocksDbWalletError> {
    let observed = DB::list_cf(&Options::default(), path).map_err(|source| {
        RocksDbWalletError::rocksdb("wallet primary column-family metadata", source)
    })?;
    require_exact_column_family_names(observed)
}

fn require_exact_secondary_column_families(db: &DB) -> Result<(), RocksDbWalletError> {
    require_exact_column_family_names(db.cf_names())
}

fn require_exact_column_family_names(mut observed: Vec<String>) -> Result<(), RocksDbWalletError> {
    let mut expected = required_column_family_names();
    expected.sort_unstable();
    observed.sort_unstable();
    if expected != observed {
        return Err(RocksDbWalletError::ColumnFamilyContractMismatch { expected, observed });
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::{primary_current_exists, probe_published_primary};
    use zinder_core::Network;

    #[test]
    fn primary_discarded_after_current_check_is_not_ready() -> Result<(), Box<dyn std::error::Error>>
    {
        let directory = tempfile::tempdir()?;
        let path = directory.path().to_path_buf();
        std::fs::write(path.join("CURRENT"), "MANIFEST-000001\n")?;
        assert!(primary_current_exists(&path)?);
        assert!(probe_published_primary(&path, Network::ZcashRegtest).is_err());
        directory.close()?;
        assert_eq!(
            probe_published_primary(&path, Network::ZcashRegtest)?,
            super::WalletPrimaryState::Unpublished
        );
        Ok(())
    }
}
