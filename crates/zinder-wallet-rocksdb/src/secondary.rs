//! Process-local secondary access to an admitted wallet projection.

use std::{
    fs,
    num::NonZeroU16,
    path::{Path, PathBuf},
};

use zinder_core::{
    BlockHeight, BlockHeightRange, Network, TransparentLockHash, TransparentOutPoint,
    TransparentOutpointSpendStatus,
};
use zinder_store::{
    RocksDbInstanceMemory, RocksDbIoMode, RocksDbOpenResources, RocksDbOpenRole,
    header_admission::OpenedSchemaCheck, open_bounded_rocksdb, schema_admission::AdmissionRole,
};
use zinder_wallet_projection::{
    WalletAddressTransactionHistoryPage, WalletAddressTransactionKey,
    WalletAddressUnspentOutputKey, WalletAddressUnspentOutputsPage, WalletCanonicalSourceIdentity,
    WalletProjectionReadyEvidence, WalletSpentOutput, WalletUnspentOutput,
};

use crate::{
    RocksDbWalletError, RocksDbWalletStore, schema_open,
    store::{
        WALLET_DATA_COLUMN_FAMILIES, decode_only_control, ready_evidence_from_control,
        require_exact_column_families, require_exact_open_column_families,
        wallet_column_family_descriptors_at,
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

impl RocksDbWalletSecondary {
    /// Checks whether the primary's header file records a finished wallet for
    /// the expected network, without opening its database.
    ///
    /// Returns `false` while the store is absent, its build is unfinished, or
    /// the projector has a schema step to run or finish on it.
    /// Full reader admission still requires [`Self::open_ready`].
    pub fn primary_is_ready(
        primary_path: impl AsRef<Path>,
        expected_network: Network,
    ) -> Result<bool, RocksDbWalletError> {
        match schema_open::admit(
            primary_path.as_ref(),
            expected_network,
            AdmissionRole::Reader,
        ) {
            Ok(_) => Ok(true),
            Err(
                RocksDbWalletError::StoreNotReady { .. }
                | RocksDbWalletError::SchemaStepPending { .. },
            ) => Ok(false),
            Err(error) => Err(error),
        }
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
        let admitted_schema =
            schema_open::admit(&primary_path, expected_network, AdmissionRole::Reader)?;
        let schema = admitted_schema.store().schema();
        require_exact_column_families(&primary_path, schema)?;
        let bounded_open = open_bounded_rocksdb(
            RocksDbOpenRole::Secondary {
                primary_path: &primary_path,
                secondary_path,
            },
            resources,
            wallet_column_family_descriptors_at(schema),
        )
        .map_err(|source| RocksDbWalletError::rocksdb("open wallet secondary", source))?;
        bounded_open
            .db
            .try_catch_up_with_primary()
            .map_err(|source| {
                RocksDbWalletError::rocksdb("initial wallet secondary catch-up", source)
            })?;
        schema_open::recheck(
            &primary_path,
            expected_network,
            admitted_schema,
            OpenedSchemaCheck::OpeningReader,
        )?;
        require_exact_open_column_families(&bounded_open.db, schema)?;
        let control = decode_only_control(&bounded_open)?;
        let ready_evidence =
            ready_evidence_from_control(&control, &primary_path, expected_network)?;
        let block_hash_cache = super::store::BlockHashChunkCache::for_bounded_open(&bounded_open);
        Ok(Self {
            store: RocksDbWalletStore {
                io_mode: bounded_open.io_mode,
                bounded_open: std::sync::Arc::new(bounded_open),
                control,
                ready_evidence,
                block_hash_cache: std::sync::Arc::new(block_hash_cache),
                verified_undo_suffix_generation: None,
                transition_sync_pending: false,
                last_transition_footprint: None,
                admitted_schema,
                primary_publication: None,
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
        schema_open::recheck(
            &self.primary_path,
            self.expected_network,
            self.store.admitted_schema,
            OpenedSchemaCheck::ServingReader,
        )?;
        require_exact_open_column_families(
            &self.store.bounded_open.db,
            self.store.admitted_schema.store().schema(),
        )?;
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

    /// Returns spend statuses for `outpoints` in input order using batched
    /// `RocksDB` `MultiGet` lookups.
    pub fn outpoint_spend_statuses(
        &self,
        outpoints: &[TransparentOutPoint],
        stop_at_first_not_found: bool,
    ) -> Result<Vec<TransparentOutpointSpendStatus>, RocksDbWalletError> {
        self.store
            .outpoint_spend_statuses(outpoints, stop_at_first_not_found)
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

    /// Returns the first bounded page of current outputs at or above
    /// `start_height` for each address in `lock_hashes`, in request order.
    pub fn addresses_unspent_outputs_first_pages_from_height(
        &self,
        lock_hashes: &[TransparentLockHash],
        start_height: BlockHeight,
        page_size: NonZeroU16,
    ) -> Result<Vec<WalletAddressUnspentOutputsPage>, RocksDbWalletError> {
        self.store
            .addresses_unspent_outputs_first_pages_from_height(lock_hashes, start_height, page_size)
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

    /// Returns current balances for `lock_hashes` in input order using one
    /// batched `RocksDB` `MultiGet` lookup, with absent rows represented as zero.
    pub fn address_balances(
        &self,
        lock_hashes: &[TransparentLockHash],
    ) -> Result<Vec<u64>, RocksDbWalletError> {
        self.store.address_balances(lock_hashes)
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
