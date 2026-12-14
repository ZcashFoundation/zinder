//! Wallet projection construction and storage for `RocksDB`.

#[cfg(not(any(target_pointer_width = "32", target_pointer_width = "64")))]
compile_error!("Zinder supports only 32-bit and 64-bit pointer-width targets.");

const _: () = assert!(
    zinder_wallet_projection::REQUIRED_CANONICAL_STORE_SCHEMA_VERSION
        == zinder_store::CANONICAL_STORE_SCHEMA_VERSION
);

mod accumulator_hashing;
mod build;
mod build_lock;
mod build_progress;
mod error;
mod projection_load;
mod secondary;
#[cfg(test)]
mod serial_oracle;
mod store;
mod transition;

pub use build::{
    MAX_ACCUMULATOR_HASHING_WORKERS, RocksDbWalletBuildOptions, RocksDbWalletBuildOutcome,
    RocksDbWalletBuildReport, WalletBuildPhaseDurations, WalletBuildStageDuration,
    WalletColdReopenPhaseDurations, WalletColdValidationPhaseDurations,
    WalletProjectionReplaySource, WalletSecondaryRowDerivationPhaseDurations,
    WalletSstWriteDurations, build_wallet_from_canonical, build_wallet_from_canonical_secondary,
};
pub use error::RocksDbWalletError;
pub use projection_load::address_transaction_sort_memory_bytes;
pub use secondary::{RocksDbWalletSecondary, WalletSecondaryCatchupOutcome};
pub use store::{
    RocksDbWalletBuildStore, RocksDbWalletFollowingStore, RocksDbWalletStore,
    WALLET_ROCKSDB_SCHEMA_VERSION, WalletOwnerCheckpointAdmission, WalletOwnerCheckpointEvidence,
    WalletRecoveryAdmissionConfig, WalletTableWarmReport,
};
pub use transition::{MAX_WALLET_PROJECTION_TRANSITION_LOGICAL_BYTES, WalletTransitionFootprint};
