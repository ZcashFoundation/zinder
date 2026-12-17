//! Wallet projection construction and storage for `RocksDB`.

#[cfg(not(any(target_pointer_width = "32", target_pointer_width = "64")))]
compile_error!("Zinder supports only 32-bit and 64-bit pointer-width targets.");

/// Compares two strings by their UTF-8 bytes in a `const` context.
const fn const_str_eq(left: &str, right: &str) -> bool {
    let left_bytes = left.as_bytes();
    let right_bytes = right.as_bytes();
    if left_bytes.len() != right_bytes.len() {
        return false;
    }
    let mut index = 0;
    while index < left_bytes.len() {
        if left_bytes[index] != right_bytes[index] {
            return false;
        }
        index += 1;
    }
    true
}

const _: () = {
    assert!(const_str_eq(
        zinder_wallet_projection::REQUIRED_CANONICAL_CONTRACT_IDENTITY,
        zinder_store::CANONICAL_STORE_IDENTITY,
    ));
    assert!(
        zinder_wallet_projection::REQUIRED_CANONICAL_REPLAY_CONTRACT.replay_format_version()
            == zinder_core::CanonicalBlockReplayFormatVersion::CURRENT.value()
    );
    assert!(
        zinder_wallet_projection::REQUIRED_CANONICAL_REPLAY_CONTRACT.block_digest_version()
            == zinder_core::CanonicalBlockFactsDigestVersion::CURRENT.value()
    );
    assert!(
        zinder_wallet_projection::REQUIRED_CANONICAL_REPLAY_CONTRACT.sequence_digest_version()
            == zinder_core::CanonicalBlockFactsSequenceDigestVersion::CURRENT.value()
    );
};

mod accumulator_hashing;
mod build;
mod build_lock;
mod build_progress;
mod error;
mod projection_load;
mod schema_probe;
// The schema probe observes a `RocksDB` directory only where Unix file
// identity exists, so its behavior suite runs there, and the refusal elsewhere.
#[cfg(all(test, not(unix)))]
#[expect(
    clippy::disallowed_methods,
    reason = "probe behavior tests call the raw probe and inventory on throwaway stores they create"
)]
mod schema_probe_non_unix_tests;
#[cfg(all(test, unix))]
#[expect(
    clippy::disallowed_methods,
    reason = "probe behavior tests call the raw probe and inventory on throwaway stores they create"
)]
mod schema_probe_tests;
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
pub use schema_probe::WalletSchemaInventory;
pub use secondary::{RocksDbWalletSecondary, WalletSecondaryCatchupOutcome};
pub use store::{
    RocksDbWalletBuildStore, RocksDbWalletFollowingStore, RocksDbWalletStore,
    WALLET_ROCKSDB_SCHEMA_VERSION, WalletOwnerCheckpointAdmission, WalletOwnerCheckpointEvidence,
    WalletRecoveryAdmissionConfig,
};
pub use transition::{MAX_WALLET_PROJECTION_TRANSITION_LOGICAL_BYTES, WalletTransitionFootprint};
