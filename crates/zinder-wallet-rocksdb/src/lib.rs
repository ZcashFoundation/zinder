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
mod error;
mod fenced;
mod lease_renewal;
mod projection_load;
mod ready_handoff;
mod secondary;
mod store;
mod transition;

pub use build::{
    MAX_ACCUMULATOR_HASHING_WORKERS, RocksDbWalletBuildOptions, RocksDbWalletBuildOutcome,
    RocksDbWalletBuildReport, RocksDbWalletFencedBuildOutcome, RocksDbWalletFencedBuildReport,
    WalletBuildLeaseHeartbeat, WalletBuildLeaseHeartbeatRequest, WalletBuildLeasePhase,
    WalletBuildPhaseDurations, WalletBuildStageDuration, WalletColdReopenPhaseDurations,
    WalletColdValidationPhaseDurations, WalletProjectionReplaySource,
    WalletSecondaryRowDerivationPhaseDurations, WalletSstWriteDurations,
    authenticate_settled_fence, build_wallet_at_settled_fence,
    build_wallet_at_settled_fence_with_lease_and_heartbeat, build_wallet_from_canonical,
    build_wallet_from_canonical_with_lease, build_wallet_from_canonical_with_lease_and_heartbeat,
    validate_wallet_projection_pre_promotion_fence, validate_wallet_settled_fence,
};
pub use error::RocksDbWalletError;
pub use fenced::{RocksDbWalletFencedStore, WalletFenceAdvanceOptions};
pub use projection_load::address_transaction_sort_memory_bytes;
pub use ready_handoff::{
    READY_HANDOFF_RETENTION_MARGIN, RocksDbCanonicalHandoffAuthority, WalletReadyHandoffAuthority,
    WalletRetentionRenewal,
};
pub use secondary::{RocksDbWalletSecondary, WalletPrimaryState, WalletSecondaryCatchupOutcome};
pub use store::{
    RocksDbWalletBuildStore, RocksDbWalletFollowingStore, RocksDbWalletStore,
    WALLET_ROCKSDB_SCHEMA_VERSION, WalletOwnerCheckpointAdmission, WalletOwnerCheckpointEvidence,
    WalletRecoveryAdmissionConfig,
};
pub use transition::{MAX_WALLET_PROJECTION_TRANSITION_LOGICAL_BYTES, WalletTransitionFootprint};
