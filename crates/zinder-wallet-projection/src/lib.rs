//! Wallet projection contracts independent of storage engines.
//!
//! This crate owns the exact durable keys and values needed by wallet-facing
//! reads. It does not depend on canonical-store readers or the materialized-view
//! plane.

#[cfg(not(any(target_pointer_width = "32", target_pointer_width = "64")))]
compile_error!("Zinder supports only 32-bit and 64-bit pointer-width targets.");

mod contract_error;
mod control;
mod digest;
mod rows;

pub use contract_error::WalletProjectionContractError;
pub use control::{
    WalletCanonicalSourceIdentity, WalletProjectionBuildPlan, WalletProjectionBuildState,
    WalletProjectionDigest, WalletProjectionEventCursor, WalletProjectionFamilyRowCounts,
    WalletProjectionReadyEvidence, WalletProjectionSourcePosition, WalletStoreControlRecord,
    WalletUtxoSetSummary,
};
pub use digest::{
    WALLET_PROJECTION_ACCUMULATOR_LEN, WALLET_PROJECTION_ACCUMULATOR_VERSION,
    WalletProjectionAccumulator, WalletProjectionDigestBuilder, WalletProjectionRowFamily,
};
pub use rows::{
    StoredWalletSpentOutput, StoredWalletUnspentOutput, WalletAddressBalance,
    WalletAddressTransaction, WalletAddressTransactionHistoryPage, WalletAddressTransactionKey,
    WalletAddressUnspentOutputKey, WalletAddressUnspentOutputsPage, WalletBlockHash,
    WalletOutpointKey, WalletReorgUndo, WalletSpentOutput, WalletStoredTransactionPosition,
    WalletTransactionPosition, WalletUnspentOutput,
};

/// Physical schema of the wallet projection store.
pub const WALLET_PROJECTION_SCHEMA_VERSION: u16 = 1;

/// Fixed key of the singleton wallet control record.
pub const WALLET_STORE_CONTROL_KEY: &[u8] = b"store_control";

/// Persisted identity admitted as a wallet projection store.
pub const WALLET_PROJECTION_STORE_IDENTITY: &[u8] = b"wallet";
