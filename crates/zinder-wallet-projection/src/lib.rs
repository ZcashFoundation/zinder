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
mod lthash16;
mod rows;
mod transition;
mod utxo_set_commitment;

pub use contract_error::WalletProjectionContractError;
pub use control::{
    WalletCanonicalSourceIdentity, WalletProjectionBuildPlan, WalletProjectionBuildState,
    WalletProjectionDigest, WalletProjectionEventCursor, WalletProjectionFamilyRowCounts,
    WalletProjectionReadyEvidence, WalletProjectionSourcePosition, WalletStoreControlRecord,
    WalletUtxoSetSummary,
};
pub use digest::{
    WALLET_PROJECTION_ACCUMULATOR_LEN, WALLET_PROJECTION_ACCUMULATOR_VERSION,
    WalletProjectionAccumulator, WalletProjectionDigestBatcher, WalletProjectionDigestBuilder,
    WalletProjectionRowFamily,
};
pub use lthash16::{
    LTHASH16_EXPANSION_LEN, expand_lthash16_element, expand_lthash16_elements,
    fold_lthash16_elements,
};
pub use rows::{
    StoredWalletSpentOutput, StoredWalletUnspentOutput, WalletAddressBalance,
    WalletAddressTransaction, WalletAddressTransactionHistoryPage, WalletAddressTransactionKey,
    WalletAddressUnspentOutputKey, WalletAddressUnspentOutputsPage, WalletBlockHash,
    WalletOutpointKey, WalletReorgUndo, WalletSpentOutput, WalletStoredTransactionPosition,
    WalletTransactionPosition, WalletUnspentOutput,
};
pub use transition::{
    MAX_WALLET_PROJECTION_TRANSITION_LOGICAL_BYTES, PlannedWalletTransition, WalletDurableReadMemo,
    WalletPlannedRows, WalletTransitionBatch, WalletTransitionByteAccounting,
    WalletTransitionError, WalletTransitionPlanLimits, WalletTransitionPlanner,
    WalletTransitionPublication, WalletTransitionRead, WalletTransitionRequest,
    WalletTransitionStore, WalletUndoSuffixCheck, apply_wallet_transition,
    checked_transition_bytes, extend_source_sequence_digest, logical_entry_bytes,
    plan_wallet_transition, spending_inputs, validate_resulting_settled_tip,
    validate_transition_logical_byte_limit,
};
pub use utxo_set_commitment::{
    TransparentUtxoSetCommitment, TransparentUtxoSetCommitmentBatcher,
    UTXO_SET_COMMITMENT_DIGEST_LEN, UTXO_SET_COMMITMENT_LEN, UtxoSetCommitmentScheme,
    UtxoSetCommitmentSchemeMismatch,
};

/// Physical wallet schema version under the clean `wallet` identity.
///
/// A wallet store at any other version rebuilds from canonical history.
pub const WALLET_PROJECTION_SCHEMA_VERSION: u16 = 1;

/// Wallet row-value encoding version with post-quantum locks and spending
/// inputs, compact spends, and self-contained undo.
pub const WALLET_PROJECTION_VALUE_ENCODING_VERSION: u16 = 1;

/// Engine-neutral canonical contract identity admitted by this projection
/// schema.
pub const REQUIRED_CANONICAL_CONTRACT_IDENTITY: &str =
    zinder_canonical_facts::CANONICAL_CONTRACT_IDENTITY;

/// Canonical replay format admitted by this projection schema: the format
/// canonical writers record.
pub const REQUIRED_CANONICAL_REPLAY_FORMAT_VERSION: u32 =
    zinder_canonical_facts::CanonicalBlockReplayFormatVersion::CURRENT.value();

/// Canonical block-facts digest admitted by this projection schema: the
/// version canonical writers record.
pub const REQUIRED_CANONICAL_FACTS_DIGEST_VERSION: u16 =
    zinder_canonical_facts::CanonicalBlockFactsDigestVersion::CURRENT.value();

/// Canonical sequence digest admitted by this projection schema: the version
/// canonical writers record.
pub const REQUIRED_CANONICAL_SEQUENCE_DIGEST_VERSION: u16 =
    zinder_canonical_facts::CanonicalBlockFactsSequenceDigestVersion::CURRENT.value();

/// Engine-neutral canonical replay contract admitted by this projection schema.
pub const REQUIRED_CANONICAL_REPLAY_CONTRACT: zinder_canonical_facts::CanonicalReplayContract =
    zinder_canonical_facts::CanonicalReplayContract::new(
        REQUIRED_CANONICAL_CONTRACT_IDENTITY,
        REQUIRED_CANONICAL_REPLAY_FORMAT_VERSION,
        REQUIRED_CANONICAL_FACTS_DIGEST_VERSION,
        REQUIRED_CANONICAL_SEQUENCE_DIGEST_VERSION,
    );

/// Fixed key of the singleton wallet control record.
pub const WALLET_STORE_CONTROL_KEY: &[u8] = b"store_control";

/// Persisted identity admitted as a wallet projection store.
pub const WALLET_PROJECTION_STORE_IDENTITY: &[u8] = b"wallet";
