//! Proto-enum mappings between Zinder native types and generated wire types.
//!
//! Every native-to-proto enum translation lives in this module. Each
//! submodule owns one concept (currently privacy-shape) and exposes
//! `encode_*` / `decode_*` functions named after the convention they
//! implement. Inline `match shape { PrivacyShape::TransparentOnly => ... }`
//! tables outside this module are a forbidden pattern; call the encoder.
//!
//! The pure-domain side (proto-agnostic key codecs, byte-order helpers)
//! lives in `crates/zinder-core/src/wire/`. This module is its proto-aware
//! twin: it owns the translations whose return type is one of the
//! generated `zinder_proto::v1::*` enums.

/// Initial gRPC metadata on a settled wallet chain-event subscription. Its value is `"settled"`.
pub const CHAIN_EVENT_FAMILY_HEADER: &str = "zinder-chain-event-family";

mod activation_schedule;
mod canonical_store_damaged;
mod canonical_writer_fence;
mod chain_freshness;
mod compact_range_settled_tip;
mod data_coverage;
mod explorer_field_path;
mod history;
mod lightwalletd;
mod mempool_entry_size;
mod node_retained_history;
mod privacy_shape;
mod reorg_window_exceeded;
mod transaction_lookup;
mod transparent_delta_kind;
mod upgrade_not_decodable;
mod upstream_tip_regressed;
mod wallet;

pub use activation_schedule::{
    ActivationScheduleWireError, decode_canonical_network_upgrade_schedule,
    encode_canonical_network_upgrade_schedule,
};
pub use canonical_store_damaged::{canonical_store_damaged_detail, canonical_store_damaged_pool};
pub use canonical_writer_fence::canonical_writer_fence_message;
pub use chain_freshness::{
    ChainFreshnessWireError, chain_freshness_message, decode_chain_freshness,
    decode_chain_freshness_state, encode_chain_freshness_state,
};
pub use compact_range_settled_tip::{
    COMPACT_RANGE_SETTLED_TIP_HASH_KEY, COMPACT_RANGE_SETTLED_TIP_HEIGHT_KEY,
    CompactRangeSettledTipError, decode_compact_range_settled_tip,
    encode_compact_range_settled_tip,
};
pub use data_coverage::{
    ChainCoverageWireError, chain_coverage_from_message, chain_coverage_message, decode_data_class,
    decode_history_retention, encode_data_class, encode_history_retention,
};
pub use explorer_field_path::{
    OVERVIEW_FEE_SUMMARY_FIELD_PATH, OVERVIEW_MEMPOOL_EVENTS_FIELD_PATH,
    OVERVIEW_MEMPOOL_FIELD_PATH, OVERVIEW_VALUE_POOLS_FIELD_PATH,
    TRANSPARENT_OUTPUT_SPENT_BY_FIELD_PATH,
};
pub use history::{
    decode_compact_witness, decode_history_proof, encode_compact_witness, encode_history_proof,
};
pub use lightwalletd::{LightwalletdAddressUtxoError, lightwalletd_address_utxo_message};
pub use mempool_entry_size::{mempool_entry_encoded_len, mempool_snapshot_entry_encoded_len};
pub use node_retained_history::node_retained_history_insufficient_detail;
pub use privacy_shape::{decode_privacy_shape, encode_privacy_shape};
pub use reorg_window_exceeded::{
    ReorgWindowExceededMetadata, decode_reorg_window_exceeded_metadata,
    encode_reorg_window_exceeded_metadata,
};
pub use transaction_lookup::{
    CANONICAL_HISTORY_FIRST_AVAILABLE_HEIGHT_KEY, TRANSACTION_ABSENCE_CHAIN_EPOCH_ID_KEY,
    TRANSACTION_ABSENCE_COVERS_MEMPOOL_KEY, TRANSACTION_ABSENCE_FIRST_COVERED_HEIGHT_KEY,
    TRANSACTION_ABSENCE_VISIBLE_TIP_HASH_KEY, TRANSACTION_ABSENCE_VISIBLE_TIP_HEIGHT_KEY,
    TransactionAbsence,
};
#[cfg(feature = "grpc")]
pub use transaction_lookup::{
    TransactionLookupMetadataError, canonical_history_first_available_height,
    canonical_history_unavailable_status,
};
pub use transparent_delta_kind::{
    TRANSPARENT_DELTA_KIND_RECEIVED_BYTE, TRANSPARENT_DELTA_KIND_SPENT_BYTE,
    UnknownTransparentDeltaKindByte, decode_transparent_delta_kind,
};
#[cfg(feature = "grpc")]
pub use upgrade_not_decodable::upgrade_not_decodable_refusal;
pub use upgrade_not_decodable::{
    READINESS_CAUSE_KEY, UPGRADE_NOT_DECODABLE_READINESS_CAUSE,
    decode_upgrade_not_decodable_metadata, encode_upgrade_not_decodable_metadata,
};
#[cfg(feature = "grpc")]
pub use upstream_tip_regressed::upstream_tip_regressed_refusal;
pub use upstream_tip_regressed::{
    UPSTREAM_TIP_REGRESSED_READINESS_CAUSE, decode_upstream_tip_regressed_metadata,
    encode_upstream_tip_regressed_metadata,
};
pub use wallet::{
    WalletWireDecodeError, chain_epoch_from_message, chain_epoch_message,
    compact_block_from_message, compact_block_message, compact_block_message_for_pools,
    compact_block_nullifiers_from_message, compact_block_nullifiers_message,
    compact_pool_from_message, compact_pool_message, compact_transaction_data_from_message,
    compact_transaction_data_message, decode_compact_block, decode_projected_block_nullifiers,
    encode_compact_block, mempool_entry_from_message, mempool_entry_message, outpoint_from_message,
    outpoint_message, post_quantum_lock_message, standard_fee_from_message, standard_fee_message,
    transparent_outpoint_spend_status_entry_from_message,
    transparent_outpoint_spend_status_entry_message, transparent_unspent_output_from_message,
    transparent_unspent_output_message, visible_tip_pin_from_message, visible_tip_pin_message,
};
