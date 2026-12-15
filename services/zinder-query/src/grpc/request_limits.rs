//! Pre-decode bounds on the repeated fields of `ChainIndex` and `WalletIndex`
//! requests.
//!
//! Each bound is twice the handler's cap. History proofs carry the same
//! batch-splitting guidance on either side of the pre-decode bound.

use zinder_core::{MAX_OUTPOINTS_PER_SPEND_STATUS_REQUEST, MAX_TRANSPARENT_ADDRESSES_PER_BATCH};
use zinder_runtime::{MethodFieldLimits, RepeatedFieldLimit};

use super::chain_events::MAX_CHAIN_EVENTS_ADDRESS_FILTER;

pub(super) const MAX_COMPACT_RANGE_POOLS: usize = 4;

pub(super) fn chain_limit_status(method: &str, field: &str) -> Option<tonic::Status> {
    (method == "HistoryProof" && field == "leaf_heights")
        .then(|| super::status_from_query_error(&crate::QueryError::HistoryProofTooLarge))
}

/// Repeated-field bounds for every `ChainIndex` request that carries a list,
/// applied by [`zinder_runtime::RepeatedFieldGuard`].
pub const CHAIN_INDEX_FIELD_LIMITS: &[MethodFieldLimits] = &[
    MethodFieldLimits::new(
        "HistoryProof",
        &[RepeatedFieldLimit::varint(
            "leaf_heights",
            &[2],
            2 * zinder_proto::MAX_HISTORY_PROOF_LEAVES,
        )],
    ),
    MethodFieldLimits::new("CompactBlocksInRange", &POOL_TYPES_LIMIT),
    MethodFieldLimits::new("CompactNullifiersInRange", &POOL_TYPES_LIMIT),
];

/// Repeated-field bounds for every `WalletIndex` request that carries a list,
/// applied by [`zinder_runtime::RepeatedFieldGuard`].
pub const WALLET_INDEX_FIELD_LIMITS: &[MethodFieldLimits] = &[
    MethodFieldLimits::new("TransparentAddressBalances", &ADDRESSES_LIMIT),
    MethodFieldLimits::new("TransparentAddressesUnspentOutputs", &ADDRESSES_LIMIT),
    MethodFieldLimits::new(
        "TransparentAddressChainEvents",
        &[RepeatedFieldLimit::length_delimited(
            "addresses",
            &[3],
            2 * MAX_CHAIN_EVENTS_ADDRESS_FILTER,
        )],
    ),
    MethodFieldLimits::new(
        "TransparentOutpointSpendStatus",
        &[RepeatedFieldLimit::length_delimited(
            "outpoints",
            &[1],
            2 * MAX_OUTPOINTS_PER_SPEND_STATUS_REQUEST,
        )],
    ),
];

const POOL_TYPES_LIMIT: [RepeatedFieldLimit; 1] = [RepeatedFieldLimit::varint(
    "pool_types",
    &[4],
    2 * MAX_COMPACT_RANGE_POOLS,
)];
const ADDRESSES_LIMIT: [RepeatedFieldLimit; 1] = [RepeatedFieldLimit::length_delimited(
    "addresses",
    &[1],
    2 * MAX_TRANSPARENT_ADDRESSES_PER_BATCH,
)];
