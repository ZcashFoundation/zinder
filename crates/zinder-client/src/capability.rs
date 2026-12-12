//! Client-owned wallet capability vocabulary.

use zinder_proto::capabilities::{
    WALLET_BROADCAST_TRANSACTION_V1, WALLET_CHAIN_EVENTS_V1, WALLET_MEMPOOL_EVENTS_V1,
    WALLET_MEMPOOL_SNAPSHOT_V1, WALLET_READ_BLOCK_HEADER_BY_SELECTOR_V1,
    WALLET_READ_BLOCK_ID_BY_SELECTOR_V1, WALLET_READ_CHAIN_VALUE_POOLS_AT_TIP_V1,
    WALLET_READ_COMPACT_BLOCK_AT_V1, WALLET_READ_COMPACT_BLOCK_IRONWOOD_V1,
    WALLET_READ_COMPACT_BLOCK_RANGE_V1, WALLET_READ_COMPACT_NULLIFIER_RANGE_V1,
    WALLET_READ_FULL_BLOCK_AT_V1, WALLET_READ_FULL_BLOCK_RANGE_V1,
    WALLET_READ_LATEST_TREE_STATE_CHECKPOINT_V1, WALLET_READ_NETWORK_UPGRADE_ACTIVATIONS_V1,
    WALLET_READ_SERVER_INFO_V1, WALLET_READ_SETTLED_TIP_BLOCK_V1, WALLET_READ_STANDARD_FEE_V1,
    WALLET_READ_SUBTREE_ROOTS_IN_RANGE_V1, WALLET_READ_SUBTREE_ROOTS_IRONWOOD_V1,
    WALLET_READ_TRANSACTION_BY_ID_V1, WALLET_READ_TRANSACTION_BYTES_V1,
    WALLET_READ_TRANSACTION_STATUS_V1, WALLET_READ_TREE_STATE_AT_HEIGHT_V1,
    WALLET_READ_VISIBLE_TIP_BLOCK_V1, WALLET_READ_VISIBLE_TIP_PIN_V1,
    WALLET_READ_WIDE_COMPACT_BLOCK_RANGE_V1, WALLET_TRANSPARENT_ADDRESS_BALANCE_V1,
    WALLET_TRANSPARENT_BATCH_UNSPENT_OUTPUTS_V1, WALLET_TRANSPARENT_HISTORY_V1,
    WALLET_TRANSPARENT_OUTPOINT_SPEND_STATUS_V1,
    WALLET_TRANSPARENT_UNSPENT_OUTPUT_TRANSACTION_INDEX_V1, WALLET_TRANSPARENT_UNSPENT_OUTPUTS_V1,
};

/// A wallet-plane capability advertised by a Zinder endpoint.
///
/// Every registered wallet capability has one known variant.
/// [`Self::Unknown`] preserves additive capability strings emitted by a newer
/// server so callers can still perform exact-match discovery.
#[derive(Clone, Debug, Eq, Hash, PartialEq)]
#[non_exhaustive]
pub enum Capability {
    /// Block header resolved by height or hash.
    BlockHeaderBySelector,
    /// Compact block at a single height.
    CompactBlockAt,
    /// Latest retained tree-state checkpoint.
    LatestTreeStateCheckpoint,
    /// Raw transaction broadcast.
    Broadcast,
    /// Wallet endpoint identity and contract metadata.
    ServerInfo,
    /// Visible canonical tip block.
    VisibleTipBlock,
    /// Settled canonical tip block.
    SettledTipBlock,
    /// Canonical block identity resolved by height or hash selector.
    BlockIdBySelector,
    /// Compact blocks in either direction, with optional pool filters.
    CompactBlockRange,
    /// Ironwood fields in compact block responses.
    CompactBlockIronwood,
    /// Shielded tree state at an exact height.
    TreeState,
    /// Shielded subtree roots over a bounded index range.
    SubtreeRoots,
    /// Ironwood subtree-root responses.
    SubtreeRootsIronwood,
    /// Canonical-or-mempool transaction lookup by transaction identifier.
    Transaction,
    /// Transaction lookup that answers with status only and never needs the
    /// transaction body.
    TransactionStatus,
    /// Raw bytes for every mined transaction on [`Self::Transaction`] at the
    /// time of the `ServerInfo` call.
    ///
    /// A store without transaction bodies advertises this only while its
    /// node is a verified archive, so it can appear or disappear while the
    /// server runs. Fetch fresh server information before each request.
    TransactionBytes,
    /// Transparent unspent outputs for one address.
    TransparentAddressUnspentOutputs,
    /// Position of the creating transaction inside its block on every
    /// transparent unspent output, which tells a coinbase output (position 0)
    /// from any other.
    TransparentUnspentOutputTransactionIndex,
    /// Ascending transparent-address transaction history.
    TransparentAddressHistory,
    /// Unspent, spent, or not-found status of transparent outpoints.
    TransparentOutpointSpendStatus,
    /// Cursor-resumable chain-event stream.
    ChainEvents,
    /// Tip-certified bounded mempool snapshot.
    MempoolSnapshot,
    /// Replayable mempool-event stream.
    MempoolEvents,
    /// Chain value-pool totals at the upstream tip.
    ChainValuePools,
    /// Serialized full block at one height.
    FullBlock,
    /// Stream of serialized full blocks over a bounded range.
    FullBlockRange,
    /// Named network-upgrade activation heights and branch identifiers.
    NetworkUpgradeActivations,
    /// Compact block ranges of any width up to the visible tip in one call.
    WideCompactBlockRange,
    /// Epoch pins by visible tip, which every reader of the network can
    /// check. Pinned reads through [`crate::ChainEpochPin`] require it.
    VisibleTipPin,
    /// Shielded nullifiers over a bounded block range.
    CompactNullifierRange,
    /// Recommended marginal fee from a verified upstream node.
    StandardFee,
    /// Confirmed balance across a batch of transparent addresses.
    TransparentAddressBalance,
    /// Unspent outputs across a batch of transparent addresses.
    TransparentBatchUnspentOutputs,
    /// Additive capability emitted by a newer server.
    Unknown(String),
}

impl Capability {
    /// Returns the exact wire string advertised by the server.
    #[must_use]
    pub fn as_str(&self) -> &str {
        match self {
            Self::BlockHeaderBySelector => WALLET_READ_BLOCK_HEADER_BY_SELECTOR_V1,
            Self::CompactBlockAt => WALLET_READ_COMPACT_BLOCK_AT_V1,
            Self::LatestTreeStateCheckpoint => WALLET_READ_LATEST_TREE_STATE_CHECKPOINT_V1,
            Self::Broadcast => WALLET_BROADCAST_TRANSACTION_V1,
            Self::ServerInfo => WALLET_READ_SERVER_INFO_V1,
            Self::VisibleTipBlock => WALLET_READ_VISIBLE_TIP_BLOCK_V1,
            Self::SettledTipBlock => WALLET_READ_SETTLED_TIP_BLOCK_V1,
            Self::BlockIdBySelector => WALLET_READ_BLOCK_ID_BY_SELECTOR_V1,
            Self::CompactBlockRange => WALLET_READ_COMPACT_BLOCK_RANGE_V1,
            Self::CompactBlockIronwood => WALLET_READ_COMPACT_BLOCK_IRONWOOD_V1,
            Self::TreeState => WALLET_READ_TREE_STATE_AT_HEIGHT_V1,
            Self::SubtreeRoots => WALLET_READ_SUBTREE_ROOTS_IN_RANGE_V1,
            Self::SubtreeRootsIronwood => WALLET_READ_SUBTREE_ROOTS_IRONWOOD_V1,
            Self::Transaction => WALLET_READ_TRANSACTION_BY_ID_V1,
            Self::TransactionStatus => WALLET_READ_TRANSACTION_STATUS_V1,
            Self::TransactionBytes => WALLET_READ_TRANSACTION_BYTES_V1,
            Self::TransparentAddressUnspentOutputs => WALLET_TRANSPARENT_UNSPENT_OUTPUTS_V1,
            Self::TransparentUnspentOutputTransactionIndex => {
                WALLET_TRANSPARENT_UNSPENT_OUTPUT_TRANSACTION_INDEX_V1
            }
            Self::TransparentAddressHistory => WALLET_TRANSPARENT_HISTORY_V1,
            Self::TransparentOutpointSpendStatus => WALLET_TRANSPARENT_OUTPOINT_SPEND_STATUS_V1,
            Self::ChainEvents => WALLET_CHAIN_EVENTS_V1,
            Self::MempoolSnapshot => WALLET_MEMPOOL_SNAPSHOT_V1,
            Self::MempoolEvents => WALLET_MEMPOOL_EVENTS_V1,
            Self::ChainValuePools => WALLET_READ_CHAIN_VALUE_POOLS_AT_TIP_V1,
            Self::FullBlock => WALLET_READ_FULL_BLOCK_AT_V1,
            Self::FullBlockRange => WALLET_READ_FULL_BLOCK_RANGE_V1,
            Self::NetworkUpgradeActivations => WALLET_READ_NETWORK_UPGRADE_ACTIVATIONS_V1,
            Self::WideCompactBlockRange => WALLET_READ_WIDE_COMPACT_BLOCK_RANGE_V1,
            Self::VisibleTipPin => WALLET_READ_VISIBLE_TIP_PIN_V1,
            Self::CompactNullifierRange => WALLET_READ_COMPACT_NULLIFIER_RANGE_V1,
            Self::StandardFee => WALLET_READ_STANDARD_FEE_V1,
            Self::TransparentAddressBalance => WALLET_TRANSPARENT_ADDRESS_BALANCE_V1,
            Self::TransparentBatchUnspentOutputs => WALLET_TRANSPARENT_BATCH_UNSPENT_OUTPUTS_V1,
            Self::Unknown(capability) => capability,
        }
    }

    #[cfg(feature = "remote")]
    pub(crate) fn from_wire_name(capability: String) -> Self {
        match capability.as_str() {
            WALLET_READ_BLOCK_HEADER_BY_SELECTOR_V1 => Self::BlockHeaderBySelector,
            WALLET_READ_COMPACT_BLOCK_AT_V1 => Self::CompactBlockAt,
            WALLET_READ_LATEST_TREE_STATE_CHECKPOINT_V1 => Self::LatestTreeStateCheckpoint,
            WALLET_BROADCAST_TRANSACTION_V1 => Self::Broadcast,
            WALLET_READ_SERVER_INFO_V1 => Self::ServerInfo,
            WALLET_READ_VISIBLE_TIP_BLOCK_V1 => Self::VisibleTipBlock,
            WALLET_READ_SETTLED_TIP_BLOCK_V1 => Self::SettledTipBlock,
            WALLET_READ_BLOCK_ID_BY_SELECTOR_V1 => Self::BlockIdBySelector,
            WALLET_READ_COMPACT_BLOCK_RANGE_V1 => Self::CompactBlockRange,
            WALLET_READ_COMPACT_BLOCK_IRONWOOD_V1 => Self::CompactBlockIronwood,
            WALLET_READ_TREE_STATE_AT_HEIGHT_V1 => Self::TreeState,
            WALLET_READ_SUBTREE_ROOTS_IN_RANGE_V1 => Self::SubtreeRoots,
            WALLET_READ_SUBTREE_ROOTS_IRONWOOD_V1 => Self::SubtreeRootsIronwood,
            WALLET_READ_TRANSACTION_BY_ID_V1 => Self::Transaction,
            WALLET_READ_TRANSACTION_STATUS_V1 => Self::TransactionStatus,
            WALLET_READ_TRANSACTION_BYTES_V1 => Self::TransactionBytes,
            WALLET_TRANSPARENT_UNSPENT_OUTPUTS_V1 => Self::TransparentAddressUnspentOutputs,
            WALLET_TRANSPARENT_UNSPENT_OUTPUT_TRANSACTION_INDEX_V1 => {
                Self::TransparentUnspentOutputTransactionIndex
            }
            WALLET_TRANSPARENT_HISTORY_V1 => Self::TransparentAddressHistory,
            WALLET_TRANSPARENT_OUTPOINT_SPEND_STATUS_V1 => Self::TransparentOutpointSpendStatus,
            WALLET_CHAIN_EVENTS_V1 => Self::ChainEvents,
            WALLET_MEMPOOL_SNAPSHOT_V1 => Self::MempoolSnapshot,
            WALLET_MEMPOOL_EVENTS_V1 => Self::MempoolEvents,
            WALLET_READ_CHAIN_VALUE_POOLS_AT_TIP_V1 => Self::ChainValuePools,
            WALLET_READ_FULL_BLOCK_AT_V1 => Self::FullBlock,
            WALLET_READ_FULL_BLOCK_RANGE_V1 => Self::FullBlockRange,
            WALLET_READ_NETWORK_UPGRADE_ACTIVATIONS_V1 => Self::NetworkUpgradeActivations,
            WALLET_READ_WIDE_COMPACT_BLOCK_RANGE_V1 => Self::WideCompactBlockRange,
            WALLET_READ_VISIBLE_TIP_PIN_V1 => Self::VisibleTipPin,
            WALLET_READ_COMPACT_NULLIFIER_RANGE_V1 => Self::CompactNullifierRange,
            WALLET_READ_STANDARD_FEE_V1 => Self::StandardFee,
            WALLET_TRANSPARENT_ADDRESS_BALANCE_V1 => Self::TransparentAddressBalance,
            WALLET_TRANSPARENT_BATCH_UNSPENT_OUTPUTS_V1 => Self::TransparentBatchUnspentOutputs,
            _ => Self::Unknown(capability),
        }
    }
}

/// Exact-match capability discovery for a server descriptor.
pub trait CapabilityDescriptor {
    /// Returns true when the descriptor advertises `capability` exactly.
    fn has(&self, capability: &str) -> bool;

    /// Returns true when the descriptor advertises the typed capability.
    fn supports(&self, capability: Capability) -> bool {
        self.has(capability.as_str())
    }
}

#[cfg(all(test, feature = "remote"))]
mod tests {
    use super::*;

    use zinder_proto::{CAPABILITIES, capabilities::CapabilitySurface};

    #[test]
    fn every_wallet_capability_round_trips_as_a_known_variant() {
        for spec in CAPABILITIES
            .iter()
            .filter(|spec| spec.surface == CapabilitySurface::Wallet)
        {
            let capability = Capability::from_wire_name(spec.string.to_owned());
            assert!(
                !matches!(capability, Capability::Unknown(_)),
                "{}",
                spec.string
            );
            assert_eq!(capability.as_str(), spec.string);
        }
    }
}
