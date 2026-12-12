//! Client-owned wallet capability vocabulary.

use zinder_proto::capabilities::{
    WALLET_ADDRESS_TRANSPARENT_BALANCES_V2, WALLET_ADDRESS_TRANSPARENT_BATCH_UNSPENT_OUTPUTS_V2,
    WALLET_ADDRESS_TRANSPARENT_HISTORY_V2, WALLET_ADDRESS_TRANSPARENT_UNSPENT_OUTPUT_TX_INDEX_V1,
    WALLET_ADDRESS_TRANSPARENT_UNSPENT_OUTPUTS_V2, WALLET_BROADCAST_TRANSACTION_V1,
    WALLET_EVENTS_CHAIN_V1, WALLET_EVENTS_MEMPOOL_V3, WALLET_READ_BLOCK_ID_BY_SELECTOR_V1,
    WALLET_READ_CHAIN_VALUE_POOLS_AT_TIP_V1, WALLET_READ_COMPACT_BLOCK_IRONWOOD_V2,
    WALLET_READ_COMPACT_BLOCK_RANGE_V2, WALLET_READ_COMPACT_BLOCK_RANGE_V3,
    WALLET_READ_COMPACT_NULLIFIER_RANGE_V1, WALLET_READ_FULL_BLOCK_AT_V1,
    WALLET_READ_FULL_BLOCK_RANGE_V1, WALLET_READ_NETWORK_UPGRADE_ACTIVATIONS_V1,
    WALLET_READ_SERVER_INFO_V2, WALLET_READ_SETTLED_TIP_BLOCK_V1, WALLET_READ_STANDARD_FEE_V1,
    WALLET_READ_SUBTREE_ROOTS_IN_RANGE_V1, WALLET_READ_SUBTREE_ROOTS_IRONWOOD_V1,
    WALLET_READ_TRANSACTION_BY_ID_V3, WALLET_READ_TRANSACTION_BYTES_V1,
    WALLET_READ_TRANSACTION_BYTES_V2, WALLET_READ_TRANSACTION_STATUS_V1,
    WALLET_READ_TRANSPARENT_OUTPOINT_SPEND_STATUS_V2, WALLET_READ_TREE_STATE_AT_HEIGHT_V2,
    WALLET_READ_VISIBLE_TIP_BLOCK_V1, WALLET_READ_VISIBLE_TIP_PIN_V1,
    WALLET_READ_WIDE_COMPACT_BLOCK_RANGE_V1, WALLET_SNAPSHOT_MEMPOOL_V4,
};

/// A wallet-plane capability advertised by a Zinder endpoint.
///
/// Known variants cover the operations consumers preflight today.
/// [`Self::Unknown`] preserves additive capability strings emitted by a newer
/// server so callers can still perform exact-match discovery.
#[derive(Clone, Debug, Eq, Hash, PartialEq)]
#[non_exhaustive]
pub enum Capability {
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
    /// Stream of compact blocks over a bounded range.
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
    /// server runs. Require it when you read it from `ServerInfo` per
    /// request. To check once and rely on bytes for the rest of the process,
    /// require [`Self::TransactionBytesForProcessLifetime`] instead.
    TransactionBytes,
    /// Raw bytes for every mined transaction on [`Self::Transaction`] for the
    /// life of the server process.
    ///
    /// Only a store that retains every transaction body advertises this, and
    /// always together with [`Self::TransactionBytes`]. Require it when the
    /// client checks capabilities once and caches the answer for its process
    /// lifetime, such as a wallet backend that preflights an archive store at
    /// startup.
    TransactionBytesForProcessLifetime,
    /// Transparent unspent outputs for one address.
    TransparentAddressUnspentOutputs,
    /// Position of the creating transaction inside its block on every
    /// transparent unspent output, which tells a coinbase output (position 0)
    /// from any other.
    TransparentUnspentOutputTxIndex,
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
    /// Descending or pool-filtered compact block ranges.
    CompactBlockScan,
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
    TransparentAddressBalances,
    /// Unspent outputs across a batch of transparent addresses.
    TransparentAddressesUnspentOutputs,
    /// Additive capability emitted by a newer server.
    Unknown(String),
}

impl Capability {
    /// Returns the exact wire string advertised by the server.
    #[must_use]
    pub fn as_str(&self) -> &str {
        match self {
            Self::Broadcast => WALLET_BROADCAST_TRANSACTION_V1,
            Self::ServerInfo => WALLET_READ_SERVER_INFO_V2,
            Self::VisibleTipBlock => WALLET_READ_VISIBLE_TIP_BLOCK_V1,
            Self::SettledTipBlock => WALLET_READ_SETTLED_TIP_BLOCK_V1,
            Self::BlockIdBySelector => WALLET_READ_BLOCK_ID_BY_SELECTOR_V1,
            Self::CompactBlockRange => WALLET_READ_COMPACT_BLOCK_RANGE_V2,
            Self::CompactBlockIronwood => WALLET_READ_COMPACT_BLOCK_IRONWOOD_V2,
            Self::TreeState => WALLET_READ_TREE_STATE_AT_HEIGHT_V2,
            Self::SubtreeRoots => WALLET_READ_SUBTREE_ROOTS_IN_RANGE_V1,
            Self::SubtreeRootsIronwood => WALLET_READ_SUBTREE_ROOTS_IRONWOOD_V1,
            Self::Transaction => WALLET_READ_TRANSACTION_BY_ID_V3,
            Self::TransactionStatus => WALLET_READ_TRANSACTION_STATUS_V1,
            Self::TransactionBytes => WALLET_READ_TRANSACTION_BYTES_V2,
            Self::TransactionBytesForProcessLifetime => WALLET_READ_TRANSACTION_BYTES_V1,
            Self::TransparentAddressUnspentOutputs => WALLET_ADDRESS_TRANSPARENT_UNSPENT_OUTPUTS_V2,
            Self::TransparentUnspentOutputTxIndex => {
                WALLET_ADDRESS_TRANSPARENT_UNSPENT_OUTPUT_TX_INDEX_V1
            }
            Self::TransparentAddressHistory => WALLET_ADDRESS_TRANSPARENT_HISTORY_V2,
            Self::TransparentOutpointSpendStatus => {
                WALLET_READ_TRANSPARENT_OUTPOINT_SPEND_STATUS_V2
            }
            Self::ChainEvents => WALLET_EVENTS_CHAIN_V1,
            Self::MempoolSnapshot => WALLET_SNAPSHOT_MEMPOOL_V4,
            Self::MempoolEvents => WALLET_EVENTS_MEMPOOL_V3,
            Self::ChainValuePools => WALLET_READ_CHAIN_VALUE_POOLS_AT_TIP_V1,
            Self::FullBlock => WALLET_READ_FULL_BLOCK_AT_V1,
            Self::FullBlockRange => WALLET_READ_FULL_BLOCK_RANGE_V1,
            Self::NetworkUpgradeActivations => WALLET_READ_NETWORK_UPGRADE_ACTIVATIONS_V1,
            Self::CompactBlockScan => WALLET_READ_COMPACT_BLOCK_RANGE_V3,
            Self::WideCompactBlockRange => WALLET_READ_WIDE_COMPACT_BLOCK_RANGE_V1,
            Self::VisibleTipPin => WALLET_READ_VISIBLE_TIP_PIN_V1,
            Self::CompactNullifierRange => WALLET_READ_COMPACT_NULLIFIER_RANGE_V1,
            Self::StandardFee => WALLET_READ_STANDARD_FEE_V1,
            Self::TransparentAddressBalances => WALLET_ADDRESS_TRANSPARENT_BALANCES_V2,
            Self::TransparentAddressesUnspentOutputs => {
                WALLET_ADDRESS_TRANSPARENT_BATCH_UNSPENT_OUTPUTS_V2
            }
            Self::Unknown(capability) => capability,
        }
    }

    #[cfg(feature = "remote")]
    pub(crate) fn from_wire_name(capability: String) -> Self {
        match capability.as_str() {
            WALLET_BROADCAST_TRANSACTION_V1 => Self::Broadcast,
            WALLET_READ_SERVER_INFO_V2 => Self::ServerInfo,
            WALLET_READ_VISIBLE_TIP_BLOCK_V1 => Self::VisibleTipBlock,
            WALLET_READ_SETTLED_TIP_BLOCK_V1 => Self::SettledTipBlock,
            WALLET_READ_BLOCK_ID_BY_SELECTOR_V1 => Self::BlockIdBySelector,
            WALLET_READ_COMPACT_BLOCK_RANGE_V2 => Self::CompactBlockRange,
            WALLET_READ_COMPACT_BLOCK_IRONWOOD_V2 => Self::CompactBlockIronwood,
            WALLET_READ_TREE_STATE_AT_HEIGHT_V2 => Self::TreeState,
            WALLET_READ_SUBTREE_ROOTS_IN_RANGE_V1 => Self::SubtreeRoots,
            WALLET_READ_SUBTREE_ROOTS_IRONWOOD_V1 => Self::SubtreeRootsIronwood,
            WALLET_READ_TRANSACTION_BY_ID_V3 => Self::Transaction,
            WALLET_READ_TRANSACTION_STATUS_V1 => Self::TransactionStatus,
            WALLET_READ_TRANSACTION_BYTES_V2 => Self::TransactionBytes,
            WALLET_READ_TRANSACTION_BYTES_V1 => Self::TransactionBytesForProcessLifetime,
            WALLET_ADDRESS_TRANSPARENT_UNSPENT_OUTPUTS_V2 => Self::TransparentAddressUnspentOutputs,
            WALLET_ADDRESS_TRANSPARENT_UNSPENT_OUTPUT_TX_INDEX_V1 => {
                Self::TransparentUnspentOutputTxIndex
            }
            WALLET_ADDRESS_TRANSPARENT_HISTORY_V2 => Self::TransparentAddressHistory,
            WALLET_READ_TRANSPARENT_OUTPOINT_SPEND_STATUS_V2 => {
                Self::TransparentOutpointSpendStatus
            }
            WALLET_EVENTS_CHAIN_V1 => Self::ChainEvents,
            WALLET_SNAPSHOT_MEMPOOL_V4 => Self::MempoolSnapshot,
            WALLET_EVENTS_MEMPOOL_V3 => Self::MempoolEvents,
            WALLET_READ_CHAIN_VALUE_POOLS_AT_TIP_V1 => Self::ChainValuePools,
            WALLET_READ_FULL_BLOCK_AT_V1 => Self::FullBlock,
            WALLET_READ_FULL_BLOCK_RANGE_V1 => Self::FullBlockRange,
            WALLET_READ_NETWORK_UPGRADE_ACTIVATIONS_V1 => Self::NetworkUpgradeActivations,
            WALLET_READ_COMPACT_BLOCK_RANGE_V3 => Self::CompactBlockScan,
            WALLET_READ_WIDE_COMPACT_BLOCK_RANGE_V1 => Self::WideCompactBlockRange,
            WALLET_READ_VISIBLE_TIP_PIN_V1 => Self::VisibleTipPin,
            WALLET_READ_COMPACT_NULLIFIER_RANGE_V1 => Self::CompactNullifierRange,
            WALLET_READ_STANDARD_FEE_V1 => Self::StandardFee,
            WALLET_ADDRESS_TRANSPARENT_BALANCES_V2 => Self::TransparentAddressBalances,
            WALLET_ADDRESS_TRANSPARENT_BATCH_UNSPENT_OUTPUTS_V2 => {
                Self::TransparentAddressesUnspentOutputs
            }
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

    #[test]
    fn transaction_bytes_strings_parse_to_typed_variants_and_back() {
        for (wire_name, expected) in [
            (
                WALLET_READ_TRANSACTION_BYTES_V2,
                Capability::TransactionBytes,
            ),
            (
                WALLET_READ_TRANSACTION_BYTES_V1,
                Capability::TransactionBytesForProcessLifetime,
            ),
        ] {
            let parsed = Capability::from_wire_name(wire_name.to_owned());
            assert_eq!(parsed, expected);
            assert_eq!(parsed.as_str(), wire_name);
        }
    }
}
