//! Client-owned capability vocabulary for the `ChainIndex` and `WalletIndex`
//! services.

use zinder_proto::capabilities::{
    CHAIN_BROADCAST_TRANSACTION_V1, CHAIN_EVENTS_CHAIN_V1, CHAIN_EVENTS_MEMPOOL_V3,
    CHAIN_EVENTS_RESUME_POINT_V1, CHAIN_FOLLOW_BLOCKS_V1, CHAIN_READ_BLOCK_ID_BY_SELECTOR_V1,
    CHAIN_READ_CHAIN_VALUE_POOLS_AT_TIP_V1, CHAIN_READ_COMPACT_BLOCK_IRONWOOD_V2,
    CHAIN_READ_COMPACT_BLOCK_RANGE_V2, CHAIN_READ_COMPACT_BLOCK_RANGE_V3,
    CHAIN_READ_COMPACT_BLOCK_WITNESSES_V1, CHAIN_READ_COMPACT_NULLIFIER_RANGE_V1,
    CHAIN_READ_CONSENSUS_HEADER_V1, CHAIN_READ_DATA_COVERAGE_V1, CHAIN_READ_FULL_BLOCK_AT_V1,
    CHAIN_READ_FULL_BLOCK_RANGE_V1, CHAIN_READ_HISTORY_PROOF_V1,
    CHAIN_READ_NETWORK_UPGRADE_ACTIVATIONS_V1, CHAIN_READ_NETWORK_UPGRADE_SCHEDULE_V1,
    CHAIN_READ_SERVER_INFO_V2, CHAIN_READ_SETTLED_TIP_BLOCK_V1, CHAIN_READ_STANDARD_FEE_V1,
    CHAIN_READ_SUBTREE_ROOTS_IN_RANGE_V1, CHAIN_READ_SUBTREE_ROOTS_IRONWOOD_V1,
    CHAIN_READ_TRANSACTION_BY_ID_V3, CHAIN_READ_TRANSACTION_BYTES_V1,
    CHAIN_READ_TRANSACTION_BYTES_V2, CHAIN_READ_TRANSACTION_STATUS_V1,
    CHAIN_READ_TREE_STATE_AT_HEIGHT_V2, CHAIN_READ_VISIBLE_TIP_BLOCK_V1,
    CHAIN_READ_VISIBLE_TIP_PIN_V1, CHAIN_READ_WIDE_COMPACT_BLOCK_RANGE_V1,
    CHAIN_SNAPSHOT_MEMPOOL_V4, WALLET_ADDRESS_TRANSPARENT_BALANCES_V2,
    WALLET_ADDRESS_TRANSPARENT_BATCH_UNSPENT_OUTPUTS_V2, WALLET_ADDRESS_TRANSPARENT_HISTORY_V2,
    WALLET_ADDRESS_TRANSPARENT_UNSPENT_OUTPUT_TX_INDEX_V1,
    WALLET_ADDRESS_TRANSPARENT_UNSPENT_OUTPUTS_V2, WALLET_EVENTS_TRANSPARENT_ADDRESS_CHAIN_V1,
    WALLET_READ_TRANSPARENT_OUTPOINT_SPEND_STATUS_V2,
};

/// A capability advertised by a Zinder `ChainIndex` or `WalletIndex` endpoint.
///
/// Known variants cover the operations consumers preflight today.
/// [`Self::Unknown`] preserves additive capability strings emitted by a newer
/// server so callers can still perform exact-match discovery.
#[derive(Clone, Debug, Eq, Hash, PartialEq)]
#[non_exhaustive]
pub enum Capability {
    /// Raw transaction broadcast.
    Broadcast,
    /// Endpoint identity and contract metadata.
    ServerInfo,
    /// Visible canonical tip block.
    VisibleTipBlock,
    /// Settled canonical tip block.
    SettledTipBlock,
    /// Canonical block identity resolved by height or hash selector.
    BlockIdBySelector,
    /// Consensus header bytes, including the Equihash solution.
    ConsensusHeader,
    /// ZIP 221 history proofs against a caller-named block.
    HistoryProof,
    /// Complementary transaction digests for authenticated shielded scans.
    CompactBlockWitnesses,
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
    /// Snapshot, through block, and exclusive chain-event resume cursor
    /// captured from one admission, so a plugin can hand off from a snapshot
    /// to the event stream without a gap.
    ChainEventsResumePoint,
    /// Chain-event stream narrowed to transparent addresses, served by
    /// `WalletIndex`.
    TransparentAddressChainEvents,
    /// Compact-block follow stream whose server resolves every fork.
    FollowBlocks,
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
    /// The activation table answered with the chain view of the epoch it was
    /// read from. [`crate::ChainIndex::network_upgrade_schedule`] requires it.
    NetworkUpgradeSchedule,
    /// Descending or pool-filtered compact block ranges.
    CompactBlockScan,
    /// Compact block ranges of any width up to the visible tip in one call.
    WideCompactBlockRange,
    /// Epoch pins by visible tip, which every reader of the network can
    /// check. Pinned reads through [`crate::ChainEpochPin`] require it.
    VisibleTipPin,
    /// Data coverage on every read and the coverage policy in `ServerInfo`.
    /// [`crate::ChainSnapshot::coverage`] states coverage only with it.
    DataCoverage,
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
            Self::Broadcast => CHAIN_BROADCAST_TRANSACTION_V1,
            Self::ServerInfo => CHAIN_READ_SERVER_INFO_V2,
            Self::VisibleTipBlock => CHAIN_READ_VISIBLE_TIP_BLOCK_V1,
            Self::SettledTipBlock => CHAIN_READ_SETTLED_TIP_BLOCK_V1,
            Self::BlockIdBySelector => CHAIN_READ_BLOCK_ID_BY_SELECTOR_V1,
            Self::CompactBlockRange => CHAIN_READ_COMPACT_BLOCK_RANGE_V2,
            Self::CompactBlockIronwood => CHAIN_READ_COMPACT_BLOCK_IRONWOOD_V2,
            Self::ConsensusHeader => CHAIN_READ_CONSENSUS_HEADER_V1,
            Self::HistoryProof => CHAIN_READ_HISTORY_PROOF_V1,
            Self::CompactBlockWitnesses => CHAIN_READ_COMPACT_BLOCK_WITNESSES_V1,
            Self::TreeState => CHAIN_READ_TREE_STATE_AT_HEIGHT_V2,
            Self::SubtreeRoots => CHAIN_READ_SUBTREE_ROOTS_IN_RANGE_V1,
            Self::SubtreeRootsIronwood => CHAIN_READ_SUBTREE_ROOTS_IRONWOOD_V1,
            Self::Transaction => CHAIN_READ_TRANSACTION_BY_ID_V3,
            Self::TransactionStatus => CHAIN_READ_TRANSACTION_STATUS_V1,
            Self::TransactionBytes => CHAIN_READ_TRANSACTION_BYTES_V2,
            Self::TransactionBytesForProcessLifetime => CHAIN_READ_TRANSACTION_BYTES_V1,
            Self::TransparentAddressUnspentOutputs => WALLET_ADDRESS_TRANSPARENT_UNSPENT_OUTPUTS_V2,
            Self::TransparentUnspentOutputTxIndex => {
                WALLET_ADDRESS_TRANSPARENT_UNSPENT_OUTPUT_TX_INDEX_V1
            }
            Self::TransparentAddressHistory => WALLET_ADDRESS_TRANSPARENT_HISTORY_V2,
            Self::TransparentOutpointSpendStatus => {
                WALLET_READ_TRANSPARENT_OUTPOINT_SPEND_STATUS_V2
            }
            Self::ChainEvents => CHAIN_EVENTS_CHAIN_V1,
            Self::ChainEventsResumePoint => CHAIN_EVENTS_RESUME_POINT_V1,
            Self::TransparentAddressChainEvents => WALLET_EVENTS_TRANSPARENT_ADDRESS_CHAIN_V1,
            Self::FollowBlocks => CHAIN_FOLLOW_BLOCKS_V1,
            Self::MempoolSnapshot => CHAIN_SNAPSHOT_MEMPOOL_V4,
            Self::MempoolEvents => CHAIN_EVENTS_MEMPOOL_V3,
            Self::ChainValuePools => CHAIN_READ_CHAIN_VALUE_POOLS_AT_TIP_V1,
            Self::FullBlock => CHAIN_READ_FULL_BLOCK_AT_V1,
            Self::FullBlockRange => CHAIN_READ_FULL_BLOCK_RANGE_V1,
            Self::NetworkUpgradeActivations => CHAIN_READ_NETWORK_UPGRADE_ACTIVATIONS_V1,
            Self::NetworkUpgradeSchedule => CHAIN_READ_NETWORK_UPGRADE_SCHEDULE_V1,
            Self::CompactBlockScan => CHAIN_READ_COMPACT_BLOCK_RANGE_V3,
            Self::WideCompactBlockRange => CHAIN_READ_WIDE_COMPACT_BLOCK_RANGE_V1,
            Self::VisibleTipPin => CHAIN_READ_VISIBLE_TIP_PIN_V1,
            Self::DataCoverage => CHAIN_READ_DATA_COVERAGE_V1,
            Self::CompactNullifierRange => CHAIN_READ_COMPACT_NULLIFIER_RANGE_V1,
            Self::StandardFee => CHAIN_READ_STANDARD_FEE_V1,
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
            CHAIN_BROADCAST_TRANSACTION_V1 => Self::Broadcast,
            CHAIN_READ_SERVER_INFO_V2 => Self::ServerInfo,
            CHAIN_READ_VISIBLE_TIP_BLOCK_V1 => Self::VisibleTipBlock,
            CHAIN_READ_SETTLED_TIP_BLOCK_V1 => Self::SettledTipBlock,
            CHAIN_READ_BLOCK_ID_BY_SELECTOR_V1 => Self::BlockIdBySelector,
            CHAIN_READ_COMPACT_BLOCK_RANGE_V2 => Self::CompactBlockRange,
            CHAIN_READ_COMPACT_BLOCK_IRONWOOD_V2 => Self::CompactBlockIronwood,
            CHAIN_READ_CONSENSUS_HEADER_V1 => Self::ConsensusHeader,
            CHAIN_READ_HISTORY_PROOF_V1 => Self::HistoryProof,
            CHAIN_READ_COMPACT_BLOCK_WITNESSES_V1 => Self::CompactBlockWitnesses,
            CHAIN_READ_TREE_STATE_AT_HEIGHT_V2 => Self::TreeState,
            CHAIN_READ_SUBTREE_ROOTS_IN_RANGE_V1 => Self::SubtreeRoots,
            CHAIN_READ_SUBTREE_ROOTS_IRONWOOD_V1 => Self::SubtreeRootsIronwood,
            CHAIN_READ_TRANSACTION_BY_ID_V3 => Self::Transaction,
            CHAIN_READ_TRANSACTION_STATUS_V1 => Self::TransactionStatus,
            CHAIN_READ_TRANSACTION_BYTES_V2 => Self::TransactionBytes,
            CHAIN_READ_TRANSACTION_BYTES_V1 => Self::TransactionBytesForProcessLifetime,
            WALLET_ADDRESS_TRANSPARENT_UNSPENT_OUTPUTS_V2 => Self::TransparentAddressUnspentOutputs,
            WALLET_ADDRESS_TRANSPARENT_UNSPENT_OUTPUT_TX_INDEX_V1 => {
                Self::TransparentUnspentOutputTxIndex
            }
            WALLET_ADDRESS_TRANSPARENT_HISTORY_V2 => Self::TransparentAddressHistory,
            WALLET_READ_TRANSPARENT_OUTPOINT_SPEND_STATUS_V2 => {
                Self::TransparentOutpointSpendStatus
            }
            CHAIN_EVENTS_CHAIN_V1 => Self::ChainEvents,
            CHAIN_EVENTS_RESUME_POINT_V1 => Self::ChainEventsResumePoint,
            WALLET_EVENTS_TRANSPARENT_ADDRESS_CHAIN_V1 => Self::TransparentAddressChainEvents,
            CHAIN_FOLLOW_BLOCKS_V1 => Self::FollowBlocks,
            CHAIN_SNAPSHOT_MEMPOOL_V4 => Self::MempoolSnapshot,
            CHAIN_EVENTS_MEMPOOL_V3 => Self::MempoolEvents,
            CHAIN_READ_CHAIN_VALUE_POOLS_AT_TIP_V1 => Self::ChainValuePools,
            CHAIN_READ_FULL_BLOCK_AT_V1 => Self::FullBlock,
            CHAIN_READ_FULL_BLOCK_RANGE_V1 => Self::FullBlockRange,
            CHAIN_READ_NETWORK_UPGRADE_ACTIVATIONS_V1 => Self::NetworkUpgradeActivations,
            CHAIN_READ_NETWORK_UPGRADE_SCHEDULE_V1 => Self::NetworkUpgradeSchedule,
            CHAIN_READ_COMPACT_BLOCK_RANGE_V3 => Self::CompactBlockScan,
            CHAIN_READ_WIDE_COMPACT_BLOCK_RANGE_V1 => Self::WideCompactBlockRange,
            CHAIN_READ_VISIBLE_TIP_PIN_V1 => Self::VisibleTipPin,
            CHAIN_READ_DATA_COVERAGE_V1 => Self::DataCoverage,
            CHAIN_READ_COMPACT_NULLIFIER_RANGE_V1 => Self::CompactNullifierRange,
            CHAIN_READ_STANDARD_FEE_V1 => Self::StandardFee,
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
                CHAIN_READ_TRANSACTION_BYTES_V2,
                Capability::TransactionBytes,
            ),
            (
                CHAIN_READ_TRANSACTION_BYTES_V1,
                Capability::TransactionBytesForProcessLifetime,
            ),
        ] {
            let parsed = Capability::from_wire_name(wire_name.to_owned());
            assert_eq!(parsed, expected);
            assert_eq!(parsed.as_str(), wire_name);
        }
    }
}
