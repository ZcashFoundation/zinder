//! Immutable native capability evidence owned by an admitted wallet query.

use std::sync::{
    Arc,
    atomic::{AtomicBool, Ordering},
};

use zinder_proto::capabilities::{self, CAPABILITIES, CapabilitySpec, CapabilitySurface};
use zinder_source::{NodeCapabilities, NodeCapability};
use zinder_store::RawBlobRetention;

use crate::AdmittedIngestControl;

/// Native capability set for one admitted wallet endpoint.
///
/// Callers can inspect this value, but cannot construct it from arbitrary
/// strings or mutate it after query composition. The private constructors
/// below bind every claim to the concrete query implementation and its
/// admitted storage or upstream evidence.
///
/// Every claim is fixed at composition except
/// `chain.read.transaction_bytes_v1` for a store without transaction bodies,
/// which follows the current evidence that the node supplying those bodies
/// is a verified archive.
#[derive(Clone, Debug)]
pub struct NativeWalletEndpointCapabilities {
    ordered: Arc<[&'static str]>,
    forwarded_transaction_bytes: Option<Arc<AtomicBool>>,
    /// Whether a node endpoint, once installed, answers
    /// `chain.read.chain_value_pools_at_tip_v1` because the writer does not.
    node_reads_chain_value_pools: bool,
}

impl PartialEq for NativeWalletEndpointCapabilities {
    /// Two sets are equal when they make the same fixed claims and follow the
    /// same evidence, or, when their evidence differs, when one snapshot of
    /// each agrees. A set always equals itself, whatever its evidence does
    /// between reads.
    fn eq(&self, other: &Self) -> bool {
        if self.ordered != other.ordered {
            return false;
        }
        match (
            &self.forwarded_transaction_bytes,
            &other.forwarded_transaction_bytes,
        ) {
            (None, None) => true,
            (Some(own), Some(theirs)) if Arc::ptr_eq(own, theirs) => true,
            (own, theirs) => {
                let snapshot = |evidence: &Option<Arc<AtomicBool>>| {
                    evidence
                        .as_ref()
                        .is_some_and(|evidence| evidence.load(Ordering::Acquire))
                };
                snapshot(own) == snapshot(theirs)
            }
        }
    }
}

impl Eq for NativeWalletEndpointCapabilities {}

impl NativeWalletEndpointCapabilities {
    /// Returns whether this endpoint supports `capability` now.
    #[must_use]
    pub fn contains(&self, capability: &str) -> bool {
        self.ordered.contains(&capability)
            || (capability == capabilities::CHAIN_READ_TRANSACTION_BYTES_V1
                && self.forwards_archive_transaction_bytes())
    }

    /// Iterates the capability identifiers supported now, in stable registry
    /// order.
    pub fn iter(&self) -> impl ExactSizeIterator<Item = &'static str> + '_ {
        self.current().into_iter()
    }

    /// Returns the identifiers supported now, for an operational discovery
    /// surface that reports a snapshot.
    #[must_use]
    pub fn shared_identifiers(&self) -> Arc<[&'static str]> {
        if self.forwarded_transaction_bytes.is_none() {
            return Arc::clone(&self.ordered);
        }
        self.current().into()
    }

    fn forwards_archive_transaction_bytes(&self) -> bool {
        self.forwarded_transaction_bytes
            .as_ref()
            .is_some_and(|evidence| evidence.load(Ordering::Acquire))
    }

    fn current(&self) -> Vec<&'static str> {
        if !self.forwards_archive_transaction_bytes() {
            return self.ordered.to_vec();
        }
        native_index_capabilities()
            .map(|spec| spec.string)
            .filter(|capability| self.contains(capability))
            .collect()
    }

    /// Derives the storage capabilities implemented by the shared exact-pair
    /// query.
    pub(crate) fn for_wallet_serving_pair(raw_blob_retention: RawBlobRetention) -> Self {
        Self::from_predicate(|capability| {
            Self::wallet_serving_pair_supports(capability, raw_blob_retention)
        })
    }

    /// Derives the storage capabilities of a query over
    /// [canonical-only](crate::WalletServingReadPair::canonical_only) pairs,
    /// which serves `ChainIndex` and no `WalletIndex` method.
    ///
    /// Transaction lookup and mempool reads need a live mempool, which this
    /// query does not have, so they are not advertised.
    pub(crate) fn for_chain_index(raw_blob_retention: RawBlobRetention) -> Self {
        Self::chain_index_from_predicate(|capability| {
            Self::wallet_serving_pair_supports(capability, raw_blob_retention)
        })
    }

    /// Derives the capabilities of a `ChainIndex` query over `PostgreSQL`
    /// storage, which also reads the live mempool from the writer's mempool
    /// tables.
    ///
    /// The `PostgreSQL` writer publishes no chain value pools, so a node
    /// endpoint the query broadcasts through also answers them.
    pub(crate) fn for_postgres_chain_index(raw_blob_retention: RawBlobRetention) -> Self {
        Self {
            node_reads_chain_value_pools: true,
            ..Self::chain_index_from_predicate(|capability| {
                Self::wallet_serving_pair_supports(capability, raw_blob_retention)
                    || Self::live_mempool_supports(capability, raw_blob_retention)
            })
        }
    }

    /// Derives the capabilities of a `ChainIndex` and `WalletIndex` query over
    /// `PostgreSQL` storage, which pairs historical canonical snapshots with a
    /// `PostgreSQL` wallet projection and reads the live mempool from the
    /// writer's mempool tables.
    ///
    /// The `PostgreSQL` writer publishes no chain value pools, so a node
    /// endpoint the query broadcasts through also answers them.
    pub(crate) fn for_postgres_wallet_index(raw_blob_retention: RawBlobRetention) -> Self {
        Self {
            node_reads_chain_value_pools: true,
            ..Self::from_predicate(|capability| {
                Self::wallet_serving_pair_supports(capability, raw_blob_retention)
                    || Self::live_mempool_supports(capability, raw_blob_retention)
            })
        }
    }

    /// Derives the capabilities of an in-process `ChainIndex` query backed by
    /// the live mempool owner inside the same OS process.
    pub(crate) fn for_in_process_chain_index(raw_blob_retention: RawBlobRetention) -> Self {
        Self::for_postgres_chain_index(raw_blob_retention)
    }

    /// Derives the capabilities of an in-process `ChainIndex` and `WalletIndex`
    /// query backed by the live mempool owner inside the same OS process.
    pub(crate) fn for_in_process_wallet_index(raw_blob_retention: RawBlobRetention) -> Self {
        Self::for_postgres_wallet_index(raw_blob_retention)
    }

    /// Drops `FollowBlocks` from an endpoint whose canonical reader issues no
    /// follow checkpoints, so the endpoint never advertises a stream it
    /// refuses.
    pub(crate) fn with_follow_checkpoints(self, issues_checkpoints: bool) -> Self {
        if issues_checkpoints {
            return self;
        }
        Self {
            ordered: self
                .ordered
                .iter()
                .copied()
                .filter(|capability| *capability != capabilities::CHAIN_FOLLOW_BLOCKS_V1)
                .collect::<Vec<_>>()
                .into(),
            ..self
        }
    }

    pub(crate) fn with_light_client_proofs(self, enabled: bool) -> Self {
        if !enabled {
            return self;
        }
        let full_blocks = self
            .ordered
            .contains(&capabilities::CHAIN_READ_FULL_BLOCK_RANGE_V1);
        let ordered = native_index_capabilities()
            .filter(|spec| {
                self.ordered.contains(&spec.string)
                    || (full_blocks
                        && matches!(
                            spec.policy,
                            capabilities::AdvertisePolicy::RequiresProofsAndBlockBlobs
                        ))
                    || matches!(
                        spec.policy,
                        capabilities::AdvertisePolicy::RequiresLightClientProofs
                    )
            })
            .map(|spec| spec.string)
            .collect::<Vec<_>>()
            .into();
        Self { ordered, ..self }
    }

    /// Adds transaction broadcast and the standard fee for a query with a
    /// configured node endpoint, and chain value pools for a query whose
    /// writer does not publish them.
    ///
    /// Broadcast is advertised from configuration, so the set stays fixed for
    /// the life of the process even though the endpoint is verified only on
    /// first contact; until then each broadcast fails on its own.
    pub(crate) fn with_node_broadcast(&self) -> Self {
        Self {
            forwarded_transaction_bytes: self.forwarded_transaction_bytes.clone(),
            node_reads_chain_value_pools: self.node_reads_chain_value_pools,
            ..Self::from_predicate(|capability| {
                matches!(
                    capability,
                    capabilities::CHAIN_BROADCAST_TRANSACTION_V1
                        | capabilities::CHAIN_READ_STANDARD_FEE_V1
                ) || (self.node_reads_chain_value_pools
                    && capability == capabilities::CHAIN_READ_CHAIN_VALUE_POOLS_AT_TIP_V1)
                    || self.ordered.contains(&capability)
            })
        }
    }

    /// Advertises transaction bytes the store omits while `archive_evidence`
    /// holds, for an endpoint that serves transaction lookup.
    ///
    /// The flag belongs to the byte provider, which sets it only while its
    /// node passes verification against the served chain and reports archive
    /// storage.
    pub(crate) fn with_forwarded_transaction_bytes(
        &self,
        archive_evidence: Arc<AtomicBool>,
    ) -> Self {
        Self {
            ordered: Arc::clone(&self.ordered),
            forwarded_transaction_bytes: (self
                .ordered
                .contains(&capabilities::CHAIN_READ_TRANSACTION_BY_ID_V1)
                && !self
                    .ordered
                    .contains(&capabilities::CHAIN_READ_TRANSACTION_BYTES_V1))
            .then_some(archive_evidence),
            node_reads_chain_value_pools: self.node_reads_chain_value_pools,
        }
    }

    /// Derives the native endpoint contract after its ingest control is admitted.
    ///
    /// The shared exact-pair query does not require this native-only dependency.
    /// Its admitted type state is supplied only by the native composition root.
    pub(crate) fn for_admitted_native_wallet_query(
        raw_blob_retention: RawBlobRetention,
        ingest_control: &AdmittedIngestControl,
    ) -> Self {
        Self::from_predicate(|capability| {
            let served_by_ingest_control = match capability {
                capabilities::CHAIN_SNAPSHOT_MEMPOOL_V1 => {
                    capabilities::INGEST_CONTROL_MEMPOOL_SNAPSHOT_V1
                }
                capabilities::CHAIN_EVENTS_MEMPOOL_V1 => {
                    capabilities::INGEST_CONTROL_MEMPOOL_EVENTS_V1
                }
                _ => capabilities::INGEST_CONTROL_MEMPOOL_TRANSACTION_V1,
            };
            Self::wallet_serving_pair_supports(capability, raw_blob_retention)
                || (Self::live_mempool_supports(capability, raw_blob_retention)
                    && ingest_control.supports(served_by_ingest_control))
                || (capability == capabilities::CHAIN_READ_CHAIN_VALUE_POOLS_AT_TIP_V1
                    && ingest_control
                        .supports(capabilities::INGEST_CONTROL_CHAIN_VALUE_POOLS_AT_TIP_V1))
        })
    }

    /// Returns whether a query whose live mempool serves transaction lookups,
    /// snapshots, and events supports `capability` through it.
    fn live_mempool_supports(capability: &str, raw_blob_retention: RawBlobRetention) -> bool {
        matches!(
            capability,
            capabilities::CHAIN_READ_TRANSACTION_BY_ID_V1
                | capabilities::CHAIN_READ_TRANSACTION_STATUS_V1
                | capabilities::CHAIN_SNAPSHOT_MEMPOOL_V1
                | capabilities::CHAIN_EVENTS_MEMPOOL_V1
        ) || (capability == capabilities::CHAIN_READ_TRANSACTION_BYTES_V1
            && raw_blob_retention.retains_transaction_blobs())
    }

    fn wallet_serving_pair_supports(
        capability: &str,
        raw_blob_retention: RawBlobRetention,
    ) -> bool {
        let implemented_without_optional_evidence = matches!(
            capability,
            capabilities::CHAIN_READ_VISIBLE_TIP_BLOCK_V1
                | capabilities::CHAIN_READ_SETTLED_TIP_BLOCK_V1
                | capabilities::CHAIN_READ_BLOCK_ID_BY_SELECTOR_V1
                | capabilities::CHAIN_READ_BLOCK_HEADER_BY_SELECTOR_V1
                | capabilities::CHAIN_READ_COMPACT_BLOCK_AT_V1
                | capabilities::CHAIN_READ_COMPACT_BLOCK_RANGE_V1
                | capabilities::CHAIN_READ_WIDE_COMPACT_BLOCK_RANGE_V1
                | capabilities::CHAIN_READ_VISIBLE_TIP_PIN_V1
                | capabilities::CHAIN_READ_DATA_COVERAGE_V1
                | capabilities::CHAIN_READ_COMPACT_NULLIFIER_RANGE_V1
                | capabilities::CHAIN_READ_COMPACT_BLOCK_IRONWOOD_V1
                | capabilities::CHAIN_READ_TREE_STATE_AT_HEIGHT_V1
                | capabilities::CHAIN_READ_LATEST_TREE_STATE_CHECKPOINT_V1
                | capabilities::CHAIN_READ_SUBTREE_ROOTS_IN_RANGE_V1
                | capabilities::CHAIN_READ_SUBTREE_ROOTS_IRONWOOD_V1
                | capabilities::CHAIN_READ_SERVER_INFO_V1
                | capabilities::CHAIN_READ_NETWORK_UPGRADE_ACTIVATIONS_V1
                | capabilities::CHAIN_READ_NETWORK_UPGRADE_SCHEDULE_V1
                | capabilities::CHAIN_EVENTS_CHAIN_V1
                | capabilities::CHAIN_EVENTS_RESUME_POINT_V1
                | capabilities::CHAIN_FOLLOW_BLOCKS_V1
                | capabilities::WALLET_ADDRESS_TRANSPARENT_UNSPENT_OUTPUTS_V1
                | capabilities::WALLET_ADDRESS_TRANSPARENT_UNSPENT_OUTPUT_TX_INDEX_V1
                | capabilities::WALLET_ADDRESS_TRANSPARENT_BATCH_UNSPENT_OUTPUTS_V1
                | capabilities::WALLET_ADDRESS_TRANSPARENT_BALANCES_V1
                | capabilities::WALLET_ADDRESS_TRANSPARENT_HISTORY_V1
                | capabilities::WALLET_READ_TRANSPARENT_OUTPOINT_SPEND_STATUS_V1
                | capabilities::WALLET_EVENTS_TRANSPARENT_ADDRESS_CHAIN_V1
        );
        implemented_without_optional_evidence
            || (matches!(
                capability,
                capabilities::CHAIN_READ_FULL_BLOCK_AT_V1
                    | capabilities::CHAIN_READ_FULL_BLOCK_RANGE_V1
            ) && raw_blob_retention.retains_block_blobs())
    }

    fn chain_index_from_predicate(mut is_supported: impl FnMut(&str) -> bool) -> Self {
        let ordered = capabilities::capabilities_for_surface(CapabilitySurface::Chain)
            .map(|spec| spec.string)
            .filter(|capability| is_supported(capability))
            .collect::<Vec<_>>()
            .into();
        Self {
            ordered,
            forwarded_transaction_bytes: None,
            node_reads_chain_value_pools: false,
        }
    }

    fn from_predicate(mut is_supported: impl FnMut(&str) -> bool) -> Self {
        let ordered = native_index_capabilities()
            .map(|spec| spec.string)
            .filter(|capability| is_supported(capability))
            .collect::<Vec<_>>()
            .into();
        Self {
            ordered,
            forwarded_transaction_bytes: None,
            node_reads_chain_value_pools: false,
        }
    }
}

/// The `ChainIndex` and `WalletIndex` capability rows, which one native query
/// listener advertises together, in registry order.
fn native_index_capabilities() -> impl Iterator<Item = &'static CapabilitySpec> {
    CAPABILITIES.iter().filter(|spec| {
        matches!(
            spec.surface,
            CapabilitySurface::Chain | CapabilitySurface::Wallet
        )
    })
}

/// Diagnostic snapshot of the node endpoint a query broadcasts through,
/// captured when the endpoint passed first-contact verification.
#[derive(Clone, Debug, Default, Eq, PartialEq)]
pub struct UpstreamNodeCapabilities {
    /// Node-reported semantic version when available.
    pub version: Option<String>,
    capabilities: Arc<[&'static str]>,
}

impl UpstreamNodeCapabilities {
    /// Captures stable diagnostic names from the verifying source probe.
    pub(crate) fn from_probed(node_capabilities: NodeCapabilities) -> Self {
        Self {
            version: None,
            capabilities: node_capabilities
                .iter()
                .map(NodeCapability::name)
                .collect::<Vec<_>>()
                .into(),
        }
    }

    pub(crate) fn names(&self) -> impl Iterator<Item = &'static str> + '_ {
        self.capabilities.iter().copied()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn postgres_wallet_index_advertises_wallet_and_chain_surfaces() {
        let chain_only =
            NativeWalletEndpointCapabilities::for_postgres_chain_index(RawBlobRetention::None);
        let wallet_enabled =
            NativeWalletEndpointCapabilities::for_postgres_wallet_index(RawBlobRetention::None);

        for spec in capabilities::capabilities_for_surface(CapabilitySurface::Wallet) {
            assert!(
                !chain_only.contains(spec.string),
                "chain-only postgres query must not advertise {}",
                spec.string
            );
            assert!(
                wallet_enabled.contains(spec.string),
                "wallet-enabled postgres query must advertise {}",
                spec.string
            );
        }

        for capability in chain_only.iter() {
            assert!(
                wallet_enabled.contains(capability),
                "wallet-enabled postgres query must preserve chain capability {capability}"
            );
        }
        assert!(
            wallet_enabled
                .with_node_broadcast()
                .contains(capabilities::CHAIN_READ_CHAIN_VALUE_POOLS_AT_TIP_V1)
        );
    }
}
