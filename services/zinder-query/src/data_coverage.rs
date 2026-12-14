//! Data coverage the wallet-serving query states in discovery and in each
//! read.
//!
//! Both statements come from the admitted serving pair and the endpoint's
//! capabilities: the pair's history floor, raw-blob retention, sealed settled
//! segments, and chain-event floor, and whether the endpoint serves
//! `WalletIndex`. They never read storage.

use zinder_core::{ChainCoverage, ChainEpoch, DataClass, HistoryRetention};
use zinder_proto::capabilities::{self, CapabilitySurface};

use crate::{CanonicalReader, NativeWalletEndpointCapabilities};

/// Capabilities of the methods that serve compact blocks, which carry no
/// post-quantum inputs or outputs.
const COMPACT_BLOCK_METHODS: [&str; 3] = [
    capabilities::CHAIN_READ_COMPACT_BLOCK_AT_V2,
    capabilities::CHAIN_READ_COMPACT_BLOCK_RANGE_V2,
    capabilities::CHAIN_READ_COMPACT_BLOCK_RANGE_V3,
];

/// Data coverage a deployment states in discovery.
///
/// Coverage that moves, such as the sealed tip and the event floors, is stated
/// in each read instead.
#[derive(Clone, Debug, Eq, PartialEq)]
#[non_exhaustive]
pub struct DataCoveragePolicy {
    /// Data classes the deployment serves.
    pub served_classes: Vec<DataClass>,
    /// How much canonical history the deployment keeps.
    pub history_retention: HistoryRetention,
    /// Classes that served methods leave out, keyed by the capability that
    /// names each method.
    pub method_omissions: Vec<MethodOmission>,
}

/// Data classes one served method leaves out.
#[derive(Clone, Debug, Eq, PartialEq)]
#[non_exhaustive]
pub struct MethodOmission {
    /// Capability string that names the method.
    pub capability: &'static str,
    /// Classes the method leaves out.
    pub omitted_classes: Vec<DataClass>,
}

/// Returns the data classes an endpoint reading `canonical` and advertising
/// `capabilities` serves.
fn served_data_classes(
    canonical: &dyn CanonicalReader,
    capabilities: &NativeWalletEndpointCapabilities,
) -> impl Iterator<Item = DataClass> {
    let full_blocks = canonical.raw_blob_retention().retains_block_blobs();
    let wallet_index = capabilities::capabilities_for_surface(CapabilitySurface::Wallet)
        .any(|spec| capabilities.contains(spec.string));
    [
        (DataClass::BlockHeaders, true),
        (DataClass::CompactBlocks, true),
        (DataClass::FullBlocks, full_blocks),
        (DataClass::TreeStates, true),
        (DataClass::PostQuantumData, full_blocks),
        (DataClass::TransparentAddressIndex, wallet_index),
    ]
    .into_iter()
    .filter_map(|(class, served)| served.then_some(class))
}

/// Returns the discovery policy of an endpoint reading `canonical` and
/// advertising `capabilities`.
pub(crate) fn data_coverage_policy(
    canonical: &dyn CanonicalReader,
    capabilities: &NativeWalletEndpointCapabilities,
) -> DataCoveragePolicy {
    DataCoveragePolicy {
        served_classes: served_data_classes(canonical, capabilities).collect(),
        history_retention: HistoryRetention::of(canonical.history_bounds()),
        method_omissions: COMPACT_BLOCK_METHODS
            .into_iter()
            .filter(|capability| capabilities.contains(capability))
            .map(|capability| MethodOmission {
                capability,
                omitted_classes: vec![DataClass::PostQuantumData],
            })
            .collect(),
    }
}

/// Returns the coverage of an endpoint advertising `capabilities` for a
/// response at `chain_epoch`.
///
/// `answering` is the reader that holds the response's epoch, current or
/// retained, or the current reader when none does. The event floor is the
/// newer of `answering`'s and `current`'s, each read when that reader was
/// admitted. The store can prune further before its next epoch, so the floor
/// only marks events that are certainly gone.
///
/// Returns `None`, so the response states no coverage, unless `answering`
/// holds exactly the response's epoch. A newer reader cannot vouch for an
/// older epoch without reading the chain, because a reorg since then may
/// have displaced that epoch's tip.
pub(crate) fn chain_coverage_at(
    answering: &dyn CanonicalReader,
    current: &dyn CanonicalReader,
    capabilities: &NativeWalletEndpointCapabilities,
    chain_epoch: &ChainEpoch,
) -> Option<ChainCoverage> {
    if !holds_epoch(&answering.chain_epoch(), chain_epoch) {
        return None;
    }
    let history_floor = answering.history_bounds().first_available_height();
    let event_floor = answering
        .oldest_retained_event_sequence()
        .max(current.oldest_retained_event_sequence());
    let coverage = served_data_classes(answering, capabilities).fold(
        ChainCoverage::new(
            history_floor,
            answering.sealed_tip_at_or_below(chain_epoch.settled_tip_height),
        )
        .with_visible_event_floor(event_floor)
        .with_settled_event_floor(event_floor),
        |coverage, class| coverage.with_class(class, history_floor),
    );
    coverage.check_against(chain_epoch).ok().map(|()| coverage)
}

/// Returns whether a reader at `served_epoch` holds the response's
/// `chain_epoch`: the same epoch of the same chain.
///
/// An epoch id names one commit to one store, so the tips must match too, or
/// the response comes from another store.
fn holds_epoch(served_epoch: &ChainEpoch, chain_epoch: &ChainEpoch) -> bool {
    let identity = |epoch: &ChainEpoch| {
        (
            epoch.network,
            epoch.id,
            epoch.visible_tip_height,
            epoch.visible_tip_hash,
            epoch.settled_tip_height,
            epoch.settled_tip_hash,
        )
    };
    identity(served_epoch) == identity(chain_epoch)
}

/// Returns the `ChainView` a native endpoint over `pair` answers with at
/// `chain_epoch`, coverage included.
#[cfg(test)]
pub(crate) fn served_chain_view_for_test(
    pair: &crate::WalletServingReadPair,
    chain_epoch: ChainEpoch,
) -> zinder_proto::v1::chain::ChainView {
    let capabilities = NativeWalletEndpointCapabilities::for_wallet_serving_pair(
        pair.canonical().raw_blob_retention(),
    );
    zinder_proto::v1::chain::ChainView {
        coverage: chain_coverage_at(
            pair.canonical(),
            pair.canonical(),
            &capabilities,
            &chain_epoch,
        )
        .as_ref()
        .map(zinder_proto::wire::chain_coverage_message),
        ..zinder_store::chain_view_message(chain_epoch)
    }
}

#[cfg(test)]
mod tests {
    use zinder_core::{
        ArtifactSchemaVersion, BlockHash, BlockHeight, ChainEpochId, ChainTipMetadata, Network,
        UnixTimestampMillis,
    };

    use super::*;

    fn epoch(id: u64, visible: u32, settled: u32) -> ChainEpoch {
        ChainEpoch {
            id: ChainEpochId::new(id),
            network: Network::ZcashRegtest,
            visible_tip_height: BlockHeight::new(visible),
            visible_tip_hash: BlockHash::from_bytes([visible.to_le_bytes()[0]; 32]),
            settled_tip_height: BlockHeight::new(settled),
            settled_tip_hash: BlockHash::from_bytes([settled.to_le_bytes()[0]; 32]),
            artifact_schema_version: ArtifactSchemaVersion::new(1),
            tip_metadata: ChainTipMetadata::empty(),
            created_at: UnixTimestampMillis::new(0),
        }
    }

    #[test]
    fn a_reader_holds_only_its_own_epoch() {
        let served = epoch(7, 12, 10);
        assert!(holds_epoch(&served, &served));
        assert!(!holds_epoch(&served, &epoch(6, 11, 10)), "older epoch");
        assert!(!holds_epoch(&served, &epoch(8, 13, 10)), "newer epoch");
    }

    #[test]
    fn an_epoch_with_the_same_id_on_another_chain_or_network_is_not_held() {
        let served = epoch(7, 12, 10);
        for other in [
            ChainEpoch {
                visible_tip_hash: BlockHash::from_bytes([0xee; 32]),
                ..served
            },
            ChainEpoch {
                settled_tip_hash: BlockHash::from_bytes([0xee; 32]),
                ..served
            },
            ChainEpoch {
                settled_tip_height: BlockHeight::new(9),
                ..served
            },
            ChainEpoch {
                network: Network::ZcashTestnet,
                ..served
            },
        ] {
            assert!(!holds_epoch(&served, &other), "{other:?}");
        }
    }
}
