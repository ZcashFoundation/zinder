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

/// Returns the coverage of an endpoint reading `canonical` and advertising
/// `capabilities` for a response at `chain_epoch`.
///
/// The pair can be newer than the response. Every block at or below a settled
/// tip is final, so the pair's sealed segments up to the response's settled
/// tip and its history floor hold for the response too. Its event floor is the
/// newer one, which never claims an event the store no longer retains.
///
/// Returns `None`, so the response states no coverage, when the pair serves
/// another network or is behind the response's visible tip, as after a reorg
/// to a shorter branch.
pub(crate) fn chain_coverage_at(
    canonical: &dyn CanonicalReader,
    capabilities: &NativeWalletEndpointCapabilities,
    chain_epoch: &ChainEpoch,
) -> Option<ChainCoverage> {
    let served_epoch = canonical.chain_epoch();
    if served_epoch.network != chain_epoch.network
        || served_epoch.visible_tip_height < chain_epoch.visible_tip_height
    {
        return None;
    }
    let history_floor = canonical.history_bounds().first_available_height();
    let event_floor = canonical.oldest_retained_event_sequence();
    let coverage = served_data_classes(canonical, capabilities).fold(
        ChainCoverage::new(
            history_floor,
            canonical.sealed_tip_at_or_below(chain_epoch.settled_tip_height),
        )
        .with_visible_event_floor(event_floor)
        .with_settled_event_floor(event_floor),
        |coverage, class| coverage.with_class(class, history_floor),
    );
    coverage.check_against(chain_epoch).ok().map(|()| coverage)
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
        coverage: chain_coverage_at(pair.canonical(), &capabilities, &chain_epoch)
            .as_ref()
            .map(zinder_proto::wire::chain_coverage_message),
        ..zinder_store::chain_view_message(chain_epoch)
    }
}
