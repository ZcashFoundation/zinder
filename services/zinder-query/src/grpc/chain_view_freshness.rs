//! Writer-attested freshness on every native `ChainView`.
//!
//! Responses are built from the served epoch alone, so the adapter stamps
//! the writer's attestation on each chain view just before it answers.

use std::time::Duration;

use zinder_proto::{
    v1::{chain, wallet},
    wire::chain_freshness_message,
};

use super::writer_reads::WriterReads;

/// A native response message that may carry a chain view.
pub(super) trait CarriesChainView {
    /// Returns the message's chain view, when it carries one.
    fn chain_view_mut(&mut self) -> Option<&mut chain::ChainView>;

    /// Sets the freshness of the message's chain view, if any.
    fn stamp_freshness(&mut self, freshness: &chain::ChainFreshness) {
        if let Some(chain_view) = self.chain_view_mut() {
            chain_view.freshness = Some(freshness.clone());
        }
    }
}

macro_rules! chain_view_field {
    ($($message:ty),+ $(,)?) => {
        $(
            impl CarriesChainView for $message {
                fn chain_view_mut(&mut self) -> Option<&mut chain::ChainView> {
                    self.chain_view.as_mut()
                }
            }
        )+
    };
}

chain_view_field!(
    chain::VisibleTipBlockResponse,
    chain::SettledTipBlockResponse,
    chain::BlockIdResponse,
    chain::BlockHeaderResponse,
    chain::HistoryProofResponse,
    chain::CompactBlockWitnessesResponse,
    chain::CompactBlockResponse,
    chain::FullBlockResponse,
    chain::FullBlocksInRangeChunk,
    chain::TransactionStatusResponse,
    chain::TreeStateResponse,
    chain::SubtreeRootsResponse,
    chain::ChainEventEnvelope,
    chain::ChainEventsResumePointResponse,
    chain::MempoolSnapshotResponse,
    chain::ChainValuePoolsAtTipResponse,
    chain::NetworkUpgradeActivationsResponse,
    wallet::TransparentAddressBalancesResponse,
    wallet::TransparentOutpointSpendStatusResponse,
);

macro_rules! chain_view_header {
    ($($message:ty => $body:path),+ $(,)?) => {
        $(
            impl CarriesChainView for $message {
                #[allow(
                    clippy::wildcard_enum_match_arm,
                    reason = "Only the header chunk carries a chain view; every other body carries none."
                )]
                fn chain_view_mut(&mut self) -> Option<&mut chain::ChainView> {
                    use $body as Body;
                    match self.body.as_mut() {
                        Some(Body::Header(chain_view)) => Some(chain_view),
                        _ => None,
                    }
                }
            }
        )+
    };
}

chain_view_header!(
    chain::CompactBlocksInRangeChunk => chain::compact_blocks_in_range_chunk::Body,
    chain::CompactNullifiersInRangeChunk => chain::compact_nullifiers_in_range_chunk::Body,
    wallet::TransparentUnspentOutputsChunk => wallet::transparent_unspent_outputs_chunk::Body,
    wallet::TransparentAddressTxIdsChunk => wallet::transparent_address_tx_ids_chunk::Body,
);

/// Encodes the writer's attestation as a reader serves it now: `Unknown`
/// once the observation is older than `max_age`.
pub(super) async fn writer_freshness_message<Q>(
    query_api: &Q,
    max_age: Duration,
) -> chain::ChainFreshness
where
    Q: WriterReads + Sync + ?Sized,
{
    chain_freshness_message(&query_api.writer_freshness().await.expire_after(max_age))
}
