//! Chain-epoch resolution shared by `ExplorerQuery` handlers that compose
//! wallet-plane reads.

use tonic::{Request, Status};
use zinder_proto::v1::wallet::{
    self, VisibleTipBlockRequest, wallet_query_client::WalletQueryClient,
};
use zinder_runtime::AuthenticatedChannel;

use super::error::ExplorerError;

/// Resolves the chain epoch a read answers at through
/// `WalletQuery.VisibleTipBlock`.
///
/// Without `at_epoch_id` the wallet plane answers at its current visible
/// epoch. A pin succeeds for the current epoch or a retained earlier one; any
/// other pin fails with `FAILED_PRECONDITION` and
/// `CHAIN_EPOCH_PIN_UNAVAILABLE`, which callers return unchanged so a pinned
/// read never falls back to an unpinned one (ADR-0003).
pub(crate) async fn resolve_chain_epoch(
    wallet_client: &mut WalletQueryClient<AuthenticatedChannel>,
    at_epoch_id: Option<u64>,
) -> Result<wallet::ChainEpoch, Status> {
    wallet_client
        .visible_tip_block(Request::new(VisibleTipBlockRequest { at_epoch_id }))
        .await?
        .into_inner()
        .chain_view
        .and_then(|chain_view| chain_view.chain_epoch)
        .ok_or_else(|| {
            ExplorerError::internal("VisibleTipBlockResponse.chain_view.chain_epoch missing").into()
        })
}
