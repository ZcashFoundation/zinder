//! Chain-epoch resolution shared by `ExplorerQuery` handlers that compose
//! wallet-plane reads.

use std::time::Duration;

use tonic::{Request, Status};
use zinder_core::wire::decode_rpc_block_hash_hex;
use zinder_core::{BlockHeight, BlockId};
use zinder_proto::v1::wallet::{
    self, BlockSelector, BlockSelectorRequest, VisibleTipBlockRequest, block_selector,
    wallet_query_client::WalletQueryClient,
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
    within_wallet_query_deadline(
        "VisibleTipBlock",
        wallet_client.visible_tip_block(Request::new(VisibleTipBlockRequest { at_epoch_id })),
    )
    .await??
    .into_inner()
    .chain_view
    .and_then(|chain_view| chain_view.chain_epoch)
    .ok_or_else(|| {
        ExplorerError::internal("VisibleTipBlockResponse.chain_view.chain_epoch missing").into()
    })
}

/// Resolves `selector` to the block that holds it on `chain_epoch`'s chain
/// through `WalletQuery.BlockIdBySelector`.
pub(crate) async fn epoch_block(
    wallet_client: &mut WalletQueryClient<AuthenticatedChannel>,
    chain_epoch: &wallet::ChainEpoch,
    selector: block_selector::Selector,
) -> Result<BlockId, Status> {
    let block_id = within_wallet_query_deadline(
        "BlockIdBySelector",
        wallet_client.block_id_by_selector(Request::new(BlockSelectorRequest {
            selector: Some(BlockSelector {
                selector: Some(selector),
            }),
            at_epoch_id: Some(chain_epoch.chain_epoch_id),
        })),
    )
    .await??
    .into_inner()
    .block_id
    .ok_or_else(|| ExplorerError::internal("BlockIdResponse.block_id missing"))?;
    let hash = decode_rpc_block_hash_hex(&block_id.block_hash).map_err(|error| {
        ExplorerError::internal(format!("BlockIdResponse.block_id hash is invalid: {error}"))
    })?;
    Ok(BlockId::new(BlockHeight::new(block_id.height), hash))
}

/// Longest a `WalletQuery` call that an admitted response or `ServerInfo`
/// depends on may take before the response is refused as retryably
/// unavailable.
const WALLET_QUERY_CALL_TIMEOUT: Duration = Duration::from_secs(5);

pub(crate) async fn within_wallet_query_deadline<Response>(
    method: &'static str,
    call: impl Future<Output = Result<Response, Status>>,
) -> Result<Result<Response, Status>, Status> {
    tokio::time::timeout(WALLET_QUERY_CALL_TIMEOUT, call)
        .await
        .map_err(|_| {
            ExplorerError::upstream_unreachable(format!(
                "WalletQuery.{method} did not answer within {}s; retry",
                WALLET_QUERY_CALL_TIMEOUT.as_secs()
            ))
            .into()
        })
}
