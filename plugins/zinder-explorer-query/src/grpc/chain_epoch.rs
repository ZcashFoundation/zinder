//! Chain-epoch resolution shared by `ExplorerQuery` handlers that compose
//! wallet-plane reads.

use std::time::Duration;

use tonic::{Request, Status};
use zinder_core::wire::decode_rpc_block_hash_hex;
use zinder_core::{BlockHeight, BlockId};
use zinder_proto::v1::chain::{self, chain_index_client::ChainIndexClient};
use zinder_proto::v1::chain::{
    BlockSelector, BlockSelectorRequest, SettledTipBlockRequest, VisibleTipBlockRequest,
    block_selector,
};
use zinder_proto::wire::upgrade_not_decodable_refusal;
use zinder_runtime::AuthenticatedChannel;

use super::error::ExplorerError;

/// Resolves the chain epoch a read answers at through
/// `ChainIndex.VisibleTipBlock`.
///
/// Without `at_epoch_id` the wallet plane answers at its current visible
/// epoch. A pin succeeds for the current epoch or a retained earlier one; any
/// other pin fails with `FAILED_PRECONDITION` and
/// `CHAIN_EPOCH_PIN_UNAVAILABLE`, which callers return unchanged so a pinned
/// read never falls back to an unpinned one (ADR-0003).
///
/// While the canonical writer holds below a block it cannot decode, the
/// wallet plane refuses an unpinned `VisibleTipBlock`, because its answer is
/// the chain tip. A read that only needs an epoch to answer at then takes the
/// current epoch from `ChainIndex.SettledTipBlock`, so it serves from the
/// held chain view.
pub(crate) async fn resolve_chain_epoch(
    chain_client: &mut ChainIndexClient<AuthenticatedChannel>,
    at_epoch_id: Option<u64>,
) -> Result<chain::ChainEpoch, Status> {
    match visible_tip_response(chain_client, at_epoch_id).await {
        Ok(response) => response_chain_epoch(response),
        Err(refusal)
            if at_epoch_id.is_none() && upgrade_not_decodable_refusal(&refusal).is_some() =>
        {
            held_chain_epoch(chain_client).await
        }
        Err(status) => Err(status),
    }
}

async fn held_chain_epoch(
    chain_client: &mut ChainIndexClient<AuthenticatedChannel>,
) -> Result<chain::ChainEpoch, Status> {
    within_wallet_query_deadline(
        "SettledTipBlock",
        chain_client.settled_tip_block(Request::new(SettledTipBlockRequest::default())),
    )
    .await??
    .into_inner()
    .chain_view
    .and_then(|chain_view| chain_view.chain_epoch)
    .ok_or_else(|| {
        ExplorerError::internal("SettledTipBlockResponse.chain_view.chain_epoch missing").into()
    })
}

/// Resolves the current chain epoch together with the height of the visible
/// tip block the same `ChainIndex.VisibleTipBlock` response names.
///
/// The answer is the chain tip, so it keeps the wallet plane's
/// `upgrade_not_decodable` refusal while the canonical writer holds.
pub(crate) async fn resolve_visible_tip(
    chain_client: &mut ChainIndexClient<AuthenticatedChannel>,
) -> Result<(chain::ChainEpoch, u32), Status> {
    let response = visible_tip_response(chain_client, None).await?;
    let tip_height = response
        .visible_tip_block
        .as_ref()
        .ok_or_else(|| {
            ExplorerError::internal("VisibleTipBlockResponse.visible_tip_block missing")
        })?
        .height;
    Ok((response_chain_epoch(response)?, tip_height))
}

/// Returns the height of `chain_epoch`'s visible tip.
pub(crate) fn visible_tip_height(chain_epoch: &chain::ChainEpoch) -> Result<u32, Status> {
    chain_epoch
        .visible_tip
        .as_ref()
        .map(|tip| tip.height)
        .ok_or_else(|| ExplorerError::internal("ChainEpoch.visible_tip missing").into())
}

async fn visible_tip_response(
    chain_client: &mut ChainIndexClient<AuthenticatedChannel>,
    at_epoch_id: Option<u64>,
) -> Result<chain::VisibleTipBlockResponse, Status> {
    Ok(within_wallet_query_deadline(
        "VisibleTipBlock",
        chain_client.visible_tip_block(Request::new(VisibleTipBlockRequest {
            at_epoch_id,
            at_visible_tip: None,
        })),
    )
    .await??
    .into_inner())
}

fn response_chain_epoch(
    response: chain::VisibleTipBlockResponse,
) -> Result<chain::ChainEpoch, Status> {
    response
        .chain_view
        .and_then(|chain_view| chain_view.chain_epoch)
        .ok_or_else(|| {
            ExplorerError::internal("VisibleTipBlockResponse.chain_view.chain_epoch missing").into()
        })
}

/// Resolves `selector` to the block that holds it on `chain_epoch`'s chain
/// through `ChainIndex.BlockIdBySelector`.
pub(crate) async fn epoch_block(
    chain_client: &mut ChainIndexClient<AuthenticatedChannel>,
    chain_epoch: &chain::ChainEpoch,
    selector: block_selector::Selector,
) -> Result<BlockId, Status> {
    let block_id = within_wallet_query_deadline(
        "BlockIdBySelector",
        chain_client.block_id_by_selector(Request::new(BlockSelectorRequest {
            include_consensus_header: false,
            selector: Some(BlockSelector {
                selector: Some(selector),
            }),
            at_epoch_id: Some(chain_epoch.chain_epoch_id),
            at_visible_tip: None,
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

/// Longest a `ChainIndex` call that an admitted response or `ServerInfo`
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
                "ChainIndex.{method} did not answer within {}s; retry",
                WALLET_QUERY_CALL_TIMEOUT.as_secs()
            ))
            .into()
        })
}
