//! `ExplorerQuery.NetworkUpgradeStatus` handler.
//!
//! Projects the writer-admitted [`NetworkUpgradeActivations`] table onto the
//! wire, anchoring the `active` flags to the canonical tip height read from
//! `WalletQuery.VisibleTipBlock`.

use tonic::{Request, Response, Status};
use zinder_core::wire::encode_branch_id_hex;
use zinder_core::{BlockHeight, NetworkUpgradeActivations};
use zinder_materialized_views::MaterializedViewStore;
use zinder_proto::capabilities::EXPLORER_NETWORK_UPGRADE_STATUS_V1;
use zinder_proto::v1::explorer::{
    NetworkUpgradeEntry, NetworkUpgradeStatusRequest, NetworkUpgradeStatusResponse,
};
use zinder_proto::v1::wallet::wallet_query_client::WalletQueryClient;
use zinder_runtime::AuthenticatedChannel;

use super::chain_epoch::resolve_visible_tip;
use super::freshness::{
    UpstreamObservationCache, attach_upstream_observation, optional_view_freshness,
};

/// Executes one `ExplorerQuery.NetworkUpgradeStatus` request.
pub(crate) async fn query_network_upgrade_status(
    materialized_view_store: Option<&MaterializedViewStore>,
    activations: &NetworkUpgradeActivations,
    wallet_client: &mut WalletQueryClient<AuthenticatedChannel>,
    upstream_observation_cache: &UpstreamObservationCache,
    _request: Request<NetworkUpgradeStatusRequest>,
) -> Result<Response<NetworkUpgradeStatusResponse>, Status> {
    let (chain_epoch, tip_height) = resolve_visible_tip(wallet_client).await?;

    let upgrades = activations
        .activations()
        .iter()
        .map(|activation| {
            let activation_height = activation.activation_height.value();
            NetworkUpgradeEntry {
                name: activation.name.clone(),
                branch_id_hex: encode_branch_id_hex(activation.branch_id),
                activation_height,
                active: activation_height <= tip_height,
            }
        })
        .collect();

    let (active_upgrade_name, active_upgrade_branch_id_hex) = activations
        .active_at(BlockHeight::new(tip_height))
        .map_or_else(
            || (String::new(), String::new()),
            |activation| {
                (
                    activation.name.clone(),
                    encode_branch_id_hex(activation.branch_id),
                )
            },
        );

    let freshness = attach_upstream_observation(
        upstream_observation_cache,
        optional_view_freshness(
            materialized_view_store,
            EXPLORER_NETWORK_UPGRADE_STATUS_V1,
            Some(chain_epoch),
            0,
        ),
    )
    .await;
    Ok(Response::new(NetworkUpgradeStatusResponse {
        freshness: Some(freshness),
        tip_height,
        upgrades,
        active_upgrade_name,
        active_upgrade_branch_id_hex,
    }))
}
