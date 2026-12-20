//! Shared helpers for `zinder` integration and live subprocess tests.

#![allow(
    dead_code,
    reason = "Each integration and live test module consumes a subset of the shared helpers."
)]

use std::{path::Path, process::Command, sync::Arc};

use eyre::{Result, eyre};
use parking_lot::Mutex;
use tonic::{Request, Response, Status};
use zinder_core::{Network, NetworkUpgradeActivations};
use zinder_proto::v1::ingest::{
    AcquireCanonicalProjectionBuildLeaseRequest, CanonicalEventPageRequest,
    CanonicalEventPageResponse, CanonicalProjectionBuildLeaseResponse, CanonicalWriterFence,
    CanonicalWriterStatusRequest, CanonicalWriterStatusResponse,
    CreateCanonicalOwnerCheckpointRequest, CreateCanonicalOwnerCheckpointResponse,
    ReadmitCanonicalOwnerCheckpointRequest, ReleaseCanonicalProjectionBuildLeaseRequest,
    ReleaseCanonicalProjectionBuildLeaseResponse, RenewCanonicalProjectionBuildLeaseRequest,
    canonical_control_server::CanonicalControl,
};
use zinder_source::{NodeSource, ZebraJsonRpcSource, ZebraJsonRpcSourceOptions};
use zinder_store::CanonicalEventFence;
use zinder_testkit::{
    OrchardTestKey, TRANSPARENT_BROADCAST_TEST_SEED, TransparentTestKey, live::LiveTestEnv,
    regtest_unified_address,
};

pub(crate) fn regtest_donation_address() -> Result<String> {
    Ok(regtest_unified_address(
        &TransparentTestKey::from_seed(&TRANSPARENT_BROADCAST_TEST_SEED)?,
        &OrchardTestKey::from_seed(&TRANSPARENT_BROADCAST_TEST_SEED)?,
    )?)
}

/// Returns a `Command` that runs `zinder run <role>` with a cleared
/// environment, ready for env-var and argument injection.
pub(crate) fn zinder_role_command(role: &str) -> Command {
    let mut command = Command::new(zinder_testkit::bin_exe!("zinder"));
    command.env_clear().args(["run", role]);
    command
}

/// Whether the compatibility listener behind `channel` admits wallet traffic.
///
/// A listening port is not enough: a light-wallet reader refuses traffic
/// until its node probe first observes the node.
pub(crate) async fn compat_serves_wallet_traffic(channel: tonic::transport::Channel) -> bool {
    use tonic_health::pb::{
        HealthCheckRequest, health_check_response::ServingStatus, health_client::HealthClient,
    };

    HealthClient::new(channel)
        .check(HealthCheckRequest {
            service: "cash.z.wallet.sdk.rpc.CompactTxStreamer".to_owned(),
        })
        .await
        .is_ok_and(|response| response.into_inner().status() == ServingStatus::Serving)
}

/// Returns a `tokio::process::Command` that runs `zinder run <role>` with a
/// cleared environment.
pub(crate) fn zinder_role_tokio_command(role: &str) -> tokio::process::Command {
    let mut command = tokio::process::Command::new(zinder_testkit::bin_exe!("zinder"));
    command.env_clear().args(["run", role]);
    command
}

/// Returns a `Command` that runs `zinder run ingest` with a cleared environment.
pub(crate) fn zinder_ingest_command() -> Command {
    zinder_role_command("ingest")
}

#[derive(Clone)]
pub(crate) struct MutableCanonicalControl {
    pub(crate) status: Arc<Mutex<CanonicalWriterStatusResponse>>,
}

#[tonic::async_trait]
impl CanonicalControl for MutableCanonicalControl {
    async fn writer_status(
        &self,
        _request: Request<CanonicalWriterStatusRequest>,
    ) -> Result<Response<CanonicalWriterStatusResponse>, Status> {
        Ok(Response::new(self.status.lock().clone()))
    }

    async fn event_page(
        &self,
        _request: Request<CanonicalEventPageRequest>,
    ) -> Result<Response<CanonicalEventPageResponse>, Status> {
        Err(Status::unimplemented(
            "bounded process fixture only serves writer status",
        ))
    }

    async fn create_owner_checkpoint(
        &self,
        _request: Request<CreateCanonicalOwnerCheckpointRequest>,
    ) -> Result<Response<CreateCanonicalOwnerCheckpointResponse>, Status> {
        Err(Status::unimplemented(
            "bounded process fixture only serves writer status",
        ))
    }

    async fn readmit_owner_checkpoint(
        &self,
        _request: Request<ReadmitCanonicalOwnerCheckpointRequest>,
    ) -> Result<Response<CreateCanonicalOwnerCheckpointResponse>, Status> {
        Err(Status::unimplemented(
            "bounded process fixture only serves writer status",
        ))
    }

    async fn acquire_projection_build_lease(
        &self,
        _request: Request<AcquireCanonicalProjectionBuildLeaseRequest>,
    ) -> Result<Response<CanonicalProjectionBuildLeaseResponse>, Status> {
        Err(Status::unimplemented(
            "bounded process fixture only serves writer status",
        ))
    }

    async fn renew_projection_build_lease(
        &self,
        _request: Request<RenewCanonicalProjectionBuildLeaseRequest>,
    ) -> Result<Response<CanonicalProjectionBuildLeaseResponse>, Status> {
        Err(Status::unimplemented(
            "bounded process fixture only serves writer status",
        ))
    }

    async fn release_projection_build_lease(
        &self,
        _request: Request<ReleaseCanonicalProjectionBuildLeaseRequest>,
    ) -> Result<Response<ReleaseCanonicalProjectionBuildLeaseResponse>, Status> {
        Err(Status::unimplemented(
            "bounded process fixture only serves writer status",
        ))
    }
}

pub(crate) fn writer_status_for_fence(
    fence: CanonicalEventFence,
    network: Network,
    schedule: Option<&zinder_store::CanonicalActivationSchedule>,
) -> CanonicalWriterStatusResponse {
    CanonicalWriterStatusResponse {
        network_name: zinder_core::wire::encode_zinder_native_chain_name(network).to_owned(),
        fence: Some(CanonicalWriterFence {
            chain_epoch_id: fence.chain_epoch_id().value(),
            event_sequence: fence.chain_event_sequence(),
            visible_tip_height: fence.visible_tip().height.value(),
            visible_tip_hash: fence.visible_tip().hash.as_bytes().to_vec(),
            visible_block_count: fence.sequence_digest().block_count(),
            canonical_sequence_digest: fence.sequence_digest().as_bytes().to_vec(),
        }),
        oldest_retained_event_sequence: 1,
        network_upgrade_schedule: schedule.map(|schedule| {
            zinder_proto::wire::encode_canonical_network_upgrade_schedule(
                schedule.activations(),
                schedule.revision(),
            )
        }),
        reorg_window_exceeded: None,
        tip_unconfirmed: false,
        canonical_store_damaged: None,
        upgrade_not_decodable: None,
        upstream_tip_regressed: None,
    }
}

/// Fetches the network-upgrade activation table from the live node behind `env`.
pub(crate) async fn fetch_live_network_upgrade_activations(
    env: &LiveTestEnv,
) -> Result<Arc<NetworkUpgradeActivations>> {
    let source = zebra_source_for_live_env(env)?;
    let activations = source.fetch_network_upgrade_activations().await?;
    Ok(Arc::new(activations))
}

pub(crate) fn zebra_source_for_live_env(env: &LiveTestEnv) -> Result<ZebraJsonRpcSource> {
    Ok(ZebraJsonRpcSource::with_options(
        env.target.network,
        &env.target.json_rpc_addr,
        env.target.node_auth.clone(),
        ZebraJsonRpcSourceOptions {
            request_timeout: env.target.request_timeout,
            max_response_bytes: env.target.max_response_bytes,
            broadcast_timeout: None,
            max_concurrent_requests: env.target.max_concurrent_requests,
        },
    )?)
}

/// Builder for a bounded phase-driven ingest TOML config used by live CLI tests.
pub(crate) struct BoundedIngestConfigToml<'fields> {
    pub(crate) network_name: &'fields str,
    pub(crate) json_rpc_addr: &'fields str,
    pub(crate) node_auth_username: &'fields str,
    pub(crate) node_auth_password: &'fields str,
    pub(crate) storage_path: &'fields Path,
    pub(crate) target_height: u32,
    pub(crate) request_timeout_secs: u64,
}

/// Builder for a wallet-serving bounded phase-driven ingest TOML config.
pub(crate) struct WalletServingIngestConfigToml<'fields> {
    pub(crate) network_name: &'fields str,
    pub(crate) json_rpc_addr: &'fields str,
    pub(crate) node_auth_username: &'fields str,
    pub(crate) node_auth_password: &'fields str,
    pub(crate) storage_path: &'fields Path,
    pub(crate) target_height: u32,
    pub(crate) request_timeout_secs: u64,
}

pub(crate) fn bounded_ingest_config_toml(
    config_toml: &BoundedIngestConfigToml<'_>,
) -> Result<String> {
    Ok(format!(
        r#"[network]
name = "{}"

[ops]
listen_addr = "127.0.0.1:0"

[node]
json_rpc_addr = "{}"
request_timeout_secs = {}

[node.auth]
method = "basic"
username = "{}"
password = "{}"

[storage]
path = "{}"

[ingest]
source = "zebra-json-rpc"
reorg_window_blocks = 100

[ingest.run_overrides]
target_height = {}

[ingest_control]
listen_addr = "127.0.0.1:0"
"#,
        config_toml.network_name,
        config_toml.json_rpc_addr,
        config_toml.request_timeout_secs,
        config_toml.node_auth_username,
        config_toml.node_auth_password,
        path_str(config_toml.storage_path)?,
        config_toml.target_height,
    ))
}

pub(crate) fn wallet_serving_ingest_config_toml(
    config_toml: &WalletServingIngestConfigToml<'_>,
) -> Result<String> {
    Ok(format!(
        r#"[network]
name = "{}"

[ops]
listen_addr = "127.0.0.1:0"

[node]
json_rpc_addr = "{}"
request_timeout_secs = {}

[node.auth]
method = "basic"
username = "{}"
password = "{}"

[storage]
path = "{}"

[ingest]
source = "zebra-json-rpc"
reorg_window_blocks = 100

[ingest.run_overrides]
coverage = "wallet-serving"
target_height = {}

[ingest_control]
listen_addr = "127.0.0.1:0"
"#,
        config_toml.network_name,
        config_toml.json_rpc_addr,
        config_toml.request_timeout_secs,
        config_toml.node_auth_username,
        config_toml.node_auth_password,
        path_str(config_toml.storage_path)?,
        config_toml.target_height,
    ))
}

pub(crate) fn basic_auth_credentials(env: &LiveTestEnv) -> Result<(&str, &str)> {
    use secrecy::ExposeSecret;
    use zinder_source::NodeAuth;
    match &env.target.node_auth {
        NodeAuth::Basic { username, password } => Ok((username, password.expose_secret())),
        NodeAuth::None | NodeAuth::Cookie(_) => Err(eyre!(
            "live CLI test requires basic auth; set ZINDER_NODE__AUTH__METHOD=basic"
        )),
    }
}

fn path_str(path: &Path) -> Result<&str> {
    path.to_str()
        .ok_or_else(|| eyre!("path is not valid UTF-8: {}", path.display()))
}
