//! Direct in-process lightwalletd listener assembly for single-process
//! `zinder serve`.
//!
//! Serves directly from the host's [`CanonicalReaderSlot`] (for `light-wallet`)
//! or [`WalletServingPairSlot`] (for `wallet`) with zero `zinder-query` gRPC
//! hop and zero secondary `RocksDB` instances.

use std::{future::Future, net::SocketAddr, sync::Arc};

use tokio::sync::watch;
use zinder_query::{
    ForwardedReadConfigSection, ForwardedReadLimit, WalletServingPairSlot, WalletServingQuery,
};
use zinder_runtime::SupervisedRuntime;
use zinder_source::{DEFAULT_NODE_HEALTH_POLL_INTERVAL_MS, ZebraJsonRpcSource};

use crate::{
    CanonicalReaderSlot, LightwalletdGrpcAdapter, NodeTipWitness, SharedTipChangeWatcher,
    TipChangeWatcher, TipChangeWatcherError,
    mempool::SharedMempoolSurface,
    runtime::{
        LightwalletdConfig, LightwalletdConfigError, configured_ping, configured_tip_wait, listener,
    },
};

/// Simple `TipChangeWatcher` backed directly by an in-process
/// `tokio::sync::watch::Receiver<u64>` carrying the published chain epoch id.
#[derive(Clone)]
pub struct InProcessTipChangeWatcher {
    epochs: watch::Receiver<u64>,
}

impl InProcessTipChangeWatcher {
    /// Creates a watcher over `epochs`.
    #[must_use]
    pub const fn new(epochs: watch::Receiver<u64>) -> Self {
        Self { epochs }
    }
}

#[async_trait::async_trait]
impl TipChangeWatcher for InProcessTipChangeWatcher {
    async fn await_tip_change_after(
        &self,
        chain_epoch_id: zinder_core::ChainEpochId,
    ) -> Result<(), TipChangeWatcherError> {
        let mut rx = self.epochs.clone();
        loop {
            if *rx.borrow_and_update() > chain_epoch_id.value() {
                return Ok(());
            }
            rx.changed()
                .await
                .map_err(|_| TipChangeWatcherError::SignalClosed)?;
        }
    }
}

/// Prepared in-process lightwalletd server future and named background tasks
/// ready for registration on the host [`SupervisedRuntime`].
pub struct InProcessLightwalletdServer<F> {
    /// Bound socket address of the compatibility gRPC listener.
    pub listen_addr: SocketAddr,
    /// Future serving the compatibility gRPC listener until `runtime.stopping()`.
    pub server: F,
    /// Core background tasks to register with `SupervisedRuntime`.
    pub core_tasks: Vec<(&'static str, tokio::task::JoinHandle<()>)>,
    /// Optional capability tasks whose failures stay isolated from wallet
    /// listener readiness per `ADR-0020`.
    pub optional_tasks: Vec<(&'static str, tokio::task::JoinHandle<()>)>,
}

/// Assembles an in-process `lightwalletd` gRPC listener over `slot` for the
/// `light-wallet` preset with zero secondary `RocksDB` instances and zero
/// loopback `zinder-query` hop.
#[expect(
    clippy::too_many_arguments,
    reason = "mirrors the single-process composition root inputs directly without a single-use wrapper struct"
)]
pub fn build_in_process_light_wallet_server(
    lightwalletd_config: &LightwalletdConfig,
    runtime: &SupervisedRuntime,
    slot: CanonicalReaderSlot,
    serving_readiness: zinder_query::WalletServingReadiness,
    tip_epochs: watch::Receiver<u64>,
    tip_witness: Option<(NodeTipWitness, tokio::task::JoinHandle<()>)>,
    mempool: Option<SharedMempoolSurface>,
) -> Result<
    InProcessLightwalletdServer<impl Future<Output = Result<(), std::io::Error>> + Send + 'static>,
    LightwalletdConfigError,
> {
    let target = lightwalletd_config.broadcaster.as_ref().ok_or_else(|| {
        zinder_runtime::ConfigError::invalid("light-wallet serving requires [node]")
    })?;
    let source = ZebraJsonRpcSource::from_node_target(target)
        .map_err(|error| LightwalletdConfigError::Source(Box::new(error)))?;
    let poll_interval = target.health.as_ref().map_or_else(
        || std::time::Duration::from_millis(DEFAULT_NODE_HEALTH_POLL_INTERVAL_MS),
        |health| health.poll_interval,
    );
    let readiness = serving_readiness.runtime_readiness();
    let (incoming, listen_addr) = listener::bind(lightwalletd_config.listen_addr)?;
    let cancel = runtime.stopping();
    let (node_tip_witness, node_tip_witness_handle) = tip_witness.map_or_else(
        || (NodeTipWitness::default(), None),
        |(witness, handle)| (witness, Some(handle)),
    );
    let forwarded_reads = ForwardedReadLimit::new(lightwalletd_config.forwarded_reads);
    let tip_watcher: SharedTipChangeWatcher = Arc::new(InProcessTipChangeWatcher::new(tip_epochs));
    let mut adapter = LightwalletdGrpcAdapter::for_light_wallet(
        slot,
        source,
        lightwalletd_config.tree_state_replay_wait,
        lightwalletd_config.tree_state_replay_waiters_per_slot,
        forwarded_reads.clone(),
    )
    .with_max_concurrent_block_range_streams(lightwalletd_config.max_concurrent_block_range_streams)
    .with_stale_tip_limit(lightwalletd_config.stale_tip_limit)
    .with_tip_wait(configured_tip_wait(lightwalletd_config, &cancel))
    .with_node_tip_witness(node_tip_witness)
    .with_serving_readiness(readiness.clone())
    .with_donation_address(lightwalletd_config.donation_address.as_deref())
    .with_ping(configured_ping(lightwalletd_config, &cancel))
    .with_response_compression(lightwalletd_config.response_compression)
    .with_tip_change_watcher(tip_watcher);
    if let Some(surface) = mempool {
        adapter = adapter.with_mempool_surface(surface);
    }
    let node_probe =
        adapter.spawn_node_readiness_probe(serving_readiness, poll_interval, cancel.clone());
    let post_quantum_support_probe = adapter.spawn_post_quantum_support_probe(
        crate::grpc::light_wallet::POST_QUANTUM_SUPPORT_PROBE_INTERVAL,
        cancel,
    );
    let server = listener::serve(
        runtime,
        adapter.into_server(),
        incoming,
        lightwalletd_config,
        &readiness,
    )?;
    let (forwarded_read_warnings, stop_warnings) = forwarded_reads.spawn_refusal_warnings(
        ForwardedReadConfigSection::Compat,
        &runtime.serving_drained(),
    );
    let server = async move {
        let _stop_warnings = stop_warnings;
        server.await
    };
    let mut optional_tasks = vec![
        ("post-quantum-support-probe", post_quantum_support_probe),
        ("forwarded-read-warnings", forwarded_read_warnings),
    ];
    if let Some(handle) = node_tip_witness_handle {
        optional_tasks.push(("node-tip-witness", handle));
    }
    Ok(InProcessLightwalletdServer {
        listen_addr,
        server,
        core_tasks: vec![("lightwalletd-node-probe", node_probe)],
        optional_tasks,
    })
}

/// Assembles an in-process `lightwalletd` gRPC listener over a converged
/// [`WalletServingPairSlot`] for the `wallet` preset with zero `zinder-query`
/// gRPC hop and zero secondary `RocksDB` instances.
#[expect(
    clippy::too_many_arguments,
    reason = "mirrors the single-process composition root inputs directly without a single-use wrapper struct"
)]
pub fn build_in_process_wallet_server(
    lightwalletd_config: &LightwalletdConfig,
    runtime: &SupervisedRuntime,
    serving_pair_slot: WalletServingPairSlot,
    serving_readiness: zinder_query::WalletServingReadiness,
    tip_epochs: watch::Receiver<u64>,
    tip_witness: Option<(NodeTipWitness, tokio::task::JoinHandle<()>)>,
    mempool: Option<SharedMempoolSurface>,
) -> Result<
    InProcessLightwalletdServer<impl Future<Output = Result<(), std::io::Error>> + Send + 'static>,
    LightwalletdConfigError,
> {
    let readiness = serving_readiness.runtime_readiness();
    let node_broadcast = super::build_node_broadcast(
        lightwalletd_config.broadcaster.as_ref(),
        &lightwalletd_config.node_fallbacks,
    )?;
    let forwarded_reads = ForwardedReadLimit::new(lightwalletd_config.forwarded_reads);
    let wallet_query = WalletServingQuery::from_serving_pair_slot(serving_pair_slot)
        .with_node_broadcast(node_broadcast)
        .with_verified_cold_transactions(forwarded_reads.clone())
        .with_tree_state_replay_wait(lightwalletd_config.tree_state_replay_wait)
        .with_tree_state_replay_waiters_per_slot(
            lightwalletd_config.tree_state_replay_waiters_per_slot,
        );
    let mut grpc_adapter =
        LightwalletdGrpcAdapter::from_admitted_compatibility_query(wallet_query.clone())?;
    let (incoming, listen_addr) = listener::bind(lightwalletd_config.listen_addr)?;
    let cancel = runtime.stopping();
    let (node_tip_witness, node_tip_witness_handle) = tip_witness.map_or_else(
        || (NodeTipWitness::default(), None),
        |(witness, handle)| (witness, Some(handle)),
    );
    let tip_watcher: SharedTipChangeWatcher = Arc::new(InProcessTipChangeWatcher::new(tip_epochs));
    grpc_adapter = grpc_adapter
        .with_max_concurrent_block_range_streams(
            lightwalletd_config.max_concurrent_block_range_streams,
        )
        .with_stale_tip_limit(lightwalletd_config.stale_tip_limit)
        .with_tip_wait(configured_tip_wait(lightwalletd_config, &cancel))
        .with_node_tip_witness(node_tip_witness)
        .with_serving_readiness(readiness.clone())
        .with_donation_address(lightwalletd_config.donation_address.as_deref())
        .with_ping(configured_ping(lightwalletd_config, &cancel))
        .with_response_compression(lightwalletd_config.response_compression)
        .with_tip_change_watcher(tip_watcher);
    if let Some(surface) = mempool {
        grpc_adapter = grpc_adapter.with_mempool_surface(surface);
    }
    let node_readiness_handle = wallet_query.spawn_node_readiness_probe(
        serving_readiness,
        lightwalletd_config
            .broadcaster
            .as_ref()
            .and_then(|target| target.health.as_ref())
            .map_or_else(
                || std::time::Duration::from_millis(DEFAULT_NODE_HEALTH_POLL_INTERVAL_MS),
                |health| health.poll_interval,
            ),
        cancel,
    );
    let server = listener::serve(
        runtime,
        grpc_adapter.into_server(),
        incoming,
        lightwalletd_config,
        &readiness,
    )?;
    let (forwarded_read_warnings, stop_warnings) = forwarded_reads.spawn_refusal_warnings(
        ForwardedReadConfigSection::Compat,
        &runtime.serving_drained(),
    );
    let server = async move {
        let _stop_warnings = stop_warnings;
        server.await
    };
    let mut optional_tasks = vec![("forwarded-read-warnings", forwarded_read_warnings)];
    if let Some(handle) = node_tip_witness_handle {
        optional_tasks.push(("node-tip-witness", handle));
    }
    Ok(InProcessLightwalletdServer {
        listen_addr,
        server,
        core_tasks: vec![("lightwalletd-node-probe", node_readiness_handle)],
        optional_tasks,
    })
}

#[cfg(test)]
mod tests {
    use zinder_query::WalletServingReadiness;
    use zinder_runtime::{
        NodeUnavailableDetail, Readiness, ReadinessCause, ReadinessInput, ReadinessState,
    };

    #[test]
    fn in_process_serving_readiness_reaches_and_stays_ready_across_node_probe_updates() {
        let runtime = Readiness::new(ReadinessState::starting());
        let serving = WalletServingReadiness::for_in_process(runtime.clone());
        assert!(!runtime.report().is_ready);

        // Storage admission alone stays starting until the first node observation.
        serving.publish_in_process_pair_state(ReadinessState::ready(Some(10)));
        assert!(!runtime.report().is_ready);

        serving
            .canonical_admission()
            .publish_input(ReadinessInput::NodeSource, ReadinessCause::Ready);
        assert!(runtime.report().is_ready);
        assert_eq!(runtime.report().current_height, Some(10));

        // Subsequent node probe updates (healthy or degraded) keep serving ready.
        serving.canonical_admission().publish_input(
            ReadinessInput::NodeSource,
            ReadinessCause::NodeUnavailable(NodeUnavailableDetail::first_iteration(
                "http://127.0.0.1:8232",
                "transient node outage",
            )),
        );
        assert!(runtime.report().is_ready);
        serving
            .canonical_admission()
            .publish_input(ReadinessInput::NodeSource, ReadinessCause::Ready);
        assert!(runtime.report().is_ready);
        assert_eq!(runtime.report().current_height, Some(10));
    }
}
