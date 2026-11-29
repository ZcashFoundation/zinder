//! Runtime memory gauges and periodic memory log lines for the ingest process.

use std::time::Duration;

use tokio::task::JoinHandle;
use tokio_util::sync::CancellationToken;
use zinder_runtime::RuntimeMemorySnapshot;

/// Default cadence for runtime memory gauges exported by the ingest process.
pub const DEFAULT_RUNTIME_MEMORY_METRICS_INTERVAL: Duration = Duration::from_secs(1);

/// Spawns the runtime memory gauge sampler for the ingest process.
///
/// Sampling in an independent task keeps `/metrics` fresh even while canonical
/// catch-up spends a long time inside a single work pass.
#[must_use = "drop the handle to detach the runtime memory sampler or await it for symmetric shutdown"]
pub fn spawn_runtime_memory_metrics_task(
    interval: Duration,
    cancel: CancellationToken,
) -> JoinHandle<()> {
    tokio::spawn(async move {
        let mut ticks_since_log: u32 = 0;
        loop {
            let snapshot = RuntimeMemorySnapshot::sample();
            record_runtime_memory_metrics(snapshot);
            if ticks_since_log == 0 {
                log_runtime_memory_observation(snapshot);
            }
            ticks_since_log = (ticks_since_log + 1) % RUNTIME_MEMORY_LOG_EVERY_TICKS;

            tokio::select! {
                () = cancel.cancelled() => return,
                () = tokio::time::sleep(interval) => {}
            }
        }
    })
}

/// Number of `interval` ticks between operational memory log lines.
///
/// The gauge sampler runs every second; logging every sample would flood the
/// deploy log, so the cgroup limit and pressure ratio surface roughly once a
/// minute. This is the denominator (`memory.high`/`memory.max`) that makes the
/// pressure ratio interpretable from logs alone.
const RUNTIME_MEMORY_LOG_EVERY_TICKS: u32 = 60;

/// Logs the cgroup memory limit, working set, anon memory, and pressure ratio at INFO.
///
/// Without this the container memory budget is only on the (often unscraped)
/// metrics endpoint, so memory pressure is hard to diagnose from logs. Best-effort and lossy: unset cgroup fields log as
/// `None`.
fn log_runtime_memory_observation(snapshot: RuntimeMemorySnapshot) {
    tracing::info!(
        target: "zinder::ingest",
        event = "runtime_memory_observed",
        cgroup_limit_bytes = ?snapshot.container_memory_budget_bytes(),
        cgroup_current_bytes = ?snapshot.cgroup_current_bytes,
        working_set_bytes = ?snapshot.working_set_bytes(),
        non_reclaimable_bytes = ?snapshot.non_reclaimable_bytes(),
        inactive_file_bytes = ?snapshot.cgroup_inactive_file_bytes,
        process_rss_anon_bytes = ?snapshot.process_rss_anon_bytes,
        pressure_ratio = ?snapshot.pressure_ratio(),
        "runtime memory observation",
    );
}

fn record_runtime_memory_metrics(snapshot: RuntimeMemorySnapshot) {
    if let Some(bytes) = snapshot.cgroup_current_bytes {
        metrics::gauge!("zinder_ingest_memory_current_bytes").set(u64_to_f64(bytes));
    }
    if let Some(bytes) = snapshot.cgroup_max_bytes {
        metrics::gauge!("zinder_ingest_memory_max_bytes").set(u64_to_f64(bytes));
    }
    if let Some(bytes) = snapshot.cgroup_high_bytes {
        metrics::gauge!("zinder_ingest_memory_high_bytes").set(u64_to_f64(bytes));
    }
    if let Some(bytes) = snapshot.cgroup_swap_current_bytes {
        metrics::gauge!("zinder_ingest_memory_swap_current_bytes").set(u64_to_f64(bytes));
    }
    if let Some(bytes) = snapshot.cgroup_anon_bytes {
        metrics::gauge!("zinder_ingest_memory_cgroup_anon_bytes").set(u64_to_f64(bytes));
    }
    if let Some(bytes) = snapshot.cgroup_file_bytes {
        metrics::gauge!("zinder_ingest_memory_cgroup_file_bytes").set(u64_to_f64(bytes));
    }
    if let Some(bytes) = snapshot.cgroup_inactive_file_bytes {
        metrics::gauge!("zinder_ingest_memory_cgroup_inactive_file_bytes").set(u64_to_f64(bytes));
    }
    if let Some(bytes) = snapshot.cgroup_active_file_bytes {
        metrics::gauge!("zinder_ingest_memory_cgroup_active_file_bytes").set(u64_to_f64(bytes));
    }
    if let Some(bytes) = snapshot.cgroup_kernel_bytes {
        metrics::gauge!("zinder_ingest_memory_cgroup_kernel_bytes").set(u64_to_f64(bytes));
    }
    if let Some(bytes) = snapshot.cgroup_slab_bytes {
        metrics::gauge!("zinder_ingest_memory_cgroup_slab_bytes").set(u64_to_f64(bytes));
    }
    if let Some(bytes) = snapshot.working_set_bytes() {
        metrics::gauge!("zinder_ingest_memory_working_set_bytes").set(u64_to_f64(bytes));
    }
    if let Some(bytes) = snapshot.process_rss_bytes {
        metrics::gauge!("zinder_ingest_process_rss_bytes").set(u64_to_f64(bytes));
    }
    if let Some(bytes) = snapshot.process_rss_anon_bytes {
        metrics::gauge!("zinder_ingest_process_rss_anon_bytes").set(u64_to_f64(bytes));
    }
    if let Some(ratio) = snapshot.pressure_ratio() {
        metrics::gauge!("zinder_ingest_memory_pressure_ratio").set(ratio);
    }
    if let Some(ratio) = snapshot.current_pressure_ratio() {
        metrics::gauge!("zinder_ingest_memory_current_pressure_ratio").set(ratio);
    }
}

#[allow(
    clippy::cast_precision_loss,
    reason = "Prometheus gauges use f64 samples; runtime memory values are diagnostic magnitudes"
)]
fn u64_to_f64(sample: u64) -> f64 {
    sample as f64
}
