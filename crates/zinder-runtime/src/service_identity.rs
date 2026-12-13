//! How a deployable service identifies itself to the shared runtime.

use crate::ErrorChain;

/// Service name the canonical writer reports through `IngestControl`.
///
/// Readers compare an `IngestControl` endpoint's reported service name with
/// this value before they admit it.
pub const INGEST_SERVICE_NAME: &str = "zinder-ingest";

/// The facts the shared runtime needs about one deployable Zinder service.
///
/// Each service crate defines its own value, so the shared runtime names no
/// service. Functions that need only the name, such as
/// [`SupervisedRuntime::new`](crate::SupervisedRuntime::new), take
/// [`Self::name`] alone.
#[derive(Clone, Copy, Debug)]
pub struct ServiceIdentity {
    /// Stable service name, such as `zinder-query`. It is the `service`
    /// Prometheus label, the OTLP service name, and the service named in
    /// supervision logs, so it stays the same across releases.
    pub name: &'static str,
    /// Operational endpoint address the service binds, and its healthcheck
    /// probes, when `ops.listen_addr` is unset.
    pub default_ops_listen_addr: &'static str,
    /// Logs a fatal run failure as the service's own `*_run_failed` event.
    ///
    /// A tracing target is a compile-time constant, so each service logs on
    /// its own target here. [`emit_runtime_error`](crate::emit_runtime_error)
    /// calls it.
    pub log_run_failure: fn(&ErrorChain<'_>),
}

/// A service identity for tests of the shared runtime, which names no real
/// service.
#[cfg(test)]
pub(crate) const TEST_SERVICE: ServiceIdentity = ServiceIdentity {
    name: "zinder-test-service",
    default_ops_listen_addr: "127.0.0.1:9108",
    log_run_failure: log_test_service_run_failure,
};

#[cfg(test)]
fn log_test_service_run_failure(error: &ErrorChain<'_>) {
    tracing::error!(
        target: "zinder::test_service",
        event = "test_service_run_failed",
        error = %error,
        "test service run failed"
    );
}
