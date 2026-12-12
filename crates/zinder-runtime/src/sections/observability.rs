//! Shared trace-export and wallet RPC log configuration.

use http::Uri;
use serde::{Deserialize, Serialize, Serializer};

use crate::config::Toggle;

const DEFAULT_SAMPLING_RATE: f64 = 0.1;

/// Resolved `[observability]` settings. Debug and TOML output redact the collector address.
#[derive(Clone, Default, Deserialize, PartialEq, Serialize)]
#[serde(try_from = "ObservabilitySection")]
pub struct ObservabilityConfig {
    #[serde(
        skip_serializing_if = "Option::is_none",
        serialize_with = "redact_endpoint"
    )]
    pub(crate) otlp_endpoint: Option<Uri>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(crate) trace_sampling_rate: Option<f64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(crate) wallet_rpc_log_sampling_rate: Option<f64>,
}

impl std::fmt::Debug for ObservabilityConfig {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("ObservabilityConfig")
            .field(
                "otlp_endpoint",
                &self.otlp_endpoint.as_ref().map(|_| "[REDACTED]"),
            )
            .field("trace_sampling_rate", &self.trace_sampling_rate)
            .field(
                "wallet_rpc_log_sampling_rate",
                &self.wallet_rpc_log_sampling_rate,
            )
            .finish()
    }
}

impl ObservabilityConfig {
    /// Whether the section has settings to include in redacted configuration output.
    #[must_use]
    pub const fn is_empty(&self) -> bool {
        self.otlp_endpoint.is_none()
            && self.trace_sampling_rate.is_none()
            && self.wallet_rpc_log_sampling_rate.is_none()
    }

    /// Fraction of successful wallet RPCs that log `wallet_rpc_completed`.
    /// Zero, the default, logs no wallet RPC; above zero, every failed call
    /// also logs.
    #[must_use]
    pub fn wallet_rpc_log_sampling_rate(&self) -> f64 {
        self.wallet_rpc_log_sampling_rate.unwrap_or_default()
    }
}

#[allow(
    clippy::ref_option,
    reason = "serde passes the endpoint field by reference"
)]
fn redact_endpoint<S: Serializer>(_: &Option<Uri>, serializer: S) -> Result<S::Ok, S::Error> {
    serializer.serialize_str("[REDACTED]")
}

#[derive(Default, Deserialize)]
#[serde(default, deny_unknown_fields)]
struct ObservabilitySection {
    otlp_endpoint: Toggle<String>,
    trace_sampling_rate: Option<f64>,
    wallet_rpc_log_sampling_rate: Option<f64>,
}

impl TryFrom<ObservabilitySection> for ObservabilityConfig {
    type Error = &'static str;

    fn try_from(section: ObservabilitySection) -> Result<Self, Self::Error> {
        let otlp_endpoint = match section.otlp_endpoint {
            Toggle::Defaulted | Toggle::Disabled => None,
            Toggle::Enabled(endpoint) => Some(parse_collector_endpoint(endpoint.trim())?),
        };
        if section
            .trace_sampling_rate
            .is_some_and(|rate| !(0.0..=1.0).contains(&rate))
        {
            return Err("observability.trace_sampling_rate must be between 0 and 1");
        }
        if section
            .wallet_rpc_log_sampling_rate
            .is_some_and(|rate| !(0.0..=1.0).contains(&rate))
        {
            return Err("observability.wallet_rpc_log_sampling_rate must be between 0 and 1");
        }
        let trace_sampling_rate = section
            .trace_sampling_rate
            .or_else(|| otlp_endpoint.as_ref().map(|_| DEFAULT_SAMPLING_RATE));
        Ok(Self {
            otlp_endpoint,
            trace_sampling_rate,
            wallet_rpc_log_sampling_rate: section.wallet_rpc_log_sampling_rate,
        })
    }
}

fn parse_collector_endpoint(endpoint: &str) -> Result<Uri, &'static str> {
    const INVALID: &str = "observability.otlp_endpoint must be an http or https origin without credentials, a path, a query, or a fragment";
    if endpoint.contains('#') {
        return Err(INVALID);
    }
    let endpoint = endpoint.parse::<Uri>().map_err(|_| INVALID)?;
    if !matches!(endpoint.scheme_str(), Some("http" | "https"))
        || !endpoint.authority().is_some_and(|authority| {
            !authority.host().is_empty()
                && !authority.as_str().contains('@')
                && (authority.as_str() == authority.host() || authority.port_u16().is_some())
        })
        || !matches!(endpoint.path(), "" | "/")
        || endpoint.query().is_some()
    {
        return Err(INVALID);
    }
    Ok(endpoint)
}
