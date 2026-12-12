//! Deployable runtime service used by shared configuration defaults.

use std::fmt;

/// A deployable Zinder service process.
///
/// Adding a service requires a variant, which in turn forces its default
/// addresses and metrics label to be chosen explicitly. The string
/// returned by [`Self::service_name`] is stable across releases and is used as
/// the `service` Prometheus label.
#[derive(Clone, Copy, Debug, Eq, Hash, PartialEq, clap::ValueEnum)]
pub enum RuntimeService {
    /// Build and follow the canonical chain.
    Ingest,
    /// Build and follow the wallet projection.
    Projector,
    /// Serve the native `WalletQuery` API.
    WalletQuery,
    /// Serve the lightwalletd protocol.
    Lightwalletd,
    /// Serve the Cipherscan REST and WebSocket API.
    Cipherscan,
    /// Serve the native `ExplorerQuery` API.
    Explorer,
    /// Build Explorer materialized views.
    Materializer,
}

impl RuntimeService {
    /// Role name used by `zinder run`, supervisor status, and metrics.
    #[must_use]
    pub const fn label(self) -> &'static str {
        match self {
            Self::Ingest => "ingest",
            Self::Projector => "projector",
            Self::Materializer => "materializer",
            Self::WalletQuery => "wallet-query",
            Self::Lightwalletd => "lightwalletd",
            Self::Explorer => "explorer",
            Self::Cipherscan => "cipherscan",
        }
    }

    /// Canonical service ID used in metrics labels, log targets, and
    /// docs. Stable across releases.
    #[must_use]
    pub const fn service_name(self) -> &'static str {
        match self {
            Self::Ingest => "zinder-ingest",
            Self::Projector => "zinder-projector",
            Self::WalletQuery => "zinder-wallet-query",
            Self::Lightwalletd => "zinder-lightwalletd",
            Self::Cipherscan => "zinder-cipherscan",
            Self::Explorer => "zinder-explorer",
            Self::Materializer => "zinder-materializer",
        }
    }
}

impl fmt::Display for RuntimeService {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str(self.service_name())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use clap::ValueEnum;

    #[test]
    fn service_name_matches_display() {
        for service in RuntimeService::value_variants() {
            assert_eq!(
                service
                    .to_possible_value()
                    .as_ref()
                    .map(clap::builder::PossibleValue::get_name),
                Some(service.label())
            );
            assert_eq!(
                service.service_name(),
                format!("zinder-{}", service.label())
            );
            assert_eq!(service.service_name(), service.to_string());
        }
    }
}
