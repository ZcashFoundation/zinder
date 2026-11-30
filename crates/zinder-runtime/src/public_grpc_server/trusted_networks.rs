//! Operator allowlists of the networks a public listener trusts.

use std::{fmt, net::IpAddr, sync::Arc};

use ipnet::IpNet;

use crate::ConfigError;

const MAX_TRUSTED_CIDRS: usize = 64;

/// Networks named by a comma-separated CIDR allowlist. `Debug` never shows
/// them, because an allowlist describes the operator's private topology.
#[derive(Clone, Default)]
pub(super) struct TrustedNetworks(Arc<[IpNet]>);

impl fmt::Debug for TrustedNetworks {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str(self.redacted().unwrap_or("[]"))
    }
}

impl TrustedNetworks {
    /// Parses `cidrs`, naming `field` in the error. An omitted allowlist trusts
    /// no network.
    ///
    /// A prefix of zero would trust every peer, so it is rejected.
    pub(super) fn parse(field: &str, cidrs: Option<&str>) -> Result<Self, ConfigError> {
        let Some(cidrs) = cidrs else {
            return Ok(Self::default());
        };
        let invalid = || {
            ConfigError::invalid(format!(
                "{field} requires 1 to 64 comma-separated CIDRs with nonzero prefixes"
            ))
        };
        let mut networks = Vec::new();
        for cidr in cidrs.split(',') {
            let network = cidr.trim().parse::<IpNet>().map_err(|_| invalid())?;
            if networks.len() == MAX_TRUSTED_CIDRS || network.prefix_len() == 0 {
                return Err(invalid());
            }
            networks.push(network);
        }
        Ok(Self(networks.into()))
    }

    pub(super) fn is_empty(&self) -> bool {
        self.0.is_empty()
    }

    /// The redaction marker when any network is trusted.
    pub(super) fn redacted(&self) -> Option<&'static str> {
        (!self.is_empty()).then_some("[REDACTED]")
    }

    /// Whether `peer`, or the IPv4 address an IPv4-mapped `peer` carries,
    /// lies in a trusted network.
    pub(super) fn contains(&self, peer: IpAddr) -> bool {
        let canonical = peer.to_canonical();
        self.0
            .iter()
            .any(|network| network.contains(&peer) || network.contains(&canonical))
    }
}
