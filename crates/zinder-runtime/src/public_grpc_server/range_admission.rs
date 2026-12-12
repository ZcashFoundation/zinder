//! Per-client admission for wallet block-range requests and responses.

use std::{
    collections::{HashMap, hash_map::Entry},
    net::{IpAddr, Ipv6Addr},
    num::NonZeroU32,
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    },
    time::Duration,
};

use http::Request;
use parking_lot::Mutex;
use serde::{Deserialize, Serialize};
use tokio::time::{Instant, sleep_until};
use tokio_util::task::AbortOnDropHandle;
use tonic::{Status, body::Body};
use zinder_proto::{status_for_reason, v1::ops::ErrorReason};

use super::{
    ClientAddressSource, PublicGrpcTls, RetryPushback, WalletRpcMetricsLayer, proxy_named_client,
    receive_slots::ClientFairnessKey, remote_address, trusted_networks::TrustedNetworks,
};
use crate::{ConfigError, RedactedCidrs};

const MAX_TRACKED_CLIENTS: usize = 4096;
const SCHEDULING_PROBE_PERIOD: Duration = Duration::from_millis(25);
const RANGE_REFUSALS: &str = "zinder_wallet_rpc_block_range_admission_refusals_total";

/// How the wallet listener groups simultaneous range requests into client quotas.
#[derive(Clone, Copy, Debug, Default, Deserialize, Serialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
#[non_exhaustive]
pub enum RangeClientKey {
    /// Key by IP address and source port when both are available.
    #[default]
    Connection,
    /// Key by IPv4 address or IPv6 /64, across ports and connections.
    Subnet,
}

/// Admission policy for block-range calls on one public wallet listener, as
/// its configuration section states it. [`GrpcRangeAdmission::resolve`] turns
/// it into the [`RangeAdmissionPolicy`] the listener applies.
#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(default, deny_unknown_fields)]
pub struct GrpcRangeAdmission {
    /// Maximum open block-range calls per client, including calls waiting to start.
    pub max_streams_per_client: NonZeroU32,
    /// How to group connections for the per-client quota.
    pub client_key: RangeClientKey,
    /// Scheduling delay in milliseconds that triggers shedding, when configured.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub max_scheduling_delay_ms: Option<NonZeroU32>,
    /// Peers whose block-range calls count only against process-wide limits,
    /// as a comma-separated CIDR allowlist (`"none"` to disable). Only the
    /// lightwalletd-compatible listener's section accepts it, because every
    /// range it serves takes a process-wide stream slot. Redacted in `Debug`
    /// and `Serialize` output.
    #[serde(skip_serializing_if = "RedactedCidrs::is_defaulted")]
    pub trusted_aggregator_cidrs: RedactedCidrs,
}

impl GrpcRangeAdmission {
    /// Returns whether every field equals this type's default.
    #[must_use]
    pub fn is_default(&self) -> bool {
        *self == Self::default()
    }

    pub(crate) fn compat_default() -> Self {
        Self {
            max_streams_per_client: NonZeroU32::MIN.saturating_add(15),
            ..Self::default()
        }
    }

    /// Validates this section for the `listener` configuration section, such
    /// as `compat`, and returns the policy the listener applies.
    ///
    /// A trusted aggregator is a peer, such as an Oblivious HTTP gateway, that
    /// carries many wallets over a few connections. It is matched by the
    /// address of the connection it sends on, or the address its PROXY
    /// preface names, never by a forwarding header.
    ///
    /// # Errors
    ///
    /// Rejects a malformed, empty, or overly broad trusted-aggregator
    /// allowlist, and an allowlist combined with built-in TLS (`tls`) or with
    /// HTTP client address forwarding.
    pub fn resolve(
        &self,
        listener: &str,
        client_address: ClientAddressSource,
        tls: Option<&PublicGrpcTls>,
    ) -> Result<RangeAdmissionPolicy, ConfigError> {
        let field = format!("{listener}.range_admission.trusted_aggregator_cidrs");
        let trusted_aggregators =
            TrustedNetworks::parse(&field, self.trusted_aggregator_cidrs.as_deref())?;
        if !trusted_aggregators.is_empty() {
            if tls.is_some() {
                return Err(ConfigError::invalid(format!(
                    "{field} cannot be combined with {listener}.tls: a trusted aggregator \
                     reaches a cleartext listener on a private network"
                )));
            }
            if client_address.trust_client_address_header() {
                return Err(ConfigError::invalid(format!(
                    "{field} cannot be combined with {listener}.trust_client_address_header"
                )));
            }
        }
        Ok(RangeAdmissionPolicy {
            section: Self {
                trusted_aggregator_cidrs: RedactedCidrs::from_resolved(
                    !trusted_aggregators.is_empty(),
                ),
                ..self.clone()
            },
            trusted_aggregators,
        })
    }
}

/// Block-range admission that one wallet listener applies, resolved from its
/// [`GrpcRangeAdmission`] section.
///
/// The default admits [`GrpcRangeAdmission::default`]'s calls per client and
/// trusts no aggregator.
#[derive(Clone, Debug, Default)]
pub struct RangeAdmissionPolicy {
    section: GrpcRangeAdmission,
    trusted_aggregators: TrustedNetworks,
}

impl RangeAdmissionPolicy {
    /// The section this policy was resolved from, with any trusted-aggregator
    /// allowlist replaced by a redaction marker.
    #[must_use]
    pub const fn section(&self) -> &GrpcRangeAdmission {
        &self.section
    }
}

impl Default for GrpcRangeAdmission {
    fn default() -> Self {
        Self {
            max_streams_per_client: NonZeroU32::MIN.saturating_add(3),
            client_key: RangeClientKey::Connection,
            max_scheduling_delay_ms: None,
            trusted_aggregator_cidrs: RedactedCidrs::Defaulted,
        }
    }
}

/// The quota a block-range call counts against.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum RangeQuota {
    /// The calling client's quota, keyed by the listener's client key. `None`
    /// collects the calls of peers without a known address.
    Client(Option<ClientFairnessKey>),
    /// No per-client quota: the peer is a trusted aggregator, which only
    /// process-wide limits bound.
    TrustedAggregator,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Refusal {
    ClientQuota,
    ClientCapacity,
    SchedulingDelay,
}

impl Refusal {
    const fn label(self) -> &'static str {
        match self {
            Self::ClientQuota => "client_quota",
            Self::ClientCapacity => "client_capacity",
            Self::SchedulingDelay => "scheduling_delay",
        }
    }

    fn status(self, surface: WalletRpcMetricsLayer) -> Status {
        let message = match self {
            Self::ClientQuota => "block-range stream limit reached for this client",
            Self::ClientCapacity => "block-range client tracking limit reached",
            Self::SchedulingDelay => "runtime overloaded; retry the block range",
        };
        let status = match surface {
            WalletRpcMetricsLayer::WalletQuery => {
                status_for_reason(ErrorReason::BlockRangeAdmissionRefused, message)
            }
            WalletRpcMetricsLayer::Lightwalletd => Status::unavailable(message),
        };
        RetryPushback::After(Duration::from_millis(250)).apply(status)
    }
}

#[derive(Debug)]
pub(super) struct RangeAdmissions {
    source: ClientAddressSource,
    policy: RangeAdmissionPolicy,
    clients: Mutex<HashMap<Option<ClientFairnessKey>, u32>>,
    probe: Option<SchedulingProbe>,
}

impl RangeAdmissions {
    pub(super) fn new(
        policy: RangeAdmissionPolicy,
        source: ClientAddressSource,
        surface: &'static str,
    ) -> Arc<Self> {
        metrics::describe_counter!(
            RANGE_REFUSALS,
            metrics::Unit::Count,
            "Wallet block-range calls refused by the public listener, by surface and reason."
        );
        for reason in [
            Refusal::ClientQuota,
            Refusal::ClientCapacity,
            Refusal::SchedulingDelay,
        ] {
            metrics::counter!(RANGE_REFUSALS, "surface" => surface, "reason" => reason.label())
                .absolute(0);
        }
        let probe = policy
            .section
            .max_scheduling_delay_ms
            .map(SchedulingProbe::spawn);
        Arc::new(Self {
            source,
            policy,
            clients: Mutex::default(),
            probe,
        })
    }

    pub(super) fn claim(
        self: &Arc<Self>,
        request: &Request<Body>,
        surface: WalletRpcMetricsLayer,
    ) -> Result<RangePermit, Status> {
        let peer = remote_address(request);
        let admitted =
            if peer.is_some_and(|peer| self.policy.trusted_aggregators.contains(peer.ip())) {
                self.claim_as_trusted_aggregator()
            } else {
                let peer = peer.map(ClientFairnessKey::Connection);
                let client = match self.source {
                    ClientAddressSource::Connection => peer,
                    ClientAddressSource::ProxyHeader => {
                        proxy_named_client(request.headers()).ok().or(peer)
                    }
                };
                self.claim_client(client)
            };
        admitted.map_err(|reason| {
            metrics::counter!(RANGE_REFUSALS, "surface" => surface.label(), "reason" => reason.label())
                .increment(1);
            reason.status(surface)
        })
    }

    fn shedding(&self) -> bool {
        self.probe
            .as_ref()
            .is_some_and(|probe| probe.delayed.load(Ordering::Relaxed))
    }

    fn claim_as_trusted_aggregator(self: &Arc<Self>) -> Result<RangePermit, Refusal> {
        if self.shedding() {
            return Err(Refusal::SchedulingDelay);
        }
        Ok(RangePermit {
            admissions: Arc::clone(self),
            quota: RangeQuota::TrustedAggregator,
        })
    }

    fn claim_client(
        self: &Arc<Self>,
        client: Option<ClientFairnessKey>,
    ) -> Result<RangePermit, Refusal> {
        if self.shedding() {
            return Err(Refusal::SchedulingDelay);
        }
        let client = client.map(|client| self.policy.section.client_key.bucket(client));
        {
            let mut clients = self.clients.lock();
            let tracked_clients = clients.len();
            match clients.entry(client) {
                Entry::Occupied(mut entry) => {
                    let open = entry.get_mut();
                    if *open >= self.policy.section.max_streams_per_client.get() {
                        return Err(Refusal::ClientQuota);
                    }
                    *open += 1;
                }
                Entry::Vacant(entry) => {
                    if tracked_clients >= MAX_TRACKED_CLIENTS {
                        return Err(Refusal::ClientCapacity);
                    }
                    entry.insert(1);
                }
            }
        }
        Ok(RangePermit {
            admissions: Arc::clone(self),
            quota: RangeQuota::Client(client),
        })
    }
}

impl RangeClientKey {
    const fn bucket(self, client: ClientFairnessKey) -> ClientFairnessKey {
        let ip = match (self, client) {
            (Self::Connection, ClientFairnessKey::Connection(_)) => return client,
            (_, ClientFairnessKey::Connection(address)) => address.ip(),
            (_, ClientFairnessKey::Address(ip)) => ip,
        }
        .to_canonical();
        let ip = match (self, ip) {
            (Self::Subnet, IpAddr::V6(ip)) => {
                IpAddr::V6(Ipv6Addr::from_bits(ip.to_bits() & (u128::MAX << 64)))
            }
            (_, ip) => ip,
        };
        ClientFairnessKey::Address(ip)
    }
}

pub(super) struct RangePermit {
    admissions: Arc<RangeAdmissions>,
    quota: RangeQuota,
}

impl Drop for RangePermit {
    fn drop(&mut self) {
        let RangeQuota::Client(client) = self.quota else {
            return;
        };
        let mut clients = self.admissions.clients.lock();
        if let Entry::Occupied(mut entry) = clients.entry(client) {
            if *entry.get() == 1 {
                entry.remove();
            } else {
                *entry.get_mut() -= 1;
            }
        }
    }
}

#[derive(Debug)]
struct SchedulingProbe {
    delayed: Arc<AtomicBool>,
    _task: AbortOnDropHandle<()>,
}

impl SchedulingProbe {
    fn spawn(threshold_ms: NonZeroU32) -> Self {
        let threshold = Duration::from_millis(u64::from(threshold_ms.get()));
        let delayed = Arc::new(AtomicBool::new(false));
        let task = tokio::spawn({
            let delayed = Arc::clone(&delayed);
            async move {
                loop {
                    let due = Instant::now() + SCHEDULING_PROBE_PERIOD;
                    sleep_until(due).await;
                    delayed.store(due.elapsed() >= threshold, Ordering::Relaxed);
                }
            }
        });
        Self {
            delayed,
            _task: AbortOnDropHandle::new(task),
        }
    }
}

#[cfg(test)]
mod tests {
    use std::net::{Ipv4Addr, SocketAddr};

    use eyre::{Result, eyre};
    use tonic::transport::server::TcpConnectInfo;

    use super::*;
    use crate::{PROXY_CLIENT_ADDRESS_HEADER, SecretInput, WalletQueryTlsSection};

    fn admissions(section: &GrpcRangeAdmission) -> Result<Arc<RangeAdmissions>> {
        Ok(RangeAdmissions::new(
            section.resolve("lightwalletd", ClientAddressSource::Connection, None)?,
            ClientAddressSource::Connection,
            "lightwalletd",
        ))
    }

    fn trusting(cidrs: &str) -> Result<GrpcRangeAdmission> {
        Ok(toml::from_str(&format!(
            "max_streams_per_client = 1\ntrusted_aggregator_cidrs = \"{cidrs}\""
        ))?)
    }

    /// A range request from `peer`, optionally naming `named` in the proxy header.
    fn range_request(peer: &str, named: Option<&str>) -> Result<Request<Body>> {
        let mut request = Request::new(Body::empty());
        if let Some(named) = named {
            request
                .headers_mut()
                .insert(PROXY_CLIENT_ADDRESS_HEADER, named.parse()?);
        }
        request.extensions_mut().insert(TcpConnectInfo {
            local_addr: None,
            remote_addr: Some(peer.parse()?),
        });
        Ok(request)
    }

    #[test]
    fn subnet_quota_groups_ipv6_prefixes_and_mapped_ipv4() -> Result<()> {
        let admissions = admissions(&GrpcRangeAdmission {
            max_streams_per_client: NonZeroU32::MIN,
            client_key: RangeClientKey::Subnet,
            ..GrpcRangeAdmission::default()
        })?;
        for (first, same_subnet, different_subnet) in [
            (
                "[2001:db8:1::1]:50",
                "[2001:db8:1::2]:51",
                "[2001:db8:2::1]:50",
            ),
            ("192.0.2.1:50", "[::ffff:192.0.2.1]:51", "192.0.2.2:50"),
        ] {
            let client = |addr: &str| {
                addr.parse::<SocketAddr>()
                    .map(ClientFairnessKey::Connection)
                    .map(Some)
            };
            let held = admissions
                .claim_client(client(first)?)
                .map_err(|reason| eyre!("{reason:?}"))?;
            assert_eq!(
                admissions.claim_client(client(same_subnet)?).err(),
                Some(Refusal::ClientQuota)
            );
            assert!(admissions.claim_client(client(different_subnet)?).is_ok());
            drop(held);
            assert!(admissions.claim_client(client(same_subnet)?).is_ok());
        }
        assert!(admissions.clients.lock().is_empty());
        Ok(())
    }

    #[test]
    fn loopback_connections_have_separate_quotas_only_with_connection_key() -> Result<()> {
        let client = |port| {
            Some(ClientFairnessKey::Connection(SocketAddr::from((
                Ipv4Addr::LOCALHOST,
                port,
            ))))
        };
        for (client_key, expected) in [
            (RangeClientKey::Connection, None),
            (RangeClientKey::Subnet, Some(Refusal::ClientQuota)),
        ] {
            let admissions = admissions(&GrpcRangeAdmission {
                max_streams_per_client: NonZeroU32::MIN,
                client_key,
                ..GrpcRangeAdmission::default()
            })?;
            let first = admissions
                .claim_client(client(10001))
                .map_err(|reason| eyre!("{reason:?}"))?;
            assert_eq!(admissions.claim_client(client(10002)).err(), expected);
            drop(first);
        }
        Ok(())
    }

    #[test]
    fn refuses_new_clients_at_capacity_and_recovers_after_a_release() -> Result<()> {
        let admissions = admissions(&GrpcRangeAdmission::default())?;
        let client = |index| Some(ClientFairnessKey::Address(Ipv4Addr::from(index).into()));
        let capacity = u32::try_from(MAX_TRACKED_CLIENTS)?;
        let mut permits = (0..capacity)
            .map(|index| admissions.claim_client(client(index)))
            .collect::<Result<Vec<_>, _>>()
            .map_err(|reason| eyre!("{reason:?}"))?;
        assert_eq!(
            admissions.claim_client(client(capacity)).err(),
            Some(Refusal::ClientCapacity)
        );
        assert!(admissions.claim_client(client(0)).is_ok());
        drop(permits.pop());
        assert!(admissions.claim_client(client(capacity)).is_ok());
        drop(permits);
        assert!(admissions.clients.lock().is_empty());
        Ok(())
    }

    #[tokio::test(start_paused = true)]
    async fn sheds_on_a_late_probe_and_recovers_on_the_first_timely_probe() -> Result<()> {
        let admissions = admissions(&GrpcRangeAdmission {
            max_scheduling_delay_ms: NonZeroU32::new(20),
            trusted_aggregator_cidrs: trusting("192.0.2.0/24")?.trusted_aggregator_cidrs,
            ..GrpcRangeAdmission::default()
        })?;
        let aggregator = range_request("192.0.2.7:50", None)?;
        tokio::task::yield_now().await;
        let existing = admissions.claim_client(None);
        assert!(existing.is_ok());
        tokio::time::advance(SCHEDULING_PROBE_PERIOD + Duration::from_millis(30)).await;
        tokio::task::yield_now().await;
        assert_eq!(
            admissions.claim_client(None).err(),
            Some(Refusal::SchedulingDelay)
        );
        let shed = admissions.claim(&aggregator, WalletRpcMetricsLayer::Lightwalletd);
        assert_eq!(
            shed.err().map(|status| status.code()),
            Some(tonic::Code::Unavailable)
        );
        assert_eq!(admissions.clients.lock().len(), 1);
        tokio::time::advance(SCHEDULING_PROBE_PERIOD).await;
        tokio::task::yield_now().await;
        assert!(admissions.claim_client(None).is_ok());
        assert!(
            admissions
                .claim(&aggregator, WalletRpcMetricsLayer::Lightwalletd)
                .is_ok()
        );
        Ok(())
    }

    #[test]
    fn trusted_aggregators_skip_the_client_quota_by_their_connection_address() -> Result<()> {
        let admissions = admissions(&trusting("192.0.2.0/24, 2001:db8:1::/64")?)?;
        let claim = |peer: &str, named: Option<&str>| {
            Ok::<_, eyre::Report>(admissions.claim(
                &range_request(peer, named)?,
                WalletRpcMetricsLayer::Lightwalletd,
            ))
        };
        let mut held = Vec::new();
        for peer in [
            "192.0.2.7:50",
            "[::ffff:192.0.2.7]:51",
            "[2001:db8:1::9]:52",
        ] {
            for _ in 0..8 {
                held.push(claim(peer, None)?.map_err(|status| eyre!("{status}"))?);
            }
        }
        assert!(admissions.clients.lock().is_empty());

        held.push(claim("198.51.100.1:50", None)?.map_err(|status| eyre!("{status}"))?);
        let refused = claim("198.51.100.1:50", None)?
            .err()
            .ok_or_else(|| eyre!("an untrusted peer passed its quota"))?;
        assert_eq!(refused.code(), tonic::Code::Unavailable);
        assert_eq!(
            refused.message(),
            "block-range stream limit reached for this client"
        );
        drop(held);
        assert!(admissions.clients.lock().is_empty());
        Ok(())
    }

    #[test]
    fn a_forwarding_header_never_makes_a_peer_a_trusted_aggregator() -> Result<()> {
        let policy = trusting("192.0.2.0/24")?.resolve(
            "lightwalletd",
            ClientAddressSource::Connection,
            None,
        )?;
        let admissions =
            RangeAdmissions::new(policy, ClientAddressSource::ProxyHeader, "lightwalletd");
        let spoofed = range_request("198.51.100.1:50", Some("192.0.2.7:50"))?;
        let held = admissions.claim(&spoofed, WalletRpcMetricsLayer::Lightwalletd);
        assert!(held.is_ok());
        assert_eq!(
            admissions
                .claim(&spoofed, WalletRpcMetricsLayer::Lightwalletd)
                .err()
                .map(|status| status.code()),
            Some(tonic::Code::Unavailable)
        );
        Ok(())
    }

    #[test]
    fn resolution_validates_and_redacts_the_trusted_aggregator_allowlist() -> Result<()> {
        let source = ClientAddressSource::Connection;
        for list in ["192.0.2.15", "192.0.2.0/24,", "0.0.0.0/0", "::/0"] {
            let error = trusting(list)?
                .resolve("lightwalletd", source, None)
                .err()
                .ok_or_else(|| eyre!("accepted {list:?}"))?;
            assert!(
                error
                    .to_string()
                    .contains("lightwalletd.range_admission.trusted_aggregator_cidrs requires"),
                "{error}"
            );
        }
        assert!(toml::from_str::<GrpcRangeAdmission>("trusted_aggregator_cidrs = \"\"").is_err());
        let disabled = trusting("none")?.resolve("lightwalletd", source, None)?;
        assert!(disabled.trusted_aggregators.is_empty());
        assert!(disabled.section().trusted_aggregator_cidrs.is_defaulted());

        let header = trusting("192.0.2.0/24")?
            .resolve("lightwalletd", ClientAddressSource::ProxyHeader, None)
            .err()
            .ok_or_else(|| eyre!("accepted a forwarding header"))?;
        assert!(
            header
                .to_string()
                .contains("cannot be combined with lightwalletd.trust_client_address_header"),
            "{header}"
        );
        let certified = rcgen::generate_simple_self_signed(vec!["127.0.0.1".to_owned()])?;
        let tls = PublicGrpcTls::resolve(
            "lightwalletd",
            WalletQueryTlsSection {
                cert_pem: Some(SecretInput::new(certified.cert.pem()).map_err(|e| eyre!(e))?),
                key_pem: Some(
                    SecretInput::new(certified.signing_key.serialize_pem())
                        .map_err(|e| eyre!(e))?,
                ),
                ..WalletQueryTlsSection::default()
            },
            source,
        )?;
        let with_tls = trusting("192.0.2.0/24")?
            .resolve("lightwalletd", source, Some(&tls))
            .err()
            .ok_or_else(|| eyre!("accepted built-in TLS"))?;
        assert!(
            with_tls
                .to_string()
                .contains("cannot be combined with lightwalletd.tls"),
            "{with_tls}"
        );
        assert!(
            GrpcRangeAdmission::default()
                .resolve("lightwalletd", source, Some(&tls))
                .is_ok()
        );

        let policy = trusting("192.0.2.0/24")?.resolve("lightwalletd", source, None)?;
        let printed = toml::to_string(policy.section())?;
        assert!(
            printed.contains("trusted_aggregator_cidrs = \"[REDACTED]\""),
            "{printed}"
        );
        for rendered in [
            printed,
            format!("{policy:?}"),
            format!("{:?}", trusting("192.0.2.0/24")?),
        ] {
            assert!(!rendered.contains("192.0.2"), "{rendered}");
        }
        Ok(())
    }
}
