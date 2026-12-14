//! The role table: every role `zinder` can launch, and everything the CLI,
//! the launch plan, the supervisor, and the aggregated readiness read about
//! it.
//!
//! [`ServiceRole::definition`] holds one row per role. What a role's exit
//! takes down, and whether the supervisor's `/readyz` waits for it, also
//! depend on the roles launched beside it: [`ServiceRole::failure_scope`]
//! resolves the row's [`ExitPolicy`] against the launch plan, and
//! [`ServiceRole::required_for_readyz`] its [`ReadinessRule`].

use std::{ffi::OsString, future::Future, pin::Pin, process::ExitCode};

use clap::{ValueEnum, builder::PossibleValue};
use zinder_runtime::{ServiceIdentity, ZinderConfig};

use crate::{
    config::{
        UnifiedConfigError,
        role_wiring::{self, RoleWiring},
    },
    ops::StartupStage,
};

/// A role `zinder` can launch, alone through `zinder run <role>` or
/// supervised by `zinder serve` and `zinder index`.
#[derive(Clone, Copy, Debug, Eq, Hash, PartialEq)]
pub enum ServiceRole {
    /// Canonical store writer and indexer.
    Ingest,
    /// Wallet projection writer.
    Projector,
    /// Materialized-view writer for the Explorer.
    Materializer,
    /// Native `ChainIndex` and `WalletIndex` reader.
    Query,
    /// Lightwalletd-compatible reader.
    CompatLightwalletd,
    /// `ExplorerQuery` reader.
    Explorer,
    /// Cipherscan-compatible REST adapter.
    CompatCipherscan,
}

/// Which part of Zinder a role belongs to.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum RoleTier {
    /// Builds or serves the canonical and wallet data that every deployment
    /// relies on.
    Core,
    /// An integration compiled into `zinder` that serves one product's
    /// protocol or views from Zinder's stores.
    Bundled,
}

/// Whether a role writes a store or serves reads from one.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum RoleKind {
    /// Writes a store that readers serve from.
    Writer,
    /// Serves reads to clients.
    Reader,
}

/// What the supervisor waits for after it starts a role and before it
/// starts the next one.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum StartupGateRule {
    /// Nothing: the next role starts at once.
    None,
    /// The canonical primary exists and `IngestControl` accepts connections.
    /// Applies only when the plan co-supervises the writer with its readers.
    CanonicalWriterListening,
    /// The wallet projection primary is READY. A restart finds it READY at
    /// once, while a first build keeps the readers back until it publishes.
    WalletPrimaryReady,
    /// The native query listener accepts connections. Applies only when a later role in
    /// the plan calls it.
    WalletQueryListening,
    /// `ExplorerQuery` accepts connections. Applies only when a later role in
    /// the plan calls it.
    ExplorerQueryListening,
}

/// What a role's exit takes down, before a launch plan resolves it into a
/// [`FailureScope`].
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum ExitPolicy {
    /// The exit stops the deployment wherever the role runs.
    StopDeployment,
    /// The supervisor restarts the role alone wherever it runs.
    Restart,
    /// The supervisor restarts the role alone while a core reader serves
    /// beside it. Without one, the role is the deployment's only reader, and
    /// its exit stops the deployment.
    RestartBesideCoreReader,
}

/// What a role's exit takes down in one launch plan.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum FailureScope {
    /// The deployment: the role's exit stops every role.
    Deployment,
    /// The role alone: its exit withdraws only its own routes while the
    /// supervisor restarts it, and the other roles keep running.
    Role,
}

/// When the supervisor's `/readyz` waits for a role.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum ReadinessRule {
    /// Only where the role's exit stops the deployment. A role that fails
    /// alone never holds `/readyz`, so its faults never take the other roles
    /// out of rotation.
    FollowsFailureScope,
    /// Wherever the role runs, including while the supervisor restarts it.
    /// Deployments route the role's public port behind the supervisor's
    /// `/readyz`, so the port must leave rotation while the role is down.
    Always,
}

/// A configuration section that belongs to roles rather than to the whole
/// deployment.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum RoleSection {
    /// `[ingest]`.
    Ingest,
    /// `[retention]`.
    Retention,
    /// `[materializer]`.
    Materializer,
    /// `[projector]`.
    Projector,
    /// `[projector_control]`.
    ProjectorControl,
    /// `[query]`.
    Query,
    /// `[compat]`.
    Compat,
    /// `[explorer]`.
    Explorer,
    /// `[cipherscan]`.
    Cipherscan,
}

impl RoleSection {
    /// Every role section.
    pub const ALL: [Self; 9] = [
        Self::Ingest,
        Self::Retention,
        Self::Materializer,
        Self::Projector,
        Self::ProjectorControl,
        Self::Query,
        Self::Compat,
        Self::Explorer,
        Self::Cipherscan,
    ];
}

/// A gRPC endpoint one role serves to the roles launched beside it.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum InternalEndpoint {
    /// The canonical writer's private `IngestControl` endpoint.
    IngestControl,
    /// The native index listener, serving `ChainIndex` and `WalletIndex`.
    WalletQuery,
    /// `ExplorerQuery`.
    ExplorerQuery,
}

/// Cuts a role's configuration from the shared one.
pub(crate) type FitRoleConfig =
    fn(&mut ZinderConfig, &RoleWiring) -> Result<(), UnifiedConfigError>;

/// Resolves a role's configuration as the role does at startup and renders
/// it as redacted TOML, or returns the role's error message.
pub(crate) type ValidateRoleConfig = fn(ZinderConfig) -> Result<String, String>;

/// How a launch plan configures a role.
#[derive(Clone, Copy, Debug)]
pub struct RoleConfig {
    /// The role sections the role reads. The plan clears every other role
    /// section from the role's configuration.
    pub sections: &'static [RoleSection],
    /// The endpoint the role serves to the roles launched beside it.
    pub serves: Option<InternalEndpoint>,
    /// The endpoints the role calls when the plan launches their servers
    /// beside it.
    pub calls: &'static [InternalEndpoint],
    /// Drops the shared fields the role must not see and adds the plan's
    /// wiring.
    pub(crate) fit: FitRoleConfig,
    /// Validates the configuration [`Self::fit`] produced.
    pub(crate) validate: ValidateRoleConfig,
}

/// The running role a [`RoleDefinition::entry_point`] returns.
pub type RoleRun = Pin<Box<dyn Future<Output = ExitCode> + Send>>;

/// One row of the role table.
#[derive(Clone, Copy, Debug)]
pub struct RoleDefinition {
    /// Role name used by `zinder run`, status payloads, and logs.
    pub name: &'static str,
    /// Other names `zinder run` accepts.
    pub aliases: &'static [&'static str],
    /// One-line description `zinder run --help` shows.
    pub summary: &'static str,
    /// The service the role runs as: its name in metrics and logs, and its
    /// default operational address.
    pub service: ServiceIdentity,
    /// Which part of Zinder the role belongs to.
    pub tier: RoleTier,
    /// Whether the role writes a store or serves reads.
    pub kind: RoleKind,
    /// Runs the role as the process entry point. The first argument is the
    /// program name.
    pub entry_point: fn(Vec<OsString>) -> RoleRun,
    /// What the supervisor waits for after starting the role.
    pub startup_gate: StartupGateRule,
    /// Stage the supervisor's `/readyz` reports while the role is not ready.
    pub startup_stage: Option<StartupStage>,
    /// What the role's exit takes down.
    pub exit_policy: ExitPolicy,
    /// When the supervisor's `/readyz` waits for the role.
    pub readiness: ReadinessRule,
    /// Whether the role reports the wallet chain it serves.
    pub reports_served_chain: bool,
    /// Whether the role advertises capabilities on its `/healthz`. The
    /// supervisor asks such a role again until it lists some.
    pub advertises_capabilities: bool,
    /// How a launch plan configures the role.
    pub config: RoleConfig,
}

impl ServiceRole {
    /// Every role, in the order `zinder run --help` lists them.
    ///
    /// The order also sets precedence. The supervisor's `/readyz` reports the
    /// startup stage of the first role in this order that is not ready, and
    /// its `/status` reports the served chain of the first role in this order
    /// that has one.
    pub const ALL: [Self; 7] = [
        Self::Ingest,
        Self::Projector,
        Self::Materializer,
        Self::Query,
        Self::CompatLightwalletd,
        Self::Explorer,
        Self::CompatCipherscan,
    ];

    /// Returns this role's row of the role table.
    #[must_use]
    #[allow(
        clippy::too_many_lines,
        reason = "one arm per role: the role table reads as one auditable contract"
    )]
    pub fn definition(self) -> RoleDefinition {
        match self {
            Self::Ingest => RoleDefinition {
                name: "ingest",
                aliases: &[],
                summary: "Canonical store writer and indexer",
                service: zinder_ingest::runtime::SERVICE,
                tier: RoleTier::Core,
                kind: RoleKind::Writer,
                entry_point: |args| {
                    Box::pin(zinder_ingest::runtime::run_process_from_args(
                        zinder_ingest::runtime::SERVICE.name,
                        args,
                    ))
                },
                startup_gate: StartupGateRule::CanonicalWriterListening,
                startup_stage: Some(StartupStage::BootstrappingCanonical),
                exit_policy: ExitPolicy::StopDeployment,
                readiness: ReadinessRule::FollowsFailureScope,
                reports_served_chain: false,
                advertises_capabilities: true,
                config: RoleConfig {
                    sections: &[RoleSection::Ingest, RoleSection::Retention],
                    serves: Some(InternalEndpoint::IngestControl),
                    calls: &[],
                    fit: role_wiring::ingest,
                    validate: |raw| {
                        let loaded = zinder_ingest::runtime::resolve_ingest_config_from_raw(raw)
                            .map_err(|error| error.to_string())?;
                        zinder_ingest::runtime::redacted_ingest_config_toml(&loaded)
                            .map_err(|error| error.to_string())
                    },
                },
            },
            Self::Projector => RoleDefinition {
                name: "projector",
                aliases: &["wallet-index"],
                summary: "Wallet projection writer",
                service: zinder_projector::runtime::SERVICE,
                tier: RoleTier::Core,
                kind: RoleKind::Writer,
                entry_point: |args| {
                    Box::pin(zinder_projector::runtime::run_process_from_args(
                        zinder_projector::runtime::SERVICE.name,
                        args,
                    ))
                },
                startup_gate: StartupGateRule::WalletPrimaryReady,
                startup_stage: Some(StartupStage::CatchingUpWalletProjection),
                exit_policy: ExitPolicy::StopDeployment,
                readiness: ReadinessRule::FollowsFailureScope,
                reports_served_chain: false,
                advertises_capabilities: false,
                config: RoleConfig {
                    sections: &[RoleSection::Projector, RoleSection::ProjectorControl],
                    serves: None,
                    calls: &[InternalEndpoint::IngestControl],
                    fit: role_wiring::projector,
                    validate: |raw| {
                        let loaded =
                            zinder_projector::runtime::resolve_projector_config_from_raw(raw)
                                .map_err(|error| error.to_string())?;
                        zinder_projector::runtime::projector_config_toml(&loaded)
                            .map_err(|error| error.to_string())
                    },
                },
            },
            Self::Materializer => RoleDefinition {
                name: "materializer",
                aliases: &[],
                summary: "Materialized-view writer for the Explorer",
                service: zinder_materializer::runtime::SERVICE,
                tier: RoleTier::Bundled,
                kind: RoleKind::Writer,
                entry_point: |args| {
                    Box::pin(zinder_materializer::runtime::run_process_from_args(
                        zinder_materializer::runtime::SERVICE.name,
                        args,
                    ))
                },
                // Nothing waits for the materializer: the Explorer attaches
                // its views once they exist.
                startup_gate: StartupGateRule::None,
                startup_stage: None,
                // The views are optional: the Explorer serves its canonical
                // methods without them.
                exit_policy: ExitPolicy::Restart,
                readiness: ReadinessRule::FollowsFailureScope,
                reports_served_chain: false,
                advertises_capabilities: false,
                config: RoleConfig {
                    sections: &[RoleSection::Materializer, RoleSection::Retention],
                    serves: None,
                    calls: &[InternalEndpoint::IngestControl],
                    fit: role_wiring::materializer,
                    validate: |raw| {
                        let loaded =
                            zinder_materializer::runtime::resolve_materializer_config_from_raw(raw)
                                .map_err(|error| error.to_string())?;
                        zinder_materializer::runtime::materializer_config_toml(&loaded)
                            .map_err(|error| error.to_string())
                    },
                },
            },
            Self::Query => RoleDefinition {
                name: "query",
                aliases: &["wallet-grpc"],
                summary: "Native `ChainIndex` and `WalletIndex` gRPC reader",
                service: zinder_query::runtime::SERVICE,
                tier: RoleTier::Core,
                kind: RoleKind::Reader,
                entry_point: |args| {
                    Box::pin(zinder_query::runtime::run_process_from_args(
                        zinder_query::runtime::SERVICE.name,
                        args,
                    ))
                },
                startup_gate: StartupGateRule::WalletQueryListening,
                startup_stage: None,
                exit_policy: ExitPolicy::StopDeployment,
                readiness: ReadinessRule::FollowsFailureScope,
                reports_served_chain: true,
                advertises_capabilities: true,
                config: RoleConfig {
                    sections: &[RoleSection::Query],
                    serves: Some(InternalEndpoint::WalletQuery),
                    calls: &[InternalEndpoint::IngestControl],
                    fit: role_wiring::query,
                    validate: |raw| {
                        let loaded = zinder_query::runtime::resolve_query_config_from_raw(raw)
                            .map_err(|error| error.to_string())?;
                        zinder_query::runtime::query_config_toml(&loaded)
                            .map_err(|error| error.to_string())
                    },
                },
            },
            Self::CompatLightwalletd => RoleDefinition {
                name: "compat-lightwalletd",
                aliases: &["lightwalletd"],
                summary: "Lightwalletd-compatible gRPC reader",
                service: zinder_compat_lightwalletd::runtime::SERVICE,
                tier: RoleTier::Bundled,
                kind: RoleKind::Reader,
                entry_point: |args| {
                    Box::pin(zinder_compat_lightwalletd::runtime::run_process_from_args(
                        zinder_compat_lightwalletd::runtime::SERVICE.name,
                        args,
                    ))
                },
                startup_gate: StartupGateRule::None,
                startup_stage: None,
                // Most wallets reach Zinder through this protocol, and
                // deployments route its port behind the supervisor's
                // `/readyz`. The deployment leaves rotation while the role
                // restarts, and stops if the role stays down.
                exit_policy: ExitPolicy::RestartBesideCoreReader,
                readiness: ReadinessRule::Always,
                reports_served_chain: true,
                advertises_capabilities: false,
                config: RoleConfig {
                    sections: &[RoleSection::Compat],
                    serves: None,
                    calls: &[InternalEndpoint::IngestControl],
                    fit: role_wiring::compat_lightwalletd,
                    validate: |raw| {
                        let loaded = zinder_compat_lightwalletd::runtime::resolve_lightwalletd_config_from_raw(raw)
                            .map_err(|error| error.to_string())?;
                        zinder_compat_lightwalletd::runtime::lightwalletd_config_toml(&loaded)
                            .map_err(|error| error.to_string())
                    },
                },
            },
            Self::Explorer => RoleDefinition {
                name: "explorer",
                aliases: &[],
                summary: "Explorer materialized-view gRPC reader",
                service: zinder_explorer::runtime::SERVICE,
                tier: RoleTier::Bundled,
                kind: RoleKind::Reader,
                entry_point: |args| {
                    Box::pin(zinder_explorer::runtime::run_process_from_args(
                        zinder_explorer::runtime::SERVICE.name,
                        args,
                    ))
                },
                startup_gate: StartupGateRule::ExplorerQueryListening,
                startup_stage: None,
                exit_policy: ExitPolicy::RestartBesideCoreReader,
                readiness: ReadinessRule::FollowsFailureScope,
                reports_served_chain: false,
                advertises_capabilities: true,
                config: RoleConfig {
                    sections: &[RoleSection::Explorer],
                    serves: Some(InternalEndpoint::ExplorerQuery),
                    calls: &[InternalEndpoint::WalletQuery],
                    fit: role_wiring::explorer,
                    validate: |raw| {
                        let loaded =
                            zinder_explorer::runtime::resolve_explorer_config_from_raw(raw)
                                .map_err(|error| error.to_string())?;
                        zinder_explorer::runtime::explorer_config_toml(&loaded)
                            .map_err(|error| error.to_string())
                    },
                },
            },
            Self::CompatCipherscan => {
                RoleDefinition {
                    name: "compat-cipherscan",
                    aliases: &["cipherscan"],
                    summary: "Cipherscan-compatible REST adapter",
                    service: zinder_compat_cipherscan::runtime::SERVICE,
                    tier: RoleTier::Bundled,
                    kind: RoleKind::Reader,
                    entry_point: |args| {
                        Box::pin(zinder_compat_cipherscan::runtime::run_process_from_args(
                            zinder_compat_cipherscan::runtime::SERVICE.name,
                            args,
                        ))
                    },
                    startup_gate: StartupGateRule::None,
                    startup_stage: None,
                    exit_policy: ExitPolicy::RestartBesideCoreReader,
                    readiness: ReadinessRule::FollowsFailureScope,
                    reports_served_chain: false,
                    advertises_capabilities: false,
                    config: RoleConfig {
                        sections: &[RoleSection::Cipherscan],
                        serves: None,
                        calls: &[
                            InternalEndpoint::ExplorerQuery,
                            InternalEndpoint::WalletQuery,
                        ],
                        fit: role_wiring::compat_cipherscan,
                        validate: |raw| {
                            let loaded = zinder_compat_cipherscan::runtime::resolve_cipherscan_config_from_raw(raw)
                            .map_err(|error| error.to_string())?;
                            zinder_compat_cipherscan::runtime::cipherscan_config_toml(&loaded)
                                .map_err(|error| error.to_string())
                        },
                    },
                }
            }
        }
    }

    /// Returns the role name used by `zinder run`, status payloads, and logs.
    #[must_use]
    pub fn label(self) -> &'static str {
        self.definition().name
    }

    /// Returns the service name the role reports in metrics and logs.
    #[must_use]
    pub fn service_name(self) -> &'static str {
        self.definition().service.name
    }

    /// Resolves this role's [`ExitPolicy`] when the plan launches it beside
    /// `launched`, which may include the role itself.
    #[must_use]
    pub fn failure_scope(self, launched: &[Self]) -> FailureScope {
        let core_reader_launched = launched.iter().any(|role| {
            let row = role.definition();
            row.tier == RoleTier::Core && row.kind == RoleKind::Reader
        });
        match self.definition().exit_policy {
            ExitPolicy::Restart => FailureScope::Role,
            ExitPolicy::RestartBesideCoreReader if core_reader_launched => FailureScope::Role,
            ExitPolicy::StopDeployment | ExitPolicy::RestartBesideCoreReader => {
                FailureScope::Deployment
            }
        }
    }

    /// Whether the supervisor's `/readyz` waits for this role when the plan
    /// launches it beside `launched`.
    #[must_use]
    pub fn required_for_readyz(self, launched: &[Self]) -> bool {
        match self.definition().readiness {
            ReadinessRule::Always => true,
            ReadinessRule::FollowsFailureScope => {
                self.failure_scope(launched) == FailureScope::Deployment
            }
        }
    }
}

impl ValueEnum for ServiceRole {
    fn value_variants<'a>() -> &'a [Self] {
        &Self::ALL
    }

    fn to_possible_value(&self) -> Option<PossibleValue> {
        let row = self.definition();
        Some(
            PossibleValue::new(row.name)
                .aliases(row.aliases.iter().copied())
                .help(row.summary),
        )
    }
}

#[cfg(test)]
mod tests {
    use std::collections::HashSet;

    use super::*;

    #[test]
    fn role_names_aliases_and_services_are_unique() {
        let mut names = HashSet::new();
        let mut services = HashSet::new();
        let mut ops_addrs = HashSet::new();
        for role in ServiceRole::ALL {
            let row = role.definition();
            for name in std::iter::once(row.name).chain(row.aliases.iter().copied()) {
                assert!(names.insert(name), "`{name}` names two roles");
            }
            assert!(services.insert(row.service.name), "{}", row.service.name);
            // A single host can run every role at once without a port conflict.
            assert!(
                ops_addrs.insert(row.service.default_ops_listen_addr),
                "{} shares its default ops address",
                row.name
            );
        }
    }

    #[test]
    fn every_role_section_is_read_by_a_role() {
        for section in RoleSection::ALL {
            assert!(
                ServiceRole::ALL.iter().any(|role| role
                    .definition()
                    .config
                    .sections
                    .contains(&section)),
                "no role reads {section:?}"
            );
        }
    }

    #[test]
    fn every_called_internal_endpoint_has_one_other_server() {
        for role in ServiceRole::ALL {
            for endpoint in role.definition().config.calls {
                assert_ne!(
                    role.definition().config.serves,
                    Some(*endpoint),
                    "{} calls its own {endpoint:?}",
                    role.label()
                );
                let servers = ServiceRole::ALL
                    .iter()
                    .filter(|server| server.definition().config.serves == Some(*endpoint))
                    .count();
                assert_eq!(servers, 1, "{} calls {endpoint:?}", role.label());
            }
        }
    }

    #[test]
    fn every_role_parses_from_its_name_and_aliases() {
        for role in ServiceRole::ALL {
            let row = role.definition();
            for name in std::iter::once(row.name).chain(row.aliases.iter().copied()) {
                assert_eq!(ServiceRole::from_str(name, false), Ok(role), "{name}");
            }
        }
    }

    #[test]
    fn core_roles_stop_the_deployment_wherever_they_run() {
        for role in ServiceRole::ALL {
            if role.definition().tier == RoleTier::Core {
                assert_eq!(
                    role.failure_scope(&[role]),
                    FailureScope::Deployment,
                    "{}",
                    role.label()
                );
            }
        }
    }

    #[test]
    fn a_bundled_reader_beside_a_core_reader_fails_alone() {
        let explorer_preset = [
            ServiceRole::Ingest,
            ServiceRole::Materializer,
            ServiceRole::Projector,
            ServiceRole::CompatLightwalletd,
            ServiceRole::Query,
            ServiceRole::Explorer,
            ServiceRole::CompatCipherscan,
        ];
        for role in [
            ServiceRole::Materializer,
            ServiceRole::Explorer,
            ServiceRole::CompatCipherscan,
        ] {
            assert_eq!(
                role.failure_scope(&explorer_preset),
                FailureScope::Role,
                "{}",
                role.label()
            );
            assert!(
                !role.required_for_readyz(&explorer_preset),
                "{}",
                role.label()
            );
        }
    }

    #[test]
    fn lightwalletd_compatibility_restarts_beside_query_and_holds_readiness() {
        let wallet_preset = [
            ServiceRole::Ingest,
            ServiceRole::Projector,
            ServiceRole::Query,
            ServiceRole::CompatLightwalletd,
        ];
        assert_eq!(
            ServiceRole::CompatLightwalletd.failure_scope(&wallet_preset),
            FailureScope::Role
        );
        assert!(ServiceRole::CompatLightwalletd.required_for_readyz(&wallet_preset));
    }

    #[test]
    fn lightwalletd_compatibility_as_the_only_reader_stops_the_deployment() {
        for launched in [
            &[ServiceRole::Ingest, ServiceRole::CompatLightwalletd][..],
            &[ServiceRole::CompatLightwalletd][..],
        ] {
            assert_eq!(
                ServiceRole::CompatLightwalletd.failure_scope(launched),
                FailureScope::Deployment,
                "{launched:?}"
            );
            assert!(ServiceRole::CompatLightwalletd.required_for_readyz(launched));
        }
    }

    #[test]
    fn a_bundled_reader_without_a_core_reader_stops_the_deployment() {
        assert_eq!(
            ServiceRole::Explorer.failure_scope(&[ServiceRole::Explorer]),
            FailureScope::Deployment
        );
        assert_eq!(
            ServiceRole::CompatCipherscan
                .failure_scope(&[ServiceRole::Explorer, ServiceRole::CompatCipherscan]),
            FailureScope::Deployment
        );
    }

    #[test]
    fn table_order_sets_stage_and_served_chain_precedence() {
        let position = |role| ServiceRole::ALL.iter().position(|&listed| listed == role);
        // Ingest's bootstrapping stage outranks the projector's catch-up.
        assert!(position(ServiceRole::Ingest) < position(ServiceRole::Projector));
        // Native query's served chain outranks the compatibility reader's.
        assert!(position(ServiceRole::Query) < position(ServiceRole::CompatLightwalletd));
    }

    #[test]
    fn the_materializer_fails_alone_without_a_reader() {
        assert_eq!(
            ServiceRole::Materializer.failure_scope(&[
                ServiceRole::Ingest,
                ServiceRole::Materializer,
                ServiceRole::Projector,
            ]),
            FailureScope::Role
        );
    }
}
