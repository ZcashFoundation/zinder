//! The role table: every role `zinder` can launch, and everything the CLI,
//! the supervisor, and the aggregated readiness read about it.
//!
//! [`ServiceRole::definition`] holds one row per role. A role's exit policy
//! and readiness requirement are not fixed in its row:
//! [`ServiceRole::failure_scope`] derives them from the roles launched beside
//! it.

use std::{ffi::OsString, future::Future, pin::Pin, process::ExitCode};

use clap::{ValueEnum, builder::PossibleValue};
use zinder_runtime::ServiceIdentity;

use crate::ops::StartupStage;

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
    /// Native `WalletQuery` reader.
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
    /// protocol from Zinder's stores. Beside a core reader, its failure
    /// withdraws only its own routes.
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
    /// `WalletQuery` accepts connections. Applies only when a later role in
    /// the plan calls it.
    WalletQueryListening,
    /// `ExplorerQuery` accepts connections. Applies only when a later role in
    /// the plan calls it.
    ExplorerQueryListening,
}

/// What a role's exit takes down in one launch plan.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum FailureScope {
    /// The deployment: the role's exit stops every role.
    Deployment,
    /// The role alone: its exit withdraws its routes and removes it from the
    /// supervisor's `/readyz`, and the other roles keep running.
    Role,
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
    /// Whether the supervisor's `/readyz` waits for the role while it runs.
    pub gates_readiness: bool,
    /// Whether the role reports the wallet chain it serves.
    pub reports_served_chain: bool,
}

impl ServiceRole {
    /// Every role, in the order `zinder run --help` lists them.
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
                gates_readiness: true,
                reports_served_chain: false,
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
                gates_readiness: true,
                reports_served_chain: false,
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
                // The views are optional, so wallet roles serve without them.
                gates_readiness: false,
                reports_served_chain: false,
            },
            Self::Query => RoleDefinition {
                name: "query",
                aliases: &["wallet-grpc"],
                summary: "Native `WalletQuery` gRPC reader",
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
                gates_readiness: true,
                reports_served_chain: true,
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
                gates_readiness: true,
                reports_served_chain: true,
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
                gates_readiness: true,
                reports_served_chain: false,
            },
            Self::CompatCipherscan => RoleDefinition {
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
                gates_readiness: true,
                reports_served_chain: false,
            },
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

    /// Derives what this role's failure takes down when the plan launches
    /// it beside `launched`, which may include the role itself.
    ///
    /// A core role's failure stops the deployment. A bundled role's failure
    /// withdraws only its own routes, unless the role is a reader and the
    /// plan launches no core reader: then it is the deployment's only reader
    /// and its failure stops the deployment.
    #[must_use]
    pub fn failure_scope(self, launched: &[Self]) -> FailureScope {
        let row = self.definition();
        let core_reader_launched = launched.iter().any(|role| {
            let other = role.definition();
            other.tier == RoleTier::Core && other.kind == RoleKind::Reader
        });
        match (row.tier, row.kind) {
            (RoleTier::Bundled, RoleKind::Reader) if !core_reader_launched => {
                FailureScope::Deployment
            }
            (RoleTier::Bundled, RoleKind::Reader | RoleKind::Writer) => FailureScope::Role,
            (RoleTier::Core, RoleKind::Reader | RoleKind::Writer) => FailureScope::Deployment,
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
            ServiceRole::CompatLightwalletd,
            ServiceRole::Explorer,
            ServiceRole::CompatCipherscan,
        ] {
            assert_eq!(
                role.failure_scope(&explorer_preset),
                FailureScope::Role,
                "{}",
                role.label()
            );
        }
    }

    #[test]
    fn a_bundled_reader_without_a_core_reader_stops_the_deployment() {
        assert_eq!(
            ServiceRole::Explorer.failure_scope(&[ServiceRole::Explorer]),
            FailureScope::Deployment
        );
        assert_eq!(
            ServiceRole::CompatLightwalletd
                .failure_scope(&[ServiceRole::Ingest, ServiceRole::CompatLightwalletd]),
            FailureScope::Deployment
        );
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
