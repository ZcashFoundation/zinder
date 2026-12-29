//! Command-line parser definitions for the unified `zinder` binary.

use std::{ffi::OsString, net::SocketAddr, num::NonZeroU32, path::PathBuf};

use clap::{Args, Parser, Subcommand, ValueEnum};
use zinder_core::{
    Network,
    wire::{decode_zinder_native_chain_name, encode_zinder_native_chain_name},
};
use zinder_ingest::runtime::{
    IngestConfigOverrides,
    edge_snapshot::{
        BootstrapArgs, ExportArgs, ExportPoolArgs, PublishAvailabilityArgs, SignAvailabilityArgs,
        SnapshotCommand,
    },
};
use zinder_runtime::DeploymentProfile;
use zinder_wallet_projector::{
    recovery_archive::RecoveryCopyWorkers,
    runtime::{
        config::ProjectorConfigOverrides,
        recovery::{ArchiveArgs, RecoveryCommand, ValidationArgs},
    },
};

use crate::roles::ServiceRole;

/// Git SHA embedded at build time by `services/zinder/build.rs`.
pub const BUILD_GIT_SHA: &str = env!("BUILD_GIT_SHA");

/// Version string reported by `zinder --version`, including Git provenance.
pub const CLI_VERSION: &str = concat!(env!("CARGO_PKG_VERSION"), " (", env!("BUILD_GIT_SHA"), ")");

/// Top-level command-line interface for the unified `zinder` runtime.
#[derive(Debug, Parser)]
#[command(name = "zinder")]
#[command(about = "Unified Zinder Zcash indexing, projection, and wallet serving runtime")]
#[command(version = CLI_VERSION)]
pub struct Cli {
    /// Subcommand to run.
    #[command(subcommand)]
    pub command: Command,
}

/// Top-level `zinder` subcommands.
#[derive(Debug, Subcommand)]
pub enum Command {
    /// Supervise the full set of roles for the selected deployment preset.
    Serve(ServeArgs),
    /// Run the canonical writer and operational health endpoint.
    Index(IndexArgs),
    /// Run a single split-process service role directly.
    Run(RunArgs),
    /// Export or bootstrap signed canonical edge snapshots.
    Snapshot(SnapshotArgs),
    /// Create, verify, or restore coherent private wallet backups.
    Backup(BackupArgs),
    /// Print or validate effective configuration across active roles.
    Config(ConfigArgs),
    /// Probe the operational `/healthz` or `/readyz` HTTP endpoint.
    Healthcheck(HealthcheckArgs),
    /// Inspect or upgrade the schema of the canonical store and of the
    /// PostgreSQL wallet.
    #[command(subcommand)]
    Migrate(MigrateCommand),
    /// Run read-only preflight checks against config, storage, and upstream nodes.
    Doctor(DoctorArgs),
    /// Check read-only `CompactTxStreamer` compatibility of one or two endpoints.
    #[command(subcommand)]
    Compat(CompatCommand),
    /// Inspect a private information retrieval (PIR) service alongside Zinder.
    #[command(subcommand)]
    Pir(PirCommand),
    /// Run standalone developer test tools.
    #[command(subcommand)]
    Dev(DevCommand),
}

/// Schema inspection and upgrades under `zinder migrate`, for the canonical
/// store and, on PostgreSQL, the wallet schema.
///
/// No command contacts the node. `status` and `plan` change nothing and take
/// neither the store's exclusive lock nor a writer lease. On PostgreSQL they
/// hold a transaction-scoped `ACCESS SHARE` lock on each metadata table they
/// read.
#[derive(Debug, Subcommand)]
pub enum MigrateCommand {
    /// Report each store's schema admission for this binary.
    Status(MigrateStatusArgs),
    /// Explain who acts next, what they do, and what is still unknown.
    Plan(MigrateScopeArgs),
    /// Upgrade the PostgreSQL canonical store, and then the PostgreSQL
    /// wallet schema, to this binary's schema.
    ///
    /// Connects as the schema owner through `storage.postgres.migrate_url*`.
    /// It stops each store's writers and readers until its step finishes,
    /// and continues a step that an earlier run left unfinished. A `RocksDB`
    /// store needs no command: `zinder index` upgrades it when it starts.
    Apply(MigrateScopeArgs),
}

/// Store selection shared by every `zinder migrate` command.
///
/// The store, engine, and network come from the same configuration
/// `zinder index` and the readers load. `status` and `plan` read PostgreSQL
/// through the canonical and wallet reader URLs only. The wallet schema is
/// part of a command only where the deployment keeps a wallet on PostgreSQL,
/// which the `wallet` preset alone does.
#[derive(Clone, Debug, Args)]
pub struct MigrateScopeArgs {
    /// Deployment preset (`light-wallet`, `wallet`, `explorer`), as passed
    /// to `zinder index`. Without it, `deployment.preset` decides.
    #[arg(long)]
    pub preset: Option<Preset>,
    /// Base data directory from which the canonical store path derives.
    #[arg(long = "data-dir")]
    pub data_dir: Option<PathBuf>,
    /// TOML configuration file loaded before `ZINDER_*` environment variables.
    #[arg(long = "config")]
    pub config_path: Option<PathBuf>,
}

/// Options for `zinder migrate status`.
#[derive(Clone, Debug, Args)]
pub struct MigrateStatusArgs {
    /// Store selection.
    #[command(flatten)]
    pub scope: MigrateScopeArgs,
    /// Print the status document as JSON on stdout.
    #[arg(long)]
    pub json: bool,
}

/// Options for `zinder doctor`.
#[derive(Clone, Debug, Args)]
pub struct DoctorArgs {
    /// Deployment preset (`light-wallet`, `wallet`, `explorer`).
    #[arg(long)]
    pub preset: Option<Preset>,
    /// Validate and probe a reader-only deployment (`zinder serve --readers-only`).
    #[arg(long = "readers-only")]
    pub readers_only: bool,
    /// Base data directory from which canonical, wallet, and secondary paths derive.
    #[arg(long = "data-dir")]
    pub data_dir: Option<PathBuf>,
    /// Combined TOML configuration file loaded before `ZINDER_*` environment variables.
    #[arg(long = "config")]
    pub config_path: Option<PathBuf>,
    /// Optional live Zinder operational HTTP (`[ops]`) socket address to probe via `/readyz`.
    #[arg(long = "ops-addr")]
    pub ops_addr: Option<SocketAddr>,
    /// Print one JSON report on stdout.
    #[arg(long)]
    pub json: bool,
}

/// Compatibility verification commands under `zinder compat`.
#[derive(Debug, Subcommand)]
pub enum CompatCommand {
    /// Run read-only `CompactTxStreamer` checks against a candidate endpoint
    /// and an optional reference endpoint.
    Check(CompatCheckArgs),
}

/// Options for `zinder compat check`.
#[derive(Clone, Debug, Args)]
pub struct CompatCheckArgs {
    /// Candidate lightwalletd-compatible gRPC endpoint origin (`http://` or `https://`).
    #[arg(long, value_name = "URL")]
    pub candidate: String,
    /// Optional reference lightwalletd-compatible gRPC endpoint origin to compare against.
    #[arg(long, value_name = "URL")]
    pub reference: Option<String>,
    /// Expected network (`mainnet`, `testnet`, or `regtest`).
    #[arg(long, value_enum)]
    pub network: Option<CompatNetwork>,
    /// Optional PEM CA certificate file for `https://` endpoints.
    #[arg(long = "ca-cert", value_name = "PATH")]
    pub ca_cert: Option<PathBuf>,
    /// Per-call and connect timeout in milliseconds (must be greater than zero).
    #[arg(long = "timeout-ms", default_value = "10000")]
    pub timeout_ms: u64,
    /// Allow plaintext `http://` connections to non-loopback hosts.
    #[arg(long = "allow-plaintext-non-loopback")]
    pub allow_plaintext_non_loopback: bool,
    /// Print one JSON report on stdout.
    #[arg(long)]
    pub json: bool,
}

/// Network selector accepted by `zinder compat check --network`.
#[derive(Clone, Copy, Debug, Eq, PartialEq, ValueEnum)]
pub enum CompatNetwork {
    /// Zcash Mainnet (`chainName = "main"`).
    Mainnet,
    /// Zcash Testnet (`chainName = "test"`).
    Testnet,
    /// Zcash Regtest (`chainName = "test"` or `"regtest"`).
    Regtest,
}

impl CompatNetwork {
    /// Returns the lowercase CLI name for this network.
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Mainnet => "mainnet",
            Self::Testnet => "testnet",
            Self::Regtest => "regtest",
        }
    }
}

/// Read-only checks for an independently operated PIR service.
#[derive(Debug, Subcommand)]
pub enum PirCommand {
    /// Compare transparent history and transaction display with the lightwalletd tip.
    ///
    /// Reads public metadata only. Each publication must reach the observed
    /// tip and match its block hash. No wallet address or transaction ID is needed.
    Check(PirCheckArgs),
}

/// Endpoint pair for `zinder pir check`.
#[derive(Debug, Args)]
pub struct PirCheckArgs {
    /// PIR server origin without a product path. HTTP is accepted only on loopback.
    #[arg(long, value_name = "URL", default_value = "http://127.0.0.1:8090")]
    pub server: String,
    /// Zinder lightwalletd gRPC origin. HTTP is accepted only on loopback.
    #[arg(long, value_name = "URL", default_value = "http://127.0.0.1:9067")]
    pub lightwalletd: String,
    /// Expected chain (zcash-mainnet, zcash-testnet, or zcash-regtest).
    #[arg(long, default_value = "zcash-mainnet", value_parser = decode_zinder_native_chain_name)]
    pub network: Network,
    /// Print one JSON report, including when a publication is behind or unavailable.
    #[arg(long)]
    pub json: bool,
}

/// Developer tools isolated from the indexing and serving runtimes.
#[derive(Debug, Subcommand)]
pub enum DevCommand {
    /// Run a scriptable in-memory wallet test server.
    Darkside(DarksideArgs),
}

/// Options for `zinder dev darkside`.
#[derive(Debug, Args)]
pub struct DarksideArgs {
    /// Test listener address. Specify port zero to allocate a free port.
    #[arg(long, default_value = "127.0.0.1:9067")]
    pub listen_addr: SocketAddr,
    /// Allow an unauthenticated test listener on a non-loopback address.
    #[arg(long)]
    pub allow_non_loopback: bool,
    /// Maximum server lifetime in seconds.
    #[arg(long, default_value = "1800")]
    pub timeout_secs: NonZeroU32,
    /// Browser origin to allow for gRPC-Web, such as `http://127.0.0.1:5173`.
    #[arg(long)]
    pub grpc_web_origin: Option<String>,
    /// Allow URL-based staging from this HTTP(S) fixture origin.
    #[arg(long)]
    pub fixture_origin: Option<String>,
    /// Reject valid broadcasts to exercise wallet send failure handling.
    #[arg(long)]
    pub reject_broadcasts: bool,
}

/// Coordinated deployment preset for `zinder serve`, `zinder index`, and `zinder config`.
#[derive(Clone, Copy, Debug, Default, Eq, Hash, PartialEq, ValueEnum)]
pub enum Preset {
    /// Canonical writer plus lightwalletd-compatible reader without wallet projection.
    #[value(name = "light-wallet")]
    LightWallet,
    /// Full wallet serving over canonical and wallet projection stores.
    #[default]
    Wallet,
    /// Full wallet serving plus explorer views, `ExplorerQuery`, and Cipherscan compat.
    Explorer,
}

impl Preset {
    /// Maps this CLI preset onto the shared [`DeploymentProfile`].
    #[must_use]
    pub const fn deployment_profile(self) -> DeploymentProfile {
        match self {
            Self::LightWallet => DeploymentProfile::LightWallet,
            Self::Wallet => DeploymentProfile::Wallet,
            Self::Explorer => DeploymentProfile::Explorer,
        }
    }

    /// Returns the kebab-case preset name.
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        self.deployment_profile().as_str()
    }
}

/// CLI options for `zinder serve`.
#[derive(Clone, Debug, Args)]
pub struct ServeArgs {
    /// Deployment preset (`light-wallet`, `wallet`, `explorer`).
    #[arg(long)]
    pub preset: Option<Preset>,
    /// Run stateless reader roles only without `ingest` or `projector`.
    #[arg(long = "readers-only")]
    pub readers_only: bool,
    /// Retain full raw block blobs (`storage.full_blocks = true`).
    #[arg(long = "full-blocks")]
    pub full_blocks: bool,
    /// Base data directory from which canonical, wallet, and secondary paths derive.
    #[arg(long = "data-dir")]
    pub data_dir: Option<PathBuf>,
    /// Combined TOML configuration file loaded before `ZINDER_*` environment variables.
    #[arg(long = "config")]
    pub config_path: Option<PathBuf>,
    /// Print the effective redacted configuration without opening stores or binding sockets.
    #[arg(long = "print-config")]
    pub print_config: bool,
}

/// CLI options for `zinder index`.
#[derive(Clone, Debug, Args)]
pub struct IndexArgs {
    /// Deployment preset (`light-wallet`, `wallet`, `explorer`).
    #[arg(long)]
    pub preset: Option<Preset>,
    /// Retain full raw block blobs (`storage.full_blocks = true`).
    #[arg(long = "full-blocks")]
    pub full_blocks: bool,
    /// Base data directory from which canonical storage paths derive.
    #[arg(long = "data-dir")]
    pub data_dir: Option<PathBuf>,
    /// TOML configuration file loaded before `ZINDER_*` environment variables.
    #[arg(long = "config")]
    pub config_path: Option<PathBuf>,
    /// Print the effective redacted configuration without opening stores or binding sockets.
    #[arg(long = "print-config")]
    pub print_config: bool,
}

/// CLI options for `zinder run <role> [args...]`.
#[derive(Debug, Args)]
pub struct RunArgs {
    /// Individual service role to run.
    pub role: ServiceRole,
    /// Arguments forwarded verbatim to the selected role entrypoint.
    #[arg(trailing_var_arg = true, allow_hyphen_values = true)]
    pub args: Vec<OsString>,
}

/// CLI options for `zinder snapshot`.
#[derive(Debug, Args)]
pub struct SnapshotArgs {
    /// TOML configuration file loaded before environment variables and overrides.
    #[arg(long = "config", global = true)]
    pub config_path: Option<PathBuf>,
    /// Network name, such as `zcash-regtest`.
    #[arg(long, global = true)]
    pub network: Option<String>,
    /// Upstream node source (`zebra-json-rpc` or `zebra-indexer-grpc`).
    #[arg(long = "node-source", global = true)]
    pub node_source: Option<String>,
    /// Upstream Zebra JSON-RPC URL.
    #[arg(long = "json-rpc-addr", global = true)]
    pub json_rpc_addr: Option<String>,
    /// Node auth method (`none`, `basic`, or `cookie`).
    #[arg(long = "node-auth-method", global = true)]
    pub node_auth_method: Option<String>,
    /// Node basic-auth username.
    #[arg(long = "node-auth-username", global = true)]
    pub node_auth_username: Option<String>,
    /// Path to the Zebra cookie file.
    #[arg(long = "node-auth-path", global = true)]
    pub node_auth_path: Option<PathBuf>,
    /// Canonical `RocksDB` primary store path.
    #[arg(long = "storage-path", global = true)]
    pub storage_path: Option<PathBuf>,
    /// Upstream node RPC request timeout in seconds.
    #[arg(long = "request-timeout-secs", global = true)]
    pub request_timeout_secs: Option<u64>,
    /// Maximum JSON-RPC response body size in bytes.
    #[arg(long = "max-response-bytes", global = true)]
    pub max_response_bytes: Option<u64>,
    /// Canonical replacement-depth policy window.
    #[arg(long = "reorg-window-blocks", global = true)]
    pub reorg_window_blocks: Option<u32>,
    /// Initial checkpoint height for checkpointed bootstrap construction.
    #[arg(long = "checkpoint-height", global = true)]
    pub checkpoint_height: Option<u32>,
    /// Snapshot action to run.
    #[command(subcommand)]
    pub action: SnapshotAction,
}

impl SnapshotArgs {
    /// Converts these snapshot CLI flags into [`IngestConfigOverrides`].
    #[must_use]
    pub fn into_parts(self) -> (SnapshotCommand, Option<PathBuf>, IngestConfigOverrides) {
        let command = match self.action {
            SnapshotAction::ExportEdgeSnapshot(args) => SnapshotCommand::ExportEdgeSnapshot(args),
            SnapshotAction::ExportPoolSnapshot(args) => SnapshotCommand::ExportPoolSnapshot(args),
            SnapshotAction::SignAvailability(args) => SnapshotCommand::SignAvailability(args),
            SnapshotAction::PublishAvailability(args) => SnapshotCommand::PublishAvailability(args),
            SnapshotAction::BootstrapFromSnapshot(args) => {
                SnapshotCommand::BootstrapFromSnapshot(args)
            }
        };
        let overrides = IngestConfigOverrides {
            network: self.network,
            node_source: self.node_source,
            json_rpc_addr: self.json_rpc_addr,
            node_auth_method: self.node_auth_method,
            node_auth_username: self.node_auth_username,
            node_auth_path: self.node_auth_path,
            storage_path: self.storage_path,
            request_timeout_secs: self.request_timeout_secs,
            max_response_bytes: self.max_response_bytes,
            reorg_window_blocks: self.reorg_window_blocks,
            checkpoint_height: self.checkpoint_height,
            ..Default::default()
        };
        (command, self.config_path, overrides)
    }
}

/// Edge-snapshot and public settled-segment pool operations under `zinder snapshot`.
#[derive(Debug, Subcommand)]
pub enum SnapshotAction {
    /// Export a signed canonical edge-snapshot bundle.
    #[command(name = "export-edge-snapshot")]
    ExportEdgeSnapshot(ExportArgs),
    /// Export a settled canonical store into the public v1 pool layout.
    #[command(name = "export-pool-snapshot")]
    ExportPoolSnapshot(Box<ExportPoolArgs>),
    /// Prepare, sign, or assemble a v1 availability envelope (supports KMS/offline keys).
    #[command(name = "sign-availability")]
    SignAvailability(Box<SignAvailabilityArgs>),
    /// Publish a signed availability envelope to a local pool directory or S3/R2 bucket.
    #[command(name = "publish-availability")]
    PublishAvailability(Box<PublishAvailabilityArgs>),
    /// Bootstrap and verify a canonical store from a signed snapshot or pool availability URL.
    #[command(name = "bootstrap-from-snapshot")]
    BootstrapFromSnapshot(Box<BootstrapArgs>),
}

/// CLI options for `zinder backup`.
#[derive(Debug, Args)]
pub struct BackupArgs {
    /// TOML configuration file loaded before environment and CLI overrides.
    #[arg(long = "config", global = true)]
    pub config_path: Option<PathBuf>,
    /// Zinder-native network name.
    // Clap shares a global argument's value with any subcommand argument of the
    // same id, so this must keep the value type of `ArchiveArgs::network`.
    #[arg(long, global = true, value_parser = decode_zinder_native_chain_name)]
    pub network: Option<Network>,
    /// Loopback projector control `gRPC` listen address used for checkpoint capture.
    #[arg(long = "projector-control-listen-addr", global = true)]
    pub projector_control_listen_addr: Option<SocketAddr>,
    /// Bearer token file authenticating requests to projector owner control.
    #[arg(long = "projector-control-token-path", global = true)]
    pub projector_control_bearer_token_path: Option<PathBuf>,
    /// Shared state-bundle candidate root matching projector configuration.
    #[arg(long = "projector-control-checkpoint-staging-root", global = true)]
    pub projector_control_checkpoint_staging_root: Option<PathBuf>,
    /// Backup operation to execute.
    #[command(subcommand)]
    pub action: BackupAction,
}

impl BackupArgs {
    /// Converts these CLI arguments into a projector [`RecoveryCommand`] and overrides.
    #[must_use]
    pub fn into_parts(self) -> (RecoveryCommand, Option<PathBuf>, ProjectorConfigOverrides) {
        let command = match self.action {
            BackupAction::Create {
                archive,
                capture_timeout_seconds,
                copy_workers,
                validation,
            } => RecoveryCommand::Backup {
                archive,
                capture_timeout_seconds,
                copy_workers,
                validation,
            },
            BackupAction::Verify(args) => RecoveryCommand::Verify(args),
            BackupAction::Restore {
                backup,
                into,
                copy_workers,
            } => RecoveryCommand::Restore {
                backup,
                into,
                copy_workers,
            },
        };
        let overrides = ProjectorConfigOverrides {
            network: self
                .network
                .map(|network| encode_zinder_native_chain_name(network).to_owned()),
            projector_control_listen_addr: self.projector_control_listen_addr,
            projector_control_bearer_token_path: self.projector_control_bearer_token_path,
            projector_control_checkpoint_staging_root: self
                .projector_control_checkpoint_staging_root,
            ..Default::default()
        };
        (command, self.config_path, overrides)
    }
}

/// Backup lifecycle operations under `zinder backup`.
#[derive(Debug, Subcommand)]
pub enum BackupAction {
    /// Capture canonical and wallet stores via the running projector into a sealed backup.
    Create {
        /// Destination archive directory.
        #[arg(long)]
        archive: PathBuf,
        /// Maximum seconds to wait for the capture receipt from projector owner control.
        #[arg(long, default_value = "3600", value_name = "SECONDS")]
        capture_timeout_seconds: NonZeroU32,
        /// Number of files to copy at once (1-32). Defaults to available CPUs, capped at 8.
        #[arg(long, default_value_t)]
        copy_workers: RecoveryCopyWorkers,
        /// Bounded verification memory settings.
        #[command(flatten)]
        validation: ValidationArgs,
    },
    /// Verify a sealed backup archive against its expected manifest SHA-256 digest.
    Verify(ArchiveArgs),
    /// Restore a verified backup archive into a fresh directory.
    Restore {
        /// Archive identity and verification parameters.
        #[command(flatten)]
        backup: ArchiveArgs,
        /// Fresh destination directory for restored canonical and wallet stores.
        #[arg(long)]
        into: PathBuf,
        /// Number of files to copy at once (1-32). Defaults to available CPUs, capped at 8.
        #[arg(long, default_value_t)]
        copy_workers: RecoveryCopyWorkers,
    },
}

/// CLI options for `zinder config`.
#[derive(Debug, Args)]
pub struct ConfigArgs {
    /// Configuration inspection action.
    #[command(subcommand)]
    pub action: ConfigAction,
}

/// Configuration inspection subcommands under `zinder config`.
#[derive(Debug, Subcommand)]
pub enum ConfigAction {
    /// Print effective redacted configuration across all active preset roles.
    Print(ConfigScopeArgs),
    /// Validate configuration across all active preset roles without opening stores.
    Validate(ConfigScopeArgs),
}

/// Scope options shared by `zinder config print` and `zinder config validate`.
#[derive(Clone, Debug, Args)]
pub struct ConfigScopeArgs {
    /// Deployment preset (`light-wallet`, `wallet`, `explorer`).
    #[arg(long)]
    pub preset: Option<Preset>,
    /// Inspect reader-only mode (`--readers-only`).
    #[arg(long = "readers-only")]
    pub readers_only: bool,
    /// Apply `storage.full_blocks = true`.
    #[arg(long = "full-blocks")]
    pub full_blocks: bool,
    /// Override base `storage.data_dir`.
    #[arg(long = "data-dir")]
    pub data_dir: Option<PathBuf>,
    /// Combined TOML configuration file path.
    #[arg(long = "config")]
    pub config_path: Option<PathBuf>,
}

/// CLI options for `zinder healthcheck`.
#[derive(Clone, Debug, Args)]
pub struct HealthcheckArgs {
    /// Probe `/readyz` instead of `/healthz` unless `--path` overrides it.
    #[arg(long)]
    pub ready: bool,
    /// Explicit operational HTTP (`[ops]`) socket address.
    #[arg(long = "addr")]
    pub addr: Option<SocketAddr>,
    /// Explicit HTTP path to request instead of `/healthz` or `/readyz`.
    #[arg(long = "path")]
    pub path: Option<String>,
    /// Optional TOML configuration file consulted for `[ops].listen_addr`.
    #[arg(long = "config")]
    pub config_path: Option<PathBuf>,
}

impl From<ServeArgs> for ConfigScopeArgs {
    fn from(args: ServeArgs) -> Self {
        Self {
            preset: args.preset,
            readers_only: args.readers_only,
            full_blocks: args.full_blocks,
            data_dir: args.data_dir,
            config_path: args.config_path,
        }
    }
}

impl From<IndexArgs> for ConfigScopeArgs {
    fn from(args: IndexArgs) -> Self {
        Self {
            preset: args.preset,
            readers_only: false,
            full_blocks: args.full_blocks,
            data_dir: args.data_dir,
            config_path: args.config_path,
        }
    }
}
