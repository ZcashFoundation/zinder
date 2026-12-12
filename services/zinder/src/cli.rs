//! Command-line parser definitions for the unified `zinder` binary.

use std::{ffi::OsString, net::SocketAddr, num::NonZeroU32, path::PathBuf};

use clap::{Args, Parser, Subcommand};
use zinder_core::{
    Network,
    wire::{decode_zinder_native_chain_name, encode_zinder_native_chain_name},
};
use zinder_ingest::runtime::{IngestConfigOverrides, edge_snapshot::SnapshotCommand};
use zinder_projector::runtime::{config::ProjectorConfigOverrides, recovery::RecoveryCommand};
pub use zinder_runtime::{DeploymentPreset, RuntimeService};

/// Top-level command-line interface for the unified `zinder` runtime.
#[derive(Debug, Parser)]
#[command(name = "zinder")]
#[command(about = "Unified Zinder Zcash indexing, projection, and wallet serving runtime")]
#[command(version)]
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
    /// Export or import signed canonical edge snapshots.
    Snapshot(SnapshotArgs),
    /// Create, verify, or restore coherent private wallet backups.
    Backup(BackupArgs),
    /// Print or validate effective configuration across active roles.
    Config(ConfigArgs),
    /// Probe the operational `/healthz` or `/readyz` HTTP endpoint.
    Healthcheck(HealthcheckArgs),
    /// Run standalone developer test tools.
    #[command(subcommand)]
    Dev(DevCommand),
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
    pub timeout_seconds: NonZeroU32,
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

/// CLI options for `zinder serve`.
#[derive(Clone, Debug, Args)]
pub struct ServeArgs {
    /// Deployment preset (`light-wallet`, `wallet`, `explorer`).
    #[arg(long)]
    pub preset: Option<DeploymentPreset>,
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
    pub preset: Option<DeploymentPreset>,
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
    pub role: RuntimeService,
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
    /// Block source (`json-rpc` or `indexer-grpc`).
    #[arg(long = "block-source", global = true)]
    pub block_source: Option<String>,
    /// Upstream node JSON-RPC URL.
    #[arg(long = "node-json-rpc-addr", global = true)]
    pub json_rpc_addr: Option<String>,
    /// Node auth method (`none`, `basic`, or `cookie`).
    #[arg(long = "node-auth-method", global = true)]
    pub node_auth_method: Option<String>,
    /// Node basic-auth username.
    #[arg(long = "node-auth-username", global = true)]
    pub node_auth_username: Option<String>,
    /// Path to the node authentication cookie file.
    #[arg(long = "node-auth-cookie-path", global = true)]
    pub node_auth_cookie_path: Option<PathBuf>,
    /// Canonical `RocksDB` primary store path.
    #[arg(long = "canonical-path", global = true)]
    pub storage_path: Option<PathBuf>,
    /// Upstream node RPC request timeout in seconds.
    #[arg(long = "node-request-timeout-seconds", global = true)]
    pub request_timeout_seconds: Option<u64>,
    /// Maximum JSON-RPC response body size in bytes.
    #[arg(long = "node-max-response-bytes", global = true)]
    pub max_response_bytes: Option<u64>,
    /// Canonical replacement-depth policy window.
    #[arg(long = "reorg-window-blocks", global = true)]
    pub reorg_window_blocks: Option<u32>,
    /// Initial checkpoint height for checkpointed bootstrap construction.
    #[arg(long = "checkpoint-height", global = true)]
    pub checkpoint_height: Option<u32>,
    /// Snapshot action to run.
    #[command(subcommand)]
    pub action: SnapshotCommand,
}

impl SnapshotArgs {
    /// Converts these snapshot CLI flags into [`IngestConfigOverrides`].
    #[must_use]
    pub fn into_parts(self) -> (SnapshotCommand, Option<PathBuf>, IngestConfigOverrides) {
        let overrides = IngestConfigOverrides {
            network: self.network,
            block_source: self.block_source,
            json_rpc_addr: self.json_rpc_addr,
            node_auth_method: self.node_auth_method,
            node_auth_username: self.node_auth_username,
            node_auth_cookie_path: self.node_auth_cookie_path,
            storage_path: self.storage_path,
            request_timeout_seconds: self.request_timeout_seconds,
            max_response_bytes: self.max_response_bytes,
            reorg_window_blocks: self.reorg_window_blocks,
            checkpoint_height: self.checkpoint_height,
            ..Default::default()
        };
        (self.action, self.config_path, overrides)
    }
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
    /// Loopback projector control `gRPC` address used for checkpoint capture.
    #[arg(long = "projector-control-addr", global = true)]
    pub projector_control_addr: Option<SocketAddr>,
    /// Bearer token file authenticating requests to projector owner control.
    #[arg(long = "projector-control-token-path", global = true)]
    pub projector_control_bearer_token_path: Option<PathBuf>,
    /// Shared state-bundle candidate root matching projector configuration.
    #[arg(long = "projector-control-checkpoint-staging-root", global = true)]
    pub projector_control_checkpoint_staging_root: Option<PathBuf>,
    /// Backup operation to execute.
    #[command(subcommand)]
    pub action: RecoveryCommand,
}

impl BackupArgs {
    /// Converts these CLI arguments into a projector [`RecoveryCommand`] and overrides.
    #[must_use]
    pub fn into_parts(self) -> (RecoveryCommand, Option<PathBuf>, ProjectorConfigOverrides) {
        let overrides = ProjectorConfigOverrides {
            network: self
                .network
                .map(|network| encode_zinder_native_chain_name(network).to_owned()),
            projector_control_listen_addr: self.projector_control_addr,
            projector_control_bearer_token_path: self.projector_control_bearer_token_path,
            projector_control_checkpoint_staging_root: self
                .projector_control_checkpoint_staging_root,
            ..Default::default()
        };
        (self.action, self.config_path, overrides)
    }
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
    pub preset: Option<DeploymentPreset>,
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
