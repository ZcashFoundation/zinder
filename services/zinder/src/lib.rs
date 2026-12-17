//! Unified `zinder` library, CLI dispatcher, and multi-role runtime supervisor.

pub mod cli;
pub mod config;
mod darkside;
pub mod healthcheck;
mod http_origin;
#[cfg(feature = "migrate")]
mod migrate;
pub mod ops;
mod pir;
pub mod roles;
pub mod supervisor;

use std::{ffi::OsString, process::ExitCode};

use clap::Parser;
use cli::{Cli, Command, ConfigAction};
use config::{ConfigScope, SupervisionPlan, render_combined_redacted_toml};
use zinder_runtime::{TracingSubscriberError, install_tracing_subscriber};

/// Entrypoint called by the `zinder` binary.
///
/// A `zinder migrate` inspection worker runs and exits here, before the
/// Tokio runtime and its threads exist. Every other invocation parses the
/// command line and runs on a multi-threaded runtime.
pub fn main_from_env() -> ExitCode {
    #[cfg(all(feature = "migrate", target_os = "linux"))]
    {
        let arguments: Vec<OsString> = std::env::args_os().collect();
        if let Some(exit) = migrate::worker::run_if_selected(&arguments) {
            return exit;
        }
    }
    match tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()
    {
        Ok(runtime) => runtime.block_on(async {
            let cli = Cli::parse();
            Box::pin(dispatch_cli(cli)).await
        }),
        Err(error) => emit_cli_error("runtime", &error.to_string()),
    }
}

async fn dispatch_cli(cli: Cli) -> ExitCode {
    match cli.command {
        Command::Healthcheck(args) => healthcheck::run_healthcheck(&args),
        #[cfg(feature = "migrate")]
        Command::Migrate(command) => migrate::run(command).await,
        Command::Pir(cli::PirCommand::Check(args)) => pir::check(&args).await,
        Command::Config(args) => run_config_command(args),
        Command::Run(args) => run_single_role(args).await,
        Command::Serve(args) => run_serve(args).await,
        Command::Index(args) => run_index(args).await,
        Command::Snapshot(args) => run_snapshot_command(args).await,
        Command::Backup(args) => run_backup_command(args).await,
        Command::Dev(cli::DevCommand::Darkside(args)) => match darkside::run(args).await {
            Ok(()) => ExitCode::SUCCESS,
            Err(error) => emit_cli_error("dev darkside", &error.to_string()),
        },
    }
}

fn run_config_command(args: cli::ConfigArgs) -> ExitCode {
    let (print_toml, scope_args) = match args.action {
        ConfigAction::Print(scope) => (true, scope),
        ConfigAction::Validate(scope) => (false, scope),
    };
    let scope = ConfigScope::serve(scope_args);
    match config::prepare_supervision_plan(&scope) {
        Ok(plan) => {
            if print_toml {
                emit_toml(&render_combined_redacted_toml(&plan));
            }
            ExitCode::SUCCESS
        }
        Err(error) => emit_cli_error("config", &error.to_string()),
    }
}

async fn run_serve(args: cli::ServeArgs) -> ExitCode {
    let print_config = args.print_config;
    let scope = ConfigScope::serve(args.into());
    run_supervised_scope(&scope, print_config).await
}

async fn run_index(args: cli::IndexArgs) -> ExitCode {
    let print_config = args.print_config;
    let scope = ConfigScope::index(args.into());
    run_supervised_scope(&scope, print_config).await
}

async fn run_supervised_scope(scope: &ConfigScope, print_config: bool) -> ExitCode {
    let plan: SupervisionPlan = match config::prepare_supervision_plan(scope) {
        Ok(plan) => plan,
        Err(error) => return emit_cli_error(scope.mode_label(), &error.to_string()),
    };
    if print_config {
        emit_toml(&render_combined_redacted_toml(&plan));
        return ExitCode::SUCCESS;
    }
    if let Err(error) = install_tracing_subscriber() {
        return emit_tracing_error(scope.mode_label(), &error);
    }
    match supervisor::run_supervision(plan).await {
        Ok(()) => ExitCode::SUCCESS,
        Err(error) => emit_cli_error(scope.mode_label(), &error.to_string()),
    }
}

async fn run_single_role(args: cli::RunArgs) -> ExitCode {
    let role = args.role.definition();
    #[cfg(target_os = "linux")]
    if let Err(error) = supervisor::bind_to_supervisor() {
        return emit_cli_error(role.name, &error.to_string());
    }
    let forwarded: Vec<OsString> = std::iter::once(OsString::from(role.service.name))
        .chain(args.args)
        .collect();
    (role.entry_point)(forwarded).await
}

async fn run_snapshot_command(args: cli::SnapshotArgs) -> ExitCode {
    if let Err(error) = install_tracing_subscriber() {
        return emit_tracing_error("snapshot", &error);
    }
    let (command, config_path, overrides) = args.into_parts();
    match zinder_ingest::runtime::edge_snapshot::run(command, config_path, overrides).await {
        Ok(()) => ExitCode::SUCCESS,
        Err(error) => emit_cli_error("snapshot", &error.to_string()),
    }
}

async fn run_backup_command(args: cli::BackupArgs) -> ExitCode {
    if let Err(error) = install_tracing_subscriber() {
        return emit_tracing_error("backup", &error);
    }
    let (command, config_path, overrides) = args.into_parts();
    match is_postgres_engine_configured(config_path.as_deref()) {
        Ok(true) => {
            return emit_cli_error(
                "backup",
                "zinder backup is unsupported when storage.engine = \"postgres\"; use PostgreSQL backups and segment object-store versioning",
            );
        }
        Ok(false) => {}
        Err(error) => return emit_cli_error("backup", &error),
    }
    command
        .run_with_overrides("zinder backup", config_path, overrides)
        .await
}

fn is_postgres_engine_configured(config_path: Option<&std::path::Path>) -> Result<bool, String> {
    let loaded: zinder_runtime::ZinderConfig = zinder_runtime::ConfigLoader::new()
        .with_file(config_path.map(std::path::Path::to_path_buf))
        .with_zinder_env()
        .map_err(|err| err.to_string())?
        .load()
        .map_err(|err| err.to_string())?;
    Ok(loaded.storage.engine == Some(zinder_runtime::StorageEngine::Postgres))
}

#[allow(
    clippy::print_stdout,
    reason = "--print-config renders redacted TOML cleanly on stdout"
)]
fn emit_toml(rendered: &str) {
    println!("{rendered}");
}

#[allow(
    clippy::print_stderr,
    reason = "CLI startup and configuration errors print on stderr before exiting non-zero"
)]
pub(crate) fn emit_cli_error(command: &str, message: &str) -> ExitCode {
    eprintln!("zinder {command}: {message}");
    ExitCode::FAILURE
}

#[allow(
    clippy::print_stderr,
    reason = "tracing initialization runs before a subscriber exists to log failures"
)]
fn emit_tracing_error(command: &str, error: &TracingSubscriberError) -> ExitCode {
    eprintln!("zinder {command}: {error}");
    ExitCode::FAILURE
}
