//! Shared CLI parsing, healthcheck, single-pass startup, and error reporting
//! for every Zinder service role.

use std::{
    error::Error,
    ffi::OsString,
    fmt::Display,
    future::Future,
    path::{Path, PathBuf},
    process::ExitCode,
};

use clap::Parser;

use crate::{
    ErrorChain, MergedConfig, OpsHealthcheckArgs, RuntimeService, StartupPhase,
    TracingSubscriberError, host_cpu_meets_compiled_baseline,
    host_cpu_meets_pasta_backend_baseline, install_runtime_tracing_from_sources,
    install_tracing_subscriber, section_defaults::default_ops_listen_addr,
};

/// Action selected after parsing a role's command-line arguments.
pub enum RoleCommand<C, Sub = ()> {
    /// Run the operational HTTP healthcheck without installing tracing or
    /// loading the full role configuration.
    Healthcheck {
        /// Parsed healthcheck flags.
        args: OpsHealthcheckArgs,
        /// Optional `--config` path used only to read `[ops].listen_addr`.
        config_path: Option<PathBuf>,
    },
    /// Run a pre-tracing command (such as `zinder-query grpc-healthcheck`)
    /// without installing tracing or reading configuration files.
    CustomNoTracing(Sub),
    /// Print the resolved redacted TOML configuration and exit.
    PrintConfig(C),
    /// Run a non-serving subcommand (such as `probe`, `snapshot`, or
    /// `recovery`) with the standard log subscriber and CPU baseline checks.
    Subcommand {
        /// Parsed CLI arguments.
        cli: C,
        /// Role-specific subcommand payload.
        subcommand: Sub,
    },
    /// Run the long-lived serving role with single-pass config loading,
    /// OTLP tracing, CPU baseline checks, and bounded tracing shutdown.
    Serve {
        /// Parsed CLI arguments.
        cli: C,
        /// Optional `--config` path merged once for tracing and role config.
        config_path: Option<PathBuf>,
    },
}

/// Lifecycle hooks implemented by each Zinder service role.
///
/// Sharing this trait gives every role one CLI parsing, healthcheck,
/// `--print-config`, single-pass tracing/config loading, CPU baseline
/// verification, and error-reporting path.
pub trait RoleProcess: Sized {
    /// Clap CLI arguments type for this role.
    type Cli: Parser;
    /// Optional non-serving subcommand payload (`()` when unused).
    type Subcommand;
    /// Role-specific configuration or runtime error type.
    type Error: Error + 'static;

    /// Which [`RuntimeService`] this role represents.
    const SERVICE: RuntimeService;

    /// Classifies the parsed CLI into a healthcheck, `--print-config`,
    /// subcommand, or serving action.
    fn classify(cli: Self::Cli) -> RoleCommand<Self::Cli, Self::Subcommand>;

    /// Loads and renders redacted TOML for `--print-config`.
    fn render_config(cli: Self::Cli) -> Result<String, Self::Error>;

    /// Runs a pre-tracing command when [`RoleCommand::CustomNoTracing`] is
    /// returned.
    fn run_custom_no_tracing(_subcommand: Self::Subcommand) -> impl Future<Output = ExitCode> {
        std::future::ready(ExitCode::FAILURE)
    }

    /// Runs a non-serving subcommand after standard log installation and CPU
    /// baseline checks.
    fn run_subcommand(
        _binary_name: &str,
        _cli: Self::Cli,
        _subcommand: Self::Subcommand,
    ) -> impl Future<Output = ExitCode> {
        std::future::ready(ExitCode::FAILURE)
    }

    /// Runs the long-lived serving role using the already-merged configuration
    /// sources.
    fn serve(cli: Self::Cli, merged: MergedConfig)
    -> impl Future<Output = Result<(), Self::Error>>;
}

/// Executes a Zinder role as the process entry point from explicit arguments,
/// owning the process tracing subscriber, CPU baseline verification, and
/// bounded tracing shutdown.
pub async fn run_role_process<R, I, T>(binary_name: &str, args: I) -> ExitCode
where
    R: RoleProcess,
    I: IntoIterator<Item = T>,
    T: Into<OsString> + Clone,
{
    let cli = match R::Cli::try_parse_from(args) {
        Ok(cli) => cli,
        Err(error) => return print_clap_error(&error),
    };
    match R::classify(cli) {
        RoleCommand::Healthcheck { args, config_path } => {
            run_role_healthcheck(R::SERVICE, binary_name, &args, config_path.as_deref())
        }
        RoleCommand::CustomNoTracing(subcommand) => R::run_custom_no_tracing(subcommand).await,
        RoleCommand::PrintConfig(cli) => {
            if let Err(error) = install_tracing_subscriber() {
                return emit_tracing_subscriber_error(binary_name, &error);
            }
            if !host_cpu_meets_runtime_baseline() {
                return ExitCode::FAILURE;
            }
            emit_rendered_config(R::SERVICE, R::render_config(cli))
        }
        RoleCommand::Subcommand { cli, subcommand } => {
            if let Err(error) = install_tracing_subscriber() {
                return emit_tracing_subscriber_error(binary_name, &error);
            }
            if !host_cpu_meets_runtime_baseline() {
                return ExitCode::FAILURE;
            }
            R::run_subcommand(binary_name, cli, subcommand).await
        }
        RoleCommand::Serve { cli, config_path } => {
            let (tracing, merged) =
                match install_runtime_tracing_from_sources(R::SERVICE, config_path.as_deref()) {
                    Ok(pair) => pair,
                    Err(error) => return emit_tracing_subscriber_error(binary_name, &error),
                };
            let exit = if host_cpu_meets_runtime_baseline() {
                match R::serve(cli, merged).await {
                    Ok(()) => ExitCode::SUCCESS,
                    Err(error) => emit_runtime_error(R::SERVICE, &error),
                }
            } else {
                ExitCode::FAILURE
            };
            tracing.shutdown().await;
            exit
        }
    }
}

/// Checks both the compiled `x86-64-v3` baseline and the Pasta assembly
/// backend baseline required before opening storage or serving traffic.
#[must_use]
pub fn host_cpu_meets_runtime_baseline() -> bool {
    host_cpu_meets_compiled_baseline() && host_cpu_meets_pasta_backend_baseline()
}

/// Runs `load` inside [`StartupPhase::LoadConfig`], marking the phase
/// complete on success or failed on error.
pub fn load_role_config<T, E>(load: impl FnOnce() -> Result<T, E>) -> Result<T, E>
where
    E: Display,
{
    let phase = StartupPhase::LoadConfig.start();
    match load() {
        Ok(loaded) => {
            phase.complete();
            Ok(loaded)
        }
        Err(error) => {
            phase.fail(&error);
            Err(error)
        }
    }
}

/// Executes a role's operational `healthcheck` subcommand and prints any
/// failure to stderr prefixed with `binary_name`.
#[allow(
    clippy::print_stderr,
    reason = "the container runtime records the healthcheck's stderr as its failure reason"
)]
pub fn run_role_healthcheck(
    service: RuntimeService,
    binary_name: &str,
    healthcheck: &OpsHealthcheckArgs,
    config_path: Option<&Path>,
) -> ExitCode {
    match healthcheck.run(config_path, default_ops_listen_addr(service)) {
        Ok(()) => ExitCode::SUCCESS,
        Err(error) => {
            eprintln!("{binary_name}: healthcheck failed: {error}");
            ExitCode::FAILURE
        }
    }
}

/// Prints a Clap parse or help/version output and returns its matching exit
/// code.
pub fn print_clap_error(error: &clap::Error) -> ExitCode {
    let exit_code = if error.exit_code() == 0 {
        ExitCode::SUCCESS
    } else {
        ExitCode::from(u8::try_from(error.exit_code()).unwrap_or(2))
    };
    let _ = error.print();
    exit_code
}

/// Prints a tracing subscriber initialization error to stderr before a
/// subscriber exists.
#[allow(
    clippy::print_stderr,
    reason = "no tracing subscriber is installed, so stderr is the only channel left"
)]
pub fn emit_tracing_subscriber_error(
    binary_name: &str,
    error: &TracingSubscriberError,
) -> ExitCode {
    eprintln!("{binary_name}: {error}");
    ExitCode::FAILURE
}

/// Logs a fatal role runtime failure on that role's structured tracing target
/// and returns [`ExitCode::FAILURE`].
///
/// The `error` field renders the failure with every cause in its source chain,
/// as [`ErrorChain`] describes.
pub fn emit_runtime_error(service: RuntimeService, error: &(dyn Error + 'static)) -> ExitCode {
    let error = ErrorChain(error);
    match service {
        RuntimeService::Ingest => tracing::error!(
            target: "zinder::ingest",
            event = "ingest_run_failed",
            error = %error,
            "ingest run failed"
        ),
        RuntimeService::Projector => tracing::error!(
            target: "zinder::projector",
            event = "projector_run_failed",
            error = %error,
            "projector failed"
        ),
        RuntimeService::Materializer => tracing::error!(
            target: "zinder::materializer",
            event = "materializer_run_failed",
            error = %error,
            "materialized-view writer run failed"
        ),
        RuntimeService::Query => tracing::error!(
            target: "zinder::query",
            event = "query_run_failed",
            error = %error,
            "native query run failed"
        ),
        RuntimeService::CompatLightwalletd => tracing::error!(
            target: "zinder::compat_lightwalletd",
            event = "compat_run_failed",
            error = %error,
            "compat run failed"
        ),
        RuntimeService::Explorer => tracing::error!(
            target: "zinder::explorer",
            event = "explorer_run_failed",
            error = %error,
            "explorer run failed"
        ),
        RuntimeService::CompatCipherscan => tracing::error!(
            target: "zinder::compat::cipherscan",
            event = "cipherscan_adapter_run_failed",
            error = %error,
            "Cipherscan-compatible REST adapter failed"
        ),
    }
    ExitCode::FAILURE
}

#[allow(
    clippy::print_stdout,
    reason = "--print-config is a structured TOML data dump, not a log event"
)]
fn emit_rendered_config<E: Error + 'static>(
    service: RuntimeService,
    outcome: Result<String, E>,
) -> ExitCode {
    match outcome {
        Ok(rendered_toml) => {
            println!("{rendered_toml}");
            ExitCode::SUCCESS
        }
        Err(error) => emit_runtime_error(service, &error),
    }
}

#[cfg(test)]
mod tests {
    use std::process::ExitCode;

    use thiserror::Error;
    use zinder_testkit::LogCapture;

    use super::emit_runtime_error;
    use crate::RuntimeService;

    #[derive(Debug, Error)]
    #[error("broken pipe")]
    struct Transport;

    #[derive(Debug, Error)]
    #[error("wallet projection failed")]
    struct Projection(#[source] Transport);

    #[test]
    fn the_fatal_event_carries_the_error_with_its_causes() {
        let capture = LogCapture::install_for_target("zinder::projector");

        let exit = emit_runtime_error(RuntimeService::Projector, &Projection(Transport));

        assert_eq!(exit, ExitCode::FAILURE);
        let events = capture.events();
        let fatal = events
            .iter()
            .find(|event| event.field("event") == Some("projector_run_failed"));
        assert_eq!(
            fatal.and_then(|event| event.field("error")),
            Some("wallet projection failed: broken pipe")
        );
    }
}
