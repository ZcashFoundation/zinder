//! CLI adapter for `zinder-bench qualify-postgres-wallet`.

use std::env;
use std::num::{NonZeroU32, NonZeroU64};
use std::path::PathBuf;

use clap::{Args, ValueEnum};
use secrecy::SecretString;
use zinder_bench::{
    BenchError,
    postgres::qualify_wallet::{
        DEFAULT_QUALIFY_REORG_WINDOW_BLOCKS, DEFAULT_QUALIFY_STREAMING_BLOCKS,
        DEFAULT_QUALIFY_STREAMING_CLIENTS, QualifyPostgresWalletConfig,
        QualifyPostgresWalletReport, QualifyWalletProfile, default_qualify_tuning,
        run_qualify_postgres_wallet,
    },
};

const DEFAULT_DATABASE_URL_ENV: &str = "ZINDER_BENCH_POSTGRES_DATABASE_URL";
const DEFAULT_SCHEMA_PREFIX: &str = "zinder_qualify";

/// CLI profile selector for `qualify-postgres-wallet`.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq, ValueEnum)]
#[clap(rename_all = "kebab-case")]
pub(super) enum CliQualifyProfile {
    /// Qualify both `full-blocks` and `lean` profiles sequentially.
    #[default]
    Both,
    /// Qualify only the `full-blocks` profile (`raw_blob_retention = All`).
    FullBlocks,
    /// Qualify only the `lean` profile (`raw_blob_retention = None`).
    Lean,
}

impl CliQualifyProfile {
    fn into_profiles(self) -> Vec<QualifyWalletProfile> {
        match self {
            Self::Both => vec![QualifyWalletProfile::FullBlocks, QualifyWalletProfile::Lean],
            Self::FullBlocks => vec![QualifyWalletProfile::FullBlocks],
            Self::Lean => vec![QualifyWalletProfile::Lean],
        }
    }
}

/// CLI options for `zinder-bench qualify-postgres-wallet`.
#[derive(Args)]
pub(super) struct QualifyPostgresWalletArgs {
    /// Captured fixture directory containing `manifest.json` and `.seg` files.
    #[arg(long)]
    fixture: PathBuf,
    /// Environment variable carrying the primary writer PostgreSQL URL.
    #[arg(long, default_value = DEFAULT_DATABASE_URL_ENV)]
    database_url_env: String,
    /// Optional environment variable carrying a separate reader/pooler URL.
    #[arg(long)]
    reader_database_url_env: Option<String>,
    /// Schema prefix isolated for this run (`{prefix}_{profile}_{canon|wallet}`).
    #[arg(long, default_value = DEFAULT_SCHEMA_PREFIX)]
    schema_prefix: String,
    /// Root directory for content-addressed `.zseg` segment blobs.
    #[arg(long)]
    segment_blob_dir: PathBuf,
    /// Storage profile(s) to qualify (`both`, `full-blocks`, or `lean`).
    #[arg(long, value_enum, default_value_t = CliQualifyProfile::Both)]
    profile: CliQualifyProfile,
    /// Reorg window depth configured on canonical and wallet stores.
    #[arg(long, default_value_t = DEFAULT_QUALIFY_REORG_WINDOW_BLOCKS)]
    reorg_window_blocks: u32,
    /// Settled segment stride in blocks (default `4096`).
    #[arg(long, default_value_t = default_qualify_tuning().2)]
    segment_blocks: u32,
    /// Maximum canonical blocks fetched and planned per wallet cold-build batch.
    #[arg(long, default_value_t = default_qualify_tuning().0)]
    wallet_chunk_blocks: NonZeroU32,
    /// Accounted logical-byte ceiling per wallet cold-build batch.
    #[arg(long, default_value_t = default_qualify_tuning().1)]
    wallet_max_transition_logical_bytes: NonZeroU64,
    /// Concurrent reader counts measured on the streaming pass (repeatable; defaults to `64` and `200`).
    #[arg(long = "streaming-clients")]
    streaming_clients: Vec<NonZeroU32>,
    /// Target block window length streamed by each concurrent reader.
    #[arg(long, default_value_t = DEFAULT_QUALIFY_STREAMING_BLOCKS)]
    streaming_blocks: u32,
    /// Maximum blocks per streamed compact-block range chunk.
    #[arg(long, default_value_t = default_qualify_tuning().4)]
    streaming_chunk_blocks: u32,
    /// Trailing fixture blocks replayed one-by-one via `commit_live_append`.
    #[arg(long, default_value_t = 0)]
    live_append_blocks: u32,
    /// Optional path to write the JSON report instead of stdout.
    #[arg(long)]
    report: Option<PathBuf>,
}

pub(super) struct QualifyPostgresWalletOutput {
    pub report: QualifyPostgresWalletReport,
    pub report_path: Option<PathBuf>,
}

pub(super) async fn run_qualify_postgres_wallet_cli(
    args: QualifyPostgresWalletArgs,
) -> Result<QualifyPostgresWalletOutput, BenchError> {
    if let Some(ref report_path) = args.report
        && report_path.exists()
    {
        return Err(BenchError::invalid_argument(format!(
            "report path {} already exists; refuse to overwrite existing artifact",
            report_path.display()
        )));
    }

    let database_url = read_required_url_env(&args.database_url_env)?;
    let reader_database_url = args
        .reader_database_url_env
        .as_deref()
        .map(read_required_url_env)
        .transpose()?;

    let streaming_client_counts = if args.streaming_clients.is_empty() {
        DEFAULT_QUALIFY_STREAMING_CLIENTS
            .into_iter()
            .filter_map(NonZeroU32::new)
            .collect()
    } else {
        args.streaming_clients
    };

    let streaming_block_count = NonZeroU32::new(args.streaming_blocks).ok_or_else(|| {
        BenchError::invalid_argument("--streaming-blocks must be greater than zero")
    })?;
    let streaming_chunk_blocks = NonZeroU32::new(args.streaming_chunk_blocks).ok_or_else(|| {
        BenchError::invalid_argument("--streaming-chunk-blocks must be greater than zero")
    })?;

    let config = QualifyPostgresWalletConfig {
        fixture_directory: args.fixture,
        database_url,
        reader_database_url,
        schema_prefix: args.schema_prefix,
        segment_blob_directory: args.segment_blob_dir,
        profiles: args.profile.into_profiles(),
        reorg_window_blocks: args.reorg_window_blocks,
        segment_blocks: args.segment_blocks,
        wallet_chunk_blocks: args.wallet_chunk_blocks,
        wallet_max_transition_logical_bytes: args.wallet_max_transition_logical_bytes,
        streaming_client_counts,
        streaming_block_count,
        streaming_chunk_blocks,
        live_append_blocks: args.live_append_blocks,
    };

    let report = run_qualify_postgres_wallet(&config).await?;
    Ok(QualifyPostgresWalletOutput {
        report,
        report_path: args.report,
    })
}

fn read_required_url_env(env_name: &str) -> Result<SecretString, BenchError> {
    let raw = env::var(env_name).map_err(|_| {
        BenchError::invalid_argument(format!(
            "environment variable '{env_name}' is not set for PostgreSQL qualification"
        ))
    })?;
    if raw.trim().is_empty() {
        return Err(BenchError::invalid_argument(format!(
            "environment variable '{env_name}' is empty"
        )));
    }
    Ok(SecretString::from(raw))
}
