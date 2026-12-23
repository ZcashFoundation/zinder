//! Configuration loading for the `zinder-wallet-projector` runtime.

use std::{
    net::SocketAddr,
    num::{NonZeroU32, NonZeroU64},
    path::{Component, Path, PathBuf},
    time::Duration,
};

use thiserror::Error;
use zinder_core::Network;
use zinder_runtime::{
    BearerToken, ConfigError, ConfigLoader, DEFAULT_ALLOW_PUBLIC_BIND, DeploymentProfile,
    DeploymentSection, IngestControlSection, NetworkSection, OpsSection, OpsServerError,
    PostgresStorageSection, ProjectorBuildSection, ProjectorControlSection, ProjectorFollowSection,
    ProjectorSection, ResolvedIngestControlReader, ResolvedPostgresPoolSettings,
    ResolvedSegmentStoreSettings, SecuritySection, SegmentStoreSection, StorageEngine,
    StorageRoleSection, StorageSection, WalletPostgresSection, WalletSection, ZinderConfig,
    derive_canonical_path, derive_canonical_secondary_path, derive_wallet_path,
    guard_optional_serving_bind, require_field, resolve_allow_public_bind,
    resolve_canonical_reader_rocksdb_budget, resolve_engine_ingest_control_reader,
    resolve_ingest_control_reader, resolve_manual_raw_blob_retention, resolve_ops_listen_addr,
    resolve_postgres_projector_canonical_reader_storage, resolve_postgres_reader_timing,
    resolve_postgres_wallet_writer_storage, resolve_projector_control_with_data_dir,
    resolve_segment_store_settings, resolve_wallet_projection_writer_rocksdb_budget,
    section_defaults::DEFAULT_DATA_DIR, validate_optional_data_dir, validate_optional_path,
};
use zinder_store::{RawBlobRetention, RocksDbResourceBudget};
use zinder_wallet_rocksdb::{MAX_ACCUMULATOR_HASHING_WORKERS, RocksDbWalletBuildOptions};

const DEFAULT_CANONICAL_SECONDARY_PATH: &str =
    "/var/lib/zinder/wallet-projector/canonical-secondary";
const DEFAULT_RAW_BLOB_RETENTION: RawBlobRetention = RawBlobRetention::None;
const DEFAULT_REORG_WINDOW_BLOCKS: u32 = zinder_store::DEFAULT_REORG_WINDOW_BLOCKS;
const DEFAULT_FENCE_CONVERGENCE_TIMEOUT_SECONDS: u64 = 30;
const DEFAULT_TEMPORARY_FILE_BYTES_PER_SORTER: u64 = 192 * 1024 * 1024 * 1024;
const DEFAULT_SST_TARGET_LOGICAL_BYTES: u64 = 128 * 1024 * 1024;
/// One following transition may account for at most this many logical bytes.
///
/// Each distinct row the transition touches counts twice, as its key and final
/// value in the plan and again in the write batch, and the control record
/// counts once.
const DEFAULT_FOLLOW_MAX_TRANSITION_LOGICAL_BYTES: u64 = 512 * 1024 * 1024;
/// The single-host production envelope reserves the rest of its 10 GiB budget
/// for canonical/wallet `RocksDB`, replay rows, and builder spill files.
const MAX_FOLLOW_MAX_TRANSITION_LOGICAL_BYTES: u64 =
    zinder_wallet_rocksdb::MAX_WALLET_PROJECTION_TRANSITION_LOGICAL_BYTES;

/// Default retention-lease TTL held while a follower is parked on a transition limit.
pub(crate) const DEFAULT_PARKED_RETENTION_LEASE_DURATION: Duration = Duration::from_hours(4);

/// Resolved release projector configuration.
#[derive(Clone, Debug)]
pub struct ProjectorConfig {
    /// Selected canonical and wallet storage engine (`rocksdb` or `postgres`).
    pub storage_engine: StorageEngine,
    /// Resolved PostgreSQL settings when `storage_engine == StorageEngine::Postgres`.
    pub postgres: Option<Box<ProjectorPostgresConfig>>,
    /// Coordinated deployment profile, when selected.
    pub profile: Option<DeploymentProfile>,
    /// Target Zcash network.
    pub network: Network,
    /// Optional base directory from which unset paths were derived.
    pub storage_data_dir: Option<PathBuf>,
    /// Canonical primary store directory opened read-only via secondary.
    pub canonical_path: PathBuf,
    /// Process-owned canonical secondary metadata directory.
    pub canonical_secondary_path: PathBuf,
    /// Explicit `storage.full_blocks` override, when set.
    pub storage_full_blocks: Option<bool>,
    /// Expected raw-blob retention policy of the canonical store.
    pub expected_canonical_raw_blob_retention: RawBlobRetention,
    /// Owned wallet-projection `RocksDB` primary directory.
    pub wallet_path: PathBuf,
    /// `RocksDB` budget applied to the canonical secondary handle.
    pub canonical_rocksdb_budget: RocksDbResourceBudget,
    /// `RocksDB` budget applied to the owned wallet primary store.
    pub wallet_rocksdb_budget: RocksDbResourceBudget,
    /// Expected canonical and wallet reorg window in blocks.
    pub reorg_window_blocks: u32,
    /// Maximum wait per fence convergence attempt before logging lag and retrying.
    pub fence_convergence_timeout: Duration,
    /// Bounded resources for fixed-tip wallet construction.
    pub build: ProjectorBuildConfig,
    /// Bounded resources for continuous wallet following.
    pub follow: ProjectorFollowConfig,
    /// Colocated `zinder-ingest` control-plane gRPC URL.
    pub ingest_control_addr: String,
    /// Path to the shared-secret bearer token file for `IngestControl`.
    pub ingest_control_bearer_token_path: Option<PathBuf>,
    /// Loaded bearer token presented to `IngestControl`.
    pub ingest_control_bearer_token: Option<BearerToken>,
    /// Resolved private `ProjectorControl` server configuration.
    pub projector_control: zinder_runtime::ResolvedProjectorControl,
    /// Operational HTTP endpoint address, or `None` when disabled.
    pub ops_listen_addr: Option<SocketAddr>,
    /// Optional trace export settings.
    pub observability: zinder_runtime::ObservabilityConfig,
    /// Whether public or unspecified bind addresses are permitted.
    pub allow_public_bind: bool,
}

impl ProjectorConfig {
    /// Returns canonical store requirements derived from deployment profile and raw-blob policy.
    #[must_use]
    pub fn canonical_requirements(&self) -> zinder_store::CanonicalStoreRequirements {
        let requirements = self.profile.map_or_else(
            zinder_store::CanonicalStoreRequirements::default,
            DeploymentProfile::canonical_requirement,
        );
        requirements.with_blob_retention(self.expected_canonical_raw_blob_retention)
    }
}

/// Resolved PostgreSQL and segment-store settings for `zinder-wallet-projector`.
#[derive(Clone, Debug)]
pub struct ProjectorPostgresConfig {
    /// Canonical PostgreSQL read pool settings (`[storage.postgres]`).
    pub canonical_reader: ResolvedPostgresPoolSettings,
    /// Wallet PostgreSQL write pool settings (`[wallet.postgres]` / `[storage.postgres]`).
    pub wallet_writer: ResolvedPostgresPoolSettings,
    /// External immutable settled-segment store settings (`[storage.segment_store]`).
    pub segment_store: ResolvedSegmentStoreSettings,
    /// Optional stable wallet writer-fence owner identifier (`wallet.postgres.writer_id`).
    pub writer_id: Option<String>,
    /// Canonical poll cadence (`storage.secondary_catchup_interval_ms`, default 250 ms).
    pub secondary_catchup_interval: Duration,
    /// Raw `[storage.postgres]` preserved for redacted `--print-config`.
    pub postgres_section: PostgresStorageSection,
    /// Raw `[wallet.postgres]` preserved for redacted `--print-config`.
    pub wallet_postgres_section: WalletPostgresSection,
    /// Raw `[storage.segment_store]` preserved for redacted `--print-config`.
    pub segment_store_section: SegmentStoreSection,
}

/// Bounded resources for one fixed-tip wallet construction.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct ProjectorBuildConfig {
    /// Outpoint external-merge sorter RAM budget in bytes.
    pub max_outpoint_sort_memory_bytes: u64,
    /// Secondary-index sorter RAM budget in bytes per sorter.
    pub max_secondary_sort_memory_bytes_per_sorter: u64,
    /// Temporary spill-file ceiling per sorter in bytes.
    pub max_temporary_file_bytes_per_sorter: u64,
    /// Target logical payload size per generated SST file in bytes.
    pub sst_target_logical_bytes: u64,
    /// Maximum accounted reorg undo bytes during cold build.
    pub max_accounted_reorg_undo_bytes: u64,
    /// Number of parallel worker threads for accumulator hashing and sorting.
    pub accumulator_hashing_workers: NonZeroU32,
}

/// Bounded resources for one atomic continuous-following transition.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct ProjectorFollowConfig {
    /// Logical planner and write-batch bytes permitted per transition.
    pub max_transition_logical_bytes: NonZeroU64,
    /// Internal retention-lease TTL kept while following is parked on a refused transition.
    pub(crate) parked_retention_lease_duration: Duration,
}

/// CLI overrides layered above file and environment configuration.
#[derive(Debug, Default)]
pub struct ProjectorConfigOverrides {
    /// Override for `network.name`.
    pub network: Option<String>,
    /// Override for `storage.path`.
    pub canonical_path: Option<PathBuf>,
    /// Override for `storage.secondary_path`.
    pub canonical_secondary_path: Option<PathBuf>,
    /// Override for `wallet.path`.
    pub wallet_path: Option<PathBuf>,
    /// Override for `wallet_projector.reorg_window_blocks`.
    pub reorg_window_blocks: Option<u32>,
    /// Override for `ingest_control.addr`.
    pub ingest_control_addr: Option<String>,
    /// Override for `ingest_control.bearer_token_path`.
    pub ingest_control_bearer_token_path: Option<PathBuf>,
    /// Override for `projector_control.listen_addr`.
    pub projector_control_listen_addr: Option<SocketAddr>,
    /// Override for `projector_control.bearer_token_path`.
    pub projector_control_bearer_token_path: Option<PathBuf>,
    /// Override for `projector_control.checkpoint_staging_root`.
    pub projector_control_checkpoint_staging_root: Option<PathBuf>,
    /// Override for `ops.listen_addr`.
    pub ops_listen_addr: Option<SocketAddr>,
}

/// Startup or runtime error surfaced by the projector runtime.
#[derive(Debug, Error)]
pub enum ProjectorError {
    /// Layered configuration loading or validation failed.
    #[error(transparent)]
    Config(#[from] ConfigError),

    /// Operational HTTP endpoint setup or shutdown failed.
    #[error(transparent)]
    OpsServer(#[from] OpsServerError),

    /// Creating the canonical secondary directory failed.
    #[error("could not create canonical secondary directory {path:?}: {source}")]
    CanonicalSecondaryDirectoryCreate {
        /// Configured `storage.secondary_path` directory.
        path: PathBuf,
        /// Underlying filesystem creation failure.
        #[source]
        source: std::io::Error,
    },

    /// Opening the canonical secondary store against the canonical primary failed.
    #[error(
        "could not open canonical secondary at {secondary_path:?} against canonical primary {primary_path:?}: {}",
        zinder_runtime::ErrorChain(source)
    )]
    CanonicalSecondaryOpen {
        /// Configured `storage.path` directory.
        primary_path: PathBuf,
        /// Configured `storage.secondary_path` directory.
        secondary_path: PathBuf,
        /// Underlying canonical-store admission or open failure.
        #[source]
        source: zinder_store::CanonicalStoreError,
    },

    /// Canonical store read or validation error.
    #[error(transparent)]
    CanonicalStore(#[from] zinder_store::CanonicalStoreError),

    /// Wallet `RocksDB` store operation failed.
    #[error(transparent)]
    WalletStore(zinder_wallet_rocksdb::RocksDbWalletError),

    /// Cold wallet construction exceeded its per-sorter spill-file ceiling.
    #[error(
        "wallet construction needs {required_bytes} temporary bytes in one sorter, but wallet_projector.build.max_temporary_file_bytes_per_sorter (ZINDER_WALLET_PROJECTOR__BUILD__MAX_TEMPORARY_FILE_BYTES_PER_SORTER) is {limit_bytes}; set it to at least {required_bytes} and free that much space beside the wallet store, because restarting with the same setting fails again"
    )]
    WalletBuildTemporaryFileLimit {
        /// Configured per-sorter temporary-file ceiling.
        limit_bytes: u64,
        /// Temporary bytes the refused sort needs.
        required_bytes: u64,
    },

    /// Cold wallet construction stopped mid-input because sorter spill exceeded its limit.
    #[error(
        "wallet construction stopped a sorter whose input had not ended: the records so far already need {required_bytes} temporary bytes, more than wallet_projector.build.max_temporary_file_bytes_per_sorter (ZINDER_WALLET_PROJECTOR__BUILD__MAX_TEMPORARY_FILE_BYTES_PER_SORTER) allows ({limit_bytes}), and the complete sort needs more; unset it to use the default of {DEFAULT_TEMPORARY_FILE_BYTES_PER_SORTER} bytes, which covers a Mainnet build from genesis, or raise it well above {required_bytes} with matching free space beside the wallet store, because restarting with the same setting fails again"
    )]
    WalletBuildTemporaryFileLimitBeforeFinish {
        /// Configured per-sorter temporary-file ceiling.
        limit_bytes: u64,
        /// Temporary bytes required by the records sorted so far.
        required_bytes: u64,
    },

    /// Continuous following transition exceeded `max_transition_logical_bytes`.
    #[error(
        "wallet following stopped planning a transition that already needs {required_bytes} logical bytes, more than wallet_projector.follow.max_transition_logical_bytes (ZINDER_WALLET_PROJECTOR__FOLLOW__MAX_TRANSITION_LOGICAL_BYTES) allows ({limit_bytes}), and the complete transition may need more; the wallet is unchanged and the projector stays parked, not ready, until it restarts with a larger setting, so raise it well above {required_bytes}, up to the maximum of {MAX_FOLLOW_MAX_TRANSITION_LOGICAL_BYTES} bytes, with matching memory headroom for the projector, or, if it is already at the maximum, rebuild the wallet in a separately provisioned side-by-side lane"
    )]
    WalletTransitionLogicalByteLimit {
        /// Configured logical-byte ceiling for one following transition.
        limit_bytes: u64,
        /// Accounted logical bytes when the transition stopped, a lower bound
        /// on the ceiling the complete transition needs.
        required_bytes: u64,
    },

    /// Canonical control RPC failed.
    #[error(transparent)]
    CanonicalControl(#[from] super::canonical_writer_control::CanonicalWriterControlError),

    /// Blocking wallet-build task panicked or failed to join.
    #[error("projector build task failed: {0}")]
    BuildTask(#[from] tokio::task::JoinError),

    /// Binding the `ProjectorControl` listener failed.
    #[error("projector owner control could not bind {address}: {source}")]
    ProjectorControlBind {
        /// Configured private-control address that could not be reserved.
        address: SocketAddr,
        /// Concrete listener failure.
        #[source]
        source: std::io::Error,
    },

    /// Serving the `ProjectorControl` gRPC endpoint failed.
    #[error("projector owner control server failed: {0}")]
    ProjectorControlServer(#[source] tonic::transport::Error),

    /// The `ProjectorControl` gRPC server exited unexpectedly.
    #[error("projector owner control server stopped unexpectedly")]
    ProjectorControlStopped,

    /// Enabled `ProjectorControl` lacked its resolved bearer token.
    #[error("enabled projector owner control omitted its resolved bearer token")]
    ProjectorControlTokenMissing,

    /// Canonical secondary diverged from the writer fence.
    #[error(transparent)]
    CanonicalFenceDiverged(zinder_runtime::CanonicalFenceDivergence),

    /// Canonical writer returned an invalid retained-event page.
    #[error("canonical retained-event page is invalid: {reason}")]
    CanonicalEventPageInvalid {
        /// Stable validation reason without untrusted event contents.
        reason: &'static str,
    },

    /// Persisted wallet event cursor fell behind the canonical writer retention floor.
    #[error(
        "wallet event cursor {wallet_event_sequence} expired before retained-event floor {oldest_retained_event_sequence}"
    )]
    CanonicalEventCursorExpired {
        /// Persisted READY wallet cursor that could not be resumed.
        wallet_event_sequence: u64,
        /// First retained event still available from the canonical writer.
        oldest_retained_event_sequence: u64,
    },

    /// Wallet cursor expired beyond one-step recovery and requires a rebuild.
    #[error(
        "wallet cursor {wallet_event_sequence} is no longer retained (floor {oldest_retained_event_sequence}); rebuild the wallet in a separately provisioned side-by-side lane before replacing this projection"
    )]
    WalletRebuildRequired {
        /// Persisted READY wallet cursor that cannot be replayed from the writer.
        wallet_event_sequence: u64,
        /// First retained event still available from the canonical writer.
        oldest_retained_event_sequence: u64,
    },

    /// Collapsed reorg reconciliation spanned more than one bounded event page.
    #[error(
        "wallet reconciliation requires more than {maximum_events} retained events in one bounded page"
    )]
    CanonicalReconciliationEventPageTooLarge {
        /// Hard per-reconciliation retained-event page ceiling.
        maximum_events: u32,
    },

    /// In-process shared `RocksDB` block cache capacity disagreed with the
    /// configured wallet block-cache budget.
    #[error(
        "shared block cache capacity ({actual} bytes) does not match wallet block cache budget ({expected} bytes)"
    )]
    SharedBlockCacheCapacityMismatch {
        /// Configured `wallet_rocksdb_budget.block_cache_bytes`.
        expected: u64,
        /// Capacity of the supplied `SharedBlockCache`.
        actual: u64,
    },

    /// Reconciliation replay suffix exceeded the bounded block ceiling.
    #[error(
        "wallet reconciliation replay suffix has {requested_blocks} blocks, exceeding the bounded maximum {maximum_blocks}"
    )]
    CanonicalReconciliationReplayTooLarge {
        /// Number of current canonical blocks needed after the common ancestor.
        requested_blocks: u32,
        /// Hard per-reconciliation replay ceiling.
        maximum_blocks: u32,
    },

    /// No common canonical ancestor exists within the wallet undo suffix.
    #[error(
        "wallet and current canonical history have no verified common ancestor in the retained undo suffix"
    )]
    CanonicalCommonAncestorUnavailable,

    /// PostgreSQL canonical or wallet store operation failed.
    #[error(transparent)]
    PostgresStore(#[from] zinder_postgres::PostgresStoreError),

    /// PostgreSQL wallet cold build failed.
    #[error(transparent)]
    PostgresBuild(#[from] crate::postgres_build::PostgresWalletBuildError),

    /// PostgreSQL wallet follow session failed.
    #[error(transparent)]
    PostgresFollow(#[from] crate::postgres_follow::PostgresWalletFollowError),

    /// External settled-segment blob store initialization failed.
    #[error(transparent)]
    SegmentStore(#[from] zinder_segment_store::SegmentBlobError),
}

impl From<zinder_wallet_rocksdb::RocksDbWalletError> for ProjectorError {
    fn from(error: zinder_wallet_rocksdb::RocksDbWalletError) -> Self {
        use zinder_rocksdb_bulk_load::BulkLoadError;
        use zinder_wallet_rocksdb::RocksDbWalletError;

        // An undersized spill or transition ceiling is an operator setting,
        // not a storage fault, and every restart with the same value fails the
        // same way.
        if let RocksDbWalletError::BulkLoad(BulkLoadError::TemporaryFileLimit {
            limit_bytes,
            required_bytes,
        }) = error
        {
            return Self::WalletBuildTemporaryFileLimit {
                limit_bytes,
                required_bytes,
            };
        }
        if let RocksDbWalletError::BulkLoad(BulkLoadError::TemporaryFileLimitBeforeFinish {
            limit_bytes,
            required_bytes,
        }) = error
        {
            return Self::WalletBuildTemporaryFileLimitBeforeFinish {
                limit_bytes,
                required_bytes,
            };
        }
        if let RocksDbWalletError::TransitionLogicalByteLimit {
            limit_bytes,
            required_bytes,
        } = error
        {
            return Self::WalletTransitionLogicalByteLimit {
                limit_bytes,
                required_bytes,
            };
        }
        Self::WalletStore(error)
    }
}

/// Loads and validates projector configuration from defaults, file, environment, and overrides.
pub fn load_projector_config(
    config_path: Option<PathBuf>,
    overrides: ProjectorConfigOverrides,
) -> Result<ProjectorConfig, ProjectorError> {
    resolve_projector_config_from_raw(load_raw_projector_config(
        config_path,
        overrides,
        std::env::vars(),
    )?)
}

/// Loads and validates projector configuration from already-merged file and
/// environment sources without re-reading them.
pub fn load_projector_config_from_merged(
    merged: zinder_runtime::MergedConfig,
    overrides: ProjectorConfigOverrides,
) -> Result<ProjectorConfig, ProjectorError> {
    resolve_projector_config_from_raw(load_raw_projector_config_from_loader(
        merged.into_loader(),
        overrides,
    )?)
}

/// Loads and validates projector configuration using explicit `ZINDER_*`
/// environment pairs.
pub fn load_projector_config_with_env(
    config_path: Option<PathBuf>,
    overrides: ProjectorConfigOverrides,
    environment: impl IntoIterator<Item = (String, String)>,
) -> Result<ProjectorConfig, ProjectorError> {
    resolve_projector_config_from_raw(load_raw_projector_config(
        config_path,
        overrides,
        environment,
    )?)
}

pub(crate) fn load_backup_config(
    config_path: Option<PathBuf>,
    overrides: ProjectorConfigOverrides,
) -> Result<(Network, zinder_runtime::ResolvedProjectorControl), ConfigError> {
    let capture_settings = std::env::vars().filter(|(name, _)| {
        name == "ZINDER_NETWORK"
            || name.starts_with("ZINDER_NETWORK_")
            || name == "ZINDER_STORAGE__ENGINE"
            || name == "ZINDER_PROJECTOR_CONTROL"
            || name.starts_with("ZINDER_PROJECTOR_CONTROL_")
            || name == "ZINDER_STORAGE__DATA_DIR"
    });
    let raw = load_raw_projector_config(config_path, overrides, capture_settings)?;
    if raw.storage.engine == Some(StorageEngine::Postgres) {
        return Err(ConfigError::invalid(
            "zinder backup is unsupported when storage.engine = \"postgres\"; use PostgreSQL backups and segment object-store versioning",
        ));
    }
    let storage_data_dir = validate_optional_data_dir(raw.storage.data_dir)?;
    Ok((
        raw.network.resolve()?,
        resolve_projector_control_with_data_dir(
            raw.projector_control,
            storage_data_dir.as_deref(),
        )?,
    ))
}

fn load_raw_projector_config(
    config_path: Option<PathBuf>,
    overrides: ProjectorConfigOverrides,
    environment: impl IntoIterator<Item = (String, String)>,
) -> Result<ZinderConfig, ConfigError> {
    let loader = ConfigLoader::new()
        .with_file(config_path)
        .with_zinder_env_from_map(environment)?;
    load_raw_projector_config_from_loader(loader, overrides)
}

fn load_raw_projector_config_from_loader(
    loader: ConfigLoader,
    overrides: ProjectorConfigOverrides,
) -> Result<ZinderConfig, ConfigError> {
    loader
        .with_ops_section(crate::runtime::SERVICE)?
        .with_security_section()?
        .with_override_if("network.name", overrides.network)?
        .with_override_path_if("storage.path", overrides.canonical_path)?
        .with_override_path_if("storage.secondary_path", overrides.canonical_secondary_path)?
        .with_override_path_if("wallet.path", overrides.wallet_path)?
        .with_override_if(
            "wallet_projector.reorg_window_blocks",
            overrides.reorg_window_blocks,
        )?
        .with_override_if("ingest_control.addr", overrides.ingest_control_addr)?
        .with_override_path_if(
            "ingest_control.bearer_token_path",
            overrides.ingest_control_bearer_token_path,
        )?
        .with_override_if(
            "projector_control.listen_addr",
            overrides
                .projector_control_listen_addr
                .map(|address| address.to_string()),
        )?
        .with_override_path_if(
            "projector_control.bearer_token_path",
            overrides.projector_control_bearer_token_path,
        )?
        .with_override_path_if(
            "projector_control.checkpoint_staging_root",
            overrides.projector_control_checkpoint_staging_root,
        )?
        .with_override_if(
            "ops.listen_addr",
            overrides.ops_listen_addr.map(|address| address.to_string()),
        )?
        .load()
}

/// Renders the complete accepted config shape without exposing auth material.
pub fn projector_config_toml(config: &ProjectorConfig) -> Result<String, ProjectorError> {
    let (storage, wallet, ingest_control, projector_control) =
        match (config.storage_engine, config.postgres.as_deref()) {
            (StorageEngine::Postgres, Some(pg)) => render_postgres_sections(config, pg),
            _ => render_rocksdb_sections(config),
        };
    let toml_config = ZinderConfig {
        deployment: DeploymentSection::from_resolved(config.profile),
        network: NetworkSection::from_network(config.network),
        storage,
        wallet,
        wallet_projector: ProjectorSection {
            reorg_window_blocks: Some(config.reorg_window_blocks),
            fence_convergence_timeout_seconds: Some(config.fence_convergence_timeout.as_secs()),
            build: ProjectorBuildSection {
                max_outpoint_sort_memory_bytes: Some(config.build.max_outpoint_sort_memory_bytes),
                max_secondary_sort_memory_bytes_per_sorter: Some(
                    config.build.max_secondary_sort_memory_bytes_per_sorter,
                ),
                max_temporary_file_bytes_per_sorter: Some(
                    config.build.max_temporary_file_bytes_per_sorter,
                ),
                sst_target_logical_bytes: Some(config.build.sst_target_logical_bytes),
                max_accounted_reorg_undo_bytes: Some(config.build.max_accounted_reorg_undo_bytes),
                accumulator_hashing_workers: Some(config.build.accumulator_hashing_workers.get()),
            },
            follow: ProjectorFollowSection {
                max_transition_logical_bytes: Some(
                    config.follow.max_transition_logical_bytes.get(),
                ),
            },
        },
        ingest_control,
        projector_control,
        ops: OpsSection::from_resolved(config.ops_listen_addr),
        observability: config.observability.clone(),
        security: SecuritySection::from_resolved(config.allow_public_bind),
        ..ZinderConfig::default()
    };
    toml::to_string(&toml_config)
        .map_err(|source| ConfigError::Render { source })
        .map_err(ProjectorError::from)
}

fn render_postgres_sections(
    config: &ProjectorConfig,
    pg: &ProjectorPostgresConfig,
) -> (
    StorageSection,
    WalletSection,
    IngestControlSection,
    ProjectorControlSection,
) {
    let has_write_url =
        pg.postgres_section.write_url.is_some() || pg.postgres_section.write_url_path.is_some();
    (
        StorageSection {
            data_dir: config.storage_data_dir.clone(),
            full_blocks: config.storage_full_blocks,
            raw_blob_policy: config
                .profile
                .is_none()
                .then_some(config.expected_canonical_raw_blob_retention),
            secondary_catchup_interval_ms: Some(
                u64::try_from(pg.secondary_catchup_interval.as_millis()).unwrap_or(u64::MAX),
            ),
            engine: Some(StorageEngine::Postgres),
            postgres: PostgresStorageSection::from_resolved_redacted(
                &pg.canonical_reader,
                &pg.postgres_section,
                has_write_url,
            ),
            segment_store: SegmentStoreSection::from_resolved_redacted(
                &pg.segment_store,
                &pg.segment_store_section,
            ),
            ..StorageSection::default()
        },
        WalletSection {
            path: None,
            secondary_path: None,
            rocksdb: WalletSection::default().rocksdb,
            postgres: WalletPostgresSection::from_resolved_redacted(
                &pg.wallet_writer,
                &pg.wallet_postgres_section,
                true,
            ),
        },
        IngestControlSection::default(),
        ProjectorControlSection::default(),
    )
}

fn render_rocksdb_sections(
    config: &ProjectorConfig,
) -> (
    StorageSection,
    WalletSection,
    IngestControlSection,
    ProjectorControlSection,
) {
    (
        StorageSection {
            data_dir: config.storage_data_dir.clone(),
            path: Some(config.canonical_path.clone()),
            secondary_path: Some(config.canonical_secondary_path.clone()),
            full_blocks: config.storage_full_blocks,
            raw_blob_policy: config
                .profile
                .is_none()
                .then_some(config.expected_canonical_raw_blob_retention),
            canonical: StorageRoleSection::from_resolved(config.canonical_rocksdb_budget),
            ..StorageSection::default()
        },
        WalletSection::from_resolved_writer(
            config.wallet_path.clone(),
            config.wallet_rocksdb_budget,
        ),
        IngestControlSection::from_reader(&ResolvedIngestControlReader {
            addr: config.ingest_control_addr.clone(),
            bearer_token_path: config.ingest_control_bearer_token_path.clone(),
            bearer_token: config.ingest_control_bearer_token.clone(),
        }),
        ProjectorControlSection::from_control(&config.projector_control),
    )
}

fn resolve_projector_paths(
    storage: &mut StorageSection,
    wallet_path: Option<PathBuf>,
) -> Result<(PathBuf, PathBuf, PathBuf), ConfigError> {
    storage.data_dir = validate_optional_data_dir(storage.data_dir.take())?;
    let data_dir = storage.data_dir.as_deref();
    let effective_root = data_dir.unwrap_or_else(|| Path::new(DEFAULT_DATA_DIR));
    let canonical_path = validate_optional_path(storage.path.take(), "storage.path")?
        .unwrap_or_else(|| derive_canonical_path(effective_root));
    let canonical_secondary_path =
        validate_optional_path(storage.secondary_path.take(), "storage.secondary_path")?
            .unwrap_or_else(|| {
                data_dir.map_or_else(
                    || PathBuf::from(DEFAULT_CANONICAL_SECONDARY_PATH),
                    |dir| derive_canonical_secondary_path(dir, "wallet-projector"),
                )
            });
    let wallet_path = validate_optional_path(wallet_path, "wallet.path")?
        .unwrap_or_else(|| derive_wallet_path(effective_root));
    require_distinct_paths(&canonical_path, &canonical_secondary_path, &wallet_path)?;
    Ok((canonical_path, canonical_secondary_path, wallet_path))
}

/// Validates and resolves an already-deserialized unified [`ZinderConfig`] for
/// `zinder-wallet-projector`.
pub fn resolve_projector_config_from_raw(
    mut raw: ZinderConfig,
) -> Result<ProjectorConfig, ProjectorError> {
    let storage_engine = raw.storage.engine.unwrap_or_default();
    let profile = raw.deployment.preset;
    let network = std::mem::take(&mut raw.network).resolve()?;
    let storage_full_blocks = raw.storage.full_blocks;
    let expected_canonical_raw_blob_retention = resolve_expected_raw_blob_retention(
        profile,
        storage_full_blocks,
        raw.storage.raw_blob_policy,
    )?;
    let canonical_rocksdb_budget =
        resolve_canonical_reader_rocksdb_budget(raw.storage.canonical.rocksdb.clone())?;
    let wallet_rocksdb_budget =
        resolve_wallet_projection_writer_rocksdb_budget(raw.wallet.rocksdb.clone())?;
    let resolved_backend = if storage_engine == StorageEngine::Postgres {
        resolve_postgres_backend_config(&mut raw, storage_engine)?
    } else {
        resolve_rocksdb_backend_config(&mut raw)?
    };
    let reorg_window_blocks = require_nonzero_u32(
        raw.wallet_projector
            .reorg_window_blocks
            .or(Some(DEFAULT_REORG_WINDOW_BLOCKS)),
        "wallet_projector.reorg_window_blocks",
    )?;
    let fence_convergence_timeout_seconds = require_nonzero_u64(
        raw.wallet_projector
            .fence_convergence_timeout_seconds
            .or(Some(DEFAULT_FENCE_CONVERGENCE_TIMEOUT_SECONDS)),
        "wallet_projector.fence_convergence_timeout_seconds",
    )?;
    let build = resolve_build_config(&raw.wallet_projector.build)?;
    let follow = resolve_follow_config(&raw.wallet_projector.follow)?;
    let ops_listen_addr = resolve_ops_listen_addr(raw.ops)?;
    let allow_public_bind = resolve_allow_public_bind(SecuritySection {
        allow_public_bind: Some(
            raw.security
                .allow_public_bind
                .unwrap_or(DEFAULT_ALLOW_PUBLIC_BIND),
        ),
    })?;
    guard_optional_serving_bind("ops.listen_addr", ops_listen_addr, allow_public_bind)?;

    Ok(ProjectorConfig {
        storage_engine,
        postgres: resolved_backend.postgres,
        profile,
        network,
        storage_data_dir: resolved_backend.storage_data_dir,
        canonical_path: resolved_backend.canonical_path,
        canonical_secondary_path: resolved_backend.canonical_secondary_path,
        storage_full_blocks,
        expected_canonical_raw_blob_retention,
        wallet_path: resolved_backend.wallet_path,
        canonical_rocksdb_budget,
        wallet_rocksdb_budget,
        reorg_window_blocks,
        fence_convergence_timeout: Duration::from_secs(fence_convergence_timeout_seconds),
        build,
        follow,
        ingest_control_addr: resolved_backend.ingest_control.addr,
        ingest_control_bearer_token_path: resolved_backend.ingest_control.bearer_token_path,
        ingest_control_bearer_token: resolved_backend.ingest_control.bearer_token,
        projector_control: resolved_backend.projector_control,
        ops_listen_addr,
        observability: raw.observability,
        allow_public_bind,
    })
}

struct ResolvedProjectorBackend {
    storage_data_dir: Option<PathBuf>,
    canonical_path: PathBuf,
    canonical_secondary_path: PathBuf,
    wallet_path: PathBuf,
    postgres: Option<Box<ProjectorPostgresConfig>>,
    ingest_control: ResolvedIngestControlReader,
    projector_control: zinder_runtime::ResolvedProjectorControl,
}

fn resolve_postgres_backend_config(
    raw: &mut ZinderConfig,
    storage_engine: StorageEngine,
) -> Result<ResolvedProjectorBackend, ProjectorError> {
    let _ignored_ingest_control = resolve_engine_ingest_control_reader(
        storage_engine,
        std::mem::take(&mut raw.ingest_control),
    )?;
    if matches!(
        raw.projector_control.listen_addr,
        zinder_runtime::Toggle::Enabled(_)
    ) || raw.projector_control.bearer_token.is_some()
        || raw.projector_control.bearer_token_path.is_some()
        || raw.projector_control.checkpoint_staging_root.is_some()
    {
        return Err(ConfigError::invalid(
            "projector_control is not supported with storage.engine = \"postgres\"; remove [projector_control] settings",
        )
        .into());
    }
    let storage_data_dir = validate_optional_data_dir(raw.storage.data_dir.take())?;
    let timing = resolve_postgres_reader_timing(&raw.storage)?;
    let postgres_section = std::mem::take(&mut raw.storage.postgres);
    let wallet_postgres_section = std::mem::take(&mut raw.wallet.postgres);
    let segment_store_section = std::mem::take(&mut raw.storage.segment_store);
    let canonical_reader = resolve_postgres_projector_canonical_reader_storage(&postgres_section)?;
    let wallet_writer =
        resolve_postgres_wallet_writer_storage(&postgres_section, &wallet_postgres_section)?;
    let segment_store = resolve_segment_store_settings(&segment_store_section, false)?;
    let writer_id = wallet_postgres_section.writer_id.clone();
    let postgres = ProjectorPostgresConfig {
        canonical_reader,
        wallet_writer,
        segment_store,
        writer_id,
        secondary_catchup_interval: timing.secondary_catchup_interval,
        postgres_section,
        wallet_postgres_section,
        segment_store_section,
    };
    let ingest_control = ResolvedIngestControlReader {
        addr: String::new(),
        bearer_token_path: None,
        bearer_token: None,
    };
    let projector_control = resolve_projector_control_with_data_dir(
        ProjectorControlSection::default(),
        storage_data_dir.as_deref(),
    )?;
    Ok(ResolvedProjectorBackend {
        storage_data_dir,
        canonical_path: PathBuf::new(),
        canonical_secondary_path: PathBuf::new(),
        wallet_path: PathBuf::new(),
        postgres: Some(Box::new(postgres)),
        ingest_control,
        projector_control,
    })
}

fn resolve_rocksdb_backend_config(
    raw: &mut ZinderConfig,
) -> Result<ResolvedProjectorBackend, ProjectorError> {
    let (canonical_path, canonical_secondary_path, wallet_path) =
        resolve_projector_paths(&mut raw.storage, raw.wallet.path.take())?;
    let storage_data_dir = raw.storage.data_dir.take();
    let ingest_control = resolve_ingest_control_reader(std::mem::take(&mut raw.ingest_control))?;
    let projector_control = resolve_projector_control_with_data_dir(
        std::mem::take(&mut raw.projector_control),
        storage_data_dir.as_deref(),
    )?;
    Ok(ResolvedProjectorBackend {
        storage_data_dir,
        canonical_path,
        canonical_secondary_path,
        wallet_path,
        postgres: None,
        ingest_control,
        projector_control,
    })
}

fn resolve_expected_raw_blob_retention(
    profile: Option<DeploymentProfile>,
    full_blocks: Option<bool>,
    configured: Option<RawBlobRetention>,
) -> Result<RawBlobRetention, ConfigError> {
    let Some(profile) = profile else {
        return Ok(resolve_manual_raw_blob_retention(full_blocks, configured)?
            .unwrap_or(DEFAULT_RAW_BLOB_RETENTION));
    };
    if matches!(profile, DeploymentProfile::LightWallet) {
        return Err(ConfigError::invalid(
            "deployment.preset = \"light-wallet\" runs no wallet projector; the light-wallet deployment serves node-backed reads without a wallet projection",
        ));
    }
    profile.resolve_raw_blob_retention(full_blocks, configured)
}

fn resolve_build_config(raw: &ProjectorBuildSection) -> Result<ProjectorBuildConfig, ConfigError> {
    Ok(ProjectorBuildConfig {
        max_outpoint_sort_memory_bytes: require_nonzero_u64(
            raw.max_outpoint_sort_memory_bytes
                .or_else(|| Some(zinder_runtime::wallet_build_outpoint_sort_memory_bytes())),
            "wallet_projector.build.max_outpoint_sort_memory_bytes",
        )?,
        max_secondary_sort_memory_bytes_per_sorter: require_nonzero_u64(
            raw.max_secondary_sort_memory_bytes_per_sorter.or_else(|| {
                Some(zinder_runtime::wallet_build_secondary_sort_memory_bytes_per_sorter())
            }),
            "wallet_projector.build.max_secondary_sort_memory_bytes_per_sorter",
        )?,
        max_temporary_file_bytes_per_sorter: require_nonzero_u64(
            raw.max_temporary_file_bytes_per_sorter
                .or(Some(DEFAULT_TEMPORARY_FILE_BYTES_PER_SORTER)),
            "wallet_projector.build.max_temporary_file_bytes_per_sorter",
        )?,
        sst_target_logical_bytes: require_nonzero_u64(
            raw.sst_target_logical_bytes
                .or(Some(DEFAULT_SST_TARGET_LOGICAL_BYTES)),
            "wallet_projector.build.sst_target_logical_bytes",
        )?,
        max_accounted_reorg_undo_bytes: require_nonzero_u64(
            raw.max_accounted_reorg_undo_bytes
                .or_else(|| Some(zinder_runtime::wallet_build_reorg_undo_memory_bytes())),
            "wallet_projector.build.max_accounted_reorg_undo_bytes",
        )?,
        accumulator_hashing_workers: match raw.accumulator_hashing_workers {
            Some(workers) => NonZeroU32::new(workers)
                .filter(|workers| workers.get() <= MAX_ACCUMULATOR_HASHING_WORKERS)
                .ok_or_else(|| {
                    ConfigError::invalid(format!(
                        "wallet_projector.build.accumulator_hashing_workers must be between 1 and \
                         {MAX_ACCUMULATOR_HASHING_WORKERS}"
                    ))
                })?,
            None => RocksDbWalletBuildOptions::automatic_accumulator_hashing_workers(),
        },
    })
}

fn resolve_follow_config(
    raw: &ProjectorFollowSection,
) -> Result<ProjectorFollowConfig, ConfigError> {
    let max_transition_logical_bytes = require_nonzero_u64(
        raw.max_transition_logical_bytes
            .or(Some(DEFAULT_FOLLOW_MAX_TRANSITION_LOGICAL_BYTES)),
        "wallet_projector.follow.max_transition_logical_bytes",
    )?;
    if max_transition_logical_bytes > MAX_FOLLOW_MAX_TRANSITION_LOGICAL_BYTES {
        return Err(ConfigError::invalid(format!(
            "wallet_projector.follow.max_transition_logical_bytes must not exceed {MAX_FOLLOW_MAX_TRANSITION_LOGICAL_BYTES} bytes"
        )));
    }
    let Some(max_transition_logical_bytes) = NonZeroU64::new(max_transition_logical_bytes) else {
        return Err(ConfigError::invalid(
            "wallet_projector.follow.max_transition_logical_bytes must be greater than zero",
        ));
    };
    Ok(ProjectorFollowConfig {
        max_transition_logical_bytes,
        parked_retention_lease_duration: DEFAULT_PARKED_RETENTION_LEASE_DURATION,
    })
}

fn require_distinct_paths(
    canonical: &Path,
    canonical_secondary: &Path,
    wallet: &Path,
) -> Result<(), ConfigError> {
    let paths = [canonical, canonical_secondary, wallet];
    let identities = paths
        .iter()
        .map(|path| normalized_storage_path_identity(path))
        .collect::<Result<Vec<_>, _>>()?;
    for (index, path) in identities.iter().enumerate() {
        if identities[index + 1..]
            .iter()
            .any(|other| other == path || other.starts_with(path) || path.starts_with(other))
        {
            return Err(ConfigError::invalid(
                "storage.path, storage.secondary_path, and wallet.path must be disjoint roots",
            ));
        }
    }
    Ok(())
}

/// Resolves a configured storage path to the lexical absolute identity the
/// projector will use, without requiring its secondary directory to exist.
///
/// The projector must reject `./`, `..`, and nested aliases before `RocksDB`
/// creates secondary metadata. Filesystem canonicalization alone is
/// insufficient because the secondary directory is intentionally absent on
/// first startup.
fn normalized_storage_path_identity(path: &Path) -> Result<PathBuf, ConfigError> {
    let absolute = if path.is_absolute() {
        path.to_path_buf()
    } else {
        std::env::current_dir()
            .map_err(|source| {
                ConfigError::invalid(format!(
                    "could not resolve relative storage path {}: {source}",
                    path.display()
                ))
            })?
            .join(path)
    };
    let mut normalized = PathBuf::new();
    for component in absolute.components() {
        match component {
            Component::Prefix(prefix) => normalized.push(prefix.as_os_str()),
            Component::RootDir => normalized.push(component.as_os_str()),
            Component::CurDir => {}
            Component::ParentDir => {
                let _was_popped = normalized.pop();
            }
            Component::Normal(part) => normalized.push(part),
        }
    }
    Ok(normalized)
}

fn require_nonzero_u32(configured: Option<u32>, field: &'static str) -> Result<u32, ConfigError> {
    let configured = require_field(configured, field)?;
    if configured == 0 {
        return Err(ConfigError::invalid(format!(
            "{field} must be greater than zero"
        )));
    }
    Ok(configured)
}

fn require_nonzero_u64(configured: Option<u64>, field: &'static str) -> Result<u64, ConfigError> {
    let configured = require_field(configured, field)?;
    if configured == 0 {
        return Err(ConfigError::invalid(format!(
            "{field} must be greater than zero"
        )));
    }
    Ok(configured)
}

#[cfg(test)]
mod tests {
    use zinder_rocksdb_bulk_load::BulkLoadError;
    use zinder_wallet_rocksdb::{RocksDbWalletBuildOptions, RocksDbWalletError};

    use super::{
        DEFAULT_FOLLOW_MAX_TRANSITION_LOGICAL_BYTES, DEFAULT_TEMPORARY_FILE_BYTES_PER_SORTER,
        MAX_FOLLOW_MAX_TRANSITION_LOGICAL_BYTES, ProjectorBuildSection, ProjectorError,
        ProjectorFollowSection, resolve_build_config, resolve_follow_config,
    };

    /// Largest single-sorter spill observed for a Mainnet wallet build from
    /// genesis in late 2026.
    const OBSERVED_MAINNET_SORTER_SPILL_BYTES: u64 = 98_524_054_494;

    #[test]
    fn default_spill_ceiling_doubles_the_observed_mainnet_requirement() {
        assert!(
            OBSERVED_MAINNET_SORTER_SPILL_BYTES
                .checked_mul(2)
                .is_some_and(|headroom| DEFAULT_TEMPORARY_FILE_BYTES_PER_SORTER >= headroom)
        );
    }

    #[tokio::test]
    async fn owner_control_server_failure_names_its_cause() -> Result<(), Box<dyn std::error::Error>>
    {
        let held_listener = std::net::TcpListener::bind("127.0.0.1:0")?;
        let listen_addr = held_listener.local_addr()?;
        let bind_error = std::net::TcpListener::bind(listen_addr)
            .err()
            .ok_or("a second bind of a held port must fail")?;
        let transport_error = tonic::transport::Server::builder()
            .add_routes(tonic::service::Routes::default())
            .serve(listen_addr)
            .await
            .err()
            .ok_or("serving on a held port must fail")?;

        let error = ProjectorError::ProjectorControlServer(transport_error);

        assert!(
            zinder_runtime::ErrorChain(&error)
                .to_string()
                .ends_with(&bind_error.to_string()),
            "owner control server failure must name its cause: {error}"
        );
        Ok(())
    }

    #[test]
    fn spill_refused_before_the_input_ended_is_not_reported_as_the_target() {
        let error = ProjectorError::from(RocksDbWalletError::BulkLoad(
            BulkLoadError::TemporaryFileLimitBeforeFinish {
                limit_bytes: 68_719_476_736,
                required_bytes: 69_000_000_000,
            },
        ));
        let message = error.to_string();

        assert!(matches!(
            error,
            ProjectorError::WalletBuildTemporaryFileLimitBeforeFinish {
                limit_bytes: 68_719_476_736,
                required_bytes: 69_000_000_000,
            }
        ));
        assert!(
            message.contains("ZINDER_WALLET_PROJECTOR__BUILD__MAX_TEMPORARY_FILE_BYTES_PER_SORTER")
        );
        assert!(message.contains("the complete sort needs more"));
        assert!(message.contains(&DEFAULT_TEMPORARY_FILE_BYTES_PER_SORTER.to_string()));
        assert!(!message.contains("set it to at least"));
    }

    #[test]
    fn undersized_spill_ceiling_names_the_setting_and_required_bytes() {
        let error = ProjectorError::from(RocksDbWalletError::BulkLoad(
            BulkLoadError::TemporaryFileLimit {
                limit_bytes: 68_719_476_736,
                required_bytes: OBSERVED_MAINNET_SORTER_SPILL_BYTES,
            },
        ));
        let message = error.to_string();

        assert!(matches!(
            error,
            ProjectorError::WalletBuildTemporaryFileLimit {
                limit_bytes: 68_719_476_736,
                required_bytes: OBSERVED_MAINNET_SORTER_SPILL_BYTES,
            }
        ));
        assert!(message.contains("wallet_projector.build.max_temporary_file_bytes_per_sorter"));
        assert!(
            message.contains("ZINDER_WALLET_PROJECTOR__BUILD__MAX_TEMPORARY_FILE_BYTES_PER_SORTER")
        );
        assert!(message.contains("98524054494"));
    }

    #[test]
    fn oversized_following_transition_names_the_setting_and_its_maximum() {
        let error = ProjectorError::from(RocksDbWalletError::TransitionLogicalByteLimit {
            limit_bytes: DEFAULT_FOLLOW_MAX_TRANSITION_LOGICAL_BYTES,
            required_bytes: 536_870_913,
        });
        let message = error.to_string();

        assert!(matches!(
            error,
            ProjectorError::WalletTransitionLogicalByteLimit {
                limit_bytes: DEFAULT_FOLLOW_MAX_TRANSITION_LOGICAL_BYTES,
                required_bytes: 536_870_913,
            }
        ));
        assert!(message.contains("wallet_projector.follow.max_transition_logical_bytes"));
        assert!(message.contains("ZINDER_WALLET_PROJECTOR__FOLLOW__MAX_TRANSITION_LOGICAL_BYTES"));
        assert!(message.contains("536870913"));
        assert!(message.contains("1073741824"));
        assert!(message.contains("the wallet is unchanged"));
        assert!(message.contains("stays parked"));
        assert!(!message.contains("fails again"));
        assert!(message.contains("side-by-side"));
    }

    #[test]
    fn other_wallet_failures_stay_wallet_store_errors() {
        assert!(matches!(
            ProjectorError::from(RocksDbWalletError::EmptyCanonicalHistory),
            ProjectorError::WalletStore(RocksDbWalletError::EmptyCanonicalHistory)
        ));
    }

    #[test]
    fn follow_transition_budget_defaults_within_the_single_host_envelope()
    -> Result<(), zinder_runtime::ConfigError> {
        let resolved = resolve_follow_config(&ProjectorFollowSection {
            max_transition_logical_bytes: Some(DEFAULT_FOLLOW_MAX_TRANSITION_LOGICAL_BYTES),
        })?;

        assert_eq!(
            resolved.max_transition_logical_bytes.get(),
            DEFAULT_FOLLOW_MAX_TRANSITION_LOGICAL_BYTES
        );
        Ok(())
    }

    fn build_section(accumulator_hashing_workers: Option<u32>) -> ProjectorBuildSection {
        ProjectorBuildSection {
            max_outpoint_sort_memory_bytes: Some(1),
            max_secondary_sort_memory_bytes_per_sorter: Some(1),
            max_temporary_file_bytes_per_sorter: Some(1),
            sst_target_logical_bytes: Some(1),
            max_accounted_reorg_undo_bytes: Some(1),
            accumulator_hashing_workers,
        }
    }

    #[test]
    fn accumulator_hashing_workers_default_to_the_automatic_count()
    -> Result<(), zinder_runtime::ConfigError> {
        assert_eq!(
            resolve_build_config(&build_section(None))?.accumulator_hashing_workers,
            RocksDbWalletBuildOptions::automatic_accumulator_hashing_workers()
        );
        assert_eq!(
            resolve_build_config(&build_section(Some(6)))?
                .accumulator_hashing_workers
                .get(),
            6
        );
        Ok(())
    }

    #[test]
    fn accumulator_hashing_workers_refuse_zero() {
        let refused = resolve_build_config(&build_section(Some(0)));
        assert!(refused.is_err_and(|error| {
            error
                .to_string()
                .contains("wallet_projector.build.accumulator_hashing_workers")
        }));
    }

    #[test]
    fn accumulator_hashing_workers_refuse_values_above_the_maximum()
    -> Result<(), zinder_runtime::ConfigError> {
        assert_eq!(
            resolve_build_config(&build_section(Some(64)))?
                .accumulator_hashing_workers
                .get(),
            64
        );
        let refused = resolve_build_config(&build_section(Some(65)));
        assert!(refused.is_err_and(|error| {
            let message = error.to_string();
            message.contains("wallet_projector.build.accumulator_hashing_workers")
                && message.contains("64")
        }));
        Ok(())
    }

    #[test]
    fn follow_transition_budget_refuses_the_unbounded_single_host_value() {
        assert!(
            resolve_follow_config(&ProjectorFollowSection {
                max_transition_logical_bytes: Some(
                    MAX_FOLLOW_MAX_TRANSITION_LOGICAL_BYTES.saturating_add(1),
                ),
            })
            .is_err()
        );
    }

    #[test]
    fn canonical_secondary_open_error_displays_nested_rocksdb_cause()
    -> Result<(), Box<dyn std::error::Error>> {
        let files = tempfile::tempdir()?;
        let missing_primary = files.path().join("missing/canonical");
        let Err(rocks_error) =
            rust_rocksdb::DB::list_cf(&rust_rocksdb::Options::default(), &missing_primary)
        else {
            return Err("missing RocksDB path should fail list_cf".into());
        };
        let rocks_message = rocks_error.to_string();
        let secondary_path = files.path().join("canonical-secondary");
        let open_error = ProjectorError::CanonicalSecondaryOpen {
            primary_path: missing_primary.clone(),
            secondary_path: secondary_path.clone(),
            source: zinder_store::CanonicalStoreError::RocksDbOperation {
                operation: "open canonical secondary",
                source: rocks_error,
            },
        };
        let rendered = open_error.to_string();
        assert!(
            rendered.contains(&secondary_path.display().to_string()),
            "{rendered}"
        );
        assert!(
            rendered.contains(&missing_primary.display().to_string()),
            "{rendered}"
        );
        assert!(
            rendered.contains("canonical store RocksDB open canonical secondary failed"),
            "{rendered}"
        );
        assert!(rendered.contains(&rocks_message), "{rendered}");
        let nested_source = std::error::Error::source(&open_error)
            .and_then(std::error::Error::source)
            .ok_or("canonical secondary open failure should preserve nested RocksDB source")?;
        assert_eq!(nested_source.to_string(), rocks_message);
        Ok(())
    }

    fn base_postgres_projector_env() -> Vec<(String, String)> {
        vec![
            (
                "ZINDER_NETWORK__NAME".to_owned(),
                "zcash-regtest".to_owned(),
            ),
            ("ZINDER_STORAGE__ENGINE".to_owned(), "postgres".to_owned()),
            (
                "ZINDER_STORAGE__POSTGRES__READ_URL".to_owned(),
                "postgres://canon_ro:secret-ro@127.0.0.1:5432/zinder".to_owned(),
            ),
            (
                "ZINDER_STORAGE__POSTGRES__WRITE_URL".to_owned(),
                "postgres://canon_rw:secret-rw@127.0.0.1:5432/zinder".to_owned(),
            ),
            (
                "ZINDER_STORAGE__SEGMENT_STORE__BACKEND".to_owned(),
                "fs".to_owned(),
            ),
            (
                "ZINDER_STORAGE__SEGMENT_STORE__PATH".to_owned(),
                "/tmp/zinder-segments".to_owned(),
            ),
        ]
    }

    #[test]
    fn postgres_config_reuses_storage_urls_and_redacts_rendered_toml()
    -> Result<(), Box<dyn std::error::Error>> {
        use secrecy::ExposeSecret as _;

        let loaded = super::load_projector_config_with_env(
            None,
            super::ProjectorConfigOverrides::default(),
            base_postgres_projector_env(),
        )?;
        assert_eq!(
            loaded.storage_engine,
            zinder_runtime::StorageEngine::Postgres
        );
        let pg = loaded
            .postgres
            .as_deref()
            .ok_or("expected resolved postgres projector config")?;
        assert_eq!(
            pg.canonical_reader.schema_name,
            zinder_runtime::DEFAULT_POSTGRES_SCHEMA
        );
        assert_eq!(
            pg.wallet_writer.schema_name,
            zinder_runtime::DEFAULT_WALLET_POSTGRES_SCHEMA
        );
        assert_eq!(
            pg.canonical_reader.database_url.expose_secret(),
            "postgres://canon_ro:secret-ro@127.0.0.1:5432/zinder"
        );
        assert_eq!(
            pg.wallet_writer.database_url.expose_secret(),
            "postgres://canon_rw:secret-rw@127.0.0.1:5432/zinder"
        );

        let rendered = super::projector_config_toml(&loaded)?;
        assert!(rendered.contains("engine = \"postgres\""), "{rendered}");
        assert!(rendered.contains("schema = \"wallet\""), "{rendered}");
        assert!(!rendered.contains("secret-ro"), "{rendered}");
        assert!(!rendered.contains("secret-rw"), "{rendered}");
        assert!(!rendered.contains("ingest_control"), "{rendered}");
        assert!(!rendered.contains("wallet_rocksdb"), "{rendered}");
        Ok(())
    }

    #[test]
    fn postgres_config_rejects_same_wallet_and_canonical_schema_or_ingest_control() {
        let mut same_schema = base_postgres_projector_env();
        same_schema.push((
            "ZINDER_WALLET__POSTGRES__SCHEMA".to_owned(),
            "zinder_canonical".to_owned(),
        ));
        let same_err = super::load_projector_config_with_env(
            None,
            super::ProjectorConfigOverrides::default(),
            same_schema,
        )
        .err()
        .map_or_default(|err| err.to_string());
        assert!(same_err.contains("must not reuse"), "{same_err}");

        let mut with_ingest_control = base_postgres_projector_env();
        with_ingest_control.push((
            "ZINDER_INGEST_CONTROL__ADDR".to_owned(),
            "http://127.0.0.1:9100".to_owned(),
        ));
        assert!(
            super::load_projector_config_with_env(
                None,
                super::ProjectorConfigOverrides::default(),
                with_ingest_control,
            )
            .is_err()
        );

        for (key, value) in [
            (
                "ZINDER_PROJECTOR_CONTROL__LISTEN_ADDR",
                "127.0.0.1:9101".to_owned(),
            ),
            (
                "ZINDER_PROJECTOR_CONTROL__BEARER_TOKEN",
                "inline-projector-token".to_owned(),
            ),
            (
                "ZINDER_PROJECTOR_CONTROL__BEARER_TOKEN_PATH",
                "/tmp/projector-token".to_owned(),
            ),
            (
                "ZINDER_PROJECTOR_CONTROL__CHECKPOINT_STAGING_ROOT",
                "/tmp/projector-checkpoints".to_owned(),
            ),
        ] {
            let mut with_control = base_postgres_projector_env();
            with_control.push((key.to_owned(), value));
            let err = super::load_projector_config_with_env(
                None,
                super::ProjectorConfigOverrides::default(),
                with_control,
            )
            .err()
            .map_or_default(|error| error.to_string());
            assert!(
                err.contains(
                    "projector_control is not supported with storage.engine = \"postgres\""
                ),
                "{key}: {err}"
            );
        }
    }

    #[test]
    fn load_backup_config_rejects_postgres_storage_engine_from_config_file()
    -> Result<(), Box<dyn std::error::Error>> {
        let scratch = tempfile::tempdir()?;
        let config_path = scratch.path().join("wallet_projector.toml");
        std::fs::write(
            &config_path,
            "[network]\nname = \"zcash-regtest\"\n[storage]\nengine = \"postgres\"\n",
        )?;
        let err = super::load_backup_config(
            Some(config_path),
            super::ProjectorConfigOverrides::default(),
        )
        .err()
        .ok_or("expected load_backup_config to reject postgres engine")?
        .to_string();
        assert!(err.contains("zinder backup is unsupported"), "{err}");
        Ok(())
    }

    #[test]
    fn rocksdb_config_resolution_keeps_local_paths_and_leaves_postgres_none()
    -> Result<(), Box<dyn std::error::Error>> {
        let scratch = tempfile::tempdir()?;
        let data_dir = scratch.path().join("zinder-data");
        let loaded = super::load_projector_config_with_env(
            None,
            super::ProjectorConfigOverrides::default(),
            [
                (
                    "ZINDER_NETWORK__NAME".to_owned(),
                    "zcash-regtest".to_owned(),
                ),
                (
                    "ZINDER_STORAGE__DATA_DIR".to_owned(),
                    data_dir.display().to_string(),
                ),
            ],
        )?;
        assert_eq!(
            loaded.storage_engine,
            zinder_runtime::StorageEngine::Rocksdb
        );
        assert!(loaded.postgres.is_none());
        assert_eq!(loaded.canonical_path, data_dir.join("canonical"));
        assert_eq!(loaded.wallet_path, data_dir.join("wallet"));
        Ok(())
    }
}
