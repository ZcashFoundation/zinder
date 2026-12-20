//! Configuration loading for the `zinder-lightwalletd` runtime.

use std::{
    net::SocketAddr,
    num::{NonZeroU8, NonZeroU32, NonZeroU64},
    path::{Component, Path, PathBuf},
    time::Duration,
};

use thiserror::Error;
use zcash_address::unified::{Address, Encoding as _};
use zcash_protocol::consensus::NetworkType;
use zinder_core::Network;
use zinder_query::{
    DEFAULT_TREE_STATE_REPLAY_WAIT, DEFAULT_TREE_STATE_REPLAY_WAITERS_PER_SLOT,
    ForwardedReadConfig, ForwardedResponseKind, MAX_TREE_STATE_REPLAY_WAIT,
    MAX_TREE_STATE_REPLAY_WAITERS_PER_SLOT,
};
pub use zinder_runtime::CompatServing;
use zinder_runtime::{
    BearerToken, BearerTokenError, ClientAddressSource, CompatSection, ConfigError, ConfigLoader,
    CorsOrigins, DEFAULT_ALLOW_PUBLIC_BIND, DeploymentProfile, DeploymentSection,
    GrpcProxyProtocol, IngestControlSection, NetworkSection, OpsSection, PostgresStorageSection,
    PublicGrpcTls, RangeAdmissionPolicy, RedactedCidrs, ResolvedCanonicalSecondaryStorage,
    ResolvedIngestControlReader, ResolvedPostgresPoolSettings, ResolvedSegmentStoreSettings,
    ResponseCompression, SecuritySection, SegmentStoreSection, StorageEngine, StorageRoleSection,
    StorageSection, WalletPostgresSection, WalletSection, ZinderConfig, derive_canonical_path,
    derive_canonical_secondary_path, derive_wallet_path, derive_wallet_secondary_path,
    guard_optional_serving_bind, guard_public_grpc_bind, parse_socket_addr, require_field,
    resolve_allow_public_bind, resolve_canonical_secondary_storage,
    resolve_engine_ingest_control_reader, resolve_ops_listen_addr, resolve_postgres_reader_storage,
    resolve_postgres_reader_timing, resolve_postgres_wallet_reader_storage,
    resolve_segment_store_settings, resolve_wallet_projection_reader_rocksdb_budget,
    section_defaults::DEFAULT_DATA_DIR, validate_optional_data_dir, validate_optional_path,
};
use zinder_source::{NodeFallbackSections, NodeSection, NodeTarget};
use zinder_store::{
    CanonicalReorgPolicy, CanonicalStoreBuildPlanError, CanonicalStoreRequirements,
    RocksDbResourceBudget,
};

use crate::{
    DEFAULT_MAX_CONCURRENT_BLOCK_RANGE_STREAMS, DEFAULT_STALE_TIP_LIMIT, DEFAULT_TIP_WAIT,
    DEFAULT_TIP_WAIT_MAX_BLOCKS, DEFAULT_TIP_WAIT_MAX_WAITERS, LightwalletdAdmissionError,
    StaleTipLimit,
};

/// The routes besides `CompactTxStreamer` and gRPC health that the gRPC
/// listener answers.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct PublicRoutes {
    /// Whether the listener also answers `GET /status`, as the operational
    /// endpoint does (`lightwalletd.public_status`).
    pub status: bool,
    /// Whether the listener serves gRPC reflection (`lightwalletd.grpc_reflection`).
    pub reflection: bool,
}

/// Resolved lightwalletd compatibility runtime configuration.
#[derive(Clone, Debug)]
pub struct LightwalletdConfig {
    profile: Option<DeploymentProfile>,
    pub(super) grpc_drain_timeout: Duration,
    pub(super) grpc_close_timeout: Duration,
    /// Target Zcash network.
    pub network: Network,
    /// Compatibility serving mode.
    pub serving: CompatServing,
    /// Canonical storage engine backend.
    pub storage_engine: StorageEngine,
    /// Canonical secondary storage paths and reader tuning.
    pub storage: ResolvedCanonicalSecondaryStorage,
    /// PostgreSQL read pool settings when `storage_engine == StorageEngine::Postgres`.
    pub postgres_reader: Option<ResolvedPostgresPoolSettings>,
    /// PostgreSQL wallet projection read pool settings when
    /// `storage_engine == StorageEngine::Postgres` and `serving == CompatServing::Wallet`.
    pub postgres_wallet_reader: Option<ResolvedPostgresPoolSettings>,
    /// External settled-segment store settings when `storage_engine == StorageEngine::Postgres`.
    pub segment_store: Option<ResolvedSegmentStoreSettings>,
    postgres_section: PostgresStorageSection,
    wallet_postgres_section: WalletPostgresSection,
    segment_store_section: SegmentStoreSection,
    /// Wallet primary store path when serving full wallet reads.
    pub wallet_primary_path: Option<PathBuf>,
    /// Wallet secondary root directory when serving full wallet reads.
    pub wallet_secondary_root: Option<PathBuf>,
    /// Wallet `RocksDB` reader resource budget when serving full wallet reads.
    pub wallet_rocksdb_budget: Option<RocksDbResourceBudget>,
    /// `IngestControl` `gRPC` endpoint address.
    pub ingest_control_addr: String,
    /// Path to the `IngestControl` bearer token file, when configured via file.
    pub ingest_control_bearer_token_path: Option<PathBuf>,
    /// Loaded bearer token for authenticating `IngestControl` RPCs.
    pub ingest_control_bearer_token: Option<BearerToken>,
    /// Public lightwalletd `gRPC` / gRPC-Web listen address.
    pub listen_addr: SocketAddr,
    /// Validated TLS identity for the public gRPC listener.
    pub tls: Option<PublicGrpcTls>,
    /// Whether the listener accepts gRPC-Web framing.
    pub grpc_web: bool,
    /// Browser origins granted CORS access to gRPC-Web.
    pub cors_origins: CorsOrigins,
    /// Response encodings the gRPC listener may send. Disabled by default.
    pub response_compression: ResponseCompression,
    /// The routes besides the wallet service that the gRPC listener answers.
    pub public_routes: PublicRoutes,
    /// Operational HTTP endpoint address, or `None` when disabled.
    pub ops_listen_addr: Option<SocketAddr>,
    /// Optional trace export settings.
    pub observability: zinder_runtime::ObservabilityConfig,
    /// Whether non-loopback binds are permitted.
    pub allow_public_bind: bool,
    /// How the gRPC listener tells clients apart for its receive limit.
    pub client_address_source: ClientAddressSource,
    /// Trusted TCP proxy peers for a listener requiring PROXY protocol.
    pub proxy_protocol: GrpcProxyProtocol,
    /// Client quotas, trusted aggregators, and overload policy for block-range RPCs.
    pub range_admission: RangeAdmissionPolicy,
    /// Expected canonical replacement-depth policy.
    pub canonical_reorg_policy: CanonicalReorgPolicy,
    /// Maximum convergence attempts for aligning canonical and wallet secondaries.
    pub pair_convergence_attempts: NonZeroU8,
    /// Maximum concurrent `GetBlockRange` streams.
    pub max_concurrent_block_range_streams: NonZeroU32,
    /// Longest a tree-state rebuild waits for a rebuild slot.
    pub tree_state_replay_wait: Duration,
    /// Most tree-state rebuilds that wait for each rebuild slot.
    pub tree_state_replay_waiters_per_slot: NonZeroU32,
    /// Admission and cache settings for reads forwarded to the node.
    pub forwarded_reads: ForwardedReadConfig,
    /// How old the served tip may be before `GetLatestBlock` and
    /// `GetLightdInfo` fail with `UNAVAILABLE`.
    pub stale_tip_limit: StaleTipLimit,
    /// Longest a height-selected block read waits for a height just past the
    /// visible tip. Zero disables the wait.
    pub tip_wait: Duration,
    /// Furthest past the visible tip, in blocks, a read may name and still
    /// wait.
    pub tip_wait_max_blocks: NonZeroU32,
    /// Most reads that wait for the tip at once.
    pub tip_wait_max_waiters: NonZeroU32,
    /// Operator donation Unified Address advertised by `GetLightdInfo`.
    pub donation_address: Option<String>,
    /// Whether `Ping` answers, as `lightwalletd --ping-very-insecure` does.
    pub ping_very_insecure: bool,
    /// Primary node target used for broadcast and node-backed wallet reads.
    pub broadcaster: Option<NodeTarget>,
    /// Endpoints wallet-mode broadcast tries after `broadcaster`, in position
    /// order. Light-wallet serving refuses them.
    pub node_fallbacks: Vec<NodeTarget>,
}

/// Command-line overrides for the lightwalletd compat command.
#[derive(Debug, Default)]
pub struct LightwalletdConfigOverrides {
    /// Override for `network.name`.
    pub network: Option<String>,
    /// Override for `lightwalletd.serving`.
    pub serving: Option<CompatServing>,
    /// Override for `storage.path`.
    pub canonical_primary_path: Option<PathBuf>,
    /// Override for `storage.secondary_path`.
    pub canonical_secondary_root: Option<PathBuf>,
    /// Override for `wallet.path`.
    pub wallet_primary_path: Option<PathBuf>,
    /// Override for `wallet.secondary_path`.
    pub wallet_secondary_root: Option<PathBuf>,
    /// Override for `ingest_control.addr`.
    pub ingest_control_addr: Option<String>,
    /// Override for `ingest_control.bearer_token_path`.
    pub ingest_control_bearer_token_path: Option<PathBuf>,
    /// Override for `lightwalletd.listen_addr`.
    pub listen_addr: Option<SocketAddr>,
    /// Override for `ops.listen_addr`.
    pub ops_listen_addr: Option<SocketAddr>,
    /// Override for `node.json_rpc_addr`.
    pub node_json_rpc_addr: Option<String>,
    /// Override for `lightwalletd.reorg_window_blocks`.
    pub reorg_window_blocks: Option<u32>,
    /// Override for `lightwalletd.donation_address`.
    pub donation_address: Option<String>,
    /// Whether `--ping-very-insecure` was passed on the command line.
    pub ping_very_insecure: bool,
}

/// Error returned while resolving lightwalletd compat config or running its gRPC server.
#[derive(Debug, Error)]
pub enum LightwalletdConfigError {
    /// Layered configuration loading or validation failed.
    #[error(transparent)]
    Config(#[from] ConfigError),

    /// Canonical store error.
    #[error(transparent)]
    CanonicalStore(#[from] zinder_store::CanonicalStoreError),

    /// Canonical store build plan validation error.
    #[error(transparent)]
    CanonicalStoreBuildPlan(#[from] CanonicalStoreBuildPlanError),

    /// Wallet projection store error.
    #[error(transparent)]
    WalletStore(#[from] zinder_wallet_rocksdb::RocksDbWalletError),

    /// Canonical/wallet serving pair convergence or refresh error.
    #[error(transparent)]
    WalletServingPair(#[from] zinder_query::WalletServingPairError),

    /// `IngestControl` startup admission failed.
    #[error(transparent)]
    IngestControlAdmission(#[from] zinder_query::IngestControlAdmissionError),

    /// Native query execution error.
    #[error(transparent)]
    Query(#[from] zinder_query::QueryError),

    /// Compatibility adapter admission error.
    #[error(transparent)]
    CompatibilityAdmission(#[from] LightwalletdAdmissionError),

    /// Light-wallet canonical secondary lifecycle failure.
    #[error(transparent)]
    LightWalletServing(#[from] super::light_wallet_serving::LightWalletServingError),

    /// PostgreSQL canonical or mempool store failure.
    #[error(transparent)]
    PostgresStore(#[from] zinder_postgres::PostgresStoreError),

    /// Opening or following the converged `PostgreSQL` wallet pair failed.
    #[error(transparent)]
    PostgresWallet(#[from] zinder_query::PostgresWalletFollowError),

    /// External segment object store failure.
    #[error(transparent)]
    SegmentStore(#[from] zinder_segment_store::SegmentBlobError),

    /// Upstream node source initialization failed.
    #[error("node source initialization failed: {0}")]
    Source(Box<zinder_source::SourceError>),

    /// Tonic gRPC transport failed.
    #[error("gRPC transport failed: {0}")]
    Transport(#[from] tonic::transport::Error),

    /// Binding the gRPC / HTTP listener failed.
    #[error("could not open gRPC listener at {addr}: {source}")]
    Listen {
        /// Configured listen socket address.
        addr: SocketAddr,
        /// Underlying OS bind error.
        source: std::io::Error,
    },

    /// `IngestControl` bearer token could not be loaded or parsed.
    #[error("invalid ingest-control bearer token: {0}")]
    BearerToken(#[from] BearerTokenError),

    /// `gRPC` reflection descriptor service failed to build.
    #[error("gRPC reflection service build failed: {0}")]
    Reflection(#[from] tonic_reflection::server::Error),

    /// Operational HTTP endpoint setup or shutdown failed.
    #[error(transparent)]
    Operations(#[from] zinder_runtime::OpsServerError),

    /// Supervised runtime or background task stopped unexpectedly.
    #[error("compatibility runtime stopped: {0}")]
    Supervision(#[from] zinder_runtime::RuntimeSupervisionError),
}

impl LightwalletdConfig {
    /// Returns the canonical store requirements implied by the resolved profile and blob policy.
    #[must_use]
    pub fn canonical_requirements(&self) -> CanonicalStoreRequirements {
        let profile = self.profile.or_else(|| {
            (self.serving == CompatServing::LightWallet).then_some(DeploymentProfile::LightWallet)
        });
        let requirements = profile.map_or_else(
            CanonicalStoreRequirements::default,
            DeploymentProfile::canonical_requirement,
        );
        requirements.with_blob_retention(self.storage.expected_raw_blob_retention)
    }
}

/// Loads and validates lightwalletd compat configuration.
pub fn load_lightwalletd_config(
    config_path: Option<PathBuf>,
    overrides: LightwalletdConfigOverrides,
) -> Result<LightwalletdConfig, LightwalletdConfigError> {
    load_lightwalletd_config_with_env(config_path, overrides, std::env::vars())
}

/// Loads and validates lightwalletd compat configuration using explicit
/// `ZINDER_*` environment pairs.
pub fn load_lightwalletd_config_with_env<I>(
    config_path: Option<PathBuf>,
    overrides: LightwalletdConfigOverrides,
    environment: I,
) -> Result<LightwalletdConfig, LightwalletdConfigError>
where
    I: IntoIterator<Item = (String, String)>,
{
    resolve_lightwalletd_config_from_raw(load_raw_config(config_path, overrides, environment)?)
}

/// Loads and validates lightwalletd compatibility configuration from
/// already-merged file and environment sources without re-reading them.
pub fn load_lightwalletd_config_from_merged(
    merged: zinder_runtime::MergedConfig,
    overrides: LightwalletdConfigOverrides,
) -> Result<LightwalletdConfig, LightwalletdConfigError> {
    resolve_lightwalletd_config_from_raw(load_raw_config_from_loader(
        merged.into_loader(),
        overrides,
    )?)
}

fn load_raw_config<I>(
    config_path: Option<PathBuf>,
    overrides: LightwalletdConfigOverrides,
    environment: I,
) -> Result<ZinderConfig, ConfigError>
where
    I: IntoIterator<Item = (String, String)>,
{
    let loader = ConfigLoader::new()
        .with_file(config_path)
        .with_zinder_env_from_map(environment)?;
    load_raw_config_from_loader(loader, overrides)
}

fn load_raw_config_from_loader(
    loader: ConfigLoader,
    overrides: LightwalletdConfigOverrides,
) -> Result<ZinderConfig, ConfigError> {
    loader
        .with_ops_section(crate::runtime::SERVICE)?
        .with_security_section()?
        .with_override_if("network.name", overrides.network)?
        .with_override_if(
            "lightwalletd.serving",
            overrides.serving.map(|serving| serving.as_str().to_owned()),
        )?
        .with_override_path_if("storage.path", overrides.canonical_primary_path)?
        .with_override_path_if("storage.secondary_path", overrides.canonical_secondary_root)?
        .with_override_path_if("wallet.path", overrides.wallet_primary_path)?
        .with_override_path_if("wallet.secondary_path", overrides.wallet_secondary_root)?
        .with_override_if("ingest_control.addr", overrides.ingest_control_addr)?
        .with_override_path_if(
            "ingest_control.bearer_token_path",
            overrides.ingest_control_bearer_token_path,
        )?
        .with_override_if(
            "lightwalletd.listen_addr",
            overrides.listen_addr.map(|addr| addr.to_string()),
        )?
        .with_override_if(
            "ops.listen_addr",
            overrides.ops_listen_addr.map(|addr| addr.to_string()),
        )?
        .with_override_if("node.json_rpc_addr", overrides.node_json_rpc_addr)?
        .with_override_if(
            "lightwalletd.reorg_window_blocks",
            overrides.reorg_window_blocks,
        )?
        .with_override_if("lightwalletd.donation_address", overrides.donation_address)?
        .with_override_if(
            "lightwalletd.ping_very_insecure",
            overrides.ping_very_insecure.then_some(true),
        )?
        .load()
}

/// Renders the effective lightwalletd compat configuration in the accepted TOML shape.
pub fn lightwalletd_config_toml(
    config: &LightwalletdConfig,
) -> Result<String, LightwalletdConfigError> {
    let mut storage = StorageSection::from_canonical_secondary(&config.storage);
    if config.profile.is_some() {
        storage.raw_blob_policy = None;
    }
    if config.storage_engine == StorageEngine::Postgres {
        storage.data_dir = None;
        storage.path = None;
        storage.secondary_path = None;
        storage.canonical = StorageRoleSection::default();
        storage.engine = Some(StorageEngine::Postgres);
        storage.postgres = config.postgres_reader.as_ref().map_or_default(|resolved| {
            PostgresStorageSection::from_resolved_redacted(
                resolved,
                &config.postgres_section,
                false,
            )
        });
        storage.segment_store = config.segment_store.as_ref().map_or_default(|resolved| {
            SegmentStoreSection::from_resolved_redacted(resolved, &config.segment_store_section)
        });
    }
    let ingest_control = if config.storage_engine == StorageEngine::Postgres {
        IngestControlSection::default()
    } else {
        IngestControlSection::from_reader(&ResolvedIngestControlReader {
            addr: config.ingest_control_addr.clone(),
            bearer_token_path: config.ingest_control_bearer_token_path.clone(),
            bearer_token: config.ingest_control_bearer_token.clone(),
        })
    };
    let toml_config = ZinderConfig {
        deployment: DeploymentSection::from_resolved(config.profile),
        network: NetworkSection::from_network(config.network),
        ops: OpsSection::from_resolved(config.ops_listen_addr),
        observability: config.observability.clone(),
        security: SecuritySection::from_resolved(config.allow_public_bind),
        storage,
        wallet: if config.storage_engine == StorageEngine::Postgres {
            config
                .postgres_wallet_reader
                .as_ref()
                .map_or_default(|resolved| WalletSection {
                    postgres: WalletPostgresSection::from_resolved_redacted(
                        resolved,
                        &config.wallet_postgres_section,
                        false,
                    ),
                    ..WalletSection::default()
                })
        } else {
            config
                .wallet_primary_path
                .as_ref()
                .zip(config.wallet_secondary_root.as_ref())
                .zip(config.wallet_rocksdb_budget)
                .map_or_default(|((path, secondary_path), rocksdb)| {
                    WalletSection::from_resolved_reader(
                        path.clone(),
                        secondary_path.clone(),
                        rocksdb,
                    )
                })
        },
        ingest_control,
        lightwalletd: build_compat_section(config),
        node: config
            .broadcaster
            .as_ref()
            .map_or_default(NodeSection::from_resolved),
        node_fallbacks: NodeFallbackSections::from_resolved(&config.node_fallbacks),
        ..ZinderConfig::default()
    };
    let rendered =
        toml::to_string(&toml_config).map_err(|source| ConfigError::Render { source })?;
    Ok(rendered)
}

fn build_compat_section(config: &LightwalletdConfig) -> CompatSection {
    CompatSection {
        listen_addr: Some(config.listen_addr.to_string()),
        tls: config.tls.as_ref().map(PublicGrpcTls::identity_section),
        grpc_web: Some(config.grpc_web),
        cors_origins: config.cors_origins.clone(),
        response_compression: config.response_compression,
        public_status: Some(config.public_routes.status),
        grpc_reflection: Some(config.public_routes.reflection),
        grpc_drain_timeout_ms: NonZeroU64::new(zinder_runtime::duration_as_millis_u64(
            config.grpc_drain_timeout,
        )),
        grpc_close_timeout_ms: NonZeroU64::new(zinder_runtime::duration_as_millis_u64(
            config.grpc_close_timeout,
        )),
        reorg_window_blocks: Some(config.canonical_reorg_policy.reorg_window_blocks()),
        pair_convergence_attempts: Some(config.pair_convergence_attempts.get()),
        max_concurrent_block_range_streams: Some(config.max_concurrent_block_range_streams.get()),
        tree_state_replay_wait_ms: Some(
            u64::try_from(config.tree_state_replay_wait.as_millis()).unwrap_or(u64::MAX),
        ),
        tree_state_replay_waiters_per_slot: Some(config.tree_state_replay_waiters_per_slot.get()),
        forwarded_read_max_concurrent: Some(config.forwarded_reads.max_concurrent().get()),
        forwarded_read_wait_ms: Some(
            u64::try_from(config.forwarded_reads.wait().as_millis()).unwrap_or(u64::MAX),
        ),
        forwarded_read_waiters_per_slot: Some(config.forwarded_reads.waiters_per_slot().get()),
        forwarded_transaction_cache_bytes: Some(config.forwarded_reads.transaction_cache_bytes()),
        forwarded_utxo_response_max_concurrent: Some(
            config
                .forwarded_reads
                .response_max_concurrent(ForwardedResponseKind::UtxoResponse)
                .get(),
        ),
        forwarded_utxo_response_max_waiters: Some(
            config
                .forwarded_reads
                .response_max_waiters(ForwardedResponseKind::UtxoResponse),
        ),
        forwarded_history_stream_max_concurrent: Some(
            config
                .forwarded_reads
                .response_max_concurrent(ForwardedResponseKind::HistoryStream)
                .get(),
        ),
        forwarded_history_stream_max_waiters: Some(
            config
                .forwarded_reads
                .response_max_waiters(ForwardedResponseKind::HistoryStream),
        ),
        stale_tip_limit_ms: Some(config.stale_tip_limit.limit().map_or(0, |limit| {
            u64::try_from(limit.as_millis()).unwrap_or(u64::MAX)
        })),
        tip_wait_ms: Some(u64::try_from(config.tip_wait.as_millis()).unwrap_or(u64::MAX)),
        tip_wait_max_blocks: Some(config.tip_wait_max_blocks.get()),
        tip_wait_max_waiters: Some(config.tip_wait_max_waiters.get()),
        donation_address: config.donation_address.clone(),
        ping_very_insecure: Some(config.ping_very_insecure),
        serving: config.profile.is_none().then_some(config.serving),
        trust_proxy_client_address: Some(config.client_address_source.trust_proxy_client_address()),
        proxy_protocol_trusted_cidrs: RedactedCidrs::from_resolved(
            config.proxy_protocol.is_enabled(),
        ),
        range_admission: config.range_admission.section().clone(),
    }
}

fn derive_storage_paths(
    serving: CompatServing,
    storage: &mut StorageSection,
    wallet: Option<&mut WalletSection>,
) -> Result<(), ConfigError> {
    storage.data_dir = validate_optional_data_dir(storage.data_dir.take())?;
    let mut wallet = wallet;
    if let Some(wallet_section) = wallet.as_deref_mut() {
        wallet_section.path = validate_optional_path(wallet_section.path.take(), "wallet.path")?;
        wallet_section.secondary_path = validate_optional_path(
            wallet_section.secondary_path.take(),
            "wallet.secondary_path",
        )?;
    }
    let all_wallet_unset = wallet
        .as_deref()
        .is_none_or(|section| section.path.is_none() && section.secondary_path.is_none());
    let all_paths_unset = storage.path.is_none()
        && storage.secondary_path.is_none()
        && (serving != CompatServing::Wallet || all_wallet_unset);
    let effective_data_dir = storage
        .data_dir
        .as_deref()
        .or_else(|| all_paths_unset.then_some(Path::new(DEFAULT_DATA_DIR)));
    if let Some(dir) = effective_data_dir {
        storage
            .path
            .get_or_insert_with(|| derive_canonical_path(dir));
        storage
            .secondary_path
            .get_or_insert_with(|| derive_canonical_secondary_path(dir, "lightwalletd"));
        if serving == CompatServing::Wallet
            && let Some(wallet_section) = wallet
        {
            wallet_section
                .path
                .get_or_insert_with(|| derive_wallet_path(dir));
            wallet_section
                .secondary_path
                .get_or_insert_with(|| derive_wallet_secondary_path(dir, "lightwalletd"));
        }
    }
    Ok(())
}

/// Validates and resolves an already-deserialized unified [`ZinderConfig`] for
/// `zinder-lightwalletd`.
#[allow(
    clippy::too_many_lines,
    reason = "lightwalletd config resolution keeps storage, wallet, and serving admission in one function"
)]
pub fn resolve_lightwalletd_config_from_raw(
    mut config: ZinderConfig,
) -> Result<LightwalletdConfig, LightwalletdConfigError> {
    let serving = resolve_serving(&mut config)?;
    let storage_engine = config.storage.engine.unwrap_or_default();
    let wallet_present = !config.wallet.is_empty();
    if serving != CompatServing::Wallet && wallet_present {
        return Err(ConfigError::invalid(format!(
            "lightwalletd.serving = \"{}\" does not accept wallet.path, wallet.secondary_path, or wallet.rocksdb settings; remove the wallet section or select lightwalletd.serving = \"wallet\"", serving.as_str()
        ))
        .into());
    }
    let mut wallet = config.wallet;
    let network = config.network.resolve()?;
    let ResolvedCompatStorageBackend {
        storage,
        postgres_reader,
        postgres_wallet_reader,
        segment_store,
        postgres_section,
        wallet_postgres_section,
        segment_store_section,
    } = resolve_compat_storage_backend(
        storage_engine,
        serving,
        &mut config.storage,
        (serving == CompatServing::Wallet).then_some(&mut wallet),
    )?;
    let (wallet_primary_path, wallet_secondary_root, wallet_rocksdb_budget) =
        resolve_wallet_storage(storage_engine, serving, wallet, &storage)?;
    let (tree_state_replay_wait, tree_state_replay_waiters_per_slot) =
        resolve_tree_state_replay(&config.lightwalletd)?;
    let forwarded_reads = resolve_forwarded_reads(&config.lightwalletd)?;
    let (tip_wait, tip_wait_max_blocks, tip_wait_max_waiters) =
        resolve_tip_wait(&config.lightwalletd, storage.secondary_catchup_interval)?;
    let ResolvedIngestControlReader {
        addr: ingest_control_addr,
        bearer_token_path: ingest_control_bearer_token_path,
        bearer_token: ingest_control_bearer_token,
    } = resolve_engine_ingest_control_reader(storage_engine, config.ingest_control)?;
    let canonical_reorg_policy = resolve_reorg_policy(&config.lightwalletd)?;
    let listen_addr_string = config
        .lightwalletd
        .listen_addr
        .unwrap_or_else(|| "127.0.0.1:9067".to_owned());
    let listen_addr = parse_socket_addr("lightwalletd.listen_addr", &listen_addr_string)?;
    let ops_listen_addr = resolve_ops_listen_addr(config.ops)?;
    let allow_public_bind = resolve_allow_public_bind(SecuritySection {
        allow_public_bind: Some(
            config
                .security
                .allow_public_bind
                .unwrap_or(DEFAULT_ALLOW_PUBLIC_BIND),
        ),
    })?;
    let pair_convergence_attempts =
        require_pair_convergence_attempts(config.lightwalletd.pair_convergence_attempts)?;
    let max_concurrent_block_range_streams = require_max_concurrent_block_range_streams(
        config.lightwalletd.max_concurrent_block_range_streams,
    )?;
    let stale_tip_limit = resolve_stale_tip_limit(config.lightwalletd.stale_tip_limit_ms)?;
    guard_optional_serving_bind("ops.listen_addr", ops_listen_addr, allow_public_bind)?;
    let node = (!config.node.is_empty()).then_some(config.node);
    let full_blocks = storage.full_blocks;
    let (broadcaster, node_fallbacks) =
        resolve_node_list(serving, network, node, config.node_fallbacks)?;

    if let Some(profile) = config.deployment.preset
        && matches!(
            profile,
            DeploymentProfile::Wallet | DeploymentProfile::Explorer
        )
        && full_blocks != Some(true)
        && broadcaster.is_none()
    {
        return Err(ConfigError::invalid(format!(
            "the {} profile requires [node] for verified mined transaction bytes",
            profile.as_str(),
        ))
        .into());
    }

    let grpc_web = config
        .lightwalletd
        .grpc_web
        .unwrap_or(zinder_runtime::section_defaults::DEFAULT_GRPC_WEB);
    let cors_origins = config.lightwalletd.cors_origins;
    let client_address_source = ClientAddressSource::from_trust_proxy_client_address(
        config
            .lightwalletd
            .trust_proxy_client_address
            .unwrap_or(false),
    );
    let tls = config
        .lightwalletd
        .tls
        .map(|section| {
            PublicGrpcTls::resolve("lightwalletd", section.into(), client_address_source)
        })
        .transpose()?;
    guard_public_grpc_bind(
        "lightwalletd.listen_addr",
        listen_addr,
        allow_public_bind,
        tls.as_ref(),
    )?;
    let proxy_protocol = GrpcProxyProtocol::resolve(
        config.lightwalletd.proxy_protocol_trusted_cidrs.as_deref(),
        client_address_source,
    )?;
    let range_admission = config.lightwalletd.range_admission.resolve(
        "lightwalletd",
        client_address_source,
        tls.as_ref(),
    )?;

    Ok(LightwalletdConfig {
        profile: config.deployment.preset,
        network,
        serving,
        storage_engine,
        storage,
        postgres_reader,
        postgres_wallet_reader,
        segment_store,
        postgres_section,
        wallet_postgres_section,
        segment_store_section,
        wallet_primary_path,
        wallet_secondary_root,
        wallet_rocksdb_budget,
        ingest_control_addr,
        ingest_control_bearer_token_path,
        ingest_control_bearer_token,
        listen_addr,
        tls,
        grpc_web,
        cors_origins,
        response_compression: config.lightwalletd.response_compression,
        public_routes: PublicRoutes {
            status: config.lightwalletd.public_status.unwrap_or(false),
            reflection: config
                .lightwalletd
                .grpc_reflection
                .unwrap_or(zinder_runtime::section_defaults::DEFAULT_GRPC_REFLECTION),
        },
        grpc_drain_timeout: config
            .lightwalletd
            .grpc_drain_timeout_ms
            .map_or(zinder_runtime::GRPC_SERVER_DRAIN_TIMEOUT, |timeout| {
                Duration::from_millis(timeout.get())
            }),
        grpc_close_timeout: config
            .lightwalletd
            .grpc_close_timeout_ms
            .map_or(zinder_runtime::GRPC_SERVER_CLOSE_TIMEOUT, |timeout| {
                Duration::from_millis(timeout.get())
            }),
        ops_listen_addr,
        observability: config.observability,
        allow_public_bind,
        client_address_source,
        proxy_protocol,
        range_admission,
        canonical_reorg_policy,
        pair_convergence_attempts,
        max_concurrent_block_range_streams,
        tree_state_replay_wait,
        tree_state_replay_waiters_per_slot,
        forwarded_reads,
        stale_tip_limit,
        tip_wait,
        tip_wait_max_blocks,
        tip_wait_max_waiters,
        donation_address: resolve_donation_address(config.lightwalletd.donation_address, network)?,
        ping_very_insecure: config.lightwalletd.ping_very_insecure.unwrap_or(false),
        broadcaster,
        node_fallbacks,
    })
}

fn resolve_donation_address(
    address: Option<String>,
    network: Network,
) -> Result<Option<String>, ConfigError> {
    let Some(address) = address
        .filter(|address| !address.is_empty() && address != zinder_runtime::DISABLED_SENTINEL)
    else {
        return Ok(None);
    };
    if address.len() > 255 {
        return Err(ConfigError::invalid(
            "lightwalletd.donation_address must be at most 255 characters",
        ));
    }
    let (address_network, _, _) = Address::decode(&address).map_err(|_| {
        ConfigError::invalid("lightwalletd.donation_address must be a Zcash Unified Address")
    })?;
    if !matches!(
        (address_network, network),
        (NetworkType::Main, Network::ZcashMainnet)
            | (NetworkType::Test, Network::ZcashTestnet)
            | (NetworkType::Regtest, Network::ZcashRegtest)
    ) {
        return Err(ConfigError::invalid(
            "lightwalletd.donation_address must match the configured network",
        ));
    }
    Ok(Some(address))
}

fn resolve_reorg_policy(
    compat: &CompatSection,
) -> Result<CanonicalReorgPolicy, LightwalletdConfigError> {
    Ok(CanonicalReorgPolicy::new(
        compat
            .reorg_window_blocks
            .unwrap_or(zinder_store::DEFAULT_REORG_WINDOW_BLOCKS),
    )?)
}

fn resolve_serving(config: &mut ZinderConfig) -> Result<CompatServing, ConfigError> {
    let Some(profile) = config.deployment.preset else {
        return Ok(config.lightwalletd.serving.unwrap_or_default());
    };
    let serving = if profile == DeploymentProfile::LightWallet {
        CompatServing::LightWallet
    } else {
        CompatServing::Wallet
    };
    if config
        .lightwalletd
        .serving
        .is_some_and(|configured| configured != serving)
    {
        return Err(ConfigError::invalid(format!(
            "deployment.preset = \"{}\" requires lightwalletd.serving = \"{}\". To select this preset, remove conflicting overrides",
            profile.as_str(),
            serving.as_str(),
        )));
    }
    config.storage.raw_blob_policy =
        Some(profile.resolve_raw_blob_retention(
            config.storage.full_blocks,
            config.storage.raw_blob_policy,
        )?);
    Ok(serving)
}

/// The wallet primary path, secondary root, and `RocksDB` budget that wallet
/// serving opens. Light-wallet serving opens none.
type WalletStorage = (
    Option<PathBuf>,
    Option<PathBuf>,
    Option<RocksDbResourceBudget>,
);

fn resolve_wallet_storage(
    storage_engine: StorageEngine,
    serving: CompatServing,
    wallet: WalletSection,
    storage: &ResolvedCanonicalSecondaryStorage,
) -> Result<WalletStorage, LightwalletdConfigError> {
    if storage_engine == StorageEngine::Postgres || serving != CompatServing::Wallet {
        return Ok((None, None, None));
    }
    let wallet_primary_path = require_field(wallet.path, "wallet.path")?;
    let wallet_secondary_root = require_field(wallet.secondary_path, "wallet.secondary_path")?;
    let wallet_rocksdb_budget = resolve_wallet_projection_reader_rocksdb_budget(wallet.rocksdb)?;
    require_distinct_storage_paths(
        &storage.path,
        &storage.secondary_path,
        &wallet_primary_path,
        &wallet_secondary_root,
    )?;
    Ok((
        Some(wallet_primary_path),
        Some(wallet_secondary_root),
        Some(wallet_rocksdb_budget),
    ))
}

/// Resolves the broadcast / forwarding node and its fallbacks.
///
/// Any node setting asks for broadcast, so a section without
/// `node.json_rpc_addr` is an error rather than a compatibility process
/// without `SendTransaction`.
fn resolve_node_list(
    serving: CompatServing,
    network: Network,
    node: Option<NodeSection>,
    node_fallbacks: NodeFallbackSections,
) -> Result<(Option<NodeTarget>, Vec<NodeTarget>), ConfigError> {
    if serving == CompatServing::LightWallet && (node.is_none() || !node_fallbacks.is_empty()) {
        return Err(ConfigError::invalid(
            "light-wallet serving requires one [node] and does not accept node_fallbacks",
        ));
    }
    let broadcaster = node
        .map(|section| NodeTarget::resolve(network, section))
        .transpose()?;
    let node_fallbacks = NodeTarget::resolve_fallbacks(network, node_fallbacks)?;
    NodeTarget::require_primary_for_fallbacks(broadcaster.as_ref(), &node_fallbacks)?;
    Ok((broadcaster, node_fallbacks))
}

const DEFAULT_PAIR_CONVERGENCE_ATTEMPTS: u8 = 12;
const MAX_PAIR_CONVERGENCE_ATTEMPTS: u8 = 64;

fn require_pair_convergence_attempts(
    configured_attempts: Option<u8>,
) -> Result<NonZeroU8, ConfigError> {
    let configured_attempts = configured_attempts.unwrap_or(DEFAULT_PAIR_CONVERGENCE_ATTEMPTS);
    let Some(non_zero_attempts) = NonZeroU8::new(configured_attempts) else {
        return Err(ConfigError::invalid(
            "lightwalletd.pair_convergence_attempts must be greater than zero",
        ));
    };
    if non_zero_attempts.get() > MAX_PAIR_CONVERGENCE_ATTEMPTS {
        return Err(ConfigError::invalid(format!(
            "lightwalletd.pair_convergence_attempts must not exceed {MAX_PAIR_CONVERGENCE_ATTEMPTS}",
        )));
    }
    Ok(non_zero_attempts)
}

/// Largest accepted `lightwalletd.max_concurrent_block_range_streams`.
const MAX_CONCURRENT_BLOCK_RANGE_STREAMS: u32 = 65_536;

fn require_max_concurrent_block_range_streams(
    configured_streams: Option<u32>,
) -> Result<NonZeroU32, ConfigError> {
    let Some(configured_streams) = configured_streams else {
        return Ok(DEFAULT_MAX_CONCURRENT_BLOCK_RANGE_STREAMS);
    };
    NonZeroU32::new(configured_streams)
        .filter(|streams| streams.get() <= MAX_CONCURRENT_BLOCK_RANGE_STREAMS)
        .ok_or_else(|| {
            ConfigError::invalid(format!(
                "lightwalletd.max_concurrent_block_range_streams must be between 1 and \
                 {MAX_CONCURRENT_BLOCK_RANGE_STREAMS}",
            ))
        })
}

/// Resolves the tree-state rebuild wait and waiters per slot.
fn resolve_tree_state_replay(
    lightwalletd: &CompatSection,
) -> Result<(Duration, NonZeroU32), ConfigError> {
    Ok((
        resolve_tree_state_replay_wait(lightwalletd.tree_state_replay_wait_ms)?,
        resolve_tree_state_replay_waiters_per_slot(
            lightwalletd.tree_state_replay_waiters_per_slot,
        )?,
    ))
}

/// Resolves the tree-state rebuild wait.
fn resolve_tree_state_replay_wait(configured_ms: Option<u64>) -> Result<Duration, ConfigError> {
    match configured_ms {
        None => Ok(DEFAULT_TREE_STATE_REPLAY_WAIT),
        Some(configured_ms) => {
            let wait = Duration::from_millis(configured_ms);
            if wait > MAX_TREE_STATE_REPLAY_WAIT {
                return Err(ConfigError::invalid(format!(
                    "lightwalletd.tree_state_replay_wait_ms must not exceed {}",
                    MAX_TREE_STATE_REPLAY_WAIT.as_millis()
                )));
            }
            Ok(wait)
        }
    }
}

/// Resolves the tree-state rebuild waiters per slot.
fn resolve_tree_state_replay_waiters_per_slot(
    configured: Option<u32>,
) -> Result<NonZeroU32, ConfigError> {
    configured.map_or(
        Ok(DEFAULT_TREE_STATE_REPLAY_WAITERS_PER_SLOT),
        |configured| {
            NonZeroU32::new(configured)
                .filter(|waiters| *waiters <= MAX_TREE_STATE_REPLAY_WAITERS_PER_SLOT)
                .ok_or_else(|| {
                    ConfigError::invalid(format!(
                        "lightwalletd.tree_state_replay_waiters_per_slot must be in 1..={MAX_TREE_STATE_REPLAY_WAITERS_PER_SLOT}"
                    ))
                })
        },
    )
}

/// Resolves the forwarded-read admission and cache settings.
fn resolve_forwarded_reads(
    lightwalletd: &CompatSection,
) -> Result<ForwardedReadConfig, ConfigError> {
    ForwardedReadConfig::resolve(
        lightwalletd.forwarded_read_max_concurrent,
        Some(lightwalletd.forwarded_read_wait_ms.unwrap_or(8_000)),
        lightwalletd.forwarded_read_waiters_per_slot,
        lightwalletd.forwarded_transaction_cache_bytes,
    )
    .and_then(|config| {
        config.resolve_response_limit(
            ForwardedResponseKind::UtxoResponse,
            lightwalletd.forwarded_utxo_response_max_concurrent,
            lightwalletd.forwarded_utxo_response_max_waiters,
        )
    })
    .and_then(|config| {
        config.resolve_response_limit(
            ForwardedResponseKind::HistoryStream,
            lightwalletd.forwarded_history_stream_max_concurrent,
            lightwalletd.forwarded_history_stream_max_waiters,
        )
    })
    .map_err(|error| ConfigError::invalid(format!("lightwalletd.{error}")))
}

/// Shortest accepted nonzero `lightwalletd.stale_tip_limit_ms`, which keeps a
/// limit written in seconds from refusing every tip call.
const MIN_STALE_TIP_LIMIT: Duration = Duration::from_mins(5);

/// Resolves the stale-tip limit: 0 disables it, and an unset limit takes
/// the default on every network.
fn resolve_stale_tip_limit(configured_ms: Option<u64>) -> Result<StaleTipLimit, ConfigError> {
    match configured_ms {
        None => Ok(StaleTipLimit::after(DEFAULT_STALE_TIP_LIMIT)),
        Some(0) => Ok(StaleTipLimit::DISABLED),
        Some(configured_ms) => {
            let limit = Duration::from_millis(configured_ms);
            if limit < MIN_STALE_TIP_LIMIT {
                return Err(ConfigError::invalid(format!(
                    "lightwalletd.stale_tip_limit_ms must be 0 or at least {}",
                    MIN_STALE_TIP_LIMIT.as_millis()
                )));
            }
            Ok(StaleTipLimit::after(limit))
        }
    }
}

/// Resolves the tip wait, its block distance, and its waiter cap.
///
/// Every serving mode shares them. A nonzero wait must span two catch-up
/// intervals, because a shorter one cannot reliably see the next publication.
fn resolve_tip_wait(
    lightwalletd: &CompatSection,
    catchup_interval: Duration,
) -> Result<(Duration, NonZeroU32, NonZeroU32), ConfigError> {
    let tip_wait = lightwalletd
        .tip_wait_ms
        .map_or(DEFAULT_TIP_WAIT, Duration::from_millis);
    if !tip_wait.is_zero() && tip_wait < catchup_interval.saturating_mul(2) {
        return Err(ConfigError::invalid(format!(
            "lightwalletd.tip_wait_ms must be 0 or at least twice storage.secondary_catchup_interval_ms ({}), because a shorter wait cannot reliably see the next publication",
            catchup_interval.saturating_mul(2).as_millis()
        )));
    }
    let max_blocks = match lightwalletd.tip_wait_max_blocks {
        None => DEFAULT_TIP_WAIT_MAX_BLOCKS,
        Some(configured) => NonZeroU32::new(configured).ok_or_else(|| {
            ConfigError::invalid("lightwalletd.tip_wait_max_blocks must be at least 1")
        })?,
    };
    let max_waiters = match lightwalletd.tip_wait_max_waiters {
        None => DEFAULT_TIP_WAIT_MAX_WAITERS,
        Some(configured) => NonZeroU32::new(configured).ok_or_else(|| {
            ConfigError::invalid("lightwalletd.tip_wait_max_waiters must be at least 1")
        })?,
    };
    Ok((tip_wait, max_blocks, max_waiters))
}

fn require_distinct_storage_paths(
    canonical_primary: &Path,
    canonical_secondary_root: &Path,
    wallet_primary: &Path,
    wallet_secondary_root: &Path,
) -> Result<(), ConfigError> {
    let paths = [
        canonical_primary,
        canonical_secondary_root,
        wallet_primary,
        wallet_secondary_root,
    ];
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
                "storage.path, storage.secondary_path, wallet.path, and wallet.secondary_path must be disjoint roots",
            ));
        }
    }
    Ok(())
}

/// Resolves a configured storage path to the same lexical absolute identity
/// the process will use, without requiring a secondary directory to exist.
///
/// The reader lifecycle must reject `./`, `..`, and nested aliases before
/// `RocksDB` creates secondary metadata. Filesystem canonicalization alone is
/// insufficient because the next inactive generation is intentionally absent
/// on first startup.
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

struct ResolvedCompatStorageBackend {
    storage: ResolvedCanonicalSecondaryStorage,
    postgres_reader: Option<ResolvedPostgresPoolSettings>,
    postgres_wallet_reader: Option<ResolvedPostgresPoolSettings>,
    segment_store: Option<ResolvedSegmentStoreSettings>,
    postgres_section: PostgresStorageSection,
    wallet_postgres_section: WalletPostgresSection,
    segment_store_section: SegmentStoreSection,
}

fn resolve_compat_storage_backend(
    storage_engine: StorageEngine,
    serving: CompatServing,
    storage_section: &mut StorageSection,
    wallet_section: Option<&mut WalletSection>,
) -> Result<ResolvedCompatStorageBackend, ConfigError> {
    if storage_engine == StorageEngine::Rocksdb {
        let taken = std::mem::take(storage_section);
        let mut owned = taken;
        derive_storage_paths(serving, &mut owned, wallet_section)?;
        let storage = resolve_canonical_secondary_storage(owned)?;
        return Ok(ResolvedCompatStorageBackend {
            storage,
            postgres_reader: None,
            postgres_wallet_reader: None,
            segment_store: None,
            postgres_section: PostgresStorageSection::default(),
            wallet_postgres_section: WalletPostgresSection::default(),
            segment_store_section: SegmentStoreSection::default(),
        });
    }
    let postgres_section = std::mem::take(&mut storage_section.postgres);
    let segment_store_section = std::mem::take(&mut storage_section.segment_store);
    let (postgres_wallet_reader, wallet_postgres_section) = if serving == CompatServing::Wallet {
        let wallet_sec = wallet_section.ok_or_else(|| {
            ConfigError::invalid("wallet serving requires [wallet.postgres] configuration")
        })?;
        if wallet_sec.path.is_some()
            || wallet_sec.secondary_path.is_some()
            || !wallet_sec.rocksdb.is_empty()
        {
            return Err(ConfigError::invalid(
                "storage.engine = \"postgres\" reads the wallet from [wallet.postgres]; remove wallet.path, wallet.secondary_path, and [wallet.rocksdb]",
            ));
        }
        let wallet_pg = std::mem::take(&mut wallet_sec.postgres);
        let resolved_wallet =
            resolve_postgres_wallet_reader_storage(&postgres_section, &wallet_pg)?;
        (Some(resolved_wallet), wallet_pg)
    } else {
        (None, WalletPostgresSection::default())
    };
    let postgres_reader = resolve_postgres_reader_storage(&postgres_section)?;
    let segment_store = resolve_segment_store_settings(&segment_store_section, false)?;
    let storage = resolve_postgres_reader_timing(storage_section)?;
    Ok(ResolvedCompatStorageBackend {
        storage,
        postgres_reader: Some(postgres_reader),
        postgres_wallet_reader,
        segment_store: Some(segment_store),
        postgres_section,
        wallet_postgres_section,
        segment_store_section,
    })
}

#[cfg(test)]
mod tests {
    #![allow(
        missing_docs,
        reason = "Unit test names describe the behavior under test."
    )]

    use super::*;

    #[test]
    fn grpc_shutdown_timeouts_load_and_render() -> Result<(), Box<dyn std::error::Error>> {
        let env = [
            ("ZINDER_DEPLOYMENT__PRESET", "light-wallet"),
            ("ZINDER_NETWORK__NAME", "zcash-regtest"),
            ("ZINDER_NODE__JSON_RPC_ADDR", "http://127.0.0.1:18232"),
            ("ZINDER_INGEST_CONTROL__ADDR", "http://127.0.0.1:9081"),
            ("ZINDER_LIGHTWALLETD__GRPC_DRAIN_TIMEOUT_MS", "6000"),
            ("ZINDER_LIGHTWALLETD__GRPC_CLOSE_TIMEOUT_MS", "1000"),
        ]
        .map(|(key, setting)| (key.to_owned(), setting.to_owned()));
        let config =
            load_lightwalletd_config_with_env(None, LightwalletdConfigOverrides::default(), env)?;
        assert_eq!(config.grpc_drain_timeout, Duration::from_secs(6));
        assert_eq!(config.grpc_close_timeout, Duration::from_secs(1));
        let rendered = lightwalletd_config_toml(&config)?;
        let rendered: ZinderConfig = toml::from_str(&rendered)?;
        assert_eq!(
            rendered.lightwalletd.grpc_drain_timeout_ms,
            NonZeroU64::new(6000)
        );
        assert_eq!(
            rendered.lightwalletd.grpc_close_timeout_ms,
            NonZeroU64::new(1000)
        );
        Ok(())
    }

    #[test]
    fn postgres_storage_resolves_light_wallet_and_redacts_secrets()
    -> Result<(), Box<dyn std::error::Error>> {
        let env = [
            (
                "ZINDER_DEPLOYMENT__PRESET".to_owned(),
                "light-wallet".to_owned(),
            ),
            (
                "ZINDER_NETWORK__NAME".to_owned(),
                "zcash-testnet".to_owned(),
            ),
            (
                "ZINDER_NODE__JSON_RPC_ADDR".to_owned(),
                "http://127.0.0.1:18232".to_owned(),
            ),
            ("ZINDER_STORAGE__ENGINE".to_owned(), "postgres".to_owned()),
            (
                "ZINDER_STORAGE__POSTGRES__READ_URL".to_owned(),
                "postgres://reader:readsecret@127.0.0.1:5432/zinder".to_owned(),
            ),
            (
                "ZINDER_STORAGE__POSTGRES__SSL_MODE".to_owned(),
                "disable".to_owned(),
            ),
            (
                "ZINDER_STORAGE__SEGMENT_STORE__BACKEND".to_owned(),
                "s3".to_owned(),
            ),
            (
                "ZINDER_STORAGE__SEGMENT_STORE__ENDPOINT".to_owned(),
                "https://r2-acct.example.invalid".to_owned(),
            ),
            (
                "ZINDER_STORAGE__SEGMENT_STORE__BUCKET".to_owned(),
                "zinder-segments".to_owned(),
            ),
            (
                "ZINDER_STORAGE__SEGMENT_STORE__ACCESS_KEY_ID".to_owned(),
                "key-secret-id".to_owned(),
            ),
            (
                "ZINDER_STORAGE__SEGMENT_STORE__SECRET_ACCESS_KEY".to_owned(),
                "key-secret-val".to_owned(),
            ),
        ];
        let loaded =
            load_lightwalletd_config_with_env(None, LightwalletdConfigOverrides::default(), env)?;
        assert_eq!(loaded.storage_engine, StorageEngine::Postgres);
        assert_eq!(loaded.serving, CompatServing::LightWallet);
        assert_eq!(
            loaded.storage.secondary_catchup_interval,
            Duration::from_millis(250)
        );
        assert!(loaded.postgres_reader.is_some());
        assert!(loaded.segment_store.is_some());
        assert_eq!(loaded.ingest_control_addr, "");

        let rendered = lightwalletd_config_toml(&loaded)?;
        assert!(!rendered.contains("readsecret"), "{rendered}");
        assert!(!rendered.contains("key-secret-id"), "{rendered}");
        assert!(!rendered.contains("key-secret-val"), "{rendered}");
        assert!(rendered.contains("engine = \"postgres\""), "{rendered}");
        Ok(())
    }

    #[test]
    fn postgres_storage_resolves_wallet_serving_and_redacts_secrets()
    -> Result<(), Box<dyn std::error::Error>> {
        let env = [
            ("ZINDER_DEPLOYMENT__PRESET", "wallet"),
            ("ZINDER_NETWORK__NAME", "zcash-testnet"),
            ("ZINDER_STORAGE__ENGINE", "postgres"),
            ("ZINDER_STORAGE__FULL_BLOCKS", "true"),
            (
                "ZINDER_STORAGE__POSTGRES__READ_URL",
                "postgres://canon_ro:canonsecret@127.0.0.1:5432/zinder",
            ),
            (
                "ZINDER_WALLET__POSTGRES__READ_URL",
                "postgres://wallet_ro:walletsecret@127.0.0.1:5432/zinder",
            ),
            ("ZINDER_WALLET__POSTGRES__SCHEMA", "wallet_custom"),
            ("ZINDER_STORAGE__SEGMENT_STORE__BACKEND", "http"),
            (
                "ZINDER_STORAGE__SEGMENT_STORE__PUBLIC_BASE_URL",
                "https://pub-r2.example.invalid",
            ),
        ]
        .map(|(key, setting)| (key.to_owned(), setting.to_owned()));
        let loaded =
            load_lightwalletd_config_with_env(None, LightwalletdConfigOverrides::default(), env)?;
        assert_eq!(loaded.storage_engine, StorageEngine::Postgres);
        assert_eq!(loaded.serving, CompatServing::Wallet);
        assert!(loaded.postgres_reader.is_some());
        let wallet_reader = loaded
            .postgres_wallet_reader
            .as_ref()
            .ok_or("expected resolved postgres_wallet_reader")?;
        assert_eq!(wallet_reader.schema_name, "wallet_custom");
        assert!(loaded.wallet_primary_path.is_none());
        assert!(loaded.wallet_secondary_root.is_none());
        assert!(loaded.wallet_rocksdb_budget.is_none());
        assert!(loaded.broadcaster.is_none());

        let rendered = lightwalletd_config_toml(&loaded)?;
        assert!(!rendered.contains("canonsecret"), "{rendered}");
        assert!(!rendered.contains("walletsecret"), "{rendered}");
        assert!(
            rendered.contains("schema = \"wallet_custom\""),
            "{rendered}"
        );
        Ok(())
    }

    #[test]
    fn postgres_storage_rejects_rocksdb_wallet_settings_and_explicit_ingest_control() {
        let base_env = [
            (
                "ZINDER_NETWORK__NAME".to_owned(),
                "zcash-testnet".to_owned(),
            ),
            ("ZINDER_STORAGE__ENGINE".to_owned(), "postgres".to_owned()),
            (
                "ZINDER_STORAGE__POSTGRES__READ_URL".to_owned(),
                "postgres://reader:pw@127.0.0.1:5432/zinder".to_owned(),
            ),
            (
                "ZINDER_STORAGE__SEGMENT_STORE__BACKEND".to_owned(),
                "http".to_owned(),
            ),
            (
                "ZINDER_STORAGE__SEGMENT_STORE__PUBLIC_BASE_URL".to_owned(),
                "https://pub-r2.example.invalid".to_owned(),
            ),
        ];

        let mut rocksdb_wallet_env = base_env.to_vec();
        rocksdb_wallet_env.push((
            "ZINDER_LIGHTWALLETD__SERVING".to_owned(),
            "wallet".to_owned(),
        ));
        rocksdb_wallet_env.push(("ZINDER_WALLET__PATH".to_owned(), "/tmp/wallet".to_owned()));
        let wallet_err = load_lightwalletd_config_with_env(
            None,
            LightwalletdConfigOverrides::default(),
            rocksdb_wallet_env,
        )
        .err()
        .map_or_default(|error| error.to_string());
        assert!(wallet_err.contains("[wallet.postgres]"), "{wallet_err}");

        let mut same_schema_env = base_env.to_vec();
        same_schema_env.push((
            "ZINDER_LIGHTWALLETD__SERVING".to_owned(),
            "wallet".to_owned(),
        ));
        same_schema_env.push((
            "ZINDER_WALLET__POSTGRES__SCHEMA".to_owned(),
            "zinder_canonical".to_owned(),
        ));
        let schema_err = load_lightwalletd_config_with_env(
            None,
            LightwalletdConfigOverrides::default(),
            same_schema_env,
        )
        .err()
        .map_or_default(|error| error.to_string());
        assert!(schema_err.contains("schema"), "{schema_err}");

        let mut ic_env = base_env.to_vec();
        ic_env.push((
            "ZINDER_LIGHTWALLETD__SERVING".to_owned(),
            "light-wallet".to_owned(),
        ));
        ic_env.push((
            "ZINDER_NODE__JSON_RPC_ADDR".to_owned(),
            "http://127.0.0.1:18232".to_owned(),
        ));
        ic_env.push((
            "ZINDER_INGEST_CONTROL__ADDR".to_owned(),
            "http://127.0.0.1:9100".to_owned(),
        ));
        let ic_err =
            load_lightwalletd_config_with_env(None, LightwalletdConfigOverrides::default(), ic_env)
                .err()
                .map_or_default(|error| error.to_string());
        assert!(ic_err.contains("ingest_control"), "{ic_err}");
    }
}
