//! Configuration loading for the `zinder-explorer-query` runtime.

use std::{
    net::SocketAddr,
    path::{Path, PathBuf},
};

use thiserror::Error;
use zinder_core::Network;
use zinder_runtime::{
    BearerToken, BearerTokenError, ClientAddressSource, ConfigError, ConfigLoader, CorsOrigins,
    DEFAULT_ALLOW_PUBLIC_BIND, ExplorerSection, NetworkSection, OpsSection, OpsServerError,
    PostgresStorageSection, PublicGrpcTls, RedactedUrl, ResolvedPostgresPoolSettings,
    ResolvedSecondaryStorage, ResolvedSegmentStoreSettings, ResponseCompression, SecretInput,
    SecuritySection, SegmentStoreSection, StorageEngine, StorageRoleSection, StorageSection,
    Toggle, ZinderConfig, derive_canonical_path, derive_explorer_secondary_path,
    guard_optional_serving_bind, guard_public_grpc_bind, parse_socket_addr,
    resolve_allow_public_bind, resolve_canonical_reader_rocksdb_budget,
    resolve_materialized_view_reader_rocksdb_budget, resolve_ops_listen_addr,
    resolve_optional_bearer_token, resolve_postgres_reader_storage, resolve_secondary_storage,
    resolve_segment_store_settings,
    section_defaults::{DEFAULT_DATA_DIR, DEFAULT_GRPC_WEB},
    validate_optional_data_dir, validate_optional_path,
};
use zinder_source::NodeTarget;

const DEFAULT_LISTEN_ADDR: &str = "127.0.0.1:9068";

/// Resolved explorer-plane runtime configuration.
#[derive(Clone, Debug)]
pub struct ExplorerConfig {
    /// Target Zcash network.
    pub network: Network,
    /// Canonical storage engine backend.
    pub storage_engine: StorageEngine,
    /// Canonical primary and explorer secondary storage configuration.
    pub storage: ResolvedSecondaryStorage,
    /// PostgreSQL read pool settings when `storage_engine == StorageEngine::Postgres`.
    pub postgres_reader: Option<ResolvedPostgresPoolSettings>,
    /// External settled-segment store settings when `storage_engine == StorageEngine::Postgres`.
    pub segment_store: Option<ResolvedSegmentStoreSettings>,
    pub(super) postgres_staleness_ceiling: std::time::Duration,
    postgres_section: PostgresStorageSection,
    segment_store_section: SegmentStoreSection,
    /// Listen address for the `ExplorerQuery` gRPC endpoint.
    pub listen_addr: SocketAddr,
    /// Validated TLS identity for the public gRPC listener.
    pub tls: Option<PublicGrpcTls>,
    /// Whether the listener accepts gRPC-Web framing.
    pub grpc_web: bool,
    /// Browser origins granted CORS access to gRPC-Web.
    pub cors_origins: CorsOrigins,
    /// Response encodings the gRPC listener may send. Disabled by default.
    pub response_compression: ResponseCompression,
    /// Operational HTTP endpoint address, or `None` when disabled.
    pub ops_listen_addr: Option<SocketAddr>,
    /// Optional trace export settings.
    pub observability: zinder_runtime::ObservabilityConfig,
    /// Whether public or unspecified bind addresses are permitted.
    pub allow_public_bind: bool,
    /// How the gRPC listener tells clients apart for its receive limit.
    pub client_address_source: ClientAddressSource,
    /// Path to the shared-secret bearer token file, when configured via file.
    pub bearer_token_path: Option<PathBuf>,
    /// Loaded shared-secret bearer token enforced by `ExplorerQuery`.
    pub bearer_token: Option<BearerToken>,
    /// Wallet-query endpoint that backs the explorer's wallet-composed reads
    /// (transaction detail, block views, search, mempool activity). An empty
    /// string omits the explorer capabilities that compose wallet reads.
    pub wallet_query_endpoint: Option<String>,
    /// Resolved upstream node target. `None` when the operator did not
    /// configure `[node]`; the upstream-observation probe stays unspawned
    /// and every `ExplorerFreshness.chain_view.upstream_tip` field is unset.
    pub node: Option<NodeTarget>,
}

/// Command-line overrides applied on top of the layered explorer configuration.
#[derive(Debug, Default)]
pub struct ExplorerConfigOverrides {
    /// Override for `network.name`.
    pub network: Option<String>,
    /// Override for `storage.path`.
    pub storage_path: Option<PathBuf>,
    /// Override for `storage.secondary_path`.
    pub secondary_path: Option<PathBuf>,
    /// Override for `explorer_query.listen_addr`.
    pub listen_addr: Option<SocketAddr>,
    /// Override for `ops.listen_addr`.
    pub ops_listen_addr: Option<SocketAddr>,
    /// Override for `explorer_query.bearer_token_path`.
    pub bearer_token_path: Option<PathBuf>,
    /// Override for `explorer_query.wallet_query_endpoint`.
    pub wallet_query_endpoint: Option<String>,
}

/// Error returned while resolving explorer configuration or running the service.
#[derive(Debug, Error)]
pub enum ExplorerConfigError {
    /// Layered configuration resolution failed.
    #[error(transparent)]
    Config(#[from] ConfigError),

    /// Operational HTTP endpoint initialization or shutdown failed.
    #[error(transparent)]
    OpsServer(#[from] OpsServerError),

    /// Materialized-view or canonical secondary storage failed.
    #[error(transparent)]
    Store(#[from] zinder_explorer_views::MaterializedViewStoreError),

    /// Creating the `storage.secondary_path` directory failed.
    #[error("could not create explorer secondary directory {path:?}: {source}")]
    SecondaryDirectoryCreate {
        /// Configured `storage.secondary_path` directory.
        path: PathBuf,
        /// Underlying filesystem creation failure.
        #[source]
        source: std::io::Error,
    },

    /// Explorer materialized-view execution failed.
    #[error("explorer runtime failed: {0}")]
    Runtime(#[from] zinder_explorer_views::MaterializedViewError),

    /// Supervised task or gRPC server supervision failed.
    #[error(transparent)]
    Supervision(#[from] zinder_runtime::RuntimeSupervisionError),

    /// gRPC reflection initialization failed.
    #[error("gRPC reflection initialization failed: {0}")]
    Reflection(#[from] tonic_reflection::server::Error),

    /// Shared-secret bearer token could not be loaded or parsed.
    #[error("invalid explorer bearer token: {0}")]
    BearerToken(#[from] BearerTokenError),

    /// `[node]` configuration resolution failed.
    #[error("invalid [node] configuration: {0}")]
    Node(#[from] zinder_source::NodeConfigError),

    /// Upstream node source client construction failed.
    #[error("failed to build upstream node source: {0}")]
    NodeSource(#[from] zinder_source::SourceError),

    /// PostgreSQL canonical store error.
    #[error(transparent)]
    PostgresStore(#[from] zinder_postgres::PostgresStoreError),

    /// External settled-segment store error.
    #[error(transparent)]
    SegmentStore(#[from] zinder_segment_store::SegmentBlobError),
}

/// Loads and validates explorer configuration from defaults, file, environment, and CLI overrides.
pub fn load_explorer_config(
    config_path: Option<PathBuf>,
    overrides: ExplorerConfigOverrides,
) -> Result<ExplorerConfig, ExplorerConfigError> {
    load_explorer_config_with_env(config_path, overrides, std::env::vars())
}

/// Loads and validates explorer configuration from already-merged file and
/// environment sources without re-reading them.
pub fn load_explorer_config_from_merged(
    merged: zinder_runtime::MergedConfig,
    overrides: ExplorerConfigOverrides,
) -> Result<ExplorerConfig, ExplorerConfigError> {
    load_explorer_config_from_loader(merged.into_loader(), overrides)
}

/// Loads and validates explorer configuration using explicit `ZINDER_*`
/// environment pairs.
pub fn load_explorer_config_with_env<I>(
    config_path: Option<PathBuf>,
    overrides: ExplorerConfigOverrides,
    environment: I,
) -> Result<ExplorerConfig, ExplorerConfigError>
where
    I: IntoIterator<Item = (String, String)>,
{
    let loader = ConfigLoader::new()
        .with_file(config_path)
        .with_zinder_env_from_map(environment)?;
    load_explorer_config_from_loader(loader, overrides)
}

fn load_explorer_config_from_loader(
    loader: ConfigLoader,
    overrides: ExplorerConfigOverrides,
) -> Result<ExplorerConfig, ExplorerConfigError> {
    let raw: ZinderConfig = loader
        .with_ops_section(crate::runtime::SERVICE)?
        .with_security_section()?
        .with_override_if("network.name", overrides.network)?
        .with_override_path_if("storage.path", overrides.storage_path)?
        .with_override_path_if("storage.secondary_path", overrides.secondary_path)?
        .with_override_if(
            "explorer_query.listen_addr",
            overrides.listen_addr.map(|addr| addr.to_string()),
        )?
        .with_override_path_if(
            "explorer_query.bearer_token_path",
            overrides.bearer_token_path,
        )?
        .with_override_if(
            "ops.listen_addr",
            overrides.ops_listen_addr.map(|addr| addr.to_string()),
        )?
        .with_override_if(
            "explorer_query.wallet_query_endpoint",
            overrides.wallet_query_endpoint,
        )?
        .load()?;
    resolve_explorer_config_from_raw(raw)
}

/// Renders a resolved explorer configuration as TOML for `--print-config`.
pub fn explorer_config_toml(config: &ExplorerConfig) -> Result<String, ExplorerConfigError> {
    let mut storage = StorageSection::from_secondary(&config.storage);
    if config.storage_engine == StorageEngine::Postgres {
        storage.data_dir = None;
        storage.path = None;
        storage.secondary_path = None;
        storage.canonical = StorageRoleSection::default();
        storage.materialized_views = StorageRoleSection::default();
        storage.engine = Some(StorageEngine::Postgres);
        storage.serving_pair_staleness_ceiling_ms = Some(zinder_runtime::duration_as_millis_u64(
            config.postgres_staleness_ceiling,
        ));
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
    let toml_config = ZinderConfig {
        network: NetworkSection::from_network(config.network),
        ops: OpsSection::from_resolved(config.ops_listen_addr),
        observability: config.observability.clone(),
        security: SecuritySection::from_resolved(config.allow_public_bind),
        storage,
        explorer_query: ExplorerSection {
            listen_addr: Some(config.listen_addr.to_string()),
            tls: config.tls.as_ref().map(PublicGrpcTls::identity_section),
            grpc_web: Some(config.grpc_web),
            cors_origins: config.cors_origins.clone(),
            response_compression: config.response_compression,
            bearer_token_path: config.bearer_token_path.clone(),
            bearer_token: (config.bearer_token.is_some() && config.bearer_token_path.is_none())
                .then(SecretInput::redacted_placeholder),
            wallet_query_endpoint: Toggle::from_resolved_defaulted_on(
                config
                    .wallet_query_endpoint
                    .as_deref()
                    .map(RedactedUrl::from_redacted_display),
            ),
            trust_proxy_client_address: Some(
                config.client_address_source.trust_proxy_client_address(),
            ),
        },
        ..ZinderConfig::default()
    };
    let toml_text =
        toml::to_string(&toml_config).map_err(|source| ConfigError::Render { source })?;
    Ok(toml_text)
}

/// Validates and resolves an already-deserialized unified [`ZinderConfig`] for `zinder-explorer-query`.
pub fn resolve_explorer_config_from_raw(
    mut raw: ZinderConfig,
) -> Result<ExplorerConfig, ExplorerConfigError> {
    let network = raw.network.resolve()?;
    let storage_engine = raw.storage.engine.unwrap_or_default();
    let postgres_staleness_ceiling = if storage_engine == StorageEngine::Postgres {
        raw.storage.resolve_serving_pair_staleness_ceiling()?
    } else {
        std::time::Duration::ZERO
    };
    let (storage, postgres_reader, segment_store, postgres_section, segment_store_section) =
        resolve_explorer_storage_backend(storage_engine, &mut raw.storage)?;
    let listen_addr_text = raw
        .explorer_query
        .listen_addr
        .take()
        .unwrap_or_else(|| DEFAULT_LISTEN_ADDR.to_owned());
    let listen_addr = parse_socket_addr("explorer_query.listen_addr", &listen_addr_text)?;
    let bearer_token_path = validate_optional_path(
        raw.explorer_query.bearer_token_path.take(),
        "explorer_query.bearer_token_path",
    )?;
    reject_wildcard_cors_with_bearer_token(&raw.explorer_query, bearer_token_path.as_deref())?;
    let bearer_token = resolve_optional_bearer_token(
        bearer_token_path.as_deref(),
        raw.explorer_query
            .bearer_token
            .as_ref()
            .map(SecretInput::expose_secret),
        "explorer_query.bearer_token_path",
        "explorer_query.bearer_token",
    )?;
    let ops_listen_addr = resolve_ops_listen_addr(raw.ops)?;
    let allow_public_bind = resolve_allow_public_bind(SecuritySection {
        allow_public_bind: Some(
            raw.security
                .allow_public_bind
                .unwrap_or(DEFAULT_ALLOW_PUBLIC_BIND),
        ),
    })?;
    let (client_address_source, tls) =
        resolve_listener_tls(&mut raw.explorer_query, listen_addr, allow_public_bind)?;
    guard_optional_serving_bind("ops.listen_addr", ops_listen_addr, allow_public_bind)?;
    let wallet_query_endpoint = match raw.explorer_query.wallet_query_endpoint {
        Toggle::Defaulted | Toggle::Disabled => None,
        Toggle::Enabled(endpoint) => Some(endpoint.into_inner()),
    };
    let node = (!raw.node.is_empty())
        .then_some(raw.node)
        .map(|section| NodeTarget::resolve(network, section))
        .transpose()?;
    // The shared node list is validated as every runtime validates it, but the
    // upstream-observation probe reads only `[node]`.
    let node_fallbacks = NodeTarget::resolve_fallbacks(network, raw.node_fallbacks)?;
    NodeTarget::require_primary_for_fallbacks(node.as_ref(), &node_fallbacks)?;
    Ok(ExplorerConfig {
        network,
        storage_engine,
        storage,
        postgres_reader,
        segment_store,
        postgres_staleness_ceiling,
        postgres_section,
        segment_store_section,
        listen_addr,
        tls,
        grpc_web: raw.explorer_query.grpc_web.unwrap_or(DEFAULT_GRPC_WEB),
        cors_origins: raw.explorer_query.cors_origins,
        response_compression: raw.explorer_query.response_compression,
        ops_listen_addr,
        observability: raw.observability,
        allow_public_bind,
        client_address_source,
        bearer_token_path,
        bearer_token,
        wallet_query_endpoint,
        node,
    })
}

fn reject_wildcard_cors_with_bearer_token(
    explorer_query: &ExplorerSection,
    bearer_token_path: Option<&Path>,
) -> Result<(), ConfigError> {
    if explorer_query.cors_origins.allows_any_origin()
        && (bearer_token_path.is_some() || explorer_query.bearer_token.is_some())
    {
        return Err(ConfigError::invalid(
            "explorer_query.cors_origins requires specific origins when an Explorer bearer token is configured",
        ));
    }
    Ok(())
}

fn resolve_listener_tls(
    section: &mut ExplorerSection,
    listen_addr: SocketAddr,
    allow_public_bind: bool,
) -> Result<(ClientAddressSource, Option<PublicGrpcTls>), ConfigError> {
    let client_address_source = ClientAddressSource::from_trust_proxy_client_address(
        section.trust_proxy_client_address.unwrap_or(false),
    );
    let tls = section
        .tls
        .take()
        .map(|section| {
            PublicGrpcTls::resolve("explorer_query", section.into(), client_address_source)
        })
        .transpose()?;
    guard_public_grpc_bind(
        "explorer_query.listen_addr",
        listen_addr,
        allow_public_bind,
        tls.as_ref(),
    )?;
    Ok((client_address_source, tls))
}

type ResolvedExplorerStorageBackend = (
    ResolvedSecondaryStorage,
    Option<ResolvedPostgresPoolSettings>,
    Option<ResolvedSegmentStoreSettings>,
    PostgresStorageSection,
    SegmentStoreSection,
);

fn resolve_explorer_storage_backend(
    storage_engine: StorageEngine,
    storage_section: &mut StorageSection,
) -> Result<ResolvedExplorerStorageBackend, ConfigError> {
    if storage_engine == StorageEngine::Rocksdb {
        let mut owned = std::mem::take(storage_section);
        owned.data_dir = validate_optional_data_dir(owned.data_dir)?;
        let data_dir = owned.data_dir.as_deref();
        let canonical_root = data_dir.unwrap_or_else(|| Path::new(DEFAULT_DATA_DIR));
        owned
            .path
            .get_or_insert_with(|| derive_canonical_path(canonical_root));
        owned.secondary_path.get_or_insert_with(|| {
            data_dir.map_or_else(
                || PathBuf::from("/var/lib/zinder/explorer/secondary"),
                derive_explorer_secondary_path,
            )
        });
        let storage = resolve_secondary_storage(owned)?;
        return Ok((
            storage,
            None,
            None,
            PostgresStorageSection::default(),
            SegmentStoreSection::default(),
        ));
    }
    if !storage_section.materialized_views.rocksdb.is_empty() {
        return Err(ConfigError::invalid(
            "storage.engine = \"postgres\" serves canonical ExplorerQuery without RocksDB materialized views",
        ));
    }
    let postgres_section = std::mem::take(&mut storage_section.postgres);
    let segment_store_section = std::mem::take(&mut storage_section.segment_store);
    let postgres_reader = resolve_postgres_reader_storage(&postgres_section)?;
    let segment_store = resolve_segment_store_settings(&segment_store_section, false)?;
    let catchup_ms = positive_explorer_u64_or(
        storage_section.secondary_catchup_interval_ms,
        1_000,
        "storage.secondary_catchup_interval_ms must be greater than zero",
    )?;
    let initial_catchup_ms = positive_explorer_u64_or(
        storage_section.initial_catchup_timeout_ms,
        30_000,
        "storage.initial_catchup_timeout_ms must be greater than zero",
    )?;
    let storage = ResolvedSecondaryStorage {
        data_dir: None,
        path: PathBuf::new(),
        secondary_path: PathBuf::new(),
        secondary_catchup_interval: std::time::Duration::from_millis(catchup_ms),
        initial_catchup_timeout: std::time::Duration::from_millis(initial_catchup_ms),
        secondary_replica_lag_threshold_chain_epochs: storage_section
            .secondary_replica_lag_threshold_chain_epochs
            .unwrap_or(4),
        canonical_rocksdb_budget: resolve_canonical_reader_rocksdb_budget(
            storage_section.canonical.rocksdb.clone(),
        )?,
        materialized_view_rocksdb_budget: resolve_materialized_view_reader_rocksdb_budget(
            storage_section.materialized_views.rocksdb.clone(),
        )?,
    };
    Ok((
        storage,
        Some(postgres_reader),
        Some(segment_store),
        postgres_section,
        segment_store_section,
    ))
}

fn positive_explorer_u64_or(
    configured: Option<u64>,
    default_ms: u64,
    zero_error: &'static str,
) -> Result<u64, ConfigError> {
    let resolved = configured.unwrap_or(default_ms);
    if resolved == 0 {
        return Err(ConfigError::invalid(zero_error));
    }
    Ok(resolved)
}

#[cfg(test)]
mod tests {
    #![allow(
        missing_docs,
        reason = "Unit test names describe the behavior under test."
    )]

    use super::*;

    #[test]
    fn postgres_storage_resolves_and_redacts_secrets() -> Result<(), Box<dyn std::error::Error>> {
        let env = [
            (
                "ZINDER_NETWORK__NAME".to_owned(),
                "zcash-testnet".to_owned(),
            ),
            ("ZINDER_STORAGE__ENGINE".to_owned(), "postgres".to_owned()),
            (
                "ZINDER_STORAGE__SERVING_PAIR_STALENESS_CEILING_MS".to_owned(),
                "8000".to_owned(),
            ),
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
        let loaded = load_explorer_config_with_env(None, ExplorerConfigOverrides::default(), env)?;
        assert_eq!(loaded.storage_engine, StorageEngine::Postgres);
        assert!(loaded.postgres_reader.is_some());
        assert!(loaded.segment_store.is_some());
        assert_eq!(
            loaded.postgres_staleness_ceiling,
            std::time::Duration::from_secs(8)
        );

        let rendered = explorer_config_toml(&loaded)?;
        assert!(!rendered.contains("readsecret"), "{rendered}");
        assert!(!rendered.contains("key-secret-id"), "{rendered}");
        assert!(!rendered.contains("key-secret-val"), "{rendered}");
        assert!(rendered.contains("engine = \"postgres\""), "{rendered}");
        assert!(
            rendered.contains("serving_pair_staleness_ceiling_ms = 8000"),
            "{rendered}"
        );
        Ok(())
    }

    #[test]
    fn postgres_storage_rejects_materialized_view_rocksdb_overrides() {
        let env = [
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
            (
                "ZINDER_STORAGE__MATERIALIZED_VIEWS__ROCKSDB__MAX_OPEN_FILES".to_owned(),
                "64".to_owned(),
            ),
        ];
        let err_msg = load_explorer_config_with_env(None, ExplorerConfigOverrides::default(), env)
            .err()
            .map_or_default(|error| error.to_string());
        assert!(err_msg.contains("materialized views"), "{err_msg}");
    }
}
