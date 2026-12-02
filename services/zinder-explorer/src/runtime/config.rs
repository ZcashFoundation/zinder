//! Configuration loading for the `zinder-explorer` runtime.

use std::{
    net::SocketAddr,
    path::{Path, PathBuf},
};

use thiserror::Error;
use zinder_core::Network;
use zinder_runtime::{
    BearerToken, BearerTokenError, ClientAddressSource, ConfigError, ConfigLoader, CorsOrigins,
    DEFAULT_ALLOW_PUBLIC_BIND, ExplorerSection, NetworkSection, OpsSection, OpsServerError,
    PublicGrpcTls, RedactedUrl, ResolvedSecondaryStorage, ResponseCompression, RuntimeService,
    SecretInput, SecuritySection, StorageSection, Toggle, ZinderConfig, derive_canonical_path,
    derive_explorer_secondary_path, guard_optional_serving_bind, guard_public_grpc_bind,
    parse_socket_addr, resolve_allow_public_bind, resolve_ops_listen_addr,
    resolve_optional_bearer_token, resolve_secondary_storage,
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
    /// Canonical primary and explorer secondary storage configuration.
    pub storage: ResolvedSecondaryStorage,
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
    /// Override for `explorer.listen_addr`.
    pub listen_addr: Option<SocketAddr>,
    /// Override for `ops.listen_addr`.
    pub ops_listen_addr: Option<SocketAddr>,
    /// Override for `explorer.bearer_token_path`.
    pub bearer_token_path: Option<PathBuf>,
    /// Override for `explorer.wallet_query_endpoint`.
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
    Store(#[from] zinder_materialized_views::MaterializedViewStoreError),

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
    Runtime(#[from] zinder_materialized_views::MaterializedViewError),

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
        .with_ops_section(RuntimeService::Explorer)?
        .with_security_section()?
        .with_override_if("network.name", overrides.network)?
        .with_override_path_if("storage.path", overrides.storage_path)?
        .with_override_path_if("storage.secondary_path", overrides.secondary_path)?
        .with_override_if(
            "explorer.listen_addr",
            overrides.listen_addr.map(|addr| addr.to_string()),
        )?
        .with_override_path_if("explorer.bearer_token_path", overrides.bearer_token_path)?
        .with_override_if(
            "ops.listen_addr",
            overrides.ops_listen_addr.map(|addr| addr.to_string()),
        )?
        .with_override_if(
            "explorer.wallet_query_endpoint",
            overrides.wallet_query_endpoint,
        )?
        .load()?;
    resolve_explorer_config_from_raw(raw)
}

/// Renders a resolved explorer configuration as TOML for `--print-config`.
pub fn explorer_config_toml(config: &ExplorerConfig) -> Result<String, ExplorerConfigError> {
    let toml_config = ZinderConfig {
        network: NetworkSection::from_network(config.network),
        ops: OpsSection::from_resolved(config.ops_listen_addr),
        observability: config.observability.clone(),
        security: SecuritySection::from_resolved(config.allow_public_bind),
        storage: StorageSection::from_secondary(&config.storage),
        explorer: ExplorerSection {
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

/// Validates and resolves an already-deserialized unified [`ZinderConfig`] for `zinder-explorer`.
pub fn resolve_explorer_config_from_raw(
    mut raw: ZinderConfig,
) -> Result<ExplorerConfig, ExplorerConfigError> {
    let network = raw.network.resolve()?;
    raw.storage.data_dir = validate_optional_data_dir(raw.storage.data_dir)?;
    let data_dir = raw.storage.data_dir.as_deref();
    let canonical_root = data_dir.unwrap_or_else(|| Path::new(DEFAULT_DATA_DIR));
    raw.storage
        .path
        .get_or_insert_with(|| derive_canonical_path(canonical_root));
    raw.storage.secondary_path.get_or_insert_with(|| {
        data_dir.map_or_else(
            || PathBuf::from("/var/lib/zinder/explorer/secondary"),
            derive_explorer_secondary_path,
        )
    });
    let storage = resolve_secondary_storage(raw.storage)?;
    let listen_addr_text = raw
        .explorer
        .listen_addr
        .take()
        .unwrap_or_else(|| DEFAULT_LISTEN_ADDR.to_owned());
    let listen_addr = parse_socket_addr("explorer.listen_addr", &listen_addr_text)?;
    let bearer_token_path = validate_optional_path(
        raw.explorer.bearer_token_path.take(),
        "explorer.bearer_token_path",
    )?;
    reject_wildcard_cors_with_bearer_token(&raw.explorer, bearer_token_path.as_deref())?;
    let bearer_token = resolve_optional_bearer_token(
        bearer_token_path.as_deref(),
        raw.explorer
            .bearer_token
            .as_ref()
            .map(SecretInput::expose_secret),
        "explorer.bearer_token_path",
        "explorer.bearer_token",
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
        resolve_listener_tls(&mut raw.explorer, listen_addr, allow_public_bind)?;
    guard_optional_serving_bind("ops.listen_addr", ops_listen_addr, allow_public_bind)?;
    let wallet_query_endpoint = match raw.explorer.wallet_query_endpoint {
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
        storage,
        listen_addr,
        tls,
        grpc_web: raw.explorer.grpc_web.unwrap_or(DEFAULT_GRPC_WEB),
        cors_origins: raw.explorer.cors_origins,
        response_compression: raw.explorer.response_compression,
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
    explorer: &ExplorerSection,
    bearer_token_path: Option<&Path>,
) -> Result<(), ConfigError> {
    if explorer.cors_origins.allows_any_origin()
        && (bearer_token_path.is_some() || explorer.bearer_token.is_some())
    {
        return Err(ConfigError::invalid(
            "explorer.cors_origins requires specific origins when an Explorer bearer token is configured",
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
        .map(|section| PublicGrpcTls::resolve("explorer", section.into(), client_address_source))
        .transpose()?;
    guard_public_grpc_bind(
        "explorer.listen_addr",
        listen_addr,
        allow_public_bind,
        tls.as_ref(),
    )?;
    Ok((client_address_source, tls))
}
