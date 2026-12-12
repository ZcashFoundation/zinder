use std::{
    net::{IpAddr, Ipv4Addr, Ipv6Addr, SocketAddr},
    path::{Path, PathBuf},
};

use toml::Value as TomlValue;
use zinder_core::Network;
use zinder_runtime::{
    CipherscanSection, ConfigError, ConfigLoader, DeploymentPreset, DeploymentSection,
    ExplorerSection, IngestControlSection, IngestSection, LightwalletdSection, MaterializerSection,
    ProjectorControlSection, ProjectorSection, RedactedUrl, ResolvedPostgresPoolSettings,
    RetentionSection, SecretInput, StorageEngine, StorageRoleSection, StorageSection, Toggle,
    WalletQuerySection, WalletSection, ZinderConfig, derive_canonical_path,
    derive_canonical_secondary_path, derive_checkpoints_path, derive_explorer_secondary_path,
    derive_wallet_path, guard_optional_serving_bind, parse_socket_addr, resolve_allow_public_bind,
    resolve_ops_listen_addr, resolve_postgres_reader_storage, section_defaults::DEFAULT_DATA_DIR,
    validate_optional_data_dir,
};

use crate::{cli::RuntimeService, healthcheck::DEFAULT_SUPERVISOR_OPS_LISTEN_ADDR};

use super::{
    ConfigScope, RoleLaunchSpec, SupervisionPlan, SupervisorMode, UnifiedConfigError,
    validate::ValidatedRoleRenderings,
};

const DEFAULT_INDEX_OPS_LISTEN_ADDR: &str = "127.0.0.1:9105";
const DEFAULT_INGEST_CONTROL_ADDR: &str = "127.0.0.1:9100";
const DEFAULT_QUERY_ADDR: &str = "127.0.0.1:9102";
const DEFAULT_EXPLORER_ADDR: &str = "127.0.0.1:9068";

struct DerivedWiring {
    preset: DeploymentPreset,
    network: Network,
    storage_engine: StorageEngine,
    postgres_reader_pool: Option<ResolvedPostgresPoolSettings>,
    ops_listen_addr: Option<SocketAddr>,
    full_blocks: bool,
    effective_data_dir: Option<PathBuf>,
    canonical_path: PathBuf,
    wallet_path: Option<PathBuf>,
    secondary_base: Option<PathBuf>,
    checkpoint_staging_root: Option<PathBuf>,
    ingest_control_addr: Option<SocketAddr>,
    ingest_control_url: Option<String>,
    query_listen_addr: Option<SocketAddr>,
    query_tls: bool,
    explorer_tls: bool,
    explorer_listen_addr: Option<SocketAddr>,
    generated_read_token: Option<String>,
    generated_checkpoint_token: Option<String>,
    generated_projector_token: Option<String>,
}

pub(super) fn build_supervision_plan(
    scope: &ConfigScope,
    env_entries: &[(String, String)],
) -> Result<SupervisionPlan, UnifiedConfigError> {
    let base_config = load_combined_config(scope, env_entries)?;
    if scope.readers_only {
        base_config.reject_writer_only_secrets()?;
    }
    let cli_data_dir = validate_optional_data_dir(scope.data_dir.clone())?;
    let config_data_dir = validate_optional_data_dir(base_config.storage.data_dir.clone())?;
    let effective_data_dir = cli_data_dir.or(config_data_dir);
    let preset = scope
        .preset
        .or(base_config.deployment.preset)
        .unwrap_or(DeploymentPreset::Wallet);
    let storage_engine = base_config.storage.engine.unwrap_or_default();
    validate_storage_engine_topology(scope, preset, storage_engine)?;
    let active_roles = active_roles_for(scope.mode, preset, scope.readers_only, storage_engine)?;
    validate_combined_query_tls(&base_config, &active_roles)?;
    let wiring = derive_wiring(
        scope,
        &base_config,
        preset,
        effective_data_dir,
        &active_roles,
    )?;

    let mut roles = Vec::with_capacity(active_roles.len());
    for role in active_roles {
        roles.push(build_role_spec(role, &base_config, &wiring)?);
    }

    Ok(SupervisionPlan {
        mode: scope.mode,
        preset,
        network: wiring.network,
        storage_engine: wiring.storage_engine,
        postgres_reader_pool: wiring.postgres_reader_pool,
        ops_listen_addr: wiring.ops_listen_addr,
        full_blocks: wiring.full_blocks,
        canonical_path: wiring.canonical_path,
        wallet_path: wiring.wallet_path,
        ingest_control_addr: wiring.ingest_control_addr,
        query_listen_addr: wiring.query_listen_addr,
        explorer_listen_addr: wiring.explorer_listen_addr,
        roles,
        readers_only: scope.readers_only,
        redacted_sections: ValidatedRoleRenderings::default(),
    })
}

fn validate_combined_query_tls(
    config: &ZinderConfig,
    active_roles: &[RuntimeService],
) -> Result<(), UnifiedConfigError> {
    if active_roles.contains(&RuntimeService::WalletQuery)
        && active_roles.contains(&RuntimeService::Cipherscan)
        && config
            .wallet_query
            .tls
            .as_ref()
            .is_some_and(|tls| tls.client_ca_path.is_some() || tls.client_ca_pem.is_some())
    {
        return Err(UnifiedConfigError::Invalid(
            "wallet_query.tls.client_ca_path and wallet_query.tls.client_ca_pem are unsupported in the combined explorer preset.              Explorer and Cipherscan cannot present a TLS client certificate. Run the roles separately              and point their WalletQuery upstreams at a proxy that presents a client certificate."
                .to_owned(),
        ));
    }
    Ok(())
}

fn load_combined_config(
    scope: &ConfigScope,
    env_entries: &[(String, String)],
) -> Result<ZinderConfig, UnifiedConfigError> {
    let default_ops = match scope.mode {
        SupervisorMode::Serve => DEFAULT_SUPERVISOR_OPS_LISTEN_ADDR,
        SupervisorMode::Index => DEFAULT_INDEX_OPS_LISTEN_ADDR,
    };
    ConfigLoader::new()
        .with_default("ops.listen_addr", default_ops)?
        .with_security_section()?
        .with_file(scope.config_path.clone())
        .with_zinder_env_from_map(env_entries.iter().cloned())?
        .load()
        .map_err(UnifiedConfigError::from)
}

fn validate_storage_engine_topology(
    scope: &ConfigScope,
    preset: DeploymentPreset,
    storage_engine: StorageEngine,
) -> Result<(), UnifiedConfigError> {
    if storage_engine != StorageEngine::Postgres {
        return Ok(());
    }
    if preset == DeploymentPreset::Wallet {
        return Err(UnifiedConfigError::Invalid(
            "storage.engine = \"postgres\" supports presets `light-wallet` and `explorer`; wallet projections require `rocksdb`"
                .to_owned(),
        ));
    }
    if scope.mode == SupervisorMode::Serve && !scope.readers_only {
        return Err(UnifiedConfigError::Invalid(
            "storage.engine = \"postgres\" requires separated writer (`zinder index`) and reader (`zinder serve --readers-only`) topologies"
                .to_owned(),
        ));
    }
    Ok(())
}

fn active_roles_for(
    mode: SupervisorMode,
    preset: DeploymentPreset,
    readers_only: bool,
    storage_engine: StorageEngine,
) -> Result<Vec<RuntimeService>, UnifiedConfigError> {
    if storage_engine == StorageEngine::Postgres {
        return match (mode, preset) {
            (SupervisorMode::Index, DeploymentPreset::LightWallet | DeploymentPreset::Explorer) => {
                Ok(vec![RuntimeService::Ingest])
            }
            (SupervisorMode::Serve, DeploymentPreset::LightWallet) => {
                Ok(vec![RuntimeService::Lightwalletd])
            }
            (SupervisorMode::Serve, DeploymentPreset::Explorer) => {
                Ok(vec![RuntimeService::Explorer])
            }
            _ => Err(UnifiedConfigError::Invalid(format!(
                "storage.engine = \"postgres\" does not support preset `{}` in this mode",
                preset.as_str()
            ))),
        };
    }
    if mode == SupervisorMode::Index {
        return match preset {
            DeploymentPreset::LightWallet => Ok(vec![RuntimeService::Ingest]),
            DeploymentPreset::Wallet => Ok(vec![RuntimeService::Ingest, RuntimeService::Projector]),
            DeploymentPreset::Explorer => Ok(vec![
                RuntimeService::Ingest,
                RuntimeService::Materializer,
                RuntimeService::Projector,
            ]),
            _ => Err(UnifiedConfigError::Invalid(format!(
                "unsupported deployment preset `{}`",
                preset.as_str()
            ))),
        };
    }
    let mut roles = Vec::new();
    match preset {
        DeploymentPreset::LightWallet => {
            if !readers_only {
                roles.push(RuntimeService::Ingest);
            }
            roles.push(RuntimeService::Lightwalletd);
        }
        DeploymentPreset::Wallet => {
            if !readers_only {
                roles.push(RuntimeService::Ingest);
                roles.push(RuntimeService::Projector);
            }
            roles.push(RuntimeService::WalletQuery);
            roles.push(RuntimeService::Lightwalletd);
        }
        DeploymentPreset::Explorer => {
            if !readers_only {
                roles.push(RuntimeService::Ingest);
                roles.push(RuntimeService::Materializer);
                roles.push(RuntimeService::Projector);
            }
            // The Explorer waits for Query's listener, so the compatibility
            // reader starts first and does not wait with it.
            roles.push(RuntimeService::Lightwalletd);
            roles.push(RuntimeService::WalletQuery);
            roles.push(RuntimeService::Explorer);
            roles.push(RuntimeService::Cipherscan);
        }
        _ => {
            return Err(UnifiedConfigError::Invalid(format!(
                "unsupported deployment preset `{}`",
                preset.as_str()
            )));
        }
    }
    Ok(roles)
}

struct StorageControlWiring {
    postgres_reader_pool: Option<ResolvedPostgresPoolSettings>,
    canonical_path: PathBuf,
    wallet_path: Option<PathBuf>,
    secondary_base: Option<PathBuf>,
    checkpoint_staging_root: Option<PathBuf>,
    ingest_control_addr: Option<SocketAddr>,
    ingest_control_url: Option<String>,
    generated_read_token: Option<String>,
    generated_checkpoint_token: Option<String>,
}

fn derive_storage_control_wiring(
    scope: &ConfigScope,
    base: &ZinderConfig,
    preset: DeploymentPreset,
    effective_data_dir: Option<&Path>,
    co_supervised: bool,
) -> Result<StorageControlWiring, UnifiedConfigError> {
    if base.storage.engine.unwrap_or_default() == StorageEngine::Postgres {
        let postgres_reader_pool = (scope.mode == SupervisorMode::Serve)
            .then(|| resolve_postgres_reader_storage(&base.storage.postgres))
            .transpose()?;
        return Ok(StorageControlWiring {
            postgres_reader_pool,
            canonical_path: PathBuf::new(),
            wallet_path: None,
            secondary_base: None,
            checkpoint_staging_root: None,
            ingest_control_addr: None,
            ingest_control_url: None,
            generated_read_token: None,
            generated_checkpoint_token: None,
        });
    }
    let canonical_path = resolve_canonical_primary(&base.storage, effective_data_dir);
    let wallet_path = resolve_wallet_primary(preset, &base.wallet, effective_data_dir);
    let secondary_base = resolve_secondary_base(&base.storage, effective_data_dir, &canonical_path);
    let checkpoint_staging_root = resolve_checkpoint_staging_root(base, effective_data_dir);
    let (ingest_control_addr, ingest_control_url) =
        resolve_ingest_control_wiring(base, co_supervised)?;
    let (generated_read_token, generated_checkpoint_token) =
        generate_internal_tokens(base, co_supervised)?;
    Ok(StorageControlWiring {
        postgres_reader_pool: None,
        canonical_path,
        wallet_path,
        secondary_base,
        checkpoint_staging_root,
        ingest_control_addr,
        ingest_control_url,
        generated_read_token,
        generated_checkpoint_token,
    })
}

fn derive_wiring(
    scope: &ConfigScope,
    base: &ZinderConfig,
    preset: DeploymentPreset,
    effective_data_dir: Option<PathBuf>,
    active_roles: &[RuntimeService],
) -> Result<DerivedWiring, UnifiedConfigError> {
    let network = base.network.clone().resolve()?;
    let ops_listen_addr = resolve_ops_listen_addr(base.ops)?;
    let allow_public_bind = resolve_allow_public_bind(base.security)?;
    guard_optional_serving_bind("ops.listen_addr", ops_listen_addr, allow_public_bind)?;
    let full_blocks = scope.full_blocks || base.storage.full_blocks == Some(true);
    let has_ingest = active_roles.contains(&RuntimeService::Ingest);
    let has_consumers = active_roles.iter().any(|role| {
        matches!(
            role,
            RuntimeService::Projector
                | RuntimeService::Materializer
                | RuntimeService::WalletQuery
                | RuntimeService::Lightwalletd
        )
    });
    let storage_engine = base.storage.engine.unwrap_or_default();
    let sc = derive_storage_control_wiring(
        scope,
        base,
        preset,
        effective_data_dir.as_deref(),
        has_ingest && has_consumers,
    )?;
    let generated_projector_token =
        generate_projector_control_token(base, active_roles.contains(&RuntimeService::Projector))?;
    let (query_listen_addr, explorer_listen_addr) = resolve_explorer_endpoints(base, active_roles)?;

    Ok(DerivedWiring {
        preset,
        network,
        storage_engine,
        postgres_reader_pool: sc.postgres_reader_pool,
        ops_listen_addr,
        full_blocks,
        effective_data_dir,
        canonical_path: sc.canonical_path,
        wallet_path: sc.wallet_path,
        secondary_base: sc.secondary_base,
        checkpoint_staging_root: sc.checkpoint_staging_root,
        ingest_control_addr: sc.ingest_control_addr,
        ingest_control_url: sc.ingest_control_url,
        query_listen_addr,
        query_tls: base.wallet_query.tls.is_some(),
        explorer_tls: base.explorer.tls.is_some(),
        explorer_listen_addr,
        generated_read_token: sc.generated_read_token,
        generated_checkpoint_token: sc.generated_checkpoint_token,
        generated_projector_token,
    })
}

fn resolve_canonical_primary(storage: &StorageSection, data_dir: Option<&Path>) -> PathBuf {
    storage.path.clone().unwrap_or_else(|| {
        let root = data_dir.unwrap_or_else(|| Path::new(DEFAULT_DATA_DIR));
        derive_canonical_path(root)
    })
}

fn resolve_wallet_primary(
    preset: DeploymentPreset,
    wallet: &WalletSection,
    data_dir: Option<&Path>,
) -> Option<PathBuf> {
    if preset == DeploymentPreset::LightWallet {
        return None;
    }
    Some(wallet.path.clone().unwrap_or_else(|| {
        let root = data_dir.unwrap_or_else(|| Path::new(DEFAULT_DATA_DIR));
        derive_wallet_path(root)
    }))
}

fn resolve_secondary_base(
    storage: &StorageSection,
    data_dir: Option<&Path>,
    canonical_path: &Path,
) -> Option<PathBuf> {
    if let Some(dir) = data_dir {
        return Some(dir.to_path_buf());
    }
    if storage.path.is_some() && storage.secondary_path.is_none() {
        let parent = canonical_path.parent().unwrap_or_else(|| Path::new("."));
        return Some(parent.join(".secondaries"));
    }
    storage.secondary_path.clone()
}

fn resolve_checkpoint_staging_root(
    base: &ZinderConfig,
    effective_data_dir: Option<&Path>,
) -> Option<PathBuf> {
    if base.ingest_control.checkpoint_staging_root.is_some()
        || base.projector_control.checkpoint_staging_root.is_some()
    {
        return None;
    }
    effective_data_dir.map(derive_checkpoints_path)
}

fn resolve_ingest_control_wiring(
    base: &ZinderConfig,
    co_supervised: bool,
) -> Result<(Option<SocketAddr>, Option<String>), UnifiedConfigError> {
    if !co_supervised {
        return Ok((None, None));
    }
    let socket_addr = match base.ingest_control.listen_addr {
        Toggle::Disabled => {
            return Err(UnifiedConfigError::Invalid(
                "ingest_control.listen_addr cannot be disabled (`none`) when supervising writer alongside readers"
                    .to_owned(),
            ));
        }
        Toggle::Defaulted => {
            parse_socket_addr("ingest_control.listen_addr", DEFAULT_INGEST_CONTROL_ADDR)?
        }
        Toggle::Enabled(addr) => addr,
    };
    let dial_url = base.ingest_control.addr.as_ref().map_or_else(
        || format!("http://{}", loopback_target(socket_addr)),
        |url| url.as_str().to_owned(),
    );
    Ok((Some(socket_addr), Some(dial_url)))
}

fn generate_internal_tokens(
    base: &ZinderConfig,
    co_supervised: bool,
) -> Result<(Option<String>, Option<String>), UnifiedConfigError> {
    if !co_supervised {
        return Ok((None, None));
    }
    let operator_configured = base.ingest_control.bearer_token.is_some()
        || base.ingest_control.bearer_token_path.is_some()
        || base.ingest_control.checkpoint_bearer_token.is_some()
        || base.ingest_control.checkpoint_bearer_token_path.is_some();
    if operator_configured {
        return Ok((None, None));
    }
    Ok((Some(random_hex_token_32()?), Some(random_hex_token_32()?)))
}

fn generate_projector_control_token(
    base: &ZinderConfig,
    has_projector: bool,
) -> Result<Option<String>, UnifiedConfigError> {
    if !has_projector {
        return Ok(None);
    }
    if base.projector_control.bearer_token.is_some()
        || base.projector_control.bearer_token_path.is_some()
    {
        return Ok(None);
    }
    Ok(Some(random_hex_token_32()?))
}

fn random_hex_token_32() -> Result<String, UnifiedConfigError> {
    let mut raw_bytes = [0_u8; 32];
    getrandom::fill(&mut raw_bytes).map_err(|source| {
        UnifiedConfigError::Invalid(format!(
            "failed to generate loopback bearer token: {source}"
        ))
    })?;
    Ok(hex::encode(raw_bytes))
}

fn resolve_explorer_endpoints(
    base: &ZinderConfig,
    active_roles: &[RuntimeService],
) -> Result<(Option<SocketAddr>, Option<SocketAddr>), UnifiedConfigError> {
    let query_addr = if active_roles.contains(&RuntimeService::WalletQuery)
        && active_roles.contains(&RuntimeService::Explorer)
    {
        let raw = base
            .wallet_query
            .listen_addr
            .as_deref()
            .unwrap_or(DEFAULT_QUERY_ADDR);
        Some(parse_socket_addr("wallet_query.listen_addr", raw)?)
    } else {
        None
    };
    let explorer_addr = if active_roles.contains(&RuntimeService::Explorer)
        && active_roles.contains(&RuntimeService::Cipherscan)
    {
        let raw = base
            .explorer
            .listen_addr
            .as_deref()
            .unwrap_or(DEFAULT_EXPLORER_ADDR);
        Some(parse_socket_addr("explorer.listen_addr", raw)?)
    } else {
        None
    };
    Ok((query_addr, explorer_addr))
}

const fn loopback_target(addr: SocketAddr) -> SocketAddr {
    match addr.ip() {
        IpAddr::V4(ip) if ip.is_unspecified() => {
            SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), addr.port())
        }
        IpAddr::V6(ip) if ip.is_unspecified() => {
            SocketAddr::new(IpAddr::V6(Ipv6Addr::LOCALHOST), addr.port())
        }
        IpAddr::V4(_) | IpAddr::V6(_) => addr,
    }
}

fn build_role_spec(
    role: RuntimeService,
    base: &ZinderConfig,
    wiring: &DerivedWiring,
) -> Result<RoleLaunchSpec, UnifiedConfigError> {
    let mut role_cfg = base.clone();
    role_cfg.ops.listen_addr = Toggle::Disabled;
    scrub_non_role_fields(role, &mut role_cfg, wiring.preset, wiring.storage_engine);
    apply_role_overrides(role, &mut role_cfg, wiring)?;

    let validation_config = role_cfg.clone();
    let (non_secret, secret_env) = role_cfg.extract_secrets_for_launch();
    let non_secret_toml = render_non_secret_toml(&non_secret)?;

    Ok(RoleLaunchSpec {
        role,
        non_secret_toml,
        secret_env,
        // The views are optional: the materializer's readiness never holds
        // the supervisor's, so wallet roles serve without it.
        required_for_readyz: role != RuntimeService::Materializer,
        validation_config,
    })
}

fn render_non_secret_toml(non_secret: &ZinderConfig) -> Result<String, UnifiedConfigError> {
    let mut table = toml::Table::try_from(non_secret).map_err(|source| {
        UnifiedConfigError::Invalid(format!("TOML serialize failed: {source}"))
    })?;
    prune_empty_tables(&mut table);
    toml::to_string(&table)
        .map_err(|source| UnifiedConfigError::Invalid(format!("TOML serialize failed: {source}")))
}

fn prune_empty_tables(table: &mut toml::Table) {
    table.retain(|_, entry| {
        if let TomlValue::Table(sub) = entry {
            prune_empty_tables(sub);
            !sub.is_empty()
        } else {
            true
        }
    });
}

fn scrub_non_role_fields(
    role: RuntimeService,
    role_cfg: &mut ZinderConfig,
    preset: DeploymentPreset,
    storage_engine: StorageEngine,
) {
    scrub_unrelated_role_sections(role, role_cfg);
    scrub_shared_infrastructure_sections(role, role_cfg, preset, storage_engine);
    scrub_storage_subfields(role, role_cfg);
}

fn scrub_unrelated_role_sections(role: RuntimeService, role_cfg: &mut ZinderConfig) {
    if role != RuntimeService::Ingest {
        role_cfg.ingest = IngestSection::default();
    }
    if !matches!(role, RuntimeService::Ingest | RuntimeService::Materializer) {
        role_cfg.retention = RetentionSection::default();
    }
    if role != RuntimeService::Materializer {
        role_cfg.materializer = MaterializerSection::default();
    }
    if role != RuntimeService::Projector {
        role_cfg.projector = ProjectorSection::default();
        role_cfg.projector_control = ProjectorControlSection::default();
    }
    if role != RuntimeService::WalletQuery {
        role_cfg.wallet_query = WalletQuerySection::default();
    }
    if role != RuntimeService::Lightwalletd {
        role_cfg.lightwalletd = LightwalletdSection::default();
    }
    if role != RuntimeService::Explorer {
        role_cfg.explorer = ExplorerSection::default();
    }
    if role != RuntimeService::Cipherscan {
        role_cfg.cipherscan = CipherscanSection::default();
    }
}

fn scrub_shared_infrastructure_sections(
    role: RuntimeService,
    role_cfg: &mut ZinderConfig,
    preset: DeploymentPreset,
    storage_engine: StorageEngine,
) {
    if matches!(role, RuntimeService::Explorer | RuntimeService::Cipherscan) {
        role_cfg.deployment = DeploymentSection::default();
        role_cfg.ingest_control = IngestControlSection::default();
    }
    if storage_engine == StorageEngine::Postgres {
        role_cfg.ingest_control = IngestControlSection::default();
    }
    if matches!(
        role,
        RuntimeService::Projector | RuntimeService::Materializer | RuntimeService::Cipherscan
    ) {
        let _cleared_node = std::mem::take(&mut role_cfg.node);
        let _cleared_fallbacks = std::mem::take(&mut role_cfg.node_fallbacks);
    } else if role != RuntimeService::Ingest {
        role_cfg.node.indexer_grpc_addr = None;
        let _cleared_tls = std::mem::take(&mut role_cfg.node.indexer_tls);
        for (_, fallback) in role_cfg.node_fallbacks.iter_mut() {
            fallback.indexer_grpc_addr = None;
            let _cleared_fb_tls = std::mem::take(&mut fallback.indexer_tls);
        }
    }
    if matches!(
        role,
        RuntimeService::Ingest
            | RuntimeService::Materializer
            | RuntimeService::Explorer
            | RuntimeService::Cipherscan
    ) || (role == RuntimeService::Lightwalletd && preset == DeploymentPreset::LightWallet)
    {
        role_cfg.wallet = WalletSection::default();
    }
    if role == RuntimeService::Projector {
        role_cfg.wallet.secondary_path = None;
    }
    if role == RuntimeService::Ingest {
        role_cfg.ingest_control.addr = None;
    }
    if matches!(
        role,
        RuntimeService::Projector
            | RuntimeService::Materializer
            | RuntimeService::WalletQuery
            | RuntimeService::Lightwalletd
    ) {
        role_cfg.ingest_control.listen_addr = Toggle::Defaulted;
    }
    if matches!(
        role,
        RuntimeService::Materializer | RuntimeService::WalletQuery | RuntimeService::Lightwalletd
    ) {
        role_cfg.ingest_control.checkpoint_bearer_token = None;
        role_cfg.ingest_control.checkpoint_bearer_token_path = None;
    }
}

fn scrub_storage_subfields(role: RuntimeService, role_cfg: &mut ZinderConfig) {
    match role {
        RuntimeService::Ingest => {
            role_cfg.storage.secondary_path = None;
            role_cfg.storage.postgres.read_url = None;
            role_cfg.storage.postgres.read_url_path = None;
            clear_reader_catchup_fields(&mut role_cfg.storage);
        }
        RuntimeService::Projector => {
            role_cfg.storage.materialized_views = StorageRoleSection::default();
            role_cfg.storage.postgres.write_url = None;
            role_cfg.storage.postgres.write_url_path = None;
            clear_reader_catchup_fields(&mut role_cfg.storage);
        }
        RuntimeService::Materializer => {
            role_cfg.storage.raw_blob_policy = None;
            role_cfg.storage.postgres.write_url = None;
            role_cfg.storage.postgres.write_url_path = None;
            clear_reader_catchup_fields(&mut role_cfg.storage);
        }
        RuntimeService::WalletQuery | RuntimeService::Lightwalletd => {
            role_cfg.storage.materialized_views = StorageRoleSection::default();
            role_cfg.storage.postgres.write_url = None;
            role_cfg.storage.postgres.write_url_path = None;
        }
        RuntimeService::Explorer => {
            role_cfg.storage.raw_blob_policy = None;
            if role_cfg.storage.engine != Some(StorageEngine::Postgres) {
                role_cfg.storage.serving_pair_staleness_ceiling_ms = None;
            }
            role_cfg.storage.postgres.write_url = None;
            role_cfg.storage.postgres.write_url_path = None;
        }
        RuntimeService::Cipherscan => {
            role_cfg.storage = StorageSection::default();
        }
    }
}

fn clear_reader_catchup_fields(storage: &mut StorageSection) {
    storage.secondary_catchup_interval_ms = None;
    storage.initial_catchup_timeout_ms = None;
    storage.secondary_replica_lag_threshold_chain_epochs = None;
    storage.serving_pair_staleness_ceiling_ms = None;
}

fn apply_role_overrides(
    role: RuntimeService,
    role_cfg: &mut ZinderConfig,
    wiring: &DerivedWiring,
) -> Result<(), UnifiedConfigError> {
    if matches!(
        role,
        RuntimeService::Ingest
            | RuntimeService::Projector
            | RuntimeService::WalletQuery
            | RuntimeService::Lightwalletd
    ) {
        role_cfg.deployment.preset = Some(wiring.preset);
    }
    apply_storage_overrides(role, role_cfg, wiring);
    apply_control_and_endpoint_overrides(role, role_cfg, wiring)?;
    apply_generated_token_overrides(role, role_cfg, wiring)
}

fn apply_storage_overrides(
    role: RuntimeService,
    role_cfg: &mut ZinderConfig,
    wiring: &DerivedWiring,
) {
    if role == RuntimeService::Cipherscan {
        return;
    }
    if wiring.full_blocks {
        role_cfg.storage.full_blocks = Some(true);
    }
    if wiring.storage_engine == StorageEngine::Postgres {
        return;
    }
    if let Some(dir) = &wiring.effective_data_dir {
        role_cfg.storage.data_dir = Some(dir.clone());
    }
    apply_secondary_storage_paths(role, &mut role_cfg.storage, wiring);
    if matches!(
        role,
        RuntimeService::WalletQuery | RuntimeService::Lightwalletd
    ) && wiring.preset != DeploymentPreset::LightWallet
        && let Some(role_slug) = reader_role_slug(role)
        && let Some(sec_path) = role_cfg.wallet.secondary_path.as_mut()
    {
        *sec_path = sec_path.join(role_slug);
    }
}

fn apply_secondary_storage_paths(
    role: RuntimeService,
    storage: &mut StorageSection,
    wiring: &DerivedWiring,
) {
    let Some(role_slug) = reader_role_slug(role) else {
        return;
    };
    if let Some(sec_path) = storage.secondary_path.as_mut() {
        *sec_path = sec_path.join(role_slug);
    } else if wiring.effective_data_dir.is_none()
        && let Some(base) = &wiring.secondary_base
    {
        let derived = match role {
            RuntimeService::Projector => base.join("projector"),
            RuntimeService::Materializer => derive_canonical_secondary_path(base, role_slug),
            RuntimeService::Explorer => derive_explorer_secondary_path(base),
            RuntimeService::WalletQuery | RuntimeService::Lightwalletd => {
                derive_canonical_secondary_path(base, role_slug)
            }
            RuntimeService::Ingest | RuntimeService::Cipherscan => return,
        };
        storage.secondary_path = Some(derived);
    }
}

const fn reader_role_slug(role: RuntimeService) -> Option<&'static str> {
    match role {
        RuntimeService::Projector
        | RuntimeService::Materializer
        | RuntimeService::WalletQuery
        | RuntimeService::Lightwalletd
        | RuntimeService::Explorer => Some(role.label()),
        RuntimeService::Ingest | RuntimeService::Cipherscan => None,
    }
}

fn apply_control_and_endpoint_overrides(
    role: RuntimeService,
    role_cfg: &mut ZinderConfig,
    wiring: &DerivedWiring,
) -> Result<(), UnifiedConfigError> {
    if let Some(staging) = &wiring.checkpoint_staging_root {
        match role {
            RuntimeService::Ingest => {
                role_cfg.ingest_control.checkpoint_staging_root = Some(staging.clone());
            }
            RuntimeService::Projector => {
                role_cfg.projector_control.checkpoint_staging_root = Some(staging.clone());
            }
            RuntimeService::Materializer
            | RuntimeService::WalletQuery
            | RuntimeService::Lightwalletd
            | RuntimeService::Explorer
            | RuntimeService::Cipherscan => {}
        }
    }
    if matches!(
        role,
        RuntimeService::Projector
            | RuntimeService::Materializer
            | RuntimeService::WalletQuery
            | RuntimeService::Lightwalletd
    ) && let Some(url) = &wiring.ingest_control_url
        && role_cfg.ingest_control.addr.is_none()
    {
        role_cfg.ingest_control.addr = Some(wrap_url(url.clone())?);
    }
    wire_explorer_preset_upstreams(role, role_cfg, wiring)
}

fn wire_explorer_preset_upstreams(
    role: RuntimeService,
    role_cfg: &mut ZinderConfig,
    wiring: &DerivedWiring,
) -> Result<(), UnifiedConfigError> {
    if role == RuntimeService::Explorer
        && let Some(query_addr) = wiring.query_listen_addr
        && matches!(role_cfg.explorer.wallet_query_endpoint, Toggle::Defaulted)
    {
        require_explicit_tls_upstream(
            wiring.query_tls,
            "wallet_query.tls",
            "explorer.wallet_query_endpoint",
        )?;
        let url = format!("http://{}", loopback_target(query_addr));
        role_cfg.explorer.wallet_query_endpoint = Toggle::Enabled(wrap_url(url)?);
    }
    if role == RuntimeService::Cipherscan {
        if let Some(exp_addr) = wiring.explorer_listen_addr
            && role_cfg.cipherscan.explorer_query_endpoint.is_none()
        {
            require_explicit_tls_upstream(
                wiring.explorer_tls,
                "explorer.tls",
                "cipherscan.explorer_query_endpoint",
            )?;
            role_cfg.cipherscan.explorer_query_endpoint =
                Some(wrap_url(format!("http://{}", loopback_target(exp_addr)))?);
        }
        if let Some(query_addr) = wiring.query_listen_addr
            && role_cfg.cipherscan.wallet_query_endpoint.is_none()
        {
            require_explicit_tls_upstream(
                wiring.query_tls,
                "wallet_query.tls",
                "cipherscan.wallet_query_endpoint",
            )?;
            role_cfg.cipherscan.wallet_query_endpoint =
                Some(wrap_url(format!("http://{}", loopback_target(query_addr)))?);
        }
    }
    Ok(())
}

fn require_explicit_tls_upstream(
    tls_enabled: bool,
    listener: &str,
    upstream: &str,
) -> Result<(), UnifiedConfigError> {
    if tls_enabled {
        return Err(UnifiedConfigError::Invalid(format!(
            "{upstream} must be explicit when {listener} is configured; use an HTTPS endpoint with a trusted certificate"
        )));
    }
    Ok(())
}

fn apply_generated_token_overrides(
    role: RuntimeService,
    role_cfg: &mut ZinderConfig,
    wiring: &DerivedWiring,
) -> Result<(), UnifiedConfigError> {
    if let Some(read_token) = &wiring.generated_read_token
        && matches!(
            role,
            RuntimeService::Ingest
                | RuntimeService::Projector
                | RuntimeService::Materializer
                | RuntimeService::WalletQuery
                | RuntimeService::Lightwalletd
        )
    {
        role_cfg.ingest_control.bearer_token = Some(wrap_secret(read_token.clone())?);
    }
    if let Some(checkpoint_token) = &wiring.generated_checkpoint_token
        && matches!(role, RuntimeService::Ingest | RuntimeService::Projector)
    {
        role_cfg.ingest_control.checkpoint_bearer_token =
            Some(wrap_secret(checkpoint_token.clone())?);
    }
    if let Some(projector_token) = &wiring.generated_projector_token
        && role == RuntimeService::Projector
    {
        role_cfg.projector_control.bearer_token = Some(wrap_secret(projector_token.clone())?);
    }
    Ok(())
}

fn wrap_url(raw: String) -> Result<RedactedUrl, UnifiedConfigError> {
    RedactedUrl::new(raw)
        .map_err(ConfigError::invalid)
        .map_err(UnifiedConfigError::from)
}

fn wrap_secret(raw: String) -> Result<SecretInput, UnifiedConfigError> {
    SecretInput::new(raw)
        .map_err(ConfigError::invalid)
        .map_err(UnifiedConfigError::from)
}
