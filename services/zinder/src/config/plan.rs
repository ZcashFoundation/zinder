use std::{
    net::SocketAddr,
    path::{Path, PathBuf},
};

use toml::Value as TomlValue;
use zinder_runtime::{
    ClientAddressSource, ConfigLoader, DeploymentProfile, GrpcProxyProtocol,
    ResolvedPostgresPoolSettings, StorageEngine, StorageSection, Toggle, WalletSection,
    ZinderConfig, derive_canonical_path, derive_checkpoints_path, derive_wallet_path,
    guard_optional_serving_bind, parse_socket_addr, resolve_allow_public_bind,
    resolve_ops_listen_addr, resolve_postgres_reader_storage,
    resolve_postgres_wallet_reader_storage, section_defaults::DEFAULT_DATA_DIR,
    validate_optional_data_dir,
};

use crate::{
    cli::Preset,
    healthcheck::DEFAULT_SUPERVISOR_OPS_LISTEN_ADDR,
    roles::{InternalEndpoint, RoleSection, ServiceRole},
};

use super::{
    ConfigScope, RoleLaunchSpec, SupervisionPlan, SupervisorMode, UnifiedConfigError,
    role_wiring::{RoleWiring, clear_unread_role_sections, loopback_target},
    validate::ValidatedRoleRenderings,
};

const DEFAULT_INDEX_OPS_LISTEN_ADDR: &str = "127.0.0.1:9105";
const DEFAULT_INGEST_CONTROL_ADDR: &str = "127.0.0.1:9100";
const DEFAULT_QUERY_ADDR: &str = "127.0.0.1:9102";
const DEFAULT_EXPLORER_ADDR: &str = "127.0.0.1:9068";

#[expect(
    clippy::too_many_lines,
    reason = "keeps topology resolution, single-process gating, retention checks, and role wiring auditable in one function"
)]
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
    let profile = resolve_deployment_profile(scope, &base_config);
    let storage_engine = base_config.storage.engine.unwrap_or_default();
    validate_storage_engine_topology(scope, profile, storage_engine)?;
    let explicit_control_listener =
        matches!(base_config.ingest_control.listen_addr, Toggle::Enabled(_))
            || matches!(
                base_config.projector_control.listen_addr,
                Toggle::Enabled(_)
            );
    let single_process = scope.mode == SupervisorMode::Serve
        && !scope.readers_only
        && storage_engine == StorageEngine::Rocksdb
        && !explicit_control_listener
        && matches!(
            profile,
            DeploymentProfile::LightWallet | DeploymentProfile::Wallet
        );
    let query_disabled = query_listen_disabled(&base_config);
    let query_listen_addr_explicit = base_config.query.listen_addr.is_some() && !query_disabled;
    let mut active_roles = active_roles_for(
        scope.mode,
        profile,
        scope.readers_only,
        storage_engine,
        query_disabled,
    )?;
    if single_process && profile == DeploymentProfile::Wallet && !query_listen_addr_explicit {
        // Eliminate the loopback zinder-query daemon and hop unless explicitly requested.
        active_roles.retain(|role| *role != ServiceRole::Query);
    } else if single_process
        && profile == DeploymentProfile::LightWallet
        && query_listen_addr_explicit
    {
        // Keep a canonical-only Query config role when explicitly requested on light-wallet.
        active_roles.push(ServiceRole::Query);
    }
    validate_combined_query_listener(&base_config, &active_roles)?;
    let epoch_pin_retention_seconds = base_config
        .query
        .epoch_pin_retention_seconds
        .unwrap_or(zinder_runtime::DEFAULT_EPOCH_PIN_RETENTION_SECONDS);
    let serving_pair_staleness_ceiling = base_config
        .storage
        .resolve_serving_pair_staleness_ceiling()?;
    if active_roles.contains(&ServiceRole::Ingest) {
        let retention = zinder_runtime::resolve_retention(base_config.retention)?;
        let epoch_pin_retention = std::time::Duration::from_secs(epoch_pin_retention_seconds);
        zinder_runtime::validate_chain_event_retention_covers_serving_window(
            retention,
            serving_pair_staleness_ceiling,
            epoch_pin_retention,
        )?;
    }
    let wiring = derive_wiring(
        scope,
        &base_config,
        profile,
        effective_data_dir.clone(),
        &active_roles,
    )?;

    let roles = active_roles
        .iter()
        .map(|&role| build_role_spec(role, &active_roles, &base_config, &wiring))
        .collect::<Result<Vec<_>, _>>()?;
    if single_process && profile == DeploymentProfile::Wallet && !query_listen_addr_explicit {
        validate_omitted_query_section(
            scope,
            &base_config,
            profile,
            effective_data_dir,
            &active_roles,
        )?;
    }

    Ok(SupervisionPlan {
        mode: scope.mode,
        profile,
        network: wiring.network,
        storage_engine: wiring.storage_engine,
        postgres_reader_pool: wiring.postgres_reader_pool,
        postgres_wallet_reader_pool: wiring.postgres_wallet_reader_pool,
        ops_listen_addr: wiring.ops_listen_addr,
        full_blocks: wiring.full_blocks,
        canonical_path: wiring.canonical_path,
        wallet_path: wiring.wallet_path,
        ingest_control_addr: wiring.ingest_control_addr,
        query_listen_addr: wiring.query_listen_addr,
        explorer_listen_addr: wiring.explorer_listen_addr,
        roles,
        single_process,
        query_listen_addr_explicit,
        epoch_pin_retention_seconds,
        serving_pair_staleness_ceiling,
        readers_only: scope.readers_only,
        redacted_sections: ValidatedRoleRenderings::default(),
    })
}

/// Validates explicit `[query]` / `[query.tls]` fields even when single-process
/// `wallet` omits the default loopback `zinder-query` daemon.
fn validate_omitted_query_section(
    scope: &ConfigScope,
    base_config: &ZinderConfig,
    profile: DeploymentProfile,
    effective_data_dir: Option<PathBuf>,
    active_roles: &[ServiceRole],
) -> Result<(), UnifiedConfigError> {
    if base_config.query == zinder_runtime::QuerySection::default() {
        return Ok(());
    }
    let mut validation_roles = active_roles.to_vec();
    validation_roles.push(ServiceRole::Query);
    let validation_wiring = derive_wiring(
        scope,
        base_config,
        profile,
        effective_data_dir,
        &validation_roles,
    )?;
    let spec = build_role_spec(
        ServiceRole::Query,
        &validation_roles,
        base_config,
        &validation_wiring,
    )?;
    let validate = spec.role.definition().config.validate;
    validate(spec.validation_config).map_err(|detail| UnifiedConfigError::RoleValidation {
        role: spec.role.label(),
        detail,
    })?;
    Ok(())
}

/// Whether the plan launches a role that serves `endpoint` and another that
/// calls it. No role calls the endpoint it serves.
fn wires_internal_endpoint(active_roles: &[ServiceRole], endpoint: InternalEndpoint) -> bool {
    let served = active_roles
        .iter()
        .any(|role| role.definition().config.serves == Some(endpoint));
    served
        && active_roles
            .iter()
            .any(|role| role.definition().config.calls.contains(&endpoint))
}

/// Whether a role the plan launches reads `section`.
fn reads_section(active_roles: &[ServiceRole], section: RoleSection) -> bool {
    active_roles
        .iter()
        .any(|role| role.definition().config.sections.contains(&section))
}

/// Refuses native index listener settings that the Explorer and Cipherscan
/// cannot satisfy when they call the listener the plan launches beside them.
fn validate_combined_query_listener(
    config: &ZinderConfig,
    active_roles: &[ServiceRole],
) -> Result<(), UnifiedConfigError> {
    if !wires_internal_endpoint(active_roles, InternalEndpoint::WalletQuery) {
        return Ok(());
    }
    if config
        .query
        .tls
        .as_ref()
        .is_some_and(|tls| tls.client_ca_path.is_some() || tls.client_ca_pem.is_some())
    {
        return Err(UnifiedConfigError::Invalid(
            "query.tls.client_ca_path and query.tls.client_ca_pem are unsupported in the combined explorer preset.              Explorer and Cipherscan cannot present a TLS client certificate. Run the roles separately              and point their ChainIndex upstreams at a proxy that presents a client certificate."
                .to_owned(),
        ));
    }
    // An invalid allowlist fails the query role's own validation instead.
    if GrpcProxyProtocol::resolve(
        config.query.proxy_protocol_trusted_cidrs.as_deref(),
        ClientAddressSource::Connection,
    )
    .is_ok_and(|proxy_protocol| proxy_protocol.is_enabled())
    {
        return Err(UnifiedConfigError::Invalid(
            "query.proxy_protocol_trusted_cidrs is incompatible with the combined explorer preset. Remove the query setting and unset ZINDER_QUERY__PROXY_PROTOCOL_TRUSTED_CIDRS, or run the roles separately with both wallet_query_endpoint settings pointing to a proxy that sends a PROXY preface."
                .to_owned(),
        ));
    }
    Ok(())
}

/// The preset a scope deploys: its `--preset`, else `deployment.preset`,
/// else `wallet`.
pub(crate) fn resolve_deployment_profile(
    scope: &ConfigScope,
    config: &ZinderConfig,
) -> DeploymentProfile {
    scope
        .preset
        .map(Preset::deployment_profile)
        .or(config.deployment.preset)
        .unwrap_or(DeploymentProfile::Wallet)
}

/// Whether a PostgreSQL deployment of `profile` keeps a wallet store.
///
/// Only the `wallet` profile does: it alone runs the projector on
/// PostgreSQL and reads the wallet schema. Every other profile leaves
/// `wallet.postgres.*` unused, so nothing resolves or connects to it.
pub(crate) fn keeps_postgres_wallet(profile: DeploymentProfile) -> bool {
    profile == DeploymentProfile::Wallet
}

pub(crate) fn load_combined_config(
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
    _profile: DeploymentProfile,
    storage_engine: StorageEngine,
) -> Result<(), UnifiedConfigError> {
    if storage_engine != StorageEngine::Postgres {
        return Ok(());
    }
    if scope.mode == SupervisorMode::Serve && !scope.readers_only {
        return Err(UnifiedConfigError::Invalid(
            "storage.engine = \"postgres\" requires separated writer (`zinder index`) and reader (`zinder serve --readers-only`) topologies"
                .to_owned(),
        ));
    }
    Ok(())
}

fn query_listen_disabled(config: &ZinderConfig) -> bool {
    config
        .query
        .listen_addr
        .as_deref()
        .is_some_and(|raw| raw.eq_ignore_ascii_case("none"))
}

fn postgres_active_roles_for(
    mode: SupervisorMode,
    profile: DeploymentProfile,
    disable_query_listener: bool,
) -> Result<Vec<ServiceRole>, UnifiedConfigError> {
    match (mode, profile) {
        (SupervisorMode::Index, DeploymentProfile::LightWallet | DeploymentProfile::Explorer) => {
            Ok(vec![ServiceRole::Ingest])
        }
        (SupervisorMode::Index, DeploymentProfile::Wallet) => {
            Ok(vec![ServiceRole::Ingest, ServiceRole::Projector])
        }
        (SupervisorMode::Serve, DeploymentProfile::LightWallet | DeploymentProfile::Wallet) => {
            if disable_query_listener {
                Ok(vec![ServiceRole::CompatLightwalletd])
            } else {
                Ok(vec![ServiceRole::Query, ServiceRole::CompatLightwalletd])
            }
        }
        (SupervisorMode::Serve, DeploymentProfile::Explorer) => Ok(vec![ServiceRole::Explorer]),
        _ => Err(UnifiedConfigError::Invalid(format!(
            "storage.engine = \"postgres\" does not support preset `{}` in this mode",
            profile.as_str()
        ))),
    }
}

fn active_roles_for(
    mode: SupervisorMode,
    profile: DeploymentProfile,
    readers_only: bool,
    storage_engine: StorageEngine,
    disable_query_listener: bool,
) -> Result<Vec<ServiceRole>, UnifiedConfigError> {
    if disable_query_listener
        && profile == DeploymentProfile::Explorer
        && mode == SupervisorMode::Serve
    {
        return Err(UnifiedConfigError::Invalid(
            "query.listen_addr cannot be disabled (`none`) in the explorer preset because explorer and cipherscan require the native wallet query listener"
                .to_owned(),
        ));
    }
    if storage_engine == StorageEngine::Postgres {
        return postgres_active_roles_for(mode, profile, disable_query_listener);
    }
    if mode == SupervisorMode::Index {
        return match profile {
            DeploymentProfile::LightWallet => Ok(vec![ServiceRole::Ingest]),
            DeploymentProfile::Wallet => Ok(vec![ServiceRole::Ingest, ServiceRole::Projector]),
            DeploymentProfile::Explorer => Ok(vec![
                ServiceRole::Ingest,
                ServiceRole::Materializer,
                ServiceRole::Projector,
            ]),
            _ => Err(UnifiedConfigError::Invalid(format!(
                "unsupported deployment profile `{}`",
                profile.as_str()
            ))),
        };
    }
    let mut roles = Vec::new();
    match profile {
        DeploymentProfile::LightWallet => {
            if !readers_only {
                roles.push(ServiceRole::Ingest);
            }
            roles.push(ServiceRole::CompatLightwalletd);
        }
        DeploymentProfile::Wallet => {
            if !readers_only {
                roles.push(ServiceRole::Ingest);
                roles.push(ServiceRole::Projector);
            }
            if !disable_query_listener {
                roles.push(ServiceRole::Query);
            }
            roles.push(ServiceRole::CompatLightwalletd);
        }
        DeploymentProfile::Explorer => {
            if !readers_only {
                roles.push(ServiceRole::Ingest);
                roles.push(ServiceRole::Materializer);
                roles.push(ServiceRole::Projector);
            }
            // The Explorer waits for Query's listener, so the compatibility
            // reader starts first and does not wait with it.
            roles.push(ServiceRole::CompatLightwalletd);
            roles.push(ServiceRole::Query);
            roles.push(ServiceRole::Explorer);
            roles.push(ServiceRole::CompatCipherscan);
        }
        _ => {
            return Err(UnifiedConfigError::Invalid(format!(
                "unsupported deployment profile `{}`",
                profile.as_str()
            )));
        }
    }
    Ok(roles)
}

struct StorageControlWiring {
    postgres_reader_pool: Option<ResolvedPostgresPoolSettings>,
    postgres_wallet_reader_pool: Option<ResolvedPostgresPoolSettings>,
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
    profile: DeploymentProfile,
    effective_data_dir: Option<&Path>,
    co_supervised: bool,
) -> Result<StorageControlWiring, UnifiedConfigError> {
    if base.storage.engine.unwrap_or_default() == StorageEngine::Postgres {
        let postgres_reader_pool = (scope.mode == SupervisorMode::Serve)
            .then(|| resolve_postgres_reader_storage(&base.storage.postgres))
            .transpose()?;
        let postgres_wallet_reader_pool = (scope.mode == SupervisorMode::Serve
            && keeps_postgres_wallet(profile))
        .then(|| {
            resolve_postgres_wallet_reader_storage(&base.storage.postgres, &base.wallet.postgres)
        })
        .transpose()?;
        return Ok(StorageControlWiring {
            postgres_reader_pool,
            postgres_wallet_reader_pool,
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
    let wallet_path = resolve_wallet_primary(profile, &base.wallet, effective_data_dir);
    let secondary_base = resolve_secondary_base(&base.storage, effective_data_dir, &canonical_path);
    let checkpoint_staging_root = resolve_checkpoint_staging_root(base, effective_data_dir);
    let (ingest_control_addr, ingest_control_url) =
        resolve_ingest_control_wiring(base, co_supervised)?;
    let (generated_read_token, generated_checkpoint_token) =
        generate_internal_tokens(base, co_supervised)?;
    Ok(StorageControlWiring {
        postgres_reader_pool: None,
        postgres_wallet_reader_pool: None,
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
    profile: DeploymentProfile,
    effective_data_dir: Option<PathBuf>,
    active_roles: &[ServiceRole],
) -> Result<RoleWiring, UnifiedConfigError> {
    let network = base.network.clone().resolve()?;
    let ops_listen_addr = resolve_ops_listen_addr(base.ops)?;
    let allow_public_bind = resolve_allow_public_bind(base.security)?;
    guard_optional_serving_bind("ops.listen_addr", ops_listen_addr, allow_public_bind)?;
    let full_blocks = scope.full_blocks || base.storage.full_blocks == Some(true);
    let storage_engine = base.storage.engine.unwrap_or_default();
    let sc = derive_storage_control_wiring(
        scope,
        base,
        profile,
        effective_data_dir.as_deref(),
        wires_internal_endpoint(active_roles, InternalEndpoint::IngestControl),
    )?;
    let generated_projector_token = generate_projector_control_token(
        base,
        storage_engine != StorageEngine::Postgres
            && reads_section(active_roles, RoleSection::ProjectorControl),
    )?;
    let (query_listen_addr, explorer_listen_addr) = resolve_explorer_endpoints(base, active_roles)?;

    Ok(RoleWiring {
        profile,
        network,
        storage_engine,
        postgres_reader_pool: sc.postgres_reader_pool,
        postgres_wallet_reader_pool: sc.postgres_wallet_reader_pool,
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
        query_tls: base.query.tls.is_some(),
        compat_reorg_window_blocks: base.lightwalletd.reorg_window_blocks,
        explorer_tls: base.explorer_query.tls.is_some(),
        explorer_listen_addr,
        generated_read_token: sc.generated_read_token,
        generated_checkpoint_token: sc.generated_checkpoint_token,
        generated_projector_token,
    })
}

pub(crate) fn resolve_canonical_primary(
    storage: &StorageSection,
    data_dir: Option<&Path>,
) -> PathBuf {
    storage.path.clone().unwrap_or_else(|| {
        let root = data_dir.unwrap_or_else(|| Path::new(DEFAULT_DATA_DIR));
        derive_canonical_path(root)
    })
}

pub(crate) fn resolve_wallet_primary(
    profile: DeploymentProfile,
    wallet: &WalletSection,
    data_dir: Option<&Path>,
) -> Option<PathBuf> {
    if profile == DeploymentProfile::LightWallet {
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
    active_roles: &[ServiceRole],
) -> Result<(Option<SocketAddr>, Option<SocketAddr>), UnifiedConfigError> {
    let query_addr = if wires_internal_endpoint(active_roles, InternalEndpoint::WalletQuery) {
        let raw = base
            .query
            .listen_addr
            .as_deref()
            .unwrap_or(DEFAULT_QUERY_ADDR);
        Some(parse_socket_addr("query.listen_addr", raw)?)
    } else {
        None
    };
    let explorer_addr = if wires_internal_endpoint(active_roles, InternalEndpoint::ExplorerQuery) {
        let raw = base
            .explorer_query
            .listen_addr
            .as_deref()
            .unwrap_or(DEFAULT_EXPLORER_ADDR);
        Some(parse_socket_addr("explorer_query.listen_addr", raw)?)
    } else {
        None
    };
    Ok((query_addr, explorer_addr))
}

fn build_role_spec(
    role: ServiceRole,
    launched: &[ServiceRole],
    base: &ZinderConfig,
    wiring: &RoleWiring,
) -> Result<RoleLaunchSpec, UnifiedConfigError> {
    let row = role.definition().config;
    let mut role_cfg = base.clone();
    role_cfg.ops.listen_addr = Toggle::Disabled;
    clear_unread_role_sections(&mut role_cfg, row.sections);
    (row.fit)(&mut role_cfg, wiring)?;

    let validation_config = role_cfg.clone();
    let (non_secret, secret_env) = role_cfg.extract_secrets_for_launch();
    let non_secret_toml = render_non_secret_toml(&non_secret)?;

    Ok(RoleLaunchSpec {
        role,
        non_secret_toml,
        secret_env,
        failure_scope: role.failure_scope(launched),
        required_for_readyz: role.required_for_readyz(launched),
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

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn postgres_active_roles_launch_projector_in_index_and_readers_in_serve()
    -> Result<(), UnifiedConfigError> {
        let index_roles = active_roles_for(
            SupervisorMode::Index,
            DeploymentProfile::Wallet,
            false,
            StorageEngine::Postgres,
            false,
        )?;
        assert_eq!(
            index_roles,
            vec![ServiceRole::Ingest, ServiceRole::Projector]
        );

        let serve_roles = active_roles_for(
            SupervisorMode::Serve,
            DeploymentProfile::Wallet,
            true,
            StorageEngine::Postgres,
            false,
        )?;
        assert_eq!(
            serve_roles,
            vec![ServiceRole::Query, ServiceRole::CompatLightwalletd]
        );
        Ok(())
    }

    #[test]
    fn query_listener_none_omits_query_role_only_outside_explorer() -> Result<(), UnifiedConfigError>
    {
        let wallet_default = active_roles_for(
            SupervisorMode::Serve,
            DeploymentProfile::Wallet,
            false,
            StorageEngine::Rocksdb,
            false,
        )?;
        assert_eq!(
            wallet_default,
            vec![
                ServiceRole::Ingest,
                ServiceRole::Projector,
                ServiceRole::Query,
                ServiceRole::CompatLightwalletd,
            ]
        );

        let wallet_disabled = active_roles_for(
            SupervisorMode::Serve,
            DeploymentProfile::Wallet,
            false,
            StorageEngine::Rocksdb,
            true,
        )?;
        assert_eq!(
            wallet_disabled,
            vec![
                ServiceRole::Ingest,
                ServiceRole::Projector,
                ServiceRole::CompatLightwalletd,
            ]
        );

        let postgres_disabled = active_roles_for(
            SupervisorMode::Serve,
            DeploymentProfile::Wallet,
            true,
            StorageEngine::Postgres,
            true,
        )?;
        assert_eq!(postgres_disabled, vec![ServiceRole::CompatLightwalletd]);

        let explorer_refused = active_roles_for(
            SupervisorMode::Serve,
            DeploymentProfile::Explorer,
            false,
            StorageEngine::Rocksdb,
            true,
        );
        assert!(explorer_refused.is_err());
        Ok(())
    }

    #[test]
    fn query_listen_disabled_recognizes_none_case_insensitively() {
        let mut config = ZinderConfig::default();
        assert!(!query_listen_disabled(&config));
        config.query.listen_addr = Some("127.0.0.1:9102".to_owned());
        assert!(!query_listen_disabled(&config));
        config.query.listen_addr = Some("none".to_owned());
        assert!(query_listen_disabled(&config));
        config.query.listen_addr = Some("NONE".to_owned());
        assert!(query_listen_disabled(&config));
    }
}
