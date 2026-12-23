//! How each role's configuration is cut from the shared configuration.
//!
//! The launch plan clones the shared configuration once per role and clears
//! every role section the role does not read ([`clear_unread_role_sections`]).
//! It then calls the function the role's row in the role table names
//! ([`crate::roles::RoleConfig`]), which drops the shared fields the role
//! must not see and adds the wiring the plan derived for it.

use std::{
    net::{IpAddr, Ipv4Addr, Ipv6Addr, SocketAddr},
    path::{Path, PathBuf},
};

use zinder_core::Network;
use zinder_runtime::{
    CipherscanSection, CompatSection, ConfigError, DeploymentProfile, DeploymentSection,
    ExplorerSection, IngestControlSection, IngestSection, MaterializerSection,
    ProjectorControlSection, ProjectorSection, QuerySection, RedactedUrl,
    ResolvedPostgresPoolSettings, RetentionSection, SecretInput, StorageEngine, StorageRoleSection,
    StorageSection, Toggle, WalletSection, ZinderConfig, derive_canonical_secondary_path,
    derive_explorer_secondary_path,
};

use super::UnifiedConfigError;
use crate::roles::{RoleSection, ServiceRole};

/// What a launch plan derives once for all of its roles.
pub(crate) struct RoleWiring {
    pub(super) profile: DeploymentProfile,
    pub(super) network: Network,
    pub(super) storage_engine: StorageEngine,
    pub(super) postgres_reader_pool: Option<ResolvedPostgresPoolSettings>,
    pub(super) postgres_wallet_reader_pool: Option<ResolvedPostgresPoolSettings>,
    pub(super) ops_listen_addr: Option<SocketAddr>,
    pub(super) full_blocks: bool,
    pub(super) effective_data_dir: Option<PathBuf>,
    pub(super) canonical_path: PathBuf,
    pub(super) wallet_path: Option<PathBuf>,
    pub(super) secondary_base: Option<PathBuf>,
    pub(super) checkpoint_staging_root: Option<PathBuf>,
    pub(super) ingest_control_addr: Option<SocketAddr>,
    pub(super) ingest_control_url: Option<String>,
    pub(super) query_listen_addr: Option<SocketAddr>,
    pub(super) query_tls: bool,
    /// `lightwalletd.reorg_window_blocks`, which a `light-wallet` query shares
    /// because both readers open the same store.
    pub(super) compat_reorg_window_blocks: Option<u32>,
    pub(super) explorer_tls: bool,
    pub(super) explorer_listen_addr: Option<SocketAddr>,
    pub(super) generated_read_token: Option<String>,
    pub(super) generated_checkpoint_token: Option<String>,
    pub(super) generated_projector_token: Option<String>,
}

/// Resets every role section that `read` does not list.
pub(super) fn clear_unread_role_sections(config: &mut ZinderConfig, read: &[RoleSection]) {
    for section in RoleSection::ALL {
        if read.contains(&section) {
            continue;
        }
        match section {
            RoleSection::Ingest => {
                config.ingest = IngestSection::default();
                // Readers learn proof support from the store they open.
                config.storage.light_client_proofs = None;
            }
            RoleSection::Retention => config.retention = RetentionSection::default(),
            RoleSection::Materializer => {
                config.explorer_materializer = MaterializerSection::default();
            }
            RoleSection::Projector => config.wallet_projector = ProjectorSection::default(),
            RoleSection::ProjectorControl => {
                config.projector_control = ProjectorControlSection::default();
            }
            RoleSection::Query => config.query = QuerySection::default(),
            RoleSection::Compat => config.lightwalletd = CompatSection::default(),
            RoleSection::Explorer => config.explorer_query = ExplorerSection::default(),
            RoleSection::Cipherscan => config.cipherscan = CipherscanSection::default(),
        }
    }
}

/// The canonical writer: the node, the canonical primary, and the
/// `IngestControl` server.
pub(crate) fn ingest(
    config: &mut ZinderConfig,
    wiring: &RoleWiring,
) -> Result<(), UnifiedConfigError> {
    config.wallet = WalletSection::default();
    config.deployment.preset = Some(wiring.profile);
    let storage = &mut config.storage;
    storage.secondary_path = None;
    storage.postgres.read_url = None;
    storage.postgres.read_url_path = None;
    clear_reader_catchup_fields(storage);
    apply_storage_wiring(storage, wiring);

    let control = &mut config.ingest_control;
    if wiring.storage_engine == StorageEngine::Postgres {
        *control = IngestControlSection::default();
    }
    control.addr = None;
    if let Some(staging) = &wiring.checkpoint_staging_root {
        control.checkpoint_staging_root = Some(staging.clone());
    }
    grant_read_token(control, wiring)?;
    grant_checkpoint_token(control, wiring)
}

/// The wallet projection writer: a canonical secondary, the wallet primary,
/// and checkpoints through both control endpoints.
pub(crate) fn projector(
    config: &mut ZinderConfig,
    wiring: &RoleWiring,
) -> Result<(), UnifiedConfigError> {
    drop_node(config);
    config.wallet.secondary_path = None;
    config.wallet.postgres.read_url = None;
    config.wallet.postgres.read_url_path = None;
    config.deployment.preset = Some(wiring.profile);
    let storage = &mut config.storage;
    storage.materialized_views = StorageRoleSection::default();
    storage.postgres.writer_id = None;
    let wallet_has_write = config.wallet.postgres.write_url.is_some()
        || config.wallet.postgres.write_url_path.is_some();
    let canonical_has_read =
        storage.postgres.read_url.is_some() || storage.postgres.read_url_path.is_some();
    if wiring.storage_engine != StorageEngine::Postgres || (wallet_has_write && canonical_has_read)
    {
        clear_postgres_write_url(storage);
    }
    if wiring.storage_engine == StorageEngine::Postgres {
        storage.initial_catchup_timeout_ms = None;
        storage.secondary_replica_lag_threshold_chain_epochs = None;
        storage.serving_pair_staleness_ceiling_ms = None;
    } else {
        clear_reader_catchup_fields(storage);
    }
    if apply_storage_wiring(storage, wiring) {
        let slug = ServiceRole::Projector.label();
        place_canonical_secondary(storage, wiring, slug, |base| base.join(slug));
    }
    call_ingest_control(&mut config.ingest_control, wiring, true)?;

    if wiring.storage_engine != StorageEngine::Postgres {
        let control = &mut config.projector_control;
        if let Some(staging) = &wiring.checkpoint_staging_root {
            control.checkpoint_staging_root = Some(staging.clone());
        }
        if let Some(token) = &wiring.generated_projector_token {
            control.bearer_token = Some(wrap_secret(token.clone())?);
        }
    }
    Ok(())
}

/// The Explorer view writer: a canonical secondary and the view store.
pub(crate) fn materializer(
    config: &mut ZinderConfig,
    wiring: &RoleWiring,
) -> Result<(), UnifiedConfigError> {
    drop_node(config);
    config.wallet = WalletSection::default();
    let storage = &mut config.storage;
    storage.raw_blob_policy = None;
    clear_postgres_write_url(storage);
    clear_reader_catchup_fields(storage);
    if apply_storage_wiring(storage, wiring) {
        let slug = ServiceRole::Materializer.label();
        place_canonical_secondary(storage, wiring, slug, |base| {
            derive_canonical_secondary_path(base, slug)
        });
    }
    call_ingest_control(&mut config.ingest_control, wiring, false)
}

/// The native index reader, which serves `ChainIndex` and `WalletIndex`.
pub(crate) fn query(
    config: &mut ZinderConfig,
    wiring: &RoleWiring,
) -> Result<(), UnifiedConfigError> {
    fit_wallet_reader(config, wiring, ServiceRole::Query.label())?;
    if wiring.profile == DeploymentProfile::LightWallet {
        config.wallet = WalletSection::default();
        config.query.reorg_window_blocks = config
            .query
            .reorg_window_blocks
            .or(wiring.compat_reorg_window_blocks);
        // Clear the preset marker only on single-process RocksDB light-wallet so
        // zinder-query admits an explicit canonical-only native listener without
        // affecting PostgreSQL profiles.
        if wiring.storage_engine == StorageEngine::Rocksdb {
            config.deployment.preset = None;
        }
    }
    Ok(())
}

/// The lightwalletd-compatible reader, which reads no wallet store in the
/// `light-wallet` profile.
pub(crate) fn compat_lightwalletd(
    config: &mut ZinderConfig,
    wiring: &RoleWiring,
) -> Result<(), UnifiedConfigError> {
    if wiring.profile == DeploymentProfile::LightWallet {
        config.wallet = WalletSection::default();
    }
    fit_wallet_reader(config, wiring, ServiceRole::CompatLightwalletd.label())
}

/// The `ExplorerQuery` reader: a canonical secondary, the view store, and
/// the plan's native index listener.
pub(crate) fn explorer(
    config: &mut ZinderConfig,
    wiring: &RoleWiring,
) -> Result<(), UnifiedConfigError> {
    config.deployment = DeploymentSection::default();
    config.ingest_control = IngestControlSection::default();
    keep_node_json_rpc_only(config);
    config.wallet = WalletSection::default();
    let storage = &mut config.storage;
    storage.raw_blob_policy = None;
    if wiring.storage_engine != StorageEngine::Postgres {
        storage.serving_pair_staleness_ceiling_ms = None;
    }
    clear_postgres_write_url(storage);
    if apply_storage_wiring(storage, wiring) {
        place_canonical_secondary(
            storage,
            wiring,
            ServiceRole::Explorer.label(),
            derive_explorer_secondary_path,
        );
    }

    if let Some(query_addr) = wiring.query_listen_addr
        && matches!(
            config.explorer_query.wallet_query_endpoint,
            Toggle::Defaulted
        )
    {
        require_explicit_tls_upstream(
            wiring.query_tls,
            "query.tls",
            "explorer_query.wallet_query_endpoint",
        )?;
        config.explorer_query.wallet_query_endpoint = Toggle::Enabled(loopback_url(query_addr)?);
    }
    Ok(())
}

/// The Cipherscan adapter, which reads no store and reaches the chain only
/// through the plan's `ExplorerQuery` and native index listeners.
pub(crate) fn compat_cipherscan(
    config: &mut ZinderConfig,
    wiring: &RoleWiring,
) -> Result<(), UnifiedConfigError> {
    config.deployment = DeploymentSection::default();
    config.ingest_control = IngestControlSection::default();
    drop_node(config);
    config.wallet = WalletSection::default();
    config.storage = StorageSection::default();

    let cipherscan = &mut config.cipherscan;
    if let Some(explorer_addr) = wiring.explorer_listen_addr
        && cipherscan.explorer_query_endpoint.is_none()
    {
        require_explicit_tls_upstream(
            wiring.explorer_tls,
            "explorer_query.tls",
            "cipherscan.explorer_query_endpoint",
        )?;
        cipherscan.explorer_query_endpoint = Some(loopback_url(explorer_addr)?);
    }
    if let Some(query_addr) = wiring.query_listen_addr
        && cipherscan.wallet_query_endpoint.is_none()
    {
        require_explicit_tls_upstream(
            wiring.query_tls,
            "query.tls",
            "cipherscan.wallet_query_endpoint",
        )?;
        cipherscan.wallet_query_endpoint = Some(loopback_url(query_addr)?);
    }
    Ok(())
}

/// A wallet-serving reader: the node's JSON-RPC, a canonical secondary, a
/// wallet secondary of its own, and `IngestControl`.
fn fit_wallet_reader(
    config: &mut ZinderConfig,
    wiring: &RoleWiring,
    slug: &str,
) -> Result<(), UnifiedConfigError> {
    keep_node_json_rpc_only(config);
    config.deployment.preset = Some(wiring.profile);
    config.wallet.postgres.write_url = None;
    config.wallet.postgres.write_url_path = None;
    config.wallet.postgres.writer_id = None;
    let storage = &mut config.storage;
    storage.materialized_views = StorageRoleSection::default();
    clear_postgres_write_url(storage);
    if apply_storage_wiring(storage, wiring) {
        place_canonical_secondary(storage, wiring, slug, |base| {
            derive_canonical_secondary_path(base, slug)
        });
        if wiring.profile != DeploymentProfile::LightWallet
            && let Some(wallet_secondary) = config.wallet.secondary_path.as_mut()
        {
            *wallet_secondary = wallet_secondary.join(slug);
        }
    }
    call_ingest_control(&mut config.ingest_control, wiring, false)
}

/// Applies the plan's block retention and, on `RocksDB`, its data directory.
/// Returns whether the role's stores live in local directories, which the
/// role then places.
fn apply_storage_wiring(storage: &mut StorageSection, wiring: &RoleWiring) -> bool {
    if wiring.full_blocks {
        storage.full_blocks = Some(true);
    }
    // No runtime role receives the schema owner's credentials.
    storage.postgres.migrate_url = None;
    storage.postgres.migrate_url_path = None;
    if wiring.storage_engine == StorageEngine::Postgres {
        return false;
    }
    if let Some(dir) = &wiring.effective_data_dir {
        storage.data_dir = Some(dir.clone());
    }
    true
}

/// Gives the role a canonical secondary directory of its own.
///
/// That is a subdirectory named `slug` of a configured secondary path, or,
/// without a data directory, the path `derive` places under the plan's
/// secondary base. With a data directory, the role derives the path itself.
fn place_canonical_secondary(
    storage: &mut StorageSection,
    wiring: &RoleWiring,
    slug: &str,
    derive: impl FnOnce(&Path) -> PathBuf,
) {
    if let Some(secondary) = storage.secondary_path.as_mut() {
        *secondary = secondary.join(slug);
    } else if wiring.effective_data_dir.is_none()
        && let Some(base) = &wiring.secondary_base
    {
        storage.secondary_path = Some(derive(base));
    }
}

/// Connects a role to the plan's `IngestControl` server. Only a role that
/// `fetches_checkpoints` keeps the checkpoint bearer token.
fn call_ingest_control(
    control: &mut IngestControlSection,
    wiring: &RoleWiring,
    fetches_checkpoints: bool,
) -> Result<(), UnifiedConfigError> {
    if wiring.storage_engine == StorageEngine::Postgres {
        *control = IngestControlSection::default();
    }
    control.listen_addr = Toggle::Defaulted;
    if !fetches_checkpoints {
        control.checkpoint_bearer_token = None;
        control.checkpoint_bearer_token_path = None;
    }
    if let Some(url) = &wiring.ingest_control_url
        && control.addr.is_none()
    {
        control.addr = Some(wrap_url(url.clone())?);
    }
    grant_read_token(control, wiring)?;
    if fetches_checkpoints {
        grant_checkpoint_token(control, wiring)?;
    }
    Ok(())
}

fn grant_read_token(
    control: &mut IngestControlSection,
    wiring: &RoleWiring,
) -> Result<(), UnifiedConfigError> {
    if let Some(token) = &wiring.generated_read_token {
        control.bearer_token = Some(wrap_secret(token.clone())?);
    }
    Ok(())
}

fn grant_checkpoint_token(
    control: &mut IngestControlSection,
    wiring: &RoleWiring,
) -> Result<(), UnifiedConfigError> {
    if let Some(token) = &wiring.generated_checkpoint_token {
        control.checkpoint_bearer_token = Some(wrap_secret(token.clone())?);
    }
    Ok(())
}

fn drop_node(config: &mut ZinderConfig) {
    let _cleared_node = std::mem::take(&mut config.node);
    let _cleared_fallbacks = std::mem::take(&mut config.node_fallbacks);
}

/// Keeps the node's JSON-RPC endpoints and drops its indexer gRPC ones,
/// which only the canonical writer reads.
fn keep_node_json_rpc_only(config: &mut ZinderConfig) {
    config.node.indexer_grpc_addr = None;
    let _cleared_tls = std::mem::take(&mut config.node.indexer_tls);
    for (_, fallback) in config.node_fallbacks.iter_mut() {
        fallback.indexer_grpc_addr = None;
        let _cleared_fallback_tls = std::mem::take(&mut fallback.indexer_tls);
    }
}

fn clear_postgres_write_url(storage: &mut StorageSection) {
    storage.postgres.write_url = None;
    storage.postgres.write_url_path = None;
    storage.postgres.writer_id = None;
}

fn clear_reader_catchup_fields(storage: &mut StorageSection) {
    storage.secondary_catchup_interval_ms = None;
    storage.initial_catchup_timeout_ms = None;
    storage.secondary_replica_lag_threshold_chain_epochs = None;
    storage.serving_pair_staleness_ceiling_ms = None;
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

/// Returns the address a co-supervised role dials to reach `addr`.
pub(super) const fn loopback_target(addr: SocketAddr) -> SocketAddr {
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

fn loopback_url(addr: SocketAddr) -> Result<RedactedUrl, UnifiedConfigError> {
    wrap_url(format!("http://{}", loopback_target(addr)))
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

#[cfg(test)]
mod tests {
    use super::*;

    fn postgres_wiring(profile: DeploymentProfile) -> RoleWiring {
        RoleWiring {
            profile,
            network: Network::ZcashRegtest,
            storage_engine: StorageEngine::Postgres,
            postgres_reader_pool: None,
            postgres_wallet_reader_pool: None,
            ops_listen_addr: None,
            full_blocks: false,
            effective_data_dir: None,
            canonical_path: PathBuf::new(),
            wallet_path: None,
            secondary_base: None,
            checkpoint_staging_root: None,
            ingest_control_addr: None,
            ingest_control_url: None,
            query_listen_addr: None,
            query_tls: false,
            compat_reorg_window_blocks: None,
            explorer_tls: false,
            explorer_listen_addr: None,
            generated_read_token: None,
            generated_checkpoint_token: None,
            generated_projector_token: None,
        }
    }

    #[test]
    fn postgres_projector_wiring_preserves_reused_write_url_and_clears_canonical_writer_id()
    -> Result<(), Box<dyn std::error::Error>> {
        let mut config = ZinderConfig::default();
        config.storage.engine = Some(StorageEngine::Postgres);
        config.storage.secondary_catchup_interval_ms = Some(150);
        config.storage.postgres.read_url = Some(SecretInput::new(
            "postgres://canon_ro@127.0.0.1:5432/zinder",
        )?);
        config.storage.postgres.write_url = Some(SecretInput::new(
            "postgres://shared_rw@127.0.0.1:5432/zinder",
        )?);
        config.storage.postgres.writer_id = Some("ingest-slot-1".to_owned());
        config.wallet.postgres.read_url = Some(SecretInput::new(
            "postgres://wallet_ro@127.0.0.1:5432/zinder",
        )?);
        config.wallet.postgres.writer_id = Some("projector-slot-1".to_owned());

        projector(&mut config, &postgres_wiring(DeploymentProfile::Wallet))?;

        assert_eq!(
            config
                .storage
                .postgres
                .write_url
                .as_ref()
                .map(SecretInput::expose_secret),
            Some("postgres://shared_rw@127.0.0.1:5432/zinder")
        );
        assert!(config.storage.postgres.writer_id.is_none());
        assert!(config.wallet.postgres.read_url.is_none());
        assert_eq!(
            config.wallet.postgres.writer_id.as_deref(),
            Some("projector-slot-1")
        );
        assert_eq!(config.storage.secondary_catchup_interval_ms, Some(150));

        // When wallet.postgres.write_url is explicit, storage.postgres.write_url is cleared.
        config.wallet.postgres.write_url = Some(SecretInput::new(
            "postgres://wallet_rw@127.0.0.1:5432/wallet",
        )?);
        projector(&mut config, &postgres_wiring(DeploymentProfile::Wallet))?;
        assert!(config.storage.postgres.write_url.is_none());
        assert_eq!(
            config
                .wallet
                .postgres
                .write_url
                .as_ref()
                .map(SecretInput::expose_secret),
            Some("postgres://wallet_rw@127.0.0.1:5432/wallet")
        );
        // With wallet.postgres.write_url explicit but no canonical read URL,
        // the canonical write URL stays as the projector's read fallback.
        config.storage.postgres.read_url = None;
        config.storage.postgres.write_url = Some(SecretInput::new(
            "postgres://shared_rw@127.0.0.1:5432/zinder",
        )?);
        projector(&mut config, &postgres_wiring(DeploymentProfile::Wallet))?;
        assert_eq!(
            config
                .storage
                .postgres
                .write_url
                .as_ref()
                .map(SecretInput::expose_secret),
            Some("postgres://shared_rw@127.0.0.1:5432/zinder")
        );
        Ok(())
    }

    #[test]
    fn postgres_wallet_reader_wiring_scrubs_wallet_write_secrets()
    -> Result<(), Box<dyn std::error::Error>> {
        let mut config = ZinderConfig::default();
        config.storage.engine = Some(StorageEngine::Postgres);
        config.storage.postgres.read_url = Some(SecretInput::new(
            "postgres://canon_ro@127.0.0.1:5432/zinder",
        )?);
        config.storage.postgres.write_url = Some(SecretInput::new(
            "postgres://canon_rw@127.0.0.1:5432/zinder",
        )?);
        config.wallet.postgres.read_url = Some(SecretInput::new(
            "postgres://wallet_ro@127.0.0.1:5432/zinder",
        )?);
        config.wallet.postgres.write_url = Some(SecretInput::new(
            "postgres://wallet_rw@127.0.0.1:5432/zinder",
        )?);
        config.wallet.postgres.writer_id = Some("projector-slot-1".to_owned());

        query(&mut config, &postgres_wiring(DeploymentProfile::Wallet))?;

        assert!(config.storage.postgres.write_url.is_none());
        assert!(config.wallet.postgres.write_url.is_none());
        assert!(config.wallet.postgres.writer_id.is_none());
        assert_eq!(
            config
                .wallet
                .postgres
                .read_url
                .as_ref()
                .map(SecretInput::expose_secret),
            Some("postgres://wallet_ro@127.0.0.1:5432/zinder")
        );
        Ok(())
    }

    #[test]
    fn postgres_compat_lightwalletd_wallet_wiring_scrubs_write_secrets()
    -> Result<(), Box<dyn std::error::Error>> {
        let mut config = ZinderConfig::default();
        config.storage.engine = Some(StorageEngine::Postgres);
        config.storage.postgres.read_url = Some(SecretInput::new(
            "postgres://canon_ro@127.0.0.1:5432/zinder",
        )?);
        config.storage.postgres.write_url = Some(SecretInput::new(
            "postgres://canon_rw@127.0.0.1:5432/zinder",
        )?);
        config.wallet.postgres.read_url = Some(SecretInput::new(
            "postgres://wallet_ro@127.0.0.1:5432/zinder",
        )?);
        config.wallet.postgres.write_url = Some(SecretInput::new(
            "postgres://wallet_rw@127.0.0.1:5432/zinder",
        )?);
        config.wallet.postgres.writer_id = Some("projector-slot-1".to_owned());
        config.wallet.postgres.schema = Some("wallet_custom".to_owned());

        compat_lightwalletd(&mut config, &postgres_wiring(DeploymentProfile::Wallet))?;

        assert!(config.storage.postgres.write_url.is_none());
        assert!(config.wallet.postgres.write_url.is_none());
        assert!(config.wallet.postgres.writer_id.is_none());
        assert_eq!(
            config
                .wallet
                .postgres
                .read_url
                .as_ref()
                .map(SecretInput::expose_secret),
            Some("postgres://wallet_ro@127.0.0.1:5432/zinder")
        );
        assert_eq!(
            config.wallet.postgres.schema.as_deref(),
            Some("wallet_custom")
        );
        Ok(())
    }
}
