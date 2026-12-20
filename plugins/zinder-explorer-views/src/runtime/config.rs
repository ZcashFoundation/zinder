//! Configuration loading for the `zinder-explorer-views` runtime.

use std::{
    net::SocketAddr,
    path::{Path, PathBuf},
};

use thiserror::Error;
use zinder_core::Network;
use zinder_runtime::{
    ConfigError, ConfigLoader, IngestControlSection, MaterializerSection, NetworkSection,
    ObservabilityConfig, OpsSection, OpsServerError, RedactedUrl, ResolvedIngestControlReader,
    ResolvedRetention, RetentionSection, SecretInput, SecuritySection, StorageRoleSection,
    StorageSection, ZinderConfig, derive_canonical_path, derive_canonical_secondary_path,
    guard_optional_serving_bind, resolve_allow_public_bind,
    resolve_canonical_reader_rocksdb_budget, resolve_ingest_control_reader,
    resolve_materialized_view_writer_rocksdb_budget, resolve_ops_listen_addr, resolve_retention,
    section_defaults::DEFAULT_DATA_DIR, validate_optional_data_dir, validate_optional_path,
};
use zinder_store::RocksDbResourceBudget;

use crate::{DEFAULT_EXPLORER_VIEWS_MIN_FREE_BYTES, MaterializerError};

/// Service slug of the materializer's canonical secondary under a data directory.
const CANONICAL_SECONDARY_SLUG: &str = "explorer-materializer";

/// Resolved `zinder-explorer-views` configuration.
#[derive(Clone, Debug)]
pub struct MaterializerConfig {
    /// Target Zcash network.
    pub network: Network,
    /// Canonical primary path. The view store lives at its `materialized-views` child.
    pub storage_path: PathBuf,
    /// Process-owned metadata path of the canonical secondary.
    pub secondary_path: PathBuf,
    /// Base data directory, when explicitly configured.
    pub data_dir: Option<PathBuf>,
    /// Bounded `RocksDB` resource budget for the canonical secondary.
    pub canonical_rocksdb_budget: RocksDbResourceBudget,
    /// Bounded `RocksDB` resource budget for the view store primary.
    pub materialized_view_rocksdb_budget: RocksDbResourceBudget,
    /// Canonical writer control endpoint the materializer asks for the writer phase.
    pub ingest_control: ResolvedIngestControlReader,
    /// Chain-event retention the writer prunes under, for cursor-at-risk warnings.
    pub retention: ResolvedRetention,
    /// Available bytes below which view work pauses. Zero disables the check.
    pub min_free_bytes: u64,
    /// Operational HTTP endpoint address, or `None` when disabled.
    pub ops_listen_addr: Option<SocketAddr>,
    /// Whether public or unspecified bind addresses are permitted.
    pub allow_public_bind: bool,
    /// Optional trace export settings.
    pub observability: ObservabilityConfig,
}

/// Command-line overrides applied on top of the layered configuration.
#[derive(Debug, Default)]
pub struct MaterializerConfigOverrides {
    /// Override for `network.name`.
    pub network: Option<String>,
    /// Override for `storage.path`.
    pub storage_path: Option<PathBuf>,
    /// Override for `storage.secondary_path`.
    pub secondary_path: Option<PathBuf>,
    /// Override for `ingest_control.addr`.
    pub ingest_control_addr: Option<String>,
    /// Override for `ops.listen_addr`.
    pub ops_listen_addr: Option<SocketAddr>,
}

/// Error returned while resolving configuration or running the materializer.
#[derive(Debug, Error)]
#[non_exhaustive]
pub enum MaterializerRunError {
    /// Layered configuration resolution failed.
    #[error(transparent)]
    Config(#[from] ConfigError),

    /// Operational HTTP endpoint initialization or shutdown failed.
    #[error(transparent)]
    OpsServer(#[from] OpsServerError),

    /// Materialized-view replay, store, or canonical access failed.
    #[error(transparent)]
    Materializer(#[from] MaterializerError),

    /// The canonical store does not record the writer's upgrade schedule.
    #[error("the canonical store at {path} records no network-upgrade activation schedule")]
    ActivationScheduleMissing {
        /// Canonical primary path.
        path: PathBuf,
    },

    /// A supervised background worker exited before shutdown was requested.
    #[error("materializer worker `{worker}` exited unexpectedly: {reason}")]
    WorkerExitedUnexpectedly {
        /// Name of the worker task that exited.
        worker: &'static str,
        /// Human-readable exit or panic reason.
        reason: String,
    },
}

/// Loads configuration from defaults, file, environment, and CLI overrides.
pub fn load_materializer_config(
    config_path: Option<PathBuf>,
    overrides: MaterializerConfigOverrides,
) -> Result<MaterializerConfig, MaterializerRunError> {
    load_materializer_config_with_env(config_path, overrides, std::env::vars())
}

/// Loads configuration from already-merged file and environment sources without
/// re-reading them.
pub fn load_materializer_config_from_merged(
    merged: zinder_runtime::MergedConfig,
    overrides: MaterializerConfigOverrides,
) -> Result<MaterializerConfig, MaterializerRunError> {
    load_materializer_config_from_loader(merged.into_loader(), overrides)
}

/// Loads configuration using explicit `ZINDER_*` environment pairs.
pub fn load_materializer_config_with_env<I>(
    config_path: Option<PathBuf>,
    overrides: MaterializerConfigOverrides,
    environment: I,
) -> Result<MaterializerConfig, MaterializerRunError>
where
    I: IntoIterator<Item = (String, String)>,
{
    let loader = ConfigLoader::new()
        .with_file(config_path)
        .with_zinder_env_from_map(environment)?;
    load_materializer_config_from_loader(loader, overrides)
}

fn load_materializer_config_from_loader(
    loader: ConfigLoader,
    overrides: MaterializerConfigOverrides,
) -> Result<MaterializerConfig, MaterializerRunError> {
    let raw: ZinderConfig = loader
        .with_ops_section(crate::runtime::SERVICE)?
        .with_security_section()?
        .with_override_if("network.name", overrides.network)?
        .with_override_path_if("storage.path", overrides.storage_path)?
        .with_override_path_if("storage.secondary_path", overrides.secondary_path)?
        .with_override_if("ingest_control.addr", overrides.ingest_control_addr)?
        .with_override_if(
            "ops.listen_addr",
            overrides.ops_listen_addr.map(|addr| addr.to_string()),
        )?
        .load()?;
    resolve_materializer_config_from_raw(raw)
}

/// Validates and resolves an already-deserialized [`ZinderConfig`] for `zinder-explorer-views`.
pub fn resolve_materializer_config_from_raw(
    raw: ZinderConfig,
) -> Result<MaterializerConfig, MaterializerRunError> {
    let network = raw.network.resolve()?;
    let data_dir = validate_optional_data_dir(raw.storage.data_dir)?;
    let root = data_dir
        .as_deref()
        .unwrap_or_else(|| Path::new(DEFAULT_DATA_DIR));
    let storage_path = validate_optional_path(raw.storage.path, "storage.path")?
        .unwrap_or_else(|| derive_canonical_path(root));
    let secondary_path =
        validate_optional_path(raw.storage.secondary_path, "storage.secondary_path")?
            .unwrap_or_else(|| derive_canonical_secondary_path(root, CANONICAL_SECONDARY_SLUG));
    let canonical_rocksdb_budget =
        resolve_canonical_reader_rocksdb_budget(raw.storage.canonical.rocksdb)?;
    let materialized_view_rocksdb_budget =
        resolve_materialized_view_writer_rocksdb_budget(raw.storage.materialized_views.rocksdb)?;
    let ops_listen_addr = resolve_ops_listen_addr(raw.ops)?;
    let allow_public_bind = resolve_allow_public_bind(raw.security)?;
    guard_optional_serving_bind("ops.listen_addr", ops_listen_addr, allow_public_bind)?;
    Ok(MaterializerConfig {
        network,
        storage_path,
        secondary_path,
        data_dir,
        canonical_rocksdb_budget,
        materialized_view_rocksdb_budget,
        ingest_control: resolve_ingest_control_reader(raw.ingest_control)?,
        retention: resolve_retention(raw.retention)?,
        min_free_bytes: raw
            .explorer_materializer
            .min_free_bytes
            .unwrap_or(DEFAULT_EXPLORER_VIEWS_MIN_FREE_BYTES),
        ops_listen_addr,
        allow_public_bind,
        observability: raw.observability,
    })
}

/// Renders a resolved configuration as TOML for `--print-config`.
pub fn materializer_config_toml(
    config: &MaterializerConfig,
) -> Result<String, MaterializerRunError> {
    let toml_config = ZinderConfig {
        network: NetworkSection::from_network(config.network),
        ops: OpsSection::from_resolved(config.ops_listen_addr),
        observability: config.observability.clone(),
        security: SecuritySection::from_resolved(config.allow_public_bind),
        storage: StorageSection {
            data_dir: config.data_dir.clone(),
            path: Some(config.storage_path.clone()),
            secondary_path: Some(config.secondary_path.clone()),
            canonical: StorageRoleSection::from_resolved(config.canonical_rocksdb_budget),
            materialized_views: StorageRoleSection::from_resolved(
                config.materialized_view_rocksdb_budget,
            ),
            ..StorageSection::default()
        },
        ingest_control: IngestControlSection {
            addr: Some(RedactedUrl::from_redacted_display(
                &config.ingest_control.addr,
            )),
            bearer_token_path: config.ingest_control.bearer_token_path.clone(),
            bearer_token: (config.ingest_control.bearer_token.is_some()
                && config.ingest_control.bearer_token_path.is_none())
            .then(SecretInput::redacted_placeholder),
            ..IngestControlSection::default()
        },
        retention: RetentionSection::from_resolved(config.retention),
        explorer_materializer: MaterializerSection {
            min_free_bytes: Some(config.min_free_bytes),
        },
        ..ZinderConfig::default()
    };
    toml::to_string(&toml_config)
        .map_err(|source| ConfigError::Render { source })
        .map_err(MaterializerRunError::from)
}

#[cfg(test)]
mod tests {
    use std::error::Error;

    use super::*;

    fn rendered(extra_toml: &str, environment: &[(&str, &str)]) -> Result<String, Box<dyn Error>> {
        let directory = tempfile::tempdir()?;
        let config_path = directory.path().join("zinder-explorer-views.toml");
        std::fs::write(
            &config_path,
            format!(
                "[network]\nname = \"zcash-regtest\"\n[storage]\npath = \"{}\"\n{extra_toml}",
                directory.path().join("canonical").display()
            ),
        )?;
        let config = load_materializer_config_with_env(
            Some(config_path),
            MaterializerConfigOverrides::default(),
            environment
                .iter()
                .map(|(key, value)| ((*key).to_owned(), (*value).to_owned())),
        )?;
        Ok(materializer_config_toml(&config)?)
    }

    #[test]
    fn print_config_resolves_the_view_store_writer_budget() -> Result<(), Box<dyn Error>> {
        let rendered = rendered("", &[])?;
        assert!(
            rendered.contains("[storage.materialized_views.rocksdb]"),
            "{rendered}"
        );
        assert!(
            rendered.contains("block_cache_bytes = 268435456"),
            "{rendered}"
        );
        Ok(())
    }

    #[test]
    fn print_config_applies_view_store_budget_overrides() -> Result<(), Box<dyn Error>> {
        let rendered = rendered(
            "[storage.materialized_views.rocksdb]\nmax_open_files = 96\n",
            &[],
        )?;
        assert!(rendered.contains("max_open_files = 96"), "{rendered}");
        Ok(())
    }

    #[test]
    fn the_free_space_floor_defaults_to_ten_gib_and_accepts_zero() -> Result<(), Box<dyn Error>> {
        assert!(rendered("", &[])?.contains("min_free_bytes = 10737418240"));
        assert!(
            rendered("", &[("ZINDER_EXPLORER_MATERIALIZER__MIN_FREE_BYTES", "0")])?
                .contains("min_free_bytes = 0")
        );
        Ok(())
    }
}
