//! Configuration loading for the `zinder-ingest` runtime.
//!
//! [`IngestCommandConfig`] resolves the phase-driven ingest loop's input
//! (`zinder run ingest --config X` default invocation and `zinder run ingest probe`).

use std::{
    net::SocketAddr,
    num::{NonZeroU32, NonZeroU64},
    path::{Path, PathBuf},
    time::Duration,
};

use thiserror::Error;
use zinder_core::BlockHeight;
pub use zinder_runtime::IngestCoverage;
use zinder_runtime::{
    ConfigError, ConfigLoader, DEFAULT_ALLOW_PUBLIC_BIND, DEFAULT_EPOCH_PIN_RETENTION_SECONDS,
    DeploymentProfile, DeploymentSection, IngestConstructionSection, IngestControlSection,
    IngestFollowSection, IngestMempoolSection, IngestPhaseClassificationSection,
    IngestRunOverridesSection, IngestSection, IngestSpentOutputRecordingSection,
    IngestTreeStateDensificationSection, IngestTreeStateVerificationSection, NetworkSection,
    OpsSection, OpsServerError, PostgresStorageSection, ResolvedIngestControlWriter,
    ResolvedRetention, RetentionSection, SecuritySection, SegmentStoreSection, StorageEngine,
    StorageRoleSection, StorageSection, Toggle, TreeStateSelectionName, ZinderConfig,
    derive_canonical_path, duration_as_millis_u64, guard_optional_serving_bind, require_field,
    resolve_allow_public_bind, resolve_canonical_writer_rocksdb_budget,
    resolve_ingest_control_writer_with_data_dir, resolve_manual_raw_blob_retention,
    resolve_ops_listen_addr, resolve_postgres_writer_storage, resolve_retention,
    resolve_segment_store_settings, section_defaults::DEFAULT_DATA_DIR,
    validate_chain_event_retention_covers_serving_window, validate_optional_data_dir,
    validate_optional_path,
};
use zinder_source::{
    DEFAULT_MEMPOOL_MAX_TOTAL_RAW_TRANSACTION_BYTES, DEFAULT_MEMPOOL_MAX_TRANSACTION_COUNT,
    MempoolSourceAdmissionLimits, NodeFallbackSections, NodeSection, NodeTarget,
    ZebraIndexerSourceTarget,
};
use zinder_store::TreeStateCheckpointSelection;

use crate::{
    CanonicalConstructionSettings, CanonicalFollowSettings, CanonicalPipelineLimits,
    CanonicalRunOverrides, DEFAULT_RECONCILIATION_BATCH_TARGET_RAW_TRANSACTION_BYTES,
    DEFAULT_TIP_FOLLOW_LAG_THRESHOLD_BLOCKS, DEFAULT_TREE_STATE_COMMITMENT_BUDGET, IngestError,
    IngestRuntimeConfig, MempoolIngestSettings, NodeSourceKind, PhaseClassificationConfig,
    RawBlobPolicy, TreeStateDensificationConfig, TreeStateVerificationConfig,
    container_memory_budget_bytes,
};

use super::cli::parse::{parse_node_source, parse_poll_interval_ms, parse_reorg_window_blocks};

const DEFAULT_REORG_WINDOW_BLOCKS: u32 = zinder_store::DEFAULT_REORG_WINDOW_BLOCKS;

const DEFAULT_TIP_FOLLOW_POLL_INTERVAL_MS: u64 = 1_000;
const DEFAULT_RAW_BLOB_POLICY: RawBlobPolicy = RawBlobPolicy::None;

/// Fully loaded command configuration for the `zinder-ingest`
/// run (no subcommand and the `probe` subcommand both consume this).
#[derive(Debug)]
pub struct IngestCommandConfig {
    profile: Option<DeploymentProfile>,
    /// Configured `storage.data_dir`, when set.
    pub storage_data_dir: Option<PathBuf>,
    /// Configured `storage.full_blocks` override, when set.
    pub storage_full_blocks: Option<bool>,
    /// Configured `storage.postgres` section preserved for `--print-config`.
    pub storage_postgres: PostgresStorageSection,
    /// Configured `storage.segment_store` section preserved for `--print-config`.
    pub storage_segment_store: SegmentStoreSection,
    /// Resolved core ingest runtime configuration.
    pub runtime_config: IngestRuntimeConfig,
    /// Selected bootstrap coverage policy.
    pub coverage: IngestCoverage,
    /// Optional `IngestControl` gRPC listen address.
    pub ingest_control_listen_addr: Option<SocketAddr>,
    /// Path to the shared-secret bearer token file for `IngestControl`.
    pub ingest_control_bearer_token_path: Option<PathBuf>,
    /// Path to the checkpoint bearer token file for `IngestControl`.
    pub ingest_control_checkpoint_bearer_token_path: Option<PathBuf>,
    /// Loaded bearer token enforced on `IngestControl` RPCs.
    pub ingest_control_bearer_token: Option<zinder_runtime::BearerToken>,
    /// Loaded bearer token enforced on checkpoint creation RPCs.
    pub ingest_control_checkpoint_bearer_token: Option<zinder_runtime::BearerToken>,
    /// Staging root used by owner checkpoints.
    pub ingest_control_checkpoint_staging_root: PathBuf,
    /// Operational HTTP endpoint address, or `None` when disabled.
    pub ops_listen_addr: Option<SocketAddr>,
    /// Optional trace export settings.
    pub observability: zinder_runtime::ObservabilityConfig,
    /// Whether non-loopback listener binds are allowed.
    pub allow_public_bind: bool,
    /// Retained event-history and mempool cleanup schedule.
    pub retention: ResolvedRetention,
    /// Background tree-state checkpoint densification settings.
    pub tree_state_densification: TreeStateDensificationConfig,
    /// Background tree-state checkpoint verification settings.
    pub tree_state_verification: TreeStateVerificationConfig,
    /// Whether ingest records spent transparent outputs in the background.
    pub spent_output_recording_enabled: bool,
}

/// Command-line overrides for the phase-driven ingest invocation.
#[derive(Debug, Default)]
pub struct IngestConfigOverrides {
    /// Override for `network.name`.
    pub network: Option<String>,
    /// Override for `ingest.source`.
    pub node_source: Option<String>,
    /// Override for `node.json_rpc_addr`.
    pub json_rpc_addr: Option<String>,
    /// Override for `node.auth.method`.
    pub node_auth_method: Option<String>,
    /// Override for `node.auth.username`.
    pub node_auth_username: Option<String>,
    /// Override for `node.auth.path`.
    pub node_auth_path: Option<PathBuf>,
    /// Override for `storage.path`.
    pub storage_path: Option<PathBuf>,
    /// Override for `node.request_timeout_secs`.
    pub request_timeout_secs: Option<u64>,
    /// Override for `node.max_response_bytes`.
    pub max_response_bytes: Option<u64>,
    /// Override for `ingest.reorg_window_blocks`.
    pub reorg_window_blocks: Option<u32>,
    /// Override for `ingest.phase_classification.catchup_threshold_blocks`.
    pub catchup_threshold_blocks: Option<u32>,
    /// Override for `ingest.construction.source_segment_max_blocks`.
    pub source_segment_max_blocks: Option<u32>,
    /// Override for `ingest.construction.source_segment_target_response_bytes`.
    pub source_segment_target_response_bytes: Option<u64>,
    /// Override for `ingest.construction.source_fetch_max_in_flight_requests`.
    pub source_fetch_max_in_flight_requests: Option<u32>,
    /// Override for `ingest.construction.source_fetch_max_in_flight_bytes`.
    pub source_fetch_max_in_flight_bytes: Option<u64>,
    /// Override for `ingest.construction.block_prepare_concurrency`.
    pub block_prepare_concurrency: Option<u32>,
    /// Override for `ingest.follow.poll_interval_ms`.
    pub poll_interval_ms: Option<u64>,
    /// Override for `ingest.follow.lag_threshold_blocks`.
    pub lag_threshold_blocks: Option<u64>,
    /// Override for `ingest.run_overrides.target_height`.
    pub target_height: Option<u32>,
    /// Override for `ingest.run_overrides.checkpoint_height`.
    pub checkpoint_height: Option<u32>,
    /// Override selecting `wallet-serving` coverage when `Some(true)`.
    pub wallet_serving: Option<bool>,
    /// Override for `ingest_control.listen_addr`.
    pub ingest_control_listen_addr: Option<SocketAddr>,
    /// Override for `ingest_control.bearer_token_path`.
    pub ingest_control_bearer_token_path: Option<PathBuf>,
    /// Override for `ingest_control.checkpoint_bearer_token_path`.
    pub ingest_control_checkpoint_bearer_token_path: Option<PathBuf>,
    /// Override for `ops.listen_addr`.
    pub ops_listen_addr: Option<SocketAddr>,
}

/// Refuses a canonical store built under the other light-client proof
/// setting, as writer startup does, without opening it for writing.
pub(crate) fn require_store_light_client_proofs(
    configured: bool,
    stored: bool,
) -> Result<(), IngestConfigError> {
    if configured == stored {
        return Ok(());
    }
    Err(ConfigError::invalid(format!(
        "storage.light_client_proofs = {configured} does not match the canonical store, built with light_client_proofs = {stored}; changing it requires a rebuild"
    ))
    .into())
}

/// Error returned while resolving command configuration or running ingest.
#[derive(Debug, Error)]
pub enum IngestConfigError {
    /// Layered configuration loading or validation failed.
    #[error(transparent)]
    Config(#[from] ConfigError),

    /// Operational HTTP endpoint setup or shutdown failed.
    #[error(transparent)]
    OpsServer(#[from] OpsServerError),

    /// Ingest domain or source error.
    #[error(transparent)]
    Ingest(#[from] IngestError),

    /// Canonical writer admission, construction, or tip-follow error.
    #[error(transparent)]
    CanonicalWriter(#[from] crate::CanonicalWriterError),

    /// Upstream node endpoint admission failed.
    #[error(transparent)]
    NodeEndpoints(#[from] crate::NoNodeEndpointAdmitted),
}

/// Loads and validates the phase-driven ingest configuration.
pub fn load_ingest_config(
    config_path: Option<PathBuf>,
    overrides: IngestConfigOverrides,
) -> Result<IngestCommandConfig, IngestConfigError> {
    load_ingest_config_with_env(config_path, overrides, std::env::vars())
}

/// Loads and validates the phase-driven ingest configuration from already-merged
/// file and environment sources without re-reading them.
pub fn load_ingest_config_from_merged(
    merged: zinder_runtime::MergedConfig,
    overrides: IngestConfigOverrides,
) -> Result<IngestCommandConfig, IngestConfigError> {
    load_ingest_config_from_loader(merged.into_loader(), overrides)
}

/// Loads and validates the phase-driven ingest configuration using explicit
/// `ZINDER_*` environment pairs.
pub fn load_ingest_config_with_env<I>(
    config_path: Option<PathBuf>,
    overrides: IngestConfigOverrides,
    environment: I,
) -> Result<IngestCommandConfig, IngestConfigError>
where
    I: IntoIterator<Item = (String, String)>,
{
    let loader = ConfigLoader::new()
        .with_file(config_path)
        .with_zinder_env_from_map(environment)?;
    load_ingest_config_from_loader(loader, overrides)
}

#[allow(
    clippy::too_many_lines,
    reason = "the override chain is one auditable list of TOML keys; splitting it into helpers would scatter the precedence contract across multiple sites."
)]
fn load_ingest_config_from_loader(
    loader: ConfigLoader,
    overrides: IngestConfigOverrides,
) -> Result<IngestCommandConfig, IngestConfigError> {
    let raw_config: ZinderConfig = loader
        .with_ops_section(crate::runtime::SERVICE)?
        .with_security_section()?
        .with_override_if("network.name", overrides.network)?
        .with_override_if("ingest.source", overrides.node_source)?
        .with_override_if("node.json_rpc_addr", overrides.json_rpc_addr)?
        .with_override_if("node.auth.method", overrides.node_auth_method)?
        .with_override_if("node.auth.username", overrides.node_auth_username)?
        .with_override_path_if("node.auth.path", overrides.node_auth_path)?
        .with_override_path_if("storage.path", overrides.storage_path)?
        .with_override_if("node.request_timeout_secs", overrides.request_timeout_secs)?
        .with_override_if("node.max_response_bytes", overrides.max_response_bytes)?
        .with_override_if("ingest.reorg_window_blocks", overrides.reorg_window_blocks)?
        .with_override_if(
            "ingest.phase_classification.catchup_threshold_blocks",
            overrides.catchup_threshold_blocks,
        )?
        .with_override_if(
            "ingest.construction.source_segment_max_blocks",
            overrides.source_segment_max_blocks,
        )?
        .with_override_if(
            "ingest.construction.source_segment_target_response_bytes",
            overrides.source_segment_target_response_bytes,
        )?
        .with_override_if(
            "ingest.construction.source_fetch_max_in_flight_requests",
            overrides.source_fetch_max_in_flight_requests,
        )?
        .with_override_if(
            "ingest.construction.source_fetch_max_in_flight_bytes",
            overrides.source_fetch_max_in_flight_bytes,
        )?
        .with_override_if(
            "ingest.construction.block_prepare_concurrency",
            overrides.block_prepare_concurrency,
        )?
        .with_override_if("ingest.follow.poll_interval_ms", overrides.poll_interval_ms)?
        .with_override_if(
            "ingest.follow.lag_threshold_blocks",
            overrides.lag_threshold_blocks,
        )?
        .with_override_if(
            "ingest.run_overrides.target_height",
            overrides.target_height,
        )?
        .with_override_if(
            "ingest.run_overrides.checkpoint_height",
            overrides.checkpoint_height,
        )?
        .with_override_if(
            "ingest.run_overrides.coverage",
            (overrides.wallet_serving == Some(true))
                .then_some(IngestCoverage::WalletServing.as_kebab_case()),
        )?
        .with_override_if(
            "ingest_control.listen_addr",
            overrides
                .ingest_control_listen_addr
                .map(|addr| addr.to_string()),
        )?
        .with_override_path_if(
            "ingest_control.bearer_token_path",
            overrides.ingest_control_bearer_token_path,
        )?
        .with_override_path_if(
            "ingest_control.checkpoint_bearer_token_path",
            overrides.ingest_control_checkpoint_bearer_token_path,
        )?
        .with_override_if(
            "ops.listen_addr",
            overrides.ops_listen_addr.map(|addr| addr.to_string()),
        )?
        .load()?;

    resolve_ingest_config_from_raw(raw_config)
}

/// Renders the effective ingest configuration in the accepted TOML
/// shape.
#[allow(
    clippy::too_many_lines,
    reason = "redacted print-config mirrors the resolved ingest TOML shape field by field"
)]
pub fn redacted_ingest_config_toml(
    config: &IngestCommandConfig,
) -> Result<String, IngestConfigError> {
    let runtime_config = &config.runtime_config;
    let (selection, commitment_budget) = match config.tree_state_densification.selection {
        TreeStateCheckpointSelection::CommitmentBudget(budget) => {
            (TreeStateSelectionName::CommitmentBudget, Some(budget.get()))
        }
        TreeStateCheckpointSelection::EveryBlock | _ => (TreeStateSelectionName::EveryBlock, None),
    };
    let toml_config = ZinderConfig {
        deployment: DeploymentSection::from_resolved(config.profile),
        network: NetworkSection::from_network(runtime_config.node.network),
        ops: OpsSection::from_resolved(config.ops_listen_addr),
        observability: config.observability.clone(),
        security: SecuritySection::from_resolved(config.allow_public_bind),
        node: NodeSection::from_resolved(&runtime_config.node),
        node_fallbacks: NodeFallbackSections::from_resolved(&runtime_config.node_fallbacks),
        storage: StorageSection {
            data_dir: config.storage_data_dir.clone(),
            path: (runtime_config.storage_engine == StorageEngine::Rocksdb)
                .then(|| runtime_config.storage_path.clone()),
            full_blocks: config.storage_full_blocks,
            light_client_proofs: Some(runtime_config.light_client_proofs),
            raw_blob_policy: config
                .profile
                .is_none()
                .then_some(runtime_config.raw_blob_policy.to_retention()),
            canonical: if runtime_config.storage_engine == StorageEngine::Rocksdb {
                StorageRoleSection::from_resolved(runtime_config.canonical_rocksdb_budget)
            } else {
                StorageRoleSection::default()
            },
            engine: (runtime_config.storage_engine != StorageEngine::default())
                .then_some(runtime_config.storage_engine),
            postgres: runtime_config
                .postgres_writer
                .as_ref()
                .map_or_default(|resolved| {
                    PostgresStorageSection::from_resolved_redacted(
                        resolved,
                        &config.storage_postgres,
                        true,
                    )
                }),
            segment_store: runtime_config
                .segment_store
                .as_ref()
                .map_or_default(|resolved| {
                    SegmentStoreSection::from_resolved_redacted(
                        resolved,
                        &config.storage_segment_store,
                    )
                }),
            ..StorageSection::default()
        },
        ingest: IngestSection {
            source: Some(node_source_name(runtime_config.node_source).to_owned()),
            reorg_window_blocks: Some(runtime_config.reorg_window_blocks),
            phase_classification: IngestPhaseClassificationSection {
                catchup_threshold_blocks: Some(
                    runtime_config.phase_classification.catchup_threshold_blocks,
                ),
            },
            construction: IngestConstructionSection {
                source_segment_max_blocks: Some(
                    runtime_config
                        .construction
                        .pipeline_limits
                        .source_segment_max_blocks
                        .get(),
                ),
                source_segment_target_response_bytes: Some(
                    runtime_config
                        .construction
                        .pipeline_limits
                        .source_segment_target_response_bytes
                        .get(),
                ),
                source_fetch_max_in_flight_requests: Some(
                    runtime_config
                        .construction
                        .pipeline_limits
                        .source_fetch_max_in_flight_requests
                        .get(),
                ),
                source_fetch_max_in_flight_bytes: Some(
                    runtime_config
                        .construction
                        .pipeline_limits
                        .source_fetch_max_in_flight_bytes
                        .get(),
                ),
                block_prepare_concurrency: Some(
                    runtime_config
                        .construction
                        .pipeline_limits
                        .block_prepare_concurrency
                        .get(),
                ),
                block_prepare_memory_watermark_bytes: Some(
                    runtime_config
                        .construction
                        .pipeline_limits
                        .block_prepare_memory_watermark_bytes
                        .get(),
                ),
                tree_hashing_workers: Some(
                    runtime_config
                        .construction
                        .pipeline_limits
                        .tree_hashing_workers
                        .get(),
                ),
            },
            mempool: IngestMempoolSection {
                max_transaction_count: Some(
                    runtime_config
                        .mempool
                        .source_admission_limits
                        .max_transaction_count
                        .get(),
                ),
                max_total_raw_transaction_bytes: Some(
                    runtime_config
                        .mempool
                        .source_admission_limits
                        .max_total_raw_transaction_bytes
                        .get(),
                ),
                reconciliation_batch_target_raw_transaction_bytes: Some(
                    runtime_config
                        .mempool
                        .reconciliation_batch_target_raw_transaction_bytes
                        .get(),
                ),
            },
            follow: IngestFollowSection {
                poll_interval_ms: Some(duration_as_millis_u64(runtime_config.follow.poll_interval)),
                lag_threshold_blocks: Some(runtime_config.follow.lag_threshold_blocks),
                max_replacement_bytes: Some(runtime_config.follow.max_replacement_bytes.get()),
            },
            run_overrides: IngestRunOverridesSection {
                target_height: runtime_config
                    .run_overrides
                    .target_height
                    .map(BlockHeight::value),
                checkpoint_height: runtime_config
                    .run_overrides
                    .checkpoint_height
                    .map(BlockHeight::value),
                coverage: config.profile.is_none().then_some(config.coverage),
            },
            tree_state_densification: if runtime_config.storage_engine == StorageEngine::Postgres {
                IngestTreeStateDensificationSection::default()
            } else {
                IngestTreeStateDensificationSection {
                    enabled: Some(config.tree_state_densification.enabled),
                    during_construction: Some(config.tree_state_densification.during_construction),
                    selection: Some(selection),
                    commitment_budget,
                    workers: Some(config.tree_state_densification.workers.get()),
                    max_blocks_per_second: Some(
                        config.tree_state_densification.max_blocks_per_second.get(),
                    ),
                }
            },
            tree_state_verification: IngestTreeStateVerificationSection {
                enabled: Some(config.tree_state_verification.enabled),
                max_rows_per_second: Some(config.tree_state_verification.max_rows_per_second.get()),
            },
            spent_output_recording: IngestSpentOutputRecordingSection {
                enabled: Some(config.spent_output_recording_enabled),
            },
        },
        ingest_control: IngestControlSection::from_writer(&ResolvedIngestControlWriter {
            listen_addr: config.ingest_control_listen_addr,
            bearer_token_path: config.ingest_control_bearer_token_path.clone(),
            bearer_token: config.ingest_control_bearer_token.clone(),
            checkpoint_bearer_token_path: config
                .ingest_control_checkpoint_bearer_token_path
                .clone(),
            checkpoint_bearer_token: config.ingest_control_checkpoint_bearer_token.clone(),
            checkpoint_staging_root: config.ingest_control_checkpoint_staging_root.clone(),
        }),
        retention: RetentionSection::from_resolved(config.retention),
        ..ZinderConfig::default()
    };
    let rendered =
        toml::to_string(&toml_config).map_err(|source| ConfigError::Render { source })?;
    Ok(rendered)
}

const fn node_source_name(node_source: NodeSourceKind) -> &'static str {
    match node_source {
        NodeSourceKind::ZebraJsonRpc => "zebra-json-rpc",
        NodeSourceKind::ZebraIndexerGrpc => "zebra-indexer-grpc",
    }
}

fn nonzero_u32_config(amount: Option<u32>, path: &'static str) -> Result<NonZeroU32, ConfigError> {
    let amount = require_field(amount, path)?;
    NonZeroU32::new(amount)
        .ok_or_else(|| ConfigError::invalid(format!("{path} must be greater than zero")))
}

fn nonzero_u64_config(amount: Option<u64>, path: &'static str) -> Result<NonZeroU64, ConfigError> {
    let amount = require_field(amount, path)?;
    NonZeroU64::new(amount)
        .ok_or_else(|| ConfigError::invalid(format!("{path} must be greater than zero")))
}

fn optional_nonzero_u64_config(
    amount: Option<u64>,
    path: &'static str,
) -> Result<Option<NonZeroU64>, ConfigError> {
    amount
        .map(|amount| {
            NonZeroU64::new(amount)
                .ok_or_else(|| ConfigError::invalid(format!("{path} must be greater than zero")))
        })
        .transpose()
}

fn optional_nonzero_u32_config(
    amount: Option<u32>,
    path: &'static str,
) -> Result<Option<NonZeroU32>, ConfigError> {
    amount
        .map(|amount| {
            NonZeroU32::new(amount)
                .ok_or_else(|| ConfigError::invalid(format!("{path} must be greater than zero")))
        })
        .transpose()
}

/// Returns the smallest and the largest `max_response_bytes` of the ordered
/// node list.
///
/// Startup can make any endpoint active, and each endpoint's client accepts
/// responses up to its own limit. Source fetch reserves and admits responses
/// against the largest, so the in-flight byte bound holds on every endpoint,
/// and aims responses at the smallest, so no endpoint refuses the default
/// target.
fn node_response_byte_range(
    node_target: &NodeTarget,
    node_fallbacks: &[NodeTarget],
) -> (NonZeroU64, NonZeroU64) {
    node_fallbacks
        .iter()
        .map(|fallback| fallback.max_response_bytes)
        .fold(
            (
                node_target.max_response_bytes,
                node_target.max_response_bytes,
            ),
            |(smallest, largest), limit| (smallest.min(limit), largest.max(limit)),
        )
}

/// The logical CPUs this process may use, or `None` when the platform
/// cannot tell.
fn detected_logical_core_count() -> Option<NonZeroU32> {
    std::thread::available_parallelism()
        .ok()
        .and_then(|cpus| NonZeroU32::new(u32::try_from(cpus.get()).unwrap_or(u32::MAX)))
}

fn validate_node_source_targets(
    node_source: NodeSourceKind,
    primary: &NodeTarget,
    fallbacks: &[NodeTarget],
) -> Result<(), ConfigError> {
    validate_node_source_target(node_source, "node", primary)?;
    for (index, fallback) in fallbacks.iter().enumerate() {
        let section = format!("node_fallbacks.{}", index + 1);
        validate_node_source_target(node_source, &section, fallback)?;
    }
    Ok(())
}

fn validate_node_source_target(
    node_source: NodeSourceKind,
    section: &str,
    target: &NodeTarget,
) -> Result<(), ConfigError> {
    match node_source {
        NodeSourceKind::ZebraJsonRpc => Ok(()),
        NodeSourceKind::ZebraIndexerGrpc => {
            if ZebraIndexerSourceTarget::from_node_target(target).is_some() {
                Ok(())
            } else {
                Err(ConfigError::invalid(format!(
                    "ingest.source = \"zebra-indexer-grpc\" requires {section}.indexer_grpc_addr"
                )))
            }
        }
    }
}

/// Validates and resolves an already-deserialized unified [`ZinderConfig`] for
/// `zinder-ingest`.
#[allow(
    clippy::too_many_lines,
    reason = "the ingest resolver composes the network, source, storage, phase, construction, follow, and modifier knobs in one auditable validation sequence."
)]
pub fn resolve_ingest_config_from_raw(
    mut config: ZinderConfig,
) -> Result<IngestCommandConfig, IngestConfigError> {
    let storage_engine = config.storage.engine.unwrap_or_default();
    apply_deployment_profile(&mut config)?;
    let network = config.network.resolve()?;
    let node_target = NodeTarget::resolve(network, config.node).map_err(ConfigError::from)?;
    let node_fallbacks =
        NodeTarget::resolve_fallbacks(network, config.node_fallbacks).map_err(ConfigError::from)?;
    let (smallest_node_response_bytes, largest_node_response_bytes) =
        node_response_byte_range(&node_target, &node_fallbacks);
    let coverage = config.ingest.run_overrides.coverage.unwrap_or_default();
    let tree_state_densification = resolve_densification_for_storage(
        storage_engine,
        config.deployment.preset,
        coverage,
        config.ingest.tree_state_densification,
    )?;
    let detected_logical_cores = detected_logical_core_count();
    let logical_core_count =
        detected_logical_cores.unwrap_or_else(|| NonZeroU32::new(8).unwrap_or(NonZeroU32::MIN));
    let mut resolved_pipeline_limits = CanonicalPipelineLimits::resolve(
        container_memory_budget_bytes().and_then(NonZeroU64::new),
        logical_core_count,
        largest_node_response_bytes,
    );
    if storage_engine == StorageEngine::Postgres
        || tree_state_densification.construction_selection().is_some()
    {
        resolved_pipeline_limits =
            resolved_pipeline_limits.with_checkpoint_hashing(detected_logical_cores);
    }
    let node_source_text = config
        .ingest
        .source
        .clone()
        .unwrap_or_else(|| node_source_name(NodeSourceKind::ZebraJsonRpc).to_owned());
    let node_source = parse_node_source(&node_source_text)?;
    validate_node_source_targets(node_source, &node_target, &node_fallbacks)?;
    let staleness_ceiling = config.storage.resolve_serving_pair_staleness_ceiling()?;
    let configured_raw_blob_policy = config.storage.raw_blob_policy.map(RawBlobPolicy::from);
    let storage_data_dir = validate_optional_data_dir(config.storage.data_dir)?;
    let storage_full_blocks = config.storage.full_blocks;
    let light_client_proofs = config.storage.light_client_proofs.unwrap_or(false);
    let storage_path =
        validate_optional_path(config.storage.path, "storage.path")?.unwrap_or_else(|| {
            let root = storage_data_dir
                .as_deref()
                .unwrap_or_else(|| Path::new(DEFAULT_DATA_DIR));
            derive_canonical_path(root)
        });
    let canonical_rocksdb_budget =
        resolve_canonical_writer_rocksdb_budget(config.storage.canonical.rocksdb)?;

    let reorg_window_blocks = config
        .ingest
        .reorg_window_blocks
        .unwrap_or(DEFAULT_REORG_WINDOW_BLOCKS);
    let reorg_window_blocks = parse_reorg_window_blocks(reorg_window_blocks)?;

    let catchup_threshold_blocks = config
        .ingest
        .phase_classification
        .catchup_threshold_blocks
        .unwrap_or(reorg_window_blocks);

    let mempool_max_transaction_count = nonzero_u32_config(
        config
            .ingest
            .mempool
            .max_transaction_count
            .or(Some(DEFAULT_MEMPOOL_MAX_TRANSACTION_COUNT.get())),
        "ingest.mempool.max_transaction_count",
    )?;
    let mempool_max_total_raw_transaction_bytes = nonzero_u64_config(
        config
            .ingest
            .mempool
            .max_total_raw_transaction_bytes
            .or(Some(DEFAULT_MEMPOOL_MAX_TOTAL_RAW_TRANSACTION_BYTES.get())),
        "ingest.mempool.max_total_raw_transaction_bytes",
    )?;
    let reconciliation_batch_target_raw_transaction_bytes = nonzero_u64_config(
        config
            .ingest
            .mempool
            .reconciliation_batch_target_raw_transaction_bytes
            .or(Some(
                DEFAULT_RECONCILIATION_BATCH_TARGET_RAW_TRANSACTION_BYTES,
            )),
        "ingest.mempool.reconciliation_batch_target_raw_transaction_bytes",
    )?;

    let source_segment_max_blocks = optional_nonzero_u32_config(
        config.ingest.construction.source_segment_max_blocks,
        "ingest.construction.source_segment_max_blocks",
    )?
    .unwrap_or(resolved_pipeline_limits.source_segment_max_blocks);
    let block_prepare_concurrency = optional_nonzero_u32_config(
        config.ingest.construction.block_prepare_concurrency,
        "ingest.construction.block_prepare_concurrency",
    )?
    .unwrap_or(resolved_pipeline_limits.block_prepare_concurrency);
    let block_prepare_memory_watermark_bytes = optional_nonzero_u64_config(
        config
            .ingest
            .construction
            .block_prepare_memory_watermark_bytes,
        "ingest.construction.block_prepare_memory_watermark_bytes",
    )?
    .unwrap_or(resolved_pipeline_limits.block_prepare_memory_watermark_bytes);
    let source_segment_target_response_bytes = optional_nonzero_u64_config(
        config
            .ingest
            .construction
            .source_segment_target_response_bytes,
        "ingest.construction.source_segment_target_response_bytes",
    )?
    .unwrap_or_else(|| {
        resolved_pipeline_limits
            .source_segment_target_response_bytes
            .min(smallest_node_response_bytes)
    });
    let source_fetch_max_in_flight_requests = optional_nonzero_u32_config(
        config
            .ingest
            .construction
            .source_fetch_max_in_flight_requests,
        "ingest.construction.source_fetch_max_in_flight_requests",
    )?
    .unwrap_or(resolved_pipeline_limits.source_fetch_max_in_flight_requests);
    let source_fetch_max_in_flight_bytes = optional_nonzero_u64_config(
        config.ingest.construction.source_fetch_max_in_flight_bytes,
        "ingest.construction.source_fetch_max_in_flight_bytes",
    )?
    .unwrap_or(resolved_pipeline_limits.source_fetch_max_in_flight_bytes);
    let tree_hashing_workers = optional_nonzero_u32_config(
        config.ingest.construction.tree_hashing_workers,
        "ingest.construction.tree_hashing_workers",
    )?
    .unwrap_or(resolved_pipeline_limits.tree_hashing_workers);
    let pipeline_limits = CanonicalPipelineLimits {
        max_response_bytes: largest_node_response_bytes,
        source_segment_target_response_bytes,
        source_segment_max_blocks,
        source_fetch_max_in_flight_requests,
        source_fetch_max_in_flight_bytes,
        block_prepare_concurrency,
        block_prepare_memory_watermark_bytes,
        tree_hashing_workers,
    }
    .validate()
    .map_err(|error| {
        ConfigError::invalid(format!(
            "invalid ingest.construction pipeline limits: {error}"
        ))
    })?;

    let poll_interval_ms = config
        .ingest
        .follow
        .poll_interval_ms
        .unwrap_or(DEFAULT_TIP_FOLLOW_POLL_INTERVAL_MS);
    let poll_interval = parse_poll_interval_ms(poll_interval_ms)?;

    let lag_threshold_blocks = config
        .ingest
        .follow
        .lag_threshold_blocks
        .unwrap_or(DEFAULT_TIP_FOLLOW_LAG_THRESHOLD_BLOCKS);
    let max_replacement_bytes = NonZeroU64::new(
        config
            .ingest
            .follow
            .max_replacement_bytes
            .unwrap_or(crate::DEFAULT_MAX_REPLACEMENT_BYTES.get()),
    )
    .ok_or_else(|| {
        ConfigError::invalid("ingest.follow.max_replacement_bytes must be greater than zero")
    })?;

    let raw_blob_policy = resolve_raw_blob_policy(
        config.deployment.preset,
        storage_full_blocks,
        configured_raw_blob_policy,
    )?;

    if light_client_proofs
        && config
            .ingest
            .run_overrides
            .checkpoint_height
            .is_some_and(|height| height != 0)
    {
        return Err(ConfigError::invalid(
            "storage.light_client_proofs = true requires a canonical store built from genesis; remove ingest.run_overrides.checkpoint_height",
        )
        .into());
    }

    if matches!(coverage, IngestCoverage::WalletServing)
        && config.ingest.run_overrides.checkpoint_height.is_some()
    {
        return Err(ConfigError::invalid(
            "ingest.run_overrides.coverage = \"wallet-serving\" requires complete transparent history and sets checkpoint_height to zero; remove ingest.run_overrides.checkpoint_height",
        )
        .into());
    }

    let storage_postgres = config.storage.postgres.clone();
    let storage_segment_store = config.storage.segment_store.clone();
    let (postgres_writer, segment_store) = if storage_engine == StorageEngine::Postgres {
        (
            Some(resolve_postgres_writer_storage(&config.storage.postgres)?),
            Some(resolve_segment_store_settings(
                &config.storage.segment_store,
                true,
            )?),
        )
    } else {
        (None, None)
    };
    if storage_engine == StorageEngine::Postgres {
        match config.ingest_control.listen_addr {
            Toggle::Enabled(_) => {
                return Err(ConfigError::invalid(
                    "ingest_control.listen_addr is not supported when storage.engine = \"postgres\"",
                )
                .into());
            }
            Toggle::Defaulted => {
                config.ingest_control.listen_addr = Toggle::Disabled;
            }
            Toggle::Disabled => {}
        }
    }

    let ResolvedIngestControlWriter {
        listen_addr: ingest_control_listen_addr,
        bearer_token_path: ingest_control_bearer_token_path,
        bearer_token: ingest_control_bearer_token,
        checkpoint_bearer_token: ingest_control_checkpoint_bearer_token,
        checkpoint_bearer_token_path: ingest_control_checkpoint_bearer_token_path,
        checkpoint_staging_root: ingest_control_checkpoint_staging_root,
    } = resolve_ingest_control_writer_with_data_dir(
        config.ingest_control,
        storage_data_dir.as_deref(),
    )?;
    let retention = resolve_retention(config.retention)?;
    let epoch_pin_retention = Duration::from_secs(
        config
            .query
            .epoch_pin_retention_seconds
            .unwrap_or(DEFAULT_EPOCH_PIN_RETENTION_SECONDS),
    );
    validate_chain_event_retention_covers_serving_window(
        retention,
        staleness_ceiling,
        epoch_pin_retention,
    )?;
    let tree_state_verification =
        resolve_tree_state_verification(config.ingest.tree_state_verification)?;
    let spent_output_recording_enabled = resolve_spent_output_recording_enabled(
        config.deployment.preset,
        config.ingest.spent_output_recording,
    );
    let ops_listen_addr = resolve_ops_listen_addr(config.ops)?;
    let allow_public_bind = resolve_allow_public_bind(SecuritySection {
        allow_public_bind: Some(
            config
                .security
                .allow_public_bind
                .unwrap_or(DEFAULT_ALLOW_PUBLIC_BIND),
        ),
    })?;
    guard_optional_serving_bind(
        "ingest_control.listen_addr",
        ingest_control_listen_addr,
        allow_public_bind,
    )?;
    guard_ingest_control_bearer_token(
        ingest_control_listen_addr,
        ingest_control_bearer_token.as_ref(),
    )?;
    guard_optional_serving_bind("ops.listen_addr", ops_listen_addr, allow_public_bind)?;
    let run_overrides = CanonicalRunOverrides {
        target_height: config
            .ingest
            .run_overrides
            .target_height
            .map(BlockHeight::new),
        checkpoint_height: config
            .ingest
            .run_overrides
            .checkpoint_height
            .map(BlockHeight::new),
    };

    let runtime_config = IngestRuntimeConfig {
        node: node_target,
        node_fallbacks,
        node_source,
        storage_path,
        canonical_rocksdb_budget,
        storage_engine,
        postgres_writer,
        segment_store,
        raw_blob_policy,
        light_client_proofs,
        reorg_window_blocks,
        phase_classification: PhaseClassificationConfig {
            catchup_threshold_blocks,
        },
        construction: CanonicalConstructionSettings { pipeline_limits },
        mempool: MempoolIngestSettings {
            source_admission_limits: MempoolSourceAdmissionLimits {
                max_transaction_count: mempool_max_transaction_count,
                max_total_raw_transaction_bytes: mempool_max_total_raw_transaction_bytes,
            },
            reconciliation_batch_target_raw_transaction_bytes,
        },
        follow: CanonicalFollowSettings {
            poll_interval,
            lag_threshold_blocks,
            max_replacement_bytes,
        },
        run_overrides,
    };

    Ok(IngestCommandConfig {
        profile: config.deployment.preset,
        storage_data_dir,
        storage_full_blocks,
        storage_postgres,
        storage_segment_store,
        runtime_config,
        coverage,
        ingest_control_listen_addr,
        ingest_control_bearer_token_path,
        ingest_control_checkpoint_bearer_token_path,
        ingest_control_bearer_token,
        ingest_control_checkpoint_bearer_token,
        ingest_control_checkpoint_staging_root,
        ops_listen_addr,
        observability: config.observability,
        allow_public_bind,
        retention,
        tree_state_densification,
        tree_state_verification,
        spent_output_recording_enabled,
    })
}

fn resolve_spent_output_recording_enabled(
    profile: Option<DeploymentProfile>,
    section: IngestSpentOutputRecordingSection,
) -> bool {
    section.enabled.unwrap_or(!matches!(
        profile,
        Some(DeploymentProfile::LightWallet | DeploymentProfile::Wallet)
    ))
}

fn resolve_tree_state_verification(
    section: IngestTreeStateVerificationSection,
) -> Result<TreeStateVerificationConfig, ConfigError> {
    let defaults = TreeStateVerificationConfig::default();
    let max_rows_per_second = match section.max_rows_per_second {
        None => defaults.max_rows_per_second,
        Some(configured) => NonZeroU32::new(configured).ok_or_else(|| {
            ConfigError::invalid(
                "ingest.tree_state_verification.max_rows_per_second must be greater than zero",
            )
        })?,
    };
    Ok(TreeStateVerificationConfig {
        enabled: section.enabled.unwrap_or(defaults.enabled),
        max_rows_per_second,
    })
}

impl IngestCommandConfig {
    pub(super) fn construction_checkpoint_selection(&self) -> Option<TreeStateCheckpointSelection> {
        if self.runtime_config.storage_engine == StorageEngine::Postgres
            && self.profile == Some(DeploymentProfile::LightWallet)
        {
            Some(TreeStateCheckpointSelection::EveryBlock)
        } else {
            self.tree_state_densification.construction_selection()
        }
    }
}

fn resolve_densification_for_storage(
    storage_engine: StorageEngine,
    profile: Option<DeploymentProfile>,
    coverage: IngestCoverage,
    mut section: IngestTreeStateDensificationSection,
) -> Result<TreeStateDensificationConfig, ConfigError> {
    if storage_engine == StorageEngine::Postgres {
        let overrides = IngestTreeStateDensificationSection {
            enabled: section.enabled.filter(|enabled| *enabled),
            ..section
        };
        if !overrides.is_empty() {
            return Err(ConfigError::invalid(
                "ingest.tree_state_densification only accepts enabled = false for PostgreSQL storage",
            ));
        }
        section.enabled = Some(false);
    } else if coverage == IngestCoverage::WalletServing
        && profile != Some(DeploymentProfile::Explorer)
    {
        section.during_construction.get_or_insert(true);
    }
    resolve_tree_state_densification(section)
}

fn resolve_tree_state_densification(
    section: IngestTreeStateDensificationSection,
) -> Result<TreeStateDensificationConfig, ConfigError> {
    let defaults = TreeStateDensificationConfig::default();
    let nonzero = |configured: Option<u32>, default: NonZeroU32, field: &str| {
        configured.map_or(Ok(default), |configured| {
            NonZeroU32::new(configured)
                .ok_or_else(|| ConfigError::invalid(format!("{field} must be greater than zero")))
        })
    };
    let selection = match (section.selection, section.commitment_budget) {
        (None | Some(TreeStateSelectionName::EveryBlock), None) => {
            TreeStateCheckpointSelection::EveryBlock
        }
        (Some(TreeStateSelectionName::EveryBlock), Some(_)) => {
            return Err(ConfigError::invalid(
                "ingest.tree_state_densification.commitment_budget applies only to selection = \"commitment-budget\"",
            ));
        }
        (None | Some(TreeStateSelectionName::CommitmentBudget), budget) => {
            TreeStateCheckpointSelection::CommitmentBudget(nonzero(
                budget,
                NonZeroU32::new(DEFAULT_TREE_STATE_COMMITMENT_BUDGET).unwrap_or(NonZeroU32::MIN),
                "ingest.tree_state_densification.commitment_budget",
            )?)
        }
    };
    Ok(TreeStateDensificationConfig {
        enabled: section.enabled.unwrap_or(defaults.enabled),
        during_construction: section
            .during_construction
            .unwrap_or(defaults.during_construction),
        selection,
        workers: nonzero(
            section.workers,
            defaults.workers,
            "ingest.tree_state_densification.workers",
        )?,
        max_blocks_per_second: nonzero(
            section.max_blocks_per_second,
            defaults.max_blocks_per_second,
            "ingest.tree_state_densification.max_blocks_per_second",
        )?,
    })
}

fn guard_ingest_control_bearer_token(
    listen_addr: Option<SocketAddr>,
    bearer_token: Option<&zinder_runtime::BearerToken>,
) -> Result<(), ConfigError> {
    if listen_addr.is_some_and(|address| !address.ip().is_loopback()) && bearer_token.is_none() {
        return Err(ConfigError::invalid(
            "ingest_control.listen_addr outside loopback requires ingest_control.bearer_token_path or ingest_control.bearer_token",
        ));
    }
    Ok(())
}

fn apply_deployment_profile(config: &mut ZinderConfig) -> Result<(), ConfigError> {
    let Some(profile) = config.deployment.preset else {
        return Ok(());
    };
    let retention = profile
        .resolve_raw_blob_retention(config.storage.full_blocks, config.storage.raw_blob_policy)
        .map_err(|error| {
            let message = error.to_string();
            if message.contains("remove conflicting overrides") {
                error
            } else {
                ConfigError::invalid(format!("{message}; remove conflicting overrides"))
            }
        })?;
    let conflicting_coverage = config
        .ingest
        .run_overrides
        .coverage
        .is_some_and(|coverage| coverage != IngestCoverage::WalletServing);
    if conflicting_coverage {
        return Err(ConfigError::invalid(format!(
            "deployment.preset = \"{}\" requires wallet-serving coverage. To select this preset, remove conflicting ingest.run_overrides.coverage",
            profile.as_str(),
        )));
    }
    config.ingest.run_overrides.coverage = Some(IngestCoverage::WalletServing);
    config.storage.raw_blob_policy = Some(retention);
    Ok(())
}

fn resolve_raw_blob_policy(
    profile: Option<DeploymentProfile>,
    full_blocks: Option<bool>,
    configured_policy: Option<RawBlobPolicy>,
) -> Result<RawBlobPolicy, ConfigError> {
    if profile.is_some() {
        return Ok(configured_policy.unwrap_or(DEFAULT_RAW_BLOB_POLICY));
    }
    let resolved_retention = resolve_manual_raw_blob_retention(
        full_blocks,
        configured_policy.map(RawBlobPolicy::to_retention),
    )?;
    let resolved_policy = resolved_retention.map(RawBlobPolicy::from);
    Ok(resolved_policy.unwrap_or(DEFAULT_RAW_BLOB_POLICY))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn non_loopback_ingest_control_requires_bearer_token() {
        let error =
            guard_ingest_control_bearer_token(Some(SocketAddr::from(([0, 0, 0, 0], 8240))), None)
                .err()
                .unwrap_or_else(|| ConfigError::invalid("public ingest control was accepted"));

        assert!(
            error
                .to_string()
                .contains("outside loopback requires ingest_control.bearer_token_path or ingest_control.bearer_token")
        );
        assert!(
            guard_ingest_control_bearer_token(Some(SocketAddr::from(([127, 0, 0, 1], 8240))), None)
                .is_ok()
        );
    }

    #[test]
    fn tree_state_densification_defaults_to_every_block_and_accepts_a_commitment_budget() {
        let defaults =
            resolve_tree_state_densification(IngestTreeStateDensificationSection::default());
        assert_eq!(
            defaults.as_ref().ok(),
            Some(&TreeStateDensificationConfig::default())
        );
        assert!(matches!(
            defaults,
            Ok(TreeStateDensificationConfig {
                enabled: true,
                during_construction: false,
                selection: zinder_store::TreeStateCheckpointSelection::EveryBlock,
                workers,
                max_blocks_per_second,
            }) if workers.get() == 2 && max_blocks_per_second.get() == 500
        ));
        let budget_without_selection =
            resolve_tree_state_densification(IngestTreeStateDensificationSection {
                commitment_budget: Some(512),
                ..IngestTreeStateDensificationSection::default()
            });
        assert!(matches!(
            budget_without_selection,
            Ok(TreeStateDensificationConfig {
                selection: zinder_store::TreeStateCheckpointSelection::CommitmentBudget(budget),
                ..
            }) if budget.get() == 512
        ));
        assert!(matches!(
            resolve_tree_state_densification(IngestTreeStateDensificationSection {
                selection: Some(TreeStateSelectionName::EveryBlock),
                ..IngestTreeStateDensificationSection::default()
            }),
            Ok(TreeStateDensificationConfig {
                selection: zinder_store::TreeStateCheckpointSelection::EveryBlock,
                ..
            })
        ));
        let budgeted = resolve_tree_state_densification(IngestTreeStateDensificationSection {
            selection: Some(TreeStateSelectionName::CommitmentBudget),
            commitment_budget: Some(2_048),
            workers: Some(4),
            ..IngestTreeStateDensificationSection::default()
        });
        assert!(matches!(
            budgeted,
            Ok(TreeStateDensificationConfig {
                selection: zinder_store::TreeStateCheckpointSelection::CommitmentBudget(budget),
                workers,
                ..
            }) if budget.get() == 2_048 && workers.get() == 4
        ));
        let default_budget =
            resolve_tree_state_densification(IngestTreeStateDensificationSection {
                selection: Some(TreeStateSelectionName::CommitmentBudget),
                ..IngestTreeStateDensificationSection::default()
            });
        assert!(matches!(
            default_budget,
            Ok(TreeStateDensificationConfig {
                selection: zinder_store::TreeStateCheckpointSelection::CommitmentBudget(budget),
                ..
            }) if budget.get() == 1_024
        ));
    }

    #[test]
    fn tree_state_densification_rejects_zero_limits_and_a_stray_budget() {
        for (section, field) in [
            (
                IngestTreeStateDensificationSection {
                    workers: Some(0),
                    ..IngestTreeStateDensificationSection::default()
                },
                "ingest.tree_state_densification.workers",
            ),
            (
                IngestTreeStateDensificationSection {
                    max_blocks_per_second: Some(0),
                    ..IngestTreeStateDensificationSection::default()
                },
                "ingest.tree_state_densification.max_blocks_per_second",
            ),
            (
                IngestTreeStateDensificationSection {
                    selection: Some(TreeStateSelectionName::CommitmentBudget),
                    commitment_budget: Some(0),
                    ..IngestTreeStateDensificationSection::default()
                },
                "ingest.tree_state_densification.commitment_budget",
            ),
            (
                IngestTreeStateDensificationSection {
                    selection: Some(TreeStateSelectionName::EveryBlock),
                    commitment_budget: Some(1_024),
                    ..IngestTreeStateDensificationSection::default()
                },
                "ingest.tree_state_densification.commitment_budget",
            ),
        ] {
            let error = resolve_tree_state_densification(section)
                .err()
                .map_or_default(|error| error.to_string());
            assert!(error.contains(field), "{field}: {error}");
        }
    }

    #[test]
    fn spent_output_recording_defaults_off_for_wallet_presets_and_allows_override() {
        let default = IngestSpentOutputRecordingSection::default();
        assert!(!resolve_spent_output_recording_enabled(
            Some(DeploymentProfile::LightWallet),
            default
        ));
        assert!(!resolve_spent_output_recording_enabled(
            Some(DeploymentProfile::Wallet),
            default
        ));
        assert!(resolve_spent_output_recording_enabled(
            Some(DeploymentProfile::Explorer),
            default
        ));
        assert!(resolve_spent_output_recording_enabled(None, default));
        assert!(resolve_spent_output_recording_enabled(
            Some(DeploymentProfile::LightWallet),
            IngestSpentOutputRecordingSection {
                enabled: Some(true)
            }
        ));
        assert!(!resolve_spent_output_recording_enabled(
            Some(DeploymentProfile::Explorer),
            IngestSpentOutputRecordingSection {
                enabled: Some(false)
            }
        ));
    }

    #[test]
    fn tree_state_verification_defaults_to_on_at_a_conservative_rate_and_rejects_zero() {
        assert_eq!(
            resolve_tree_state_verification(IngestTreeStateVerificationSection::default()).ok(),
            Some(TreeStateVerificationConfig {
                enabled: true,
                max_rows_per_second: NonZeroU32::MIN.saturating_add(24),
            })
        );
        assert!(matches!(
            resolve_tree_state_verification(IngestTreeStateVerificationSection {
                enabled: Some(false),
                max_rows_per_second: Some(200),
            }),
            Ok(TreeStateVerificationConfig {
                enabled: false,
                max_rows_per_second,
            }) if max_rows_per_second.get() == 200
        ));
        let error = resolve_tree_state_verification(IngestTreeStateVerificationSection {
            max_rows_per_second: Some(0),
            ..IngestTreeStateVerificationSection::default()
        })
        .err()
        .map_or_default(|error| error.to_string());
        assert!(
            error.contains("ingest.tree_state_verification.max_rows_per_second"),
            "{error}"
        );
    }

    #[test]
    fn parse_node_source_accepts_zebra_json_rpc_and_zebra_indexer_grpc() {
        assert_eq!(
            parse_node_source("zebra-json-rpc").ok(),
            Some(NodeSourceKind::ZebraJsonRpc)
        );
        assert_eq!(
            parse_node_source("zebra-indexer-grpc").ok(),
            Some(NodeSourceKind::ZebraIndexerGrpc)
        );
        assert!(parse_node_source("unsupported-source").is_err());
    }

    #[test]
    fn validate_node_source_targets_requires_indexer_grpc_addr_on_primary_and_fallbacks()
    -> Result<(), Box<dyn std::error::Error>> {
        let rpc_only_section: NodeSection =
            toml::from_str("json_rpc_addr = \"http://127.0.0.1:8232\"")?;
        let with_indexer_section: NodeSection = toml::from_str(
            "json_rpc_addr = \"http://127.0.0.1:8232\"\n\
             indexer_grpc_addr = \"http://127.0.0.1:8231\"",
        )?;
        let rpc_only_target =
            NodeTarget::resolve(zinder_core::Network::ZcashRegtest, rpc_only_section)?;
        let with_indexer_target =
            NodeTarget::resolve(zinder_core::Network::ZcashRegtest, with_indexer_section)?;

        assert!(
            validate_node_source_targets(NodeSourceKind::ZebraJsonRpc, &rpc_only_target, &[])
                .is_ok()
        );

        let missing_primary =
            validate_node_source_targets(NodeSourceKind::ZebraIndexerGrpc, &rpc_only_target, &[])
                .err()
                .map_or_default(|error| error.to_string());
        assert!(
            missing_primary.contains("node.indexer_grpc_addr"),
            "{missing_primary}"
        );

        let missing_fallback = validate_node_source_targets(
            NodeSourceKind::ZebraIndexerGrpc,
            &with_indexer_target,
            &[rpc_only_target],
        )
        .err()
        .map_or_default(|error| error.to_string());
        assert!(
            missing_fallback.contains("node_fallbacks.1.indexer_grpc_addr"),
            "{missing_fallback}"
        );

        assert!(
            validate_node_source_targets(
                NodeSourceKind::ZebraIndexerGrpc,
                &with_indexer_target,
                std::slice::from_ref(&with_indexer_target),
            )
            .is_ok()
        );
        Ok(())
    }

    #[test]
    fn validate_node_source_targets_rejects_invalid_indexer_tls_combination()
    -> Result<(), Box<dyn std::error::Error>> {
        let invalid_tls_section: NodeSection = toml::from_str(
            "json_rpc_addr = \"http://127.0.0.1:8232\"\n\
             indexer_grpc_addr = \"http://127.0.0.1:8231\"\n\
             [indexer_tls]\n\
             server_name = \"zebra.internal\"",
        )?;
        let tls_error =
            NodeTarget::resolve(zinder_core::Network::ZcashRegtest, invalid_tls_section)
                .err()
                .map_or_default(|error| error.to_string());
        assert!(
            tls_error.contains("node.indexer_tls requires an https:// node.indexer_grpc_addr"),
            "{tls_error}"
        );
        Ok(())
    }

    fn postgres_ingest_env() -> [(String, String); 10] {
        [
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
                "ZINDER_STORAGE__POSTGRES__WRITE_URL".to_owned(),
                "postgres://writer:supersecret@127.0.0.1:5432/zinder".to_owned(),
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
        ]
    }

    #[test]
    fn postgres_storage_resolves_light_wallet_redacts_secrets_and_rejects_unsupported()
    -> Result<(), Box<dyn std::error::Error>> {
        let env = postgres_ingest_env().into_iter().chain([(
            "ZINDER_DEPLOYMENT__PRESET".to_owned(),
            "light-wallet".to_owned(),
        )]);
        let loaded = load_ingest_config_with_env(None, IngestConfigOverrides::default(), env)?;
        assert_eq!(
            loaded.runtime_config.storage_engine,
            StorageEngine::Postgres
        );
        assert!(loaded.runtime_config.postgres_writer.is_some());
        assert!(loaded.runtime_config.segment_store.is_some());
        assert!(loaded.ingest_control_listen_addr.is_none());
        assert!(!loaded.tree_state_densification.enabled);
        assert_eq!(
            loaded.construction_checkpoint_selection(),
            Some(TreeStateCheckpointSelection::EveryBlock),
        );
        assert!(loaded.tree_state_verification.enabled);
        let expected_hashers = detected_logical_core_count().map_or(1, |cpus| cpus.get().min(8));
        assert_eq!(
            loaded
                .runtime_config
                .construction
                .pipeline_limits
                .tree_hashing_workers
                .get(),
            expected_hashers
        );

        let rendered = redacted_ingest_config_toml(&loaded)?;
        assert!(!rendered.contains("supersecret"), "{rendered}");
        assert!(!rendered.contains("key-secret-id"), "{rendered}");
        assert!(!rendered.contains("key-secret-val"), "{rendered}");
        assert!(rendered.contains("engine = \"postgres\""), "{rendered}");
        Ok(())
    }

    #[test]
    fn postgres_writer_id_round_trips_and_rejects_ambiguous_names() -> eyre::Result<()> {
        let load = |id: &str| {
            let env = postgres_ingest_env().into_iter().chain([
                (
                    "ZINDER_DEPLOYMENT__PRESET".to_owned(),
                    "light-wallet".to_owned(),
                ),
                (
                    "ZINDER_STORAGE__POSTGRES__WRITER_ID".to_owned(),
                    id.to_owned(),
                ),
            ]);
            load_ingest_config_with_env(None, IngestConfigOverrides::default(), env)
        };
        let config = load("index-0")?;
        assert_eq!(
            config.storage_postgres.writer_id.as_deref(),
            Some("index-0")
        );
        let rendered = redacted_ingest_config_toml(&config)?;
        let parsed: toml::Value = toml::from_str(&rendered)?;
        assert_eq!(
            parsed["storage"]["postgres"]["writer_id"].as_str(),
            Some("index-0")
        );
        let from_file: ZinderConfig = toml::from_str("[storage.postgres]\nwriter_id = 'index-0'")?;
        assert_eq!(
            from_file.storage.postgres.writer_id,
            config.storage_postgres.writer_id
        );
        for invalid in ["", " ", " index-0", "index-0 ", "a\nb"] {
            assert!(load(invalid).is_err(), "{invalid:?}");
        }
        Ok(())
    }

    #[test]
    fn postgres_checkpoint_selection_is_scoped_to_the_light_wallet_preset()
    -> Result<(), Box<dyn std::error::Error>> {
        for (key, configured, expected) in [
            (
                "ZINDER_DEPLOYMENT__PRESET",
                "light-wallet",
                Some(TreeStateCheckpointSelection::EveryBlock),
            ),
            ("ZINDER_DEPLOYMENT__PRESET", "explorer", None),
            ("ZINDER_INGEST__RUN_OVERRIDES__COVERAGE", "explicit", None),
            (
                "ZINDER_INGEST__RUN_OVERRIDES__COVERAGE",
                "wallet-serving",
                None,
            ),
        ] {
            let env = postgres_ingest_env()
                .into_iter()
                .chain([(key.to_owned(), configured.to_owned())]);
            let resolved =
                load_ingest_config_with_env(None, IngestConfigOverrides::default(), env)?;
            assert_eq!(
                resolved.construction_checkpoint_selection(),
                expected,
                "{configured}"
            );
        }
        Ok(())
    }

    #[test]
    fn postgres_rejects_ignored_rocksdb_densification_overrides()
    -> Result<(), Box<dyn std::error::Error>> {
        let light_wallet = || {
            postgres_ingest_env().into_iter().chain([(
                "ZINDER_DEPLOYMENT__PRESET".to_owned(),
                "light-wallet".to_owned(),
            )])
        };
        for (key, configured) in [
            ("ENABLED", "true"),
            ("DURING_CONSTRUCTION", "false"),
            ("SELECTION", "every-block"),
            ("COMMITMENT_BUDGET", "100"),
            ("WORKERS", "1"),
            ("MAX_BLOCKS_PER_SECOND", "10"),
        ] {
            let env = light_wallet().chain([(
                format!("ZINDER_INGEST__TREE_STATE_DENSIFICATION__{key}"),
                configured.to_owned(),
            )]);
            let error = load_ingest_config_with_env(None, IngestConfigOverrides::default(), env)
                .err()
                .ok_or("accepted unsupported PostgreSQL densification setting")?;
            assert!(
                error
                    .to_string()
                    .contains("ingest.tree_state_densification only accepts enabled = false")
            );
        }
        let env = light_wallet().chain([(
            "ZINDER_INGEST__TREE_STATE_DENSIFICATION__ENABLED".to_owned(),
            "false".to_owned(),
        )]);
        let resolved = load_ingest_config_with_env(None, IngestConfigOverrides::default(), env)?;
        assert_eq!(
            resolved.construction_checkpoint_selection(),
            Some(TreeStateCheckpointSelection::EveryBlock)
        );
        assert!(!redacted_ingest_config_toml(&resolved)?.contains("tree_state_densification"));
        Ok(())
    }

    #[test]
    fn postgres_storage_serves_wallet_profile() {
        let wallet_env = [
            ("ZINDER_DEPLOYMENT__PRESET".to_owned(), "wallet".to_owned()),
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
                "ZINDER_STORAGE__POSTGRES__WRITE_URL".to_owned(),
                "postgres://writer:pw@127.0.0.1:5432/zinder".to_owned(),
            ),
            (
                "ZINDER_STORAGE__SEGMENT_STORE__BACKEND".to_owned(),
                "fs".to_owned(),
            ),
            (
                "ZINDER_STORAGE__SEGMENT_STORE__PATH".to_owned(),
                "/tmp/segments".to_owned(),
            ),
        ];
        let wallet =
            load_ingest_config_with_env(None, IngestConfigOverrides::default(), wallet_env);
        assert!(wallet.is_ok(), "{:?}", wallet.as_ref().err());
    }

    #[test]
    fn chain_event_retention_shorter_than_serving_pin_window_is_rejected()
    -> Result<(), Box<dyn std::error::Error>> {
        let env = postgres_ingest_env().into_iter().chain([
            (
                "ZINDER_RETENTION__CHAIN_EVENT_RETENTION_HOURS".to_owned(),
                "1".to_owned(),
            ),
            (
                "ZINDER_RETENTION__CURSOR_AT_RISK_WARNING_HOURS".to_owned(),
                "0".to_owned(),
            ),
            (
                "ZINDER_STORAGE__SERVING_PAIR_STALENESS_CEILING_MS".to_owned(),
                "3600000".to_owned(),
            ),
            (
                "ZINDER_QUERY__EPOCH_PIN_RETENTION_SECONDS".to_owned(),
                "60".to_owned(),
            ),
        ]);
        let error = load_ingest_config_with_env(None, IngestConfigOverrides::default(), env)
            .err()
            .ok_or("accepted retention window shorter than staleness ceiling + pin retention")?;
        assert!(
            error
                .to_string()
                .contains("retention.chain_event_retention_hours"),
            "{error}"
        );
        Ok(())
    }
}
