//! Individual read-only checks executed by `zinder doctor`.

use std::{
    fs,
    net::{IpAddr, Ipv4Addr, Ipv6Addr, SocketAddr},
    path::{Path, PathBuf},
    time::Duration,
};

use reqwest::StatusCode;
use serde::Deserialize;
use zinder_core::{
    BlockHeight, Network,
    wire::{encode_rpc_block_hash_hex, encode_zinder_native_chain_name},
};
use zinder_ingest::REQUIRED_INGEST_NODE_CAPABILITIES;
use zinder_runtime::{
    DeploymentProfile, StorageEngine, ZinderConfig, validate_optional_data_dir,
    validate_optional_path,
};
use zinder_source::{
    NodeCapability, NodeSource, NodeStorageMode, NodeTarget, SourceError,
    ZebraIndexerChannelOptions, ZebraIndexerSourceTarget, ZebraJsonRpcSource,
    connect_zebra_indexer_channel, redact_diagnostic, redact_endpoint_url, redact_untrusted_text,
    validate_zebra_indexer_endpoint,
};
use zinder_store::{
    RocksDbCanonicalStore,
    schema_admission::{AdmissionContext, AdmissionDecision, ReasonCode, SchemaAssessment},
};
use zinder_wallet_rocksdb::RocksDbWalletStore;

use super::{
    DoctorReport,
    report::{CheckStatus, DoctorCheck, RedactedSummary},
};
use crate::{
    cli::{ConfigScopeArgs, DoctorArgs},
    config::{
        self, ConfigScope,
        plan::{
            load_combined_config, resolve_canonical_primary, resolve_deployment_profile,
            resolve_wallet_primary,
        },
    },
    http_origin,
};

const DEFAULT_DOCTOR_TIMEOUT: Duration = Duration::from_secs(10);
const MAX_READYZ_BODY_BYTES: usize = 64 * 1024;
const DIAGNOSTIC_MAX_LEN: usize = 240;

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum CanonicalStoreState {
    Empty,
    Existing,
    Unknown,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum PrunedOutcome {
    Archive,
    Unverified,
    Disallowed,
}

struct ConfigOutcome {
    network: Network,
    profile: DeploymentProfile,
    readers_only: bool,
    storage_engine: StorageEngine,
    loaded: ZinderConfig,
    canonical_path: PathBuf,
    wallet_path: Option<PathBuf>,
    secrets: Vec<String>,
}

pub(super) async fn run_checks(args: &DoctorArgs) -> DoctorReport {
    let mut checks = Vec::new();
    let (config_outcome, collected_secrets) = check_config(args, &mut checks);
    let Some(config_outcome) = config_outcome else {
        if let Some(ops_addr) = args.ops_addr {
            let refs: Vec<&str> = collected_secrets.iter().map(String::as_str).collect();
            checks.push(check_ops_readyz(ops_addr, None, None, &refs).await);
        }
        return DoctorReport::new(None, checks);
    };

    let secret_refs: Vec<&str> = config_outcome.secrets.iter().map(String::as_str).collect();
    let store_state = if config_outcome.storage_engine == StorageEngine::Postgres {
        checks.push(DoctorCheck::skip(
            "storage",
            "storage.engine is postgres; local RocksDB directory checks skipped",
        ));
        CanonicalStoreState::Unknown
    } else {
        check_local_storage(&config_outcome, &secret_refs, &mut checks)
    };

    let summary = build_summary(&config_outcome);
    let node_tip =
        check_upstream_node(&config_outcome, store_state, &secret_refs, &mut checks).await;

    if let Some(ops_addr) = args.ops_addr {
        checks.push(
            check_ops_readyz(
                ops_addr,
                Some(config_outcome.network),
                node_tip,
                &secret_refs,
            )
            .await,
        );
    }

    DoctorReport::new(Some(summary), checks)
}

fn check_config(
    args: &DoctorArgs,
    checks: &mut Vec<DoctorCheck>,
) -> (Option<ConfigOutcome>, Vec<String>) {
    let scope_args = ConfigScopeArgs {
        preset: args.preset,
        readers_only: args.readers_only,
        full_blocks: false,
        data_dir: args.data_dir.clone(),
        config_path: args.config_path.clone(),
    };
    let env_entries: Vec<(String, String)> = std::env::vars().collect();
    let mut raw_secrets = collect_env_secrets(&env_entries);
    collect_raw_toml_secrets(args.config_path.as_deref(), &mut raw_secrets);
    let raw_refs: Vec<&str> = raw_secrets.iter().map(String::as_str).collect();
    let base_scope = ConfigScope::serve(scope_args.clone());
    let loaded = match load_combined_config(&base_scope, &env_entries) {
        Ok(loaded) => loaded,
        Err(error) => {
            checks.push(DoctorCheck::fail(
                "config",
                scrub_config_error(&error.to_string(), &raw_refs),
            ));
            return (None, raw_secrets);
        }
    };
    let secrets = collect_config_secrets(&loaded, raw_secrets);
    let secret_refs: Vec<&str> = secrets.iter().map(String::as_str).collect();

    let network = match loaded.network.clone().resolve() {
        Ok(network) => network,
        Err(error) => {
            checks.push(DoctorCheck::fail(
                "config",
                scrub_config_error(&error.to_string(), &secret_refs),
            ));
            return (None, secrets);
        }
    };
    let profile = resolve_deployment_profile(&base_scope, &loaded);
    let storage_engine = loaded.storage.engine.unwrap_or_default();
    let validation_scope = if storage_engine == StorageEngine::Postgres && !args.readers_only {
        ConfigScope::index(scope_args)
    } else {
        base_scope
    };
    let validated = config::prepare_supervision_plan_with_env(&validation_scope, env_entries)
        .map_err(|error| error.to_string())
        .and_then(|_| resolve_store_paths(args, &loaded, profile));
    let (canonical_path, wallet_path) = match validated {
        Ok(paths) => paths,
        Err(message) => {
            checks.push(DoctorCheck::fail(
                "config",
                scrub_config_error(&message, &secret_refs),
            ));
            return (None, secrets);
        }
    };
    let mode_label = if args.readers_only {
        "reader-only"
    } else {
        "full"
    };
    checks.push(DoctorCheck::pass(
        "config",
        format!(
            "valid {} ({mode_label}) config for {}",
            profile.as_str(),
            encode_zinder_native_chain_name(network)
        ),
    ));
    (
        Some(ConfigOutcome {
            network,
            profile,
            readers_only: args.readers_only,
            storage_engine,
            loaded,
            canonical_path,
            wallet_path,
            secrets,
        }),
        Vec::new(),
    )
}

fn resolve_store_paths(
    args: &DoctorArgs,
    loaded: &ZinderConfig,
    profile: DeploymentProfile,
) -> Result<(PathBuf, Option<PathBuf>), String> {
    let cli_data_dir =
        validate_optional_data_dir(args.data_dir.clone()).map_err(|error| error.to_string())?;
    let config_data_dir = validate_optional_data_dir(loaded.storage.data_dir.clone())
        .map_err(|error| error.to_string())?;
    validate_optional_path(loaded.storage.path.clone(), "storage.path")
        .map_err(|error| error.to_string())?;
    let data_dir = cli_data_dir.or(config_data_dir);
    let canonical_path = resolve_canonical_primary(&loaded.storage, data_dir.as_deref());
    let wallet_path = if profile == DeploymentProfile::LightWallet {
        None
    } else {
        validate_optional_path(loaded.wallet.path.clone(), "wallet.path")
            .map_err(|error| error.to_string())?;
        resolve_wallet_primary(profile, &loaded.wallet, data_dir.as_deref())
    };
    Ok((canonical_path, wallet_path))
}

fn build_summary(outcome: &ConfigOutcome) -> RedactedSummary {
    let storage_engine = match outcome.storage_engine {
        StorageEngine::Rocksdb => "rocksdb",
        StorageEngine::Postgres => "postgres",
    };
    let auth_method = match outcome.loaded.node.auth.method.as_deref() {
        Some("basic") => "basic",
        Some("cookie") => "cookie",
        Some("none") | None => "none",
        Some(_) => "other",
    };
    let node_json_rpc_addr = outcome
        .loaded
        .node
        .json_rpc_addr
        .as_deref()
        .map(|addr| redact_endpoint_url(addr).into_owned());
    let node_indexer_grpc_addr = outcome
        .loaded
        .node
        .indexer_grpc_addr
        .as_deref()
        .filter(|addr| !addr.eq_ignore_ascii_case("none"))
        .map(|addr| redact_endpoint_url(addr).into_owned());
    let ops_listen_addr = match outcome.loaded.ops.listen_addr {
        zinder_runtime::Toggle::Enabled(addr) => Some(addr.to_string()),
        zinder_runtime::Toggle::Disabled => Some("none".to_owned()),
        zinder_runtime::Toggle::Defaulted => None,
    };
    RedactedSummary {
        preset: outcome.profile.as_str(),
        readers_only: outcome.readers_only,
        network: encode_zinder_native_chain_name(outcome.network),
        storage_engine,
        node_json_rpc_addr,
        node_indexer_grpc_addr,
        node_auth_method: auth_method,
        ops_listen_addr,
        lightwalletd_listen_addr: outcome.loaded.lightwalletd.listen_addr.clone(),
        query_listen_addr: outcome.loaded.query.listen_addr.clone(),
        explorer_listen_addr: outcome.loaded.explorer_query.listen_addr.clone(),
    }
}

fn check_local_storage(
    outcome: &ConfigOutcome,
    secrets: &[&str],
    checks: &mut Vec<DoctorCheck>,
) -> CanonicalStoreState {
    let require_writable = !outcome.readers_only;
    checks.push(check_directory_access(
        "storage_canonical_dir",
        &outcome.canonical_path,
        require_writable,
    ));
    let (canonical_check, store_state) = inspect_canonical_admission(
        &outcome.canonical_path,
        outcome.network,
        outcome.readers_only,
        secrets,
    );
    checks.push(canonical_check);

    if let Some(wallet_path) = &outcome.wallet_path {
        checks.push(check_directory_access(
            "storage_wallet_dir",
            wallet_path,
            require_writable,
        ));
        checks.push(inspect_wallet_admission(
            wallet_path,
            outcome.network,
            outcome.readers_only,
            secrets,
        ));
    }
    store_state
}

fn check_directory_access(
    name: &'static str,
    target: &Path,
    require_writable: bool,
) -> DoctorCheck {
    let Some(existing) = nearest_existing_ancestor(target) else {
        return DoctorCheck::fail(
            name,
            format!(
                "no existing parent directory found for {}",
                target.display()
            ),
        );
    };
    let metadata = match fs::metadata(existing) {
        Ok(metadata) => metadata,
        Err(error) => {
            return DoctorCheck::fail(name, format!("cannot stat {}: {error}", existing.display()));
        }
    };
    if !metadata.is_dir() {
        return DoctorCheck::fail(name, format!("{} is not a directory", existing.display()));
    }
    if let Err(error) = fs::read_dir(existing) {
        return DoctorCheck::fail(
            name,
            format!("directory {} is not readable: {error}", existing.display()),
        );
    }
    if require_writable && !is_directory_writable(existing, &metadata) {
        return DoctorCheck::fail(
            name,
            format!("directory {} is not writable", existing.display()),
        );
    }
    let access_desc = if require_writable {
        "readable and writable"
    } else {
        "readable"
    };
    let target_desc =
        if existing == target || (target.as_os_str().is_empty() && existing == Path::new(".")) {
            format!("exists and is {access_desc}")
        } else {
            format!(
                "not yet created; nearest parent ({}) is {access_desc}",
                existing.display()
            )
        };
    DoctorCheck::pass(name, format!("{} ({target_desc})", target.display()))
}

fn nearest_existing_ancestor(path: &Path) -> Option<&Path> {
    path.ancestors()
        .map(|candidate| {
            if candidate.as_os_str().is_empty() {
                Path::new(".")
            } else {
                candidate
            }
        })
        .find(|candidate| candidate.exists())
}

#[cfg(unix)]
fn is_directory_writable(dir: &Path, _metadata: &fs::Metadata) -> bool {
    use rustix::fs::{Access, AtFlags, CWD, accessat};

    accessat(
        CWD,
        dir,
        Access::WRITE_OK | Access::EXEC_OK,
        AtFlags::EACCESS,
    )
    .is_ok()
}

#[cfg(not(unix))]
fn is_directory_writable(_dir: &Path, metadata: &fs::Metadata) -> bool {
    !metadata.permissions().readonly()
}

fn inspect_canonical_admission(
    path: &Path,
    network: Network,
    readers_only: bool,
    secrets: &[&str],
) -> (DoctorCheck, CanonicalStoreState) {
    let observation = match RocksDbCanonicalStore::observe_schema(path) {
        Ok(observation) => observation,
        Err(error) => {
            return (
                DoctorCheck::fail(
                    "storage_canonical_schema",
                    scrub_config_error(&error.to_string(), secrets),
                ),
                CanonicalStoreState::Unknown,
            );
        }
    };
    let assessment =
        AdmissionContext::new(RocksDbCanonicalStore::schema_support(), network).assess(observation);
    let store_state = if assessment.code() == Some(ReasonCode::StoreUninitialized) {
        CanonicalStoreState::Empty
    } else {
        CanonicalStoreState::Existing
    };
    (
        admission_to_check("storage_canonical_schema", &assessment, readers_only),
        store_state,
    )
}

fn inspect_wallet_admission(
    path: &Path,
    network: Network,
    readers_only: bool,
    secrets: &[&str],
) -> DoctorCheck {
    let observation = match RocksDbWalletStore::observe_schema(path) {
        Ok(observation) => observation,
        Err(error) => {
            return DoctorCheck::fail(
                "storage_wallet_schema",
                scrub_config_error(&error.to_string(), secrets),
            );
        }
    };
    let assessment =
        AdmissionContext::new(RocksDbWalletStore::schema_support(), network).assess(observation);
    admission_to_check("storage_wallet_schema", &assessment, readers_only)
}

fn admission_to_check(
    name: &'static str,
    assessment: &SchemaAssessment,
    readers_only: bool,
) -> DoctorCheck {
    match assessment.decision() {
        AdmissionDecision::Open(_) => {
            DoctorCheck::pass(name, "store schema is compatible with this binary")
        }
        AdmissionDecision::Pending { .. } => match assessment.code() {
            Some(ReasonCode::StoreUninitialized) if readers_only => DoctorCheck::warn(
                name,
                "no store at this path; a reader waits for the writer to create it",
            ),
            Some(ReasonCode::StoreUninitialized) => {
                DoctorCheck::pass(name, "empty location; store initializes on first start")
            }
            Some(code) => DoctorCheck::warn(name, format!("pending store action: {code}")),
            None => DoctorCheck::warn(name, "pending store action"),
        },
        AdmissionDecision::AwaitingRecordedStep { .. } => assessment.code().map_or_else(
            || DoctorCheck::warn(name, "store awaits a recorded upgrade step"),
            |code| DoctorCheck::warn(name, format!("store awaits a recorded step: {code}")),
        ),
        AdmissionDecision::Blocked { .. } => assessment.code().map_or_else(
            || DoctorCheck::fail(name, "store blocked"),
            |code| DoctorCheck::fail(name, format!("store blocked: {code}")),
        ),
        AdmissionDecision::Refused(_) => assessment.code().map_or_else(
            || DoctorCheck::fail(name, "store refused by schema admission"),
            |code| DoctorCheck::fail(name, format!("store refused: {code}")),
        ),
    }
}

async fn check_upstream_node(
    outcome: &ConfigOutcome,
    store_state: CanonicalStoreState,
    secrets: &[&str],
    checks: &mut Vec<DoctorCheck>,
) -> Option<u32> {
    if outcome.readers_only && outcome.loaded.node.json_rpc_addr.is_none() {
        checks.push(DoctorCheck::skip(
            "node_rpc",
            "no [node] configured; skipped for reader-only topology",
        ));
        return None;
    }
    let target = match NodeTarget::resolve(outcome.network, outcome.loaded.node.clone()) {
        Ok(target) => target,
        Err(error) => {
            checks.push(DoctorCheck::fail(
                "node_rpc",
                scrub_config_error(&error.to_string(), secrets),
            ));
            return None;
        }
    };
    let probe_timeout = target.request_timeout.min(DEFAULT_DOCTOR_TIMEOUT);
    let source = match ZebraJsonRpcSource::from_node_target(&target) {
        Ok(source) => source,
        Err(error) => {
            checks.push(DoctorCheck::fail(
                "node_rpc",
                scrub_config_error(&error.to_string(), secrets),
            ));
            return None;
        }
    };

    let (tip_height, unreachable) = check_node_tip(&source, probe_timeout, secrets, checks).await;
    if unreachable {
        checks.push(DoctorCheck::skip(
            "node_network",
            "skipped because node JSON-RPC endpoint was unreachable",
        ));
        if !outcome.readers_only {
            checks.push(DoctorCheck::skip(
                "node_storage",
                "skipped because node JSON-RPC endpoint was unreachable",
            ));
            checks.push(DoctorCheck::skip(
                "node_capabilities",
                "skipped because node JSON-RPC endpoint was unreachable",
            ));
        }
    } else {
        check_node_network(&source, outcome.network, probe_timeout, secrets, checks).await;
        if outcome.readers_only {
            checks.push(DoctorCheck::skip(
                "node_storage",
                "skipped in reader-only mode",
            ));
            checks.push(DoctorCheck::skip(
                "node_capabilities",
                "skipped ingest-only capability checks in reader-only mode",
            ));
        } else {
            let pruned_outcome =
                check_node_storage(&source, store_state, probe_timeout, secrets, checks).await;
            check_node_capabilities(&source, pruned_outcome, probe_timeout, secrets, checks).await;
        }
    }

    if !outcome.readers_only
        && let Some(indexer_target) = ZebraIndexerSourceTarget::from_node_target(&target)
    {
        checks.push(check_indexer_grpc(&indexer_target, probe_timeout, secrets).await);
    }

    tip_height
}

async fn check_node_tip(
    source: &ZebraJsonRpcSource,
    timeout: Duration,
    secrets: &[&str],
    checks: &mut Vec<DoctorCheck>,
) -> (Option<u32>, bool) {
    match tokio::time::timeout(timeout, source.tip_id()).await {
        Ok(Ok(tip)) => {
            checks.push(DoctorCheck::pass(
                "node_rpc",
                format!(
                    "tip height {} ({})",
                    tip.height.value(),
                    encode_rpc_block_hash_hex(tip.hash)
                ),
            ));
            (Some(tip.height.value()), false)
        }
        Ok(Err(error)) => {
            let unreachable = matches!(error, SourceError::NodeUnavailable { .. });
            checks.push(DoctorCheck::fail(
                "node_rpc",
                scrub_untrusted(&error.to_string(), secrets),
            ));
            (None, unreachable)
        }
        Err(_) => {
            checks.push(DoctorCheck::fail("node_rpc", "timed out waiting for tip"));
            (None, true)
        }
    }
}

async fn check_node_network(
    source: &ZebraJsonRpcSource,
    network: Network,
    timeout: Duration,
    secrets: &[&str],
    checks: &mut Vec<DoctorCheck>,
) {
    let expected = network.genesis_hash();
    let outcome = tokio::time::timeout(timeout, source.fetch_block_hash(BlockHeight::new(0))).await;
    match outcome {
        Ok(Ok(observed)) if observed == expected => {
            checks.push(DoctorCheck::pass(
                "node_network",
                format!(
                    "genesis matches {} ({})",
                    encode_zinder_native_chain_name(network),
                    encode_rpc_block_hash_hex(observed)
                ),
            ));
        }
        Ok(Ok(observed)) => {
            checks.push(DoctorCheck::fail(
                "node_network",
                format!(
                    "genesis mismatch: expected {} for {}, got {}",
                    encode_rpc_block_hash_hex(expected),
                    encode_zinder_native_chain_name(network),
                    encode_rpc_block_hash_hex(observed)
                ),
            ));
        }
        Ok(Err(error)) => {
            checks.push(DoctorCheck::fail(
                "node_network",
                scrub_untrusted(&error.to_string(), secrets),
            ));
        }
        Err(_) => {
            checks.push(DoctorCheck::fail(
                "node_network",
                "timed out fetching genesis block hash",
            ));
        }
    }
}

async fn check_node_storage(
    source: &ZebraJsonRpcSource,
    store_state: CanonicalStoreState,
    timeout: Duration,
    secrets: &[&str],
    checks: &mut Vec<DoctorCheck>,
) -> PrunedOutcome {
    match tokio::time::timeout(timeout, source.fetch_storage_mode()).await {
        Ok(Ok(NodeStorageMode::Archive)) => {
            checks.push(DoctorCheck::pass("node_storage", "archive (pruned=false)"));
            PrunedOutcome::Archive
        }
        Ok(Ok(NodeStorageMode::Pruned {
            earliest_retained_height,
        })) => classify_pruned_storage(store_state, earliest_retained_height.value(), checks),
        Ok(Ok(NodeStorageMode::PrunedHorizonUnverifiable)) => {
            checks.push(DoctorCheck::fail(
                "node_storage",
                "pruned storage horizon is missing or unverifiable",
            ));
            PrunedOutcome::Disallowed
        }
        Ok(Ok(NodeStorageMode::Unreported)) => {
            checks.push(DoctorCheck::fail(
                "node_storage",
                "node did not report storage pruning mode in getblockchaininfo",
            ));
            PrunedOutcome::Disallowed
        }
        Ok(Ok(_)) => {
            checks.push(DoctorCheck::fail(
                "node_storage",
                "node reported an unrecognized storage mode",
            ));
            PrunedOutcome::Disallowed
        }
        Ok(Err(error)) => {
            checks.push(DoctorCheck::fail(
                "node_storage",
                scrub_untrusted(&error.to_string(), secrets),
            ));
            PrunedOutcome::Disallowed
        }
        Err(_) => {
            checks.push(DoctorCheck::fail(
                "node_storage",
                "timed out reading getblockchaininfo storage mode",
            ));
            PrunedOutcome::Disallowed
        }
    }
}

fn classify_pruned_storage(
    store_state: CanonicalStoreState,
    earliest_retained_height: u32,
    checks: &mut Vec<DoctorCheck>,
) -> PrunedOutcome {
    let detail =
        format!("pruned node retaining full blocks from height {earliest_retained_height}");
    match store_state {
        CanonicalStoreState::Empty => {
            checks.push(DoctorCheck::fail(
                "node_storage",
                format!("{detail}; fresh canonical store requires archive storage"),
            ));
            PrunedOutcome::Disallowed
        }
        CanonicalStoreState::Existing => {
            checks.push(DoctorCheck::warn(
                "node_storage",
                format!("{detail}; recovery-floor coverage was not verified read-only"),
            ));
            PrunedOutcome::Unverified
        }
        CanonicalStoreState::Unknown => {
            checks.push(DoctorCheck::warn(
                "node_storage",
                format!(
                    "{detail}; store state is unknown and recovery-floor coverage was not verified"
                ),
            ));
            PrunedOutcome::Unverified
        }
    }
}

async fn check_node_capabilities(
    source: &ZebraJsonRpcSource,
    pruned_outcome: PrunedOutcome,
    timeout: Duration,
    secrets: &[&str],
    checks: &mut Vec<DoctorCheck>,
) {
    let discovered = match tokio::time::timeout(timeout, source.probe_capabilities()).await {
        Ok(Ok(capabilities)) => capabilities,
        Ok(Err(error)) => {
            checks.push(DoctorCheck::fail(
                "node_capabilities",
                scrub_untrusted(&error.to_string(), secrets),
            ));
            return;
        }
        Err(_) => {
            checks.push(DoctorCheck::fail(
                "node_capabilities",
                "timed out probing rpc.discover capabilities",
            ));
            return;
        }
    };
    let defer_historical = pruned_outcome == PrunedOutcome::Unverified;
    let missing: Vec<&'static str> = REQUIRED_INGEST_NODE_CAPABILITIES
        .iter()
        .copied()
        .filter(|required| {
            !(discovered.supports(*required)
                || defer_historical && *required == NodeCapability::HistoricalBlockBodies)
        })
        .map(NodeCapability::name)
        .collect();
    if missing.is_empty() && defer_historical {
        checks.push(DoctorCheck::warn(
            "node_capabilities",
            "required discovery capabilities present; historical_block_bodies unverified on pruned node",
        ));
    } else if missing.is_empty() {
        checks.push(DoctorCheck::pass(
            "node_capabilities",
            "all required rpc.discover capabilities present",
        ));
    } else {
        checks.push(DoctorCheck::fail(
            "node_capabilities",
            format!("missing required capabilities: {}", missing.join(", ")),
        ));
    }
}

async fn check_indexer_grpc(
    target: &ZebraIndexerSourceTarget,
    timeout: Duration,
    secrets: &[&str],
) -> DoctorCheck {
    let redacted = redact_endpoint_url(&target.endpoint_url);
    if let Err(error) = validate_zebra_indexer_endpoint(target) {
        return DoctorCheck::fail(
            "node_indexer_grpc",
            format!(
                "{redacted}: {}",
                scrub_config_error(&error.to_string(), secrets)
            ),
        );
    }
    let options = ZebraIndexerChannelOptions {
        connect_timeout: timeout,
        request_timeout: timeout,
    };
    match connect_zebra_indexer_channel(target, options).await {
        Ok(_channel) => DoctorCheck::pass("node_indexer_grpc", format!("reachable at {redacted}")),
        Err(error) => DoctorCheck::fail(
            "node_indexer_grpc",
            format!(
                "{redacted}: {}",
                scrub_untrusted(&error.to_string(), secrets)
            ),
        ),
    }
}

#[derive(Deserialize)]
struct ReadyzPayload {
    status: String,
    #[serde(default)]
    network: Option<String>,
    #[serde(default)]
    phase: Option<String>,
    #[serde(default)]
    cause: Option<serde_json::Value>,
    #[serde(default)]
    current_height: Option<u32>,
    #[serde(default)]
    target_height: Option<u32>,
    #[serde(default)]
    roles: Option<Vec<ReadyzRole>>,
}

impl ReadyzPayload {
    fn has_recognized_shape(&self) -> bool {
        let supervisor_shape = self.roles.as_deref().is_some_and(|roles| !roles.is_empty());
        let role_shape = self.roles.is_none() && self.cause.is_some();
        supervisor_shape || role_shape
    }
}

#[derive(Deserialize)]
struct HealthzPayload {
    #[serde(default)]
    network: Option<String>,
}

#[derive(Deserialize)]
struct ReadyzRole {
    role: String,
    required: bool,
    ready: bool,
}

async fn check_ops_readyz(
    ops_addr: SocketAddr,
    expected_network: Option<Network>,
    node_tip: Option<u32>,
    secrets: &[&str],
) -> DoctorCheck {
    let target = normalize_probe_addr(ops_addr);
    let url = format!("http://{target}/readyz");
    let client = match http_origin::direct_client(DEFAULT_DOCTOR_TIMEOUT)
        .http1_only()
        .build()
    {
        Ok(client) => client,
        Err(error) => {
            return DoctorCheck::fail(
                "ops_readyz",
                scrub_config_error(&error.to_string(), secrets),
            );
        }
    };
    let (http_status, body) = match fetch_bounded_text(&client, &url, MAX_READYZ_BODY_BYTES).await {
        Ok(fetched) => fetched,
        Err(detail) => {
            return DoctorCheck::fail("ops_readyz", format!("{target}: {detail}"));
        }
    };
    let payload: ReadyzPayload = match serde_json::from_slice(&body) {
        Ok(payload) => payload,
        Err(_) => {
            return DoctorCheck::fail(
                "ops_readyz",
                format!(
                    "{target}: invalid JSON from /readyz (HTTP {})",
                    http_status.as_u16()
                ),
            );
        }
    };
    if !payload.has_recognized_shape() {
        return DoctorCheck::fail(
            "ops_readyz",
            format!("{target}: /readyz payload lacks supervisor roles or role cause"),
        );
    }
    let observed_network = match resolve_readyz_network(
        &client,
        target,
        expected_network,
        payload.network.as_deref(),
    )
    .await
    {
        Ok(network) => network,
        Err(detail) => return DoctorCheck::fail("ops_readyz", detail),
    };
    evaluate_readyz(
        target,
        expected_network,
        observed_network.as_deref(),
        (http_status, &payload, node_tip),
        secrets,
    )
}

async fn resolve_readyz_network(
    client: &reqwest::Client,
    target: SocketAddr,
    expected_network: Option<Network>,
    readyz_network: Option<&str>,
) -> Result<Option<String>, String> {
    if let Some(network) = readyz_network {
        return Ok(Some(network.to_owned()));
    }
    if expected_network.is_none() {
        return Ok(None);
    }
    let url = format!("http://{target}/healthz");
    let (status, body) = fetch_bounded_text(client, &url, MAX_READYZ_BODY_BYTES)
        .await
        .map_err(|detail| {
            format!("{target}: /readyz omitted network and /healthz failed: {detail}")
        })?;
    if status != StatusCode::OK {
        return Err(format!(
            "{target}: /readyz omitted network and /healthz returned HTTP {}",
            status.as_u16()
        ));
    }
    let healthz: HealthzPayload = serde_json::from_slice(&body)
        .map_err(|_| format!("{target}: invalid JSON from /healthz"))?;
    let network = healthz
        .network
        .ok_or_else(|| format!("{target}: /healthz omitted network field"))?;
    Ok(Some(network))
}

fn evaluate_readyz(
    target: SocketAddr,
    expected_network: Option<Network>,
    observed_network: Option<&str>,
    response: (StatusCode, &ReadyzPayload, Option<u32>),
    secrets: &[&str],
) -> DoctorCheck {
    let (http_status, payload, node_tip) = response;
    let network_mismatch = expected_network.and_then(|network| {
        let expected_name = encode_zinder_native_chain_name(network);
        match observed_network {
            Some(observed) if observed == expected_name => None,
            Some(observed) => Some(format!(
                "network mismatch (expected {expected_name}, got {})",
                scrub_untrusted(observed, secrets)
            )),
            None => Some(format!("missing network field (expected {expected_name})")),
        }
    });
    let unready_roles: Vec<String> = payload
        .roles
        .as_deref()
        .unwrap_or(&[])
        .iter()
        .filter(|entry| entry.required && !entry.ready)
        .map(|entry| scrub_untrusted(&entry.role, secrets))
        .collect();
    let lag_note = match (node_tip.or(payload.target_height), payload.current_height) {
        (Some(reference), Some(indexed)) => {
            format!(", lag {} blocks", reference.saturating_sub(indexed))
        }
        _ => String::new(),
    };
    let phase_note = payload.phase.as_deref().map_or_else(String::new, |phase| {
        format!(", phase={}", scrub_untrusted(phase, secrets))
    });
    let status_text = scrub_untrusted(&payload.status, secrets);
    let ready_summary = format!("{target}: status={status_text}{phase_note}{lag_note}");
    if let Some(mismatch) = network_mismatch {
        return DoctorCheck::fail("ops_readyz", format!("{ready_summary}, {mismatch}"));
    }
    if http_status == StatusCode::OK && payload.status == "ready" && unready_roles.is_empty() {
        return DoctorCheck::pass("ops_readyz", ready_summary);
    }
    let detail = if unready_roles.is_empty() {
        format!("{ready_summary} (HTTP {})", http_status.as_u16())
    } else {
        format!(
            "{ready_summary} (HTTP {}, unready required roles: {})",
            http_status.as_u16(),
            unready_roles.join(", ")
        )
    };
    DoctorCheck {
        name: "ops_readyz",
        status: CheckStatus::Fail,
        detail,
    }
}

async fn fetch_bounded_text(
    client: &reqwest::Client,
    url: &str,
    limit: usize,
) -> Result<(StatusCode, Vec<u8>), &'static str> {
    let mut response = client
        .get(url)
        .send()
        .await
        .map_err(|_| "endpoint unreachable")?;
    let status = response.status();
    let mut bytes = Vec::new();
    while let Some(chunk) = response.chunk().await.map_err(|_| "failed reading body")? {
        if chunk.len() > limit.saturating_sub(bytes.len()) {
            return Err("response exceeded size limit");
        }
        bytes.extend_from_slice(&chunk);
    }
    Ok((status, bytes))
}

const fn normalize_probe_addr(addr: SocketAddr) -> SocketAddr {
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

fn collect_env_secrets(env_entries: &[(String, String)]) -> Vec<String> {
    let mut secrets = Vec::new();
    for (key, secret_text) in env_entries {
        let upper = key.to_ascii_uppercase();
        if (upper.contains("PASSWORD")
            || upper.contains("COOKIE")
            || upper.contains("TOKEN")
            || upper.contains("SECRET"))
            && !secret_text.is_empty()
        {
            secrets.push(secret_text.clone());
        }
    }
    secrets
}

fn collect_raw_toml_secrets(config_path: Option<&Path>, secrets: &mut Vec<String>) {
    let Some(path) = config_path else {
        return;
    };
    let Ok(raw) = fs::read_to_string(path) else {
        return;
    };
    let Ok(parsed) = toml::from_str::<toml::Value>(&raw) else {
        return;
    };
    collect_toml_value_secrets(&parsed, secrets);
}

fn collect_toml_value_secrets(node: &toml::Value, secrets: &mut Vec<String>) {
    if let toml::Value::Table(table) = node {
        for (key, entry) in table {
            let upper = key.to_ascii_uppercase();
            if let toml::Value::String(text) = entry
                && (upper.contains("PASSWORD")
                    || upper.contains("COOKIE")
                    || upper.contains("TOKEN")
                    || upper.contains("SECRET"))
                && !text.is_empty()
            {
                secrets.push(text.clone());
            } else {
                collect_toml_value_secrets(entry, secrets);
            }
        }
    } else if let toml::Value::Array(entries) = node {
        for entry in entries {
            collect_toml_value_secrets(entry, secrets);
        }
    }
}

fn collect_config_secrets(config: &ZinderConfig, mut secrets: Vec<String>) -> Vec<String> {
    for candidate in [
        config
            .node
            .auth
            .password
            .as_ref()
            .map(zinder_source::SecretNodeInput::expose_secret),
        config
            .node
            .auth
            .cookie
            .as_ref()
            .map(zinder_source::SecretNodeInput::expose_secret),
        config
            .storage
            .segment_store
            .secret_access_key
            .as_ref()
            .map(zinder_runtime::SecretInput::expose_secret),
    ]
    .into_iter()
    .flatten()
    {
        if !candidate.is_empty() {
            secrets.push(candidate.to_owned());
        }
    }
    secrets
}

fn replace_literal_secrets(raw: &str, secrets: &[&str]) -> String {
    let mut scrubbed = raw.to_owned();
    for secret in secrets {
        if !secret.is_empty() {
            scrubbed = scrubbed.replace(secret, "[REDACTED]");
        }
    }
    redact_truncated_secret_prefixes(&scrubbed, secrets)
}

fn redact_truncated_secret_prefixes(input: &str, secrets: &[&str]) -> String {
    let mut output = input.to_owned();
    for marker in ["\u{2026}", "..."] {
        let mut search_from = 0;
        while let Some(rel_idx) = output[search_from..].find(marker) {
            let end = search_from + rel_idx;
            if let Some(prefix_len) = longest_matching_secret_prefix(&output[..end], secrets) {
                let start = end - prefix_len;
                output.replace_range(start..end, "[REDACTED]");
                search_from = start + "[REDACTED]".len() + marker.len();
            } else {
                search_from = end + marker.len();
            }
        }
    }
    output
}

fn longest_matching_secret_prefix(before_marker: &str, secrets: &[&str]) -> Option<usize> {
    let mut best = None;
    for secret in secrets {
        let max_len = secret.len().min(before_marker.len());
        let mut candidate = max_len;
        while candidate >= 4 {
            while candidate >= 4 && !secret.is_char_boundary(candidate) {
                candidate -= 1;
            }
            if candidate < 4 {
                break;
            }
            if before_marker.ends_with(&secret[..candidate]) {
                best = Some(best.map_or(candidate, |prev: usize| prev.max(candidate)));
                break;
            }
            candidate -= 1;
        }
    }
    best
}

fn scrub_config_error(raw: &str, secrets: &[&str]) -> String {
    let replaced = replace_literal_secrets(raw, secrets);
    redact_diagnostic(&replaced, DIAGNOSTIC_MAX_LEN)
}

fn scrub_untrusted(raw: &str, secrets: &[&str]) -> String {
    let replaced = replace_literal_secrets(raw, secrets);
    let sanitized = redact_untrusted_text(&replaced);
    redact_diagnostic(&sanitized, DIAGNOSTIC_MAX_LEN)
}
