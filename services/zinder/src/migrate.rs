//! `zinder migrate status`, `zinder migrate plan`, and `zinder migrate apply`.
//!
//! `apply` runs the PostgreSQL schema owner's upgrade of the canonical store
//! and then of the deployment's wallet schema, and connects only through
//! `storage.postgres.migrate_url*`. The other two are read-only. Both
//! resolve the canonical store from the same configuration
//! `zinder index` and the readers load, observe it with the engine's
//! read-only inspection, and assess it with the shared
//! [`zinder_store::schema_admission`] decision in the inspector role. They
//! never create, repair, or migrate a store, never take the store's exclusive
//! lock or the writer lease, and never contact the node. On PostgreSQL they
//! connect only through `storage.postgres.read_url*` and
//! `wallet.postgres.read_url*`, and inspection holds a transaction-scoped
//! `ACCESS SHARE` lock on each metadata table it reads.
//!
//! Where the deployment keeps a wallet on PostgreSQL or `RocksDB` they also
//! assess that wallet store (`wallet.postgres.schema`, or `wallet.path` /
//! `<data_dir>/wallet`). Its document has the canonical document's shape and
//! is the `wallet` member of the JSON output; the text renderings print it
//! after the canonical store's.
//!
//! The supervisor's own rule decides whether a deployment keeps that wallet:
//! the profile from `--preset`, else `deployment.preset`, else `wallet`; on
//! PostgreSQL only the `wallet` profile, and on `RocksDB` the `wallet` and
//! `explorer` profiles (not `light-wallet`). For every other profile no
//! command resolves wallet paths or `wallet.postgres.*`, connects to the
//! wallet schema, reads the wallet header file, or reports it, and `apply`
//! on PostgreSQL upgrades the canonical store alone.
//!
//! On `RocksDB` they read only the store's header file, never the database, so
//! damage to the database or a running writer cannot affect them.
//!
//! `status --json` prints the shared status document unchanged. The text
//! renderings are derived from that same document, so the two never
//! disagree.

use std::{
    path::{Path, PathBuf},
    process::ExitCode,
    time::Duration,
};

use serde_json::Value as JsonDocument;
use thiserror::Error;
use zinder_core::Network;
use zinder_postgres::{PostgresPoolConfig, PostgresStoreError, SchemaUpgrade};
use zinder_runtime::{
    ConfigError, DeploymentProfile, PostgresStorageSection, ResolvedPostgresPoolSettings,
    StorageEngine, WalletPostgresSection, resolve_postgres_owner_storage,
    resolve_postgres_reader_storage, resolve_postgres_wallet_owner_storage,
    resolve_postgres_wallet_reader_storage, validate_optional_data_dir, validate_optional_path,
};
use zinder_store::{
    CanonicalStoreError, RocksDbCanonicalStore,
    schema_admission::{AdmissionContext, SchemaAssessment, StoreObservation},
    store_header_file::StoreLocationError,
};
use zinder_wallet_rocksdb::RocksDbWalletStore;

use crate::{
    cli::{ConfigScopeArgs, MigrateCommand, MigrateScopeArgs},
    config::{
        ConfigScope, UnifiedConfigError,
        plan::{
            keeps_postgres_wallet, load_combined_config, resolve_canonical_primary,
            resolve_deployment_profile, resolve_wallet_primary,
        },
    },
    emit_cli_error,
};

/// Reads attempted before a transient failure is reported as permanent.
const READ_ATTEMPTS: u32 = 3;
const RETRY_DELAY: Duration = Duration::from_millis(250);

/// A failure that prevents an assessment. None of these is an observation.
#[derive(Debug, Error)]
enum InspectionError {
    #[error(transparent)]
    Config(#[from] UnifiedConfigError),
    #[error("cannot read the canonical RocksDB store: {0}")]
    RocksDb(#[from] CanonicalStoreError),
    #[error("cannot read the RocksDB wallet store: {0}")]
    WalletRocksDb(#[source] StoreLocationError),
    #[error("cannot read the canonical PostgreSQL schema: {0}")]
    Postgres(#[from] PostgresStoreError),
    #[error("cannot read the PostgreSQL wallet schema: {0}")]
    WalletPostgres(#[source] PostgresStoreError),
    #[error("cannot upgrade the canonical PostgreSQL schema: {0}")]
    Upgrade(#[source] PostgresStoreError),
    #[error("cannot upgrade the PostgreSQL wallet schema: {0}")]
    WalletUpgrade(#[source] PostgresStoreError),
    #[error("cannot render the status document: {0}")]
    Render(#[from] serde_json::Error),
    #[error("a RocksDB store has nothing to apply: `zinder index` upgrades it when it starts")]
    UpgradesOnStart,
}

impl From<ConfigError> for InspectionError {
    fn from(error: ConfigError) -> Self {
        Self::Config(UnifiedConfigError::Config(error))
    }
}

/// The canonical store this process would use, located without opening it.
enum InspectionTarget {
    RocksDb {
        path: PathBuf,
        /// The wallet store path for presets that keep a local wallet
        /// (`wallet` and `explorer`), or `None` for `light-wallet`.
        wallet_path: Option<PathBuf>,
        network: Network,
    },
    Postgres {
        pool: Box<PostgresPoolConfig>,
        /// The wallet schema, in the same database role class as `pool`,
        /// or `None` for a deployment that keeps no wallet on PostgreSQL.
        wallet_pool: Option<Box<PostgresPoolConfig>>,
        network: Network,
    },
}

/// The roles a command connects as: the canonical schema's, then the wallet
/// schema's.
#[derive(Clone, Copy)]
struct PoolRoles {
    canonical: ResolvePool,
    wallet: ResolveWalletPool,
}

const READERS: PoolRoles = PoolRoles {
    canonical: resolve_postgres_reader_storage,
    wallet: resolve_postgres_wallet_reader_storage,
};

const OWNER: PoolRoles = PoolRoles {
    canonical: resolve_postgres_owner_storage,
    wallet: resolve_postgres_wallet_owner_storage,
};

/// The status document: the canonical store's, with the wallet schema's as
/// its `wallet` member where the engine keeps one this command inspects.
#[derive(serde::Serialize)]
struct StatusDocument<'a> {
    #[serde(flatten)]
    canonical: &'a SchemaAssessment,
    #[serde(skip_serializing_if = "Option::is_none")]
    wallet: Option<&'a SchemaAssessment>,
}

#[derive(Clone, Copy)]
enum Rendering {
    Json,
    Status,
    Plan,
}

/// Runs one `zinder migrate` command.
///
/// `status` and `plan` exit zero whenever they print an assessment, whatever
/// the outcome; the outcome is in the output. `apply` exits zero only when
/// the store opens with this binary.
pub(crate) async fn run(command: MigrateCommand) -> ExitCode {
    let (label, scope, rendering) = match command {
        MigrateCommand::Apply(scope) => {
            return finish("migrate apply", apply(scope).await);
        }
        MigrateCommand::Status(args) => (
            "migrate status",
            args.scope,
            if args.json {
                Rendering::Json
            } else {
                Rendering::Status
            },
        ),
        MigrateCommand::Plan(scope) => ("migrate plan", scope, Rendering::Plan),
    };
    finish(label, inspect(scope, rendering).await)
}

fn finish(label: &str, outcome: Result<String, InspectionError>) -> ExitCode {
    match outcome {
        Ok(rendered) => {
            emit_stdout(&rendered);
            ExitCode::SUCCESS
        }
        Err(error) => emit_cli_error(label, &error.to_string()),
    }
}

async fn inspect(scope: MigrateScopeArgs, rendering: Rendering) -> Result<String, InspectionError> {
    let target = resolve_target(scope, READERS)?;
    let (printed, documents) = target.assess().await?;
    let render: fn(&JsonDocument) -> String = match rendering {
        // The shared document, unchanged and in its own key order.
        Rendering::Json => return Ok(printed),
        Rendering::Status => render_status,
        Rendering::Plan => render_plan,
    };
    Ok(documents
        .iter()
        .map(render)
        .collect::<Vec<_>>()
        .join("\n\n"))
}

/// Upgrades the PostgreSQL canonical store and then the deployment's wallet
/// schema, as their schema owner.
///
/// The canonical store's outcome is printed before the wallet's step starts,
/// so a wallet failure does not hide it. A deployment without a wallet on
/// PostgreSQL upgrades the canonical store alone.
async fn apply(scope: MigrateScopeArgs) -> Result<String, InspectionError> {
    let target = resolve_target(scope, OWNER)?;
    let InspectionTarget::Postgres {
        pool,
        wallet_pool,
        network,
    } = target
    else {
        return Err(InspectionError::UpgradesOnStart);
    };
    let canonical = zinder_postgres::upgrade_canonical_schema(&pool, network)
        .await
        .map_err(InspectionError::Upgrade)?;
    let canonical = describe_upgrade("canonical store", canonical);
    let Some(wallet_pool) = wallet_pool else {
        return Ok(canonical);
    };
    emit_stdout(&canonical);
    let wallet = zinder_postgres::upgrade_wallet_schema(&wallet_pool, network)
        .await
        .map_err(InspectionError::WalletUpgrade)?;
    Ok(describe_upgrade("wallet schema", wallet))
}

fn describe_upgrade(store: &str, outcome: SchemaUpgrade) -> String {
    if let SchemaUpgrade::Finished(schema) = outcome {
        return format!("Upgraded the {store} to schema {schema}.");
    }
    format!("The {store} needs no upgrade.")
}

type ResolvePool = fn(&PostgresStorageSection) -> Result<ResolvedPostgresPoolSettings, ConfigError>;
type ResolveWalletPool = fn(
    &PostgresStorageSection,
    &WalletPostgresSection,
) -> Result<ResolvedPostgresPoolSettings, ConfigError>;

/// Locates the stores. `roles` picks the PostgreSQL roles to connect as.
fn resolve_target(
    scope: MigrateScopeArgs,
    roles: PoolRoles,
) -> Result<InspectionTarget, InspectionError> {
    let config_scope = ConfigScope::index(ConfigScopeArgs {
        preset: scope.preset,
        readers_only: false,
        full_blocks: false,
        data_dir: scope.data_dir,
        config_path: scope.config_path,
    });
    let environment: Vec<(String, String)> = std::env::vars().collect();
    let config = load_combined_config(&config_scope, &environment)?;
    let network = config.network.clone().resolve()?;
    let profile = resolve_deployment_profile(&config_scope, &config);
    // Like the supervision loader, reject a blank or placeholder data
    // directory before choosing an engine, so `--data-dir` is checked even
    // where PostgreSQL does not use it.
    let cli_data_dir = validate_optional_data_dir(config_scope.data_dir)?;
    let config_data_dir = validate_optional_data_dir(config.storage.data_dir.clone())?;
    if config.storage.engine.unwrap_or_default() == StorageEngine::Postgres {
        let settings = (roles.canonical)(&config.storage.postgres)?;
        // Resolved only for a deployment that keeps a wallet: its schema
        // defaults to a name another deployment's canonical schema may use.
        let wallet = keeps_postgres_wallet(profile)
            .then(|| (roles.wallet)(&config.storage.postgres, &config.wallet.postgres))
            .transpose()?;
        return Ok(InspectionTarget::Postgres {
            pool: Box::new(zinder_query::build_postgres_pool_config(&settings)),
            wallet_pool: wallet
                .map(|wallet| Box::new(zinder_query::build_postgres_pool_config(&wallet))),
            network,
        });
    }
    // A blank path would otherwise resolve against the working directory.
    validate_optional_path(config.storage.path.clone(), "storage.path")?;
    let data_dir = cli_data_dir.or(config_data_dir);
    let wallet_path = if profile == DeploymentProfile::LightWallet {
        None
    } else {
        validate_optional_path(config.wallet.path.clone(), "wallet.path")?;
        resolve_wallet_primary(profile, &config.wallet, data_dir.as_deref())
    };
    Ok(InspectionTarget::RocksDb {
        path: resolve_canonical_primary(&config.storage, data_dir.as_deref()),
        wallet_path,
        network,
    })
}

impl InspectionTarget {
    /// The status document as printed, and each store's document parsed for
    /// the text renderings: the canonical store's, then the wallet schema's.
    async fn assess(self) -> Result<(String, Vec<JsonDocument>), InspectionError> {
        let (canonical, wallet) = match self {
            Self::RocksDb {
                path,
                wallet_path,
                network,
            } => {
                let canonical = observe_rocksdb(&path).await?;
                let wallet = match wallet_path {
                    Some(wallet_path) => Some(observe_rocksdb_wallet(&wallet_path).await?),
                    None => None,
                };
                (
                    AdmissionContext::new(RocksDbCanonicalStore::schema_support(), network)
                        .assess(canonical),
                    wallet.map(|wallet| {
                        AdmissionContext::new(RocksDbWalletStore::schema_support(), network)
                            .assess(wallet)
                    }),
                )
            }
            Self::Postgres {
                pool,
                wallet_pool,
                network,
            } => {
                let canonical = observe_postgres(&pool).await?;
                let wallet = match wallet_pool {
                    Some(wallet_pool) => Some(
                        observe_postgres(&wallet_pool)
                            .await
                            .map_err(InspectionError::WalletPostgres)?,
                    ),
                    None => None,
                };
                (
                    AdmissionContext::new(zinder_postgres::canonical_schema_support(), network)
                        .assess(canonical),
                    wallet.map(|wallet| {
                        AdmissionContext::new(zinder_postgres::wallet_schema_support(), network)
                            .assess(wallet)
                    }),
                )
            }
        };
        let printed = serde_json::to_string_pretty(&StatusDocument {
            canonical: &canonical,
            wallet: wallet.as_ref(),
        })?;
        let mut documents = vec![serde_json::to_value(&canonical)?];
        if let Some(wallet) = &wallet {
            documents.push(serde_json::to_value(wallet)?);
        }
        Ok((printed, documents))
    }
}

async fn observe_rocksdb(path: &Path) -> Result<StoreObservation, InspectionError> {
    let mut attempt = 1;
    loop {
        match RocksDbCanonicalStore::observe_schema(path) {
            Ok(observation) => return Ok(observation),
            Err(error) if attempt < READ_ATTEMPTS && error.is_transient_read_failure() => {
                attempt += 1;
                tokio::time::sleep(RETRY_DELAY).await;
            }
            Err(error) => return Err(error.into()),
        }
    }
}

async fn observe_rocksdb_wallet(path: &Path) -> Result<StoreObservation, InspectionError> {
    let mut attempt = 1;
    loop {
        match RocksDbWalletStore::observe_schema(path) {
            Ok(observation) => return Ok(observation),
            Err(error) if attempt < READ_ATTEMPTS && error.is_transient() => {
                attempt += 1;
                tokio::time::sleep(RETRY_DELAY).await;
            }
            Err(error) => return Err(InspectionError::WalletRocksDb(error)),
        }
    }
}

async fn observe_postgres(
    pool: &PostgresPoolConfig,
) -> Result<StoreObservation, PostgresStoreError> {
    let mut attempt = 1;
    loop {
        match zinder_postgres::inspect_canonical_store(pool).await {
            Ok(observation) => return Ok(observation),
            Err(error) if attempt < READ_ATTEMPTS && error.is_connection_failure() => {
                attempt += 1;
                tokio::time::sleep(RETRY_DELAY).await;
            }
            Err(error) => return Err(error),
        }
    }
}

fn text<'a>(document: &'a JsonDocument, key: &str) -> &'a str {
    document
        .get(key)
        .and_then(JsonDocument::as_str)
        .unwrap_or("")
}

fn number(document: &JsonDocument, key: &str) -> String {
    document
        .get(key)
        .map_or_else(String::new, ToString::to_string)
}

fn describe_store(store: &JsonDocument) -> String {
    match text(store, "state") {
        "empty" => "empty location (a fresh destination)".to_owned(),
        "header" => format!(
            "1.x {} store on {}, schema {}, compatibility floor {}",
            text(store, "identity"),
            text(store, "network"),
            number(store, "schema"),
            number(store, "compat_floor"),
        ),
        "invalid_header" => format!(
            "1.x store metadata with an unusable header ({})",
            store
                .get("defect")
                .map_or("unknown", |defect| text(defect, "kind"))
        ),
        "unrecognized" => "unrecognized: no 1.x store header".to_owned(),
        other => other.to_owned(),
    }
}

fn describe_journal(journal: &JsonDocument) -> String {
    match text(journal, "state") {
        "absent" => "none".to_owned(),
        "unreadable" => "present but unreadable".to_owned(),
        "recorded" => describe_recorded_step(journal),
        other => other.to_owned(),
    }
}

/// The online or blocking class a recorded journal or a planned step
/// carries, as a word that precedes "step". An unknown class prints as
/// itself rather than being taken for either.
fn step_class(step: &JsonDocument) -> &str {
    match text(step, "compatibility") {
        "" => "unclassified",
        class => class,
    }
}

/// A recorded journal step, as the journal state and a refusal carry it.
fn describe_recorded_step(journal: &JsonDocument) -> String {
    let progress = journal
        .get("progress")
        .filter(|progress| !progress.is_null())
        .map_or_else(
            || "progress unknown".to_owned(),
            |progress| {
                format!(
                    "{} of {} units done",
                    number(progress, "completed_units"),
                    number(progress, "total_units")
                )
            },
        );
    format!(
        "unfinished {} step from schema {} to {} (floor {}), {progress}",
        step_class(journal),
        number(journal, "from"),
        number(journal, "to"),
        number(journal, "compat_floor"),
    )
}

/// A derived store's staged generation, with its own journal and rebuild.
fn describe_staged(staged: &JsonDocument) -> String {
    let rebuild = match staged.get("rebuild").map(|rebuild| text(rebuild, "state")) {
        Some("absent") => "marked ready",
        Some("unfinished") => "rebuild unfinished",
        Some("unreadable") => "readiness record unreadable",
        _ => "readiness unknown",
    };
    format!(
        "{}; journal {}; {rebuild}",
        staged.get("store").map_or_else(String::new, describe_store),
        staged
            .get("journal")
            .map_or_else(String::new, describe_journal),
    )
}

/// `key` when the document carries it and it applies.
fn present<'a>(document: &'a JsonDocument, key: &str) -> Option<&'a JsonDocument> {
    document.get(key).filter(|entry| !entry.is_null())
}

/// The READY active generation readers keep serving while its replacement
/// is decided.
fn serving(document: &JsonDocument) -> Option<&JsonDocument> {
    present(document, "serving")
}

fn describe_target(target: &JsonDocument) -> String {
    format!(
        "schema {}, compatibility floor {}",
        number(target, "schema"),
        number(target, "compat_floor")
    )
}

/// An observed reason that the READY active generation cannot be continued
/// although its header still admits the binary.
fn describe_trigger(trigger: &JsonDocument) -> String {
    match trigger.as_str() {
        Some("replay_contract_changed") => {
            "the canonical replay contract differs from the one the active generation binds"
                .to_owned()
        }
        Some("source_cursor_expired") => {
            "the canonical source no longer retains the event after the active generation's cursor"
                .to_owned()
        }
        Some("source_history_replaced") => {
            "the active generation's cursor no longer resumes the serving canonical store's event history"
                .to_owned()
        }
        Some("fence_diverged") => {
            "the active generation's recorded fence left the source's branch, and no retained transition leads back to the current branch"
                .to_owned()
        }
        _ => trigger.to_string(),
    }
}

fn describe_standing(standing: &JsonDocument) -> String {
    let meaning = match standing.as_str() {
        Some("unknown") => "nothing switches until the writer validates it",
        Some("current") => {
            "verified in the serving history, bound to the source, its next event retained, and not behind the active generation, or at the source's tip when the active fence left the source's branch; a materialized-view stage, whose rows can lead its cursor, also finished its own transition, and level with or past a verified active cursor needs the active generation's finished transition, a published position compared at or ahead, or the source's tip when the active fence left the source's branch, and beside a READY active generation also proof that it holds the history that generation's independently replayed consumers retain; the writer revalidates it under exclusivity before any switch"
        }
        Some("behind_active") => {
            "behind the active generation by its cursor or published position, or level with a materialized-view active generation partway through a transition, so the writer catches it up before any switch"
        }
        Some("behind_source") => {
            "the active fence left the source's branch and it has not applied the event that committed the source's tip, so the writer catches it up before any switch"
        }
        Some("cursor_expired") => {
            "the source no longer retains its next event, so a fresh generation replaces it"
        }
        Some("cursor_exhausted") => "its cursor cannot advance, so a fresh generation replaces it",
        Some("fence_diverged") => {
            "its recorded fence left the source's branch and it cannot follow the source back, so a fresh generation replaces it"
        }
        Some("fence_reorganized") => {
            "its recorded fence is on a branch the source abandoned in a reorg its writer can follow, so the writer unwinds it to the fork point and follows the current branch before any switch, even when its applied event is level with or past the active generation's; the reorg alone never replaces it"
        }
        Some("transition_unfinished") => {
            "the materialized-view stage is partway through a multi-batch transition, so its rows lead its cursor into an event it has not finished; the writer finishes the transition whatever its position, then checks its position again before any switch, and the unfinished transition alone never replaces it"
        }
        Some("consumer_history_behind") => {
            "an independently replayed consumer of the materialized-view stage is behind the active generation's, and the source still retains every event it needs, so the writer catches that consumer up before any switch; the lag alone never replaces the stage"
        }
        Some("consumer_history_unproven") => {
            "nothing proves that the materialized-view stage holds the history the active generation's independently replayed consumers retain, such as reorg incidents whose events the source pruned, so it never switches until the writer proves it; the active generation keeps serving"
        }
        Some("replay_contract_differs") => {
            "it binds another replay contract, so a fresh generation replaces it"
        }
        Some("replay_stopped") => {
            "its terminal replay-stop marker is present, so it can never serve its views again, whatever its cursor, fence, and replay contract say, and a fresh generation replaces it"
        }
        Some("lineage_differs") => {
            "its cursor carries another canonical store's lineage, so a fresh generation replaces it"
        }
        Some("cursor_event_differs") => {
            "the event its cursor numbers did not commit its tip in the serving canonical store, so a fresh generation replaces it"
        }
        Some("cursor_unrecorded") => {
            "its cursor records no lineage or tip and can never be verified, so a fresh generation replaces it"
        }
        _ => return standing.to_string(),
    };
    format!("{}: {meaning}", standing.as_str().unwrap_or_default())
}

/// The staged generation's source evidence, as the writer validated it in
/// the observed snapshot, and its standing.
fn describe_evidence(evidence: Option<&JsonDocument>, standing: &JsonDocument) -> String {
    let observed = evidence.map_or_else(
        || "none observed".to_owned(),
        |evidence| {
            let binding = match text(evidence, "binding") {
                "matches" => "fence and replay contract match the source",
                "fence_diverged" => "fence left the source's branch and cannot follow it back",
                "fence_reorganized" => {
                    "fence on a branch the source abandoned in a reorg the writer can follow"
                }
                "replay_contract_differs" => "binds another replay contract",
                "replay_stopped" => "replay-stop marker present, so its replay never resumes",
                _ => "binding unknown",
            };
            let tip = present(evidence, "source_tip_event")
                .map_or_else(|| "unknown".to_owned(), ToString::to_string);
            let active = present(evidence, "active_cursor")
                .map_or_else(|| "unknown".to_owned(), describe_active_cursor);
            format!(
                "cursor {}, {binding}, applied source event {}{}, source retains events from {}, source tip committed by event {tip}{}; active generation cursor {active}",
                describe_cursor_history(evidence),
                number(evidence, "applied_event"),
                describe_transition(evidence),
                number(evidence, "oldest_retained_event"),
                describe_consumer_history(evidence),
            )
        },
    );
    format!("{observed}; standing {}", describe_standing(standing))
}

/// Whether a generation's cursor resumes the serving canonical store's event
/// history. Event numbers compare only within one history.
fn describe_cursor_history(cursor: &JsonDocument) -> &'static str {
    match text(cursor, "history") {
        "verified" => "verified in the serving history",
        "lineage_differs" => "from another canonical store's lineage",
        "event_differs" => "whose event did not commit its tip in the serving store",
        "unrecorded" => "with no recorded lineage or tip",
        _ => "history unknown",
    }
}

/// The READY active generation's cursor, as read beside the staged one.
///
/// The engine orders the two by published position, which for a
/// materialized-view generation partway through a transition is past the
/// fence its cursor records.
fn describe_active_cursor(cursor: &JsonDocument) -> String {
    let fence = match cursor.get("fence_order").and_then(JsonDocument::as_str) {
        Some("at_or_ahead") => "staged published position at or ahead of the active one",
        Some("behind") => "staged published position below the active one",
        Some("active_off_branch") => "active fence off the source's branch",
        Some(_) => "fence order unknown",
        None => "fence order not observed",
    };
    format!(
        "{}, applied event {} of the history that numbered it{}, {fence}",
        describe_cursor_history(cursor),
        number(cursor, "applied_event"),
        describe_transition(cursor),
    )
}

/// A materialized-view generation's transition progress, as a clause that
/// follows its applied event.
///
/// It is empty where the engine read none: a wallet generation reports
/// none, because its cursor is its position, and an unreadable record is
/// omitted.
fn describe_transition(cursor: &JsonDocument) -> String {
    present(cursor, "transition").map_or_else(String::new, |transition| match transition.as_str() {
        Some("finished") => ", transition finished, so its rows stop at its cursor".to_owned(),
        Some("unfinished") => {
            ", transition unfinished, so its rows lead its cursor into the next event".to_owned()
        }
        _ => format!(", transition {transition}"),
    })
}

/// Whether a materialized-view stage holds the history the active
/// generation's independently replayed consumers retain, as a clause of its
/// evidence. It is empty where the engine reported no proof.
fn describe_consumer_history(evidence: &JsonDocument) -> String {
    present(evidence, "consumer_history").map_or_else(String::new, |history| {
        match history.as_str() {
            Some("covered") => ", consumer history covered by its own replay".to_owned(),
            Some("transferred") => ", consumer history transferred and verified".to_owned(),
            Some("behind") => {
                ", consumer history behind the active generation's within retained events"
                    .to_owned()
            }
            Some("stale") => {
                ", consumer-history proof older than the active generation's state".to_owned()
            }
            Some("incomplete") => {
                ", consumer history missing rows whose events the source pruned".to_owned()
            }
            _ => format!(", consumer history {history}"),
        }
    })
}

/// Whether a request names the staged generation it rules out, rather than
/// the READY active generation a trigger retires.
fn requests_stage(request: &JsonDocument) -> bool {
    present(request, "reason").is_some_and(|reason| present(reason, "staged_source").is_some())
}

/// Why a PostgreSQL derived writer's request asks the schema owner to stage
/// a fresh generation: the trigger that retires the active generation, or
/// the standing that rules the staged one out.
fn describe_request_reason(request: &JsonDocument) -> String {
    let Some(reason) = present(request, "reason") else {
        return request.to_string();
    };
    match (
        present(reason, "rebuild_trigger"),
        present(reason, "staged_source"),
    ) {
        (Some(trigger), _) => format!("observed trigger: {}", describe_trigger(trigger)),
        (None, Some(standing)) => format!(
            "staged generation's standing {}",
            describe_standing(standing)
        ),
        (None, None) => reason.to_string(),
    }
}

/// The exact header a request asks the schema owner to stage.
fn describe_request_target(request: &JsonDocument) -> String {
    present(request, "target").map_or_else(
        || "an unreported header".to_owned(),
        |target| {
            format!(
                "a fresh {} generation on {} at {}",
                text(target, "identity"),
                text(target, "network"),
                describe_target(target)
            )
        },
    )
}

/// A PostgreSQL derived writer's recorded request that the schema owner
/// stage a fresh generation at its exact target.
fn describe_request(request: &JsonDocument) -> String {
    format!(
        "the derived writer asked the schema owner to stage {}; {}",
        describe_request_target(request),
        describe_request_reason(request)
    )
}

/// The request the pending or blocked `request_replacement` work records,
/// which is never one already recorded.
///
/// A binary blocked on a newer stage's replacement reports a provisional
/// target from the observed stage header, whose floor the stage's own
/// writer may not record, so only the schema and the READY active floor
/// that bounds that writer are named then.
fn describe_proposed_request(document: &JsonDocument, request: &JsonDocument) -> String {
    let generation = if requests_stage(request) {
        "staged"
    } else {
        "active"
    };
    let target = if provisional_floor(document) {
        format!(
            "a fresh generation at schema {} in place of the {generation} one, at {}",
            number(
                request.get("target").unwrap_or(&JsonDocument::Null),
                "schema"
            ),
            declared_floor(document)
        )
    } else {
        format!(
            "{} in place of the {generation} one",
            describe_request_target(request)
        )
    };
    format!(
        "not yet recorded; the derived writer's request asks the schema owner to stage {target}; {}",
        describe_request_reason(request)
    )
}

/// The staged generation's schema, when one is observed with a header.
fn staged_schema(document: &JsonDocument) -> Option<u64> {
    present(document, "staged")
        .and_then(|staged| staged.get("store"))
        .and_then(|store| store.get("schema"))
        .and_then(JsonDocument::as_u64)
}

/// Whether the work's `target` floor is only provisional.
///
/// A binary older than a staged generation that can never become current
/// is blocked on its replacement, which only a writer built for the stage's
/// schema performs, at that writer's own fresh header. The document reports
/// the observed stage header as the target, its floor raised to a READY
/// active generation's, but that writer may declare another floor, so the
/// floor is not the replacement's.
///
/// A binary built for the stage's schema is that writer: its target is its
/// own fresh header, exact even when the work is blocked on space or inputs.
fn provisional_floor(document: &JsonDocument) -> bool {
    let target = state_number(document, "target", "schema");
    let binary = document.get("binary_schema").and_then(JsonDocument::as_u64);
    let staged = staged_schema(document);
    text(document, "outcome") == "blocked"
        && matches!(
            text(document, "work"),
            "request_replacement" | "replace_derived"
        )
        && target.is_some()
        && target == staged
        && target != state_number(document, "store", "schema")
        && binary
            .zip(target)
            .is_some_and(|(binary, target)| binary < target)
}

/// The floor of the fresh generation a writer built for the stage's schema
/// builds in a provisional target's place.
///
/// It is the floor that writer declares, raised to a READY active
/// generation's published floor when that is higher, so only the published
/// floor bounds it. An unfinished active generation never served, so its
/// floor binds nothing.
fn declared_floor(document: &JsonDocument) -> String {
    let published = (state_text(document, "store") == "header"
        && state_text(document, "rebuild") == "absent")
        .then(|| state_number(document, "store", "compat_floor"))
        .flatten();
    published.map_or_else(
        || "the compatibility floor that schema's writer declares".to_owned(),
        |floor| {
            format!(
                "the compatibility floor that schema's writer declares, raised to the READY active generation's floor {floor} when it declares a lower one"
            )
        },
    )
}

/// The provisional target's floor and the observed stage's, neither of which
/// need be the floor the stage's writer builds.
///
/// The observed floor comes from the staged generation's own header, never
/// from the target: beside a READY active generation at a higher floor the
/// document raises the target's floor above the stage's. The stage's floor
/// can be above or below the one that writer builds, which only the READY
/// active floor bounds.
fn provisional_floors(document: &JsonDocument, target: &JsonDocument) -> String {
    let provisional = number(target, "compat_floor");
    let observed = present(document, "staged")
        .and_then(|staged| staged.get("store"))
        .map_or_else(
            || "unknown".to_owned(),
            |store| number(store, "compat_floor"),
        );
    if provisional == observed {
        format!(
            "the provisional target and the observed stage record floor {observed}, which can differ from the floor that writer builds"
        )
    } else {
        format!(
            "the provisional target records floor {provisional} and the observed stage floor {observed}, and either can differ from the floor that writer builds"
        )
    }
}

/// The `state` tag of the `key` entry in `document`.
fn state_text<'a>(document: &'a JsonDocument, key: &str) -> &'a str {
    document.get(key).map_or("", |entry| text(entry, "state"))
}

/// How the PostgreSQL derived writer and the source-blind schema owner hand
/// off a fresh generation.
///
/// An owner honoring a recorded request stages exactly the target the
/// writer recorded, whatever floor the owner's own release declares, and
/// that target is the active or the staged schema. A target above both is
/// the ordinary upgrade of a binary newer than the observed generations,
/// which supersedes the stale request rather than staging what it asked
/// for, even when a foreign or malformed request happens to name the same
/// header.
fn describe_handoff(document: &JsonDocument) -> Option<String> {
    match text(document, "work") {
        "request_replacement" => Some(
            "the schema owner, which cannot read the canonical source, has no work until the writer records the request; it then stages exactly the recorded target and the writer rebuilds it"
                .to_owned(),
        ),
        "prepare_rebuild" => {
            let requested = present(document, "replacement_request")
                .and_then(|request| present(request, "target"))?;
            let observed = state_number(document, "store", "schema").max(staged_schema(document));
            let superseding = state_number(document, "target", "schema")
                .zip(observed)
                .is_some_and(|(target, observed)| target > observed);
            Some(if superseding {
                format!(
                    "the schema owner stages a fresh generation at schema {} for the ordinary upgrade, which supersedes the request recorded for {} and clears it; the writer waits, then rebuilds it",
                    number(present(document, "target")?, "schema"),
                    describe_target(requested)
                )
            } else {
                "the schema owner stages exactly the target the writer recorded, never a header computed from its own floor, which clears the request; the writer waits, then rebuilds it"
                    .to_owned()
            })
        }
        _ => None,
    }
}

/// Why a recorded replacement request does not fit the pair it is bound to.
fn describe_request_defect(defect: Option<&JsonDocument>) -> String {
    let Some(defect) = defect else {
        return "defect unknown".to_owned();
    };
    match defect.as_str() {
        Some("foreign_target") => "its target names another store identity or network".to_owned(),
        Some("trigger_beside_stage") => {
            "it asks for a trigger's replacement beside a staged generation, where no writer records one"
                .to_owned()
        }
        Some("schema_differs") => {
            "its target schema is not the replaced generation's: the active schema for a trigger, or the staged schema for a staged generation"
                .to_owned()
        }
        Some("floor_differs") => {
            "it replaces the active generation at another compatibility floor, which would change which binaries the store admits"
                .to_owned()
        }
        Some("floor_below_active") => {
            "it replaces the newer staged generation at a compatibility floor below the READY active generation's, which would admit binaries the published generation refuses"
                .to_owned()
        }
        Some("staged_source_without_stage") => {
            "it asks to replace a staged generation, and the store holds none".to_owned()
        }
        Some("trigger_beside_unfinished") => {
            "it asks for a trigger's replacement of an active generation that is not READY, where no writer records one"
                .to_owned()
        }
        _ => defect.to_string(),
    }
}

fn describe_rebuild_cause(cause: Option<&JsonDocument>) -> String {
    let Some(cause) = cause else {
        return "cause unknown".to_owned();
    };
    match text(cause, "kind") {
        "unrecognized" => "the location holds data without a 1.x store header, so it is not a store this release can open".to_owned(),
        "invalid_header" => format!(
            "the header cannot be read ({})",
            cause
                .get("defect")
                .map_or("unknown defect", |defect| text(defect, "kind"))
        ),
        "unexpected_journal" => "a migration journal exists where none can".to_owned(),
        "unexpected_rebuild" => "an unfinished rebuild exists where none can".to_owned(),
        "unreadable_readiness" => "the persisted readiness record cannot be decoded".to_owned(),
        "missing_header" => "it records no header".to_owned(),
        "ready_staged_generation" => "it is already marked ready".to_owned(),
        "staged_not_newer" => {
            "its schema is below the active generation's, or equal to it while nothing retires the active generation"
                .to_owned()
        }
        "replacement_floor_differs" => {
            "it has the active generation's schema but another compatibility floor, and a replacement keeps the active header"
                .to_owned()
        }
        "staged_floor_below_active" => {
            "it is newer than the READY active generation but its compatibility floor is below the active one's, so promoting it would admit binaries the published generation refuses"
                .to_owned()
        }
        _ => cause.to_string(),
    }
}

/// Why a recorded journal cannot be resumed. `store` is the header the
/// journal is recorded on, which tells an online step that changes the
/// floor apart from one that does not continue the header.
fn describe_journal_conflict(store: Option<&JsonDocument>, detail: &JsonDocument) -> String {
    let journal = detail.get("journal").filter(|journal| !journal.is_null());
    let online_floor_change = journal.zip(store).is_some_and(|(journal, store)| {
        text(journal, "compatibility") == "online"
            && journal.get("from") == store.get("schema")
            && journal.get("compat_floor") != store.get("compat_floor")
    });
    let conflict = match text(detail, "cause") {
        "unreadable" => "the recorded journal cannot be read",
        "inconsistent_with_header" if online_floor_change => {
            "the recorded online step changes the header's compatibility floor, which no online step does"
        }
        "inconsistent_with_header" => {
            "the recorded step does not continue the header's schema and floor"
        }
        "step_mismatch" => {
            "this binary's step from the recorded schema differs in target, floor, checksum, or online or blocking class"
        }
        "unknown_step" => "this binary has no step from the recorded schema",
        "not_adjacent" => "the recorded step skips a schema, so no release can finish it",
        _ => "the recorded step cannot be resumed here",
    };
    journal.map_or_else(
        || conflict.to_owned(),
        |journal| format!("{conflict}; {}", describe_recorded_step(journal)),
    )
}

fn join_strings(document: &JsonDocument, key: &str) -> String {
    document
        .get(key)
        .and_then(JsonDocument::as_array)
        .map_or_else(Vec::new, |entries| {
            entries.iter().filter_map(JsonDocument::as_str).collect()
        })
        .join(", ")
}

/// The detail of a refusal or an unmet requirement with reason `code` and
/// `remedy`, in the status `document` that carries it. Unknown codes print
/// the detail as JSON rather than dropping it.
fn describe_reason(
    document: &JsonDocument,
    code: &str,
    remedy: &str,
    detail: &JsonDocument,
) -> String {
    match code {
        // The refusal of an unusable staged generation shares the rebuild
        // cause's shape; only its remedy tells the generations apart.
        "REBUILD_REQUIRED" if remedy == "retire_staged_generation" => format!(
            "the staged generation is unusable: {}",
            describe_rebuild_cause(detail.get("cause"))
        ),
        "REBUILD_REQUIRED" if remedy == "clear_replacement_request" => format!(
            "the recorded replacement request does not fit the generations it is bound to, so nothing honors it: {}",
            describe_request_defect(detail.get("request_defect"))
        ),
        "REBUILD_REQUIRED" => detail.get("rebuild_schema").map_or_else(
            || describe_rebuild_cause(detail.get("cause")),
            |schema| {
                // A request names the staged generation it rules out, or the
                // READY active one a trigger retires; without a stage, a
                // trigger retires the active generation being replaced.
                let staged = present(document, "staged").is_some();
                let requests_stage =
                    present(document, "proposed_replacement_request").is_some_and(requests_stage);
                let (actor, unfinished) = match text(document, "work") {
                    "check_staged_source" | "catch_up_derived" | "promote_derived" => (
                        "a writer",
                        "the interrupted promotion of the READY staged generation",
                    ),
                    "replace_derived" if staged => {
                        ("a writer", "the replacement of the staged generation")
                    }
                    "replace_derived" => ("a writer", "the replacement of the active generation"),
                    "request_replacement" if requests_stage => (
                        "a writer",
                        "the request for a fresh generation in place of the staged one",
                    ),
                    "request_replacement" => (
                        "a writer",
                        "the request for a fresh generation in place of the active one",
                    ),
                    "prepare_rebuild" => (
                        "a schema owner",
                        "the staging of the requested fresh generation",
                    ),
                    _ => ("a writer", "the unfinished rebuild"),
                };
                format!("only {actor} built for schema {schema} can finish {unfinished}")
            },
        ),
        "STORE_IDENTITY_MISMATCH" => format!("the store is a {} store", text(detail, "found")),
        "CHAIN_EPOCH_NETWORK_MISMATCH" => {
            format!("the store belongs to {}", text(detail, "found"))
        }
        "STORE_NEWER_THAN_BINARY" => format!(
            "the store requires binary schema {} or newer",
            number(detail, "minimum_schema")
        ),
        "MIGRATION_REQUIRED" => {
            // The model refuses both a missing step and a declared one the
            // floor rules forbid, and reports only the two schemas.
            let from = number(detail, "from");
            let to = number(detail, "to");
            format!(
                "this binary has no admissible upgrade path from schema {from} to {to}: it declares no step from schema {from}, or that step would lower the store's compatibility floor or change it while online"
            )
        }
        "MIGRATION_IN_PROGRESS" => describe_journal_conflict(document.get("store"), detail),
        "INSUFFICIENT_SPACE" => {
            // A reservation above `u64::MAX` is reported as `u64::MAX`.
            let bound =
                if detail.get("required_bytes").and_then(JsonDocument::as_u64) == Some(u64::MAX) {
                    "at least "
                } else {
                    ""
                };
            format!(
                "a conservative reservation of {bound}{} exceeds the {} available",
                byte_count(detail, "required_bytes"),
                byte_count(detail, "available_bytes")
            )
        }
        "UPGRADE_INPUT_MISSING" => format!("missing inputs: {}", join_strings(detail, "missing")),
        _ => detail.to_string(),
    }
}

/// A byte count with its unit in the matching number, such as `1 byte`.
fn byte_count(document: &JsonDocument, key: &str) -> String {
    let unit = if document.get(key).and_then(JsonDocument::as_u64) == Some(1) {
        "byte"
    } else {
        "bytes"
    };
    format!("{} {unit}", number(document, key))
}

fn describe_outcome(document: &JsonDocument) -> String {
    let outcome = text(document, "outcome");
    document
        .get("code")
        .and_then(JsonDocument::as_str)
        .map_or_else(|| outcome.to_owned(), |code| format!("{outcome} ({code})"))
}

/// The actor in `document`. A `RocksDB` store's writer is named for the
/// store it writes, so derived work never names the canonical writer.
fn describe_actor(document: &JsonDocument) -> String {
    match (text(document, "actor"), text(document, "identity")) {
        ("store_writer", "canonical") => "the canonical writer (`zinder index`, `zinder run ingest`, or `zinder serve` with ingest) on its normal start".to_owned(),
        ("store_writer", identity) => format!("the {identity} store's writer on its normal start"),
        ("owner_job", _) => "the configured PostgreSQL owner job".to_owned(),
        ("owner_command", _) => "the PostgreSQL schema owner".to_owned(),
        ("derived_writer", _) => "the derived store's writer".to_owned(),
        _ => "none".to_owned(),
    }
}

/// The work in `document`.
///
/// A staged generation whose fence is on a branch the source abandoned is
/// unwound before it is resumed or caught up, and one partway through a
/// view transition finishes it, and its position is checked again, before
/// it catches up. A rebuild at a schema above the stage's supersedes the
/// stage with a fresh generation, so it resumes nothing.
fn describe_document_work(document: &JsonDocument) -> &'static str {
    let work = text(document, "work");
    let standing = present(document, "staged_standing").and_then(JsonDocument::as_str);
    let reorganized = standing == Some("fence_reorganized");
    let resumes_stage = state_number(document, "target", "schema")
        .is_some_and(|target| Some(target) == staged_schema(document));
    match work {
        "catch_up_derived" if reorganized => {
            "unwind the READY staged generation to the fork point of the reorg its fence is on, then extend it along the source's current branch; it switches nothing"
        }
        "catch_up_derived" if standing == Some("transition_unfinished") => {
            "finish the READY staged generation's unfinished view transition from its canonical source, then check its position again and extend it while it is behind the active generation, or behind the source's tip when the active fence left the source's branch; it switches nothing"
        }
        "catch_up_derived" if standing == Some("consumer_history_behind") => {
            "replay the READY staged generation's lagging consumer from its canonical source until it holds the active generation's history; it switches nothing"
        }
        "rebuild_derived" if reorganized && resumes_stage => {
            "resume the unfinished staged generation: unwind it to the fork point of the reorg its fence is on, then build along the source's current branch"
        }
        _ => describe_work(work),
    }
}

fn describe_work(work: &str) -> &'static str {
    match work {
        "initialize" => "initialize the empty store",
        "upgrade" => "upgrade the store through the planned steps",
        "resume" => "resume the recorded step, then any later steps",
        "prepare_rebuild" => "provision a staged generation for a rebuild",
        "request_replacement" => {
            "record a request that the schema owner stage a fresh generation; it changes no generation"
        }
        "rebuild_derived" => "rebuild the derived data",
        "replace_derived" => {
            "build a fresh generation at the target beside the active one, discarding any staged store"
        }
        "check_staged_source" => {
            "validate the READY staged generation against its canonical source and the active generation; it switches nothing"
        }
        "catch_up_derived" => {
            "extend the READY staged generation from its canonical source until it is no longer behind the active generation, or, when the active fence left the source's branch, until it applied the event that committed the source's tip"
        }
        "promote_derived" => {
            "switch to the READY staged generation on current source evidence, revalidated under the writer's exclusivity, without rebuilding its data"
        }
        "finish_recorded_step" => "finish the recorded step with the release that started it",
        _ => "none",
    }
}

fn describe_remedy(remedy: &str) -> &'static str {
    match remedy {
        "rebuild_on_fresh_path" => {
            "to run this candidate binary, build the store again in an empty location; the existing store stays untouched"
        }
        "check_store_path" => "point the configuration at the store this process expects",
        "use_compatible_binary" => {
            "run a binary whose schema the store's floor admits, or restore a compatible generation"
        }
        "obtain_migration_path" => {
            "run a release that carries the adjacent steps from the store's schema"
        }
        "resolve_recorded_step" => {
            "finish or abort the recorded step with the release that started it"
        }
        "recover_journal" => {
            "abort the step with the release that started it, or restore the previous generation or a backup"
        }
        "run_rebuild_schema" => {
            "run the writer, or the PostgreSQL schema owner, from a release built for the reported schema, which finishes the rebuild, replacement, or promotion"
        }
        "retire_staged_generation" => {
            "retire the staged generation; the active generation stays untouched and the next assessment stages a fresh one"
        }
        "clear_replacement_request" => {
            "have the PostgreSQL schema owner clear the request from the active-generation pointer, which changes no generation; the writer records a fresh request if it still observes why one is needed"
        }
        "free_space" => "free the reported space for the actor, then restart it",
        "provide_inputs" => "configure the reported inputs for the actor, then restart it",
        _ => "none",
    }
}

/// The remedy `remedy` in `document`. A fresh build names the empty
/// location the engine and store need: a PostgreSQL schema or a `RocksDB`
/// path.
fn describe_document_remedy(document: &JsonDocument, remedy: &str) -> String {
    if remedy != "rebuild_on_fresh_path" {
        return describe_remedy(remedy).to_owned();
    }
    let location = match (text(document, "engine"), text(document, "identity")) {
        ("postgres", "canonical") => {
            "in an empty PostgreSQL schema: set `storage.postgres.schema` to a schema that is absent or empty"
        }
        ("postgres", "wallet") => {
            "in an empty PostgreSQL schema: set `wallet.postgres.schema` to a schema that is absent or empty"
        }
        ("postgres", _) => "in an empty PostgreSQL schema",
        ("rocksdb", "canonical") => {
            "at an empty RocksDB path: set `storage.path`, or `storage.data_dir` whose `canonical` subdirectory the store uses, to a location that is absent or empty"
        }
        ("rocksdb", "wallet") => {
            "at an empty RocksDB path: set `wallet.path`, or `storage.data_dir` whose `wallet` subdirectory the store uses, to a location that is absent or empty"
        }
        ("rocksdb", _) => "at an empty RocksDB path",
        _ => return describe_remedy(remedy).to_owned(),
    };
    format!(
        "to run this candidate binary, build the store again {location}; the existing store stays untouched"
    )
}

/// The readiness effect, and for a retired READY active generation the
/// readers that keep serving it.
fn describe_readiness(document: &JsonDocument) -> String {
    let readiness = readiness_effect(text(document, "outcome"));
    serving(document).map_or_else(
        || readiness.to_owned(),
        |serving| {
            format!(
                "{readiness}; readers keep serving the READY active generation at {} until a replacement is promoted",
                describe_target(serving)
            )
        },
    )
}

fn readiness_effect(outcome: &str) -> &'static str {
    match outcome {
        "open" => {
            "schema admitted: this candidate binary's schema admits the store and no schema work is pending; the store's inventory and runtime readiness are not checked"
        }
        "pending" => {
            "not admitted yet: roles of this candidate binary stay unready until the actor finishes; completion is published only after verification"
        }
        "blocked" => {
            "not admitted: the actor cannot proceed with this candidate binary, and its other roles wait"
        }
        "refused" => {
            "not admitted: this candidate binary refuses the store, and assessing again cannot change this until an operator acts"
        }
        _ => "unknown",
    }
}

/// How long the work interrupts readers already serving the store.
///
/// A plan's `downtime_seconds` bounds the interruption of readers already
/// admitted at the plan's source whose binary the target's compatibility
/// floor still admits. It counts only the steps' own elapsed times, a
/// resumed step's in full rather than the remainder its progress suggests,
/// never scheduling, retries, reassessment, or delays between steps, and is
/// unknown when a counted step is unmeasured or the sum overflows. Only a
/// plan of one online step interrupts none of them, which differs from a
/// blocking step measured at zero seconds.
///
/// A reader admitted at the source is built for a schema from the source
/// floor through the source schema. One built below the target floor is
/// refused once a step raising the floor above its schema is recorded, and
/// serves again only through a compatible binary. When the target floor is
/// above the source schema no admitted reader returns, so no bound applies
/// and the number is not printed. New opens wait only when the target floor
/// admits their binary.
///
/// A recorded step that this binary cannot finish is described for that
/// step alone: later steps, if any, are unknown to this binary, so new opens
/// wait at least until it finishes.
fn describe_downtime(
    document: &JsonDocument,
    plan: Option<&JsonDocument>,
    pending: bool,
) -> String {
    if let Some(plan) = plan {
        return describe_plan_downtime(document, plan);
    }
    if let Some(serving) = serving(document) {
        return format!(
            "none for readers the READY active generation at {} admits, which keep serving it until the switch",
            describe_target(serving)
        );
    }
    if text(document, "work") == "finish_recorded_step" {
        return document.get("journal").map_or_else(
            || "unknown (not measured)".to_owned(),
            |journal| describe_recorded_downtime(document, journal),
        );
    }
    if pending {
        "unknown (not measured)".to_owned()
    } else {
        "not applicable".to_owned()
    }
}

/// A numeric field of one of the document's states, such as the store's or
/// the target's `compat_floor`.
fn state_number(document: &JsonDocument, state: &str, key: &str) -> Option<u64> {
    document
        .get(state)
        .and_then(|state| state.get(key))
        .and_then(JsonDocument::as_u64)
}

/// A plan's interruption of the readers admitted at its source. A resumed
/// plan starts at the header its journal was recorded on, which is the
/// observed store header and the first step's source.
fn describe_plan_downtime(document: &JsonDocument, plan: &JsonDocument) -> String {
    let steps = plan
        .get("steps")
        .and_then(JsonDocument::as_array)
        .map_or(&[][..], Vec::as_slice);
    let source_schema = steps
        .first()
        .and_then(|step| step.get("from"))
        .and_then(JsonDocument::as_u64)
        .or_else(|| state_number(document, "store", "schema"));
    let source_floor = state_number(document, "store", "compat_floor");
    let target_floor = state_number(document, "target", "compat_floor");
    let source = source_schema.map_or_else(String::new, |schema| schema.to_string());
    let target = target_floor.map_or_else(String::new, |floor| floor.to_string());
    let new_opens = format!("new opens built for schema {target} or later wait through every step");
    if let Some((floor, schema)) = target_floor
        .zip(source_schema)
        .filter(|(floor, schema)| floor > schema)
    {
        return format!(
            "no bound applies, because the target floor {floor} is above the source schema {schema}: every reader admitted at schema {schema} is refused once a step raising the floor above its schema is recorded, and serves again only through a compatible binary built for schema {floor} or later; {new_opens}"
        );
    }
    let admitted = format!(
        "readers already admitted at schema {source} and built for schema {target} or later"
    );
    let excluded = if target_floor
        .zip(source_floor)
        .is_some_and(|(target, source)| target > source)
    {
        format!(
            "; readers built for a schema below {target} are refused once a step raising the floor above theirs is recorded, and serve again only through a compatible binary"
        )
    } else {
        String::new()
    };
    let resumed = if text(document, "work") == "resume"
        && steps
            .first()
            .is_some_and(|step| step_class(step) != "online")
    {
        ", the resumed step's in full rather than the remainder its progress suggests"
    } else {
        ""
    };
    let single_online = matches!(steps, [step] if step_class(step) == "online");
    match plan.get("downtime_seconds").and_then(JsonDocument::as_u64) {
        Some(0) if single_online => {
            format!("none for {admitted}, which keep serving through the online step; {new_opens}")
        }
        Some(seconds) => format!(
            "at most {seconds} seconds for {admitted}, counting only the steps' own elapsed times{resumed}, not scheduling, retries, reassessment, or delays between steps{excluded}; {new_opens}"
        ),
        None => format!(
            "unknown for {admitted}, because a counted step is not measured or the total overflows{excluded}; {new_opens}"
        ),
    }
}

/// The interruption of the recorded step another release must finish.
///
/// It is scoped to that step: this binary knows neither its elapsed time
/// nor any later step. Readers below the step's floor are refused as soon
/// as it is recorded; only readers its floor admits wait.
fn describe_recorded_downtime(document: &JsonDocument, journal: &JsonDocument) -> String {
    const LATER: &str = "later steps, if any, are unknown to this binary";
    let floor = number(journal, "compat_floor");
    let new_opens =
        format!("new opens built for schema {floor} or later wait at least until it finishes");
    match step_class(journal) {
        "online" => format!(
            "for the recorded online step only: readers holding an admission at its source, schema {}, keep serving while it runs, and other readers built for schema {floor} or later wait; {new_opens}; {LATER}",
            number(journal, "from"),
        ),
        class => {
            let raised = journal
                .get("compat_floor")
                .and_then(JsonDocument::as_u64)
                .zip(state_number(document, "store", "compat_floor"))
                .is_some_and(|(recorded, store)| recorded > store);
            let refused = if raised {
                format!(
                    ", and readers built for a schema below {floor} are already refused and serve again only through a compatible binary"
                )
            } else {
                String::new()
            };
            format!(
                "for the recorded {class} step only: unknown (not measured); readers built for schema {floor} or later wait while it runs{refused}; {new_opens}; {LATER}"
            )
        }
    }
}

/// The space the actor reserves before it starts.
///
/// The reservation is a conservative sum of measured upper bounds, never a
/// minimum. An unmeasured step reserves nothing, so a partly measured plan
/// still reserves its measured part. On a PostgreSQL derived store, the
/// owner's initialization or staging and the writer's request reserve
/// nothing themselves: the derived writer reserves the rebuild's space
/// later, before it rebuilds.
fn describe_space(document: &JsonDocument, source: Option<&JsonDocument>, pending: bool) -> String {
    let work = text(document, "work");
    let postgres_derived =
        text(document, "engine") == "postgres" && text(document, "identity") != "canonical";
    let preparation = match work {
        "initialize" => Some("initializing the generation"),
        "prepare_rebuild" => Some("staging the generation"),
        "request_replacement" => Some("recording the request"),
        _ => None,
    };
    if let Some(preparation) = preparation.filter(|_| postgres_derived) {
        return format!(
            "{preparation} reserves none; {}",
            later_rebuild_reservation(source)
        );
    }
    match work {
        "promote_derived" => {
            return "not applicable, promotion reserves no space for finished data".to_owned();
        }
        "check_staged_source" => {
            return "not applicable, validation reserves no space and changes no generation"
                .to_owned();
        }
        "catch_up_derived" => {
            return "not applicable, catching up extends the finished staged data and reserves no rebuild space"
                .to_owned();
        }
        _ => {}
    }
    reserved_space(source, pending)
}

/// The rebuild space a PostgreSQL derived writer reserves later, before it
/// rebuilds the generation the current work prepares.
fn later_rebuild_reservation(requirements: Option<&JsonDocument>) -> String {
    requirements
        .and_then(|requirements| requirements.get("space_bytes"))
        .and_then(JsonDocument::as_u64)
        .map_or_else(
            || {
                "the space the derived writer later reserves before it rebuilds is unknown (not measured)"
                    .to_owned()
            },
            |bound| {
                format!(
                    "the derived writer later reserves at most {bound} bytes, in full, before it rebuilds; the rebuild may use less"
                )
            },
        )
}

/// The conservative reservation of a plan's steps or a rebuild.
fn reserved_space(source: Option<&JsonDocument>, pending: bool) -> String {
    if let Some(bound) = source
        .and_then(|source| source.get("space_bytes"))
        .and_then(JsonDocument::as_u64)
    {
        return format!(
            "at most {bound} bytes, reserved in full before the actor starts; the work may use less"
        );
    }
    let steps = source
        .and_then(|source| source.get("steps"))
        .and_then(JsonDocument::as_array)
        .map_or(&[][..], Vec::as_slice);
    let bounds: Vec<u64> = steps
        .iter()
        .filter_map(|step| step.get("space_bytes").and_then(JsonDocument::as_u64))
        .collect();
    let measured: u128 = bounds.iter().copied().map(u128::from).sum();
    match (measured, pending) {
        (_, false) => "not applicable".to_owned(),
        // Every step is measured, so the unknown total is a sum past
        // `u64::MAX`; the actor's own reservation stays exact.
        (measured, true) if !steps.is_empty() && bounds.len() == steps.len() => format!(
            "unknown, because the measured bounds sum past {} bytes; the actor reserves the exact sum, {measured} bytes, before it starts",
            u64::MAX
        ),
        (0, true) => "unknown (not measured)".to_owned(),
        (measured, true) => format!(
            "unknown, because a step is not measured; the actor reserves the measured {measured} bytes before it starts"
        ),
    }
}

/// One planned step, with the readers it lets serve or excludes.
///
/// An online step lets serve only readers that hold an admission at its own
/// source schema; a reader that waited through an earlier step, or missed
/// the gap between steps, waits through it too. Only readers the step's
/// floor admits wait. A blocking step that raises the floor above
/// `previous_floor` refuses readers built below it once it is recorded.
fn describe_step(step: &JsonDocument, previous_floor: Option<u64>) -> String {
    let elapsed = step
        .get("duration_seconds")
        .and_then(JsonDocument::as_u64)
        .map_or_else(
            || "elapsed time not measured".to_owned(),
            |seconds| format!("at most {seconds} seconds"),
        );
    let floor = step.get("compat_floor").and_then(JsonDocument::as_u64);
    let raised = floor
        .filter(|floor| previous_floor.is_some_and(|previous| *floor > previous))
        .map_or_else(String::new, |floor| {
            format!(", and readers built below schema {floor} are refused once it is recorded")
        });
    let readers = match step_class(step) {
        "online" => format!(
            "readers holding an admission at schema {} keep serving, and other readers built for schema {} or later wait",
            number(step, "from"),
            number(step, "compat_floor"),
        ),
        _ => format!(
            "readers built for schema {} or later wait{raised}",
            number(step, "compat_floor")
        ),
    };
    format!(
        "schema {} to {} (floor {}), {}: {readers}; {elapsed}",
        number(step, "from"),
        number(step, "to"),
        number(step, "compat_floor"),
        step_class(step),
    )
}

/// What the work reads from the node.
///
/// A known plan with no inputs differs from no plan: a rebuild declares its
/// own sources, other work without migration steps reads none, and only the
/// release that started a recorded step declares its inputs.
fn describe_inputs(document: &JsonDocument, plan: Option<&JsonDocument>) -> String {
    let detail = declared(plan).map_or_else(
        || {
            declared(rebuild_requirements(document)).map_or_else(
                || describe_unplanned_inputs(document).to_owned(),
                |requirements| describe_rebuild_inputs(document, requirements),
            )
        },
        |plan| {
            let names = join_strings(plan, "required_inputs");
            if names.is_empty() {
                "no planned step reads it".to_owned()
            } else {
                format!("the plan reads {names}")
            }
        },
    );
    format!("not contacted by inspection; {detail}")
}

fn describe_rebuild_inputs(document: &JsonDocument, requirements: &JsonDocument) -> String {
    let reads_node = requirements
        .get("required_inputs")
        .and_then(JsonDocument::as_array)
        .is_some_and(|inputs| inputs.iter().any(|input| input == "node"));
    let reader = rebuild_reader(document);
    if reads_node {
        format!("{reader} reads it")
    } else {
        format!("{reader} does not read it")
    }
}

/// What reads the sources `rebuild_requirements` lists: the rebuild, the
/// rebuild a writer's request asks for, or a catch-up of finished data.
fn rebuild_reader(document: &JsonDocument) -> &'static str {
    match text(document, "work") {
        "catch_up_derived" => "catching up",
        "request_replacement" => "the requested rebuild",
        _ => "the rebuild",
    }
}

/// `source` when it declares its inputs.
fn declared(source: Option<&JsonDocument>) -> Option<&JsonDocument> {
    source.filter(|source| {
        source
            .get("required_inputs")
            .is_some_and(JsonDocument::is_array)
    })
}

fn rebuild_requirements(document: &JsonDocument) -> Option<&JsonDocument> {
    document
        .get("rebuild_requirements")
        .filter(|requirements| !requirements.is_null())
}

fn describe_unplanned_inputs(document: &JsonDocument) -> &'static str {
    match document.get("work").and_then(JsonDocument::as_str) {
        None => "not applicable, no work is pending",
        Some(
            "initialize"
            | "prepare_rebuild"
            | "request_replacement"
            | "rebuild_derived"
            | "replace_derived"
            | "catch_up_derived",
        ) => "not applicable, this work runs no migration step",
        Some("check_staged_source") => {
            "validation does not read it; it reads the canonical store and switches nothing"
        }
        Some("promote_derived") => {
            "promotion rebuilds nothing and does not read it; it revalidates against the canonical store before the switch"
        }
        Some("finish_recorded_step") => {
            "unknown, only the release that recorded the step declares its inputs"
        }
        Some(_) => "unknown",
    }
}

/// What both text forms assess, and what inspection never checks.
const SCOPE_LINE: &str = "Scope:       schema admission of this candidate binary only; the store's inventory and runtime readiness are not checked";

fn header_lines(document: &JsonDocument, lines: &mut Vec<String>) {
    lines.push(format!(
        "This binary: candidate 1.x {} schema {} ({}, {})",
        text(document, "identity"),
        number(document, "binary_schema"),
        text(document, "engine"),
        text(document, "network"),
    ));
    lines.push(SCOPE_LINE.to_owned());
    lines.push(format!(
        "Installed:   {}",
        document
            .get("store")
            .map_or_else(String::new, describe_store)
    ));
    lines.push(format!(
        "Journal:     {}",
        document
            .get("journal")
            .map_or_else(String::new, describe_journal)
    ));
    if let Some(trigger) = present(document, "rebuild_trigger") {
        lines.push(format!("Trigger:     {}", describe_trigger(trigger)));
    }
    if let Some(staged) = present(document, "staged") {
        lines.push(format!("Staged:      {}", describe_staged(staged)));
    }
    if let Some(standing) = present(document, "staged_standing") {
        lines.push(format!(
            "Evidence:    {}",
            describe_evidence(present(document, "staged_source"), standing)
        ));
    }
    if let Some(request) = present(document, "replacement_request") {
        lines.push(format!("Request:     {}", describe_request(request)));
    }
    if let Some(request) = present(document, "proposed_replacement_request") {
        lines.push(format!(
            "Proposed:    {}",
            describe_proposed_request(document, request)
        ));
    }
    if let Some(serving) = serving(document) {
        lines.push(format!(
            "Serving:     the READY active generation at {}, which readers keep serving until a replacement is promoted",
            describe_target(serving)
        ));
    }
    lines.push(format!("Outcome:     {}", describe_outcome(document)));
    let unmet = document
        .get("unmet")
        .and_then(JsonDocument::as_array)
        .filter(|unmet| !unmet.is_empty());
    match (
        unmet,
        document.get("refusal").filter(|refusal| !refusal.is_null()),
    ) {
        // The refusal of a blocked actor is its first unmet requirement.
        (Some(unmet), _) => {
            for requirement in unmet {
                let code = text(requirement, "code");
                let remedy = text(requirement, "remedy");
                lines.push(format!(
                    "Unmet:       {code}: {}; {}",
                    describe_reason(document, code, remedy, requirement),
                    describe_document_remedy(document, remedy)
                ));
            }
        }
        (None, Some(refusal)) => lines.push(format!(
            "Reason:      {}",
            describe_reason(
                document,
                text(document, "code"),
                text(document, "remedy"),
                refusal
            )
        )),
        (None, None) => {}
    }
}

/// The header the work produces, in both text forms; a document without
/// work has none and prints no line.
fn next_lines(document: &JsonDocument, lines: &mut Vec<String>) {
    if let Some(target) = present(document, "target") {
        let described = if provisional_floor(document) {
            format!(
                "schema {}, at {}; {}",
                number(target, "schema"),
                declared_floor(document),
                provisional_floors(document, target)
            )
        } else {
            describe_target(target)
        };
        lines.push(format!("Target:      {described}"));
    }
    let actor = text(document, "actor");
    if !actor.is_empty() {
        lines.push(format!("Next actor:  {}", describe_actor(document)));
        lines.push(format!("Work:        {}", describe_document_work(document)));
    }
    if let Some(handoff) = describe_handoff(document) {
        lines.push(format!("Handoff:     {handoff}"));
    }
    if let Some(command) = document.get("command").and_then(JsonDocument::as_str) {
        lines.push(if text(document, "code") == "STORE_UNINITIALIZED" {
            "Owner runs:  nothing yet, because `zinder index` still initializes an empty schema"
                .to_owned()
        } else {
            format!("Owner runs:  `{command}`")
        });
    }
    let remedy = text(document, "remedy");
    if !remedy.is_empty() {
        lines.push(format!(
            "Remedy:      {}",
            describe_document_remedy(document, remedy)
        ));
    }
}

fn render_status(document: &JsonDocument) -> String {
    let mut lines = Vec::new();
    header_lines(document, &mut lines);
    next_lines(document, &mut lines);
    lines.join("\n")
}

fn render_plan(document: &JsonDocument) -> String {
    let mut lines = Vec::new();
    header_lines(document, &mut lines);
    next_lines(document, &mut lines);
    let outcome = text(document, "outcome");
    let pending = matches!(outcome, "pending" | "blocked");
    let plan = document.get("plan").filter(|plan| !plan.is_null());
    let requirements = rebuild_requirements(document);
    if let Some(requirements) = requirements {
        lines.push(format!(
            "Sources:     {} reads {}",
            rebuild_reader(document),
            join_strings(requirements, "required_inputs")
        ));
    }
    if let Some(steps) = plan
        .and_then(|plan| plan.get("steps"))
        .and_then(JsonDocument::as_array)
    {
        let mut previous_floor = document
            .get("store")
            .and_then(|store| store.get("compat_floor"))
            .and_then(JsonDocument::as_u64);
        for step in steps {
            lines.push(format!(
                "Step:        {}",
                describe_step(step, previous_floor)
            ));
            previous_floor = step
                .get("compat_floor")
                .and_then(JsonDocument::as_u64)
                .or(previous_floor);
        }
    }
    lines.push(format!("Readiness:   {}", describe_readiness(document)));
    lines.push(format!(
        "Downtime:    {}",
        describe_downtime(document, plan, pending)
    ));
    lines.push(format!(
        "Space:       {}",
        describe_space(document, plan.or(requirements), pending)
    ));
    lines.push(format!("Node:        {}", describe_inputs(document, plan)));
    if matches!(
        text(document, "work"),
        "upgrade" | "resume" | "finish_recorded_step"
    ) {
        lines.push(
            "Recovery:    no down-migrations; rolling back across a raised floor needs the previous generation or a matching backup"
                .to_owned(),
        );
    }
    lines.push("Inspection changed nothing and applied no migration.".to_owned());
    lines.join("\n")
}

#[allow(
    clippy::print_stdout,
    reason = "zinder migrate prints its report on stdout for operators and scripts"
)]
fn emit_stdout(rendered: &str) {
    println!("{rendered}");
}

#[cfg(test)]
mod tests;
