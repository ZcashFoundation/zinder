use zinder_core::Network;
use zinder_runtime::{
    ConfigLoader, StorageEngine, ZinderConfig, resolve_postgres_migration_storage,
};

use crate::cli::{MigrateArgs, MigrationAction};

#[allow(clippy::print_stdout, reason = "migration reports are CLI output")]
pub(super) async fn run(args: MigrateArgs) -> Result<(), String> {
    let config: ZinderConfig = ConfigLoader::new()
        .with_file(args.config_path)
        .with_zinder_env()
        .and_then(ConfigLoader::load)
        .map_err(|error| report_failure(args.action, None, "CONFIGURATION_INVALID", error))?;
    let engine = config.storage.engine.unwrap_or_default();
    let invalid_config =
        |error| report_failure(args.action, Some(engine), "CONFIGURATION_INVALID", error);
    let network = config.network.resolve().map_err(invalid_config)?;
    if engine == StorageEngine::Rocksdb {
        let data_dir = zinder_runtime::validate_optional_data_dir(
            args.data_dir.or_else(|| config.storage.data_dir.clone()),
        )
        .map_err(invalid_config)?;
        let root = crate::config::resolve_canonical_primary(&config.storage, data_dir.as_deref());
        let wallet = crate::config::wallet_primary_path(&config.wallet, data_dir.as_deref());
        return migrate_rocksdb(root, wallet, network, args.action).await;
    }
    let settings =
        resolve_postgres_migration_storage(&config.storage.postgres).map_err(invalid_config)?;
    let pool = zinder_query::build_postgres_pool_config(&settings);
    if matches!(args.action, MigrationAction::Apply) {
        zinder_postgres::apply_migrations(pool.clone(), network)
            .await
            .map_err(|error| postgres_apply_error(&error))?;
    }
    let target = zinder_postgres::CANONICAL_SCHEMA_FORMAT_VERSION;
    let version = zinder_postgres::migration_status(pool, network)
        .await
        .map_err(|error| {
            use zinder_postgres::PostgresStoreError;
            let reason = if let PostgresStoreError::Header(refusal) = &error {
                header_reason(*refusal)
            } else if matches!(error, PostgresStoreError::Config { .. }) {
                "CONFIGURATION_INVALID"
            } else if matches!(error, PostgresStoreError::AdmissionRefused { .. }) {
                "ADMISSION_REFUSED"
            } else {
                "STORAGE_UNAVAILABLE"
            };
            report_failure(args.action, Some(engine), reason, error)
        })?;
    let status = if version.is_some() {
        "current"
    } else {
        "empty"
    };
    match args.action {
        MigrationAction::Status { json: true } => {
            println!(
                "{}",
                serde_json::json!({
                    "engine": engine.as_str(), "status": status, "schema_version": version,
                    "target_version": target,
                })
            );
        }
        MigrationAction::Verify if version.is_none() => {
            return Err("empty schema: run zinder migrate apply".to_owned());
        }
        MigrationAction::Plan if version.is_none() => {
            println!("Create PostgreSQL schema version {target} and grant runtime privileges");
        }
        MigrationAction::Abort => println!("No pending PostgreSQL transaction to abort"),
        MigrationAction::Prune => println!("PostgreSQL has no retained generations"),
        MigrationAction::Status { json: false }
        | MigrationAction::Plan
        | MigrationAction::Verify
        | MigrationAction::Apply => {
            if let Some(installed) = version {
                println!("PostgreSQL schema {installed} is current");
            } else {
                println!("Empty PostgreSQL schema. Run zinder migrate apply");
            }
        }
    }
    Ok(())
}

fn postgres_apply_error(error: &zinder_postgres::PostgresStoreError) -> String {
    if let zinder_postgres::PostgresStoreError::WriteDeadlineElapsed { .. } = error {
        format!(
            "{error}. The transaction may have committed. It is safe to rerun zinder migrate apply."
        )
    } else {
        error.to_string()
    }
}

fn header_reason(refusal: zinder_store::StoreAdmissionError) -> &'static str {
    zinder_runtime::ReadinessCause::from(refusal)
        .store_admission_reason()
        .map_or("SCHEMA_MISMATCH", |reason| reason.as_str_name())
}

#[allow(clippy::print_stdout, reason = "migration reports are CLI output")]
fn report_failure(
    action: MigrationAction,
    engine: Option<StorageEngine>,
    reason: &'static str,
    error: impl std::fmt::Display,
) -> String {
    if matches!(action, MigrationAction::Status { json: true }) {
        let target = engine.map(|engine| match engine {
            StorageEngine::Rocksdb => zinder_store::CANONICAL_STORE_SCHEMA_VERSION,
            StorageEngine::Postgres => zinder_postgres::CANONICAL_SCHEMA_FORMAT_VERSION,
        });
        println!(
            "{}",
            serde_json::json!({
                "engine": engine, "status": "refused", "schema_version": null,
                "target_version": target, "reason": reason,
            })
        );
    }
    error.to_string()
}

#[allow(clippy::print_stdout, reason = "migration reports are CLI output")]
async fn migrate_rocksdb(
    root: std::path::PathBuf,
    wallet: std::path::PathBuf,
    network: Network,
    action: MigrationAction,
) -> Result<(), String> {
    use zinder_store::{CanonicalStoreError, RocksDbCanonicalStore, RocksDbMigration};

    let engine = Some(StorageEngine::Rocksdb);
    let operation = match action {
        MigrationAction::Status { .. } | MigrationAction::Plan => RocksDbMigration::Status,
        MigrationAction::Apply => RocksDbMigration::Apply,
        MigrationAction::Abort => RocksDbMigration::Abort,
        MigrationAction::Verify => RocksDbMigration::Verify,
        MigrationAction::Prune => RocksDbMigration::Prune,
    };
    let report = tokio::task::spawn_blocking(move || {
        let report = RocksDbCanonicalStore::migrate(&root, network, operation)?;
        if operation == RocksDbMigration::Prune && report.schema_version.is_some() {
            let views = zinder_materialized_views::MaterializedViewStore::path_for_canonical(&root);
            zinder_store::DerivedStoreRebuild::prune(&wallet, |active| {
                zinder_wallet_rocksdb::RocksDbWalletSecondary::primary_is_ready(active, network)
                    .map_err(std::io::Error::other)
            })
            .map_err(|source| CanonicalStoreError::PathUnavailable {
                path: wallet,
                source,
            })?;
            zinder_store::DerivedStoreRebuild::prune(&views, |active| {
                zinder_materialized_views::MaterializedViewStore::ready_for_prune(active)
                    .map_err(std::io::Error::other)
            })
            .map_err(|source| CanonicalStoreError::PathUnavailable {
                path: views,
                source,
            })?;
        }
        Ok(report)
    })
    .await
    .map_err(|error| report_failure(action, engine, "STORAGE_UNAVAILABLE", error))?
    .map_err(|error| {
        let reason = if let CanonicalStoreError::Header(refusal) = &error {
            header_reason(*refusal)
        } else if let CanonicalStoreError::PathUnavailable { source, .. } = &error {
            if source.kind() == std::io::ErrorKind::InvalidData {
                "ACTIVE_SET_INVALID"
            } else {
                "PATH_UNAVAILABLE"
            }
        } else if matches!(error, CanonicalStoreError::AdmissionRefused { .. }) {
            "ADMISSION_REFUSED"
        } else {
            "STORAGE_UNAVAILABLE"
        };
        report_failure(action, engine, reason, error)
    })?;
    if matches!(action, MigrationAction::Status { json: true }) {
        let mut status = serde_json::to_value(report)
            .map_err(|error| report_failure(action, engine, "STORAGE_UNAVAILABLE", error))?;
        status["engine"] = StorageEngine::Rocksdb.as_str().into();
        println!("{status}");
    } else if let Some(version) = report.schema_version {
        println!(
            "RocksDB schema {version}, target {}, {}, {} retained generation(s)",
            report.target_version, report.status, report.retained_generations
        );
        if matches!(action, MigrationAction::Plan) && version < report.target_version {
            println!(
                "Stop all writers and readers and run zinder migrate apply to build and verify a sibling generation"
            );
        }
    } else {
        println!(
            "Empty RocksDB store. The writer will create schema {}",
            report.target_version
        );
    }
    Ok(())
}
