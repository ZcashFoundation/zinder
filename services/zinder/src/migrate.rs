use zinder_runtime::{
    ConfigLoader, StorageEngine, ZinderConfig, resolve_postgres_migration_storage,
};

use crate::cli::{MigrateArgs, MigrationAction};

#[allow(clippy::print_stdout, reason = "migration reports are CLI output")]
pub(super) async fn run(args: MigrateArgs) -> Result<(), String> {
    let config: ZinderConfig = ConfigLoader::new()
        .with_file(args.config_path)
        .with_zinder_env()
        .map_err(|error| error.to_string())?
        .load()
        .map_err(|error| error.to_string())?;
    let engine = config.storage.engine.unwrap_or_default();
    if engine != StorageEngine::Postgres {
        return Err("select storage.engine=postgres to migrate a PostgreSQL schema".to_owned());
    }
    let settings = resolve_postgres_migration_storage(&config.storage.postgres)
        .map_err(|error| error.to_string())?;
    let pool = zinder_query::build_postgres_pool_config(&settings);
    if matches!(args.action, MigrationAction::Apply) {
        zinder_postgres::apply_migrations(pool.clone())
            .await
            .map_err(|error| {
                if let zinder_postgres::PostgresStoreError::WriteDeadlineElapsed { .. } = error {
                    format!("{error}. The transaction may have committed. It is safe to rerun zinder migrate apply.")
                } else {
                    error.to_string()
                }
            })?;
    }
    let target = zinder_postgres::CANONICAL_SCHEMA_FORMAT_VERSION;
    let version = zinder_postgres::migration_status(pool)
        .await
        .map_err(|error| {
            if let zinder_postgres::PostgresStoreError::Header(refusal) = &error {
                report_refusal(args.action, engine, target, header_reason(*refusal));
            } else if let zinder_postgres::PostgresStoreError::AdmissionRefused { reason } = &error
            {
                report_refusal(args.action, engine, target, reason);
            }
            error.to_string()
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

fn header_reason(refusal: zinder_store::StoreAdmissionError) -> &'static str {
    zinder_runtime::ReadinessCause::from(refusal)
        .store_admission_reason()
        .map_or("SCHEMA_MISMATCH", |reason| reason.as_str_name())
}

#[allow(clippy::print_stdout, reason = "migration reports are CLI output")]
fn report_refusal(action: MigrationAction, engine: StorageEngine, target: u16, reason: &str) {
    if matches!(action, MigrationAction::Status { json: true }) {
        println!(
            "{}",
            serde_json::json!({
                "engine": engine.as_str(), "status": "refused", "schema_version": null,
                "target_version": target, "reason": reason,
            })
        );
    }
}
