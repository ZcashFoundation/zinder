//! Runtime role admission and migration status through the release binary.

use std::time::Duration;

use super::cli_and_config::{postgres_test_base_env, zinder_command};

#[tokio::test]
#[ignore = "requires ZINDER_TEST_POSTGRES_DATABASE_URL"]
async fn direct_roles_refuse_privileged_runtime_connections() -> eyre::Result<()> {
    let owner = std::env::var("ZINDER_TEST_POSTGRES_DATABASE_URL")?;
    for (role, profile, url) in [
        ("compat-lightwalletd", "light-wallet", "READ_URL"),
        ("explorer", "explorer", "READ_URL"),
        ("ingest", "light-wallet", "WRITE_URL"),
    ] {
        let mut command = zinder_command(&["run", role]);
        command
            .envs(postgres_test_base_env())
            .env("ZINDER_DEPLOYMENT__PROFILE", profile)
            .env("ZINDER_OPS__LISTEN_ADDR", "none")
            .env(format!("ZINDER_STORAGE__POSTGRES__{url}"), &owner);
        let output = tokio::time::timeout(
            Duration::from_secs(10),
            tokio::process::Command::from(command)
                .kill_on_drop(true)
                .output(),
        )
        .await??;
        assert!(!output.status.success());
        let message = String::from_utf8(output.stderr)?;
        assert!(!message.contains(&owner));
        assert!(message.contains("runtime role"), "{role}: {message}");
    }
    Ok(())
}

#[tokio::test]
#[ignore = "requires ZINDER_TEST_POSTGRES_DATABASE_URL"]
async fn reader_startup_refuses_a_writer_login_without_ddl_rights() -> eyre::Result<()> {
    zinder_testkit::postgres::with_runtime_database(async |db| {
        let migrated = zinder_command(&["migrate", "apply"])
            .envs(postgres_test_base_env())
            .env("ZINDER_STORAGE__POSTGRES__MIGRATE_URL", db.url.as_str())
            .output()?;
        assert!(migrated.status.success());
        let writer = db.login("zinder_writer").await?;
        for args in [["serve", "--readers-only"], ["run", "compat-lightwalletd"]] {
            let mut command = zinder_command(&args);
            command
                .envs(postgres_test_base_env())
                .env("ZINDER_DEPLOYMENT__PROFILE", "light-wallet")
                .env("ZINDER_OPS__LISTEN_ADDR", "none")
                .env("ZINDER_STORAGE__POSTGRES__READ_URL", writer.as_str());
            let output = tokio::time::timeout(
                Duration::from_secs(10),
                tokio::process::Command::from(command)
                    .kill_on_drop(true)
                    .output(),
            )
            .await??;
            assert!(!output.status.success());
            let message = String::from_utf8(output.stderr)?;
            assert!(!message.contains(writer.as_str()));
            assert!(message.contains("data grants"), "{args:?}: {message}");
        }
        Ok(())
    })
    .await
}

#[test]
#[ignore = "requires ZINDER_TEST_POSTGRES_DATABASE_URL"]
fn json_status_reports_a_populated_schema_without_a_ledger() -> eyre::Result<()> {
    let owner = std::env::var("ZINDER_TEST_POSTGRES_DATABASE_URL")?;
    let output = zinder_command(&["migrate", "status", "--json"])
        .envs(postgres_test_base_env())
        .env("ZINDER_STORAGE__POSTGRES__MIGRATE_URL", &owner)
        .env("ZINDER_STORAGE__POSTGRES__SCHEMA", "pg_catalog")
        .output()?;
    assert!(!output.status.success());
    assert!(String::from_utf8(output.stderr)?.contains("REBUILD_REQUIRED"));
    let status: serde_json::Value = serde_json::from_slice(&output.stdout)?;
    assert_eq!(status["engine"], "postgres");
    assert_eq!(status["status"], "refused");
    assert_eq!(status["reason"], "REBUILD_REQUIRED");
    assert_eq!(status["target_version"], 1);
    Ok(())
}

#[tokio::test]
#[ignore = "requires ZINDER_TEST_POSTGRES_DATABASE_URL"]
async fn migrations_refuse_another_network_without_touching_the_header_or_ledger()
-> eyre::Result<()> {
    use zinder_core::{BlockHash, BlockHeight, BlockId};
    use zinder_postgres::{PostgresCanonicalBuilder, PostgresPoolConfig, PostgresWriterConfig};
    use zinder_store::{CanonicalReorgPolicy, CanonicalStoreBuildPlan, RawBlobRetention};

    zinder_testkit::postgres::with_runtime_database(async |db| {
        let schema = "network_admission";
        let migrate = |action: &str, network: &str| {
            zinder_command(&["migrate", action])
                .envs(postgres_test_base_env())
                .env("ZINDER_NETWORK__NAME", network)
                .env("ZINDER_STORAGE__POSTGRES__MIGRATE_URL", db.url.as_str())
                .env("ZINDER_STORAGE__POSTGRES__SCHEMA", schema)
                .output()
        };
        assert!(migrate("apply", "zcash-regtest")?.status.success());
        let pool = PostgresPoolConfig::new(db.url.as_str().to_owned().into(), schema);
        let segments = tempfile::tempdir()?;
        let blobs = zinder_query::build_segment_blob_store(
            &zinder_runtime::ResolvedSegmentStoreSettings::Fs {
                path: segments.path().to_owned(),
            },
        )?;
        let config = PostgresWriterConfig::new(pool, blobs, "network-test");
        let plan = CanonicalStoreBuildPlan::complete(
            &zinder_testkit::sample_regtest_upgrade_activations(),
            0,
            BlockId::new(BlockHeight::new(1), BlockHash::from_bytes([1; 32])),
            RawBlobRetention::None,
            CanonicalReorgPolicy::new(10)?,
        )?;
        let _builder = PostgresCanonicalBuilder::begin_construction(config, plan, [1; 32]).await?;
        let revisions = || async {
            let row = db
                .admin
                .query_one(
                    "SELECT m.xmin::text, l.xmin::text FROM network_admission.store_metadata m
                 CROSS JOIN network_admission.schema_migrations l WHERE m.id = 1 AND l.version = 1",
                    &[],
                )
                .await?;
            eyre::Ok((row.get::<_, String>(0), row.get::<_, String>(1)))
        };
        let before = revisions().await?;
        for action in ["apply", "prune", "abort", "plan", "verify", "status"] {
            let output = migrate(action, "zcash-mainnet")?;
            assert!(!output.status.success(), "{action}");
            assert!(
                String::from_utf8_lossy(&output.stderr).contains("stored network"),
                "{action}"
            );
        }
        assert_eq!(revisions().await?, before);
        assert!(migrate("verify", "zcash-regtest")?.status.success());
        Ok(())
    })
    .await
}
