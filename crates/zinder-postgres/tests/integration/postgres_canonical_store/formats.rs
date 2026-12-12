use std::process::Command;

use eyre::ensure;
use tokio_postgres::config::Host;
use zinder_postgres::{CANONICAL_SCHEMA_FORMAT_VERSION, apply_migrations, migration_status};
use zinder_testkit::formats;

use super::*;

fn pg_dump(env: &PostgresTestEnv, mode: &[&str]) -> Result<String> {
    let config = env
        .write_url
        .expose_secret()
        .parse::<tokio_postgres::Config>()?;
    let mut command = if let Some(id) = std::env::var_os("ZINDER_TEST_POSTGRES_CONTAINER") {
        // Use the server image's pinned pg_dump over its local socket.
        let mut docker = Command::new("docker");
        docker.arg("exec").arg(id).arg("pg_dump");
        docker
    } else {
        let [Host::Tcp(host)] = config.get_hosts() else {
            return Err(eyre!("postgres: expected a direct test database URL"));
        };
        let mut local = Command::new("pg_dump");
        local.env("PGHOST", host).env(
            "PGPORT",
            config.get_ports().first().unwrap_or(&5432).to_string(),
        );
        if let Some(password) = config.get_password() {
            local.env("PGPASSWORD", std::str::from_utf8(password)?);
        }
        local
    };
    let output = command
        .args([
            "--no-owner",
            "--no-privileges",
            "--no-password",
            "--schema",
            &env.schema_name,
        ])
        .args([
            "--username",
            config
                .get_user()
                .ok_or_else(|| eyre!("missing postgres user"))?,
        ])
        .args([
            "--dbname",
            config
                .get_dbname()
                .ok_or_else(|| eyre!("missing postgres database"))?,
        ])
        .args(mode)
        .output()?;
    ensure!(
        output.status.success(),
        "postgres: pg_dump failed, check the client major and disposable database"
    );
    let mut sql = String::new();
    for line in std::str::from_utf8(&output.stdout)?.lines() {
        if line.is_empty()
            || line.starts_with("--")
            || line.starts_with("\\restrict ")
            || line.starts_with("\\unrestrict ")
        {
            continue;
        }
        sql.push_str(&line.replace(&env.schema_name, "@schema@"));
        sql.push('\n');
    }
    Ok(sql)
}

#[tokio::test]
#[ignore = "requires ZINDER_TEST_POSTGRES_DATABASE_URL and pg_dump"]
async fn golden_format_postgres_migrations_and_regtest_rows() -> Result<()> {
    let fresh = PostgresTestEnv::setup("golden").await?;
    let version = CANONICAL_SCHEMA_FORMAT_VERSION;
    let (client, connection) =
        tokio_postgres::connect(fresh.write_url.expose_secret(), NoTls).await?;
    let driver = tokio::spawn(connection);
    let schema = &fresh.schema_name;
    let steps = client
        .query(
            &format!("SELECT version FROM {schema}.schema_migrations ORDER BY version"),
            &[],
        )
        .await?;
    assert_eq!(
        steps
            .iter()
            .map(|row| row.get::<_, i32>(0))
            .collect::<Vec<_>>(),
        (1..=i32::from(version)).collect::<Vec<_>>(),
        "postgres: register all adjacent migrations through the current version"
    );
    let ddl = pg_dump(&fresh, &["--schema-only"])?;
    let golden = formats::vector("postgres", version, "postgres.sql", ddl.as_bytes())?;

    let writer = rebuild_catalog_fixture(&fresh, 2, 1, 4, CURSOR_AUTH_KEY).await?;
    let epoch = writer.visible_epoch();
    writer.release_lease().await?;
    client.batch_execute(&format!("
        UPDATE {schema}.store_metadata SET canonical_identity = 'canonical:00000000-0000-0000-0000-000000000001',
            visible_tip_published_at = 'epoch', updated_at = 'epoch';
        UPDATE {schema}.canonical_writer_fence SET instance_id = '00000000-0000-0000-0000-000000000002',
            lease_expires_at = 'epoch', fenced_at = 'epoch';
        UPDATE {schema}.schema_migrations SET applied_at = 'epoch';
    ")).await?;
    let rows = pg_dump(&fresh, &["--data-only", "--column-inserts"])?;
    let seed = formats::vector("postgres", version, "postgres-rows.sql", rows.as_bytes())?;

    let restored = PostgresTestEnv::empty("restored").await?;
    for bytes in [golden, seed] {
        client
            .batch_execute(&String::from_utf8(bytes)?.replace("@schema@", &restored.schema_name))
            .await?;
    }
    let catalog = client.query_one(
        &format!("SELECT shielded_content_sha256, supplement_content_sha256 FROM {schema}.settled_segment_catalog"), &[]
    ).await?;
    for (column, file) in ["postgres-shielded.zseg", "postgres-supplement.zseg"]
        .into_iter()
        .enumerate()
    {
        let key = SegmentBlobKey::from_sha256(catalog.get::<_, &[u8]>(column).try_into()?);
        let bytes = std::fs::read(fresh.segment_dir.path().join(key.relative_path()))?;
        let golden = formats::vector("postgres", version, file, &bytes)?;
        restored.blob_store.put(key, golden.into()).await?;
    }
    apply_migrations(restored.write_pool_config()).await?;
    assert_eq!(
        migration_status(restored.write_pool_config()).await?,
        Some(version)
    );
    let (_, snapshot, _) =
        PostgresCanonicalReader::open(restored.reader_config(Network::ZcashRegtest, false)).await?;
    assert_eq!(snapshot.chain_epoch(), epoch);
    for height in [BlockHeight::new(1), BlockHeight::new(2)] {
        let block = snapshot
            .compact_block_at(height)
            .await?
            .ok_or_else(|| eyre!("postgres: missing compact block"))?;
        assert_eq!(block.block_hash(), synthetic_hash(height.value(), 1));
    }
    drop(snapshot);
    driver.abort();
    restored.cleanup().await?;
    fresh.cleanup().await
}
