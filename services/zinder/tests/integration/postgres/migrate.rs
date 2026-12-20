//! `zinder migrate status` and `zinder migrate plan` against a disposable
//! PostgreSQL database, through the real binary and a least-privilege reader
//! role.
//!
//! The configured write URL names an unreachable owner, so a passing test
//! also proves inspection never connects with writer or owner credentials.
//! `zinder migrate apply` runs through the same binary as the schema owner.
//! The fixtures write the owner's header table and ledger with their own
//! SQL, and every inspection leaves the schema's catalog, grants, and rows
//! unchanged.

use std::{
    fmt::Write as _,
    process::{Command, Output},
    sync::atomic::{AtomicU32, Ordering},
};

use eyre::{Result, ensure, eyre};
use serde_json::{Value as JsonDocument, json};
use tokio_postgres::NoTls;

use super::{PgE2eHarness, WalletFixture, seed_canonical_store};

const REGTEST: &str = "zcash-regtest";
const READER_SECRET: &str = "reader-secret-do-not-print-7f3a";
const WRITER_SECRET: &str = "owner-secret-do-not-print-c41e";
const UNREACHABLE_OWNER_URL: &str =
    "postgresql://owner:owner-secret-do-not-print-c41e@127.0.0.1:1/unreachable";
const STEP_CHECKSUM_HEX: &str = "5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a";

/// The owner's header table and ledger, without constraints so fixtures can
/// record values a correct owner never writes.
const OWNER_TABLES: &str = "CREATE SCHEMA {schema};
    CREATE TABLE {schema}.store_header_v1 (
        id SMALLINT, identity TEXT, network TEXT, schema_version INT4, compat_floor INT4
    );
    CREATE TABLE {schema}.schema_migrations_v1 (
        from_schema INT4, to_schema INT4, compat_floor INT4, step_checksum BYTEA,
        step_compatibility TEXT, completed_units INT8, total_units INT8,
        started_at TIMESTAMPTZ DEFAULT now(), finished_at TIMESTAMPTZ
    );";

static NEXT_ROLE: AtomicU32 = AtomicU32::new(0);

/// A schema, a reader role, and the owner connection that provisions both.
struct Inspection {
    harness: PgE2eHarness,
    reader_role: String,
    reader_url: String,
}

impl Inspection {
    async fn setup() -> Result<Self> {
        let harness = PgE2eHarness::setup().await?;
        let reader_role = format!(
            "zinder_migrate_reader_{}_{}",
            std::process::id(),
            NEXT_ROLE.fetch_add(1, Ordering::Relaxed)
        );
        let mut reader_url = reqwest::Url::parse(&harness.database_url)?;
        reader_url
            .set_username(&reader_role)
            .map_err(|()| eyre!("cannot set the reader user"))?;
        reader_url
            .set_password(Some(READER_SECRET))
            .map_err(|()| eyre!("cannot set the reader password"))?;
        let inspection = Self {
            harness,
            reader_url: reader_url.into(),
            reader_role,
        };
        inspection
            .owner_sql(&format!(
                "DROP ROLE IF EXISTS {role}; \
                 CREATE ROLE {role} LOGIN PASSWORD '{READER_SECRET}' \
                 NOSUPERUSER NOCREATEDB NOCREATEROLE",
                role = inspection.reader_role
            ))
            .await?;
        Ok(inspection)
    }

    fn schema(&self) -> &str {
        &self.harness.canonical_schema
    }

    async fn owner_sql(&self, template: &str) -> Result<()> {
        let (client, connection) =
            tokio_postgres::connect(&self.harness.database_url, NoTls).await?;
        let driver = tokio::spawn(connection);
        let executed = client
            .batch_execute(&template.replace("{schema}", self.schema()))
            .await;
        drop(client);
        driver.abort();
        Ok(executed?)
    }

    async fn grant_reader(&self) -> Result<()> {
        self.owner_sql(&format!(
            "GRANT USAGE ON SCHEMA {{schema}} TO {role}; \
             GRANT SELECT ON ALL TABLES IN SCHEMA {{schema}} TO {role};",
            role = self.reader_role
        ))
        .await
    }

    async fn provision_header(&self, network: &str, schema: i32, floor: i32) -> Result<()> {
        self.owner_sql(OWNER_TABLES).await?;
        self.owner_sql(&format!(
            "INSERT INTO {{schema}}.store_header_v1 VALUES (1, 'canonical', '{network}', {schema}, {floor})"
        ))
        .await?;
        self.grant_reader().await
    }

    /// Creates the canonical schema as its owner does, and lets the reader
    /// inspect it.
    async fn provision_canonical(&self) -> Result<()> {
        let _ = zinder_postgres::upgrade_canonical_schema(
            &self.harness.canonical_pool(),
            zinder_core::Network::ZcashRegtest,
        )
        .await?;
        self.grant_reader().await
    }

    /// Creates the wallet schema as its projector does, and lets the reader
    /// inspect it.
    async fn provision_wallet(&self) -> Result<()> {
        let wallet = zinder_postgres::upgrade_wallet_schema(
            &self.harness.wallet_pool(),
            self.schema(),
            zinder_core::Network::ZcashRegtest,
        )
        .await?;
        let _ = wallet;
        self.owner_sql(&format!(
            "GRANT USAGE ON SCHEMA {wallet} TO {role}; \
             GRANT SELECT ON ALL TABLES IN SCHEMA {wallet} TO {role};",
            wallet = self.harness.wallet_schema,
            role = self.reader_role
        ))
        .await
    }

    async fn owner_number(&self, template: &str) -> Result<i64> {
        let (client, connection) =
            tokio_postgres::connect(&self.harness.database_url, NoTls).await?;
        let driver = tokio::spawn(connection);
        let sql = template
            .replace("{schema}", self.schema())
            .replace("{wallet}", &self.harness.wallet_schema);
        let read = client.query_one(&sql, &[]).await;
        drop(client);
        driver.abort();
        Ok(read?.get(0))
    }

    fn migrate(&self, args: &[&str], read_url: &str) -> Result<Output> {
        self.migrate_with(args, read_url, None)
    }

    /// Runs `zinder migrate apply` as the schema owner.
    fn apply(&self) -> Result<Output> {
        self.migrate_with(
            &["apply"],
            &self.reader_url,
            Some(&self.harness.database_url),
        )
    }

    fn migrate_with(
        &self,
        args: &[&str],
        read_url: &str,
        migrate_url: Option<&str>,
    ) -> Result<Output> {
        let mut command = self.command(read_url);
        command.env(
            "ZINDER_WALLET__POSTGRES__SCHEMA",
            &self.harness.wallet_schema,
        );
        if let Some(migrate_url) = migrate_url {
            command.env("ZINDER_STORAGE__POSTGRES__MIGRATE_URL", migrate_url);
        }
        Self::run(command.arg("migrate").args(args))
    }

    /// `zinder` with the canonical store's settings and no wallet setting,
    /// so `wallet.postgres.schema` keeps its default.
    fn command(&self, read_url: &str) -> Command {
        let mut command = Command::new(zinder_testkit::bin_exe!("zinder"));
        command
            .env_clear()
            .env("ZINDER_NETWORK__NAME", REGTEST)
            .env("ZINDER_STORAGE__ENGINE", "postgres")
            .env("ZINDER_STORAGE__POSTGRES__READ_URL", read_url)
            .env("ZINDER_STORAGE__POSTGRES__WRITE_URL", UNREACHABLE_OWNER_URL)
            .env("ZINDER_STORAGE__POSTGRES__SCHEMA", self.schema())
            .env("ZINDER_STORAGE__POSTGRES__SSL_MODE", "disable")
            .env("ZINDER_STORAGE__POSTGRES__CONNECT_TIMEOUT_MS", "2000");
        command
    }

    fn run(command: &mut Command) -> Result<Output> {
        let output = command.output()?;
        let printed = format!(
            "{}{}",
            String::from_utf8_lossy(&output.stdout),
            String::from_utf8_lossy(&output.stderr)
        );
        ensure!(
            !printed.contains(READER_SECRET) && !printed.contains(WRITER_SECRET),
            "zinder migrate printed a credential: {printed}"
        );
        Ok(output)
    }

    /// Runs `status --json`, `status`, and `plan` as the reader, proving
    /// none changed the schema.
    async fn inspect_unchanged(&self) -> Result<Inspected> {
        let before = self.fingerprint().await?;
        let json = succeeded(self.migrate(&["status", "--json"], &self.reader_url)?)?;
        let status = succeeded(self.migrate(&["status"], &self.reader_url)?)?;
        let plan = succeeded(self.migrate(&["plan"], &self.reader_url)?)?;
        ensure!(
            self.fingerprint().await? == before,
            "inspection changed the schema"
        );
        Ok(Inspected {
            json: serde_json::from_slice(&json)?,
            status: String::from_utf8(status)?,
            plan: String::from_utf8(plan)?,
        })
    }

    /// The schema's relations, columns, grants, and every row with its
    /// `xmin`, so any DDL, grant, or row write changes it.
    async fn fingerprint(&self) -> Result<String> {
        let (client, connection) =
            tokio_postgres::connect(&self.harness.database_url, NoTls).await?;
        let driver = tokio::spawn(connection);
        let schema = self.schema();
        let mut fingerprint: String = client
            .query_one(
                "SELECT coalesce((SELECT 'acl:' || coalesce(nspacl::text, '') \
                                  FROM pg_namespace WHERE nspname = $1), 'no schema') \
                     || '|' || coalesce((SELECT string_agg(c.relname || ':' || c.relkind::text \
                         || ':' || c.relfilenode::text || ':' || coalesce(c.relacl::text, ''), \
                         ';' ORDER BY c.relname) \
                       FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace \
                       WHERE n.nspname = $1), '')",
                &[&schema],
            )
            .await?
            .get(0);
        let tables: Vec<String> = client
            .query(
                "SELECT c.relname::text FROM pg_class c \
                 JOIN pg_namespace n ON n.oid = c.relnamespace \
                 WHERE n.nspname = $1 AND c.relkind = 'r' ORDER BY c.relname",
                &[&schema],
            )
            .await?
            .iter()
            .map(|row| row.get(0))
            .collect();
        for table in tables {
            let rows: String = client
                .query_one(
                    &format!(
                        "SELECT coalesce(string_agg(t.xmin::text || t::text, '|' \
                         ORDER BY t::text), '') FROM \"{schema}\".\"{table}\" t"
                    ),
                    &[],
                )
                .await?
                .get(0);
            write!(fingerprint, "\n{table}={rows}")?;
        }
        drop(client);
        driver.abort();
        Ok(fingerprint)
    }

    async fn cleanup(self) -> Result<()> {
        let role = self.reader_role.clone();
        let harness_owner = self.harness.database_url.clone();
        self.harness.cleanup().await?;
        let (client, connection) = tokio_postgres::connect(&harness_owner, NoTls).await?;
        let driver = tokio::spawn(connection);
        let dropped = client
            .batch_execute(&format!("DROP ROLE IF EXISTS {role}"))
            .await;
        drop(client);
        driver.abort();
        Ok(dropped?)
    }
}

/// The three renderings of one inspection.
struct Inspected {
    json: JsonDocument,
    status: String,
    plan: String,
}

impl Inspected {
    /// The canonical store's section of the rendered plan.
    fn canonical_plan(&self) -> &str {
        self.plan.split("\n\n").next().unwrap_or("")
    }

    /// Both text renderings carry `line` exactly.
    fn texts_contain_line(&self, line: &str) -> Result<()> {
        for text in [&self.status, &self.plan] {
            ensure!(
                text.lines().any(|candidate| candidate == line),
                "missing {line:?}:\n{text}"
            );
        }
        Ok(())
    }
}

fn succeeded(output: Output) -> Result<Vec<u8>> {
    ensure!(
        output.status.success(),
        "zinder migrate failed: {}",
        String::from_utf8_lossy(&output.stderr)
    );
    Ok(output.stdout)
}

fn field<'a>(document: &'a JsonDocument, pointer: &str) -> Result<&'a JsonDocument> {
    document
        .pointer(pointer)
        .ok_or_else(|| eyre!("status document has no {pointer}: {document}"))
}

#[tokio::test(flavor = "multi_thread")]
#[ignore = "requires ZINDER_TEST_POSTGRES_DATABASE_URL"]
async fn missing_schema_routes_initialization_to_the_schema_owner() -> Result<()> {
    let inspection = Inspection::setup().await?;
    let inspected = inspection.inspect_unchanged().await?;
    let (status, plan) = (&inspected.json, &inspected.plan);
    assert_eq!(field(status, "/engine")?, "postgres");
    assert_eq!(field(status, "/store")?, &json!({ "state": "empty" }));
    assert_eq!(field(status, "/outcome")?, "pending");
    assert_eq!(field(status, "/code")?, "STORE_UNINITIALIZED");
    assert_eq!(field(status, "/actor")?, "owner_command");
    assert_eq!(field(status, "/command")?, "zinder migrate apply");
    // A canonical schema has no derived generation to replace or serve.
    for key in [
        "rebuild_trigger",
        "staged_source",
        "staged_standing",
        "replacement_request",
        "proposed_replacement_request",
        "serving",
    ] {
        assert_eq!(field(status, &format!("/{key}"))?, &JsonDocument::Null);
    }
    ensure!(!plan.contains("Handoff:"), "{plan}");
    ensure!(
        plan.contains("Owner runs:  `zinder migrate apply`"),
        "{plan}"
    );
    ensure!(
        plan.contains("Next actor:  the PostgreSQL schema owner"),
        "{plan}"
    );
    ensure!(
        plan.contains(
            "Node:        not contacted by inspection; not applicable, this work runs no migration step"
        ),
        "{plan}"
    );
    let expected_schema = if cfg!(zinder_migration_rehearsal) {
        2
    } else {
        1
    };
    let initialized = String::from_utf8(succeeded(inspection.apply()?)?)?;
    assert_eq!(
        initialized,
        format!(
            "Initialized the canonical store at schema {expected_schema}.\n\
             Initialized the wallet schema at schema {expected_schema}.\n"
        )
    );
    let unchanged = String::from_utf8(succeeded(inspection.apply()?)?)?;
    assert_eq!(
        unchanged,
        "The canonical store needs no upgrade.\nThe wallet schema needs no upgrade.\n"
    );
    inspection.grant_reader().await?;
    inspection
        .owner_sql(&format!(
            "GRANT USAGE ON SCHEMA {wallet} TO {role}; \
             GRANT SELECT ON ALL TABLES IN SCHEMA {wallet} TO {role};",
            wallet = inspection.harness.wallet_schema,
            role = inspection.reader_role
        ))
        .await?;
    let open = inspection.inspect_unchanged().await?;
    assert_eq!(field(&open.json, "/outcome")?, "open");
    assert_eq!(field(&open.json, "/wallet/outcome")?, "open");
    inspection.cleanup().await
}

#[tokio::test(flavor = "multi_thread")]
#[ignore = "requires ZINDER_TEST_POSTGRES_DATABASE_URL"]
async fn store_without_a_header_is_refused_and_names_no_command() -> Result<()> {
    let inspection = Inspection::setup().await?;
    seed_canonical_store(&inspection.harness, &WalletFixture::build()?).await?;
    inspection
        .owner_sql("DROP TABLE {schema}.store_header_v1, {schema}.schema_migrations_v1")
        .await?;
    inspection.grant_reader().await?;
    let inspected = inspection.inspect_unchanged().await?;
    let (status, plan) = (&inspected.json, &inspected.plan);
    assert_eq!(
        field(status, "/store")?,
        &json!({ "state": "unrecognized" })
    );
    assert_eq!(field(status, "/outcome")?, "refused");
    assert_eq!(field(status, "/code")?, "REBUILD_REQUIRED");
    assert_eq!(field(status, "/remedy")?, "rebuild_on_fresh_path");
    assert_eq!(field(status, "/command")?, &JsonDocument::Null);
    assert_eq!(field(status, "/actor")?, &JsonDocument::Null);
    ensure!(
        plan.contains("Installed:   unrecognized: no 1.x store header"),
        "{plan}"
    );
    inspected.texts_contain_line(
        "Reason:      the location holds data without a 1.x store header, so it is not a store this release can open",
    )?;
    inspected.texts_contain_line(
        "Remedy:      to run this candidate binary, build the store again in an empty PostgreSQL schema: set `storage.postgres.schema` to a schema that is absent or empty; the existing store stays untouched",
    )?;
    ensure!(
        !inspected.canonical_plan().contains("zinder migrate"),
        "{plan}"
    );
    inspection.cleanup().await
}

#[tokio::test(flavor = "multi_thread")]
#[ignore = "requires ZINDER_TEST_POSTGRES_DATABASE_URL"]
async fn recorded_step_routes_to_the_owner_and_names_no_command() -> Result<()> {
    let inspection = Inspection::setup().await?;
    inspection.provision_header(REGTEST, 1, 1).await?;
    inspection
        .owner_sql(&format!(
            "INSERT INTO {{schema}}.schema_migrations_v1 \
             (from_schema, to_schema, compat_floor, step_checksum, step_compatibility) \
             VALUES (1, 2, 1, decode('{STEP_CHECKSUM_HEX}', 'hex'), 'blocking')"
        ))
        .await?;
    let inspected = inspection.inspect_unchanged().await?;
    let (status, plan) = (&inspected.json, &inspected.plan);
    assert_eq!(field(status, "/outcome")?, "blocked");
    assert_eq!(field(status, "/code")?, "MIGRATION_IN_PROGRESS");
    assert_eq!(field(status, "/actor")?, "owner_command");
    assert_eq!(field(status, "/work")?, "finish_recorded_step");
    inspected.texts_contain_line(
        "Reason:      this binary has no step from the recorded schema; unfinished blocking step from schema 1 to 2 (floor 1), progress unknown",
    )?;
    ensure!(
        plan.contains(
            "Node:        not contacted by inspection; unknown, only the release that recorded the step declares its inputs"
        ),
        "{plan}"
    );
    ensure!(
        plan.lines().any(|line| line
            == "Downtime:    for the recorded blocking step only: unknown (not measured); readers built for schema 1 or later wait while it runs; new opens built for schema 1 or later wait at least until it finishes; later steps, if any, are unknown to this binary"),
        "{plan}"
    );
    assert_eq!(field(status, "/command")?, &JsonDocument::Null);
    assert_eq!(field(status, "/remedy")?, "resolve_recorded_step");
    ensure!(
        !inspected.canonical_plan().contains("zinder migrate"),
        "{plan}"
    );

    // The same step recorded as online lets readers admitted at its source
    // keep serving.
    inspection
        .owner_sql("UPDATE {schema}.schema_migrations_v1 SET step_compatibility = 'online'")
        .await?;
    let inspected = inspection.inspect_unchanged().await?;
    let (status, plan) = (&inspected.json, &inspected.plan);
    assert_eq!(field(status, "/journal/compatibility")?, "online");
    assert_eq!(field(status, "/work")?, "finish_recorded_step");
    inspected.texts_contain_line(
        "Reason:      this binary has no step from the recorded schema; unfinished online step from schema 1 to 2 (floor 1), progress unknown",
    )?;
    ensure!(
        plan.lines().any(|line| line
            == "Downtime:    for the recorded online step only: readers holding an admission at its source, schema 1, keep serving while it runs, and other readers built for schema 1 or later wait; new opens built for schema 1 or later wait at least until it finishes; later steps, if any, are unknown to this binary"),
        "{plan}"
    );

    // A missing or unknown class is never read as blocking.
    for class in ["NULL", "'Online'"] {
        inspection
            .owner_sql(&format!(
                "UPDATE {{schema}}.schema_migrations_v1 SET step_compatibility = {class}"
            ))
            .await?;
        let inspected = inspection.inspect_unchanged().await?;
        let status = &inspected.json;
        assert_eq!(field(status, "/journal/state")?, "unreadable", "{class}");
        assert_eq!(field(status, "/outcome")?, "refused", "{class}");
        assert_eq!(field(status, "/code")?, "MIGRATION_IN_PROGRESS", "{class}");
        assert_eq!(field(status, "/remedy")?, "recover_journal", "{class}");
        inspected.texts_contain_line("Reason:      the recorded journal cannot be read")?;
    }
    inspection.cleanup().await
}

#[tokio::test(flavor = "multi_thread")]
#[ignore = "requires ZINDER_TEST_POSTGRES_DATABASE_URL"]
async fn baseline_header_opens_and_other_networks_are_refused() -> Result<()> {
    let inspection = Inspection::setup().await?;
    inspection.provision_header(REGTEST, 1, 1).await?;
    let inspected = inspection.inspect_unchanged().await?;
    let status = &inspected.json;
    assert_eq!(field(status, "/outcome")?, "open");

    inspection
        .owner_sql("UPDATE {schema}.store_header_v1 SET network = 'zcash-testnet'")
        .await?;
    let inspected = inspection.inspect_unchanged().await?;
    let status = &inspected.json;
    assert_eq!(field(status, "/code")?, "CHAIN_EPOCH_NETWORK_MISMATCH");
    inspected.texts_contain_line("Reason:      the store belongs to zcash-testnet")?;
    assert_eq!(field(status, "/remedy")?, "check_store_path");

    inspection
        .owner_sql(&format!(
            "UPDATE {{schema}}.store_header_v1 SET network = '{REGTEST}', \
             schema_version = 3, compat_floor = 2"
        ))
        .await?;
    inspection
        .owner_sql(&format!(
            "INSERT INTO {{schema}}.schema_migrations_v1 \
             (from_schema, to_schema, compat_floor, step_checksum, step_compatibility, \
              finished_at) VALUES \
             (1, 2, 2, decode('{STEP_CHECKSUM_HEX}', 'hex'), 'blocking', now()), \
             (2, 3, 2, decode('{STEP_CHECKSUM_HEX}', 'hex'), 'blocking', now())"
        ))
        .await?;
    let inspected = inspection.inspect_unchanged().await?;
    let status = &inspected.json;
    assert_eq!(field(status, "/code")?, "STORE_NEWER_THAN_BINARY");
    inspected.texts_contain_line("Reason:      the store requires binary schema 2 or newer")?;
    assert_eq!(field(status, "/remedy")?, "use_compatible_binary");
    inspection.cleanup().await
}

#[tokio::test(flavor = "multi_thread")]
#[ignore = "requires ZINDER_TEST_POSTGRES_DATABASE_URL"]
async fn unrecognized_schema_is_refused() -> Result<()> {
    let inspection = Inspection::setup().await?;
    inspection
        .owner_sql("CREATE SCHEMA {schema}; CREATE TABLE {schema}.unrelated (id INT4)")
        .await?;
    inspection.grant_reader().await?;
    let inspected = inspection.inspect_unchanged().await?;
    let status = &inspected.json;
    assert_eq!(field(status, "/store/state")?, "unrecognized");
    inspected
        .texts_contain_line("Reason:      the location holds data without a 1.x store header, so it is not a store this release can open")?;
    assert_eq!(field(status, "/code")?, "REBUILD_REQUIRED");
    inspection.cleanup().await
}

#[tokio::test(flavor = "multi_thread")]
#[ignore = "requires ZINDER_TEST_POSTGRES_DATABASE_URL"]
async fn read_failures_exit_nonzero_without_printing_credentials() -> Result<()> {
    let inspection = Inspection::setup().await?;
    // A header table the reader may not read: a permanent failure.
    inspection.owner_sql(OWNER_TABLES).await?;
    inspection
        .owner_sql(&format!(
            "GRANT USAGE ON SCHEMA {{schema}} TO {role}",
            role = inspection.reader_role
        ))
        .await?;
    let denied = inspection.migrate(&["status", "--json"], &inspection.reader_url)?;
    ensure!(!denied.status.success(), "status succeeded without SELECT");
    ensure!(denied.stdout.is_empty(), "status printed a document");
    let stderr = String::from_utf8(denied.stderr)?;
    ensure!(
        stderr.starts_with("zinder migrate status: cannot read the canonical PostgreSQL schema:"),
        "{stderr}"
    );

    // An unreachable reader endpoint carrying a password.
    let unreachable = format!(
        "postgresql://{}:{READER_SECRET}@127.0.0.1:1/unreachable",
        inspection.reader_role
    );
    let refused = inspection.migrate(&["plan"], &unreachable)?;
    ensure!(
        !refused.status.success(),
        "plan reached an unreachable host"
    );
    ensure!(refused.stdout.is_empty(), "plan printed a report");
    inspection.cleanup().await
}

#[tokio::test(flavor = "multi_thread")]
#[ignore = "requires ZINDER_TEST_POSTGRES_DATABASE_URL"]
async fn blank_or_placeholder_data_dir_is_rejected_before_connecting() -> Result<()> {
    let inspection = Inspection::setup().await?;
    inspection.provision_header(REGTEST, 1, 1).await?;
    let before = inspection.fingerprint().await?;
    for (data_dir, message) in [
        (" ", "storage.data_dir must not be empty"),
        ("[REDACTED]", "storage.data_dir must not be `[REDACTED]`"),
    ] {
        for rendering in [&["status", "--json"][..], &["status"], &["plan"]] {
            let mut args = rendering.to_vec();
            args.extend(["--data-dir", data_dir]);
            let output = inspection.migrate(&args, &inspection.reader_url)?;
            ensure!(!output.status.success(), "{args:?} succeeded");
            ensure!(output.stdout.is_empty(), "{args:?} printed a report");
            let stderr = String::from_utf8(output.stderr)?;
            ensure!(stderr.contains(message), "{stderr}");
        }
    }
    ensure!(
        inspection.fingerprint().await? == before,
        "a rejected inspection changed the schema"
    );
    // The same reader inspects the schema once the flag is valid.
    let inspected = inspection.inspect_unchanged().await?;
    assert_eq!(field(&inspected.json, "/outcome")?, "open");
    inspection.cleanup().await
}

#[tokio::test(flavor = "multi_thread")]
#[ignore = "requires ZINDER_TEST_POSTGRES_DATABASE_URL"]
async fn recorded_step_that_skips_a_schema_is_refused_with_journal_recovery() -> Result<()> {
    let inspection = Inspection::setup().await?;
    inspection.provision_header(REGTEST, 1, 1).await?;
    inspection
        .owner_sql(&format!(
            "INSERT INTO {{schema}}.schema_migrations_v1 \
             (from_schema, to_schema, compat_floor, step_checksum, step_compatibility) \
             VALUES (1, 3, 1, decode('{STEP_CHECKSUM_HEX}', 'hex'), 'blocking')"
        ))
        .await?;
    let inspected = inspection.inspect_unchanged().await?;
    let status = &inspected.json;
    assert_eq!(field(status, "/outcome")?, "refused");
    assert_eq!(field(status, "/code")?, "MIGRATION_IN_PROGRESS");
    assert_eq!(field(status, "/refusal/cause")?, "not_adjacent");
    assert_eq!(field(status, "/remedy")?, "recover_journal");
    assert_eq!(field(status, "/actor")?, &JsonDocument::Null);
    assert_eq!(field(status, "/command")?, &JsonDocument::Null);
    inspected.texts_contain_line(
        "Reason:      the recorded step skips a schema, so no release can finish it; unfinished blocking step from schema 1 to 3 (floor 1), progress unknown",
    )?;
    ensure!(
        !inspected.canonical_plan().contains("zinder migrate"),
        "{}",
        inspected.plan
    );
    inspection.cleanup().await
}

#[tokio::test(flavor = "multi_thread")]
#[ignore = "requires ZINDER_TEST_POSTGRES_DATABASE_URL"]
async fn defective_header_naming_another_lineage_or_network_is_refused_as_foreign() -> Result<()> {
    let inspection = Inspection::setup().await?;
    inspection.provision_header(REGTEST, 1, 1).await?;
    // An unfinished step: the foreign refusal comes before the journal.
    inspection
        .owner_sql(&format!(
            "INSERT INTO {{schema}}.schema_migrations_v1 \
             (from_schema, to_schema, compat_floor, step_checksum, step_compatibility) \
             VALUES (1, 2, 1, decode('{STEP_CHECKSUM_HEX}', 'hex'), 'blocking')"
        ))
        .await?;
    let cases = [
        (
            "UPDATE {schema}.store_header_v1 SET identity = 'wallet', schema_version = 0",
            "STORE_IDENTITY_MISMATCH",
            json!({ "found": "wallet" }),
            "Reason:      the store is a wallet store",
        ),
        (
            "UPDATE {schema}.store_header_v1 SET identity = 'canonical', schema_version = 1, \
             network = 'zcash-testnet', compat_floor = 2",
            "CHAIN_EPOCH_NETWORK_MISMATCH",
            json!({ "found": "zcash-testnet" }),
            "Reason:      the store belongs to zcash-testnet",
        ),
    ];
    for (update, code, refusal, reason) in cases {
        inspection.owner_sql(update).await?;
        let inspected = inspection.inspect_unchanged().await?;
        let status = &inspected.json;
        assert_eq!(field(status, "/store/state")?, "invalid_header", "{code}");
        assert_eq!(field(status, "/outcome")?, "refused", "{code}");
        assert_eq!(field(status, "/code")?, code);
        assert_eq!(field(status, "/refusal")?, &refusal, "{code}");
        assert_eq!(field(status, "/remedy")?, "check_store_path", "{code}");
        inspected.texts_contain_line(reason)?;
    }
    inspection.cleanup().await
}

#[tokio::test(flavor = "multi_thread")]
#[ignore = "requires ZINDER_TEST_POSTGRES_DATABASE_URL"]
async fn defective_own_header_reports_the_ledger_beside_it_as_unreadable() -> Result<()> {
    let inspection = Inspection::setup().await?;
    inspection.provision_header(REGTEST, 0, 1).await?;
    let inspected = inspection.inspect_unchanged().await?;
    let status = &inspected.json;
    assert_eq!(
        field(status, "/store")?,
        &json!({
            "state": "invalid_header",
            "defect": { "kind": "invalid_schema", "schema": 0 },
            "identity": "canonical",
            "network": REGTEST,
        })
    );
    assert_eq!(field(status, "/journal/state")?, "unreadable");
    assert_eq!(field(status, "/code")?, "REBUILD_REQUIRED");
    assert_eq!(field(status, "/remedy")?, "rebuild_on_fresh_path");
    inspected.texts_contain_line("Reason:      the header cannot be read (invalid_schema)")?;
    inspection.cleanup().await
}

#[tokio::test(flavor = "multi_thread")]
#[ignore = "requires ZINDER_TEST_POSTGRES_DATABASE_URL"]
async fn one_x_schema_without_its_header_row_is_missing_its_header() -> Result<()> {
    let inspection = Inspection::setup().await?;
    inspection.owner_sql(OWNER_TABLES).await?;
    inspection
        .owner_sql(&format!(
            "INSERT INTO {{schema}}.schema_migrations_v1 \
             (from_schema, to_schema, compat_floor, step_checksum, step_compatibility) \
             VALUES (1, 2, 1, decode('{STEP_CHECKSUM_HEX}', 'hex'), 'blocking')"
        ))
        .await?;
    inspection.grant_reader().await?;
    let inspected = inspection.inspect_unchanged().await?;
    let status = &inspected.json;
    assert_eq!(
        field(status, "/store")?,
        &json!({ "state": "invalid_header", "defect": { "kind": "missing_header" } })
    );
    assert_eq!(field(status, "/journal/state")?, "unreadable");
    assert_eq!(field(status, "/code")?, "REBUILD_REQUIRED");
    assert_eq!(field(status, "/remedy")?, "rebuild_on_fresh_path");
    inspected.texts_contain_line("Reason:      the header cannot be read (missing_header)")?;
    inspection.cleanup().await
}

/// Runs every rendering as the reader and requires a read failure that
/// printed nothing on stdout and left the schema unchanged.
async fn fails_closed(inspection: &Inspection) -> Result<()> {
    let before = inspection.fingerprint().await?;
    for (label, rendering) in [
        ("status", &["status", "--json"][..]),
        ("status", &["status"]),
        ("plan", &["plan"]),
    ] {
        let output = inspection.migrate(rendering, &inspection.reader_url)?;
        ensure!(!output.status.success(), "{rendering:?} succeeded");
        ensure!(output.stdout.is_empty(), "{rendering:?} printed a report");
        let stderr = String::from_utf8(output.stderr)?;
        ensure!(
            stderr.starts_with(&format!(
                "zinder migrate {label}: cannot read the canonical PostgreSQL schema:"
            )),
            "{stderr}"
        );
    }
    ensure!(
        inspection.fingerprint().await? == before,
        "a failed inspection changed the schema"
    );
    Ok(())
}

#[tokio::test(flavor = "multi_thread")]
#[ignore = "requires ZINDER_TEST_POSTGRES_DATABASE_URL"]
async fn existing_schema_without_usage_fails_closed() -> Result<()> {
    let inspection = Inspection::setup().await?;
    // An existing empty schema is not a fresh destination for a reader
    // that cannot see into it.
    inspection.owner_sql("CREATE SCHEMA {schema}").await?;
    fails_closed(&inspection).await?;
    inspection.owner_sql("DROP SCHEMA {schema}").await?;
    // A header the reader may select but whose schema it may not use.
    inspection.owner_sql(OWNER_TABLES).await?;
    inspection
        .owner_sql(&format!(
            "INSERT INTO {{schema}}.store_header_v1 VALUES (1, 'canonical', '{REGTEST}', 1, 1); \
             GRANT SELECT ON ALL TABLES IN SCHEMA {{schema}} TO {role}",
            role = inspection.reader_role
        ))
        .await?;
    fails_closed(&inspection).await?;
    // The same reader inspects the schema once it has USAGE.
    inspection.grant_reader().await?;
    let inspected = inspection.inspect_unchanged().await?;
    assert_eq!(field(&inspected.json, "/outcome")?, "open");
    inspection.cleanup().await
}

#[tokio::test(flavor = "multi_thread")]
#[ignore = "requires ZINDER_TEST_POSTGRES_DATABASE_URL"]
async fn row_level_security_on_the_reader_fails_closed() -> Result<()> {
    let inspection = Inspection::setup().await?;
    inspection.provision_header(REGTEST, 1, 1).await?;
    inspection
        .owner_sql(&format!(
            "INSERT INTO {{schema}}.schema_migrations_v1 \
             (from_schema, to_schema, compat_floor, step_checksum, step_compatibility) \
             VALUES (1, 2, 1, decode('{STEP_CHECKSUM_HEX}', 'hex'), 'blocking'); \
             ALTER TABLE {{schema}}.schema_migrations_v1 ENABLE ROW LEVEL SECURITY; \
             CREATE POLICY finished_only ON {{schema}}.schema_migrations_v1 \
             FOR SELECT TO {role} USING (finished_at IS NOT NULL)",
            role = inspection.reader_role
        ))
        .await?;
    // The policy would hide the unfinished step and report the store open.
    fails_closed(&inspection).await?;
    inspection
        .owner_sql("ALTER TABLE {schema}.schema_migrations_v1 DISABLE ROW LEVEL SECURITY")
        .await?;
    let inspected = inspection.inspect_unchanged().await?;
    assert_eq!(field(&inspected.json, "/code")?, "MIGRATION_IN_PROGRESS");
    inspection.cleanup().await
}

/// The first line of each store's text block names the store it describes.
fn described_stores(rendered: &str) -> Vec<&str> {
    rendered
        .lines()
        .filter_map(|line| line.strip_prefix("This binary: candidate 1.x "))
        .filter_map(|line| line.split_whitespace().next())
        .collect()
}

#[tokio::test(flavor = "multi_thread")]
#[ignore = "requires ZINDER_TEST_POSTGRES_DATABASE_URL"]
async fn status_and_plan_report_the_wallet_schema_after_the_canonical_store() -> Result<()> {
    let inspection = Inspection::setup().await?;
    let binary_schema = i64::from(zinder_postgres::WALLET_SCHEMA_FORMAT_VERSION);
    inspection.provision_header(REGTEST, 1, 1).await?;

    // A wallet schema that does not exist yet needs no grant and no owner.
    let absent = inspection.inspect_unchanged().await?;
    assert_eq!(field(&absent.json, "/identity")?, "canonical");
    assert_eq!(field(&absent.json, "/wallet/identity")?, "wallet");
    assert_eq!(field(&absent.json, "/wallet/engine")?, "postgres");
    assert_eq!(
        field(&absent.json, "/wallet/store")?,
        &json!({ "state": "empty" })
    );

    inspection.provision_wallet().await?;
    let inspected = inspection.inspect_unchanged().await?;
    let status = &inspected.json;
    assert_eq!(field(status, "/identity")?, "canonical");
    assert_eq!(field(status, "/wallet/identity")?, "wallet");
    assert_eq!(field(status, "/wallet/network")?, REGTEST);
    assert_eq!(field(status, "/wallet/binary_schema")?, binary_schema);
    assert_eq!(field(status, "/wallet/store/schema")?, binary_schema);
    assert_eq!(field(status, "/wallet/outcome")?, "open");
    assert_eq!(
        field(status, "/wallet/journal")?,
        &json!({ "state": "absent" })
    );
    // The wallet's document has the canonical document's members.
    let members = |document: &JsonDocument| -> Result<Vec<String>> {
        let object = document
            .as_object()
            .ok_or_else(|| eyre!("not an object: {document}"))?;
        Ok(object
            .keys()
            .filter(|key| *key != "wallet")
            .cloned()
            .collect())
    };
    assert_eq!(members(status)?, members(field(status, "/wallet")?)?);
    for text in [&inspected.status, &inspected.plan] {
        assert_eq!(described_stores(text), ["canonical", "wallet"], "{text}");
    }
    inspection.cleanup().await
}

/// Only the `wallet` profile keeps a wallet on PostgreSQL.
///
/// For every other profile no command resolves, reads, or upgrades the
/// wallet schema, so a canonical schema may carry the name
/// `wallet.postgres.schema` resolves to.
#[tokio::test(flavor = "multi_thread")]
#[ignore = "requires ZINDER_TEST_POSTGRES_DATABASE_URL"]
async fn a_deployment_without_a_wallet_store_leaves_the_wallet_schema_alone() -> Result<()> {
    let inspection = Inspection::setup().await?;
    inspection.provision_canonical().await?;
    let text = |output: Output| -> Result<String> { Ok(String::from_utf8(succeeded(output)?)?) };
    let profiles: [(&[&str], Option<&str>); 3] = [
        (&[], Some("light-wallet")),
        (&["--preset", "light-wallet"], None),
        (&["--preset", "explorer"], None),
    ];
    for (preset, profile) in profiles {
        // The wallet schema resolves to the canonical schema's own name,
        // which a deployment with a wallet rejects.
        let migrate = |command: &[&str], migrate_url: Option<&str>| -> Result<Output> {
            let mut zinder = inspection.command(&inspection.reader_url);
            zinder.env("ZINDER_WALLET__POSTGRES__SCHEMA", inspection.schema());
            if let Some(profile) = profile {
                zinder.env("ZINDER_DEPLOYMENT__PRESET", profile);
            }
            if let Some(migrate_url) = migrate_url {
                zinder.env("ZINDER_STORAGE__POSTGRES__MIGRATE_URL", migrate_url);
            }
            Inspection::run(zinder.arg("migrate").args(command).args(preset))
        };
        let status: JsonDocument =
            serde_json::from_slice(&succeeded(migrate(&["status", "--json"], None)?)?)?;
        assert_eq!(field(&status, "/identity")?, "canonical");
        assert_eq!(field(&status, "/outcome")?, "open");
        assert!(status.get("wallet").is_none(), "{status}");
        for rendering in ["status", "plan"] {
            let rendered = text(migrate(&[rendering], None)?)?;
            assert_eq!(described_stores(&rendered), ["canonical"], "{rendered}");
        }
        assert_eq!(
            text(migrate(&["apply"], Some(&inspection.harness.database_url))?)?,
            "The canonical store needs no upgrade.\n"
        );
    }

    // The same settings under the `wallet` profile are a configuration error.
    let mut with_wallet = inspection.command(&inspection.reader_url);
    with_wallet.env("ZINDER_WALLET__POSTGRES__SCHEMA", inspection.schema());
    let refused = Inspection::run(with_wallet.args(["migrate", "status"]))?;
    ensure!(
        !refused.status.success(),
        "a wallet deployment was accepted"
    );
    ensure!(
        String::from_utf8_lossy(&refused.stderr).contains("must not reuse the canonical schema"),
        "unexpected refusal: {}",
        String::from_utf8_lossy(&refused.stderr)
    );
    inspection.cleanup().await
}

/// `apply` upgrades the canonical store and then the wallet schema. A
/// released binary declares no step, so both need none. The migration
/// rehearsal's binary declares one for each store.
#[tokio::test(flavor = "multi_thread")]
#[ignore = "requires ZINDER_TEST_POSTGRES_DATABASE_URL"]
async fn apply_upgrades_the_canonical_store_and_then_the_wallet_schema() -> Result<()> {
    let inspection = Inspection::setup().await?;
    seed_canonical_store(&inspection.harness, &WalletFixture::build()?).await?;
    inspection.grant_reader().await?;
    inspection.provision_wallet().await?;
    let applied = |output: Output| -> Result<String> { Ok(String::from_utf8(succeeded(output)?)?) };
    let unchanged = "The canonical store needs no upgrade.\nThe wallet schema needs no upgrade.\n";
    let schemas = "SELECT c.schema_version::int8 * 10 + w.schema_version \
                   FROM {schema}.store_header_v1 c, {wallet}.store_header_v1 w";

    if cfg!(zinder_migration_rehearsal) {
        // Both stores as the released binary builds them: without the
        // rehearsal's tables, at schema 1.
        inspection
            .owner_sql(&format!(
                "DROP TABLE {{schema}}.rehearsal_block_summary, {wallet}.rehearsal_settled_block;
                 UPDATE {{schema}}.store_header_v1 SET schema_version = 1, compat_floor = 1;
                 UPDATE {wallet}.store_header_v1 SET schema_version = 1, compat_floor = 1;",
                wallet = inspection.harness.wallet_schema
            ))
            .await?;
        let pending = inspection.inspect_unchanged().await?;
        for store in ["", "/wallet"] {
            assert_eq!(field(&pending.json, &format!("{store}/work"))?, "upgrade");
            assert_eq!(
                field(&pending.json, &format!("{store}/code"))?,
                "MIGRATION_REQUIRED"
            );
            assert_eq!(
                field(&pending.json, &format!("{store}/command"))?,
                "zinder migrate apply"
            );
        }
        assert_eq!(
            applied(inspection.apply()?)?,
            "Upgraded the canonical store to schema 2.\nUpgraded the wallet schema to schema 2.\n"
        );
        assert_eq!(inspection.owner_number(schemas).await?, 22);
        assert_eq!(
            inspection
                .owner_number(
                    "SELECT (SELECT count(*) FROM {schema}.schema_migrations_v1 \
                             WHERE finished_at IS NOT NULL) * 10 \
                          + (SELECT count(*) FROM {wallet}.schema_migrations_v1 \
                             WHERE finished_at IS NOT NULL)"
                )
                .await?,
            11
        );
    } else {
        assert_eq!(inspection.owner_number(schemas).await?, 11);
    }
    assert_eq!(applied(inspection.apply()?)?, unchanged);
    let open = inspection.inspect_unchanged().await?;
    assert_eq!(field(&open.json, "/outcome")?, "open");
    assert_eq!(field(&open.json, "/wallet/outcome")?, "open");
    inspection.cleanup().await
}
