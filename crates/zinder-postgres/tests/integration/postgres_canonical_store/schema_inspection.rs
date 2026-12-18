//! Read-only canonical schema admission inspection against a real database.
//!
//! The fixtures write the owner's header table and migration ledger with
//! their own SQL, independently of the adapter, and every test checks that
//! inspection left the schema, its privileges, and every row unchanged.

use zinder_postgres::{canonical_schema_support, inspect_canonical_store};
use zinder_store::schema_admission::{
    Actor, AdmissionContext, AdmissionDecision, AdmissionRole, AdmittedSchema, Disposition,
    HeaderDefect, JournalConflict, JournalState, MigrationJournal, MigrationStep, ReasonCode,
    RebuildState, RefusalReason, Remedy, SchemaAssessment, SchemaSupport, SchemaVersion,
    SchemaWork, StepCompatibility, StepProgress, StoreContents, StoreEngine, StoreIdentity,
    StoreObservation,
};

use std::fmt::Write as _;
use std::time::Duration;

use eyre::{Result, eyre};
use secrecy::{ExposeSecret as _, SecretString};
use tokio_postgres::NoTls;
use zinder_core::Network;
use zinder_postgres::{
    PostgresPoolConfig, PostgresProbePool, PostgresStoreError, probe_ready_store,
    render_wallet_schema_ddl,
};
use zinder_store::CanonicalReorgPolicy;
use zinder_store::schema_admission::HeaderDefect::{
    InvalidCompatFloor, InvalidSchema, MissingIdentity, UnknownIdentity, UnknownNetwork,
};
use zinder_store::schema_admission::StoreHeader;

use super::{PostgresTestEnv, build_test_writer, replace_postgres_credentials};

const NETWORK: Network = Network::ZcashRegtest;
const STEP_CHECKSUM_HEX: &str = "5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a";
const STEP_CHECKSUM: [u8; 32] = [0x5a; 32];

/// The owner's header table and ledger, without constraints so fixtures can
/// also record values a correct owner never writes.
const OWNER_TABLES: &str = "CREATE SCHEMA {schema};
    CREATE TABLE {schema}.store_header_v1 (
        id SMALLINT,
        identity TEXT,
        network TEXT,
        schema_version INT4,
        compat_floor INT4
    );
    CREATE TABLE {schema}.schema_migrations_v1 (
        from_schema INT4,
        to_schema INT4,
        compat_floor INT4,
        step_checksum BYTEA,
        step_compatibility TEXT DEFAULT 'blocking',
        completed_units INT8,
        total_units INT8,
        started_at TIMESTAMPTZ DEFAULT now(),
        finished_at TIMESTAMPTZ
    );";

fn schema_version(number: u16) -> Result<SchemaVersion> {
    SchemaVersion::new(number).ok_or_else(|| eyre!("schema {number} is zero"))
}

fn regtest_name() -> &'static str {
    zinder_core::wire::encode_zinder_native_chain_name(NETWORK)
}

/// A binary at schema 2 with one step from the baseline.
fn schema_two_support() -> Result<SchemaSupport> {
    let (one, two) = (schema_version(1)?, schema_version(2)?);
    let step =
        MigrationStep::new(one, two, one, STEP_CHECKSUM).ok_or_else(|| eyre!("invalid step"))?;
    SchemaSupport::new(
        StoreEngine::Postgres,
        StoreIdentity::Canonical,
        two,
        one,
        vec![step],
    )
    .ok_or_else(|| eyre!("invalid support"))
}

impl PostgresTestEnv {
    async fn provision_header(
        &self,
        identity: &str,
        network: &str,
        schema: i32,
        floor: i32,
    ) -> Result<()> {
        self.execute_sql(OWNER_TABLES).await?;
        self.execute_sql(&format!(
            "INSERT INTO {{schema}}.store_header_v1 VALUES (1, '{identity}', '{network}', {schema}, {floor})"
        ))
        .await
    }

    async fn record_step(&self, from: i32, to: i32, floor: i32, finished: bool) -> Result<()> {
        let finished_at = if finished { "now()" } else { "NULL" };
        self.execute_sql(&format!(
            "INSERT INTO {{schema}}.schema_migrations_v1 \
             (from_schema, to_schema, compat_floor, step_checksum, finished_at) \
             VALUES ({from}, {to}, {floor}, decode('{STEP_CHECKSUM_HEX}', 'hex'), {finished_at})"
        ))
        .await
    }

    /// Records one step from 1 to 2 whose compatibility class is the raw SQL
    /// value `class`.
    async fn record_classed(&self, floor: i32, class: &str, finished: bool) -> Result<()> {
        let finished_at = if finished { "now()" } else { "NULL" };
        self.execute_sql(&format!(
            "INSERT INTO {{schema}}.schema_migrations_v1 \
             (from_schema, to_schema, compat_floor, step_checksum, step_compatibility, \
              finished_at) \
             VALUES (1, 2, {floor}, decode('{STEP_CHECKSUM_HEX}', 'hex'), {class}, \
                     {finished_at})"
        ))
        .await
    }

    /// Records one ledger row from raw SQL values for
    /// `(from_schema, to_schema, compat_floor, step_checksum, completed_units,
    /// total_units, finished_at)`.
    async fn record_raw(&self, values: &str) -> Result<()> {
        self.execute_sql(&format!(
            "INSERT INTO {{schema}}.schema_migrations_v1 \
             (from_schema, to_schema, compat_floor, step_checksum, completed_units, \
              total_units, finished_at) VALUES ({values})"
        ))
        .await
    }

    async fn inspect(&self) -> Result<StoreObservation> {
        Ok(inspect_canonical_store(&self.read_pool_config()).await?)
    }

    /// Inspects and proves the inspection changed nothing.
    async fn inspect_unchanged(&self) -> Result<StoreObservation> {
        let before = self.fingerprint().await?;
        let observation = self.inspect().await?;
        assert_eq!(
            self.fingerprint().await?,
            before,
            "inspection changed the store"
        );
        Ok(observation)
    }

    /// Every catalog fact and row of the schema, with each row's `xmin`, so
    /// any DDL, grant, or row write, even one that rewrites equal values,
    /// changes it.
    pub(super) async fn fingerprint(&self) -> Result<String> {
        let (client, connection) =
            tokio_postgres::connect(self.write_url.expose_secret(), NoTls).await?;
        let driver = tokio::spawn(async move {
            let _ = connection.await;
        });
        let catalog: String = client
            .query_one(
                "SELECT coalesce((SELECT 'namespace:' || coalesce(nspacl::text, '') \
                                  FROM pg_namespace WHERE nspname = $1), 'no namespace') \
                     || '|' || coalesce((SELECT string_agg(c.relname || ':' || c.relkind::text \
                         || ':' || c.relfilenode::text || ':' || coalesce(c.relacl::text, '') \
                         || ':' || coalesce((SELECT string_agg(a.attname || ' ' \
                             || format_type(a.atttypid, a.atttypmod), ',' ORDER BY a.attnum) \
                           FROM pg_attribute a \
                           WHERE a.attrelid = c.oid AND a.attnum > 0 AND NOT a.attisdropped), ''), \
                         ';' ORDER BY c.relname) \
                       FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace \
                       WHERE n.nspname = $1), '')",
                &[&self.schema_name],
            )
            .await?
            .get(0);
        let tables: Vec<String> = client
            .query(
                "SELECT c.relname::text FROM pg_class c \
                 JOIN pg_namespace n ON n.oid = c.relnamespace \
                 WHERE n.nspname = $1 AND c.relkind = 'r' ORDER BY c.relname",
                &[&self.schema_name],
            )
            .await?
            .iter()
            .map(|row| row.get(0))
            .collect();
        let mut fingerprint = catalog;
        for table in tables {
            let rows: String = client
                .query_one(
                    &format!(
                        "SELECT coalesce(string_agg(t.xmin::text || t::text, '|' \
                         ORDER BY t::text), '') FROM \"{}\".\"{table}\" t",
                        self.schema_name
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
}

/// A binary at schema 4 with steps 1 to 2 (floor 1), 2 to 3 (floor 2), and
/// 3 to 4 (floor 2).
fn schema_four_support() -> Result<SchemaSupport> {
    let version = schema_version;
    let steps = [(1, 2, 1), (2, 3, 2), (3, 4, 2)]
        .into_iter()
        .map(|(from, to, floor)| {
            MigrationStep::new(version(from)?, version(to)?, version(floor)?, STEP_CHECKSUM)
                .ok_or_else(|| eyre!("invalid step"))
        })
        .collect::<Result<Vec<_>>>()?;
    SchemaSupport::new(
        StoreEngine::Postgres,
        StoreIdentity::Canonical,
        version(4)?,
        version(2)?,
        steps,
    )
    .ok_or_else(|| eyre!("invalid support"))
}

/// A wallet header at schema 1 on this store's network.
fn wallet_header() -> Result<StoreHeader> {
    StoreHeader::new(
        StoreIdentity::Wallet,
        NETWORK,
        schema_version(1)?,
        schema_version(1)?,
    )
    .ok_or_else(|| eyre!("invalid header"))
}

/// The header of a store that keeps no ledger.
fn views_header() -> Result<StoreHeader> {
    StoreHeader::new(
        StoreIdentity::MaterializedViews,
        NETWORK,
        schema_version(1)?,
        schema_version(1)?,
    )
    .ok_or_else(|| eyre!("invalid header"))
}

fn canonical_header(schema: u16, floor: u16) -> Result<StoreHeader> {
    StoreHeader::new(
        StoreIdentity::Canonical,
        NETWORK,
        schema_version(schema)?,
        schema_version(floor)?,
    )
    .ok_or_else(|| eyre!("invalid header"))
}

/// Asserts the ledger beside a valid canonical header is unreadable, which
/// refuses every role with the journal recovery remedy.
fn assert_unreadable_ledger(
    observation: &StoreObservation,
    header: StoreHeader,
    case: &str,
) -> Result<()> {
    assert_eq!(
        *observation,
        StoreObservation::new(StoreContents::Header(header)).with_journal(JournalState::Unreadable),
        "{case}"
    );
    let refused = assess(schema_four_support()?, observation);
    assert_eq!(
        refused.code(),
        Some(ReasonCode::MigrationInProgress),
        "{case}"
    );
    assert_eq!(
        refusal_remedy(&refused),
        Some(Remedy::RecoverJournal),
        "{case}"
    );
    Ok(())
}

fn assess(support: SchemaSupport, observation: &StoreObservation) -> SchemaAssessment {
    AdmissionContext::new(support, NETWORK).assess(*observation)
}

fn refusal_remedy(assessment: &SchemaAssessment) -> Option<Remedy> {
    if let Disposition::Refuse(reason) = assessment.disposition(AdmissionRole::Reader) {
        Some(reason.remedy())
    } else {
        None
    }
}

#[tokio::test]
#[ignore = "requires ZINDER_TEST_POSTGRES_DATABASE_URL"]
async fn a_missing_or_empty_schema_is_a_fresh_destination_only_the_owner_provisions() -> Result<()>
{
    let env = PostgresTestEnv::setup("inspect_empty").await?;
    let missing = env.inspect_unchanged().await?;
    assert_eq!(missing, StoreObservation::new(StoreContents::Empty));
    assert_eq!(env.fingerprint().await?, "no namespace|");

    env.execute_sql("CREATE SCHEMA {schema}").await?;
    assert_eq!(
        env.inspect_unchanged().await?,
        StoreObservation::new(StoreContents::Empty)
    );

    let assessment = assess(canonical_schema_support(), &missing);
    assert_eq!(assessment.code(), Some(ReasonCode::StoreUninitialized));
    assert_eq!(
        assessment.disposition(AdmissionRole::Writer),
        Disposition::Wait(ReasonCode::StoreUninitialized)
    );
    assert!(matches!(
        assessment.disposition(AdmissionRole::SchemaOwner),
        Disposition::Perform(SchemaWork::Initialize(_))
    ));
    assert!(matches!(
        assessment.decision(),
        AdmissionDecision::Pending {
            actor: Actor::OwnerCommand,
            ..
        }
    ));
    let with_job = AdmissionContext::new(canonical_schema_support(), NETWORK)
        .with_owner_job()
        .assess(missing);
    assert!(matches!(
        with_job.decision(),
        AdmissionDecision::Pending {
            actor: Actor::OwnerJob,
            ..
        }
    ));
    env.cleanup().await
}

#[tokio::test]
#[ignore = "requires ZINDER_TEST_POSTGRES_DATABASE_URL"]
async fn a_store_this_release_writes_is_unrecognized_without_a_header() -> Result<()> {
    let env = PostgresTestEnv::setup("inspect_zero_x").await?;
    let writer = build_test_writer(
        env.writer_config("inspect-zero-x", 2, Duration::from_secs(60)),
        CanonicalReorgPolicy::new(10)?,
    )
    .await?;
    writer.release_lease().await?;
    env.execute_sql("DROP TABLE {schema}.store_header_v1, {schema}.schema_migrations_v1")
        .await?;

    let observation = env.inspect_unchanged().await?;
    assert_eq!(
        observation,
        StoreObservation::new(StoreContents::Unrecognized)
    );
    let assessment = assess(canonical_schema_support(), &observation);
    assert_eq!(assessment.code(), Some(ReasonCode::RebuildRequired));
    assert_eq!(
        refusal_remedy(&assessment),
        Some(Remedy::RebuildOnFreshPath)
    );
    assert_probe_is_refused(&env).await;

    // A relation under a 1.x metadata name without the frozen shape proves
    // no 1.x store.
    let v1_relations = [
        (
            "ledger table",
            "CREATE TABLE {schema}.schema_migrations_v1 (from_schema INT4)",
            "DROP TABLE {schema}.schema_migrations_v1",
        ),
        (
            "ledger view",
            "CREATE VIEW {schema}.schema_migrations_v1 AS SELECT 1 AS from_schema",
            "DROP VIEW {schema}.schema_migrations_v1",
        ),
        (
            "ledger index",
            "CREATE INDEX schema_migrations_v1 ON {schema}.store_metadata (network)",
            "DROP INDEX {schema}.schema_migrations_v1",
        ),
        (
            "header view",
            "CREATE VIEW {schema}.store_header_v1 AS \
             SELECT 'canonical'::text AS identity, 'zcash-regtest'::text AS network, \
                    1 AS schema_version, 1 AS compat_floor",
            "DROP VIEW {schema}.store_header_v1",
        ),
        (
            "header sequence",
            "CREATE SEQUENCE {schema}.store_header_v1",
            "DROP SEQUENCE {schema}.store_header_v1",
        ),
        (
            "header composite type",
            "CREATE TYPE {schema}.store_header_v1 AS (identity TEXT)",
            "DROP TYPE {schema}.store_header_v1",
        ),
    ];
    for (case, create, drop) in v1_relations {
        env.execute_sql(create).await?;
        let observation = env.inspect_unchanged().await?;
        assert_eq!(
            observation,
            StoreObservation::new(StoreContents::Unrecognized),
            "{case}"
        );
        assert_eq!(
            refusal_remedy(&assess(canonical_schema_support(), &observation)),
            Some(Remedy::RebuildOnFreshPath),
            "{case}"
        );
        env.execute_sql(drop).await?;
    }
    assert_missing_beside_runtime_tables(&env).await?;
    assert_pre_baseline_tables_unrecognized(&env).await?;
    assert_eq!(
        env.inspect_unchanged().await?,
        StoreObservation::new(StoreContents::Unrecognized)
    );
    env.cleanup().await
}

/// Requires pre-baseline v0.44.0 table names (`store_header`,
/// `schema_migrations`) to be classified as unrecognized without mutation.
async fn assert_pre_baseline_tables_unrecognized(env: &PostgresTestEnv) -> Result<()> {
    env.execute_sql(
        "CREATE TABLE {schema}.store_header (
             id SMALLINT, identity TEXT, network TEXT,
             schema_version INT4, compat_floor INT4
         );
         CREATE TABLE {schema}.schema_migrations (
             from_schema INT4, to_schema INT4, step_compatibility TEXT,
             finished_at TIMESTAMPTZ, compat_floor INT4,
             step_checksum BYTEA, completed_units INT8, total_units INT8
         );
         INSERT INTO {schema}.store_header VALUES (1, 'canonical', 'zcash-regtest', 1, 1);",
    )
    .await?;
    let legacy_observation = env.inspect_unchanged().await?;
    assert_eq!(
        legacy_observation,
        StoreObservation::new(StoreContents::Unrecognized)
    );
    let legacy_assessment = assess(canonical_schema_support(), &legacy_observation);
    assert_eq!(legacy_assessment.code(), Some(ReasonCode::RebuildRequired));
    assert_eq!(
        refusal_remedy(&legacy_assessment),
        Some(Remedy::RebuildOnFreshPath)
    );
    assert_probe_is_refused(env).await;
    env.execute_sql("DROP TABLE {schema}.store_header, {schema}.schema_migrations")
        .await
}

/// Requires the readiness probe to refuse the store by its header.
async fn assert_probe_is_refused(env: &PostgresTestEnv) {
    let probed = probe_ready_store(&env.read_pool_config(), NETWORK).await;
    assert!(
        matches!(
            probed,
            Err(PostgresStoreError::SchemaAdmissionRefused { .. })
        ),
        "{probed:?}"
    );
}

/// Requires a frozen ledger or an empty frozen header table beside the
/// runtime tables to be a 1.x store missing its header, and removes each.
async fn assert_missing_beside_runtime_tables(env: &PostgresTestEnv) -> Result<()> {
    let missing = [
        (
            "frozen ledger",
            LEDGER_ONLY.replace("CREATE SCHEMA {schema};", ""),
            "DROP TABLE {schema}.schema_migrations_v1",
            JournalState::Unreadable,
        ),
        (
            "empty frozen header",
            HEADER_ONLY.to_owned(),
            "DROP TABLE {schema}.store_header_v1",
            JournalState::Absent,
        ),
    ];
    for (case, create, drop, journal) in missing {
        env.execute_sql(&create).await?;
        assert_missing_header(&env.inspect_unchanged().await?, journal, case)?;
        env.execute_sql(drop).await?;
    }
    Ok(())
}

#[tokio::test]
#[ignore = "requires ZINDER_TEST_POSTGRES_DATABASE_URL"]
async fn unknown_and_incomplete_schemas_are_refused_without_mutation() -> Result<()> {
    let fixtures = [
        (
            "foreign",
            "CREATE SCHEMA {schema}; CREATE TABLE {schema}.accounts (id INT8)",
        ),
        (
            "sequence",
            "CREATE SCHEMA {schema}; CREATE SEQUENCE {schema}.counter",
        ),
        (
            "function",
            "CREATE SCHEMA {schema}; \
                      CREATE FUNCTION {schema}.one() RETURNS INT4 LANGUAGE sql AS 'SELECT 1'",
        ),
        (
            "type",
            "CREATE SCHEMA {schema}; CREATE TYPE {schema}.mood AS ENUM ('ok')",
        ),
        (
            "zero_x_shape",
            "CREATE SCHEMA {schema}; CREATE TABLE {schema}.store_metadata (id INT2)",
        ),
        (
            "ledger_without_header",
            "CREATE SCHEMA {schema}; CREATE TABLE {schema}.schema_migrations_v1 (from_schema INT4)",
        ),
        (
            "header_view",
            "CREATE SCHEMA {schema}; CREATE TABLE {schema}.schema_migrations_v1 (from_schema INT4); \
             CREATE VIEW {schema}.store_header_v1 AS SELECT 'canonical'::text AS identity, \
                    'zcash-regtest'::text AS network, 1 AS schema_version, 1 AS compat_floor",
        ),
        (
            "header_missing_column",
            "CREATE SCHEMA {schema}; CREATE TABLE {schema}.store_header_v1 \
                          (identity TEXT, network TEXT, schema_version INT4); \
                          INSERT INTO {schema}.store_header_v1 VALUES ('canonical', 'zcash-regtest', 1)",
        ),
        (
            "header_types",
            "CREATE SCHEMA {schema}; CREATE TABLE {schema}.store_header_v1 \
                          (identity TEXT, network TEXT, schema_version INT8, compat_floor INT8); \
                          CREATE TABLE {schema}.schema_migrations_v1 (from_schema INT4); \
                          INSERT INTO {schema}.store_header_v1 VALUES ('canonical', 'zcash-regtest', 1, 1)",
        ),
    ];
    for (slug, sql) in fixtures {
        let env = PostgresTestEnv::setup(&format!("inspect_unknown_{slug}")).await?;
        env.execute_sql(sql).await?;
        let observation = env.inspect_unchanged().await?;
        assert_eq!(
            observation,
            StoreObservation::new(StoreContents::Unrecognized),
            "{slug}"
        );
        let assessment = assess(canonical_schema_support(), &observation);
        assert_eq!(
            assessment.code(),
            Some(ReasonCode::RebuildRequired),
            "{slug}"
        );
        assert_eq!(
            refusal_remedy(&assessment),
            Some(Remedy::RebuildOnFreshPath)
        );
        env.cleanup().await?;
    }

    let env = PostgresTestEnv::setup("inspect_two_headers").await?;
    env.provision_header("canonical", regtest_name(), 1, 1)
        .await?;
    env.execute_sql(
        "INSERT INTO {schema}.store_header_v1 VALUES (2, 'canonical', 'zcash-regtest', 1, 1)",
    )
    .await?;
    assert_eq!(
        env.inspect_unchanged().await?,
        StoreObservation::new(StoreContents::Unrecognized)
    );
    env.cleanup().await
}

/// The contents of a 1.x store that lacks its required header.
const MISSING_HEADER: StoreContents = StoreContents::InvalidHeader {
    defect: HeaderDefect::MissingHeader,
};

/// The frozen header table with no rows, inside an existing schema.
const HEADER_ONLY: &str = "CREATE TABLE {schema}.store_header_v1 \
    (identity TEXT, network TEXT, schema_version INT4, compat_floor INT4)";

/// A ledger with the owner's frozen columns, which only a 1.x store writes.
const LEDGER_ONLY: &str = "CREATE SCHEMA {schema};
    CREATE TABLE {schema}.schema_migrations_v1 (
        from_schema INT4,
        to_schema INT4,
        compat_floor INT4,
        step_checksum BYTEA,
        step_compatibility TEXT DEFAULT 'blocking',
        completed_units INT8,
        total_units INT8,
        started_at TIMESTAMPTZ DEFAULT now(),
        finished_at TIMESTAMPTZ
    );";

/// The canonical regtest inspector's exact status for a missing header
/// beside a journal in `journal_state`.
fn missing_header_status(journal_state: &str) -> String {
    [
        r#"{"engine":"postgres","identity":"canonical","network":"zcash-regtest","#,
        r#""binary_schema":1,"store":{"state":"invalid_header","#,
        r#""defect":{"kind":"missing_header"}},"journal":{"state":""#,
        journal_state,
        r#""},"rebuild":{"state":"absent"},"rebuild_trigger":null,"staged":null,"#,
        r#""staged_source":null,"staged_standing":null,"replacement_request":null,"#,
        r#""proposed_replacement_request":null,"#,
        r#""outcome":"refused","code":"REBUILD_REQUIRED","serving":null,"actor":null,"#,
        r#""command":null,"work":null,"target":null,"#,
        r#""plan":null,"rebuild_requirements":null,"unmet":null,"#,
        r#""remedy":"rebuild_on_fresh_path","#,
        r#""refusal":{"cause":{"kind":"invalid_header","defect":{"kind":"missing_header"}}}}"#,
    ]
    .concat()
}

/// Requires `observation` to be a missing header beside `journal`, reported
/// with the exact status, and refused by every role but the inspector with
/// a rebuild on a fresh path.
fn assert_missing_header(
    observation: &StoreObservation,
    journal: JournalState,
    case: &str,
) -> Result<()> {
    assert_eq!(
        *observation,
        StoreObservation::new(MISSING_HEADER).with_journal(journal),
        "{case}"
    );
    let journal_state = match journal {
        JournalState::Absent => "absent",
        JournalState::Unreadable => "unreadable",
        JournalState::Recorded(_) => {
            return Err(eyre!("{case}: a missing header never reports {journal:?}"));
        }
    };
    let assessment = assess(canonical_schema_support(), observation);
    assert_eq!(
        serde_json::to_string(&assessment)?,
        missing_header_status(journal_state),
        "{case}"
    );
    assert_eq!(
        assessment.disposition(AdmissionRole::Inspector),
        Disposition::Report,
        "{case}"
    );
    for role in [
        AdmissionRole::Writer,
        AdmissionRole::Reader,
        AdmissionRole::SchemaOwner,
    ] {
        let Disposition::Refuse(reason) = assessment.disposition(role) else {
            return Err(eyre!("{case}: did not refuse {role:?}"));
        };
        assert_eq!(
            reason.code(),
            ReasonCode::RebuildRequired,
            "{case} {role:?}"
        );
        assert_eq!(
            reason.remedy(),
            Remedy::RebuildOnFreshPath,
            "{case} {role:?}"
        );
    }
    Ok(())
}

/// A store with 1.x metadata but no header row is missing its header.
///
/// It is never empty or unrecognized. The ledger behind a
/// missing header is never read, so a ledger no header could explain does
/// not change the observation.
#[tokio::test]
#[ignore = "requires ZINDER_TEST_POSTGRES_DATABASE_URL"]
async fn a_one_x_store_without_its_header_row_is_missing_its_header() -> Result<()> {
    let ledger_view = "CREATE VIEW {schema}.schema_migrations_v1 AS SELECT 1::INT4 AS from_schema";
    let cases: [(&str, Vec<&str>, JournalState); 4] = [
        (
            "empty header",
            vec!["CREATE SCHEMA {schema}", HEADER_ONLY],
            JournalState::Absent,
        ),
        (
            "empty header beside a ledger",
            vec![OWNER_TABLES, UNREAD_LEDGER],
            JournalState::Unreadable,
        ),
        (
            "empty header beside a ledger view",
            vec!["CREATE SCHEMA {schema}", HEADER_ONLY, ledger_view],
            JournalState::Unreadable,
        ),
        (
            "ledger only",
            vec![LEDGER_ONLY, UNREAD_LEDGER],
            JournalState::Unreadable,
        ),
    ];
    for (index, (case, fixture, journal)) in cases.into_iter().enumerate() {
        let env = PostgresTestEnv::setup(&format!("inspect_missing_header_{index}")).await?;
        let outcome = async {
            for sql in fixture {
                env.execute_sql(sql).await?;
            }
            assert_missing_header(&env.inspect_unchanged().await?, journal, case)
        }
        .await;
        env.cleanup().await?;
        outcome?;
    }
    Ok(())
}

/// A ledger relation without the frozen columns or shape proves nothing
/// about a missing header.
#[tokio::test]
#[ignore = "requires ZINDER_TEST_POSTGRES_DATABASE_URL"]
async fn a_ledger_name_without_the_frozen_ledger_is_unrecognized() -> Result<()> {
    let unproven = [
        (
            "ledger view",
            "CREATE SCHEMA {schema}; \
             CREATE VIEW {schema}.schema_migrations_v1 AS SELECT 1::INT4 AS from_schema"
                .to_owned(),
        ),
        (
            "ledger with a retyped column",
            LEDGER_ONLY.replace("finished_at TIMESTAMPTZ", "finished_at TEXT"),
        ),
        (
            "partitioned ledger",
            LEDGER_ONLY.replace(");", ") PARTITION BY RANGE (from_schema);"),
        ),
    ];
    for (index, (case, sql)) in unproven.into_iter().enumerate() {
        let env = PostgresTestEnv::setup(&format!("inspect_missing_unproven_{index}")).await?;
        let outcome = async {
            env.execute_sql(&sql).await?;
            let observation = env.inspect_unchanged().await?;
            assert_eq!(
                observation,
                StoreObservation::new(StoreContents::Unrecognized),
                "{case}"
            );
            Ok::<_, eyre::Report>(())
        }
        .await;
        env.cleanup().await?;
        outcome?;
    }
    Ok(())
}

/// A missing header is classified without the ledger grant.
///
/// A role with only `USAGE` and `SELECT` on the header table, or with only
/// `USAGE` where no header table exists, needs nothing more, because the
/// ledger behind a missing header is never read.
#[tokio::test]
#[ignore = "requires ZINDER_TEST_POSTGRES_DATABASE_URL"]
async fn a_missing_header_needs_no_ledger_grant() -> Result<()> {
    let env = PostgresTestEnv::setup("inspect_missing_grant").await?;
    let (role, config) = create_login_role(&env, "missing_grant").await?;
    let outcome = async {
        env.execute_sql(OWNER_TABLES).await?;
        env.execute_sql(UNREAD_LEDGER).await?;
        env.execute_sql(&format!(
            "GRANT USAGE ON SCHEMA {{schema}} TO {role};
             GRANT SELECT ON {{schema}}.store_header_v1 TO {role};"
        ))
        .await?;
        assert!(
            count_as(
                &config,
                "SELECT count(*) FROM {schema}.schema_migrations_v1"
            )
            .await
            .is_err()
        );
        let before = env.fingerprint().await?;
        let observation = inspect_through_both(&config).await?;
        assert_eq!(env.fingerprint().await?, before, "empty header");
        assert_eq!(env.inspect().await?, observation, "empty header: owner");
        assert_missing_header(&observation, JournalState::Unreadable, "empty header")?;

        // The header table's grant is still required to see it is empty.
        env.execute_sql(&format!(
            "REVOKE SELECT ON {{schema}}.store_header_v1 FROM {role}"
        ))
        .await?;
        assert_denied_through_both(&env, &config, "empty header without its grant").await?;

        env.execute_sql("DROP TABLE {schema}.store_header_v1")
            .await?;
        let before = env.fingerprint().await?;
        let observation = inspect_through_both(&config).await?;
        assert_eq!(env.fingerprint().await?, before, "ledger only");
        assert_eq!(env.inspect().await?, observation, "ledger only: owner");
        assert_missing_header(&observation, JournalState::Unreadable, "ledger only")
    }
    .await;
    env.execute_sql("DROP SCHEMA IF EXISTS {schema} CASCADE")
        .await?;
    drop_role(&env, &role).await?;
    outcome
}

/// One header row, each column `None` for SQL `NULL`, and the identity,
/// network, and defect inspection must keep from it.
struct DefectiveRow {
    identity: Option<&'static str>,
    network: Option<&'static str>,
    schema: Option<i32>,
    floor: Option<i32>,
    expected: (Option<StoreIdentity>, Option<Network>, HeaderDefect),
}

const CANONICAL: Option<StoreIdentity> = Some(StoreIdentity::Canonical);
const WALLET: Option<StoreIdentity> = Some(StoreIdentity::Wallet);
const REGTEST: Option<Network> = Some(NETWORK);
const MAINNET: Option<Network> = Some(Network::ZcashMainnet);

/// Defective rows that name this store's lineage and network wherever they
/// name one, so the defect itself refuses them. A null reads as an empty
/// name or schema 0, never as a known value.
const MATCHING_DEFECTIVE_ROWS: &[DefectiveRow] = &[
    DefectiveRow {
        identity: Some(""),
        network: Some("zcash-regtest"),
        schema: Some(1),
        floor: Some(1),
        expected: (None, REGTEST, MissingIdentity),
    },
    DefectiveRow {
        identity: Some("ledger"),
        network: Some("zcash-regtest"),
        schema: Some(1),
        floor: Some(1),
        expected: (None, REGTEST, UnknownIdentity),
    },
    DefectiveRow {
        identity: Some("canonical"),
        network: Some("zcash-moon"),
        schema: Some(1),
        floor: Some(1),
        expected: (CANONICAL, None, UnknownNetwork),
    },
    DefectiveRow {
        identity: Some("canonical"),
        network: Some(""),
        schema: Some(1),
        floor: Some(1),
        expected: (CANONICAL, None, UnknownNetwork),
    },
    DefectiveRow {
        identity: Some("canonical"),
        network: Some("zcash-regtest"),
        schema: Some(0),
        floor: Some(1),
        expected: (CANONICAL, REGTEST, InvalidSchema { schema: 0 }),
    },
    DefectiveRow {
        identity: Some("canonical"),
        network: Some("zcash-regtest"),
        schema: Some(-1),
        floor: Some(1),
        expected: (CANONICAL, REGTEST, InvalidSchema { schema: -1 }),
    },
    DefectiveRow {
        identity: Some("canonical"),
        network: Some("zcash-regtest"),
        schema: Some(70_000),
        floor: Some(1),
        expected: (CANONICAL, REGTEST, InvalidSchema { schema: 70_000 }),
    },
    DefectiveRow {
        identity: Some("canonical"),
        network: Some("zcash-regtest"),
        schema: Some(2_147_483_647),
        floor: Some(1),
        expected: (
            CANONICAL,
            REGTEST,
            InvalidSchema {
                schema: 2_147_483_647,
            },
        ),
    },
    DefectiveRow {
        identity: Some("canonical"),
        network: Some("zcash-regtest"),
        schema: Some(-2_147_483_648),
        floor: Some(1),
        expected: (
            CANONICAL,
            REGTEST,
            InvalidSchema {
                schema: -2_147_483_648,
            },
        ),
    },
    DefectiveRow {
        identity: Some("canonical"),
        network: Some("zcash-regtest"),
        schema: Some(1),
        floor: Some(2),
        expected: (CANONICAL, REGTEST, InvalidCompatFloor { compat_floor: 2 }),
    },
    DefectiveRow {
        identity: Some("canonical"),
        network: Some("zcash-regtest"),
        schema: Some(1),
        floor: Some(0),
        expected: (CANONICAL, REGTEST, InvalidCompatFloor { compat_floor: 0 }),
    },
    DefectiveRow {
        identity: Some("canonical"),
        network: Some("zcash-regtest"),
        schema: Some(1),
        floor: Some(-2_147_483_648),
        expected: (
            CANONICAL,
            REGTEST,
            InvalidCompatFloor {
                compat_floor: -2_147_483_648,
            },
        ),
    },
    DefectiveRow {
        identity: Some("canonical"),
        network: Some("zcash-regtest"),
        schema: Some(70_000),
        floor: Some(70_000),
        expected: (CANONICAL, REGTEST, InvalidSchema { schema: 70_000 }),
    },
    DefectiveRow {
        identity: None,
        network: None,
        schema: None,
        floor: None,
        expected: (None, None, MissingIdentity),
    },
    DefectiveRow {
        identity: None,
        network: Some("zcash-regtest"),
        schema: Some(1),
        floor: Some(1),
        expected: (None, REGTEST, MissingIdentity),
    },
    DefectiveRow {
        identity: Some("canonical"),
        network: None,
        schema: Some(1),
        floor: Some(1),
        expected: (CANONICAL, None, UnknownNetwork),
    },
    DefectiveRow {
        identity: Some("canonical"),
        network: Some("zcash-regtest"),
        schema: None,
        floor: Some(1),
        expected: (CANONICAL, REGTEST, InvalidSchema { schema: 0 }),
    },
    DefectiveRow {
        identity: Some("canonical"),
        network: Some("zcash-regtest"),
        schema: Some(1),
        floor: None,
        expected: (CANONICAL, REGTEST, InvalidCompatFloor { compat_floor: 0 }),
    },
];

/// Defective rows naming another lineage, refused for it before any other
/// fact.
const FOREIGN_LINEAGE_ROWS: &[DefectiveRow] = &[
    DefectiveRow {
        identity: Some("wallet"),
        network: Some("zcash-regtest"),
        schema: Some(0),
        floor: Some(1),
        expected: (WALLET, REGTEST, InvalidSchema { schema: 0 }),
    },
    DefectiveRow {
        identity: Some("wallet"),
        network: Some("zcash-regtest"),
        schema: Some(70_000),
        floor: Some(1),
        expected: (WALLET, REGTEST, InvalidSchema { schema: 70_000 }),
    },
    DefectiveRow {
        identity: Some("wallet"),
        network: Some("zcash-regtest"),
        schema: Some(2_147_483_647),
        floor: Some(1),
        expected: (
            WALLET,
            REGTEST,
            InvalidSchema {
                schema: 2_147_483_647,
            },
        ),
    },
    DefectiveRow {
        identity: Some("wallet"),
        network: Some("zcash-regtest"),
        schema: Some(1),
        floor: Some(2),
        expected: (WALLET, REGTEST, InvalidCompatFloor { compat_floor: 2 }),
    },
    DefectiveRow {
        identity: Some("wallet"),
        network: Some("zcash-regtest"),
        schema: Some(1),
        floor: Some(-2_147_483_648),
        expected: (
            WALLET,
            REGTEST,
            InvalidCompatFloor {
                compat_floor: -2_147_483_648,
            },
        ),
    },
    DefectiveRow {
        identity: Some("wallet"),
        network: Some("zcash-mainnet"),
        schema: Some(0),
        floor: Some(0),
        expected: (WALLET, MAINNET, InvalidSchema { schema: 0 }),
    },
    DefectiveRow {
        identity: Some("wallet"),
        network: Some("zcash-moon"),
        schema: Some(1),
        floor: Some(1),
        expected: (WALLET, None, UnknownNetwork),
    },
    DefectiveRow {
        identity: Some("wallet"),
        network: None,
        schema: None,
        floor: None,
        expected: (WALLET, None, UnknownNetwork),
    },
];

/// Defective rows naming this lineage, or none, and another network,
/// refused for the network before the defect.
const FOREIGN_NETWORK_ROWS: &[DefectiveRow] = &[
    DefectiveRow {
        identity: Some("canonical"),
        network: Some("zcash-mainnet"),
        schema: Some(0),
        floor: Some(1),
        expected: (CANONICAL, MAINNET, InvalidSchema { schema: 0 }),
    },
    DefectiveRow {
        identity: Some("canonical"),
        network: Some("zcash-mainnet"),
        schema: Some(-1),
        floor: Some(1),
        expected: (CANONICAL, MAINNET, InvalidSchema { schema: -1 }),
    },
    DefectiveRow {
        identity: Some("canonical"),
        network: Some("zcash-mainnet"),
        schema: Some(-2_147_483_648),
        floor: Some(1),
        expected: (
            CANONICAL,
            MAINNET,
            InvalidSchema {
                schema: -2_147_483_648,
            },
        ),
    },
    DefectiveRow {
        identity: Some("canonical"),
        network: Some("zcash-mainnet"),
        schema: Some(1),
        floor: Some(2),
        expected: (CANONICAL, MAINNET, InvalidCompatFloor { compat_floor: 2 }),
    },
    DefectiveRow {
        identity: Some("canonical"),
        network: Some("zcash-mainnet"),
        schema: Some(1),
        floor: Some(70_000),
        expected: (
            CANONICAL,
            MAINNET,
            InvalidCompatFloor {
                compat_floor: 70_000,
            },
        ),
    },
    DefectiveRow {
        identity: Some("canonical"),
        network: Some("zcash-mainnet"),
        schema: Some(1),
        floor: None,
        expected: (CANONICAL, MAINNET, InvalidCompatFloor { compat_floor: 0 }),
    },
    DefectiveRow {
        identity: Some(""),
        network: Some("zcash-mainnet"),
        schema: Some(1),
        floor: Some(1),
        expected: (None, MAINNET, MissingIdentity),
    },
    DefectiveRow {
        identity: None,
        network: Some("zcash-mainnet"),
        schema: None,
        floor: None,
        expected: (None, MAINNET, MissingIdentity),
    },
    DefectiveRow {
        identity: Some("ledger"),
        network: Some("zcash-mainnet"),
        schema: Some(1),
        floor: Some(1),
        expected: (None, MAINNET, UnknownIdentity),
    },
];

impl DefectiveRow {
    fn sql_values(&self) -> String {
        let text = |column: Option<&str>| {
            column.map_or_else(|| "NULL".to_owned(), |text| format!("'{text}'"))
        };
        let number = |column: Option<i32>| {
            column.map_or_else(|| "NULL".to_owned(), |number| number.to_string())
        };
        format!(
            "{}, {}, {}, {}",
            text(self.identity),
            text(self.network),
            number(self.schema),
            number(self.floor)
        )
    }

    /// Replaces the header with this row.
    async fn write(&self, env: &PostgresTestEnv) -> Result<()> {
        env.execute_sql(&format!(
            "DELETE FROM {{schema}}.store_header_v1; \
             INSERT INTO {{schema}}.store_header_v1 VALUES (1, {})",
            self.sql_values()
        ))
        .await
    }

    /// The observation inspection must return beside `journal`: a null
    /// column reads as an empty name or schema 0, and the defective header
    /// keeps exactly the expected identity, network, and defect.
    fn observation(&self, journal: JournalState) -> Result<StoreObservation> {
        let contents = StoreContents::from_postgres_header_row(
            self.identity.unwrap_or_default(),
            self.network.unwrap_or_default(),
            self.schema.unwrap_or_default(),
            self.floor.unwrap_or_default(),
        );
        let StoreContents::DefectiveHeader(defective) = contents else {
            return Err(eyre!("({}) is not defective", self.sql_values()));
        };
        assert_eq!(
            (
                defective.identity(),
                defective.network(),
                defective.defect()
            ),
            self.expected,
            "({})",
            self.sql_values()
        );
        Ok(StoreObservation::new(contents).with_journal(journal))
    }
}

/// Writes each row as the header of `env` and checks its observation.
///
/// The ledger beside it is never read, so it is reported as unreadable, and
/// the canonical regtest inspector refuses the store with `code` and
/// `remedy`.
async fn assert_defective_rows(
    env: &PostgresTestEnv,
    rows: &[DefectiveRow],
    code: ReasonCode,
    remedy: Remedy,
) -> Result<()> {
    for row in rows {
        let case = row.sql_values();
        row.write(env).await?;
        let observation = env.inspect_unchanged().await?;
        assert_eq!(
            observation,
            row.observation(JournalState::Unreadable)?,
            "({case})"
        );
        let assessment = assess(canonical_schema_support(), &observation);
        assert_eq!(assessment.code(), Some(code), "({case})");
        assert_eq!(
            assessment.disposition(AdmissionRole::Inspector),
            Disposition::Report,
            "({case})"
        );
        for role in [
            AdmissionRole::Writer,
            AdmissionRole::Reader,
            AdmissionRole::SchemaOwner,
        ] {
            let Disposition::Refuse(reason) = assessment.disposition(role) else {
                return Err(eyre!("({case}) did not refuse {role:?}"));
            };
            assert_eq!(reason.remedy(), remedy, "({case}) {role:?}");
        }
    }
    Ok(())
}

/// Ledger rows that no header can explain, so a test fails if the ledger is
/// read: a null step, an unfinished step, and a second unfinished step.
const UNREAD_LEDGER: &str = "INSERT INTO {schema}.schema_migrations_v1 (from_schema) VALUES (NULL);
    INSERT INTO {schema}.schema_migrations_v1 (from_schema, to_schema, compat_floor) VALUES (9, 10, 9);
    INSERT INTO {schema}.schema_migrations_v1 (from_schema, to_schema, compat_floor) VALUES (9, 11, 9);";

#[tokio::test]
#[ignore = "requires ZINDER_TEST_POSTGRES_DATABASE_URL"]
async fn a_malformed_header_reports_its_first_defect() -> Result<()> {
    let env = PostgresTestEnv::setup("inspect_defect").await?;
    env.execute_sql(OWNER_TABLES).await?;
    // A journal behind a defective header is never read.
    env.execute_sql(UNREAD_LEDGER).await?;
    let outcome = assert_defective_rows(
        &env,
        MATCHING_DEFECTIVE_ROWS,
        ReasonCode::RebuildRequired,
        Remedy::RebuildOnFreshPath,
    )
    .await;
    env.cleanup().await?;
    outcome
}

#[tokio::test]
#[ignore = "requires ZINDER_TEST_POSTGRES_DATABASE_URL"]
async fn a_defective_header_naming_another_lineage_or_network_is_refused_as_foreign() -> Result<()>
{
    let env = PostgresTestEnv::setup("inspect_defect_foreign").await?;
    env.execute_sql(OWNER_TABLES).await?;
    env.execute_sql(UNREAD_LEDGER).await?;
    let outcome = async {
        assert_defective_rows(
            &env,
            FOREIGN_LINEAGE_ROWS,
            ReasonCode::StoreIdentityMismatch,
            Remedy::CheckStorePath,
        )
        .await?;
        assert_defective_rows(
            &env,
            FOREIGN_NETWORK_ROWS,
            ReasonCode::ChainEpochNetworkMismatch,
            Remedy::CheckStorePath,
        )
        .await
    }
    .await;
    env.cleanup().await?;
    outcome
}

/// Header text the server refuses to send is a read error, never an
/// observation, even beside a readable foreign field.
///
/// Only a `SQL_ASCII` database stores text that is not UTF-8, so the test
/// returns early on any other server. PostgreSQL refuses to convert such
/// text for the client's UTF-8 connection with SQLSTATE `22021`, before the
/// client decodes anything: inspection fails with that error, which is not
/// retried, inspects nothing, and names neither column's value. Text the
/// client itself cannot decode is covered by a unit test that runs on any
/// UTF-8 database.
#[tokio::test]
#[ignore = "requires ZINDER_TEST_POSTGRES_DATABASE_URL on a SQL_ASCII database"]
async fn header_text_the_server_refuses_to_send_is_a_read_error_beside_a_readable_foreign_field()
-> Result<()> {
    let env = PostgresTestEnv::setup("inspect_undecodable").await?;
    if env.server_encoding().await? != "SQL_ASCII" {
        return env.cleanup().await;
    }
    env.execute_sql(OWNER_TABLES).await?;
    let outcome = async {
        let undecodable = r"E'undecodable\xffmarker'";
        let rows = [
            // A foreign network beside an undecodable identity.
            format!("{undecodable}, 'zcash-mainnet', 1, 1"),
            // A foreign identity beside an undecodable network.
            format!("'wallet', {undecodable}, 1, 1"),
        ];
        for row in rows {
            env.execute_sql(&format!(
                "DELETE FROM {{schema}}.store_header_v1; \
                 INSERT INTO {{schema}}.store_header_v1 VALUES (1, {row})"
            ))
            .await?;
            let before = env.header_rows().await?;
            let direct = inspect_canonical_store(&env.read_pool_config()).await;
            let probe = PostgresProbePool::new_async(env.read_pool_config()).await?;
            let pooled = probe.inspect_canonical_store().await;
            for (entry, inspected) in [("direct", direct), ("pooled", pooled)] {
                let error = match inspected {
                    Err(error)
                        if matches!(&error, PostgresStoreError::Sql { code: Some(code), .. }
                            if code == "22021") =>
                    {
                        error
                    }
                    other => return Err(eyre!("({row}) {entry}: {other:?}")),
                };
                assert!(!error.is_connection_failure(), "({row}) {entry}");
                for shown in [error.to_string(), format!("{error:?}")] {
                    assert!(
                        !shown.contains("marker"),
                        "({row}) {entry} leaked a header value: {shown}"
                    );
                }
            }
            assert_eq!(env.header_rows().await?, before, "({row})");
        }
        Ok(())
    }
    .await;
    env.cleanup().await?;
    outcome
}

impl PostgresTestEnv {
    /// Each header and ledger row with its `xmin`, hashed so a row holding
    /// text that is not UTF-8 can be read.
    async fn header_rows(&self) -> Result<String> {
        let (client, connection) =
            tokio_postgres::connect(self.write_url.expose_secret(), NoTls).await?;
        let driver = tokio::spawn(async move {
            let _ = connection.await;
        });
        let mut rows = String::new();
        for table in ["store_header_v1", "schema_migrations_v1"] {
            let hashed: String = client
                .query_one(
                    &format!(
                        "SELECT coalesce(string_agg(t.xmin::text || md5(t::text), '|' \
                         ORDER BY md5(t::text)), '') FROM \"{}\".\"{table}\" t",
                        self.schema_name
                    ),
                    &[],
                )
                .await?
                .get(0);
            write!(rows, "\n{table}={hashed}")?;
        }
        drop(client);
        driver.abort();
        Ok(rows)
    }

    async fn server_encoding(&self) -> Result<String> {
        let (client, connection) =
            tokio_postgres::connect(self.write_url.expose_secret(), NoTls).await?;
        let driver = tokio::spawn(async move {
            let _ = connection.await;
        });
        let encoding: String = client.query_one("SHOW server_encoding", &[]).await?.get(0);
        drop(client);
        driver.abort();
        Ok(encoding)
    }
}

/// The canonical regtest inspector's exact status for a canonical regtest
/// header row with schema 0 beside a journal in `journal_state`.
fn defective_header_status(journal_state: &str) -> String {
    let defect = r#"{"kind":"invalid_schema","schema":0}"#;
    [
        r#"{"engine":"postgres","identity":"canonical","network":"zcash-regtest","#,
        r#""binary_schema":1,"store":{"state":"invalid_header","defect":"#,
        defect,
        r#","identity":"canonical","network":"zcash-regtest"},"journal":{"state":""#,
        journal_state,
        r#""},"rebuild":{"state":"absent"},"rebuild_trigger":null,"staged":null,"#,
        r#""staged_source":null,"staged_standing":null,"replacement_request":null,"#,
        r#""proposed_replacement_request":null,"#,
        r#""outcome":"refused","code":"REBUILD_REQUIRED","serving":null,"actor":null,"#,
        r#""command":null,"work":null,"target":null,"#,
        r#""plan":null,"rebuild_requirements":null,"unmet":null,"#,
        r#""remedy":"rebuild_on_fresh_path","#,
        r#""refusal":{"cause":{"kind":"invalid_header","defect":"#,
        defect,
        r"}}}",
    ]
    .concat()
}

/// A defective header reports the ledger relation beside it, unread.
///
/// It names no lineage the decision can trust, so, as behind a missing
/// header, the ledger is never locked or read. A ledger relation of any
/// kind is reported as an unreadable journal, never hidden as absent, and
/// a schema without one reports no journal.
#[tokio::test]
#[ignore = "requires ZINDER_TEST_POSTGRES_DATABASE_URL"]
async fn a_defective_header_reports_the_ledger_beside_it_without_reading_it() -> Result<()> {
    let row = format!("'canonical', '{}', 0, 1", regtest_name());
    let header_row = format!("INSERT INTO {{schema}}.store_header_v1 VALUES ({row})");
    let owner_row = format!("INSERT INTO {{schema}}.store_header_v1 VALUES (1, {row})");
    let ledger_view = "CREATE VIEW {schema}.schema_migrations_v1 AS SELECT 1::INT4 AS from_schema";
    let cases: [(&str, Vec<&str>, JournalState, &str); 4] = [
        (
            "no ledger",
            vec!["CREATE SCHEMA {schema}", HEADER_ONLY, &header_row],
            JournalState::Absent,
            "absent",
        ),
        (
            "empty ledger",
            vec![OWNER_TABLES, &owner_row],
            JournalState::Unreadable,
            "unreadable",
        ),
        (
            "unexplained ledger",
            vec![OWNER_TABLES, UNREAD_LEDGER, &owner_row],
            JournalState::Unreadable,
            "unreadable",
        ),
        (
            "ledger view",
            vec![
                "CREATE SCHEMA {schema}",
                HEADER_ONLY,
                &header_row,
                ledger_view,
            ],
            JournalState::Unreadable,
            "unreadable",
        ),
    ];
    for (index, (case, fixture, journal, journal_state)) in cases.into_iter().enumerate() {
        let env = PostgresTestEnv::setup(&format!("inspect_defect_journal_{index}")).await?;
        let outcome = async {
            for sql in fixture {
                env.execute_sql(sql).await?;
            }
            let observation = env.inspect_unchanged().await?;
            assert_eq!(
                observation,
                StoreObservation::new(StoreContents::from_postgres_header_row(
                    "canonical",
                    regtest_name(),
                    0,
                    1,
                ))
                .with_journal(journal),
                "{case}"
            );
            let assessment = assess(canonical_schema_support(), &observation);
            assert_eq!(
                serde_json::to_string(&assessment)?,
                defective_header_status(journal_state),
                "{case}"
            );
            Ok::<_, eyre::Report>(())
        }
        .await;
        env.cleanup().await?;
        outcome?;
    }
    Ok(())
}

/// A defective header is classified without the ledger grant, beside a
/// ledger or without one, and a foreign one is still refused as foreign.
#[tokio::test]
#[ignore = "requires ZINDER_TEST_POSTGRES_DATABASE_URL"]
async fn a_defective_header_needs_no_ledger_grant() -> Result<()> {
    let env = PostgresTestEnv::setup("inspect_defect_grant").await?;
    let (role, config) = create_login_role(&env, "defect_grant").await?;
    let outcome = async {
        env.execute_sql(OWNER_TABLES).await?;
        env.execute_sql(UNREAD_LEDGER).await?;
        env.execute_sql(&format!(
            "GRANT USAGE ON SCHEMA {{schema}} TO {role};
             GRANT SELECT ON {{schema}}.store_header_v1 TO {role};"
        ))
        .await?;
        assert!(
            count_as(
                &config,
                "SELECT count(*) FROM {schema}.schema_migrations_v1"
            )
            .await
            .is_err()
        );
        for (rows, code) in [
            (MATCHING_DEFECTIVE_ROWS, ReasonCode::RebuildRequired),
            (FOREIGN_LINEAGE_ROWS, ReasonCode::StoreIdentityMismatch),
            (FOREIGN_NETWORK_ROWS, ReasonCode::ChainEpochNetworkMismatch),
        ] {
            for row in rows {
                let case = row.sql_values();
                row.write(&env).await?;
                let before = env.fingerprint().await?;
                let observation = inspect_through_both(&config).await?;
                assert_eq!(env.fingerprint().await?, before, "({case})");
                assert_eq!(env.inspect().await?, observation, "({case}): owner");
                assert_eq!(
                    observation,
                    row.observation(JournalState::Unreadable)?,
                    "({case})"
                );
                let assessment = assess(canonical_schema_support(), &observation);
                assert_eq!(assessment.code(), Some(code), "({case})");
            }
        }

        // Without a ledger relation, the same role reports no journal.
        env.execute_sql("DROP TABLE {schema}.schema_migrations_v1")
            .await?;
        let row = MATCHING_DEFECTIVE_ROWS
            .first()
            .ok_or_else(|| eyre!("no defective row"))?;
        row.write(&env).await?;
        let observation = inspect_through_both(&config).await?;
        assert_eq!(observation, row.observation(JournalState::Absent)?);
        Ok::<_, eyre::Report>(())
    }
    .await;
    env.execute_sql("DROP SCHEMA IF EXISTS {schema} CASCADE")
        .await?;
    drop_role(&env, &role).await?;
    outcome
}

#[tokio::test]
#[ignore = "requires ZINDER_TEST_POSTGRES_DATABASE_URL"]
async fn identity_and_network_are_checked_before_the_journal_and_the_floor() -> Result<()> {
    let env = PostgresTestEnv::setup("inspect_identity").await?;
    env.provision_header("wallet", regtest_name(), 9, 9).await?;
    env.record_step(9, 10, 9, false).await?;
    env.record_step(9, 11, 9, false).await?;
    let assessment = assess(canonical_schema_support(), &env.inspect_unchanged().await?);
    assert_eq!(assessment.code(), Some(ReasonCode::StoreIdentityMismatch));
    assert_eq!(refusal_remedy(&assessment), Some(Remedy::CheckStorePath));
    env.cleanup().await?;

    let env = PostgresTestEnv::setup("inspect_network").await?;
    env.provision_header("canonical", "zcash-mainnet", 9, 9)
        .await?;
    env.record_step(9, 10, 9, false).await?;
    env.record_step(9, 11, 9, false).await?;
    let assessment = assess(canonical_schema_support(), &env.inspect_unchanged().await?);
    assert_eq!(
        assessment.code(),
        Some(ReasonCode::ChainEpochNetworkMismatch)
    );
    assert_eq!(refusal_remedy(&assessment), Some(Remedy::CheckStorePath));
    env.cleanup().await
}

#[tokio::test]
#[ignore = "requires ZINDER_TEST_POSTGRES_DATABASE_URL"]
async fn a_header_without_the_canonical_ledger_keeps_identity_and_network_first() -> Result<()> {
    // A real wallet projection schema with its owner header has no ledger,
    // because derived stores rebuild. The canonical inspector sends the
    // operator to the store path, never to a rebuild.
    let env = PostgresTestEnv::setup("inspect_derived_no_ledger").await?;
    env.execute_sql(&render_wallet_schema_ddl(
        &env.schema_name,
        "zpg_canonical_elsewhere",
        Network::ZcashRegtest,
    )?)
    .await?;
    let observation = env.inspect_unchanged().await?;
    let wallet = wallet_header()?;
    assert_eq!(
        observation,
        StoreObservation::new(StoreContents::Header(wallet))
    );
    let assessment = assess(canonical_schema_support(), &observation);
    assert_eq!(assessment.code(), Some(ReasonCode::StoreIdentityMismatch));
    assert_eq!(refusal_remedy(&assessment), Some(Remedy::CheckStorePath));
    env.cleanup().await?;

    // A canonical header on another network without its ledger.
    let env = PostgresTestEnv::setup("inspect_network_no_ledger").await?;
    env.execute_sql("CREATE SCHEMA {schema}").await?;
    env.execute_sql(HEADER_ONLY).await?;
    env.execute_sql(
        "INSERT INTO {schema}.store_header_v1 VALUES ('canonical', 'zcash-mainnet', 1, 1)",
    )
    .await?;
    let assessment = assess(canonical_schema_support(), &env.inspect_unchanged().await?);
    assert_eq!(
        assessment.code(),
        Some(ReasonCode::ChainEpochNetworkMismatch)
    );
    assert_eq!(refusal_remedy(&assessment), Some(Remedy::CheckStorePath));
    env.cleanup().await?;

    // A matching canonical header whose ledger is missing, or is not a
    // table, cannot show that no step is unfinished.
    for (case, ledger) in [
        ("missing", ""),
        (
            "view",
            "CREATE VIEW {schema}.schema_migrations_v1 AS SELECT 1::INT4 AS from_schema",
        ),
    ] {
        let env = PostgresTestEnv::setup(&format!("inspect_ledger_{case}")).await?;
        env.execute_sql("CREATE SCHEMA {schema}").await?;
        env.execute_sql(HEADER_ONLY).await?;
        env.execute_sql(&format!(
            "INSERT INTO {{schema}}.store_header_v1 VALUES ('canonical', '{}', 1, 1)",
            regtest_name()
        ))
        .await?;
        if !ledger.is_empty() {
            env.execute_sql(ledger).await?;
        }
        assert_unreadable_ledger(
            &env.inspect_unchanged().await?,
            canonical_header(1, 1)?,
            case,
        )?;
        env.cleanup().await?;
    }
    Ok(())
}

#[tokio::test]
#[ignore = "requires ZINDER_TEST_POSTGRES_DATABASE_URL"]
async fn a_valid_multi_step_history_opens_and_its_next_step_resumes() -> Result<()> {
    let env = PostgresTestEnv::setup("inspect_history").await?;
    env.provision_header("canonical", regtest_name(), 3, 2)
        .await?;
    env.record_step(2, 3, 2, true).await?;
    env.record_raw(&format!(
        "1, 2, 1, decode('{STEP_CHECKSUM_HEX}', 'hex'), 40, 40, now()"
    ))
    .await?;
    let observation = env.inspect_unchanged().await?;
    assert_eq!(
        observation,
        StoreObservation::new(StoreContents::Header(canonical_header(3, 2)?))
    );
    let pending = assess(schema_four_support()?, &observation);
    assert!(matches!(
        pending.decision(),
        AdmissionDecision::Pending { work: SchemaWork::Upgrade(plan), .. }
            if plan.resumes().is_none()
    ));

    env.record_raw(&format!(
        "3, 4, 2, decode('{STEP_CHECKSUM_HEX}', 'hex'), 5, 9, NULL"
    ))
    .await?;
    let observation = env.inspect_unchanged().await?;
    let journal = recorded_step(3, 4, 2)?
        .with_progress(StepProgress::new(5, 9).ok_or_else(|| eyre!("invalid progress"))?);
    assert_eq!(
        observation,
        StoreObservation::new(StoreContents::Header(canonical_header(3, 2)?))
            .with_journal(JournalState::Recorded(journal))
            .with_rebuild(RebuildState::Absent)
    );
    let resumed = assess(schema_four_support()?, &observation);
    assert!(matches!(
        resumed.decision(),
        AdmissionDecision::Pending { work: SchemaWork::Upgrade(plan), .. }
            if plan.resumes().and_then(MigrationJournal::progress)
                .is_some_and(|progress| progress.completed_units() == 5)
    ));

    // A fresh store the owner provisioned at schema 3 has no history.
    let fresh = PostgresTestEnv::setup("inspect_fresh_three").await?;
    fresh
        .provision_header("canonical", regtest_name(), 3, 2)
        .await?;
    assert_eq!(
        fresh.inspect_unchanged().await?,
        StoreObservation::new(StoreContents::Header(canonical_header(3, 2)?))
    );
    fresh.cleanup().await?;
    env.cleanup().await
}

fn recorded_step(from: u16, to: u16, floor: u16) -> Result<MigrationJournal> {
    MigrationJournal::new(
        schema_version(from)?,
        schema_version(to)?,
        schema_version(floor)?,
        STEP_CHECKSUM,
    )
    .ok_or_else(|| eyre!("invalid step"))
}

#[tokio::test]
#[ignore = "requires ZINDER_TEST_POSTGRES_DATABASE_URL"]
async fn a_malformed_finished_or_unfinished_ledger_is_unreadable() -> Result<()> {
    let checksum = format!("decode('{STEP_CHECKSUM_HEX}', 'hex')");
    let short = "decode('5a5a', 'hex')";
    // One megabyte, never fetched: only its length is compared.
    let large = "decode(repeat('5a', 1048576), 'hex')";
    let cases: Vec<(&str, Vec<String>)> = vec![
        (
            "finished_null_checksum",
            vec!["1, 2, 1, NULL, NULL, NULL, now()".into()],
        ),
        (
            "finished_short_checksum",
            vec![format!("1, 2, 1, {short}, NULL, NULL, now()")],
        ),
        (
            "finished_large_checksum",
            vec![format!("1, 2, 1, {large}, NULL, NULL, now()")],
        ),
        (
            "finished_null_schema",
            vec![format!("NULL, 2, 1, {checksum}, NULL, NULL, now()")],
        ),
        (
            "finished_backward",
            vec![format!("2, 2, 1, {checksum}, NULL, NULL, now()")],
        ),
        (
            "finished_partial_progress",
            vec![format!("1, 2, 1, {checksum}, 3, 8, now()")],
        ),
        (
            "finished_one_sided_progress",
            vec![format!("1, 2, 1, {checksum}, 3, NULL, now()")],
        ),
        (
            "finished_duplicate",
            vec![
                format!("1, 2, 1, {checksum}, NULL, NULL, now()"),
                format!("1, 2, 1, {checksum}, NULL, NULL, now()"),
            ],
        ),
        (
            "finished_beyond_header",
            vec![format!("2, 3, 1, {checksum}, NULL, NULL, now()")],
        ),
        (
            "finished_other_floor",
            vec![format!("1, 2, 2, {checksum}, NULL, NULL, now()")],
        ),
        (
            "unfinished_short_checksum",
            vec![format!("2, 3, 1, {short}, NULL, NULL, NULL")],
        ),
        (
            "unfinished_large_checksum",
            vec![format!("2, 3, 1, {large}, NULL, NULL, NULL")],
        ),
        (
            "unfinished_overrun",
            vec![format!("2, 3, 1, {checksum}, 9, 8, NULL")],
        ),
        (
            "unfinished_negative",
            vec![format!("2, 3, 1, {checksum}, -1, 8, NULL")],
        ),
    ];
    for (case, rows) in cases {
        let env = PostgresTestEnv::setup(&format!("inspect_{case}")).await?;
        env.provision_header("canonical", regtest_name(), 2, 1)
            .await?;
        for row in rows {
            env.record_raw(&row).await?;
        }
        assert_unreadable_ledger(
            &env.inspect_unchanged().await?,
            canonical_header(2, 1)?,
            case,
        )?;
        env.cleanup().await?;
    }

    Ok(())
}

#[tokio::test]
#[ignore = "requires ZINDER_TEST_POSTGRES_DATABASE_URL"]
async fn progress_is_a_null_pair_or_a_positive_total_never_zero_of_zero() -> Result<()> {
    // A step with no work units leaves both columns null; a `0/0` pair is
    // unreadable, finished or not.
    let zero_of_zero = [
        ("finished", "1, 2, 1", "now()"),
        ("unfinished", "2, 3, 1", "NULL"),
    ];
    for (case, step, finished_at) in zero_of_zero {
        let env = PostgresTestEnv::setup(&format!("inspect_zero_of_zero_{case}")).await?;
        env.provision_header("canonical", regtest_name(), 2, 1)
            .await?;
        env.record_raw(&format!(
            "{step}, decode('{STEP_CHECKSUM_HEX}', 'hex'), 0, 0, {finished_at}"
        ))
        .await?;
        assert_unreadable_ledger(
            &env.inspect_unchanged().await?,
            canonical_header(2, 1)?,
            case,
        )?;
        env.cleanup().await?;
    }

    // Tracked progress starts at 0 of a positive total.
    let cases = [
        ("null", "NULL, NULL", None),
        ("start", "0, 1", Some((0, 1))),
    ];
    for (case, progress, expected) in cases {
        let env = PostgresTestEnv::setup(&format!("inspect_unfinished_{case}")).await?;
        env.provision_header("canonical", regtest_name(), 2, 1)
            .await?;
        env.record_raw(&format!(
            "2, 3, 1, decode('{STEP_CHECKSUM_HEX}', 'hex'), {progress}, NULL"
        ))
        .await?;
        let journal = match expected {
            Some((completed, total)) => recorded_step(2, 3, 1)?.with_progress(
                StepProgress::new(completed, total).ok_or_else(|| eyre!("invalid progress"))?,
            ),
            None => recorded_step(2, 3, 1)?,
        };
        assert_eq!(
            env.inspect_unchanged().await?,
            StoreObservation::new(StoreContents::Header(canonical_header(2, 1)?))
                .with_journal(JournalState::Recorded(journal))
                .with_rebuild(RebuildState::Absent),
            "{case}"
        );
        env.cleanup().await?;
    }
    Ok(())
}

type LedgerChain = &'static [(i32, i32, i32)];

#[tokio::test]
#[ignore = "requires ZINDER_TEST_POSTGRES_DATABASE_URL"]
async fn a_broken_finished_chain_is_unreadable_and_a_repeated_step_is_inconsistent() -> Result<()> {
    // Gapped, overlapping, version-skipping, and floor-lowering chains at
    // schema 4, and more rows than a consistent ledger for the header can
    // hold.
    let chains: [(&str, LedgerChain); 6] = [
        ("gapped", &[(1, 2, 1), (3, 4, 1)]),
        ("overlapping", &[(1, 3, 1), (2, 4, 1)]),
        ("skipping", &[(1, 2, 1), (2, 4, 1)]),
        ("skipping_alone", &[(2, 4, 1)]),
        ("floor_lowered", &[(1, 2, 2), (2, 3, 1), (3, 4, 1)]),
        (
            "too_many_rows",
            &[(1, 2, 1), (2, 3, 1), (3, 4, 1), (3, 4, 1), (3, 4, 1)],
        ),
    ];
    for (case, steps) in chains {
        let env = PostgresTestEnv::setup(&format!("inspect_chain_{case}")).await?;
        env.provision_header("canonical", regtest_name(), 4, 1)
            .await?;
        for (from, to, floor) in steps {
            env.record_step(*from, *to, *floor, true).await?;
        }
        assert_unreadable_ledger(
            &env.inspect_unchanged().await?,
            canonical_header(4, 1)?,
            case,
        )?;
        env.cleanup().await?;
    }

    // A well-formed unfinished step that repeats finished history is left to
    // the shared decision, which refuses it as inconsistent with the header.
    let env = PostgresTestEnv::setup("inspect_pending_repeats").await?;
    env.provision_header("canonical", regtest_name(), 2, 1)
        .await?;
    env.record_step(1, 2, 1, true).await?;
    env.record_step(1, 2, 1, false).await?;
    let observation = env.inspect_unchanged().await?;
    assert_eq!(
        observation,
        StoreObservation::new(StoreContents::Header(canonical_header(2, 1)?))
            .with_journal(JournalState::Recorded(recorded_step(1, 2, 1)?))
    );
    let refused = assess(schema_four_support()?, &observation);
    assert!(matches!(
        refused.decision(),
        AdmissionDecision::Refused(RefusalReason::MigrationInProgress {
            cause: JournalConflict::InconsistentWithHeader,
            ..
        })
    ));
    assert_eq!(refusal_remedy(&refused), Some(Remedy::RecoverJournal));
    env.cleanup().await
}

/// A binary at schema 2 whose one step from the baseline is declared
/// online, keeping the floor at 1.
fn online_schema_two_support() -> Result<SchemaSupport> {
    let (one, two) = (schema_version(1)?, schema_version(2)?);
    let step = MigrationStep::new(one, two, one, STEP_CHECKSUM)
        .ok_or_else(|| eyre!("invalid step"))?
        .with_compatibility(StepCompatibility::Online);
    SchemaSupport::new(
        StoreEngine::Postgres,
        StoreIdentity::Canonical,
        two,
        one,
        vec![step],
    )
    .ok_or_else(|| eyre!("invalid support"))
}

/// Requires `assessment` to refuse the recorded step as a mismatch with
/// this binary's own step from the same source.
fn assert_step_mismatch(assessment: &SchemaAssessment, case: &str) {
    assert!(
        matches!(
            assessment.decision(),
            AdmissionDecision::Refused(RefusalReason::MigrationInProgress {
                cause: JournalConflict::StepMismatch,
                ..
            })
        ),
        "{case}"
    );
}

/// The baseline reader's admission to a canonical store at schema 1, which
/// the ledger holds no step for yet.
async fn admitted_at_schema_one(env: &PostgresTestEnv) -> Result<AdmittedSchema> {
    env.provision_header("canonical", regtest_name(), 1, 1)
        .await?;
    let assessment = assess(canonical_schema_support(), &env.inspect().await?);
    if let Disposition::Open(admitted) = assessment.disposition(AdmissionRole::Reader) {
        Ok(admitted)
    } else {
        Err(eyre!("the baseline reader did not open schema 1"))
    }
}

/// The ledger records each step's compatibility class, so an older reader
/// already serving the step's source keeps serving through an online step
/// while new opens wait, and a blocking step stops it.
#[tokio::test]
#[ignore = "requires ZINDER_TEST_POSTGRES_DATABASE_URL"]
async fn an_older_serving_reader_continues_only_through_a_recorded_online_step() -> Result<()> {
    let env = PostgresTestEnv::setup("inspect_online_step").await?;
    let outcome = async {
        let admitted = admitted_at_schema_one(&env).await?;
        env.record_classed(1, "'online'", false).await?;
        let observation = env.inspect_unchanged().await?;
        let online = recorded_step(1, 2, 1)?.with_compatibility(StepCompatibility::Online);
        assert_eq!(
            observation,
            StoreObservation::new(StoreContents::Header(canonical_header(1, 1)?))
                .with_journal(JournalState::Recorded(online))
                .with_rebuild(RebuildState::Absent)
        );
        let older = assess(canonical_schema_support(), &observation);
        assert!(matches!(
            older.decision(),
            AdmissionDecision::AwaitingRecordedStep { .. }
        ));
        assert_eq!(
            older.serving_reader_disposition(admitted),
            Disposition::Open(admitted)
        );
        assert_eq!(
            older.disposition(AdmissionRole::Reader),
            Disposition::Wait(ReasonCode::MigrationInProgress)
        );
        // The release that declares the step online resumes it; one that
        // declares it blocking refuses the recorded class as a mismatch.
        assert!(matches!(
            assess(online_schema_two_support()?, &observation).decision(),
            AdmissionDecision::Pending { work: SchemaWork::Upgrade(plan), .. }
                if plan.resumes() == Some(online)
        ));
        assert_step_mismatch(
            &assess(schema_two_support()?, &observation),
            "declared blocking",
        );

        // A blocking step stops the serving reader too.
        env.execute_sql("UPDATE {schema}.schema_migrations_v1 SET step_compatibility = 'blocking'")
            .await?;
        let blocking = env.inspect_unchanged().await?;
        assert_eq!(
            assess(canonical_schema_support(), &blocking).serving_reader_disposition(admitted),
            Disposition::Wait(ReasonCode::MigrationInProgress)
        );
        assert_step_mismatch(
            &assess(online_schema_two_support()?, &blocking),
            "recorded blocking",
        );
        Ok(())
    }
    .await;
    env.cleanup().await?;
    outcome
}

/// A checksum binds the declaring release; a raised floor binds every role.
///
/// An older reader cannot check a recorded online step's checksum, so it
/// keeps serving, but the release that declares the step refuses another
/// checksum. An online step that raises the floor contradicts its own
/// class, so no role continues through it.
#[tokio::test]
#[ignore = "requires ZINDER_TEST_POSTGRES_DATABASE_URL"]
async fn an_online_checksum_binds_its_release_and_a_raised_floor_binds_every_role() -> Result<()> {
    let env = PostgresTestEnv::setup("inspect_online_conflict").await?;
    let outcome = async {
        let admitted = admitted_at_schema_one(&env).await?;
        env.execute_sql(
            "INSERT INTO {schema}.schema_migrations_v1 \
             (from_schema, to_schema, compat_floor, step_checksum, step_compatibility) \
             VALUES (1, 2, 1, decode(repeat('a5', 32), 'hex'), 'online')",
        )
        .await?;
        let foreign = env.inspect_unchanged().await?;
        assert_eq!(
            assess(canonical_schema_support(), &foreign).serving_reader_disposition(admitted),
            Disposition::Open(admitted)
        );
        assert_step_mismatch(
            &assess(online_schema_two_support()?, &foreign),
            "another checksum",
        );

        env.execute_sql("UPDATE {schema}.schema_migrations_v1 SET compat_floor = 2")
            .await?;
        let raising = assess(canonical_schema_support(), &env.inspect_unchanged().await?);
        assert!(matches!(
            raising.decision(),
            AdmissionDecision::Refused(RefusalReason::MigrationInProgress {
                cause: JournalConflict::InconsistentWithHeader,
                ..
            })
        ));
        assert_eq!(refusal_remedy(&raising), Some(Remedy::RecoverJournal));
        assert!(matches!(
            raising.serving_reader_disposition(admitted),
            Disposition::Refuse(_)
        ));
        Ok(())
    }
    .await;
    env.cleanup().await?;
    outcome
}

/// The class is part of the frozen ledger: a missing column, a null, or a
/// value other than `blocking` or `online` is never read as blocking.
#[tokio::test]
#[ignore = "requires ZINDER_TEST_POSTGRES_DATABASE_URL"]
async fn a_missing_or_unknown_step_class_is_unreadable() -> Result<()> {
    let invalid = [
        "NULL",
        "''",
        "'Online'",
        "'online '",
        "'contract'",
        "'online' || repeat('x', 1048576)",
    ];
    for (index, class) in invalid.iter().enumerate() {
        for (finished, header) in [(false, (1, 1)), (true, (2, 1))] {
            let env = PostgresTestEnv::setup(&format!("inspect_class_{index}_{finished}")).await?;
            let outcome = async {
                env.provision_header("canonical", regtest_name(), header.0, header.1)
                    .await?;
                env.record_classed(1, class, finished).await?;
                let case = format!("class {class}, finished {finished}");
                let header = canonical_header(header.0.try_into()?, header.1.try_into()?)?;
                assert_unreadable_ledger(&env.inspect_unchanged().await?, header, &case)
            }
            .await;
            env.cleanup().await?;
            outcome?;
        }
    }

    // A ledger without the column lacks the frozen shape.
    let env = PostgresTestEnv::setup("inspect_class_column").await?;
    let outcome = async {
        env.provision_header("canonical", regtest_name(), 1, 1)
            .await?;
        env.execute_sql("ALTER TABLE {schema}.schema_migrations_v1 DROP COLUMN step_compatibility")
            .await?;
        assert_unreadable_ledger(
            &env.inspect_unchanged().await?,
            canonical_header(1, 1)?,
            "no class column",
        )
    }
    .await;
    env.cleanup().await?;
    outcome
}

/// A finished online step kept the floor it ran on, so finished history
/// holds online steps to the same rule as declarations.
#[tokio::test]
#[ignore = "requires ZINDER_TEST_POSTGRES_DATABASE_URL"]
async fn finished_online_steps_keep_the_floor_they_ran_on() -> Result<()> {
    type ClassedChain = &'static [(i32, i32, i32, &'static str)];
    let consistent: [(&str, (u16, u16), ClassedChain); 2] = [
        (
            "online after blocking",
            (3, 1),
            &[(1, 2, 1, "blocking"), (2, 3, 1, "online")],
        ),
        ("first online", (3, 2), &[(2, 3, 2, "online")]),
    ];
    let contradictory: [(&str, (u16, u16), ClassedChain); 2] = [
        (
            "online raises its predecessor's floor",
            (3, 2),
            &[(1, 2, 1, "blocking"), (2, 3, 2, "online")],
        ),
        (
            "first online floor above its source",
            (3, 3),
            &[(2, 3, 3, "online")],
        ),
    ];
    for (index, (case, (schema, floor), chain)) in
        consistent.iter().chain(contradictory.iter()).enumerate()
    {
        let env = PostgresTestEnv::setup(&format!("inspect_online_history_{index}")).await?;
        let outcome = async {
            env.provision_header(
                "canonical",
                regtest_name(),
                i32::from(*schema),
                i32::from(*floor),
            )
            .await?;
            for (from, to, step_floor, class) in *chain {
                env.execute_sql(&format!(
                    "INSERT INTO {{schema}}.schema_migrations_v1 \
                     (from_schema, to_schema, compat_floor, step_checksum, \
                      step_compatibility, finished_at) \
                     VALUES ({from}, {to}, {step_floor}, \
                             decode('{STEP_CHECKSUM_HEX}', 'hex'), '{class}', now())"
                ))
                .await?;
            }
            env.inspect_unchanged().await
        }
        .await;
        env.cleanup().await?;
        let observation = outcome?;
        let header = canonical_header(*schema, *floor)?;
        if index < consistent.len() {
            assert_eq!(
                observation,
                StoreObservation::new(StoreContents::Header(header))
                    .with_journal(JournalState::Absent)
                    .with_rebuild(RebuildState::Absent),
                "{case}"
            );
        } else {
            assert_unreadable_ledger(&observation, header, case)?;
        }
    }
    Ok(())
}

#[tokio::test]
#[ignore = "requires ZINDER_TEST_POSTGRES_DATABASE_URL"]
async fn a_lone_unfinished_step_that_skips_a_schema_is_refused() -> Result<()> {
    // A binary declares only adjacent steps, so no binary can run one that
    // skips a schema.
    assert!(
        MigrationStep::new(
            schema_version(1)?,
            schema_version(3)?,
            schema_version(1)?,
            STEP_CHECKSUM
        )
        .is_none()
    );
    let env = PostgresTestEnv::setup("inspect_pending_skips").await?;
    env.provision_header("canonical", regtest_name(), 1, 1)
        .await?;
    env.record_step(1, 3, 1, false).await?;
    let observation = env.inspect_unchanged().await?;
    let skipping = MigrationJournal::new(
        schema_version(1)?,
        schema_version(3)?,
        schema_version(1)?,
        STEP_CHECKSUM,
    )
    .ok_or_else(|| eyre!("invalid journal"))?;
    assert_eq!(
        observation,
        StoreObservation::new(StoreContents::Header(canonical_header(1, 1)?))
            .with_journal(JournalState::Recorded(skipping))
            .with_rebuild(RebuildState::Absent)
    );
    for support in [
        canonical_schema_support(),
        schema_two_support()?,
        schema_four_support()?,
    ] {
        let refused = assess(support, &observation);
        assert!(matches!(
            refused.decision(),
            AdmissionDecision::Refused(RefusalReason::MigrationInProgress {
                cause: JournalConflict::NotAdjacent,
                ..
            })
        ));
        assert_eq!(refusal_remedy(&refused), Some(Remedy::RecoverJournal));
    }
    env.cleanup().await
}

#[tokio::test]
#[ignore = "requires ZINDER_TEST_POSTGRES_DATABASE_URL"]
async fn an_older_store_needs_the_owner_and_names_the_command_only_without_a_job() -> Result<()> {
    let env = PostgresTestEnv::setup("inspect_migration_required").await?;
    env.provision_header("canonical", regtest_name(), 1, 1)
        .await?;
    let observation = env.inspect_unchanged().await?;

    // The baseline binary opens it and names no owner.
    let baseline = assess(canonical_schema_support(), &observation);
    assert!(matches!(baseline.decision(), AdmissionDecision::Open(_)));
    assert!(matches!(
        baseline.disposition(AdmissionRole::Writer),
        Disposition::Open(_)
    ));

    let without_job = assess(schema_two_support()?, &observation);
    assert_eq!(without_job.code(), Some(ReasonCode::MigrationRequired));
    let AdmissionDecision::Pending { actor, work } = without_job.decision() else {
        return Err(eyre!("expected pending owner work"));
    };
    assert_eq!(*actor, Actor::OwnerCommand);
    assert_eq!(actor.command(), Some("zinder migrate apply"));
    assert!(matches!(work, SchemaWork::Upgrade(plan) if plan.resumes().is_none()));
    for role in [AdmissionRole::Writer, AdmissionRole::Reader] {
        assert_eq!(
            without_job.disposition(role),
            Disposition::Wait(ReasonCode::MigrationRequired)
        );
    }

    let with_job = AdmissionContext::new(schema_two_support()?, NETWORK)
        .with_owner_job()
        .assess(observation);
    let AdmissionDecision::Pending { actor, .. } = with_job.decision() else {
        return Err(eyre!("expected pending owner work"));
    };
    assert_eq!(*actor, Actor::OwnerJob);
    assert_eq!(actor.command(), None);
    env.cleanup().await
}

#[tokio::test]
#[ignore = "requires ZINDER_TEST_POSTGRES_DATABASE_URL"]
async fn an_unfinished_ledger_step_fences_every_open() -> Result<()> {
    let env = PostgresTestEnv::setup("inspect_in_progress").await?;
    env.provision_header("canonical", regtest_name(), 1, 1)
        .await?;
    env.record_step(1, 2, 1, false).await?;
    env.execute_sql(
        "UPDATE {schema}.schema_migrations_v1 SET completed_units = 3, total_units = 8",
    )
    .await?;
    let observation = env.inspect_unchanged().await?;
    let resumed = assess(schema_two_support()?, &observation);
    assert_eq!(resumed.code(), Some(ReasonCode::MigrationInProgress));
    assert!(matches!(
        resumed.decision(),
        AdmissionDecision::Pending { work: SchemaWork::Upgrade(plan), .. }
            if plan.resumes().and_then(MigrationJournal::progress)
                .is_some_and(|progress| progress.completed_units() == 3)
    ));
    assert_eq!(
        resumed.disposition(AdmissionRole::Reader),
        Disposition::Wait(ReasonCode::MigrationInProgress)
    );

    // The baseline binary cannot run the step, but it admits the result.
    let baseline = assess(canonical_schema_support(), &observation);
    assert_eq!(baseline.code(), Some(ReasonCode::MigrationInProgress));
    assert!(matches!(
        baseline.decision(),
        AdmissionDecision::AwaitingRecordedStep { .. }
    ));

    // A second unfinished step cannot be resumed.
    env.record_step(1, 3, 1, false).await?;
    let observation = env.inspect_unchanged().await?;
    assert_eq!(
        observation,
        StoreObservation::new(StoreContents::Header(
            StoreHeader::new(
                StoreIdentity::Canonical,
                NETWORK,
                schema_version(1)?,
                schema_version(1)?,
            )
            .ok_or_else(|| eyre!("invalid header"))?
        ))
        .with_journal(JournalState::Unreadable)
    );
    let refused = assess(schema_two_support()?, &observation);
    assert_eq!(refused.code(), Some(ReasonCode::MigrationInProgress));
    assert_eq!(refusal_remedy(&refused), Some(Remedy::RecoverJournal));
    env.cleanup().await?;

    // A ledger this binary cannot read is never taken as empty.
    let env = PostgresTestEnv::setup("inspect_ledger_shape").await?;
    env.provision_header("canonical", regtest_name(), 1, 1)
        .await?;
    env.execute_sql("ALTER TABLE {schema}.schema_migrations_v1 DROP COLUMN step_checksum")
        .await?;
    let observation = env.inspect_unchanged().await?;
    let refused = assess(schema_two_support()?, &observation);
    assert_eq!(refused.code(), Some(ReasonCode::MigrationInProgress));
    assert_eq!(refusal_remedy(&refused), Some(Remedy::RecoverJournal));
    env.cleanup().await?;

    // A finished step is history, not a journal.
    let env = PostgresTestEnv::setup("inspect_finished_step").await?;
    env.provision_header("canonical", regtest_name(), 2, 1)
        .await?;
    env.record_step(1, 2, 1, true).await?;
    let observation = env.inspect_unchanged().await?;
    assert!(matches!(
        assess(schema_two_support()?, &observation).decision(),
        AdmissionDecision::Open(_)
    ));
    env.cleanup().await
}

#[tokio::test]
#[ignore = "requires ZINDER_TEST_POSTGRES_DATABASE_URL"]
async fn a_floor_above_the_binary_is_refused() -> Result<()> {
    let env = PostgresTestEnv::setup("inspect_newer").await?;
    env.provision_header("canonical", regtest_name(), 3, 2)
        .await?;
    let assessment = assess(canonical_schema_support(), &env.inspect_unchanged().await?);
    assert_eq!(assessment.code(), Some(ReasonCode::StoreNewerThanBinary));
    assert_eq!(
        refusal_remedy(&assessment),
        Some(Remedy::UseCompatibleBinary)
    );
    assert!(matches!(
        assessment.disposition(AdmissionRole::SchemaOwner),
        Disposition::Refuse(_)
    ));
    env.cleanup().await
}

#[tokio::test]
#[ignore = "requires ZINDER_TEST_POSTGRES_DATABASE_URL"]
async fn a_compatible_newer_store_opens_and_keeps_its_additions() -> Result<()> {
    let env = PostgresTestEnv::setup("inspect_additions").await?;
    env.provision_header("canonical", regtest_name(), 2, 1)
        .await?;
    env.record_step(1, 2, 1, true).await?;
    env.execute_sql(
        "ALTER TABLE {schema}.store_header_v1 ADD COLUMN provisioned_by TEXT DEFAULT 'owner';
         ALTER TABLE {schema}.schema_migrations_v1 ADD COLUMN note TEXT;
         CREATE TABLE {schema}.added_in_schema_two (id INT8 PRIMARY KEY);
         INSERT INTO {schema}.added_in_schema_two VALUES (7);",
    )
    .await?;
    let assessment = assess(canonical_schema_support(), &env.inspect_unchanged().await?);
    let AdmissionDecision::Open(admitted) = assessment.decision() else {
        return Err(eyre!("expected an open store"));
    };
    assert!(admitted.has_newer_additions());
    assert_eq!(admitted.store().schema(), schema_version(2)?);
    // The fingerprint sees even a write that keeps every value.
    let before = env.fingerprint().await?;
    env.execute_sql("UPDATE {schema}.added_in_schema_two SET id = id")
        .await?;
    assert_ne!(env.fingerprint().await?, before);
    for role in [
        AdmissionRole::Writer,
        AdmissionRole::Reader,
        AdmissionRole::SchemaOwner,
    ] {
        assert!(matches!(assessment.disposition(role), Disposition::Open(_)));
    }
    env.cleanup().await
}

#[tokio::test]
#[ignore = "requires ZINDER_TEST_POSTGRES_DATABASE_URL"]
async fn a_select_only_role_inspects_and_any_missing_grant_is_an_error() -> Result<()> {
    let env = PostgresTestEnv::setup("inspect_least_privilege").await?;
    env.provision_header("canonical", regtest_name(), 1, 1)
        .await?;
    let role = format!("zpg_inspect_{}", std::process::id());
    let pass = "local_inspect_pass_only";
    env.execute_sql(&format!(
        "DROP ROLE IF EXISTS {role};
         CREATE ROLE {role} LOGIN PASSWORD '{pass}' NOSUPERUSER NOCREATEDB NOCREATEROLE NOINHERIT;
         GRANT USAGE ON SCHEMA {{schema}} TO {role};
         GRANT SELECT ON {{schema}}.store_header_v1, {{schema}}.schema_migrations_v1 TO {role};"
    ))
    .await?;
    let outcome = inspect_as(&env, &role, pass).await;
    let cleanup = env
        .execute_sql(&format!(
            "DROP SCHEMA IF EXISTS {{schema}} CASCADE; DROP ROLE IF EXISTS {role};"
        ))
        .await;
    outcome?;
    cleanup
}

async fn inspect_as(env: &PostgresTestEnv, role: &str, pass: &str) -> Result<()> {
    let url: SecretString =
        replace_postgres_credentials(env.write_url.expose_secret(), role, pass)?;
    let mut config = env.read_pool_config();
    config.database_url = url;
    let before = env.fingerprint().await?;
    let observation = inspect_canonical_store(&config).await?;
    assert!(matches!(
        assess(canonical_schema_support(), &observation).decision(),
        AdmissionDecision::Open(_)
    ));
    // The pooled probe reports the same observation, reusing its connections.
    let probe = PostgresProbePool::new_async(config.clone()).await?;
    assert_eq!(probe.inspect_canonical_store().await?, observation);
    assert_eq!(probe.inspect_canonical_store().await?, observation);
    assert_eq!(env.fingerprint().await?, before);

    // Each missing grant is a read error from both entry points, never an
    // observation, and changes nothing.
    let revocations = [
        ("header", "SELECT ON {schema}.store_header_v1"),
        ("ledger", "SELECT ON {schema}.schema_migrations_v1"),
        ("schema", "USAGE ON SCHEMA {schema}"),
    ];
    for (case, privilege) in revocations {
        env.execute_sql(&format!("REVOKE {privilege} FROM {role}"))
            .await?;
        let revoked = env.fingerprint().await?;
        assert_ne!(before, revoked, "{case}");
        let denied = inspect_canonical_store(&config).await;
        assert!(
            matches!(denied, Err(PostgresStoreError::Sql { .. })),
            "{case}: {denied:?}"
        );
        let pooled = probe.inspect_canonical_store().await;
        assert!(
            matches!(pooled, Err(PostgresStoreError::Sql { .. })),
            "{case}: {pooled:?}"
        );
        assert_eq!(env.fingerprint().await?, revoked, "{case}");
        env.execute_sql(&format!("GRANT {privilege} TO {role}"))
            .await?;
    }
    assert_eq!(probe.inspect_canonical_store().await?, observation);
    Ok(())
}

/// Creates a login role with no privileges and returns a pool configuration
/// that connects as it. [`drop_role`] removes it.
async fn create_login_role(
    env: &PostgresTestEnv,
    slug: &str,
) -> Result<(String, PostgresPoolConfig)> {
    let role = format!("zpg_{slug}_{}", std::process::id());
    let pass = "local_inspect_pass_only";
    drop_role(env, &role).await?;
    env.execute_sql(&format!(
        "CREATE ROLE {role} LOGIN PASSWORD '{pass}' NOSUPERUSER NOCREATEDB NOCREATEROLE NOINHERIT"
    ))
    .await?;
    let mut config = env.read_pool_config();
    config.database_url = replace_postgres_credentials(env.write_url.expose_secret(), &role, pass)?;
    Ok((role, config))
}

async fn drop_role(env: &PostgresTestEnv, role: &str) -> Result<()> {
    env.execute_sql(&format!(
        "DO $$ BEGIN IF EXISTS (SELECT 1 FROM pg_roles WHERE rolname = '{role}') THEN \
           EXECUTE 'DROP OWNED BY {role}'; EXECUTE 'DROP ROLE {role}'; END IF; END $$"
    ))
    .await
}

/// Inspects through both entry points and requires the same observation.
async fn inspect_through_both(config: &PostgresPoolConfig) -> Result<StoreObservation> {
    let observation = inspect_canonical_store(config).await?;
    let probe = PostgresProbePool::new_async(config.clone()).await?;
    assert_eq!(probe.inspect_canonical_store().await?, observation);
    Ok(observation)
}

/// Requires both entry points to fail with `insufficient_privilege`, without
/// changing the schema.
async fn assert_denied_through_both(
    env: &PostgresTestEnv,
    config: &PostgresPoolConfig,
    case: &str,
) -> Result<()> {
    let before = env.fingerprint().await?;
    let denied = inspect_canonical_store(config).await;
    assert!(
        denied
            .as_ref()
            .is_err_and(PostgresStoreError::is_insufficient_privilege),
        "{case}: {denied:?}"
    );
    let probe = PostgresProbePool::new_async(config.clone()).await?;
    let pooled = probe.inspect_canonical_store().await;
    assert!(
        pooled
            .as_ref()
            .is_err_and(PostgresStoreError::is_insufficient_privilege),
        "{case}: {pooled:?}"
    );
    assert_eq!(env.fingerprint().await?, before, "{case}");
    Ok(())
}

#[tokio::test]
#[ignore = "requires ZINDER_TEST_POSTGRES_DATABASE_URL"]
async fn any_object_in_the_schema_is_unrecognized_but_a_reference_to_it_is_not() -> Result<()> {
    // Objects with no relation, function, or type of their own.
    let fixtures = [
        ("collation", "CREATE COLLATION {schema}.c_copy FROM \"C\""),
        (
            "text_search",
            "CREATE TEXT SEARCH CONFIGURATION {schema}.ts (COPY = pg_catalog.simple)",
        ),
        (
            "operator",
            "CREATE OPERATOR {schema}.=== \
             (FUNCTION = pg_catalog.int4eq, LEFTARG = INT4, RIGHTARG = INT4)",
        ),
        (
            "operator_family",
            "CREATE OPERATOR FAMILY {schema}.fam USING btree",
        ),
        (
            "statistics",
            "CREATE SCHEMA {schema}_rel; CREATE TABLE {schema}_rel.t (a INT4, b INT4); \
             CREATE STATISTICS {schema}.st ON a, b FROM {schema}_rel.t",
        ),
    ];
    for (slug, sql) in fixtures {
        let env = PostgresTestEnv::setup(&format!("inspect_object_{slug}")).await?;
        env.execute_sql(&format!("CREATE SCHEMA {{schema}}; {sql}"))
            .await?;
        let observation = env.inspect_unchanged().await?;
        env.execute_sql("DROP SCHEMA IF EXISTS {schema}_rel CASCADE")
            .await?;
        env.cleanup().await?;
        assert_eq!(
            observation,
            StoreObservation::new(StoreContents::Unrecognized),
            "{slug}"
        );
    }

    // Default privileges and a schema publication name the schema without
    // putting anything in it.
    let env = PostgresTestEnv::setup("inspect_references").await?;
    env.execute_sql(
        "CREATE SCHEMA {schema};
         ALTER DEFAULT PRIVILEGES IN SCHEMA {schema} GRANT SELECT ON TABLES TO PUBLIC;
         CREATE PUBLICATION {schema}_pub FOR TABLES IN SCHEMA {schema};",
    )
    .await?;
    let observation = env.inspect_unchanged().await;
    env.execute_sql("DROP PUBLICATION IF EXISTS {schema}_pub")
        .await?;
    env.cleanup().await?;
    assert_eq!(observation?, StoreObservation::new(StoreContents::Empty));
    Ok(())
}

#[tokio::test]
#[ignore = "requires ZINDER_TEST_POSTGRES_DATABASE_URL"]
async fn a_role_without_usage_cannot_classify_an_existing_schema() -> Result<()> {
    let fixtures = [
        ("empty", "CREATE SCHEMA {schema}", StoreContents::Empty),
        (
            "foreign",
            "CREATE SCHEMA {schema}; CREATE TABLE {schema}.accounts (id INT8)",
            StoreContents::Unrecognized,
        ),
    ];
    for (slug, sql, granted) in fixtures {
        let env = PostgresTestEnv::setup(&format!("inspect_usage_{slug}")).await?;
        let (role, config) = create_login_role(&env, &format!("usage_{slug}")).await?;
        let outcome = async {
            // A missing schema stays a fresh destination for any role.
            assert_eq!(
                inspect_through_both(&config).await?,
                StoreObservation::new(StoreContents::Empty),
                "{slug}"
            );
            env.execute_sql(sql).await?;
            assert_denied_through_both(&env, &config, slug).await?;
            env.execute_sql(&format!("GRANT USAGE ON SCHEMA {{schema}} TO {role}"))
                .await?;
            let before = env.fingerprint().await?;
            assert_eq!(
                inspect_through_both(&config).await?,
                StoreObservation::new(granted),
                "{slug}"
            );
            assert_eq!(env.fingerprint().await?, before, "{slug}");
            Ok::<_, eyre::Report>(())
        }
        .await;
        env.execute_sql("DROP SCHEMA IF EXISTS {schema} CASCADE")
            .await?;
        drop_role(&env, &role).await?;
        outcome?;
    }
    Ok(())
}

#[tokio::test]
#[ignore = "requires ZINDER_TEST_POSTGRES_DATABASE_URL"]
async fn row_security_that_would_hide_a_row_fails_inspection() -> Result<()> {
    let env = PostgresTestEnv::setup("inspect_row_security").await?;
    env.provision_header("canonical", regtest_name(), 1, 1)
        .await?;
    env.record_step(1, 2, 1, false).await?;
    let (role, config) = create_login_role(&env, "row_security").await?;
    let outcome = row_security_cases(&env, &role, &config).await;
    env.execute_sql("DROP SCHEMA IF EXISTS {schema} CASCADE")
        .await?;
    drop_role(&env, &role).await?;
    outcome
}

async fn row_security_cases(
    env: &PostgresTestEnv,
    role: &str,
    config: &PostgresPoolConfig,
) -> Result<()> {
    env.execute_sql(&format!(
        "GRANT USAGE ON SCHEMA {{schema}} TO {role};
         GRANT SELECT ON {{schema}}.store_header_v1, {{schema}}.schema_migrations_v1 TO {role};
         ALTER TABLE {{schema}}.schema_migrations_v1 ENABLE ROW LEVEL SECURITY;
         CREATE POLICY finished_only ON {{schema}}.schema_migrations_v1 FOR SELECT
           USING (finished_at IS NOT NULL);"
    ))
    .await?;
    // The policy hides the unfinished step from an ordinary read by the role.
    assert_eq!(
        count_as(config, "SELECT count(*) FROM {schema}.schema_migrations_v1").await?,
        0
    );
    assert_denied_through_both(env, config, "hidden unfinished step").await?;
    // The owner is not subject to the policy and sees the fence.
    assert_eq!(
        env.inspect_unchanged().await?,
        StoreObservation::new(StoreContents::Header(canonical_header(1, 1)?))
            .with_journal(JournalState::Recorded(recorded_step(1, 2, 1)?))
            .with_rebuild(RebuildState::Absent)
    );

    env.execute_sql(
        "ALTER TABLE {schema}.schema_migrations_v1 DISABLE ROW LEVEL SECURITY;
         DELETE FROM {schema}.schema_migrations_v1;
         INSERT INTO {schema}.store_header_v1 VALUES (2, 'canonical', 'zcash-regtest', 1, 1);
         ALTER TABLE {schema}.store_header_v1 ENABLE ROW LEVEL SECURITY;
         CREATE POLICY first_only ON {schema}.store_header_v1 FOR SELECT USING (id = 1);",
    )
    .await?;
    assert_eq!(
        count_as(config, "SELECT count(*) FROM {schema}.store_header_v1").await?,
        1
    );
    assert_denied_through_both(env, config, "hidden duplicate header").await?;

    // Without the policy the role sees both header rows.
    env.execute_sql("ALTER TABLE {schema}.store_header_v1 DISABLE ROW LEVEL SECURITY")
        .await?;
    assert_eq!(
        inspect_through_both(config).await?,
        StoreObservation::new(StoreContents::Unrecognized)
    );
    Ok(())
}

/// Runs a counting query as the role behind `config`, with its default
/// `row_security`.
async fn count_as(config: &PostgresPoolConfig, sql_template: &str) -> Result<i64> {
    let (client, connection) =
        tokio_postgres::connect(config.database_url.expose_secret(), NoTls).await?;
    let driver = tokio::spawn(async move {
        let _ = connection.await;
    });
    let sql = sql_template.replace("{schema}", &config.schema_name);
    let count = client.query_one(&sql, &[]).await?.try_get(0)?;
    drop(client);
    driver.abort();
    Ok(count)
}

#[tokio::test]
#[ignore = "requires ZINDER_TEST_POSTGRES_DATABASE_URL"]
async fn catalog_lookups_ignore_the_role_search_path() -> Result<()> {
    let env = PostgresTestEnv::setup("inspect_search_path").await?;
    env.provision_header("canonical", regtest_name(), 1, 1)
        .await?;
    let (role, config) = create_login_role(&env, "search_path").await?;
    let outcome = search_path_cases(&env, &role, &config).await;
    env.execute_sql(
        "DROP SCHEMA IF EXISTS {schema}_shadow CASCADE; DROP SCHEMA IF EXISTS {schema} CASCADE",
    )
    .await?;
    drop_role(&env, &role).await?;
    outcome
}

async fn search_path_cases(
    env: &PostgresTestEnv,
    role: &str,
    config: &PostgresPoolConfig,
) -> Result<()> {
    let honest = StoreObservation::new(StoreContents::Header(canonical_header(1, 1)?))
        .with_journal(JournalState::Absent)
        .with_rebuild(RebuildState::Absent);
    env.execute_sql(&format!(
        "CREATE SCHEMA {{schema}}_shadow;
         GRANT USAGE ON SCHEMA {{schema}}, {{schema}}_shadow TO {role};
         GRANT SELECT ON {{schema}}.store_header_v1, {{schema}}.schema_migrations_v1 TO {role};
         ALTER ROLE {role} SET search_path = {{schema}}_shadow, pg_catalog;
         CREATE FUNCTION {{schema}}_shadow.format_type(OID, TEXT) RETURNS TEXT
           LANGUAGE sql AS $$ SELECT 'text' $$;"
    ))
    .await?;
    // The role's own unqualified call resolves to the shadow, which would
    // report every header column as text.
    assert_eq!(
        count_as(
            config,
            "SELECT count(*) FROM pg_attribute \
             WHERE attrelid = '{schema}.store_header_v1'::regclass AND attnum > 0 \
               AND format_type(atttypid, NULL) = 'text'"
        )
        .await?,
        5
    );
    assert_eq!(inspect_through_both(config).await?, honest, "function");

    // A table named after a catalog hides the schema from the role.
    env.execute_sql(&format!(
        "CREATE TABLE {{schema}}_shadow.pg_namespace (oid OID, nspname NAME);
         GRANT SELECT ON {{schema}}_shadow.pg_namespace TO {role};"
    ))
    .await?;
    assert_eq!(
        count_as(config, "SELECT count(*) FROM pg_namespace").await?,
        0
    );
    assert_eq!(inspect_through_both(config).await?, honest, "table");
    Ok(())
}

#[tokio::test]
#[ignore = "requires ZINDER_TEST_POSTGRES_DATABASE_URL"]
async fn a_ledger_rewritten_after_the_snapshot_is_read_again_not_taken_as_empty() -> Result<()> {
    // Each rewrite keeps the unfinished step, but a snapshot taken before it
    // commits sees the rewritten table as empty.
    let rewrites = [
        (
            "truncate",
            "TRUNCATE {schema}.schema_migrations_v1;
             INSERT INTO {schema}.schema_migrations_v1
               (from_schema, to_schema, compat_floor, step_checksum)
               VALUES (1, 2, 1, decode('5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a', 'hex'))",
        ),
        (
            "alter",
            // A type that needs a conversion function rewrites every row.
            "ALTER TABLE {schema}.schema_migrations_v1 ALTER COLUMN started_at TYPE TEXT",
        ),
        (
            // The snapshot's table keeps its OID and storage under another
            // name, and the name now resolves to a table it cannot see.
            "rename_and_replace",
            "ALTER TABLE {schema}.schema_migrations_v1 RENAME TO schema_migrations_old;
             CREATE TABLE {schema}.schema_migrations_v1
               (LIKE {schema}.schema_migrations_old INCLUDING ALL);
             INSERT INTO {schema}.schema_migrations_v1
               SELECT * FROM {schema}.schema_migrations_old",
        ),
    ];
    for (slug, rewrite) in rewrites {
        let env = PostgresTestEnv::setup(&format!("inspect_rewrite_{slug}")).await?;
        env.provision_header("canonical", regtest_name(), 1, 1)
            .await?;
        env.record_step(1, 2, 1, false).await?;
        let observation = inspect_during(&env, rewrite, "schema_migrations_v1").await;
        env.cleanup().await?;
        assert_eq!(
            observation?,
            StoreObservation::new(StoreContents::Header(canonical_header(1, 1)?))
                .with_journal(JournalState::Recorded(recorded_step(1, 2, 1)?))
                .with_rebuild(RebuildState::Absent),
            "{slug}"
        );
    }
    Ok(())
}

#[tokio::test]
#[ignore = "requires ZINDER_TEST_POSTGRES_DATABASE_URL"]
async fn a_header_rewritten_after_the_snapshot_is_read_again_not_taken_as_missing() -> Result<()> {
    // Each rewrite keeps the header, but a snapshot taken before it commits
    // sees the rewritten table as empty.
    let rewrites = [
        (
            "truncate",
            "TRUNCATE {schema}.store_header_v1;
             INSERT INTO {schema}.store_header_v1 VALUES (1, 'canonical', 'zcash-regtest', 1, 1)",
        ),
        (
            "rename_and_replace",
            "ALTER TABLE {schema}.store_header_v1 RENAME TO store_header_old;
             CREATE TABLE {schema}.store_header_v1 (LIKE {schema}.store_header_old INCLUDING ALL);
             INSERT INTO {schema}.store_header_v1 SELECT * FROM {schema}.store_header_old",
        ),
    ];
    for (slug, rewrite) in rewrites {
        let env = PostgresTestEnv::setup(&format!("inspect_header_rewrite_{slug}")).await?;
        env.provision_header("canonical", regtest_name(), 1, 1)
            .await?;
        env.record_step(1, 2, 1, false).await?;
        let observation = inspect_during(&env, rewrite, "store_header_v1").await;
        env.cleanup().await?;
        assert_eq!(
            observation?,
            StoreObservation::new(StoreContents::Header(canonical_header(1, 1)?))
                .with_journal(JournalState::Recorded(recorded_step(1, 2, 1)?))
                .with_rebuild(RebuildState::Absent),
            "{slug}"
        );
    }
    Ok(())
}

#[tokio::test]
#[ignore = "requires ZINDER_TEST_POSTGRES_DATABASE_URL"]
async fn a_schema_dropped_after_the_snapshot_is_read_again_not_an_error() -> Result<()> {
    let env = PostgresTestEnv::setup("inspect_dropped_schema").await?;
    env.provision_header("canonical", regtest_name(), 1, 1)
        .await?;
    env.record_step(1, 2, 1, false).await?;
    // The snapshot lists the schema; once the drop commits, locking the
    // header finds no schema under its name.
    let observation = inspect_during(&env, "DROP SCHEMA {schema} CASCADE", "store_header_v1").await;
    env.cleanup().await?;
    assert_eq!(observation?, StoreObservation::new(StoreContents::Empty));
    Ok(())
}

#[tokio::test]
#[ignore = "requires ZINDER_TEST_POSTGRES_DATABASE_URL"]
async fn indexed_tables_and_out_of_line_values_are_read_as_the_snapshot_found_them() -> Result<()> {
    // Planning a read locks the table's indexes until the transaction ends,
    // and fetching an out-of-line value locks its TOAST table and index;
    // none of them is another relation the name led to.
    let indexes = "ALTER TABLE {schema}.store_header_v1 ADD PRIMARY KEY (id);
         CREATE INDEX ON {schema}.schema_migrations_v1 (from_schema, to_schema);
         ALTER TABLE {schema}.store_header_v1 ALTER COLUMN identity SET STORAGE EXTERNAL;";
    let env = PostgresTestEnv::setup("inspect_indexed").await?;
    let outcome = async {
        env.provision_header("canonical", regtest_name(), 1, 1)
            .await?;
        env.execute_sql(indexes).await?;
        env.record_step(1, 2, 1, false).await?;
        let fenced = env.inspect_unchanged().await?;
        // An identity stored out of line in the TOAST table.
        env.execute_sql("UPDATE {schema}.store_header_v1 SET identity = repeat('canonical', 1000)")
            .await?;
        let toasted = env.inspect_unchanged().await?;
        Ok::<_, eyre::Report>((fenced, toasted))
    }
    .await;
    env.cleanup().await?;
    let (fenced, toasted) = outcome?;
    assert_eq!(
        fenced,
        StoreObservation::new(StoreContents::Header(canonical_header(1, 1)?))
            .with_journal(JournalState::Recorded(recorded_step(1, 2, 1)?))
            .with_rebuild(RebuildState::Absent)
    );
    // The truncated identity is defective, so the ledger beside it is
    // reported as unreadable and never read.
    assert_eq!(
        toasted,
        StoreObservation::new(StoreContents::from_postgres_header_row(
            &"canonical".repeat(1000),
            regtest_name(),
            1,
            1
        ))
        .with_journal(JournalState::Unreadable)
    );
    Ok(())
}

/// Runs `rewrite` in a second connection's open transaction, starts an
/// inspection, and commits the rewrite only once the inspection, past its
/// snapshot, waits for `table`.
async fn inspect_during(
    env: &PostgresTestEnv,
    rewrite: &str,
    table: &str,
) -> Result<StoreObservation> {
    let (client, connection) =
        tokio_postgres::connect(env.write_url.expose_secret(), NoTls).await?;
    let driver = tokio::spawn(async move {
        let _ = connection.await;
    });
    let outcome = async {
        client
            .batch_execute(&format!(
                "BEGIN; {}",
                rewrite.replace("{schema}", &env.schema_name)
            ))
            .await?;
        let config = env.read_pool_config();
        let inspection = tokio::spawn(async move { inspect_canonical_store(&config).await });
        let waiting = format!(
            "SELECT count(*) FROM pg_locks \
             WHERE relation = '{{schema}}.{table}'::regclass AND NOT granted"
        );
        let mut polls = 0;
        while count_as(&env.write_pool_config(), &waiting).await? == 0 {
            polls += 1;
            if polls > 500 || inspection.is_finished() {
                client.batch_execute("ROLLBACK").await?;
                return Err(eyre!("inspection never waited for {table}"));
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        client.batch_execute("COMMIT").await?;
        Ok(inspection.await??)
    }
    .await;
    drop(client);
    driver.abort();
    outcome
}

#[tokio::test]
#[ignore = "requires ZINDER_TEST_POSTGRES_DATABASE_URL"]
async fn only_a_header_that_keeps_a_ledger_needs_it_readable() -> Result<()> {
    let env = PostgresTestEnv::setup("inspect_ledger_grant").await?;
    env.provision_header("materialized-views", regtest_name(), 1, 1)
        .await?;
    env.record_step(1, 2, 1, false).await?;
    let (role, config) = create_login_role(&env, "ledger_grant").await?;
    let outcome = ledger_grant_cases(&env, &role, &config).await;
    env.execute_sql("DROP SCHEMA IF EXISTS {schema} CASCADE")
        .await?;
    drop_role(&env, &role).await?;
    outcome
}

async fn ledger_grant_cases(
    env: &PostgresTestEnv,
    role: &str,
    config: &PostgresPoolConfig,
) -> Result<()> {
    env.execute_sql(&format!(
        "GRANT USAGE ON SCHEMA {{schema}} TO {role};
         GRANT SELECT ON {{schema}}.store_header_v1 TO {role};"
    ))
    .await?;
    // The role can neither read nor lock the ledger.
    assert!(
        count_as(config, "SELECT count(*) FROM {schema}.schema_migrations_v1")
            .await
            .is_err()
    );
    let regtest = regtest_name();
    let views = views_header()?;
    let replace = "DELETE FROM {schema}.store_header_v1;";
    let header =
        |rows: &str| format!("{replace} INSERT INTO {{schema}}.store_header_v1 VALUES {rows}");
    // A defective header is reported beside the ledger relation, which is
    // never locked or read behind it.
    let defective = |identity, network, schema, floor| {
        StoreObservation::new(StoreContents::from_postgres_header_row(
            identity, network, schema, floor,
        ))
        .with_journal(JournalState::Unreadable)
    };
    // A header of a store that keeps no ledger, or one that is not one valid
    // row, is classified without ever locking or reading the ledger, so the
    // same observation comes back as for the owner. That holds for a defective
    // header that names this store, and for one that names another network.
    let cases = [
        (
            "derived",
            header(&format!("(1, 'materialized-views', '{regtest}', 1, 1)")),
            StoreObservation::new(StoreContents::Header(views))
                .with_journal(JournalState::Unreadable)
                .with_rebuild(RebuildState::Absent),
        ),
        (
            "malformed",
            header("(1, 'canonical', 'zcash-moon', 1, 1)"),
            defective("canonical", "zcash-moon", 1, 1),
        ),
        (
            "defective canonical",
            header(&format!("(1, 'canonical', '{regtest}', 0, 1)")),
            defective("canonical", regtest, 0, 1),
        ),
        (
            "defective foreign",
            header("(1, 'canonical', 'zcash-mainnet', 1, NULL)"),
            defective("canonical", "zcash-mainnet", 1, 0),
        ),
        (
            "zero",
            replace.to_owned(),
            StoreObservation::new(MISSING_HEADER).with_journal(JournalState::Unreadable),
        ),
        (
            "multiple",
            header(&format!(
                "(1, 'canonical', '{regtest}', 1, 1), (2, 'canonical', '{regtest}', 1, 1)"
            )),
            StoreObservation::new(StoreContents::Unrecognized),
        ),
    ];
    for (case, sql, expected) in cases {
        env.execute_sql(&sql).await?;
        let before = env.fingerprint().await?;
        assert_eq!(inspect_through_both(config).await?, expected, "{case}");
        assert_eq!(env.inspect().await?, expected, "{case}: owner");
        assert_eq!(env.fingerprint().await?, before, "{case}");
    }

    // A canonical header's ledger must be read, so the missing grant is an
    // error, never an observation.
    env.execute_sql(&header(&format!("(1, 'canonical', '{regtest}', 1, 1)")))
        .await?;
    assert_denied_through_both(env, config, "canonical").await?;
    env.execute_sql(&format!(
        "GRANT SELECT ON {{schema}}.schema_migrations_v1 TO {role}"
    ))
    .await?;
    assert_eq!(
        inspect_through_both(config).await?,
        StoreObservation::new(StoreContents::Header(canonical_header(1, 1)?))
            .with_journal(JournalState::Recorded(recorded_step(1, 2, 1)?))
            .with_rebuild(RebuildState::Absent)
    );
    Ok(())
}

#[tokio::test]
#[ignore = "requires ZINDER_TEST_POSTGRES_DATABASE_URL"]
async fn partitioned_or_inherited_metadata_tables_are_refused() -> Result<()> {
    const HEADER_COLUMNS: &str =
        "(id SMALLINT, identity TEXT, network TEXT, schema_version INT4, compat_floor INT4)";
    const LEDGER_COLUMNS: &str = "(from_schema INT4, to_schema INT4, compat_floor INT4, \
         step_checksum BYTEA, step_compatibility TEXT DEFAULT 'blocking', \
         completed_units INT8, total_units INT8, started_at TIMESTAMPTZ DEFAULT now(), finished_at TIMESTAMPTZ)";
    let regtest = regtest_name();
    let header_row = format!("(1, 'canonical', '{regtest}', 1, 1)");
    let unfinished = format!("(1, 2, 1, decode('{STEP_CHECKSUM_HEX}', 'hex'))");
    let step_columns = "(from_schema, to_schema, compat_floor, step_checksum)";

    // Rows in a child are outside the parent's own storage, so a header
    // table with children cannot name one store.
    let headers = [
        (
            "header_partitioned",
            format!(
                "CREATE SCHEMA {{schema}};
                 CREATE TABLE {{schema}}.store_header_v1 {HEADER_COLUMNS} PARTITION BY LIST (id);
                 CREATE TABLE {{schema}}.store_header_one PARTITION OF {{schema}}.store_header_v1
                   FOR VALUES IN (1);
                 CREATE TABLE {{schema}}.schema_migrations_v1 {LEDGER_COLUMNS};
                 INSERT INTO {{schema}}.store_header_v1 VALUES {header_row};"
            ),
        ),
        (
            "header_inherited",
            format!(
                "{OWNER_TABLES}
                 INSERT INTO {{schema}}.store_header_v1 VALUES {header_row};
                 CREATE TABLE {{schema}}.store_header_child () INHERITS ({{schema}}.store_header_v1);
                 INSERT INTO {{schema}}.store_header_child VALUES (2, 'canonical', '{regtest}', 1, 1);"
            ),
        ),
    ];
    for (case, sql) in headers {
        let env = PostgresTestEnv::setup(&format!("inspect_{case}")).await?;
        env.execute_sql(&sql).await?;
        let observation = env.inspect_unchanged().await;
        env.cleanup().await?;
        assert_eq!(
            observation?,
            StoreObservation::new(StoreContents::Unrecognized),
            "{case}"
        );
    }

    // A ledger with children could hide an unfinished step in a child.
    let ledgers = [
        (
            "ledger_partitioned",
            format!(
                "CREATE SCHEMA {{schema}};
                 CREATE TABLE {{schema}}.store_header_v1 {HEADER_COLUMNS};
                 CREATE TABLE {{schema}}.schema_migrations_v1 {LEDGER_COLUMNS}
                   PARTITION BY LIST (to_schema);
                 CREATE TABLE {{schema}}.schema_migrations_two
                   PARTITION OF {{schema}}.schema_migrations_v1 FOR VALUES IN (2);
                 INSERT INTO {{schema}}.store_header_v1 VALUES {header_row};
                 INSERT INTO {{schema}}.schema_migrations_v1 {step_columns} VALUES {unfinished};"
            ),
        ),
        (
            "ledger_inherited",
            format!(
                "{OWNER_TABLES}
                 INSERT INTO {{schema}}.store_header_v1 VALUES {header_row};
                 CREATE TABLE {{schema}}.schema_migrations_child ()
                   INHERITS ({{schema}}.schema_migrations_v1);
                 INSERT INTO {{schema}}.schema_migrations_child {step_columns}
                   VALUES {unfinished};"
            ),
        ),
    ];
    for (case, sql) in ledgers {
        let env = PostgresTestEnv::setup(&format!("inspect_{case}")).await?;
        env.execute_sql(&sql).await?;
        let observation = env.inspect_unchanged().await;
        env.cleanup().await?;
        assert_unreadable_ledger(&observation?, canonical_header(1, 1)?, case)?;
    }
    Ok(())
}

/// Neither metadata table proves a 1.x store or a finished history when it
/// is `UNLOGGED`.
///
/// PostgreSQL empties an unlogged table after a crash, while a logged one
/// keeps its rows. An unlogged header could vanish beside its store, and an
/// unlogged ledger could lose an unfinished step while the header stays.
#[tokio::test]
#[ignore = "requires ZINDER_TEST_POSTGRES_DATABASE_URL"]
async fn unlogged_metadata_tables_never_open() -> Result<()> {
    let unlogged_header = "ALTER TABLE {schema}.store_header_v1 SET UNLOGGED";
    let unlogged_ledger = "ALTER TABLE {schema}.schema_migrations_v1 SET UNLOGGED";
    let header = canonical_header(1, 1)?;

    // An unlogged header table lacks the frozen shape, ahead of any ledger.
    for (case, ledger) in [
        ("unlogged header", None),
        ("unlogged header and ledger", Some(unlogged_ledger)),
    ] {
        let env = PostgresTestEnv::setup("inspect_unlogged_header").await?;
        let observation = async {
            env.provision_header("canonical", regtest_name(), 1, 1)
                .await?;
            env.execute_sql(unlogged_header).await?;
            if let Some(ledger) = ledger {
                env.execute_sql(ledger).await?;
            }
            env.inspect_unchanged().await
        }
        .await;
        env.cleanup().await?;
        let observation = observation?;
        assert_eq!(
            observation,
            StoreObservation::new(StoreContents::Unrecognized),
            "{case}"
        );
        for role in [AdmissionRole::Reader, AdmissionRole::Writer] {
            assert!(
                matches!(
                    assess(canonical_schema_support(), &observation).disposition(role),
                    Disposition::Refuse(_)
                ),
                "{case} {role:?}"
            );
        }
    }

    // An empty unlogged ledger beside a canonical header cannot show that
    // no step is unfinished, so no role opens the store.
    let env = PostgresTestEnv::setup("inspect_unlogged_ledger").await?;
    let observation = async {
        env.provision_header("canonical", regtest_name(), 1, 1)
            .await?;
        env.execute_sql(unlogged_ledger).await?;
        env.inspect_unchanged().await
    }
    .await;
    env.cleanup().await?;
    let observation = observation?;
    assert_unreadable_ledger(&observation, header, "empty unlogged ledger")?;
    for role in [AdmissionRole::Reader, AdmissionRole::Writer] {
        assert!(
            matches!(
                assess(canonical_schema_support(), &observation).disposition(role),
                Disposition::Refuse(_)
            ),
            "empty unlogged ledger {role:?}"
        );
    }

    // Without a header, an unlogged ledger proves no 1.x store; beside a
    // missing header it is still reported, never read.
    let env = PostgresTestEnv::setup("inspect_unlogged_ledger_only").await?;
    let outcome = async {
        env.execute_sql(LEDGER_ONLY).await?;
        env.execute_sql(unlogged_ledger).await?;
        assert_eq!(
            env.inspect_unchanged().await?,
            StoreObservation::new(StoreContents::Unrecognized),
            "unlogged ledger only"
        );
        env.execute_sql(HEADER_ONLY).await?;
        assert_missing_header(
            &env.inspect_unchanged().await?,
            JournalState::Unreadable,
            "empty header beside an unlogged ledger",
        )
    }
    .await;
    env.cleanup().await?;
    outcome?;

    // A ledger made unlogged after the snapshot is rewritten, so the attempt
    // is read again and sees the unlogged ledger.
    let env = PostgresTestEnv::setup("inspect_unlogged_after_snapshot").await?;
    env.provision_header("canonical", regtest_name(), 1, 1)
        .await?;
    let observation = inspect_during(&env, unlogged_ledger, "schema_migrations_v1").await;
    env.cleanup().await?;
    assert_unreadable_ledger(&observation?, header, "ledger made unlogged")
}

#[tokio::test]
#[ignore = "requires ZINDER_TEST_POSTGRES_DATABASE_URL"]
async fn a_read_column_must_be_stored_and_other_columns_may_be_computed() -> Result<()> {
    let env = PostgresTestEnv::setup("inspect_generated").await?;
    let virtual_columns = count_as(
        &env.write_pool_config(),
        "SELECT current_setting('server_version_num')::int8",
    )
    .await?
        >= 180_000;
    env.cleanup().await?;
    // A stored generated column keeps its values in the table's storage,
    // and changing its expression rewrites the table.
    let mut opens = vec![(
        "stored",
        "ALTER TABLE {schema}.store_header_v1 DROP COLUMN identity,
             ADD COLUMN identity TEXT GENERATED ALWAYS AS (lower(source)) STORED;
         ALTER TABLE {schema}.schema_migrations_v1 DROP COLUMN finished_at,
             ADD COLUMN finished_at TIMESTAMPTZ GENERATED ALWAYS AS (to_timestamp(0)) STORED;",
    )];
    // PostgreSQL 18 computes a virtual column on every read, so only a
    // column inspection never reads may be one.
    let mut refused = Vec::new();
    if virtual_columns {
        opens.push((
            "virtual addition",
            "ALTER TABLE {schema}.store_header_v1 DROP COLUMN identity,
                 ADD COLUMN identity TEXT GENERATED ALWAYS AS (lower(source)) STORED,
                 ADD COLUMN label TEXT GENERATED ALWAYS AS (upper(source)) VIRTUAL;
             ALTER TABLE {schema}.schema_migrations_v1 DROP COLUMN finished_at,
                 ADD COLUMN finished_at TIMESTAMPTZ GENERATED ALWAYS AS (to_timestamp(0)) STORED,
                 ADD COLUMN done BOOLEAN GENERATED ALWAYS AS (to_schema > from_schema) VIRTUAL;",
        ));
        refused.extend([
            (
                "virtual header column",
                "ALTER TABLE {schema}.store_header_v1 DROP COLUMN identity,
                     ADD COLUMN identity TEXT GENERATED ALWAYS AS (lower(source)) VIRTUAL;",
            ),
            (
                "virtual ledger column",
                "ALTER TABLE {schema}.store_header_v1 DROP COLUMN identity,
                     ADD COLUMN identity TEXT GENERATED ALWAYS AS (lower(source)) STORED;
                 ALTER TABLE {schema}.schema_migrations_v1 DROP COLUMN finished_at,
                     ADD COLUMN finished_at TIMESTAMPTZ
                         GENERATED ALWAYS AS (to_timestamp(0)) VIRTUAL;",
            ),
        ]);
    }
    for (case, columns) in opens.into_iter().chain(refused.iter().copied()) {
        let env = PostgresTestEnv::setup("inspect_generated").await?;
        let observation = async {
            env.execute_sql(&generated_fixture(columns)).await?;
            env.inspect_unchanged().await
        }
        .await;
        env.cleanup().await?;
        let observation = observation?;
        let header = canonical_header(2, 1)?;
        match case {
            "virtual header column" => assert_eq!(
                observation,
                StoreObservation::new(StoreContents::Unrecognized),
                "{case}"
            ),
            "virtual ledger column" => assert_unreadable_ledger(&observation, header, case)?,
            // The step ended at the header's schema, so the store opens.
            _ => assert_eq!(
                observation,
                StoreObservation::new(StoreContents::Header(header))
                    .with_journal(JournalState::Absent)
                    .with_rebuild(RebuildState::Absent),
                "{case}"
            ),
        }
    }
    Ok(())
}

/// A Regtest canonical header at schema 2 whose identity comes from `source`,
/// beside one step to schema 2, with `columns` applied in between.
fn generated_fixture(columns: &str) -> String {
    format!(
        "{OWNER_TABLES}
         ALTER TABLE {{schema}}.store_header_v1 ADD COLUMN source TEXT;
         {columns}
         INSERT INTO {{schema}}.store_header_v1 (id, source, network, schema_version, compat_floor)
             VALUES (1, 'CANONICAL', '{}', 2, 1);
         INSERT INTO {{schema}}.schema_migrations_v1 (from_schema, to_schema, compat_floor, step_checksum)
             VALUES (1, 2, 1, decode('{STEP_CHECKSUM_HEX}', 'hex'));",
        regtest_name()
    )
}
