//! Read-only wallet schema admission inspection against a real database.
//!
//! The fixtures write the owner's generation pointer, each generation's
//! header table, and the wallet readiness record with their own SQL,
//! independently of the adapter. Every inspection checks that the root and
//! both generation schemas, their privileges, and every row stay unchanged.
//! Inspection reports one active and staged pair for every role, and the
//! shared decision alone chooses what each role does with it.

use std::time::Duration;

use eyre::{Result, eyre};
use secrecy::ExposeSecret as _;
use tokio_postgres::NoTls;
use zinder_core::Network;
use zinder_postgres::{
    GenerationSlot, ObservedGeneration, PostgresPoolConfig, PostgresProbePool, PostgresStoreError,
    WalletStoreInspection, canonical_schema_support, inspect_canonical_store, inspect_wallet_store,
    render_wallet_schema_ddl, wallet_schema_support,
};
use zinder_store::schema_admission::{
    Actor, AdmissionContext, AdmissionDecision, AdmissionRole, Disposition, Estimate,
    GenerationObservation, HeaderDefect, JournalState, ReasonCode, RebuildCause,
    RebuildRequirements, RebuildState, RefusalReason, RequiredInput, SchemaAssessment,
    SchemaSupport, SchemaVersion, SchemaWork, StoreContents, StoreEngine, StoreHeader,
    StoreIdentity, StoreObservation,
};

use super::PostgresTestEnv;
use super::schema_inspection::{count_as, create_login_role, drop_role, schema_fingerprint};

const NETWORK: Network = Network::ZcashRegtest;
const BUILDING: i16 = 1;
const READY: i16 = 2;

/// The roles whose dispositions every case checks.
const ROLES: [AdmissionRole; 3] = [
    AdmissionRole::Writer,
    AdmissionRole::Reader,
    AdmissionRole::SchemaOwner,
];

/// The owner's pointer, without constraints so fixtures can also record
/// values a correct owner never writes. The request columns are null until
/// a case records a writer's request.
const POINTER_TABLE: &str = "CREATE SCHEMA IF NOT EXISTS {root};
    CREATE TABLE {root}.generation_pointer (
        id SMALLINT,
        active_schema TEXT,
        staged_schema TEXT,
        request_identity TEXT,
        request_network TEXT,
        request_schema_version INT4,
        request_compat_floor INT4,
        request_reason TEXT,
        request_reason_detail TEXT
    );";

/// The pointer's request columns, for decoys that must differ from the
/// owner's pointer only in what a case names.
const REQUEST_COLUMNS: &str = "request_identity TEXT, request_network TEXT, \
    request_schema_version INT4, request_compat_floor INT4, \
    request_reason TEXT, request_reason_detail TEXT";

/// [`REQUEST_COLUMNS`] as all-null view columns.
const NULL_REQUEST_COLUMNS: &str = "NULL::TEXT AS request_identity, NULL::TEXT AS request_network, \
    NULL::INT4 AS request_schema_version, NULL::INT4 AS request_compat_floor, \
    NULL::TEXT AS request_reason, NULL::TEXT AS request_reason_detail";

/// One generation's header table and readiness record, also unconstrained.
const GENERATION_TABLES: &str = "CREATE SCHEMA IF NOT EXISTS GENERATION_SCHEMA;
    CREATE TABLE GENERATION_SCHEMA.store_header (
        id SMALLINT,
        identity TEXT,
        network TEXT,
        schema_version INT4,
        compat_floor INT4
    );
    CREATE TABLE GENERATION_SCHEMA.wallet_control (
        id SMALLINT,
        build_state SMALLINT,
        settled_tip_height INT8
    );";

/// [`GENERATION_TABLES`] for `schema`.
fn generation_tables(schema: &str) -> String {
    GENERATION_TABLES.replace("GENERATION_SCHEMA", schema)
}

fn regtest_name() -> &'static str {
    zinder_core::wire::encode_zinder_native_chain_name(NETWORK)
}

fn testnet_name() -> &'static str {
    zinder_core::wire::encode_zinder_native_chain_name(Network::ZcashTestnet)
}

fn schema_version(number: u16) -> Result<SchemaVersion> {
    SchemaVersion::new(number).ok_or_else(|| eyre!("schema {number} is zero"))
}

fn header(identity: StoreIdentity, network: Network, schema: u16) -> Result<StoreHeader> {
    StoreHeader::new(
        identity,
        network,
        schema_version(schema)?,
        schema_version(1)?,
    )
    .ok_or_else(|| eyre!("invalid header"))
}

fn wallet_header(schema: u16, floor: u16) -> Result<StoreHeader> {
    StoreHeader::new(
        StoreIdentity::Wallet,
        NETWORK,
        schema_version(schema)?,
        schema_version(floor)?,
    )
    .ok_or_else(|| eyre!("invalid header"))
}

/// A wallet binary at `schema` with `floor`.
fn support(schema: u16, floor: u16) -> Result<SchemaSupport> {
    SchemaSupport::new(
        StoreEngine::Postgres,
        StoreIdentity::Wallet,
        schema_version(schema)?,
        schema_version(floor)?,
        Vec::new(),
    )
    .ok_or_else(|| eyre!("invalid support"))
}

/// A READY generation with no journal.
const fn ready(header: StoreHeader) -> GenerationObservation {
    GenerationObservation::new(StoreContents::Header(header))
}

/// A generation whose header is recorded and that is not READY.
const fn unfinished(header: StoreHeader) -> GenerationObservation {
    ready(header).with_rebuild(RebuildState::Unfinished)
}

const fn found(contents: StoreContents) -> GenerationObservation {
    GenerationObservation::new(contents)
}

const MISSING: GenerationObservation = found(StoreContents::InvalidHeader {
    defect: HeaderDefect::MissingHeader,
});

const UNRECOGNIZED: GenerationObservation = found(StoreContents::Unrecognized);

/// A missing header beside the readiness table the snapshot shows, which
/// inspection never reads behind it.
const MISSING_BESIDE_READINESS: GenerationObservation =
    MISSING.with_rebuild(RebuildState::Unreadable);

/// A header row as inspection reads it, `NULL` text as empty and a `NULL`
/// number as zero, beside an unread readiness table.
fn defective(identity: &str, network: &str, schema: i32, floor: i32) -> GenerationObservation {
    found(StoreContents::from_postgres_header_row(
        identity, network, schema, floor,
    ))
    .with_rebuild(RebuildState::Unreadable)
}

/// The defect the decision refuses `observation`'s header with.
fn header_defect(observation: GenerationObservation) -> Result<HeaderDefect> {
    let contents = observation.contents();
    if let StoreContents::DefectiveHeader(defective) = contents {
        return Ok(defective.defect());
    }
    if let StoreContents::InvalidHeader { defect } = contents {
        return Ok(defect);
    }
    Err(eyre!("not a defective header: {contents:?}"))
}

/// The pair every role assesses.
fn pair(active: GenerationObservation, staged: Option<GenerationObservation>) -> StoreObservation {
    let observation = StoreObservation::from(active);
    staged.map_or(observation, |staged| {
        observation.with_staged_generation(staged)
    })
}

/// Assesses `observation` without observing any input, as a process does
/// before it checks the canonical store.
fn assess(support: SchemaSupport, observation: &StoreObservation) -> SchemaAssessment {
    AdmissionContext::new(support, NETWORK).assess(*observation)
}

/// Requires the derived writer of `support` to rebuild `target` only with
/// positive evidence of the canonical store it reads.
///
/// Without observed inputs it checks them first and performs nothing. With
/// the canonical store confirmed it performs the rebuild, and with the
/// canonical store observed missing it refuses. Readers wait and the schema
/// owner has no work in every case.
fn assert_writer_rebuilds_with_canonical_input(
    support: &SchemaSupport,
    observation: &StoreObservation,
    target: StoreHeader,
    case: &str,
) {
    let work = SchemaWork::RebuildDerived(target);
    let context = AdmissionContext::new(support.clone(), NETWORK);
    let unobserved = context.assess(*observation);
    let confirmed = context
        .clone()
        .with_available_inputs([RequiredInput::CanonicalStore])
        .assess(*observation);
    let missing_input = context.with_available_inputs([]).assess(*observation);
    let missing = RefusalReason::UpgradeInputMissing {
        missing: vec![RequiredInput::CanonicalStore],
    };
    for (inputs, assessment, writer) in [
        (
            "unobserved",
            &unobserved,
            Disposition::CheckInputs(vec![RequiredInput::CanonicalStore]),
        ),
        ("confirmed", &confirmed, Disposition::Perform(work.clone())),
        (
            "missing",
            &missing_input,
            Disposition::Refuse(missing.clone()),
        ),
    ] {
        assert_eq!(
            assessment.disposition(AdmissionRole::Writer),
            writer,
            "{case} {inputs}"
        );
        assert_eq!(
            assessment.disposition(AdmissionRole::Reader),
            Disposition::Wait(ReasonCode::RebuildRequired),
            "{case} {inputs}"
        );
        assert_eq!(
            assessment.disposition(AdmissionRole::SchemaOwner),
            Disposition::NoOwnerWork,
            "{case} {inputs}"
        );
    }
    let pending = AdmissionDecision::Pending {
        actor: Actor::DerivedWriter,
        work: work.clone(),
    };
    assert_eq!(unobserved.decision(), &pending, "{case}");
    assert_eq!(confirmed.decision(), &pending, "{case}");
    assert_eq!(
        missing_input.decision(),
        &AdmissionDecision::Blocked {
            actor: Actor::DerivedWriter,
            work,
            unmet: vec![missing],
        },
        "{case}"
    );
}

/// The baseline wallet binary's refusal of `observation`, if it refuses.
fn refusal(observation: &StoreObservation) -> Option<RefusalReason> {
    let assessment = assess(wallet_schema_support(), observation);
    let AdmissionDecision::Refused(reason) = assessment.decision() else {
        return None;
    };
    Some(reason.clone())
}

fn rebuild_cause(assessment: &SchemaAssessment) -> Option<RebuildCause> {
    let AdmissionDecision::Refused(RefusalReason::RebuildRequired { cause }) =
        assessment.decision()
    else {
        return None;
    };
    Some(*cause)
}

/// Requires `assessment` to open the store for every role.
fn assert_open_for_every_role(assessment: &SchemaAssessment, case: &str) {
    for role in ROLES {
        assert!(
            matches!(assessment.disposition(role), Disposition::Open(_)),
            "{case} {role:?}: {:?}",
            assessment.decision()
        );
    }
}

/// Requires `assessment` to refuse `expected` for every role.
fn assert_refused_for_every_role(
    assessment: &SchemaAssessment,
    expected: &RefusalReason,
    case: &str,
) {
    assert_eq!(
        assessment.decision(),
        &AdmissionDecision::Refused(expected.clone()),
        "{case}"
    );
    for role in ROLES {
        assert_eq!(
            assessment.disposition(role),
            Disposition::Refuse(expected.clone()),
            "{case} {role:?}"
        );
    }
}

/// A wallet root schema and the two generation schemas its pointer may name.
struct WalletFixture {
    env: PostgresTestEnv,
    first: String,
    second: String,
}

impl WalletFixture {
    async fn setup(slug: &str) -> Result<Self> {
        let env = PostgresTestEnv::setup(slug).await?;
        let fixture = Self {
            first: format!("{}_g1", env.schema_name),
            second: format!("{}_g2", env.schema_name),
            env,
        };
        fixture.reset().await?;
        Ok(fixture)
    }

    fn root(&self) -> &str {
        &self.env.schema_name
    }

    fn schemas(&self) -> [&str; 3] {
        [self.root(), &self.first, &self.second]
    }

    /// Replaces `{root}`, `{g1}`, and `{g2}`.
    fn render(&self, template: &str) -> String {
        template
            .replace("{root}", self.root())
            .replace("{g1}", &self.first)
            .replace("{g2}", &self.second)
    }

    async fn sql(&self, template: &str) -> Result<()> {
        self.env.execute_sql(&self.render(template)).await
    }

    async fn reset(&self) -> Result<()> {
        self.sql(
            "DROP SCHEMA IF EXISTS {root} CASCADE;
             DROP SCHEMA IF EXISTS {g1} CASCADE;
             DROP SCHEMA IF EXISTS {g2} CASCADE;",
        )
        .await
    }

    async fn point(&self, active: &str, staged: Option<&str>) -> Result<()> {
        let staged = staged.map_or_else(|| "NULL".to_owned(), |name| format!("'{name}'"));
        self.sql(&format!(
            "{POINTER_TABLE}
             INSERT INTO {{root}}.generation_pointer VALUES (1, '{active}', {staged});"
        ))
        .await
    }

    /// Provisions a generation as the owner does: the header row, and no
    /// control row.
    async fn provision(&self, generation: &str, header: (&str, &str, i32, i32)) -> Result<()> {
        let (identity, network, schema, floor) = header;
        self.sql(
            &(generation_tables(generation)
                + &format!(
                    "INSERT INTO {generation}.store_header \
                     VALUES (1, '{identity}', '{network}', {schema}, {floor});"
                )),
        )
        .await
    }

    async fn provision_wallet(&self, generation: &str, schema: i32, floor: i32) -> Result<()> {
        self.provision(generation, ("wallet", regtest_name(), schema, floor))
            .await
    }

    async fn mark(&self, generation: &str, build_state: i16) -> Result<()> {
        self.sql(&format!(
            "INSERT INTO {generation}.wallet_control VALUES (1, {build_state}, 0);"
        ))
        .await
    }

    /// A READY schema-1 first generation, the pointer naming the second as
    /// staged, and `staged_sql` run afterwards to create (or not) the staged
    /// one.
    async fn stage(&self, staged_sql: &str) -> Result<()> {
        self.reset().await?;
        let (first, second) = (self.first.clone(), self.second.clone());
        self.provision_wallet(&first, 1, 1).await?;
        self.mark(&first, READY).await?;
        self.point(&first, Some(&second)).await?;
        self.sql(staged_sql).await
    }

    /// Grants `role` everything inspection reads: the root and its pointer,
    /// and each existing generation's header and readiness record.
    async fn grant_inspection(&self, role: &str) -> Result<()> {
        self.sql(&format!(
            "GRANT USAGE ON SCHEMA {{root}}, {{g1}}, {{g2}} TO {role};
             GRANT SELECT ON {{root}}.generation_pointer,
                 {{g1}}.store_header, {{g1}}.wallet_control,
                 {{g2}}.store_header, {{g2}}.wallet_control TO {role};"
        ))
        .await
    }

    async fn fingerprint(&self) -> Result<String> {
        let mut fingerprint = String::new();
        for schema in self.schemas() {
            fingerprint += &schema_fingerprint(self.env.write_url.expose_secret(), schema).await?;
            fingerprint.push('\n');
        }
        Ok(fingerprint)
    }

    /// Inspects through both entry points and proves neither changed
    /// anything.
    async fn inspect(&self) -> Result<WalletStoreInspection> {
        let before = self.fingerprint().await?;
        let inspection = inspect_role(&self.env.read_pool_config()).await?;
        assert_eq!(
            self.fingerprint().await?,
            before,
            "inspection changed the store"
        );
        Ok(inspection)
    }

    async fn observe(&self) -> Result<StoreObservation> {
        Ok(self.inspect().await?.observation())
    }

    async fn cleanup(self) -> Result<()> {
        self.reset().await
    }
}

/// Inspects as the role behind `config` through both entry points.
async fn inspect_role(config: &PostgresPoolConfig) -> Result<WalletStoreInspection> {
    let inspection = inspect_wallet_store(config).await?;
    let probe = PostgresProbePool::new_async(config.clone()).await?;
    assert_eq!(probe.inspect_wallet_store().await?, inspection);
    Ok(inspection)
}

/// Requires both entry points to fail with `insufficient_privilege`, without
/// changing anything.
async fn assert_denied(
    fixture: &WalletFixture,
    config: &PostgresPoolConfig,
    case: &str,
) -> Result<()> {
    let before = fixture.fingerprint().await?;
    let probe = PostgresProbePool::new_async(config.clone()).await?;
    let direct = inspect_wallet_store(config).await;
    let pooled = probe.inspect_wallet_store().await;
    for outcome in [direct, pooled] {
        assert!(
            outcome
                .as_ref()
                .is_err_and(PostgresStoreError::is_insufficient_privilege),
            "{case}: {outcome:?}"
        );
    }
    assert_eq!(fixture.fingerprint().await?, before, "{case}");
    Ok(())
}

/// The schema name, slot, and observation inspection reports for one
/// generation.
fn report(generation: &ObservedGeneration) -> (&str, GenerationSlot, GenerationObservation) {
    (
        generation.schema_name(),
        generation.slot(),
        generation.observation(),
    )
}

#[tokio::test]
#[ignore = "requires ZINDER_TEST_POSTGRES_DATABASE_URL"]
async fn a_missing_or_empty_root_is_a_fresh_destination_only_the_owner_provisions() -> Result<()> {
    let fixture = WalletFixture::setup("winspect_empty").await?;
    let empty = StoreObservation::new(StoreContents::Empty);
    let missing = fixture.inspect().await?;
    assert_eq!(missing.observation(), empty);
    assert_eq!(missing.active_generation(), None);
    assert_eq!(missing.staged_generation(), None);
    fixture.sql("CREATE SCHEMA {root}").await?;
    assert_eq!(fixture.observe().await?, empty);

    let assessment = assess(wallet_schema_support(), &empty);
    assert_eq!(assessment.code(), Some(ReasonCode::StoreUninitialized));
    assert!(matches!(
        assessment.decision(),
        AdmissionDecision::Pending {
            actor: Actor::OwnerCommand,
            work: SchemaWork::Initialize(_),
        }
    ));
    assert_eq!(
        assessment.disposition(AdmissionRole::Writer),
        Disposition::Wait(ReasonCode::StoreUninitialized)
    );
    fixture.cleanup().await
}

#[tokio::test]
#[ignore = "requires ZINDER_TEST_POSTGRES_DATABASE_URL"]
async fn a_zero_x_wallet_schema_is_pre_baseline_until_any_v1_metadata_appears() -> Result<()> {
    let fixture = WalletFixture::setup("winspect_zero_x").await?;
    let ddl = render_wallet_schema_ddl(fixture.root(), "zero_x_canonical")?;
    fixture.env.execute_sql(&ddl).await?;
    let pre_baseline = fixture.observe().await?;
    assert_eq!(
        pre_baseline,
        StoreObservation::new(StoreContents::PreBaseline)
    );
    assert_eq!(
        rebuild_cause(&assess(wallet_schema_support(), &pre_baseline)),
        Some(RebuildCause::PreBaseline)
    );

    // A relation of any kind under the pointer's name is 1.x metadata, so
    // the same schema is no longer taken for the earlier layout.
    fixture
        .sql("CREATE VIEW {root}.generation_pointer AS SELECT 1 AS id")
        .await?;
    assert_eq!(
        fixture.observe().await?,
        StoreObservation::new(StoreContents::Unrecognized)
    );
    fixture.reset().await?;

    // The canonical inspection recognizes the pointer as 1.x metadata too.
    fixture
        .sql(
            "CREATE SCHEMA {root};
             CREATE TABLE {root}.store_metadata (
                 canonical_identity TEXT, schema_version INT4, network TEXT);",
        )
        .await?;
    let config = fixture.env.read_pool_config();
    assert_eq!(
        inspect_canonical_store(&config).await?,
        StoreObservation::new(StoreContents::PreBaseline)
    );
    fixture.point(&fixture.first, None).await?;
    let before = fixture.fingerprint().await?;
    let canonical = inspect_canonical_store(&config).await?;
    assert_eq!(fixture.fingerprint().await?, before);
    assert_eq!(
        canonical,
        StoreObservation::new(StoreContents::Unrecognized)
    );
    assert_eq!(
        rebuild_cause(&assess(canonical_schema_support(), &canonical)),
        Some(RebuildCause::Unrecognized)
    );
    fixture.cleanup().await
}

#[tokio::test]
#[ignore = "requires ZINDER_TEST_POSTGRES_DATABASE_URL"]
async fn every_role_assesses_one_pair_and_a_compatible_active_generation_keeps_serving()
-> Result<()> {
    let fixture = WalletFixture::setup("winspect_pair").await?;
    let (first, second) = (fixture.first.clone(), fixture.second.clone());
    fixture.provision_wallet(&first, 1, 1).await?;
    fixture.mark(&first, READY).await?;
    fixture.provision_wallet(&second, 2, 1).await?;
    fixture.point(&first, Some(&second)).await?;
    let (serving, rebuilding) = (wallet_header(1, 1)?, wallet_header(2, 1)?);

    // One snapshot names both generations, whatever role asks.
    let inspection = fixture.inspect().await?;
    assert_eq!(
        inspection.observation(),
        pair(ready(serving), Some(unfinished(rebuilding)))
    );
    assert_eq!(
        inspection.active_generation().map(report),
        Some((first.as_str(), GenerationSlot::Active, ready(serving)))
    );
    assert_eq!(
        inspection.staged_generation().map(report),
        Some((
            second.as_str(),
            GenerationSlot::Staged,
            unfinished(rebuilding)
        ))
    );

    // The baseline binary keeps serving the compatible active generation,
    // its writer included.
    assert_open_for_every_role(
        &assess(wallet_schema_support(), &inspection.observation()),
        "baseline",
    );

    // A schema-2 binary: its writer resumes the staged generation, its
    // readers wait on that writer, and its schema owner has no work and no
    // admission to the unfinished stage.
    // The writer performs the rebuild only once it has confirmed the
    // canonical store it reads.
    assert_eq!(Actor::DerivedWriter.command(), None);
    assert_writer_rebuilds_with_canonical_input(
        &support(2, 1)?,
        &inspection.observation(),
        rebuilding,
        "schema-2 binary",
    );

    // After the switch the pair holds only the new active generation.
    fixture
        .sql(&format!(
            "INSERT INTO {second}.wallet_control VALUES (1, {READY}, 0);
             UPDATE {{root}}.generation_pointer
                SET active_schema = '{second}', staged_schema = NULL;"
        ))
        .await?;
    let switched = fixture.inspect().await?;
    assert_eq!(switched.observation(), pair(ready(rebuilding), None));
    assert_eq!(
        switched.active_generation().map(report),
        Some((second.as_str(), GenerationSlot::Active, ready(rebuilding)))
    );
    assert_eq!(switched.staged_generation(), None);
    assert_open_for_every_role(&assess(support(2, 1)?, &switched.observation()), "switched");
    fixture.cleanup().await
}

#[tokio::test]
#[ignore = "requires ZINDER_TEST_POSTGRES_DATABASE_URL"]
async fn an_unfinished_first_generation_is_built_until_a_newer_stage_supersedes_it() -> Result<()> {
    let fixture = WalletFixture::setup("winspect_first").await?;
    let (first, second) = (fixture.first.clone(), fixture.second.clone());
    // The generation carries the real wallet layout beside the owner header.
    let ddl = render_wallet_schema_ddl(&first, "first_canonical")?;
    fixture.env.execute_sql(&ddl).await?;
    fixture
        .sql(&format!(
            "CREATE TABLE {first}.store_header (
                 identity TEXT, network TEXT, schema_version INT4, compat_floor INT4);
             INSERT INTO {first}.store_header VALUES ('wallet', '{}', 1, 1);",
            regtest_name()
        ))
        .await?;
    fixture.point(&first, None).await?;
    let (s1, s2) = (wallet_header(1, 1)?, wallet_header(2, 1)?);
    let first_population = pair(unfinished(s1), None);
    assert_eq!(fixture.observe().await?, first_population);
    assert_writer_rebuilds_with_canonical_input(
        &wallet_schema_support(),
        &first_population,
        s1,
        "first population",
    );

    // An unfinished S1 superseded by a staged S2: nothing serves S1, every
    // role waits on the schema-2 writer, and the superseded writer refuses
    // instead of finishing S1.
    fixture.provision_wallet(&second, 2, 1).await?;
    fixture
        .sql(&format!(
            "UPDATE {{root}}.generation_pointer SET staged_schema = '{second}'"
        ))
        .await?;
    let superseded = pair(unfinished(s1), Some(unfinished(s2)));
    assert_eq!(fixture.observe().await?, superseded);
    let unmet = RefusalReason::RebuildUnfinished {
        rebuild_schema: schema_version(2)?,
    };
    let older = assess(wallet_schema_support(), &superseded);
    assert_eq!(
        older.decision(),
        &AdmissionDecision::Blocked {
            actor: Actor::DerivedWriter,
            work: SchemaWork::RebuildDerived(s2),
            unmet: vec![unmet.clone()],
        }
    );
    assert_eq!(
        older.disposition(AdmissionRole::Writer),
        Disposition::Refuse(unmet)
    );
    assert_eq!(
        older.disposition(AdmissionRole::Reader),
        Disposition::Wait(ReasonCode::RebuildRequired)
    );
    let newer = assess(support(2, 1)?, &superseded);
    assert_writer_rebuilds_with_canonical_input(&support(2, 1)?, &superseded, s2, "superseded");
    // Neither binary's owner is admitted to an unfinished generation while
    // the rebuild is pending or blocked.
    for (case, assessment) in [("blocked", &older), ("pending", &newer)] {
        assert_eq!(
            assessment.disposition(AdmissionRole::SchemaOwner),
            Disposition::NoOwnerWork,
            "{case}"
        );
    }

    // A building row is still unfinished.
    fixture.reset().await?;
    fixture.point(&first, None).await?;
    fixture.provision_wallet(&first, 1, 1).await?;
    fixture.mark(&first, BUILDING).await?;
    assert_eq!(fixture.observe().await?, first_population);
    fixture.cleanup().await
}

#[tokio::test]
#[ignore = "requires ZINDER_TEST_POSTGRES_DATABASE_URL"]
async fn staged_floors_and_stale_stages_choose_the_next_actor() -> Result<()> {
    let fixture = WalletFixture::setup("winspect_floors").await?;
    let regtest = regtest_name();
    let staged = |schema: i32, floor: i32| {
        generation_tables("{g2}")
            + &format!(
                "INSERT INTO {{g2}}.store_header VALUES (1, 'wallet', '{regtest}', {schema}, {floor});"
            )
    };

    // A higher staged floor: the schema-2 writer is blocked while F admits
    // it, and refused once it does not. The baseline keeps serving.
    fixture.stage(&staged(3, 2)).await?;
    let blocked = assess(support(2, 1)?, &fixture.observe().await?);
    assert!(matches!(
        blocked.decision(),
        AdmissionDecision::Blocked {
            actor: Actor::DerivedWriter,
            work: SchemaWork::RebuildDerived(target),
            ..
        } if *target == wallet_header(3, 2)?
    ));
    assert_eq!(
        blocked.disposition(AdmissionRole::Reader),
        Disposition::Wait(ReasonCode::RebuildRequired)
    );
    assert_eq!(
        blocked.disposition(AdmissionRole::SchemaOwner),
        Disposition::NoOwnerWork
    );
    fixture.stage(&staged(3, 3)).await?;
    let observation = fixture.observe().await?;
    assert_refused_for_every_role(
        &assess(support(2, 1)?, &observation),
        &RefusalReason::StoreNewerThanBinary {
            minimum_schema: schema_version(3)?,
        },
        "staged floor above the binary",
    );
    assert_open_for_every_role(&assess(wallet_schema_support(), &observation), "baseline");

    // A staged generation older than the binary is never resumed: the
    // owner prepares one at the binary's header, and readers wait.
    fixture.stage(&staged(2, 1)).await?;
    let stale = assess(support(3, 1)?, &fixture.observe().await?);
    assert_eq!(
        stale.decision(),
        &AdmissionDecision::Pending {
            actor: Actor::OwnerCommand,
            work: SchemaWork::PrepareRebuild(wallet_header(3, 1)?),
        }
    );
    assert_eq!(
        stale.disposition(AdmissionRole::Reader),
        Disposition::Wait(ReasonCode::RebuildRequired)
    );

    fixture.cleanup().await
}

/// A stage at the READY active schema is an interrupted replacement.
///
/// A newer binary treats it as stale without observing the trigger or
/// request that started it, and the baseline keeps serving. Beside an
/// active generation that is not READY, the same stage is refused as not
/// newer.
#[tokio::test]
#[ignore = "requires ZINDER_TEST_POSTGRES_DATABASE_URL"]
async fn a_same_schema_stage_is_stale_only_beside_a_ready_generation() -> Result<()> {
    let fixture = WalletFixture::setup("winspect_same_schema").await?;
    let regtest = regtest_name();
    fixture.stage(&generation_sql("{g2}", regtest)).await?;
    let interrupted = fixture.observe().await?;
    assert_eq!(
        interrupted,
        pair(
            ready(wallet_header(1, 1)?),
            Some(unfinished(wallet_header(1, 1)?))
        )
    );
    let replaced = assess(support(2, 1)?, &interrupted);
    assert_eq!(
        replaced.decision(),
        &AdmissionDecision::Pending {
            actor: Actor::OwnerCommand,
            work: SchemaWork::PrepareRebuild(wallet_header(2, 1)?),
        }
    );
    assert_eq!(
        replaced.disposition(AdmissionRole::Reader),
        Disposition::Wait(ReasonCode::RebuildRequired)
    );
    assert_open_for_every_role(
        &assess(wallet_schema_support(), &interrupted),
        "interrupted",
    );

    fixture.reset().await?;
    let (first, second) = (fixture.first.clone(), fixture.second.clone());
    fixture.provision_wallet(&first, 1, 1).await?;
    fixture.mark(&first, BUILDING).await?;
    fixture.point(&first, Some(&second)).await?;
    fixture.sql(&generation_sql("{g2}", regtest)).await?;
    assert_refused_for_every_role(
        &assess(support(2, 1)?, &fixture.observe().await?),
        &RefusalReason::StagedGenerationUnusable {
            cause: RebuildCause::StagedNotNewer,
        },
        "same-schema stage beside an unfinished active generation",
    );
    fixture.cleanup().await
}

#[tokio::test]
#[ignore = "requires ZINDER_TEST_POSTGRES_DATABASE_URL"]
async fn only_the_data_actor_is_held_to_measured_inputs_and_space() -> Result<()> {
    let fixture = WalletFixture::setup("winspect_actor").await?;
    fixture
        .stage(&generation_sql_at("{g2}", regtest_name(), 2))
        .await?;
    let observation = fixture.observe().await?;
    let requirements = RebuildRequirements::new()
        .with_space_bytes(Estimate::AtMost(4096))
        .requiring(RequiredInput::Node);
    let with_requirements = |schema| -> Result<SchemaSupport> {
        support(schema, 1)?
            .with_rebuild_requirements(requirements.clone())
            .ok_or_else(|| eyre!("a wallet store is derived"))
    };
    let context = |schema| -> Result<AdmissionContext> {
        Ok(AdmissionContext::new(with_requirements(schema)?, NETWORK)
            .with_owner_job()
            .with_free_bytes(1024)
            .with_available_inputs([RequiredInput::CanonicalStore]))
    };

    // The schema-2 writer would build the staged generation, but has neither
    // the node nor the space: it refuses, and everyone else waits on it.
    let rebuilding = wallet_header(2, 1)?;
    let missing_node = RefusalReason::UpgradeInputMissing {
        missing: vec![RequiredInput::Node],
    };
    let short = context(2)?.assess(observation);
    assert_eq!(
        short.decision(),
        &AdmissionDecision::Blocked {
            actor: Actor::DerivedWriter,
            work: SchemaWork::RebuildDerived(rebuilding),
            unmet: vec![
                missing_node.clone(),
                RefusalReason::InsufficientSpace {
                    required_bytes: 4096,
                    available_bytes: 1024,
                },
            ],
        }
    );
    assert_eq!(
        short.disposition(AdmissionRole::Writer),
        Disposition::Refuse(missing_node)
    );
    assert_eq!(
        short.disposition(AdmissionRole::Reader),
        Disposition::Wait(ReasonCode::RebuildRequired)
    );

    // The owner job's work is never held to the writer's prerequisites.
    let replacement = context(3)?.assess(observation);
    assert_eq!(
        replacement.decision(),
        &AdmissionDecision::Pending {
            actor: Actor::OwnerJob,
            work: SchemaWork::PrepareRebuild(wallet_header(3, 1)?),
        }
    );
    assert_eq!(
        replacement.disposition(AdmissionRole::SchemaOwner),
        Disposition::Perform(SchemaWork::PrepareRebuild(wallet_header(3, 1)?))
    );

    // The baseline readers keep serving whatever the writer lacks.
    let baseline = AdmissionContext::new(
        wallet_schema_support()
            .with_rebuild_requirements(requirements.clone())
            .ok_or_else(|| eyre!("a wallet store is derived"))?,
        NETWORK,
    )
    .with_free_bytes(0)
    .with_available_inputs([]);
    assert_open_for_every_role(&baseline.assess(observation), "baseline");
    fixture.cleanup().await
}

/// Unrelated columns a stored generation expression fills on every table
/// inspection reads, which it never reads.
const STORED_ADDITIONS: &str = "
    ALTER TABLE {root}.generation_pointer
        ADD COLUMN note TEXT GENERATED ALWAYS AS (upper(active_schema)) STORED;
    ALTER TABLE {g1}.store_header
        ADD COLUMN note TEXT GENERATED ALWAYS AS (upper(identity)) STORED;
    ALTER TABLE {g1}.wallet_control
        ADD COLUMN note INT4 GENERATED ALWAYS AS (build_state + 1) STORED;
    ALTER TABLE {g2}.store_header
        ADD COLUMN note TEXT GENERATED ALWAYS AS (upper(identity)) STORED;
    ALTER TABLE {g2}.wallet_control
        ADD COLUMN note INT4 GENERATED ALWAYS AS (build_state + 1) STORED;";

/// Unrelated PostgreSQL 18 virtual columns on every table inspection reads,
/// each dividing by zero whenever a statement computes it.
const VIRTUAL_TRAPS: &str = "
    ALTER TABLE {root}.generation_pointer
        ADD COLUMN trap INT4 GENERATED ALWAYS AS (1 / (id - id)) VIRTUAL;
    ALTER TABLE {g1}.store_header
        ADD COLUMN trap INT4 GENERATED ALWAYS AS (1 / (id - id)) VIRTUAL;
    ALTER TABLE {g1}.wallet_control
        ADD COLUMN trap INT4 GENERATED ALWAYS AS (1 / (id - id)) VIRTUAL;
    ALTER TABLE {g2}.store_header
        ADD COLUMN trap INT4 GENERATED ALWAYS AS (1 / (id - id)) VIRTUAL;
    ALTER TABLE {g2}.wallet_control
        ADD COLUMN trap INT4 GENERATED ALWAYS AS (1 / (id - id)) VIRTUAL;";

#[tokio::test]
#[ignore = "requires ZINDER_TEST_POSTGRES_DATABASE_URL"]
async fn a_read_wallet_column_must_be_stored_and_other_columns_may_be_computed() -> Result<()> {
    let fixture = WalletFixture::setup("winspect_generated").await?;
    let virtual_columns = count_as(
        &fixture.env.write_pool_config(),
        "SELECT current_setting('server_version_num')::int8",
    )
    .await?
        >= 180_000;
    let (h1, h2) = (wallet_header(1, 1)?, wallet_header(2, 1)?);
    // A READY active generation beside a stage with no readiness row, so
    // inspection reads a pointer, two headers, a readiness row, and an empty
    // readiness table.
    let serving = pair(ready(h1), Some(unfinished(h2)));
    let mut cases = vec![("stored additions", STORED_ADDITIONS.to_owned(), serving)];
    // PostgreSQL 18 computes a virtual column on every read, so only a column
    // inspection never reads may be one, and none of those is computed.
    if virtual_columns {
        cases.extend([
            ("virtual additions", VIRTUAL_TRAPS.to_owned(), serving),
            (
                "virtual pointer column",
                "ALTER TABLE {root}.generation_pointer DROP COLUMN staged_schema,
                     ADD COLUMN staged_schema TEXT
                         GENERATED ALWAYS AS (CASE WHEN id = 1 THEN '{g2}' END) VIRTUAL;"
                    .to_owned(),
                StoreObservation::new(StoreContents::Unrecognized),
            ),
            (
                "virtual active header column",
                "ALTER TABLE {g1}.store_header DROP COLUMN identity,
                     ADD COLUMN identity TEXT
                         GENERATED ALWAYS AS (CASE WHEN id = 1 THEN 'wallet' END) VIRTUAL;"
                    .to_owned(),
                pair(UNRECOGNIZED, Some(unfinished(h2))),
            ),
            (
                "virtual staged readiness column",
                "ALTER TABLE {g2}.wallet_control DROP COLUMN build_state,
                     ADD COLUMN build_state SMALLINT
                         GENERATED ALWAYS AS ((id * 0 + 2)::SMALLINT) VIRTUAL;"
                    .to_owned(),
                pair(
                    ready(h1),
                    Some(ready(h2).with_rebuild(RebuildState::Unreadable)),
                ),
            ),
        ]);
    }
    for (case, columns, expected) in cases {
        fixture
            .stage(&generation_sql_at("{g2}", regtest_name(), 2))
            .await?;
        fixture.sql(&columns).await?;
        // The fixture's fingerprint forms every row, which computes a trap,
        // so these cases inspect without it.
        let inspection = inspect_role(&fixture.env.read_pool_config()).await?;
        assert_eq!(inspection.observation(), expected, "{case}");
    }
    fixture.cleanup().await
}

/// One damaged or incomplete location and what inspection reports.
struct DamagedCase {
    name: &'static str,
    setup: String,
    expected: StoreObservation,
    /// Whether the report still names the active generation schema.
    names_generation: bool,
}

/// A baseline regtest wallet header row for `schema`.
fn header_row(schema: &str, regtest: &str) -> String {
    format!("INSERT INTO {schema}.store_header VALUES (1, 'wallet', '{regtest}', 1, 1);")
}

/// A provisioned generation without a control row.
fn generation_sql(schema: &str, regtest: &str) -> String {
    generation_sql_at(schema, regtest, 1)
}

/// A provisioned generation at `version` with floor 1, without a control
/// row.
fn generation_sql_at(schema: &str, regtest: &str, version: i32) -> String {
    generation_tables(schema)
        + &format!(
            "INSERT INTO {schema}.store_header VALUES (1, 'wallet', '{regtest}', {version}, 1);"
        )
}

/// The pointer table holding the given rows.
fn pointer_sql(rows: &str) -> String {
    format!("{POINTER_TABLE} INSERT INTO {{root}}.generation_pointer VALUES {rows};")
}

fn generation_cases(regtest: &str) -> Result<Vec<DamagedCase>> {
    let (header, generation, pointer) = (
        |schema: &str| header_row(schema, regtest),
        |schema: &str| generation_sql(schema, regtest),
        pointer_sql,
    );
    let only = |active| pair(active, None);
    let case = |name, setup: String, expected| DamagedCase {
        name,
        setup,
        expected,
        names_generation: true,
    };
    Ok(vec![
        case(
            "missing generation schema",
            pointer("(1, '{g1}', NULL)"),
            only(MISSING),
        ),
        case(
            "empty generation schema",
            pointer("(1, '{g1}', NULL)") + "CREATE SCHEMA {g1};",
            only(MISSING),
        ),
        case(
            "generation without a header relation",
            pointer("(1, '{g1}', NULL)")
                + "CREATE SCHEMA {g1}; CREATE TABLE {g1}.wallet_control (id SMALLINT, build_state SMALLINT);",
            only(MISSING_BESIDE_READINESS),
        ),
        case(
            "generation without a header relation beside a ledger",
            pointer("(1, '{g1}', NULL)")
                + "CREATE SCHEMA {g1}; CREATE TABLE {g1}.schema_migrations (from_schema INT4);",
            only(MISSING.with_journal(JournalState::Unreadable)),
        ),
        case(
            "unfinished active beside a missing staged generation",
            pointer("(1, '{g1}', '{g2}')") + &generation("{g1}"),
            pair(unfinished(wallet_header(1, 1)?), Some(MISSING)),
        ),
        case(
            "duplicate header rows",
            pointer("(1, '{g1}', NULL)") + &generation("{g1}") + &header("{g1}"),
            only(UNRECOGNIZED),
        ),
        case(
            "header view",
            pointer("(1, '{g1}', NULL)")
                + "CREATE SCHEMA {g1}; CREATE VIEW {g1}.store_header AS SELECT 1 AS id;",
            only(UNRECOGNIZED),
        ),
        case(
            "partitioned header",
            pointer("(1, '{g1}', NULL)")
                + "CREATE SCHEMA {g1}; CREATE TABLE {g1}.store_header (
                       id SMALLINT, identity TEXT, network TEXT,
                       schema_version INT4, compat_floor INT4) PARTITION BY LIST (id);",
            only(UNRECOGNIZED),
        ),
    ])
}

/// Correctly shaped generation header tables whose row is absent or
/// defective. Inspection never reads the readiness table beside them.
fn header_row_cases(regtest: &str) -> Vec<DamagedCase> {
    let pointer = pointer_sql;
    let only = |active| pair(active, None);
    let case = |name, setup: String, expected| DamagedCase {
        name,
        setup,
        expected,
        names_generation: true,
    };
    vec![
        // The owner creates the frozen header table only to hold its row,
        // so a correctly shaped table without one is a missing header, while
        // two rows cannot name a single store.
        case(
            "header without rows",
            pointer("(1, '{g1}', NULL)") + &generation_tables("{g1}"),
            only(MISSING_BESIDE_READINESS),
        ),
        case(
            "header without rows beside a readiness row",
            pointer("(1, '{g1}', NULL)")
                + &generation_tables("{g1}")
                + "INSERT INTO {g1}.wallet_control VALUES (1, 2, 0);",
            only(MISSING_BESIDE_READINESS),
        ),
        case(
            "malformed header",
            pointer("(1, '{g1}', NULL)")
                + &generation_tables("{g1}")
                + "INSERT INTO {g1}.store_header VALUES (1, 'wallet', 'nowhere', 1, 1);",
            only(defective("wallet", "nowhere", 1, 1)),
        ),
        case(
            "header row of nulls",
            pointer("(1, '{g1}', NULL)")
                + &generation_tables("{g1}")
                + "INSERT INTO {g1}.store_header VALUES (1, NULL, NULL, NULL, NULL);",
            only(defective("", "", 0, 0)),
        ),
        case(
            "wallet header at schema 0",
            pointer("(1, '{g1}', NULL)")
                + &generation_tables("{g1}")
                + &format!(
                    "INSERT INTO {{g1}}.store_header VALUES (1, 'wallet', '{regtest}', 0, 1);
                     INSERT INTO {{g1}}.wallet_control VALUES (1, 2, 0);"
                ),
            only(defective("wallet", regtest, 0, 1)),
        ),
    ]
}

fn pointer_cases(regtest: &str) -> Vec<DamagedCase> {
    let (generation, pointer) = (|schema: &str| generation_sql(schema, regtest), pointer_sql);
    let case = |name, setup: String| DamagedCase {
        name,
        setup,
        expected: StoreObservation::new(StoreContents::Unrecognized),
        names_generation: false,
    };
    vec![
        case(
            "pointer without rows",
            POINTER_TABLE.to_owned() + &generation("{g1}"),
        ),
        case(
            "duplicate pointer rows",
            pointer("(1, '{g1}', NULL), (1, '{g1}', NULL)") + &generation("{g1}"),
        ),
        case(
            "pointer without an active generation",
            pointer("(1, NULL, NULL)"),
        ),
        case("pointer naming the root", pointer("(1, '{root}', NULL)")),
        case(
            "pointer naming one generation twice",
            pointer("(1, '{g1}', '{g1}')") + &generation("{g1}"),
        ),
        case(
            "pointer naming an invalid schema",
            pointer("(1, 'Bad Name', NULL)"),
        ),
        case(
            "pointer naming a system schema",
            pointer("(1, 'pg_catalog', NULL)"),
        ),
        case(
            "pointer view",
            format!(
                "CREATE SCHEMA {{root}}; CREATE VIEW {{root}}.generation_pointer AS \
                 SELECT 1::SMALLINT AS id, '{{g1}}'::TEXT AS active_schema, \
                 NULL::TEXT AS staged_schema, {NULL_REQUEST_COLUMNS};"
            ) + &generation("{g1}"),
        ),
        case(
            "pointer inherited by another table",
            pointer("(1, '{g1}', NULL)")
                + &generation("{g1}")
                + "CREATE TABLE {root}.pointer_child () INHERITS ({root}.generation_pointer);",
        ),
        case(
            "pointer without its staged column",
            format!(
                "CREATE SCHEMA {{root}}; CREATE TABLE {{root}}.generation_pointer \
                 (id SMALLINT, active_schema TEXT, {REQUEST_COLUMNS}); \
                 INSERT INTO {{root}}.generation_pointer (id, active_schema) VALUES (1, '{{g1}}');"
            ) + &generation("{g1}"),
        ),
        case(
            "pointer without a request column",
            pointer("(1, '{g1}', NULL)")
                + &generation("{g1}")
                + "ALTER TABLE {root}.generation_pointer DROP COLUMN request_reason_detail;",
        ),
        case(
            "pointer with a text request schema",
            pointer("(1, '{g1}', NULL)")
                + &generation("{g1}")
                + "ALTER TABLE {root}.generation_pointer \
                   ALTER COLUMN request_schema_version TYPE TEXT;",
        ),
        case(
            "pointer with a bigint request floor",
            pointer("(1, '{g1}', NULL)")
                + &generation("{g1}")
                + "ALTER TABLE {root}.generation_pointer \
                   ALTER COLUMN request_compat_floor TYPE INT8;",
        ),
    ]
}

fn root_cases(regtest: &str) -> Vec<DamagedCase> {
    let (header, generation, pointer) = (
        |schema: &str| header_row(schema, regtest),
        |schema: &str| generation_sql(schema, regtest),
        pointer_sql,
    );
    let case = |name, setup: String| DamagedCase {
        name,
        setup,
        expected: StoreObservation::new(StoreContents::Unrecognized),
        names_generation: false,
    };
    vec![
        case(
            "root with both a pointer and a header",
            pointer("(1, '{g1}', NULL)")
                + &generation("{g1}")
                + "CREATE TABLE {root}.store_header (identity TEXT);",
        ),
        case(
            "wallet header without a pointer",
            generation_tables("{root}") + &header("{root}"),
        ),
        case(
            "ledger without a header or pointer",
            "CREATE SCHEMA {root}; CREATE TABLE {root}.schema_migrations (from_schema INT4);"
                .to_owned(),
        ),
        // As in canonical inspection, a ledger with the owner's frozen shape
        // is a 1.x store missing its header, and is never read behind it.
        DamagedCase {
            name: "shaped ledger without a header or pointer",
            setup: "CREATE SCHEMA {root}; CREATE TABLE {root}.schema_migrations (
                        from_schema INT4, to_schema INT4, compat_floor INT4,
                        step_checksum BYTEA, step_compatibility TEXT,
                        completed_units INT8, total_units INT8, finished_at TIMESTAMPTZ);
                    INSERT INTO {root}.schema_migrations
                        VALUES (1, 2, 1, NULL, 'blocking', NULL, NULL, NULL);"
                .to_owned(),
            expected: StoreObservation::new(StoreContents::InvalidHeader {
                defect: HeaderDefect::MissingHeader,
            })
            .with_journal(JournalState::Unreadable),
            names_generation: false,
        },
    ]
}

fn readiness_cases(regtest: &str) -> Result<Vec<DamagedCase>> {
    let (generation, pointer) = (|schema: &str| generation_sql(schema, regtest), pointer_sql);
    let unreadable = pair(
        ready(wallet_header(1, 1)?).with_rebuild(RebuildState::Unreadable),
        None,
    );
    let case = |name, setup: String| DamagedCase {
        name,
        setup,
        expected: unreadable,
        names_generation: true,
    };
    Ok(vec![
        case(
            "generation without a readiness table",
            pointer("(1, '{g1}', NULL)") + &generation("{g1}") + "DROP TABLE {g1}.wallet_control;",
        ),
        case(
            "readiness view",
            pointer("(1, '{g1}', NULL)")
                + &generation("{g1}")
                + "DROP TABLE {g1}.wallet_control;
                   CREATE VIEW {g1}.wallet_control AS
                     SELECT 1::SMALLINT AS id, 2::SMALLINT AS build_state;",
        ),
        case(
            "unknown build state",
            pointer("(1, '{g1}', NULL)")
                + &generation("{g1}")
                + "INSERT INTO {g1}.wallet_control VALUES (1, 7, 0);",
        ),
        case(
            "duplicate readiness rows",
            pointer("(1, '{g1}', NULL)")
                + &generation("{g1}")
                + "INSERT INTO {g1}.wallet_control VALUES (1, 1, 0), (1, 2, 0);",
        ),
    ])
}

#[tokio::test]
#[ignore = "requires ZINDER_TEST_POSTGRES_DATABASE_URL"]
async fn missing_generations_and_damaged_metadata_are_never_fresh() -> Result<()> {
    let fixture = WalletFixture::setup("winspect_damaged").await?;
    let regtest = regtest_name();
    let mut cases = generation_cases(regtest)?;
    cases.extend(header_row_cases(regtest));
    cases.extend(pointer_cases(regtest));
    cases.extend(root_cases(regtest));
    cases.extend(readiness_cases(regtest)?);
    for case in cases {
        fixture.reset().await?;
        fixture.sql(&case.setup).await?;
        let inspection = fixture.inspect().await?;
        assert_eq!(inspection.observation(), case.expected, "{}", case.name);
        assert_eq!(
            inspection.active_generation().is_some(),
            case.names_generation,
            "{}",
            case.name
        );
        let assessment = assess(wallet_schema_support(), &inspection.observation());
        assert_eq!(
            assessment.code(),
            Some(ReasonCode::RebuildRequired),
            "{}",
            case.name
        );
        for role in ROLES {
            assert!(
                matches!(assessment.disposition(role), Disposition::Refuse(_)),
                "{} {role:?}",
                case.name
            );
        }
    }
    fixture.cleanup().await
}

/// Staged generations no writer may build on, what inspection reports for
/// each, and the cause the decision refuses it with once it depends on it.
fn damaged_stage_cases() -> Result<Vec<(&'static str, String, GenerationObservation, RebuildCause)>>
{
    let regtest = regtest_name();
    let staged = generation_sql_at("{g2}", regtest, 2);
    let rebuilding = wallet_header(2, 1)?;
    Ok(vec![
        (
            "missing staged generation",
            String::new(),
            MISSING,
            RebuildCause::InvalidHeader {
                defect: HeaderDefect::MissingHeader,
            },
        ),
        (
            "staged header without rows",
            generation_tables("{g2}"),
            MISSING_BESIDE_READINESS,
            RebuildCause::InvalidHeader {
                defect: HeaderDefect::MissingHeader,
            },
        ),
        (
            "defective staged header",
            generation_tables("{g2}")
                + &format!(
                    "INSERT INTO {{g2}}.store_header VALUES (1, 'wallet', '{regtest}', 2, 0);"
                ),
            defective("wallet", regtest, 2, 0),
            RebuildCause::InvalidHeader {
                defect: header_defect(defective("wallet", regtest, 2, 0))?,
            },
        ),
        (
            "ready staged generation",
            format!("{staged} INSERT INTO {{g2}}.wallet_control VALUES (1, {READY}, 0);"),
            ready(rebuilding),
            RebuildCause::ReadyStagedGeneration,
        ),
        (
            "ledger-tainted staged generation",
            format!("{staged} CREATE TABLE {{g2}}.schema_migrations (from_schema INT4);"),
            unfinished(rebuilding).with_journal(JournalState::Unreadable),
            RebuildCause::UnexpectedJournal,
        ),
        (
            "staged generation without a readiness table",
            format!("{staged} DROP TABLE {{g2}}.wallet_control;"),
            ready(rebuilding).with_rebuild(RebuildState::Unreadable),
            RebuildCause::UnreadableReadiness,
        ),
        (
            "contradictory staged readiness",
            format!(
                "{staged} INSERT INTO {{g2}}.wallet_control VALUES (1, {BUILDING}, 0), (1, {READY}, 0);"
            ),
            ready(rebuilding).with_rebuild(RebuildState::Unreadable),
            RebuildCause::UnreadableReadiness,
        ),
        (
            "duplicate staged header",
            format!("{staged} {}", header_row("{g2}", regtest)),
            UNRECOGNIZED,
            RebuildCause::Unrecognized,
        ),
        (
            "staged generation holding a pointer",
            format!(
                "{staged} CREATE TABLE {{g2}}.generation_pointer \
                 (id SMALLINT, active_schema TEXT, staged_schema TEXT, {REQUEST_COLUMNS});"
            ),
            UNRECOGNIZED,
            RebuildCause::Unrecognized,
        ),
    ])
}

#[tokio::test]
#[ignore = "requires ZINDER_TEST_POSTGRES_DATABASE_URL"]
async fn a_damaged_stage_refuses_only_the_binaries_whose_decision_depends_on_it() -> Result<()> {
    let fixture = WalletFixture::setup("winspect_damaged_stage").await?;
    let active = ready(wallet_header(1, 1)?);
    for (name, setup, staged, cause) in damaged_stage_cases()? {
        fixture.stage(&setup).await?;
        let inspection = fixture.inspect().await?;
        assert_eq!(
            inspection.observation(),
            pair(active, Some(staged)),
            "{name}"
        );
        assert_eq!(
            inspection.staged_generation().map(report),
            Some((fixture.second.as_str(), GenerationSlot::Staged, staged)),
            "{name}"
        );
        // The compatible active generation keeps serving every role.
        assert_open_for_every_role(
            &assess(wallet_schema_support(), &inspection.observation()),
            name,
        );
        // A binary that needs the stage refuses everywhere, readers
        // included, until the owner retires it.
        assert_refused_for_every_role(
            &assess(support(2, 1)?, &inspection.observation()),
            &RefusalReason::StagedGenerationUnusable { cause },
            name,
        );
    }
    fixture.cleanup().await
}

#[tokio::test]
#[ignore = "requires ZINDER_TEST_POSTGRES_DATABASE_URL"]
async fn identity_network_and_readiness_keep_their_refusal_order() -> Result<()> {
    let fixture = WalletFixture::setup("winspect_order").await?;
    let first = fixture.first.clone();
    // A foreign generation is never read as a wallet readiness record.
    fixture.point(&first, None).await?;
    fixture
        .provision(&first, ("canonical", regtest_name(), 1, 1))
        .await?;
    fixture.sql("DROP TABLE {g1}.wallet_control").await?;
    let foreign = fixture.observe().await?;
    let canonical = header(StoreIdentity::Canonical, NETWORK, 1)?;
    assert_eq!(foreign, pair(ready(canonical), None));
    assert_eq!(
        refusal(&foreign),
        Some(RefusalReason::StoreIdentityMismatch {
            found: StoreIdentity::Canonical
        })
    );

    // The network is checked before an unreadable readiness record.
    fixture.reset().await?;
    fixture.point(&first, None).await?;
    fixture
        .provision(&first, ("wallet", testnet_name(), 1, 1))
        .await?;
    fixture.mark(&first, 9).await?;
    let wrong_network = fixture.observe().await?;
    let testnet = header(StoreIdentity::Wallet, Network::ZcashTestnet, 1)?;
    assert_eq!(
        wrong_network,
        pair(ready(testnet).with_rebuild(RebuildState::Unreadable), None)
    );
    assert_eq!(
        refusal(&wrong_network),
        Some(RefusalReason::ChainEpochNetworkMismatch {
            found: Network::ZcashTestnet
        })
    );

    // An unreadable readiness record is refused before the floor.
    fixture.reset().await?;
    fixture.point(&first, None).await?;
    fixture.provision_wallet(&first, 3, 2).await?;
    fixture.mark(&first, 9).await?;
    assert_eq!(
        refusal(&fixture.observe().await?),
        Some(RefusalReason::RebuildRequired {
            cause: RebuildCause::UnreadableReadiness
        })
    );
    fixture.sql("TRUNCATE {g1}.wallet_control").await?;
    fixture.mark(&first, READY).await?;
    assert_eq!(
        refusal(&fixture.observe().await?),
        Some(RefusalReason::StoreNewerThanBinary {
            minimum_schema: schema_version(2)?
        })
    );
    fixture.cleanup().await
}

/// Pairs where either generation names another lineage or network, and the
/// refusal every role gets, whatever the other generation holds.
fn foreign_pair_cases() -> Vec<(&'static str, String, RefusalReason)> {
    let (regtest, testnet) = (regtest_name(), testnet_name());
    let generation = |schema: &str, identity: &str, network: &str| {
        generation_tables(schema)
            + &format!(
                "INSERT INTO {schema}.store_header VALUES (1, '{identity}', '{network}', 1, 1);"
            )
    };
    let ready_row = format!("INSERT INTO {{g1}}.wallet_control VALUES (1, {READY}, 0);");
    let canonical = RefusalReason::StoreIdentityMismatch {
        found: StoreIdentity::Canonical,
    };
    let testnet_refusal = RefusalReason::ChainEpochNetworkMismatch {
        found: Network::ZcashTestnet,
    };
    vec![
        (
            "ready active, staged testnet",
            generation("{g1}", "wallet", regtest)
                + &ready_row
                + &generation("{g2}", "wallet", testnet),
            testnet_refusal.clone(),
        ),
        (
            "ready active, ready staged testnet",
            generation("{g1}", "wallet", regtest)
                + &ready_row
                + &generation("{g2}", "wallet", testnet)
                + &format!("INSERT INTO {{g2}}.wallet_control VALUES (1, {READY}, 0);"),
            testnet_refusal.clone(),
        ),
        (
            "ready active, staged canonical",
            generation("{g1}", "wallet", regtest)
                + &ready_row
                + &generation("{g2}", "canonical", regtest),
            canonical.clone(),
        ),
        (
            "testnet active before a canonical staged header",
            generation("{g1}", "wallet", testnet)
                + &ready_row
                + &generation("{g2}", "canonical", regtest),
            testnet_refusal.clone(),
        ),
        (
            "canonical active beside an identical canonical staged header",
            generation("{g1}", "canonical", regtest) + &generation("{g2}", "canonical", regtest),
            canonical.clone(),
        ),
        (
            "canonical active before a missing staged generation",
            generation("{g1}", "canonical", regtest),
            canonical,
        ),
        (
            "testnet active beside a wallet stage being rebuilt",
            generation("{g1}", "wallet", testnet)
                + &ready_row
                + &generation_sql_at("{g2}", regtest, 2),
            testnet_refusal,
        ),
    ]
}

/// [`foreign_pair_cases`] whose foreign header is defective: its schema is
/// 0, and the identity or network it names on its own still refuses every
/// role.
fn defective_foreign_pair_cases() -> Vec<(&'static str, String, RefusalReason)> {
    let (regtest, testnet) = (regtest_name(), testnet_name());
    let generation = |schema: &str, identity: &str, network: &str| {
        generation_tables(schema)
            + &format!(
                "INSERT INTO {schema}.store_header VALUES (1, '{identity}', '{network}', 1, 1);"
            )
    };
    let defective_generation = |schema: &str, identity: &str, network: &str| {
        generation_tables(schema)
            + &format!(
                "INSERT INTO {schema}.store_header VALUES (1, '{identity}', '{network}', 0, 1);"
            )
    };
    let ready_row = format!("INSERT INTO {{g1}}.wallet_control VALUES (1, {READY}, 0);");
    let canonical = RefusalReason::StoreIdentityMismatch {
        found: StoreIdentity::Canonical,
    };
    let testnet_refusal = RefusalReason::ChainEpochNetworkMismatch {
        found: Network::ZcashTestnet,
    };
    vec![
        // A defective header's recognized identity and network are checked
        // like a valid header's, in either slot, before any defect and
        // before a READY active generation that would serve.
        (
            "ready active, defective testnet staged",
            generation("{g1}", "wallet", regtest)
                + &ready_row
                + &defective_generation("{g2}", "wallet", testnet),
            testnet_refusal.clone(),
        ),
        (
            "ready active, ready defective canonical staged",
            generation("{g1}", "wallet", regtest)
                + &ready_row
                + &defective_generation("{g2}", "canonical", regtest)
                + &format!("INSERT INTO {{g2}}.wallet_control VALUES (1, {READY}, 0);"),
            canonical.clone(),
        ),
        (
            "defective canonical active beside a wallet stage",
            defective_generation("{g1}", "canonical", regtest)
                + &ready_row
                + &generation_sql_at("{g2}", regtest, 2),
            canonical,
        ),
        (
            "defective testnet active beside a missing stage",
            defective_generation("{g1}", "wallet", testnet) + &ready_row,
            testnet_refusal,
        ),
    ]
}

/// The defect of a regtest wallet header with floor 0.
fn defective_defect(regtest: &str) -> HeaderDefect {
    header_defect(defective("wallet", regtest, 1, 0)).unwrap_or(HeaderDefect::MissingHeader)
}

/// Active generations a writer must never build beside, and the refusal
/// each one gets beside a staged generation being rebuilt.
fn untrusted_active_cases() -> Vec<(&'static str, String, RefusalReason)> {
    let regtest = regtest_name();
    let active = |extra: &str| generation_sql("{g1}", regtest) + extra;
    let ready_row = format!("INSERT INTO {{g1}}.wallet_control VALUES (1, {READY}, 0);");
    let rebuild = |cause| RefusalReason::RebuildRequired { cause };
    vec![
        (
            "missing active",
            String::new(),
            rebuild(RebuildCause::InvalidHeader {
                defect: HeaderDefect::MissingHeader,
            }),
        ),
        (
            "active header without rows",
            generation_tables("{g1}") + &ready_row,
            rebuild(RebuildCause::InvalidHeader {
                defect: HeaderDefect::MissingHeader,
            }),
        ),
        (
            "defective active header beside its READY row",
            generation_tables("{g1}")
                + &format!(
                    "INSERT INTO {{g1}}.store_header VALUES (1, 'wallet', '{regtest}', 1, 0);"
                )
                + &ready_row,
            rebuild(RebuildCause::InvalidHeader {
                defect: defective_defect(regtest),
            }),
        ),
        (
            "unreadable active readiness",
            active("INSERT INTO {g1}.wallet_control VALUES (1, 9, 0);"),
            rebuild(RebuildCause::UnreadableReadiness),
        ),
        (
            "ledger-tainted active",
            active(&format!(
                "{ready_row} CREATE TABLE {{g1}}.schema_migrations (from_schema INT4);"
            )),
            rebuild(RebuildCause::UnexpectedJournal),
        ),
        (
            "duplicate active header",
            active(&(ready_row.clone() + &header_row("{g1}", regtest))),
            rebuild(RebuildCause::Unrecognized),
        ),
        (
            "active generation holding a pointer",
            active(&format!(
                "{ready_row} CREATE VIEW {{g1}}.generation_pointer AS SELECT 1 AS id;"
            )),
            rebuild(RebuildCause::Unrecognized),
        ),
    ]
}

#[tokio::test]
#[ignore = "requires ZINDER_TEST_POSTGRES_DATABASE_URL"]
async fn a_foreign_or_untrusted_generation_on_either_side_refuses_every_role() -> Result<()> {
    let fixture = WalletFixture::setup("winspect_foreign_pair").await?;
    for (name, setup, expected) in foreign_pair_cases()
        .into_iter()
        .chain(defective_foreign_pair_cases())
    {
        fixture.reset().await?;
        fixture.point(&fixture.first, Some(&fixture.second)).await?;
        fixture.sql(&setup).await?;
        let observation = fixture.observe().await?;
        // No binary builds either generation beside a foreign one.
        for binary in [wallet_schema_support(), support(2, 1)?] {
            assert_refused_for_every_role(&assess(binary, &observation), &expected, name);
        }
    }
    for (name, setup, expected) in untrusted_active_cases() {
        fixture.reset().await?;
        fixture.point(&fixture.first, Some(&fixture.second)).await?;
        fixture.sql(&setup).await?;
        fixture.provision_wallet(&fixture.second, 2, 1).await?;
        let inspection = fixture.inspect().await?;
        assert_eq!(
            inspection.staged_generation().map(report),
            Some((
                fixture.second.as_str(),
                GenerationSlot::Staged,
                unfinished(wallet_header(2, 1)?)
            )),
            "{name}"
        );
        for binary in [wallet_schema_support(), support(2, 1)?] {
            assert_refused_for_every_role(
                &assess(binary, &inspection.observation()),
                &expected,
                name,
            );
        }
    }
    fixture.cleanup().await
}

#[tokio::test]
#[ignore = "requires ZINDER_TEST_POSTGRES_DATABASE_URL"]
async fn a_ledger_or_a_foreign_root_is_refused_before_any_wallet_work() -> Result<()> {
    let fixture = WalletFixture::setup("winspect_foreign").await?;
    let first = fixture.first.clone();
    // A ledger beside a derived store, in the root or the generation, is
    // reported and refused.
    for ledger in ["{root}", "{g1}"] {
        fixture.reset().await?;
        fixture.point(&first, None).await?;
        fixture.provision_wallet(&first, 1, 1).await?;
        fixture.mark(&first, READY).await?;
        fixture
            .sql(&format!(
                "CREATE TABLE {ledger}.schema_migrations (from_schema INT4);"
            ))
            .await?;
        let observation = fixture.observe().await?;
        assert_eq!(
            observation,
            pair(
                ready(wallet_header(1, 1)?).with_journal(JournalState::Unreadable),
                None
            )
        );
        assert_eq!(
            refusal(&observation),
            Some(RefusalReason::RebuildRequired {
                cause: RebuildCause::UnexpectedJournal
            })
        );
    }

    // A canonical schema configured as the wallet root names its identity.
    fixture.reset().await?;
    fixture.sql(&generation_tables("{root}")).await?;
    fixture
        .sql(&format!(
            "INSERT INTO {{root}}.store_header VALUES (1, 'canonical', '{}', 1, 1);",
            regtest_name()
        ))
        .await?;
    let canonical_root = fixture.inspect().await?;
    assert_eq!(canonical_root.active_generation(), None);
    assert_eq!(
        refusal(&canonical_root.observation()),
        Some(RefusalReason::StoreIdentityMismatch {
            found: StoreIdentity::Canonical
        })
    );
    fixture.cleanup().await
}

#[tokio::test]
#[ignore = "requires ZINDER_TEST_POSTGRES_DATABASE_URL"]
async fn every_existing_generation_needs_its_grants_and_a_missing_grant_is_an_error() -> Result<()>
{
    let fixture = WalletFixture::setup("winspect_grants").await?;
    fixture
        .stage(&generation_sql_at("{g2}", regtest_name(), 2))
        .await?;
    let (role, config) = create_login_role(&fixture.env, "wgrants").await?;
    let outcome = grant_cases(&fixture, &role, &config).await;
    let cleanup = fixture.reset().await;
    drop_role(&fixture.env, &role).await?;
    outcome?;
    cleanup
}

async fn grant_cases(
    fixture: &WalletFixture,
    role: &str,
    config: &PostgresPoolConfig,
) -> Result<()> {
    let active = ready(wallet_header(1, 1)?);
    fixture
        .sql(&format!(
            "GRANT USAGE ON SCHEMA {{root}}, {{g1}} TO {role};
             GRANT SELECT ON {{root}}.generation_pointer,
                 {{g1}}.store_header, {{g1}}.wallet_control TO {role};"
        ))
        .await?;
    // Every role reads the staged generation the pointer names, so a role
    // the owner has not granted it to cannot inspect.
    assert_denied(fixture, config, "staged generation not granted").await?;

    fixture.grant_inspection(role).await?;
    assert_eq!(
        inspect_role(config).await?.observation(),
        pair(active, Some(unfinished(wallet_header(2, 1)?)))
    );

    let revocations = [
        ("pointer", "SELECT ON {root}.generation_pointer"),
        ("root", "USAGE ON SCHEMA {root}"),
        ("active schema", "USAGE ON SCHEMA {g1}"),
        ("active header", "SELECT ON {g1}.store_header"),
        ("active readiness", "SELECT ON {g1}.wallet_control"),
        ("staged schema", "USAGE ON SCHEMA {g2}"),
        ("staged header", "SELECT ON {g2}.store_header"),
        ("staged readiness", "SELECT ON {g2}.wallet_control"),
    ];
    for (case, privilege) in revocations {
        fixture
            .sql(&format!("REVOKE {privilege} FROM {role}"))
            .await?;
        assert_denied(fixture, config, case).await?;
        fixture.sql(&format!("GRANT {privilege} TO {role}")).await?;
    }

    // Behind a missing or defective staged header inspection reads nothing
    // else, so it needs no grant on the readiness record there.
    fixture
        .sql(&format!(
            "REVOKE SELECT ON {{g2}}.wallet_control FROM {role};
             TRUNCATE {{g2}}.store_header;"
        ))
        .await?;
    assert_eq!(
        inspect_role(config).await?.observation(),
        pair(active, Some(MISSING_BESIDE_READINESS)),
        "missing staged header"
    );
    fixture
        .sql(&format!(
            "INSERT INTO {{g2}}.store_header VALUES (1, 'wallet', '{}', 2, 0);",
            regtest_name()
        ))
        .await?;
    assert_eq!(
        inspect_role(config).await?.observation(),
        pair(active, Some(defective("wallet", regtest_name(), 2, 0))),
        "defective staged header"
    );

    // A staged schema that does not exist has no grant to check: it stays a
    // missing header, and the compatible active generation keeps serving.
    fixture.sql("DROP SCHEMA {g2} CASCADE").await?;
    let missing = inspect_role(config).await?.observation();
    assert_eq!(missing, pair(active, Some(MISSING)));
    assert_open_for_every_role(&assess(wallet_schema_support(), &missing), "missing stage");
    Ok(())
}

/// A row-level security case.
///
/// It holds SQL that adds a row and a policy hiding it from the role, the
/// table to count, how many rows the role then sees, and what inspection
/// reports once the policy no longer applies.
struct RowSecurityCase {
    name: &'static str,
    hide: String,
    table: &'static str,
    visible: i64,
    expected: StoreObservation,
}

fn row_security_cases(regtest: &str) -> Result<Vec<RowSecurityCase>> {
    let (active, staged) = (wallet_header(1, 1)?, wallet_header(2, 1)?);
    let policy = |table: &str, using: &str| {
        format!(
            "ALTER TABLE {table} ENABLE ROW LEVEL SECURITY;
             CREATE POLICY hide ON {table} FOR SELECT USING ({using});"
        )
    };
    Ok(vec![
        RowSecurityCase {
            name: "duplicate pointer",
            hide: "INSERT INTO {root}.generation_pointer VALUES (2, '{g1}', NULL);".to_owned()
                + &policy("{root}.generation_pointer", "id = 1"),
            table: "{root}.generation_pointer",
            visible: 1,
            expected: StoreObservation::new(StoreContents::Unrecognized),
        },
        RowSecurityCase {
            name: "duplicate active header",
            hide: format!(
                "INSERT INTO {{g1}}.store_header VALUES (2, 'wallet', '{regtest}', 1, 1);"
            ) + &policy("{g1}.store_header", "id = 1"),
            table: "{g1}.store_header",
            visible: 1,
            expected: pair(UNRECOGNIZED, Some(unfinished(staged))),
        },
        RowSecurityCase {
            name: "duplicate staged header",
            hide: format!(
                "INSERT INTO {{g2}}.store_header VALUES (2, 'wallet', '{regtest}', 2, 1);"
            ) + &policy("{g2}.store_header", "id = 1"),
            table: "{g2}.store_header",
            visible: 1,
            expected: pair(ready(active), Some(UNRECOGNIZED)),
        },
        RowSecurityCase {
            name: "hidden active readiness",
            hide: policy("{g1}.wallet_control", &format!("build_state = {BUILDING}")),
            table: "{g1}.wallet_control",
            visible: 0,
            expected: pair(ready(active), Some(unfinished(staged))),
        },
        RowSecurityCase {
            name: "hidden staged readiness",
            hide: format!("INSERT INTO {{g2}}.wallet_control VALUES (1, {READY}, 0);")
                + &policy("{g2}.wallet_control", &format!("build_state = {BUILDING}")),
            table: "{g2}.wallet_control",
            visible: 0,
            expected: pair(ready(active), Some(ready(staged))),
        },
    ])
}

#[tokio::test]
#[ignore = "requires ZINDER_TEST_POSTGRES_DATABASE_URL"]
async fn row_security_that_would_hide_a_pointer_header_or_readiness_row_fails() -> Result<()> {
    let fixture = WalletFixture::setup("winspect_rls").await?;
    let (role, config) = create_login_role(&fixture.env, "wrls").await?;
    let outcome = async {
        for case in row_security_cases(regtest_name())? {
            fixture
                .stage(&generation_sql_at("{g2}", regtest_name(), 2))
                .await?;
            fixture.grant_inspection(&role).await?;
            fixture.sql(&case.hide).await?;
            let table = fixture.render(case.table);
            assert_eq!(
                count_as(&config, &format!("SELECT count(*) FROM {table}")).await?,
                case.visible,
                "{}",
                case.name
            );
            assert_denied(&fixture, &config, case.name).await?;
            fixture
                .sql(&format!(
                    "ALTER TABLE {} DISABLE ROW LEVEL SECURITY",
                    case.table
                ))
                .await?;
            assert_eq!(
                inspect_role(&config).await?.observation(),
                case.expected,
                "{}",
                case.name
            );
        }
        Ok::<_, eyre::Report>(())
    }
    .await;
    let cleanup = fixture.reset().await;
    drop_role(&fixture.env, &role).await?;
    outcome?;
    cleanup
}

#[tokio::test]
#[ignore = "requires ZINDER_TEST_POSTGRES_DATABASE_URL"]
async fn a_header_beside_a_generation_pointer_is_unrecognized_by_either_inspection() -> Result<()> {
    let fixture = WalletFixture::setup("winspect_colocated").await?;
    for identity in ["canonical", "wallet"] {
        fixture.reset().await?;
        fixture
            .sql(&format!(
                "{} INSERT INTO {{root}}.store_header VALUES (1, '{identity}', '{}', 1, 1);",
                generation_tables("{root}"),
                regtest_name()
            ))
            .await?;
        fixture.point(&fixture.first, None).await?;
        fixture.provision_wallet(&fixture.first, 1, 1).await?;
        fixture.mark(&fixture.first, READY).await?;
        let unrecognized = StoreObservation::new(StoreContents::Unrecognized);
        let config = fixture.env.read_pool_config();
        let before = fixture.fingerprint().await?;
        assert_eq!(
            inspect_canonical_store(&config).await?,
            unrecognized,
            "{identity}"
        );
        let probe = PostgresProbePool::new_async(config).await?;
        assert_eq!(
            probe.inspect_canonical_store().await?,
            unrecognized,
            "{identity}"
        );
        assert_eq!(fixture.fingerprint().await?, before, "{identity}");
        let inspection = fixture.inspect().await?;
        assert_eq!(inspection.observation(), unrecognized, "{identity}");
        assert_eq!(inspection.active_generation(), None, "{identity}");
    }
    fixture.cleanup().await
}

#[tokio::test]
#[ignore = "requires ZINDER_TEST_POSTGRES_DATABASE_URL"]
async fn a_reserved_root_name_is_a_configuration_error_before_any_read() -> Result<()> {
    let env = PostgresTestEnv::setup("winspect_reserved").await?;
    for root in ["information_schema", "pg_catalog", "pg_wallet"] {
        let mut config = env.read_pool_config();
        config.schema_name = root.to_owned();
        let probe = PostgresProbePool::new_async(config.clone()).await?;
        let direct = inspect_wallet_store(&config).await;
        let pooled = probe.inspect_wallet_store().await;
        for outcome in [direct, pooled] {
            assert!(
                matches!(outcome, Err(PostgresStoreError::Config { .. })),
                "{root}: {outcome:?}"
            );
        }
    }
    env.cleanup().await
}

#[tokio::test]
#[ignore = "requires ZINDER_TEST_POSTGRES_DATABASE_URL"]
async fn a_root_holding_any_object_is_unrecognized_and_needs_usage() -> Result<()> {
    let fixture = WalletFixture::setup("winspect_root_objects").await?;
    let objects = [
        ("collation", "CREATE COLLATION {root}.c_copy FROM \"C\""),
        (
            "text search",
            "CREATE TEXT SEARCH CONFIGURATION {root}.ts (COPY = pg_catalog.simple)",
        ),
        (
            "operator",
            "CREATE OPERATOR {root}.=== \
             (FUNCTION = pg_catalog.int4eq, LEFTARG = INT4, RIGHTARG = INT4)",
        ),
        (
            "operator family",
            "CREATE OPERATOR FAMILY {root}.fam USING btree",
        ),
        (
            "statistics",
            "CREATE SCHEMA {g1}; CREATE TABLE {g1}.t (a INT4, b INT4); \
             CREATE STATISTICS {root}.st ON a, b FROM {g1}.t",
        ),
    ];
    for (name, sql) in objects {
        fixture.reset().await?;
        fixture
            .sql(&format!("CREATE SCHEMA {{root}}; {sql}"))
            .await?;
        let inspection = fixture.inspect().await?;
        assert_eq!(
            inspection.observation(),
            StoreObservation::new(StoreContents::Unrecognized),
            "{name}"
        );
        assert_eq!(inspection.active_generation(), None, "{name}");
    }

    // Default privileges only refer to the root, so it stays empty.
    fixture.reset().await?;
    fixture
        .sql(
            "CREATE SCHEMA {root};
             ALTER DEFAULT PRIVILEGES IN SCHEMA {root} GRANT SELECT ON TABLES TO PUBLIC;",
        )
        .await?;
    assert_eq!(
        fixture.observe().await?,
        StoreObservation::new(StoreContents::Empty)
    );

    // A role without USAGE cannot classify an existing root, even an empty
    // one; a missing root stays a fresh destination for any role.
    fixture.reset().await?;
    let (role, config) = create_login_role(&fixture.env, "wroot_usage").await?;
    let outcome = async {
        assert_eq!(
            inspect_role(&config).await?.observation(),
            StoreObservation::new(StoreContents::Empty)
        );
        fixture.sql("CREATE SCHEMA {root}").await?;
        assert_denied(&fixture, &config, "empty root without usage").await?;
        fixture
            .sql("CREATE COLLATION {root}.c_copy FROM \"C\"")
            .await?;
        assert_denied(&fixture, &config, "non-relation root without usage").await?;
        fixture
            .sql(&format!("GRANT USAGE ON SCHEMA {{root}} TO {role}"))
            .await?;
        assert_eq!(
            inspect_role(&config).await?.observation(),
            StoreObservation::new(StoreContents::Unrecognized)
        );
        Ok::<_, eyre::Report>(())
    }
    .await;
    let cleanup = fixture.reset().await;
    drop_role(&fixture.env, &role).await?;
    outcome?;
    cleanup
}

/// A `generation_pointer` relation of each kind a generation might hold, in
/// `TARGET_SCHEMA`, each with the owner pointer's full column set.
const GENERATION_POINTER_RELATIONS: &[(&str, &str)] = &[
    (
        "table",
        "CREATE TABLE TARGET_SCHEMA.generation_pointer \
         (id SMALLINT, active_schema TEXT, staged_schema TEXT, \
          request_identity TEXT, request_network TEXT, request_schema_version INT4, \
          request_compat_floor INT4, request_reason TEXT, request_reason_detail TEXT)",
    ),
    (
        "view",
        "CREATE VIEW TARGET_SCHEMA.generation_pointer AS \
         SELECT 1::SMALLINT AS id, NULL::TEXT AS active_schema, NULL::TEXT AS staged_schema, \
         NULL::TEXT AS request_identity, NULL::TEXT AS request_network, \
         NULL::INT4 AS request_schema_version, NULL::INT4 AS request_compat_floor, \
         NULL::TEXT AS request_reason, NULL::TEXT AS request_reason_detail",
    ),
    (
        "sequence",
        "CREATE SEQUENCE TARGET_SCHEMA.generation_pointer",
    ),
];

/// What inspection found in the generation the pointer names in `slot`.
fn slot_observation(
    inspection: &WalletStoreInspection,
    slot: GenerationSlot,
) -> Option<GenerationObservation> {
    let generation = match slot {
        GenerationSlot::Active => inspection.active_generation(),
        GenerationSlot::Staged => inspection.staged_generation(),
    };
    generation.map(ObservedGeneration::observation)
}

#[tokio::test]
#[ignore = "requires ZINDER_TEST_POSTGRES_DATABASE_URL"]
async fn a_generation_holding_a_pointer_is_unrecognized_before_its_header_is_read() -> Result<()> {
    let fixture = WalletFixture::setup("winspect_gen_pointer").await?;
    let (role, config) = create_login_role(&fixture.env, "wgen_pointer").await?;
    let outcome = async {
        for slot in [GenerationSlot::Active, GenerationSlot::Staged] {
            for &relation in GENERATION_POINTER_RELATIONS {
                generation_pointer_case(&fixture, &role, &config, slot, relation).await?;
            }
        }
        Ok::<_, eyre::Report>(())
    }
    .await;
    let cleanup = fixture.reset().await;
    drop_role(&fixture.env, &role).await?;
    outcome?;
    cleanup
}

/// A READY active generation and a staged one being rebuilt, both with valid
/// wallet headers, then a `generation_pointer` relation in the `slot` one.
async fn generation_pointer_case(
    fixture: &WalletFixture,
    role: &str,
    config: &PostgresPoolConfig,
    slot: GenerationSlot,
    (kind, relation): (&str, &str),
) -> Result<()> {
    let (active, staged) = (
        ready(wallet_header(1, 1)?),
        unfinished(wallet_header(2, 1)?),
    );
    let (target, expected) = match slot {
        GenerationSlot::Active => ("{g1}", pair(UNRECOGNIZED, Some(staged))),
        GenerationSlot::Staged => ("{g2}", pair(active, Some(UNRECOGNIZED))),
    };
    let case = format!("{slot:?} {kind}");
    fixture
        .stage(&generation_sql_at("{g2}", regtest_name(), 2))
        .await?;
    fixture
        .sql(&relation.replace("TARGET_SCHEMA", target))
        .await?;
    let inspection = fixture.inspect().await?;
    assert_eq!(
        slot_observation(&inspection, slot),
        Some(UNRECOGNIZED),
        "{case}"
    );
    assert_eq!(inspection.observation(), expected, "{case}");

    // The header is never read, so a role that may not read it still
    // classifies the generation. `USAGE` is still required.
    fixture.grant_inspection(role).await?;
    fixture
        .sql(&format!(
            "REVOKE SELECT ON {target}.store_header FROM {role}"
        ))
        .await?;
    let before = fixture.fingerprint().await?;
    let inspection = inspect_role(config).await?;
    assert_eq!(
        slot_observation(&inspection, slot),
        Some(UNRECOGNIZED),
        "{case} without the header grant"
    );
    assert_eq!(fixture.fingerprint().await?, before, "{case}");
    fixture
        .sql(&format!("REVOKE USAGE ON SCHEMA {target} FROM {role}"))
        .await?;
    assert_denied(fixture, config, &format!("{case} without usage")).await
}

/// A second connection holding an open transaction.
struct Holder {
    client: tokio_postgres::Client,
    driver: tokio::task::JoinHandle<()>,
}

impl Holder {
    async fn begin(fixture: &WalletFixture, sql: &str) -> Result<Self> {
        let (client, connection) =
            tokio_postgres::connect(fixture.env.write_url.expose_secret(), NoTls).await?;
        let driver = tokio::spawn(async move {
            let _ = connection.await;
        });
        client
            .batch_execute(&format!("BEGIN; {}", fixture.render(sql)))
            .await?;
        Ok(Self { client, driver })
    }

    async fn end(self, statement: &str) -> Result<()> {
        let ended = self.client.batch_execute(statement).await;
        drop(self.client);
        self.driver.abort();
        Ok(ended?)
    }
}

/// Runs `rewrite` in a second connection's open transaction, starts an
/// inspection as the role behind `config`, and commits the rewrite only once
/// the inspection, past its snapshot, waits for `table`.
async fn inspect_during(
    fixture: &WalletFixture,
    config: &PostgresPoolConfig,
    rewrite: &str,
    table: &str,
) -> Result<WalletStoreInspection> {
    let holder = Holder::begin(fixture, rewrite).await?;
    let config = config.clone();
    let inspection = tokio::spawn(async move { inspect_wallet_store(&config).await });
    let waiting = format!(
        "SELECT count(*) FROM pg_locks WHERE relation = '{}'::regclass AND NOT granted",
        fixture.render(table)
    );
    let mut polls = 0;
    while count_as(&fixture.env.write_pool_config(), &waiting).await? == 0 {
        polls += 1;
        if polls > 500 || inspection.is_finished() {
            holder.end("ROLLBACK").await?;
            return Err(eyre!("inspection never waited for {table}"));
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    holder.end("COMMIT").await?;
    Ok(inspection.await??)
}

/// Renames `schema.table` away, keeping it, and creates a copy with every
/// row under its name.
fn rename_and_replace(schema: &str, table: &str) -> String {
    format!(
        "ALTER TABLE {schema}.{table} RENAME TO {table}_old;
         CREATE TABLE {schema}.{table} (LIKE {schema}.{table}_old INCLUDING ALL);
         INSERT INTO {schema}.{table} SELECT * FROM {schema}.{table}_old;"
    )
}

#[tokio::test]
#[ignore = "requires ZINDER_TEST_POSTGRES_DATABASE_URL"]
async fn a_table_rewritten_after_the_snapshot_is_read_again_not_taken_as_missing() -> Result<()> {
    let fixture = WalletFixture::setup("winspect_rewrite").await?;
    let regtest = regtest_name();
    let honest = pair(
        ready(wallet_header(1, 1)?),
        Some(unfinished(wallet_header(2, 1)?)),
    );
    // Each rewrite keeps every row, but a snapshot taken before it commits
    // would see the rewritten table as empty: a damaged pointer, a missing
    // header, or an unfinished generation.
    let rewrites = [
        (
            "{root}.generation_pointer",
            "TRUNCATE {root}.generation_pointer;
             INSERT INTO {root}.generation_pointer VALUES (1, '{g1}', '{g2}');"
                .to_owned(),
        ),
        (
            "{g1}.store_header",
            format!(
                "TRUNCATE {{g1}}.store_header;
                 INSERT INTO {{g1}}.store_header VALUES (1, 'wallet', '{regtest}', 1, 1);"
            ),
        ),
        (
            "{g1}.wallet_control",
            // A type that needs a conversion function rewrites every row.
            "ALTER TABLE {g1}.wallet_control ALTER COLUMN settled_tip_height TYPE TEXT".to_owned(),
        ),
        (
            "{g2}.store_header",
            "ALTER TABLE {g2}.store_header ALTER COLUMN id TYPE INT8".to_owned(),
        ),
        // The snapshot's table keeps its OID, storage, and rows under another
        // name, and the name now resolves to a copy the snapshot cannot see.
        (
            "{root}.generation_pointer",
            rename_and_replace("{root}", "generation_pointer"),
        ),
        (
            "{g1}.wallet_control",
            rename_and_replace("{g1}", "wallet_control"),
        ),
    ];
    for (table, rewrite) in rewrites {
        fixture
            .stage(&generation_sql_at("{g2}", regtest, 2))
            .await?;
        let inspection =
            inspect_during(&fixture, &fixture.env.read_pool_config(), &rewrite, table).await?;
        assert_eq!(inspection.observation(), honest, "{table}");
    }
    fixture.cleanup().await
}

/// No wallet metadata table proves a store, a header, or readiness when it
/// is `UNLOGGED`.
///
/// PostgreSQL empties an unlogged table after a crash, while a logged one
/// keeps its rows. An unlogged pointer could lose the active generation, an
/// unlogged header its store's identity, and an unlogged readiness table a
/// READY record, so none of them is trusted, in either slot.
#[tokio::test]
#[ignore = "requires ZINDER_TEST_POSTGRES_DATABASE_URL"]
async fn unlogged_wallet_metadata_tables_never_open() -> Result<()> {
    let fixture = WalletFixture::setup("winspect_unlogged").await?;
    let regtest = regtest_name();
    let staged = generation_sql_at("{g2}", regtest, 2);
    for case in unlogged_cases()? {
        fixture.stage(&staged).await?;
        fixture
            .sql(&format!("ALTER TABLE {} SET UNLOGGED", case.table))
            .await?;
        let inspection = fixture.inspect().await?;
        let observation = inspection.observation();
        assert_eq!(observation, case.expected, "{}", case.name);
        assert_eq!(
            inspection.active_generation().map(report),
            case.active
                .map(|active| (fixture.first.as_str(), GenerationSlot::Active, active)),
            "{}",
            case.name
        );
        assert_eq!(
            inspection.staged_generation().map(report),
            case.staged
                .map(|staged| (fixture.second.as_str(), GenerationSlot::Staged, staged)),
            "{}",
            case.name
        );
        assert_unlogged_outcomes(&observation, &case.outcomes, case.name)?;
    }

    // A pointerless root whose header is unlogged proves no 1.x store, so
    // even a canonical header there, which a logged table would report, is
    // unrecognized.
    fixture.reset().await?;
    fixture
        .sql(
            &(ROOT_HEADER.to_owned()
                + &format!(
                    "INSERT INTO {{root}}.store_header VALUES ('canonical', '{regtest}', 1, 1);
                     ALTER TABLE {{root}}.store_header SET UNLOGGED;"
                )),
        )
        .await?;
    let inspection = fixture.inspect().await?;
    assert_eq!(
        inspection.observation(),
        StoreObservation::new(StoreContents::Unrecognized),
        "unlogged root header",
    );
    assert_eq!(inspection.active_generation(), None, "unlogged root header");
    assert_eq!(inspection.staged_generation(), None, "unlogged root header");
    assert_unlogged_outcomes(
        &inspection.observation(),
        &UnloggedOutcomes::refused_by_both(RebuildCause::Unrecognized),
        "unlogged root header",
    )?;

    fixture.cleanup().await
}

/// A wallet metadata table made `UNLOGGED` beside a READY schema-1 active
/// generation and an unfinished schema-2 stage, and what inspection must
/// report for it.
struct UnloggedCase {
    name: &'static str,
    /// The qualified table made `UNLOGGED`.
    table: &'static str,
    expected: StoreObservation,
    /// The active generation's report, or `None` when the pointer names none.
    active: Option<GenerationObservation>,
    /// The staged generation's report, or `None` when the pointer names none.
    staged: Option<GenerationObservation>,
    outcomes: UnloggedOutcomes,
}

/// The refusal every role meets, or `None` when every role opens, for the
/// baseline binary the READY active generation serves and for a schema-2
/// binary that needs the stage.
struct UnloggedOutcomes {
    serving: Option<RefusalReason>,
    needs_stage: Option<RefusalReason>,
}

impl UnloggedOutcomes {
    /// Damage that leaves no generation to serve: both binaries refuse every
    /// role with a rebuild for `cause`.
    fn refused_by_both(cause: RebuildCause) -> Self {
        let refusal = RefusalReason::RebuildRequired { cause };
        Self {
            serving: Some(refusal.clone()),
            needs_stage: Some(refusal),
        }
    }

    /// A damaged stage: the compatible READY active generation keeps serving
    /// the baseline binary, and the binary that needs the stage refuses
    /// every role until the owner retires it.
    const fn stage_unusable(cause: RebuildCause) -> Self {
        Self {
            serving: None,
            needs_stage: Some(RefusalReason::StagedGenerationUnusable { cause }),
        }
    }
}

fn unlogged_cases() -> Result<Vec<UnloggedCase>> {
    let ready_active = ready(wallet_header(1, 1)?);
    let rebuilding = unfinished(wallet_header(2, 1)?);
    let unreadable_active = ready_active.with_rebuild(RebuildState::Unreadable);
    let unreadable_stage = ready(wallet_header(2, 1)?).with_rebuild(RebuildState::Unreadable);
    Ok(vec![
        UnloggedCase {
            name: "unlogged pointer",
            table: "{root}.generation_pointer",
            expected: StoreObservation::new(StoreContents::Unrecognized),
            active: None,
            staged: None,
            outcomes: UnloggedOutcomes::refused_by_both(RebuildCause::Unrecognized),
        },
        UnloggedCase {
            name: "unlogged active header",
            table: "{g1}.store_header",
            expected: pair(UNRECOGNIZED, Some(rebuilding)),
            active: Some(UNRECOGNIZED),
            staged: Some(rebuilding),
            outcomes: UnloggedOutcomes::refused_by_both(RebuildCause::Unrecognized),
        },
        UnloggedCase {
            name: "unlogged active readiness table",
            table: "{g1}.wallet_control",
            expected: pair(unreadable_active, Some(rebuilding)),
            active: Some(unreadable_active),
            staged: Some(rebuilding),
            outcomes: UnloggedOutcomes::refused_by_both(RebuildCause::UnreadableReadiness),
        },
        UnloggedCase {
            name: "unlogged staged header",
            table: "{g2}.store_header",
            expected: pair(ready_active, Some(UNRECOGNIZED)),
            active: Some(ready_active),
            staged: Some(UNRECOGNIZED),
            outcomes: UnloggedOutcomes::stage_unusable(RebuildCause::Unrecognized),
        },
        UnloggedCase {
            name: "unlogged staged readiness table",
            table: "{g2}.wallet_control",
            expected: pair(ready_active, Some(unreadable_stage)),
            active: Some(ready_active),
            staged: Some(unreadable_stage),
            outcomes: UnloggedOutcomes::stage_unusable(RebuildCause::UnreadableReadiness),
        },
    ])
}

/// Requires the exact disposition of every role for the baseline binary
/// and for the schema-2 binary that needs the stage.
fn assert_unlogged_outcomes(
    observation: &StoreObservation,
    outcomes: &UnloggedOutcomes,
    case: &str,
) -> Result<()> {
    for (binary, support, expected) in [
        ("serving binary", wallet_schema_support(), &outcomes.serving),
        ("stage binary", support(2, 1)?, &outcomes.needs_stage),
    ] {
        let assessment = assess(support, observation);
        let case = format!("{case}: {binary}");
        match expected {
            None => assert_open_for_every_role(&assessment, &case),
            Some(refusal) => assert_refused_for_every_role(&assessment, refusal, &case),
        }
    }
    Ok(())
}

/// A wallet table made `UNLOGGED` after the snapshot is rewritten, so the
/// attempt is read again and sees the unlogged table.
#[tokio::test]
#[ignore = "requires ZINDER_TEST_POSTGRES_DATABASE_URL"]
async fn a_wallet_table_made_unlogged_after_the_snapshot_is_read_again() -> Result<()> {
    let fixture = WalletFixture::setup("winspect_unlogged_late").await?;
    let staged = generation_sql_at("{g2}", regtest_name(), 2);
    for case in unlogged_cases()? {
        fixture.stage(&staged).await?;
        let inspection = inspect_during(
            &fixture,
            &fixture.env.read_pool_config(),
            &format!("ALTER TABLE {} SET UNLOGGED", case.table),
            case.table,
        )
        .await?;
        let observation = inspection.observation();
        let name = format!("{} after the snapshot", case.name);
        assert_eq!(observation, case.expected, "{name}");
        assert_unlogged_outcomes(&observation, &case.outcomes, &name)?;
    }
    fixture.cleanup().await
}

#[tokio::test]
#[ignore = "requires ZINDER_TEST_POSTGRES_DATABASE_URL"]
async fn a_generation_the_owner_retires_after_the_snapshot_is_read_again_not_denied() -> Result<()>
{
    let fixture = WalletFixture::setup("winspect_retire").await?;
    let (role, config) = create_login_role(&fixture.env, "wretire").await?;
    let outcome = retirement_cases(&fixture, &role, &config).await;
    let cleanup = fixture.reset().await;
    drop_role(&fixture.env, &role).await?;
    outcome?;
    cleanup
}

/// Retires a generation while inspection waits, as the configured test role
/// and as a role granted only what inspection reads.
///
/// The granted role finds no grant at the census of a schema the snapshot
/// still lists. A superuser's `has_schema_privilege` holds even for a dropped
/// schema, so a superuser test role reaches the lock instead.
async fn retirement_cases(
    fixture: &WalletFixture,
    role: &str,
    granted: &PostgresPoolConfig,
) -> Result<()> {
    let regtest = regtest_name();
    // The owner retires a generation by moving the pointer off it and
    // dropping its schema in one transaction. The snapshot still names the
    // dropped schema; the holder's lock on `table` keeps the inspection at
    // the point where the retirement commits.
    let retire_stage = "UPDATE {root}.generation_pointer SET staged_schema = NULL;
         DROP SCHEMA {g2} CASCADE;";
    let retirements = [
        // Committed before the staged census: the snapshot still lists the
        // staged namespace, which no longer exists to hold a grant.
        (
            "staged census",
            "{g1}.wallet_control",
            format!("LOCK TABLE {{g1}}.wallet_control IN ACCESS EXCLUSIVE MODE; {retire_stage}"),
            pair(ready(wallet_header(1, 1)?), None),
        ),
        // Committed after the staged census, while inspection waits to lock
        // the staged header: its schema is gone when the lock is granted.
        (
            "staged header lock",
            "{g2}.store_header",
            format!("LOCK TABLE {{g2}}.store_header IN ACCESS EXCLUSIVE MODE; {retire_stage}"),
            pair(ready(wallet_header(1, 1)?), None),
        ),
        // Promotion retires the previous active generation before its census.
        (
            "active census",
            "{root}.generation_pointer",
            "LOCK TABLE {root}.generation_pointer IN ACCESS EXCLUSIVE MODE;
             UPDATE {root}.generation_pointer SET active_schema = '{g2}', staged_schema = NULL;
             INSERT INTO {g2}.wallet_control VALUES (1, 2, 0);
             DROP SCHEMA {g1} CASCADE;"
                .to_owned(),
            pair(ready(wallet_header(2, 1)?), None),
        ),
    ];
    let inspectors = [
        ("test role", fixture.env.read_pool_config()),
        ("granted role", granted.clone()),
    ];
    for (case, table, retirement, after) in &retirements {
        for (inspector, config) in &inspectors {
            fixture
                .stage(&generation_sql_at("{g2}", regtest, 2))
                .await?;
            fixture.grant_inspection(role).await?;
            let inspection = inspect_during(fixture, config, retirement, table)
                .await
                .map_err(|error| {
                    let store_error = error.downcast_ref::<PostgresStoreError>();
                    eyre!("{case} as {inspector}: {store_error:?} {error}")
                })?;
            assert_eq!(inspection.observation(), *after, "{case} as {inspector}");
            assert!(
                inspection.staged_generation().is_none(),
                "{case} as {inspector}"
            );
        }
    }
    Ok(())
}

#[tokio::test]
#[ignore = "requires ZINDER_TEST_POSTGRES_DATABASE_URL"]
async fn inspection_never_waits_on_a_table_it_does_not_read() -> Result<()> {
    let fixture = WalletFixture::setup("winspect_irrelevant").await?;
    let regtest = regtest_name();
    // A ledger is only reported, and a foreign generation's control table is
    // never a readiness record, so neither is read or locked.
    fixture
        .stage(&format!(
            "{} INSERT INTO {{g2}}.store_header VALUES (1, 'canonical', '{regtest}', 1, 1);
             CREATE TABLE {{g1}}.schema_migrations (from_schema INT4);
             CREATE TABLE {{root}}.schema_migrations (from_schema INT4);",
            generation_tables("{g2}")
        ))
        .await?;
    let holder = Holder::begin(
        &fixture,
        "LOCK TABLE {root}.schema_migrations, {g1}.schema_migrations, {g2}.wallet_control
           IN ACCESS EXCLUSIVE MODE",
    )
    .await?;
    let inspection = tokio::time::timeout(
        Duration::from_secs(10),
        inspect_wallet_store(&fixture.env.read_pool_config()),
    )
    .await;
    holder.end("ROLLBACK").await?;
    let observation = inspection
        .map_err(|_| eyre!("inspection waited on a table it does not read"))??
        .observation();
    assert_eq!(
        observation,
        pair(
            ready(wallet_header(1, 1)?).with_journal(JournalState::Unreadable),
            Some(
                ready(header(StoreIdentity::Canonical, NETWORK, 1)?)
                    .with_journal(JournalState::Unreadable)
            ),
        )
    );
    assert_eq!(
        refusal(&observation),
        Some(RefusalReason::StoreIdentityMismatch {
            found: StoreIdentity::Canonical
        })
    );
    fixture.cleanup().await
}

/// A root header table with the frozen columns and no row.
const ROOT_HEADER: &str = "CREATE SCHEMA IF NOT EXISTS {root};
    CREATE TABLE {root}.store_header \
    (identity TEXT, network TEXT, schema_version INT4, compat_floor INT4);";

/// A root ledger relation without the frozen ledger shape, holding a row no
/// header could explain, so a test fails if it is read.
const ROOT_LEDGER: &str = "CREATE SCHEMA IF NOT EXISTS {root};
    CREATE TABLE {root}.schema_migrations (from_schema INT4);
    INSERT INTO {root}.schema_migrations VALUES (NULL);";

/// A root ledger with the owner's frozen shape, holding a row whose
/// checksum no header could explain.
const SHAPED_ROOT_LEDGER: &str = "CREATE SCHEMA IF NOT EXISTS {root};
    CREATE TABLE {root}.schema_migrations (
        from_schema INT4, to_schema INT4, compat_floor INT4,
        step_checksum BYTEA, step_compatibility TEXT,
        completed_units INT8, total_units INT8, finished_at TIMESTAMPTZ);
    INSERT INTO {root}.schema_migrations
        VALUES (1, 2, 1, NULL, 'blocking', NULL, NULL, NULL);";

/// Inspects `config`'s schema as a canonical store through both entry
/// points and requires the same observation.
async fn inspect_canonical_both(config: &PostgresPoolConfig) -> Result<StoreObservation> {
    let observation = inspect_canonical_store(config).await?;
    let probe = PostgresProbePool::new_async(config.clone()).await?;
    assert_eq!(probe.inspect_canonical_store().await?, observation);
    Ok(observation)
}

/// Requires the canonical and wallet inspections of the root behind
/// `config` to report `expected`, with no generation, without changing
/// anything.
async fn assert_both_inspections(
    fixture: &WalletFixture,
    config: &PostgresPoolConfig,
    expected: &StoreObservation,
    case: &str,
) -> Result<()> {
    let before = fixture.fingerprint().await?;
    assert_eq!(
        inspect_canonical_both(config).await?,
        *expected,
        "{case}: canonical"
    );
    let inspection = inspect_role(config).await?;
    assert_eq!(inspection.observation(), *expected, "{case}: wallet");
    assert_eq!(inspection.active_generation(), None, "{case}");
    assert_eq!(inspection.staged_generation(), None, "{case}");
    assert_eq!(fixture.fingerprint().await?, before, "{case}");
    Ok(())
}

/// A root with no pointer and a missing or defective header reports the
/// same journal to the canonical and the wallet inspection.
///
/// Neither reads the ledger behind such a header: a ledger relation is an
/// unreadable journal, and a root without one reports no journal.
#[tokio::test]
#[ignore = "requires ZINDER_TEST_POSTGRES_DATABASE_URL"]
async fn a_pointerless_untrusted_header_reports_one_journal_to_either_inspection() -> Result<()> {
    let fixture = WalletFixture::setup("winspect_untrusted_root").await?;
    let regtest = regtest_name();
    let row = |values: &str| format!("INSERT INTO {{root}}.store_header VALUES ({values});");
    let headers = [
        ("empty header", String::new(), MISSING.contents()),
        (
            "defective canonical header",
            row(&format!("'canonical', '{regtest}', 0, 1")),
            StoreContents::from_postgres_header_row("canonical", regtest, 0, 1),
        ),
        (
            "defective wallet header",
            row(&format!("'wallet', '{regtest}', 1, 0")),
            StoreContents::from_postgres_header_row("wallet", regtest, 1, 0),
        ),
        (
            "defective foreign header",
            row("'canonical', 'zcash-mainnet', 1, NULL"),
            StoreContents::from_postgres_header_row("canonical", "zcash-mainnet", 1, 0),
        ),
    ];
    let config = fixture.env.read_pool_config();
    for (case, header_row, contents) in headers {
        for (ledger, journal) in [
            ("", JournalState::Absent),
            (ROOT_LEDGER, JournalState::Unreadable),
        ] {
            fixture.reset().await?;
            fixture.sql(ROOT_HEADER).await?;
            fixture.sql(&header_row).await?;
            fixture.sql(ledger).await?;
            let case = format!("{case}, journal {journal:?}");
            let expected = StoreObservation::new(contents).with_journal(journal);
            assert_both_inspections(&fixture, &config, &expected, &case).await?;
        }
    }
    fixture.cleanup().await
}

/// A role without `SELECT` on the root ledger classifies a pointerless
/// root with a missing or defective header, or with only a shaped ledger,
/// exactly as the owner does, through either inspection.
#[tokio::test]
#[ignore = "requires ZINDER_TEST_POSTGRES_DATABASE_URL"]
async fn a_pointerless_untrusted_header_needs_no_ledger_grant_in_either_inspection() -> Result<()> {
    let fixture = WalletFixture::setup("winspect_untrusted_grant").await?;
    let (role, config) = create_login_role(&fixture.env, "wuntrusted").await?;
    let regtest = regtest_name();
    let defective_row =
        format!("INSERT INTO {{root}}.store_header VALUES ('canonical', '{regtest}', 0, 1);");
    let cases = [
        ("empty header", true, String::new(), MISSING.contents()),
        (
            "defective header",
            true,
            defective_row,
            StoreContents::from_postgres_header_row("canonical", regtest, 0, 1),
        ),
        ("ledger only", false, String::new(), MISSING.contents()),
    ];
    let outcome = async {
        for (case, with_header, header_row, contents) in cases {
            fixture.reset().await?;
            fixture.sql(SHAPED_ROOT_LEDGER).await?;
            fixture
                .sql(&format!("GRANT USAGE ON SCHEMA {{root}} TO {role};"))
                .await?;
            if with_header {
                fixture.sql(ROOT_HEADER).await?;
                fixture.sql(&header_row).await?;
                fixture
                    .sql(&format!("GRANT SELECT ON {{root}}.store_header TO {role};"))
                    .await?;
            }
            assert!(
                count_as(&config, "SELECT count(*) FROM {schema}.schema_migrations")
                    .await
                    .is_err(),
                "{case}"
            );
            let expected = StoreObservation::new(contents).with_journal(JournalState::Unreadable);
            let owner = fixture.env.read_pool_config();
            assert_both_inspections(&fixture, &owner, &expected, &format!("{case}: owner")).await?;
            assert_both_inspections(&fixture, &config, &expected, case).await?;
        }
        Ok::<_, eyre::Report>(())
    }
    .await;
    fixture.reset().await?;
    drop_role(&fixture.env, &role).await?;
    outcome
}

/// A generation pointer outranks a shaped root ledger without a header.
///
/// Canonical inspection never reads a ledger beside a pointer, so the root
/// is unrecognized rather than a canonical store missing its header. Wallet
/// inspection follows the pointer and reports the root ledger beside the
/// active generation, which the decision refuses before any wallet work.
#[tokio::test]
#[ignore = "requires ZINDER_TEST_POSTGRES_DATABASE_URL"]
async fn a_generation_pointer_outranks_a_shaped_ledger_without_a_header() -> Result<()> {
    let fixture = WalletFixture::setup("winspect_pointer_ledger").await?;
    let first = fixture.first.clone();
    fixture.point(&first, None).await?;
    fixture.provision_wallet(&first, 1, 1).await?;
    fixture.mark(&first, READY).await?;
    fixture.sql(SHAPED_ROOT_LEDGER).await?;
    let config = fixture.env.read_pool_config();
    let before = fixture.fingerprint().await?;
    assert_eq!(
        inspect_canonical_both(&config).await?,
        StoreObservation::new(StoreContents::Unrecognized)
    );
    assert_eq!(fixture.fingerprint().await?, before);
    let observation = fixture.observe().await?;
    assert_eq!(
        observation,
        pair(
            ready(wallet_header(1, 1)?).with_journal(JournalState::Unreadable),
            None
        )
    );
    assert_eq!(
        refusal(&observation),
        Some(RefusalReason::RebuildRequired {
            cause: RebuildCause::UnexpectedJournal
        })
    );
    fixture.cleanup().await
}

mod replacement_requests;
