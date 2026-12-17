//! A derived writer's replacement request on the wallet generation pointer.
//!
//! The fixtures record each request with their own SQL in the pointer's
//! `request_*` columns. Inspection reports it beside exactly the pair the
//! same pointer row names, and every role's disposition and the status
//! document come from the shared decision, which also refuses a
//! staged-source request beside no stage. Columns that are neither all
//! null nor a request a writer records damage the pointer, so no role
//! treats them as no request and no owner initializes the store.

use zinder_store::schema_admission::{
    RebuildTrigger, Remedy, ReplacementRequest, RequestDefect, SourceStanding,
};

use super::*;

/// The request columns, in the order [`request_values`] fills them.
const REQUEST_COLUMNS_LIST: &str = "request_identity, request_network, request_schema_version, \
    request_compat_floor, request_reason, request_reason_detail";

/// The request columns' values for a target, as `(identity, network,
/// schema, floor)`, and a serialized reason.
fn request_values(target: (&str, &str, i32, i32), reason: &str, detail: &str) -> String {
    let (identity, network, schema, floor) = target;
    format!("'{identity}', '{network}', {schema}, {floor}, '{reason}', '{detail}'")
}

/// A wallet target on Regtest.
fn wallet_values(schema: i32, floor: i32, reason: &str, detail: &str) -> String {
    request_values(("wallet", regtest_name(), schema, floor), reason, detail)
}

impl WalletFixture {
    /// Records the request columns as `values`, a SQL row expression.
    async fn record(&self, values: &str) -> Result<()> {
        self.sql(&format!(
            "UPDATE {{root}}.generation_pointer SET ({REQUEST_COLUMNS_LIST}) = ROW({values});"
        ))
        .await
    }

    /// A READY active generation at `active`, the pointer naming the
    /// second generation as an unfinished stage at `stage` when given.
    async fn serve(&self, active: (i32, i32), stage: Option<(i32, i32)>) -> Result<()> {
        self.reset().await?;
        let (first, second) = (self.first.clone(), self.second.clone());
        self.provision_wallet(&first, active.0, active.1).await?;
        self.mark(&first, READY).await?;
        if let Some((schema, floor)) = stage {
            self.provision_wallet(&second, schema, floor).await?;
        }
        self.point(&first, stage.map(|_| second.as_str())).await
    }
}

/// A wallet binary's contexts in both owner modes: the owner command and
/// the owner job.
fn owner_modes(support: &SchemaSupport) -> [(Actor, AdmissionContext); 2] {
    let command = AdmissionContext::new(support.clone(), NETWORK);
    [
        (Actor::OwnerCommand, command.clone()),
        (Actor::OwnerJob, command.with_owner_job()),
    ]
}

fn json(assessment: &SchemaAssessment) -> Result<String> {
    Ok(serde_json::to_string(assessment)?)
}

/// The status document's recorded request.
fn recorded_json(request: ReplacementRequest) -> Result<String> {
    Ok(format!(
        r#""replacement_request":{},"proposed_replacement_request":null,"#,
        serde_json::to_string(&request)?
    ))
}

fn expired(target: StoreHeader) -> Result<ReplacementRequest> {
    ReplacementRequest::for_staged_source(target, SourceStanding::CursorExpired)
        .ok_or_else(|| eyre!("an expired cursor requires a fresh generation"))
}

/// Requires `role` to keep serving the READY `active` generation.
fn assert_serving(
    assessment: &SchemaAssessment,
    role: AdmissionRole,
    active: StoreHeader,
    case: &str,
) {
    let disposition = assessment.disposition(role);
    assert!(
        matches!(&disposition, Disposition::Open(admitted) if admitted.store() == active),
        "{case} {role:?}: {disposition:?}"
    );
}

/// A trigger's request beside a READY active generation reaches every role
/// with that generation, from the same snapshot.
///
/// The owner stages exactly the recorded header in either owner mode, the
/// writer waits for it instead of requesting again, readers keep serving
/// the generation it retires, and the status document reports the request.
#[tokio::test]
#[ignore = "requires ZINDER_TEST_POSTGRES_DATABASE_URL"]
async fn a_trigger_request_reaches_every_role_beside_its_ready_generation() -> Result<()> {
    let fixture = WalletFixture::setup("winspect_req_trigger").await?;
    fixture.serve((1, 1), None).await?;
    let active = wallet_header(1, 1)?;
    assert_eq!(fixture.observe().await?, pair(ready(active), None));
    fixture
        .record(&wallet_values(
            1,
            1,
            "rebuild_trigger",
            "source_cursor_expired",
        ))
        .await?;
    let request = ReplacementRequest::for_trigger(active, RebuildTrigger::SourceCursorExpired);
    let inspection = fixture.inspect().await?;
    assert_eq!(
        inspection.observation(),
        pair(ready(active), None).with_replacement_request(request)
    );
    assert_eq!(
        inspection.active_generation().map(report),
        Some((
            fixture.first.as_str(),
            GenerationSlot::Active,
            ready(active)
        ))
    );
    assert_eq!(inspection.staged_generation(), None);
    for (owner, context) in owner_modes(&wallet_schema_support()) {
        let assessment = context.assess(inspection.observation());
        assert_eq!(
            assessment.decision(),
            &AdmissionDecision::Pending {
                actor: owner,
                work: SchemaWork::PrepareRebuild(active),
            },
            "{owner:?}"
        );
        assert_eq!(
            assessment.disposition(AdmissionRole::SchemaOwner),
            Disposition::Perform(SchemaWork::PrepareRebuild(active)),
            "{owner:?}"
        );
        assert_eq!(
            assessment.disposition(AdmissionRole::Writer),
            Disposition::Wait(ReasonCode::RebuildRequired),
            "{owner:?}: the writer never requests twice"
        );
        assert_serving(
            &assessment,
            AdmissionRole::Reader,
            active,
            &format!("{owner:?}"),
        );
        let document = json(&assessment)?;
        assert!(
            document.contains(&recorded_json(request)?)
                && document.contains(r#""reason":{"rebuild_trigger":"source_cursor_expired"}"#)
                && document.contains(
                    r#""work":"prepare_rebuild","target":{"schema":1,"compat_floor":1},"#
                ),
            "{owner:?}: {document}"
        );
    }
    fixture.cleanup().await
}

/// A staged-source request stages the writer's exact target.
///
/// The READY schema-1 active generation sits beside an unfinished schema-2
/// stage. The schema-2 writer recorded a request at its own header, whose
/// floor can differ from both the stage's and the owner binary's. Each
/// owner built for schema 2 stages exactly that header in either owner
/// mode, the writer waits, and the schema-1 fleet keeps serving.
#[tokio::test]
#[ignore = "requires ZINDER_TEST_POSTGRES_DATABASE_URL"]
async fn a_staged_source_request_stages_the_writers_exact_floor() -> Result<()> {
    let fixture = WalletFixture::setup("winspect_req_floor").await?;
    let active = wallet_header(1, 1)?;
    for (stage_floor, writer_floor, owner_floor) in [(1, 2, 1), (1, 1, 2), (2, 2, 1), (2, 1, 2)] {
        let case = format!("stage F{stage_floor} writer F{writer_floor} owner F{owner_floor}");
        fixture.serve((1, 1), Some((2, stage_floor))).await?;
        fixture
            .record(&wallet_values(
                2,
                writer_floor,
                "staged_source",
                "cursor_expired",
            ))
            .await?;
        let stage = wallet_header(2, u16::try_from(stage_floor)?)?;
        let target = wallet_header(2, u16::try_from(writer_floor)?)?;
        let request = expired(target)?;
        let inspection = fixture.inspect().await?;
        let observation = inspection.observation();
        assert_eq!(
            observation,
            pair(ready(active), Some(unfinished(stage))).with_replacement_request(request),
            "{case}"
        );
        assert_eq!(
            inspection.staged_generation().map(report),
            Some((
                fixture.second.as_str(),
                GenerationSlot::Staged,
                unfinished(stage)
            )),
            "{case}"
        );
        for (owner, context) in owner_modes(&support(2, u16::try_from(owner_floor)?)?) {
            let assessment = context.assess(observation);
            assert_eq!(
                assessment.disposition(AdmissionRole::SchemaOwner),
                Disposition::Perform(SchemaWork::PrepareRebuild(target)),
                "{case} {owner:?}: the owner never recomputes the target"
            );
            let document = json(&assessment)?;
            assert!(
                document.contains(&recorded_json(request)?)
                    && document.contains(&format!(
                        r#""work":"prepare_rebuild","target":{{"schema":2,"compat_floor":{writer_floor}}},"#
                    )),
                "{case} {owner:?}: {document}"
            );
        }
        let writer = assess(support(2, u16::try_from(writer_floor)?)?, &observation);
        assert_eq!(
            writer.disposition(AdmissionRole::Writer),
            Disposition::Wait(ReasonCode::RebuildRequired),
            "{case}: the writer never requests twice"
        );
        for (_, older) in owner_modes(&wallet_schema_support()) {
            let assessment = older.assess(observation);
            for role in ROLES {
                assert_serving(&assessment, role, active, &case);
            }
        }
    }
    fixture.cleanup().await
}

/// One request that does not fit its pair: the stage, if any, as
/// `(schema, floor)`, the request columns, and the defect.
type Misfit = (&'static str, Option<(i32, i32)>, String, RequestDefect);

/// Representable requests that do not fit the READY schema-2 active
/// generation at floor 1 or the pair it is part of.
fn misfits() -> Vec<Misfit> {
    let regtest = regtest_name();
    let testnet = testnet_name();
    let trigger = "rebuild_trigger";
    let detail = "replay_contract_changed";
    vec![
        (
            "canonical target",
            None,
            request_values(("canonical", regtest, 2, 1), trigger, detail),
            RequestDefect::ForeignTarget,
        ),
        (
            "materialized-views target",
            None,
            request_values(("materialized-views", regtest, 2, 1), trigger, detail),
            RequestDefect::ForeignTarget,
        ),
        (
            "testnet target",
            None,
            request_values(("wallet", testnet, 2, 1), trigger, detail),
            RequestDefect::ForeignTarget,
        ),
        (
            "trigger at another schema",
            None,
            wallet_values(3, 1, trigger, detail),
            RequestDefect::SchemaDiffers,
        ),
        (
            "trigger at another floor",
            None,
            wallet_values(2, 2, trigger, detail),
            RequestDefect::FloorDiffers,
        ),
        (
            "trigger beside a stage",
            Some((2, 1)),
            wallet_values(2, 1, trigger, detail),
            RequestDefect::TriggerBesideStage,
        ),
        (
            "same-schema stage at another floor",
            Some((2, 1)),
            wallet_values(2, 2, "staged_source", "cursor_expired"),
            RequestDefect::FloorDiffers,
        ),
        (
            "same-schema stage at another schema",
            Some((2, 1)),
            wallet_values(1, 1, "staged_source", "cursor_expired"),
            RequestDefect::SchemaDiffers,
        ),
        (
            "materialized-views replay-stopped target beside a stage",
            Some((2, 1)),
            request_values(
                ("materialized-views", regtest, 2, 1),
                "staged_source",
                "replay_stopped",
            ),
            RequestDefect::ForeignTarget,
        ),
    ]
}

/// A representable request that does not fit its pair reaches the
/// decision, which refuses the writer and owner that would act on it in
/// either owner mode while readers keep serving.
#[tokio::test]
#[ignore = "requires ZINDER_TEST_POSTGRES_DATABASE_URL"]
async fn a_request_that_does_not_fit_its_pair_is_refused_while_readers_keep_serving() -> Result<()>
{
    let fixture = WalletFixture::setup("winspect_req_misfit").await?;
    let active = wallet_header(2, 1)?;
    for (case, stage, values, defect) in misfits() {
        fixture.serve((2, 1), stage).await?;
        let unrecorded = fixture.observe().await?;
        fixture.record(&values).await?;
        let observation = fixture.observe().await?;
        assert_ne!(observation, unrecorded, "{case}: the request is reported");
        let refused = RefusalReason::ReplacementRequestInvalid {
            request_defect: defect,
        };
        for (binary, floor) in [(2, 1), (2, 2), (1, 1)] {
            for (owner, context) in owner_modes(&support(binary, floor)?) {
                let label = format!("{case} B{binary}F{floor} {owner:?}");
                let assessment = context.assess(observation);
                for role in [AdmissionRole::Writer, AdmissionRole::SchemaOwner] {
                    assert_eq!(
                        assessment.disposition(role),
                        Disposition::Refuse(refused.clone()),
                        "{label} {role:?}"
                    );
                }
                assert_serving(&assessment, AdmissionRole::Reader, active, &label);
                let document = json(&assessment)?;
                let defect_name = serde_json::to_string(&defect)?;
                assert!(
                    document.contains(&format!(
                        r#""remedy":"clear_replacement_request","refusal":{{"request_defect":{defect_name}}}}}"#
                    )),
                    "{label}: {document}"
                );
            }
        }
    }
    fixture.cleanup().await
}

/// An orphan staged-source request reaches the decision, which refuses it.
///
/// The READY schema-2 active generation at floor 1 has no stage, and the
/// pointer records a staged-source request at the active header or at a
/// newer one. Inspection reports exactly that request beside the active
/// generation alone. The schema-2 and the older schema-1 writer and owner
/// refuse with `staged_source_without_stage` and
/// `clear_replacement_request` in either owner mode, with or without an
/// observed trigger, so no owner stages on the orphan. Readers keep
/// serving, and the status document reports the request and the refusal,
/// never a rebuild.
#[tokio::test]
#[ignore = "requires ZINDER_TEST_POSTGRES_DATABASE_URL"]
async fn an_orphan_staged_source_request_is_reported_and_refused_while_readers_serve() -> Result<()>
{
    let fixture = WalletFixture::setup("winspect_req_orphan").await?;
    let active = wallet_header(2, 1)?;
    let orphan = RefusalReason::ReplacementRequestInvalid {
        request_defect: RequestDefect::StagedSourceWithoutStage,
    };
    assert_eq!(orphan.remedy(), Remedy::ClearReplacementRequest);
    for (schema, floor) in [(2, 1), (3, 2)] {
        fixture.serve((2, 1), None).await?;
        fixture
            .record(&wallet_values(
                schema,
                floor,
                "staged_source",
                "cursor_expired",
            ))
            .await?;
        let request = expired(wallet_header(
            u16::try_from(schema)?,
            u16::try_from(floor)?,
        )?)?;
        let inspection = fixture.inspect().await?;
        let observation = inspection.observation();
        assert_eq!(
            observation,
            pair(ready(active), None).with_replacement_request(request),
            "S{schema}F{floor}"
        );
        assert_eq!(
            inspection.active_generation().map(report),
            Some((
                fixture.first.as_str(),
                GenerationSlot::Active,
                ready(active)
            )),
            "S{schema}F{floor}"
        );
        assert_eq!(inspection.staged_generation(), None, "S{schema}F{floor}");
        for (binary, binary_floor) in [(2, 1), (1, 1)] {
            for (owner, context) in owner_modes(&support(binary, binary_floor)?) {
                let label = format!("S{schema}F{floor} B{binary} {owner:?}");
                for observed in [
                    observation,
                    observation.with_rebuild_trigger(RebuildTrigger::ReplayContractChanged),
                ] {
                    let assessment = context.assess(observed);
                    assert_eq!(
                        assessment.decision(),
                        &AdmissionDecision::Refused(orphan.clone()),
                        "{label}"
                    );
                    for role in [AdmissionRole::Writer, AdmissionRole::SchemaOwner] {
                        assert_eq!(
                            assessment.disposition(role),
                            Disposition::Refuse(orphan.clone()),
                            "{label} {role:?}"
                        );
                    }
                    assert_serving(&assessment, AdmissionRole::Reader, active, &label);
                    let document = json(&assessment)?;
                    assert!(
                        document.contains(&recorded_json(request)?)
                            && document.contains(
                                r#""remedy":"clear_replacement_request","refusal":{"request_defect":"staged_source_without_stage"}}"#
                            )
                            && !document.contains("prepare_rebuild"),
                        "{label}: {document}"
                    );
                }
            }
        }
    }
    fixture.cleanup().await
}

/// An orphan staged-source request beside an unfinished first generation
/// is refused before its population.
///
/// The schema-2 first generation at floor 1 is not READY and has no stage,
/// and the pointer records a staged-source request at its header.
/// Inspection reports the request beside the unfinished generation, and
/// the schema-2 writer that would populate it, the older schema-1 binary
/// its floor admits, and their owners and readers all refuse with
/// `staged_source_without_stage`, so no population marks the generation
/// READY beside the request. Without the request the writer populates it.
#[tokio::test]
#[ignore = "requires ZINDER_TEST_POSTGRES_DATABASE_URL"]
async fn an_orphan_staged_source_request_refuses_an_unfinished_first_generation() -> Result<()> {
    let fixture = WalletFixture::setup("winspect_req_orphan_first").await?;
    let first = fixture.first.clone();
    fixture.reset().await?;
    fixture.provision_wallet(&first, 2, 1).await?;
    fixture.point(&first, None).await?;
    let active = wallet_header(2, 1)?;
    let building = pair(unfinished(active), None);
    assert_eq!(fixture.observe().await?, building);
    // Without a request the writer populates the generation.
    assert_writer_rebuilds_with_canonical_input(
        &support(2, 1)?,
        &building,
        active,
        "first population",
    );
    fixture
        .record(&wallet_values(2, 1, "staged_source", "cursor_expired"))
        .await?;
    let request = expired(active)?;
    let observation = fixture.observe().await?;
    assert_eq!(observation, building.with_replacement_request(request));
    let orphan = RefusalReason::ReplacementRequestInvalid {
        request_defect: RequestDefect::StagedSourceWithoutStage,
    };
    for (binary, floor) in [(2, 1), (1, 1)] {
        for (owner, context) in owner_modes(&support(binary, floor)?) {
            assert_refused_for_every_role(
                &context.assess(observation),
                &orphan,
                &format!("B{binary} {owner:?}"),
            );
        }
    }
    fixture.cleanup().await
}

/// A stage, if any, as `(schema, floor)`, and the request columns as a SQL
/// row expression.
type RecordedColumns = (&'static str, Option<(i32, i32)>, String);

/// Request columns that are neither all null nor complete, or that name an
/// unknown target or reason.
fn partial_or_unknown_requests() -> Vec<RecordedColumns> {
    let regtest = regtest_name();
    let trigger = |schema, floor, reason| wallet_values(schema, floor, reason, "fence_diverged");
    vec![
        (
            "identity only",
            None,
            "'wallet', NULL, NULL, NULL, NULL, NULL".to_owned(),
        ),
        (
            "no reason detail",
            None,
            format!("'wallet', '{regtest}', 1, 1, 'rebuild_trigger', NULL"),
        ),
        (
            "no floor",
            None,
            format!("'wallet', '{regtest}', 1, NULL, 'rebuild_trigger', 'fence_diverged'"),
        ),
        (
            "unknown identity",
            None,
            request_values(
                ("wallets", regtest, 1, 1),
                "rebuild_trigger",
                "fence_diverged",
            ),
        ),
        (
            "unknown network",
            None,
            request_values(
                ("wallet", "zcash-regtest2", 1, 1),
                "rebuild_trigger",
                "fence_diverged",
            ),
        ),
        ("schema zero", None, trigger(0, 1, "rebuild_trigger")),
        ("floor above schema", None, trigger(1, 2, "rebuild_trigger")),
        ("unknown reason", None, trigger(1, 1, "trigger")),
        ("padded reason", None, trigger(1, 1, "rebuild_trigger ")),
    ]
}

/// Request columns that are oversized, name a standing that never requires
/// a fresh generation, or name a standing a wallet stage never reports,
/// beside a stage or beside none.
fn oversized_or_unrequestable_requests() -> Vec<RecordedColumns> {
    let stage = Some((2, 1));
    let regtest = regtest_name();
    vec![
        (
            "oversized identity",
            None,
            format!(
                "'wallet' || repeat('x', 200000), '{regtest}', 1, 1, \
                 'rebuild_trigger', 'fence_diverged'"
            ),
        ),
        (
            "oversized detail",
            stage,
            format!(
                "'wallet', '{regtest}', 2, 1, 'staged_source', \
                 'cursor_expired' || repeat('x', 200000)"
            ),
        ),
        (
            "unrequestable standing",
            stage,
            wallet_values(2, 1, "staged_source", "behind_source"),
        ),
        (
            "unrequestable standing without a stage",
            None,
            wallet_values(1, 1, "staged_source", "behind_source"),
        ),
        (
            "wallet replay-stopped request without a stage",
            None,
            wallet_values(1, 1, "staged_source", "replay_stopped"),
        ),
        (
            "wallet replay-stopped request",
            stage,
            wallet_values(2, 1, "staged_source", "replay_stopped"),
        ),
        (
            "testnet wallet replay-stopped request",
            stage,
            request_values(
                ("wallet", testnet_name(), 2, 1),
                "staged_source",
                "replay_stopped",
            ),
        ),
    ]
}

/// Malformed request columns damage the pointer.
///
/// Inspection reports the root as unrecognized and names no generation,
/// and every role refuses in either owner mode: none treats the columns as
/// no request, and no owner initializes the store.
#[tokio::test]
#[ignore = "requires ZINDER_TEST_POSTGRES_DATABASE_URL"]
async fn a_malformed_request_damages_the_pointer_and_never_reads_as_no_request() -> Result<()> {
    let fixture = WalletFixture::setup("winspect_req_malformed").await?;
    let unrecognized = StoreObservation::new(StoreContents::Unrecognized);
    let refused = RefusalReason::RebuildRequired {
        cause: RebuildCause::Unrecognized,
    };
    let mut cases = partial_or_unknown_requests();
    cases.extend(oversized_or_unrequestable_requests());
    for (case, stage, values) in cases {
        fixture.serve((1, 1), stage).await?;
        assert_ne!(
            fixture.observe().await?,
            unrecognized,
            "{case}: the store serves"
        );
        fixture.record(&values).await?;
        let inspection = fixture.inspect().await?;
        assert_eq!(inspection.observation(), unrecognized, "{case}");
        assert_eq!(inspection.active_generation(), None, "{case}");
        assert_eq!(inspection.staged_generation(), None, "{case}");
        for binary in [wallet_schema_support(), support(2, 1)?] {
            for (owner, context) in owner_modes(&binary) {
                assert_refused_for_every_role(
                    &context.assess(inspection.observation()),
                    &refused,
                    &format!("{case} {owner:?}"),
                );
            }
        }
    }
    // Clearing every request column restores the pair.
    fixture.serve((1, 1), Some((2, 1))).await?;
    fixture.record("NULL, NULL, NULL, NULL, NULL, NULL").await?;
    assert_eq!(
        fixture.observe().await?,
        pair(
            ready(wallet_header(1, 1)?),
            Some(unfinished(wallet_header(2, 1)?))
        )
    );
    fixture.cleanup().await
}

/// A READY active generation at `active` beside an unfinished schema-2
/// stage at floor 1, with a `replay_stopped` staged-source request for
/// `target` at schema 2, floor 1 recorded.
async fn serve_replay_stopped(
    fixture: &WalletFixture,
    active: (i32, i32),
    target: (&str, &str),
) -> Result<()> {
    fixture.serve(active, Some((2, 1))).await?;
    fixture
        .record(&request_values(
            (target.0, target.1, 2, 1),
            "staged_source",
            "replay_stopped",
        ))
        .await
}

/// A `replay_stopped` request for a materialized-view target is a valid
/// foreign request.
///
/// A view stage can hold a replay-stop marker, so inspection reports the
/// request beside the pair the pointer names. The decision refuses the
/// writer and owner that would act on it as a foreign target in either
/// owner mode, readers keep serving the READY active generation, and the
/// status document names the request and the refusal, never a rebuild.
#[tokio::test]
#[ignore = "requires ZINDER_TEST_POSTGRES_DATABASE_URL"]
async fn a_replay_stopped_request_for_views_is_refused_as_foreign_while_readers_serve() -> Result<()>
{
    let fixture = WalletFixture::setup("winspect_req_views_stop").await?;
    serve_replay_stopped(&fixture, (2, 1), ("materialized-views", regtest_name())).await?;
    let active = wallet_header(2, 1)?;
    let stage = wallet_header(2, 1)?;
    let views = header(StoreIdentity::MaterializedViews, NETWORK, 2)?;
    let request = ReplacementRequest::for_staged_source(views, SourceStanding::ReplayStopped)
        .ok_or_else(|| eyre!("a stopped replay requires a fresh generation"))?;
    let inspection = fixture.inspect().await?;
    assert_eq!(
        inspection.observation(),
        pair(ready(active), Some(unfinished(stage))).with_replacement_request(request)
    );
    assert_eq!(
        inspection.staged_generation().map(report),
        Some((
            fixture.second.as_str(),
            GenerationSlot::Staged,
            unfinished(stage)
        ))
    );
    let refused = RefusalReason::ReplacementRequestInvalid {
        request_defect: RequestDefect::ForeignTarget,
    };
    for (owner, context) in owner_modes(&support(2, 1)?) {
        let assessment = context.assess(inspection.observation());
        for role in [AdmissionRole::Writer, AdmissionRole::SchemaOwner] {
            assert_eq!(
                assessment.disposition(role),
                Disposition::Refuse(refused.clone()),
                "{owner:?} {role:?}"
            );
        }
        assert_serving(
            &assessment,
            AdmissionRole::Reader,
            active,
            &format!("{owner:?}"),
        );
        let document = json(&assessment)?;
        assert!(
            document.contains(&recorded_json(request)?)
                && document.contains(r#""reason":{"staged_source":"replay_stopped"}"#)
                && document.contains(
                    r#""remedy":"clear_replacement_request","refusal":{"request_defect":"foreign_target"}}"#
                )
                && !document.contains("prepare_rebuild"),
            "{owner:?}: {document}"
        );
    }
    fixture.cleanup().await
}

/// A `replay_stopped` request for a wallet target damages the pointer.
///
/// A wallet stage never holds a replay-stop marker, so no wallet writer
/// records the request. Were it decoded, the owner would stage it; instead
/// inspection reports the root as unrecognized and names no generation,
/// every role refuses in either owner mode, and the status document names
/// neither the request nor a rebuild.
#[tokio::test]
#[ignore = "requires ZINDER_TEST_POSTGRES_DATABASE_URL"]
async fn a_replay_stopped_request_for_a_wallet_damages_the_pointer() -> Result<()> {
    let fixture = WalletFixture::setup("winspect_req_wallet_stop").await?;
    let active = wallet_header(1, 1)?;
    let stage = wallet_header(2, 1)?;
    let wallet = wallet_header(2, 1)?;
    let impossible = ReplacementRequest::for_staged_source(wallet, SourceStanding::ReplayStopped)
        .ok_or_else(|| eyre!("a stopped replay requires a fresh generation"))?;
    // The pair with the request decoded would authorize a rebuild.
    let decoded = pair(ready(active), Some(unfinished(stage))).with_replacement_request(impossible);
    assert_eq!(
        assess(support(2, 1)?, &decoded).disposition(AdmissionRole::SchemaOwner),
        Disposition::Perform(SchemaWork::PrepareRebuild(wallet))
    );
    let unrecognized = StoreObservation::new(StoreContents::Unrecognized);
    let refused = RefusalReason::RebuildRequired {
        cause: RebuildCause::Unrecognized,
    };
    for network in [regtest_name(), testnet_name()] {
        serve_replay_stopped(&fixture, (1, 1), ("wallet", network)).await?;
        let inspection = fixture.inspect().await?;
        assert_eq!(inspection.observation(), unrecognized, "{network}");
        assert_eq!(inspection.active_generation(), None, "{network}");
        assert_eq!(inspection.staged_generation(), None, "{network}");
        for binary in [wallet_schema_support(), support(2, 1)?] {
            for (owner, context) in owner_modes(&binary) {
                let label = format!("{network} {owner:?}");
                let assessment = context.assess(inspection.observation());
                assert_refused_for_every_role(&assessment, &refused, &label);
                let document = json(&assessment)?;
                assert!(
                    document.contains(r#""replacement_request":null,"#)
                        && !document.contains("replay_stopped")
                        && !document.contains("prepare_rebuild"),
                    "{label}: {document}"
                );
            }
        }
    }
    fixture.cleanup().await
}
