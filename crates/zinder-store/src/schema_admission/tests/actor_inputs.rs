//! The actor performs work that reads inputs only after its process
//! observed them. An omitted observation is never evidence that an input
//! exists, while an explicit empty or partial one refuses as before.

use super::*;

/// The roles that perform work `actor` owns.
fn acting(actor: Actor) -> &'static [AdmissionRole] {
    match actor {
        Actor::StoreWriter => &[AdmissionRole::Writer, AdmissionRole::SchemaOwner],
        Actor::DerivedWriter => &[AdmissionRole::Writer],
        Actor::OwnerJob | Actor::OwnerCommand => &[AdmissionRole::SchemaOwner],
    }
}

/// What a role that does not perform `actor`'s work does while it is
/// pending or blocked.
fn bystander(actor: Actor, role: AdmissionRole, code: ReasonCode) -> Disposition {
    if actor == Actor::DerivedWriter && role == AdmissionRole::SchemaOwner {
        Disposition::NoOwnerWork
    } else {
        Disposition::Wait(code)
    }
}

fn pending_work(assessment: &SchemaAssessment) -> TestResult<(Actor, SchemaWork)> {
    let AdmissionDecision::Pending { actor, work } = assessment.decision() else {
        return Err(format!(
            "expected pending work, got {:?}",
            assessment.decision()
        ));
    };
    Ok((*actor, work.clone()))
}

/// Checks work that reads `inputs` with and without observed inputs.
///
/// Unobserved, the actor checks them; confirmed, it performs; observed
/// missing, entirely or in part, it refuses. The decision and every other
/// role are the same whether or not the inputs were observed, and so is the
/// status document, except that it names the owner command only once the
/// owner would perform the work.
fn assert_needs_inputs(
    label: &str,
    base: &AdmissionContext,
    observation: &StoreObservation,
    expected: &SchemaWork,
    inputs: &[RequiredInput],
) -> TestResult {
    let unobserved = base.assess(*observation);
    let confirmed = base
        .clone()
        .with_available_inputs(inputs.iter().copied())
        .assess(*observation);
    let (actor, work) = pending_work(&unobserved)?;
    assert_eq!(&work, expected, "{label}");
    assert_eq!(unobserved.decision(), confirmed.decision(), "{label}");
    assert_only_the_command_differs(label, actor, &unobserved, &confirmed)?;
    let code = work.code();

    for role in SERVING_ROLES {
        let (when_unobserved, when_confirmed) = if acting(actor).contains(&role) {
            (
                Disposition::CheckInputs(inputs.to_vec()),
                Disposition::Perform(work.clone()),
            )
        } else {
            let other = bystander(actor, role, code);
            (other.clone(), other)
        };
        assert_eq!(
            unobserved.disposition(role),
            when_unobserved,
            "{label}: {role:?} with unobserved inputs"
        );
        assert_eq!(
            confirmed.disposition(role),
            when_confirmed,
            "{label}: {role:?} with confirmed inputs"
        );
    }
    for assessment in [&unobserved, &confirmed] {
        assert_eq!(
            assessment.disposition(AdmissionRole::Inspector),
            Disposition::Report,
            "{label}"
        );
    }

    // Observed, but none or only some of the inputs are there.
    let mut observations = vec![(Vec::new(), inputs.to_vec())];
    if let [first, rest @ ..] = inputs
        && !rest.is_empty()
    {
        observations.push((vec![*first], rest.to_vec()));
    }
    for (available, missing) in observations {
        let short = base
            .clone()
            .with_available_inputs(available)
            .assess(*observation);
        let reason = RefusalReason::UpgradeInputMissing { missing };
        assert_eq!(
            short.decision(),
            &AdmissionDecision::Blocked {
                actor,
                work: work.clone(),
                unmet: vec![reason.clone()],
            },
            "{label}"
        );
        for role in SERVING_ROLES {
            let expected = if acting(actor).contains(&role) {
                Disposition::Refuse(reason.clone())
            } else {
                bystander(actor, role, code)
            };
            assert_eq!(short.disposition(role), expected, "{label}: {role:?}");
        }
        assert!(json(&short)?.contains(r#""outcome":"blocked""#), "{label}");
    }
    Ok(())
}

/// The status document is the same whether or not the inputs were
/// observed, except that it names `actor`'s command only once the owner
/// would perform the work.
fn assert_only_the_command_differs(
    label: &str,
    actor: Actor,
    unobserved: &SchemaAssessment,
    confirmed: &SchemaAssessment,
) -> TestResult {
    let unnamed = json(unobserved)?;
    assert!(unnamed.contains(r#""command":null"#), "{label}: {unnamed}");
    let expected = actor.command().map_or_else(
        || unnamed.clone(),
        |command| unnamed.replace(r#""command":null"#, &format!(r#""command":"{command}""#)),
    );
    assert_eq!(expected, json(confirmed)?, "{label}");
    Ok(())
}

/// Work that reads no input: the actor performs it whether or not inputs
/// were observed.
fn assert_needs_no_inputs(
    label: &str,
    base: &AdmissionContext,
    observation: &StoreObservation,
    expected: &SchemaWork,
) -> TestResult {
    for context in [base.clone(), base.clone().with_available_inputs([])] {
        let assessment = context.assess(*observation);
        let (actor, work) = pending_work(&assessment)?;
        assert_eq!(&work, expected, "{label}");
        for role in SERVING_ROLES {
            let expected = if acting(actor).contains(&role) {
                Disposition::Perform(work.clone())
            } else {
                bystander(actor, role, work.code())
            };
            assert_eq!(assessment.disposition(role), expected, "{label}: {role:?}");
        }
    }
    Ok(())
}

fn plain_contexts(binary: &SchemaSupport, engine: StoreEngine) -> Vec<AdmissionContext> {
    let mut contexts = vec![AdmissionContext::new(binary.clone(), NETWORK)];
    if engine == StoreEngine::Postgres {
        contexts.push(AdmissionContext::new(binary.clone(), NETWORK).with_owner_job());
    }
    contexts
}

#[test]
fn canonical_work_checks_only_the_inputs_its_plan_reads() -> TestResult {
    let reading = vec![
        step(1, 2, 1)?
            .requiring(RequiredInput::Node)
            .requiring(RequiredInput::CanonicalStore),
        step(2, 3, 3)?,
    ];
    let both = [RequiredInput::Node, RequiredInput::CanonicalStore];
    for engine in ENGINES {
        let plain = canonical_v3(engine)?;
        let reads = support(engine, StoreIdentity::Canonical, 3, 3, reading.clone())?;
        for context in plain_contexts(&plain, engine) {
            let fresh = context.assess(StoreObservation::new(StoreContents::Empty));
            let (_, initialize) = pending_work(&fresh)?;
            assert_needs_no_inputs(
                "canonical initialization",
                &context,
                &StoreObservation::new(StoreContents::Empty),
                &initialize,
            )?;
            let upgrade = context.assess(StoreObservation::new(canonical(1, 1)?));
            let (_, upgrade) = pending_work(&upgrade)?;
            assert_needs_no_inputs(
                "an upgrade that reads nothing",
                &context,
                &StoreObservation::new(canonical(1, 1)?),
                &upgrade,
            )?;
        }
        for context in plain_contexts(&reads, engine) {
            for (label, observation) in [
                ("a fresh upgrade", StoreObservation::new(canonical(1, 1)?)),
                (
                    "a resumed upgrade",
                    journaled(canonical(1, 1)?, journal(1, 2, 1)?),
                ),
            ] {
                let (_, work) =
                    pending_work(&with_every_input(context.clone()).assess(observation))?;
                let label = format!("{engine:?} {label}");
                assert_needs_inputs(&label, &context, &observation, &work, &both)?;
            }
        }
    }
    Ok(())
}

#[test]
fn derived_data_work_needs_observed_inputs_on_both_engines() -> TestResult {
    let older = |identity| header(identity, 1, 1);
    for engine in ENGINES {
        for identity in DERIVED {
            let binary = support(engine, identity, 2, 2, Vec::new())?;
            let target = header(identity, 2, 2)?;
            let rebuild = SchemaWork::RebuildDerived(target);
            for context in plain_contexts(&binary, engine) {
                let label = |case: &str| format!("{engine:?} {identity:?} {case}");
                let canonical = [RequiredInput::CanonicalStore];

                let empty = StoreObservation::new(StoreContents::Empty);
                let initialize = SchemaWork::Initialize(target);
                match engine {
                    StoreEngine::RocksDb => assert_needs_inputs(
                        &label("initialization"),
                        &context,
                        &empty,
                        &initialize,
                        &canonical,
                    )?,
                    StoreEngine::Postgres => assert_needs_no_inputs(
                        &label("owner initialization"),
                        &context,
                        &empty,
                        &initialize,
                    )?,
                }

                let first = StoreObservation::from(unfinished(target));
                assert_needs_inputs(
                    &label("first population"),
                    &context,
                    &first,
                    &rebuild,
                    &canonical,
                )?;

                let obsolete = StoreObservation::new(StoreContents::Header(older(identity)?));
                match engine {
                    StoreEngine::RocksDb => assert_needs_inputs(
                        &label("replacement"),
                        &context,
                        &obsolete,
                        &rebuild,
                        &canonical,
                    )?,
                    StoreEngine::Postgres => assert_needs_no_inputs(
                        &label("owner preparing a replacement"),
                        &context,
                        &obsolete,
                        &SchemaWork::PrepareRebuild(target),
                    )?,
                }

                assert_needs_inputs(
                    &label("staged rebuild"),
                    &context,
                    &staged_beside(older(identity)?, target),
                    &rebuild,
                    &canonical,
                )?;
            }
        }
    }
    Ok(())
}

#[test]
fn every_rebuild_input_is_checked_and_a_finished_stage_reads_the_canonical_store() -> TestResult {
    for engine in ENGINES {
        for identity in DERIVED {
            let requirements = RebuildRequirements::new().requiring(RequiredInput::Node);
            let binary = support(engine, identity, 2, 2, Vec::new())?
                .with_rebuild_requirements(requirements)
                .ok_or("derived requirements")?;
            let target = header(identity, 2, 2)?;
            for context in plain_contexts(&binary, engine) {
                assert_needs_inputs(
                    &format!("{engine:?} {identity:?} staged rebuild"),
                    &context,
                    &staged_beside(header(identity, 1, 1)?, target),
                    &SchemaWork::RebuildDerived(target),
                    &[RequiredInput::CanonicalStore, RequiredInput::Node],
                )?;
            }
        }
    }
    // A finished staged store is validated, caught up, and switched only by
    // reading its canonical source; catching up also reads the rebuild's
    // other sources. None of them reserves rebuild space.
    for identity in DERIVED {
        let requirements = RebuildRequirements::new().requiring(RequiredInput::Node);
        let binary = support(StoreEngine::RocksDb, identity, 2, 2, Vec::new())?
            .with_rebuild_requirements(requirements)
            .ok_or("derived requirements")?;
        let target = header(identity, 2, 2)?;
        let active = header(identity, 1, 1)?;
        let interrupted = |(stage, found)| {
            staged_with(
                &StoreObservation::new(StoreContents::Header(active)),
                stage,
                found,
            )
        };
        let cases = [
            (
                (ready(target), None),
                SchemaWork::CheckStagedSource(target),
                CANONICAL.as_slice(),
            ),
            (
                (
                    ready(target),
                    Some(finished_evidence(SourceBinding::Matches, 9, 1)?),
                ),
                SchemaWork::PromoteDerived(target),
                CANONICAL.as_slice(),
            ),
            (
                (
                    ready(target),
                    Some(evidence(SourceBinding::Matches, 8, 1, Some(9))?),
                ),
                SchemaWork::CatchUpDerived(target),
                [RequiredInput::CanonicalStore, RequiredInput::Node].as_slice(),
            ),
        ];
        for (stage, work, inputs) in cases {
            let context = AdmissionContext::new(binary.clone(), NETWORK).with_free_bytes(0);
            assert_needs_inputs(
                &format!("{identity:?} {work:?}"),
                &context,
                &interrupted(stage),
                &work,
                inputs,
            )?;
        }
    }
    Ok(())
}

const CANONICAL: [RequiredInput; 1] = [RequiredInput::CanonicalStore];

/// A measured shortfall still refuses the actor before any input check,
/// because refusing needs no evidence that the inputs exist.
#[test]
fn a_space_shortfall_refuses_whether_or_not_inputs_were_observed() -> TestResult {
    for engine in ENGINES {
        let requirements = RebuildRequirements::new().with_space_bytes(Estimate::AtMost(10));
        let binary = support(engine, StoreIdentity::Wallet, 2, 2, Vec::new())?
            .with_rebuild_requirements(requirements)
            .ok_or("derived requirements")?;
        let short = RefusalReason::InsufficientSpace {
            required_bytes: 10,
            available_bytes: 9,
        };
        let observation = staged_beside(
            header(StoreIdentity::Wallet, 1, 1)?,
            header(StoreIdentity::Wallet, 2, 2)?,
        );
        let assessment = AdmissionContext::new(binary, NETWORK)
            .with_free_bytes(9)
            .assess(observation);
        assert_eq!(
            assessment.disposition(AdmissionRole::Writer),
            Disposition::Refuse(short),
            "{engine:?}"
        );
        assert_eq!(
            assessment.disposition(AdmissionRole::Reader),
            Disposition::Wait(ReasonCode::RebuildRequired),
            "{engine:?}"
        );
    }
    Ok(())
}

/// The status document names the owner command only when running it would
/// perform the work.
///
/// A PostgreSQL schema owner without an owner job runs the command for its
/// upgrade once its process observed the node the plan reads; until then
/// it checks inputs, and the document names no command, although the work
/// is pending. Owner work that reads no input, such as staging a derived
/// generation, names the command at once. An owner job, observed missing
/// inputs that block the owner, and a derived writer's work never name it.
#[test]
fn the_owner_command_is_named_only_when_the_owner_performs() -> TestResult {
    let reading = vec![
        step(1, 2, 1)?.requiring(RequiredInput::Node),
        step(2, 3, 3)?,
    ];
    let reads = support(
        StoreEngine::Postgres,
        StoreIdentity::Canonical,
        3,
        3,
        reading,
    )?;
    let upgrade = StoreObservation::new(canonical(1, 1)?);
    let manual = AdmissionContext::new(reads.clone(), NETWORK);
    let named = format!(r#""command":"{POSTGRES_OWNER_COMMAND}""#);
    let cases = [
        ("unobserved inputs", manual.clone(), false),
        (
            "observed inputs",
            manual.clone().with_available_inputs([RequiredInput::Node]),
            true,
        ),
        (
            "an owner job",
            AdmissionContext::new(reads, NETWORK)
                .with_owner_job()
                .with_available_inputs([RequiredInput::Node]),
            false,
        ),
        ("missing inputs", manual.with_available_inputs([]), false),
    ];
    for (label, context, names) in cases {
        let assessment = context.assess(upgrade);
        let document = json(&assessment)?;
        assert_eq!(
            document.contains(&named),
            names,
            "{label}: {:?} {document}",
            assessment.disposition(AdmissionRole::SchemaOwner)
        );
        assert_eq!(
            document.contains(r#""command":null"#),
            !names,
            "{label}: {document}"
        );
    }

    for identity in DERIVED {
        let obsolete = StoreObservation::new(StoreContents::Header(header(identity, 1, 1)?));
        let owner = AdmissionContext::new(
            support(StoreEngine::Postgres, identity, 2, 2, Vec::new())?,
            NETWORK,
        );
        let staging = owner.assess(obsolete);
        assert!(
            matches!(
                staging.disposition(AdmissionRole::SchemaOwner),
                Disposition::Perform(SchemaWork::PrepareRebuild(_))
            ),
            "{identity:?}"
        );
        assert!(json(&staging)?.contains(&named), "{identity:?}");
        let populating = owner.assess(StoreObservation::from(unfinished(header(identity, 2, 2)?)));
        assert_eq!(
            populating.disposition(AdmissionRole::SchemaOwner),
            Disposition::NoOwnerWork,
            "{identity:?}"
        );
        assert!(
            json(&populating)?.contains(r#""command":null"#),
            "{identity:?}"
        );
    }
    Ok(())
}
