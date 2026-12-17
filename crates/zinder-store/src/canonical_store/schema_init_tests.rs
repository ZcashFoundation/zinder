//! Fresh candidate 1.x initialization through the real canonical builder.
//!
//! Every store here is created by `RocksDbCanonicalBuilder` under
//! [`CanonicalSchemaAdmission::CandidateV1`], loaded with real blocks, and
//! published READY through the same calls the canonical writer makes. No test
//! writes the header itself: the builder records the one the shared decision
//! returns for an empty location, and the writer and secondary opens then
//! admit it.

use std::{
    path::Path,
    sync::{
        Barrier,
        atomic::{AtomicBool, AtomicUsize, Ordering},
    },
    time::{Duration, Instant},
};

use rust_rocksdb::{DB, Options};
use zinder_core::{BlockHash, BlockHeight, BlockId, Network};

use super::{
    CanonicalReorgPolicy, CanonicalStoreBuildPlan, CanonicalStoreError, RocksDbCanonicalBuilder,
    RocksDbCanonicalStore,
    live_replacement_tests::{baseline_publication, loaded_build, published_store},
    rocksdb::{
        STORE_CONTROL_KEY, canonical_store_path, create_fresh_directory,
        initialize_fresh_candidate_store,
    },
    schema_open::CanonicalSchemaAdmission,
    schema_open_tests::{
        Additions, NETWORK, REORG_WINDOW, TestResult, activations, canonical_header, disposition,
        fixture, header, journal, open_reader, open_writer, read_header, schema, snapshot,
    },
    schema_probe::{MIGRATION_JOURNAL_KEY, STORE_HEADER_KEY, encode_journal},
    stored_set::CANONICAL_DATA_COLUMN_FAMILIES,
};
use crate::{
    RawBlobRetention, RocksDbIoMode, RocksDbResourceBudget,
    schema_admission::{
        Disposition, JournalConflict, ReasonCode, RebuildCause, RefusalReason, StoreContents,
        StoreHeader, StoreIdentity, StoreObservation,
    },
};

const TRUSTED_FRESH_CRASH_CHILD: &str =
    "canonical_store::schema_init_tests::trusted_fresh_build_crash_child_process";
const COLD_CERTIFIED_CRASH_CHILD: &str =
    "canonical_store::schema_init_tests::cold_certified_build_crash_child_process";

const BUILD_TIP: BlockHeight = BlockHeight::new(4);
const SETTLED: BlockHeight = BlockHeight::new(2);

/// What a refused build must have returned.
type Expected<'a> = Box<dyn Fn(&TestResult<RocksDbCanonicalBuilder>) -> bool + 'a>;

/// The header the baseline binary must initialize on [`NETWORK`].
fn baseline_header() -> TestResult<StoreHeader> {
    Ok(
        StoreHeader::new(StoreIdentity::Canonical, NETWORK, schema(1)?, schema(1)?)
            .ok_or("floor above schema")?,
    )
}

/// How a test publishes a loaded build.
#[derive(Clone, Copy, Debug)]
enum Publication {
    /// The canonical writer's path: evidence the fresh build holds.
    TrustedFresh,
    /// Cold certification of every family.
    ColdCertified,
}

fn publish(
    builder: RocksDbCanonicalBuilder,
    publication: Publication,
) -> TestResult<RocksDbCanonicalStore> {
    let validated = match publication {
        Publication::TrustedFresh => builder.prepare_trusted_fresh_publication()?,
        Publication::ColdCertified => builder.prepare_cold_certified_publication()?,
    };
    let prepared = validated.prepare_baseline(baseline_publication(SETTLED)?)?;
    Ok(validated.publish_baseline(prepared)?)
}

fn candidate_build(path: &Path) -> TestResult<RocksDbCanonicalBuilder> {
    loaded_build(
        path,
        REORG_WINDOW,
        BUILD_TIP,
        CanonicalSchemaAdmission::CandidateV1,
    )
}

#[expect(
    clippy::disallowed_methods,
    reason = "observes throwaway stores this test created"
)]
fn observe(path: &Path) -> TestResult<StoreObservation> {
    Ok(RocksDbCanonicalStore::observe_schema(path)?)
}

/// Requires the exact compiled column-family set and no family for any
/// writer to keep.
#[expect(
    clippy::disallowed_methods,
    reason = "lists the families of throwaway stores this test created"
)]
fn assert_exact_inventory(
    path: &Path,
    admitted: crate::schema_admission::AdmittedSchema,
) -> TestResult {
    let inventory = RocksDbCanonicalStore::admitted_inventory(path, admitted)?;
    assert_eq!(inventory.preserved(), [] as [String; 0]);
    let mut expected: Vec<String> = CANONICAL_DATA_COLUMN_FAMILIES
        .iter()
        .map(|family| (*family).to_owned())
        .chain([rust_rocksdb::DEFAULT_COLUMN_FAMILY_NAME.to_owned()])
        .collect();
    expected.sort();
    assert_eq!(inventory.column_families(), expected.as_slice());
    Ok(())
}

fn admitted_header(observation: &StoreObservation) -> TestResult<StoreHeader> {
    let expected = StoreObservation::new(StoreContents::Header(baseline_header()?));
    assert_eq!(observation, &expected);
    baseline_header()
}

#[test]
fn a_fresh_candidate_build_initializes_its_header_and_publishes_a_store_both_roles_admit()
-> TestResult {
    for publication in [Publication::TrustedFresh, Publication::ColdCertified] {
        assert_fresh_lifecycle(publication, None)
            .map_err(|error| format!("{publication:?}: {error}"))?;
    }
    Ok(())
}

/// A filesystem that refuses `O_DIRECT` gets a buffered store from the same
/// direct-preferring budget, rather than a failed engine open that leaves
/// the store's first files behind.
#[cfg(target_os = "linux")]
#[test]
fn a_fresh_candidate_build_on_a_filesystem_without_direct_io_creates_a_buffered_store() -> TestResult
{
    assert_eq!(
        RocksDbResourceBudget::for_local_tests().preferred_io_mode,
        RocksDbIoMode::Direct
    );
    let _refusal = crate::kv::direct_io_refusal::refuse();
    for publication in [Publication::TrustedFresh, Publication::ColdCertified] {
        assert_fresh_lifecycle(publication, Some(RocksDbIoMode::Buffered))
            .map_err(|error| format!("{publication:?}: {error}"))?;
    }
    Ok(())
}

/// Builds, publishes, and reopens a fresh candidate store. With
/// `expected_io_mode`, the build must have opened in that mode under the
/// local test budget.
fn assert_fresh_lifecycle(
    publication: Publication,
    expected_io_mode: Option<RocksDbIoMode>,
) -> TestResult {
    let temporary = tempfile::TempDir::new()?;
    let path = temporary.path().join("canonical");
    assert_eq!(observe(&path)?, StoreObservation::new(StoreContents::Empty));

    // The build records the decision's header before it loads any data, and
    // keeps it while the blocks load.
    let builder = candidate_build(&path)?;
    if let Some(expected_io_mode) = expected_io_mode {
        assert_eq!(builder.bounded_open.io_mode, expected_io_mode);
        assert_eq!(
            builder.resource_budget,
            RocksDbResourceBudget::for_local_tests()
        );
    }
    let admitted = builder.admitted_schema.ok_or("candidate admission")?;
    assert_eq!(admitted.store(), admitted_header(&observe(&path)?)?);
    assert!(!admitted.has_newer_additions());
    assert_exact_inventory(&path, admitted)?;

    let store = publish(builder, publication)?;
    assert_eq!(store.admitted_schema(), Some(admitted));
    let fence = store.event_fence();
    drop(store);
    let header_bytes = read_header(&path)?.ok_or("header after publication")?;
    assert_eq!(header_bytes, baseline_header()?.encode());
    assert_exact_inventory(&path, admitted)?;

    // The shipping 0.x writer does not know the header and changes nothing.
    let activations = activations()?;
    let before = snapshot(&path)?;
    assert!(matches!(
        open_writer(&path, &activations, CanonicalSchemaAdmission::ZeroX)?,
        Err(CanonicalStoreError::AdmissionRefused { reason, .. })
            if reason.contains("unexpected default-column-family key")
    ));
    assert_eq!(snapshot(&path)?, before);

    // A writer of another network refuses it from the header alone.
    let regtest = super::test_network_upgrade_activations(Network::ZcashRegtest)?;
    assert_eq!(
        disposition(open_writer(
            &path,
            &regtest,
            CanonicalSchemaAdmission::CandidateV1
        )?)?,
        Disposition::Refuse(RefusalReason::ChainEpochNetworkMismatch { found: NETWORK })
    );
    assert_eq!(snapshot(&path)?, before);

    // The candidate writer and a secondary beside it admit the store.
    let mut writer = open_writer(&path, &activations, CanonicalSchemaAdmission::CandidateV1)??;
    writer.accept_admission();
    assert_eq!(writer.admitted_schema(), Some(admitted));
    assert_eq!(writer.event_fence(), fence);
    let mut reader = open_reader(
        &path,
        &temporary.path().join("secondary"),
        CanonicalSchemaAdmission::CandidateV1,
    )??;
    assert_eq!(reader.admitted_schema(), Some(admitted));
    reader.try_catch_up()?;
    assert_eq!(reader.event_fence(), fence);
    drop(reader);
    drop(writer);
    assert_eq!(read_header(&path)?, Some(header_bytes));
    Ok(())
}

/// How a build that lost the location to a competing build failed.
#[derive(Clone, Copy, Debug, Eq, Hash, PartialEq)]
enum LostLocation {
    /// Its directory creation, or the emptiness check after it, found the
    /// location taken.
    NotFresh,
    /// Its observation read the winner's store while the winner changed it.
    ChangedDuringOpen,
    /// Another transient read failure of the observation.
    TransientRead,
    /// Its observation saw the winner's engine before its header.
    Unrecognized,
}

/// Classifies a losing build's failure, or `None` for any other failure.
fn lost_location(error: &CanonicalStoreError) -> Option<LostLocation> {
    if matches!(error, CanonicalStoreError::PathNotFresh { .. }) {
        Some(LostLocation::NotFresh)
    } else if matches!(error, CanonicalStoreError::ChangedDuringOpen { .. }) {
        Some(LostLocation::ChangedDuringOpen)
    } else if matches!(
        error,
        CanonicalStoreError::SchemaNotAdmitted { disposition, .. }
            if **disposition == unrecognized()
    ) {
        Some(LostLocation::Unrecognized)
    } else if error.is_transient_read_failure() {
        Some(LostLocation::TransientRead)
    } else {
        None
    }
}

#[test]
fn exactly_one_of_competing_fresh_builds_initializes_the_location() -> TestResult {
    const BUILDS: usize = 4;
    let temporary = tempfile::TempDir::new()?;
    let path = temporary.path().join("canonical");
    let start = Barrier::new(BUILDS);
    let outcomes: Vec<Result<Result<RocksDbCanonicalBuilder, LostLocation>, String>> =
        std::thread::scope(|scope| {
            let handles: Vec<_> = (0..BUILDS)
                .map(|_| {
                    scope.spawn(|| {
                        start.wait();
                        match candidate_build(&path) {
                            Ok(builder) => Ok(Ok(builder)),
                            // A losing build fails while it observes or
                            // creates the location, never after writing
                            // into the winner's store.
                            Err(error) => error
                                .downcast_ref::<CanonicalStoreError>()
                                .and_then(lost_location)
                                .map(Err)
                                .ok_or_else(|| error.to_string()),
                        }
                    })
                })
                .collect();
            handles
                .into_iter()
                .map(|handle| {
                    handle
                        .join()
                        .unwrap_or_else(|_| Err("a build thread panicked".to_owned()))
                })
                .collect()
        });
    let mut winners = Vec::new();
    for outcome in outcomes {
        if let Ok(builder) = outcome? {
            winners.push(builder);
        }
    }
    assert_eq!(winners.len(), 1, "exactly one build owns the location");
    let builder = winners.pop().ok_or("winning build")?;
    let admitted = builder.admitted_schema.ok_or("candidate admission")?;
    drop(publish(builder, Publication::TrustedFresh)?);
    let writer = open_writer(
        &path,
        &activations()?,
        CanonicalSchemaAdmission::CandidateV1,
    )??;
    assert_eq!(writer.admitted_schema(), Some(admitted));
    Ok(())
}

#[test]
fn a_changed_during_open_observation_is_a_transient_loss_of_the_location() {
    // The competing builds above can lose this way when an observation
    // reads the winner's manifest while the winner extends it; the loss is
    // classified as transient, so a caller may retry and then find the
    // location taken.
    let changed = CanonicalStoreError::ChangedDuringOpen {
        path: "canonical".into(),
    };
    assert!(changed.is_transient_read_failure());
    assert_eq!(
        lost_location(&changed),
        Some(LostLocation::ChangedDuringOpen)
    );
}

#[test]
fn a_fresh_build_holds_the_store_lock_from_engine_creation_until_publication() -> TestResult {
    let temporary = tempfile::TempDir::new()?;
    let path = temporary.path().join("canonical");
    let probe_logs = temporary.path().join("probe-logs");
    std::fs::create_dir(&probe_logs)?;
    let finished = AtomicBool::new(false);
    let refused = AtomicUsize::new(0);
    let (builder, opened) = std::thread::scope(|scope| -> TestResult<_> {
        // A competing primary tries to open the store whenever `CURRENT`
        // exists, which the build's engine creates only after taking the
        // lock. Its info log goes elsewhere, so the attempt changes nothing
        // in the store.
        let prober = scope.spawn(|| {
            let mut opened = 0_usize;
            while !finished.load(Ordering::Acquire) {
                if !path.join("CURRENT").exists() {
                    std::thread::yield_now();
                    continue;
                }
                let Ok(families) = DB::list_cf(&Options::default(), &path) else {
                    continue;
                };
                let mut options = Options::default();
                options.set_db_log_dir(&probe_logs);
                match DB::open_cf(&options, &path, families) {
                    Ok(_) => opened += 1,
                    Err(error) if error.kind() == rust_rocksdb::ErrorKind::IOError => {
                        refused.fetch_add(1, Ordering::AcqRel);
                    }
                    Err(_) => {}
                }
            }
            opened
        });
        let builder = candidate_build(&path);
        // Keep the loaded build open until the prober has met its lock.
        let deadline = Instant::now() + Duration::from_secs(60);
        while refused.load(Ordering::Acquire) == 0 && Instant::now() < deadline {
            std::thread::sleep(Duration::from_millis(1));
        }
        finished.store(true, Ordering::Release);
        let opened = prober.join().map_err(|_| "the prober panicked")?;
        Ok((builder, opened))
    })?;
    let builder = builder?;
    assert_eq!(
        opened, 0,
        "another primary opened the store during the build"
    );
    assert!(
        refused.load(Ordering::Acquire) > 0,
        "the prober never met the build's lock"
    );
    let admitted = builder.admitted_schema.ok_or("candidate admission")?;
    drop(publish(builder, Publication::TrustedFresh)?);
    let writer = open_writer(
        &path,
        &activations()?,
        CanonicalSchemaAdmission::CandidateV1,
    )??;
    assert_eq!(writer.admitted_schema(), Some(admitted));
    Ok(())
}

#[test]
fn a_store_that_appears_after_the_observation_is_refused_not_overwritten() -> TestResult {
    let temporary = tempfile::TempDir::new()?;
    let path = temporary.path().join("canonical");
    // The first build observes an empty location and is told to initialize.
    let observed = CanonicalSchemaAdmission::CandidateV1
        .admit_fresh_location(&path, NETWORK)?
        .ok_or("candidate header")?;
    assert_eq!(observed, baseline_header()?);

    // A competing build initializes and publishes there first.
    drop(publish(candidate_build(&path)?, Publication::TrustedFresh)?);
    let before = snapshot(&path)?;
    // The first build's next step takes ownership by creating the
    // directory, which the competing store now refuses.
    assert!(matches!(
        create_fresh_directory(&path),
        Err(CanonicalStoreError::PathNotFresh { .. })
    ));
    assert!(matches!(
        candidate_build(&path),
        Err(error) if error.to_string().contains("requires a fresh path")
    ));
    assert_eq!(snapshot(&path)?, before);

    // Contents that appear in the build's own directory after it was
    // created and before the engine is created there are refused before the
    // engine runs, so nothing in them changes, not even a lock or log file.
    // No store is adopted, not even one with an empty `default` family or
    // this build's own header.
    let tip = BlockId::new(BUILD_TIP, BlockHash::from_bytes([4; 32]));
    let plan = CanonicalStoreBuildPlan::complete(
        &activations()?,
        0,
        tip,
        RawBlobRetention::All,
        CanonicalReorgPolicy::new(REORG_WINDOW)?,
    )?;
    let raced: [(&str, Option<RacedRecords<'_>>); 4] = [
        ("stray-file", None),
        ("empty-default", Some(&[])),
        ("foreign-record", Some(&[(b"foreign", b"record".to_vec())])),
        (
            "same-header",
            Some(&[(STORE_HEADER_KEY, baseline_header()?.encode())]),
        ),
    ];
    for (name, records) in raced {
        let owned = temporary.path().join(name);
        std::fs::create_dir(&owned)?;
        match records {
            None => std::fs::write(owned.join("notes.txt"), b"not a store")?,
            Some(records) => {
                let foreign = DB::open_default(&owned)?;
                for (key, value) in records {
                    foreign.put(key, value)?;
                }
                foreign.flush()?;
            }
        }
        let before = snapshot(&owned)?;
        let entries = std::fs::read_dir(&owned)?.count();
        assert!(
            matches!(
                initialize_fresh_candidate_store(
                    &canonical_store_path(&owned)?,
                    &plan,
                    [9; 32],
                    RocksDbResourceBudget::for_local_tests(),
                    observed,
                ),
                Err(CanonicalStoreError::PathNotFresh { .. })
            ),
            "{name}"
        );
        assert_eq!(snapshot(&owned)?, before, "{name}");
        assert_eq!(std::fs::read_dir(&owned)?.count(), entries, "{name}");
        if let Some(records) = records {
            let foreign =
                DB::open_cf_for_read_only(&Options::default(), &owned, ["default"], false)?;
            for (key, value) in records {
                assert_eq!(foreign.get(key)?.as_ref(), Some(value), "{name}");
            }
            assert_eq!(foreign.get(STORE_CONTROL_KEY)?, None, "{name}");
        }
    }
    Ok(())
}

#[test]
#[allow(
    clippy::too_many_lines,
    reason = "one table of every non-fresh location the candidate build refuses"
)]
fn a_fresh_candidate_build_refuses_existing_legacy_and_unknown_contents_without_mutation()
-> TestResult {
    let temporary = tempfile::TempDir::new()?;
    let root = temporary.path();

    let ready = root.join("ready-v1");
    drop(publish(
        candidate_build(&ready)?,
        Publication::TrustedFresh,
    )?);
    let building = root.join("building-v1");
    drop(candidate_build(&building)?);
    let legacy = root.join("zero-x");
    drop(published_store(&legacy, REORG_WINDOW, BUILD_TIP, SETTLED)?);
    let unknown = root.join("unknown-rocksdb");
    {
        let db = DB::open_default(&unknown)?;
        db.put(b"foreign", b"record")?;
        db.flush()?;
    }
    let empty = root.join("empty-directory");
    std::fs::create_dir(&empty)?;
    let stray = root.join("stray-file");
    std::fs::create_dir(&stray)?;
    std::fs::write(stray.join("notes.txt"), b"not a store")?;
    let with_header = |name: &str, recorded: Vec<u8>| {
        fixture(
            &root.join(name),
            &Additions {
                records: vec![(STORE_HEADER_KEY, recorded)],
                family: None,
            },
        )
    };
    let wallet = with_header("wallet", header(StoreIdentity::Wallet, NETWORK, 1, 1)?)?;
    let regtest = with_header(
        "regtest",
        header(StoreIdentity::Canonical, Network::ZcashRegtest, 1, 1)?,
    )?;
    let newer = with_header("newer", canonical_header(3, 2)?)?;
    let recorded = journal(1, 2, 1)?;
    let unfinished = fixture(
        &root.join("unfinished"),
        &Additions {
            records: vec![
                (STORE_HEADER_KEY, canonical_header(1, 1)?),
                (MIGRATION_JOURNAL_KEY, encode_journal(recorded)),
            ],
            family: None,
        },
    )?;

    let not_fresh = |outcome: &TestResult<RocksDbCanonicalBuilder>| matches!(outcome, Err(error) if error.to_string().contains("requires a fresh path"));
    let refused = |reason: RefusalReason| {
        move |outcome: &TestResult<RocksDbCanonicalBuilder>| match outcome {
            Err(error) => matches!(
                error.downcast_ref::<CanonicalStoreError>(),
                Some(CanonicalStoreError::SchemaNotAdmitted { disposition, .. })
                    if **disposition == Disposition::Refuse(reason.clone())
            ),
            Ok(_) => false,
        }
    };
    let cases: Vec<(&Path, Expected<'_>)> = vec![
        (&ready, Box::new(not_fresh)),
        (&building, Box::new(not_fresh)),
        (&empty, Box::new(not_fresh)),
        (
            &stray,
            Box::new(refused(RefusalReason::RebuildRequired {
                cause: RebuildCause::Unrecognized,
            })),
        ),
        (
            &legacy,
            Box::new(refused(RefusalReason::RebuildRequired {
                cause: RebuildCause::PreBaseline,
            })),
        ),
        (
            &unknown,
            Box::new(refused(RefusalReason::RebuildRequired {
                cause: RebuildCause::Unrecognized,
            })),
        ),
        (
            &wallet,
            Box::new(refused(RefusalReason::StoreIdentityMismatch {
                found: StoreIdentity::Wallet,
            })),
        ),
        (
            &regtest,
            Box::new(refused(RefusalReason::ChainEpochNetworkMismatch {
                found: Network::ZcashRegtest,
            })),
        ),
        (
            &newer,
            Box::new(refused(RefusalReason::StoreNewerThanBinary {
                minimum_schema: schema(2)?,
            })),
        ),
        (
            &unfinished,
            Box::new(refused(RefusalReason::MigrationInProgress {
                cause: JournalConflict::UnknownStep,
                journal: Some(recorded),
            })),
        ),
    ];
    for (path, expected) in cases {
        let before = snapshot(path)?;
        let entries = std::fs::read_dir(path)?.count();
        let outcome = candidate_build(path);
        assert!(
            expected(&outcome),
            "{}: {:?}",
            path.display(),
            outcome.err()
        );
        assert_eq!(snapshot(path)?, before, "{} changed", path.display());
        assert_eq!(
            std::fs::read_dir(path)?.count(),
            entries,
            "{}",
            path.display()
        );
    }
    // The 0.x builder keeps refusing every existing path the same way.
    assert!(matches!(
        RocksDbCanonicalBuilder::create_fresh(
            &empty,
            CanonicalStoreBuildPlan::complete(
                &activations()?,
                0,
                BlockId::new(BUILD_TIP, BlockHash::from_bytes([4; 32])),
                RawBlobRetention::All,
                CanonicalReorgPolicy::new(REORG_WINDOW)?,
            )?,
            RocksDbResourceBudget::for_local_tests(),
        ),
        Err(CanonicalStoreError::PathNotFresh { .. })
    ));
    Ok(())
}

#[test]
fn publication_refuses_a_build_whose_header_changed_after_initialization() -> TestResult {
    let temporary = tempfile::TempDir::new()?;
    let cases: [(&str, Option<Vec<u8>>); 3] = [
        // Still admits the baseline binary, but is not the header it wrote.
        ("newer", Some(canonical_header(2, 1)?)),
        (
            "foreign",
            Some(header(
                StoreIdentity::Canonical,
                Network::ZcashRegtest,
                1,
                1,
            )?),
        ),
        ("removed", None),
    ];
    for (name, replacement) in cases {
        for publication in [Publication::TrustedFresh, Publication::ColdCertified] {
            let path = temporary.path().join(format!("{name}-{publication:?}"));
            let builder = candidate_build(&path)?;
            match &replacement {
                Some(recorded) => builder.bounded_open.db.put(STORE_HEADER_KEY, recorded)?,
                None => builder.bounded_open.db.delete(STORE_HEADER_KEY)?,
            }
            let outcome = publish(builder, publication);
            let error = outcome.err().ok_or_else(|| {
                format!("{name} {publication:?}: publication must refuse the changed header")
            })?;
            let refused = error.downcast_ref::<CanonicalStoreError>();
            assert!(
                matches!(
                    refused,
                    Some(
                        CanonicalStoreError::PublicationRefused { .. }
                            | CanonicalStoreError::SchemaNotAdmitted { .. }
                    )
                ),
                "{name} {publication:?}: {error}"
            );
            // Nothing was published, so no role serves the build.
            let writer = open_writer(
                &path,
                &activations()?,
                CanonicalSchemaAdmission::CandidateV1,
            )?;
            assert!(writer.is_err(), "{name} {publication:?}");
        }
    }
    Ok(())
}

#[test]
fn readers_and_inspection_never_initialize_a_missing_or_empty_location() -> TestResult {
    let temporary = tempfile::TempDir::new()?;
    let missing = temporary.path().join("missing");
    assert_eq!(
        observe(&missing)?,
        StoreObservation::new(StoreContents::Empty)
    );
    let reader = open_reader(
        &missing,
        &temporary.path().join("missing-secondary"),
        CanonicalSchemaAdmission::CandidateV1,
    )?;
    assert!(reader.is_err());
    assert!(!missing.exists());

    let empty = temporary.path().join("empty");
    std::fs::create_dir(&empty)?;
    assert_eq!(
        observe(&empty)?,
        StoreObservation::new(StoreContents::Empty)
    );
    let reader = open_reader(
        &empty,
        &temporary.path().join("empty-secondary"),
        CanonicalSchemaAdmission::CandidateV1,
    )?;
    assert_eq!(
        disposition(reader)?,
        Disposition::Wait(ReasonCode::StoreUninitialized)
    );
    assert_eq!(std::fs::read_dir(&empty)?.count(), 0);
    Ok(())
}

/// Records a store that raced into the build's directory holds.
type RacedRecords<'a> = &'a [(&'a [u8], Vec<u8>)];

/// How the opens refuse a build that stopped before READY.
#[derive(Clone, Copy, Debug)]
enum Unpublished {
    /// Every family exists and `store_control` is BUILDING.
    Building,
    /// The engine and every family exist, but the build stopped before it
    /// wrote its header and BUILDING control.
    Headerless,
}

impl Unpublished {
    fn refuses<T>(self, outcome: &Result<T, CanonicalStoreError>) -> bool {
        match self {
            Self::Building => matches!(outcome, Err(CanonicalStoreError::StoreNotReady { .. })),
            Self::Headerless => matches!(
                outcome,
                Err(CanonicalStoreError::SchemaNotAdmitted { disposition, .. })
                    if **disposition == unrecognized()
            ),
        }
    }
}

/// The writer's refusal of a directory that holds no Zinder store.
fn unrecognized() -> Disposition {
    Disposition::Refuse(RefusalReason::RebuildRequired {
        cause: RebuildCause::Unrecognized,
    })
}

/// Checks a build that stopped before READY: its header is durable and
/// unchanged, no role serves it, and no fresh build reuses it.
fn assert_unpublished_candidate(path: &Path, secondary: &Path, state: Unpublished) -> TestResult {
    let before = snapshot(path)?;
    match state {
        Unpublished::Building => {
            admitted_header(&observe(path)?)?;
            assert_eq!(read_header(path)?, Some(baseline_header()?.encode()));
        }
        Unpublished::Headerless => {
            assert_eq!(
                observe(path)?,
                StoreObservation::new(StoreContents::Unrecognized)
            );
            assert_eq!(read_header(path)?, None);
        }
    }
    let writer = open_writer(path, &activations()?, CanonicalSchemaAdmission::CandidateV1)?;
    assert!(state.refuses(&writer), "{state:?}: {:?}", writer.err());
    let reader = open_reader(path, secondary, CanonicalSchemaAdmission::CandidateV1)?;
    assert!(state.refuses(&reader), "{state:?}: {:?}", reader.err());
    let rebuilt = candidate_build(path);
    let refused = rebuilt
        .as_ref()
        .err()
        .and_then(|error| error.downcast_ref::<CanonicalStoreError>());
    let expected = match state {
        Unpublished::Building => matches!(refused, Some(CanonicalStoreError::PathNotFresh { .. })),
        Unpublished::Headerless => matches!(
            refused,
            Some(CanonicalStoreError::SchemaNotAdmitted { disposition, .. })
                if **disposition == unrecognized()
        ),
    };
    assert!(expected, "{state:?}: {:?}", rebuilt.err());
    assert_eq!(snapshot(path)?, before);
    Ok(())
}

#[test]
fn an_interrupted_fresh_build_keeps_its_header_and_is_never_served() -> TestResult {
    let temporary = tempfile::TempDir::new()?;
    // Stopped once loaded, before publication.
    let loaded = temporary.path().join("loaded");
    drop(candidate_build(&loaded)?);
    assert_unpublished_candidate(
        &loaded,
        &temporary.path().join("loaded-secondary"),
        Unpublished::Building,
    )?;

    // Stopped right after the header and BUILDING control were written.
    let created = temporary.path().join("created");
    let tip = BlockId::new(BUILD_TIP, BlockHash::from_bytes([4; 32]));
    drop(RocksDbCanonicalBuilder::create_fresh_admitting(
        &created,
        CanonicalStoreBuildPlan::complete(
            &activations()?,
            0,
            tip,
            RawBlobRetention::All,
            CanonicalReorgPolicy::new(REORG_WINDOW)?,
        )?,
        RocksDbResourceBudget::for_local_tests(),
        CanonicalSchemaAdmission::CandidateV1,
    )?);
    assert_unpublished_candidate(
        &created,
        &temporary.path().join("created-secondary"),
        Unpublished::Building,
    )?;
    Ok(())
}

#[test]
fn a_trusted_fresh_build_keeps_its_header_at_every_crash_point_across_process_abort() -> TestResult
{
    assert_crash_points(Publication::TrustedFresh)
}

#[test]
fn a_cold_certified_build_keeps_its_header_at_every_crash_point_across_process_abort() -> TestResult
{
    assert_crash_points(Publication::ColdCertified)
}

/// Aborts a fresh build at every crash point from engine creation through
/// the READY write, publishing through `publication`.
fn assert_crash_points(publication: Publication) -> TestResult {
    let child = match publication {
        Publication::TrustedFresh => TRUSTED_FRESH_CRASH_CHILD,
        Publication::ColdCertified => COLD_CERTIFIED_CRASH_CHILD,
    };
    for (crash_point, unpublished) in [
        (
            "canonical.builder.after_engine_open",
            Some(Unpublished::Headerless),
        ),
        (
            "canonical.builder.after_identity",
            Some(Unpublished::Building),
        ),
        (
            "canonical.publication.after_flush",
            Some(Unpublished::Building),
        ),
        (
            "canonical.publication.after_builder_drop",
            Some(Unpublished::Building),
        ),
        (
            "canonical.publication.after_cold_validation",
            Some(Unpublished::Building),
        ),
        (
            "canonical.publication.after_construction_manifest",
            Some(Unpublished::Building),
        ),
        (
            "canonical.publication.before_atomic_write",
            Some(Unpublished::Building),
        ),
        ("canonical.publication.after_atomic_write", None),
    ] {
        let temporary = tempfile::TempDir::new()?;
        let path = temporary.path().join("canonical");
        zinder_testkit::process_crash::run_crash_child(child, &path, crash_point)?;
        if let Some(state) = unpublished {
            assert_unpublished_candidate(&path, &temporary.path().join("secondary"), state)
                .map_err(|error| format!("{crash_point}: {error}"))?;
        } else {
            admitted_header(&observe(&path)?)?;
            let writer = open_writer(
                &path,
                &activations()?,
                CanonicalSchemaAdmission::CandidateV1,
            )??;
            assert_eq!(
                writer
                    .admitted_schema()
                    .map(crate::schema_admission::AdmittedSchema::store),
                Some(baseline_header()?),
                "{crash_point}"
            );
            drop(writer);
            assert_eq!(read_header(&path)?, Some(baseline_header()?.encode()));
        }
    }
    Ok(())
}

fn crash_child_process(publication: Publication) -> TestResult {
    let Some(child) = zinder_testkit::process_crash::crash_child() else {
        return Ok(());
    };
    drop(publish(candidate_build(child.store_path())?, publication)?);
    Err("fresh build crash point did not abort".into())
}

#[test]
fn trusted_fresh_build_crash_child_process() -> TestResult {
    crash_child_process(Publication::TrustedFresh)
}

#[test]
fn cold_certified_build_crash_child_process() -> TestResult {
    crash_child_process(Publication::ColdCertified)
}
