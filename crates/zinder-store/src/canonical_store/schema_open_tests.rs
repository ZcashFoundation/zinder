//! Candidate 1.x schema admission through the real canonical writer and
//! secondary opens, on published `RocksDB` stores.
//!
//! Each fixture is a READY store the 0.x builder published, to which the
//! test adds the frozen header and, where a case needs one, a journal, a
//! damaged control record, or a column family. The candidate opens must
//! decide from those records before anything else, and the shipping 0.x
//! opens must keep refusing a header they do not know.

use std::{
    cell::RefCell,
    collections::BTreeMap,
    path::{Path, PathBuf},
    rc::Rc,
};

use rust_rocksdb::{DB, Options};
use sha2::{Digest, Sha256};
use tempfile::TempDir;
use zinder_core::{BlockHeight, Network, NetworkUpgradeActivations};

use super::{
    CanonicalReorgPolicy, CanonicalStoreError, CanonicalStoreRequirements,
    RocksDbCanonicalSecondary, RocksDbCanonicalStore,
    live_replacement_tests::published_store,
    rocksdb::{CanonicalStoreAdmissionExpectation, STORE_CONTROL_KEY, StoredDataAdmission},
    schema_open::{
        CanonicalSchemaAdmission, OpenedSchemaCheck, after_preflight, recheck_opened_schema,
    },
    schema_probe::{MIGRATION_JOURNAL_KEY, STORE_HEADER_KEY, encode_journal},
};
use crate::{
    RawBlobRetention, RocksDbResourceBudget,
    schema_admission::{
        Disposition, JournalConflict, MigrationJournal, ReasonCode, RebuildCause, RefusalReason,
        SchemaVersion, SchemaWork, StoreHeader, StoreIdentity,
    },
};

pub(super) type TestResult<T = ()> = Result<T, Box<dyn std::error::Error>>;

pub(super) const NETWORK: Network = Network::ZcashTestnet;
pub(super) const REORG_WINDOW: u32 = 2;

pub(super) fn schema(number: u16) -> TestResult<SchemaVersion> {
    SchemaVersion::new(number).ok_or_else(|| "schema zero".into())
}

pub(super) fn header(
    identity: StoreIdentity,
    network: Network,
    s: u16,
    f: u16,
) -> TestResult<Vec<u8>> {
    Ok(StoreHeader::new(identity, network, schema(s)?, schema(f)?)
        .ok_or("floor above schema")?
        .encode())
}

pub(super) fn canonical_header(s: u16, f: u16) -> TestResult<Vec<u8>> {
    header(StoreIdentity::Canonical, NETWORK, s, f)
}

pub(super) fn journal(from: u16, to: u16, floor: u16) -> TestResult<MigrationJournal> {
    MigrationJournal::new(schema(from)?, schema(to)?, schema(floor)?, [7; 32])
        .ok_or_else(|| "invalid journal".into())
}

pub(super) fn activations() -> TestResult<NetworkUpgradeActivations> {
    Ok(super::test_network_upgrade_activations(NETWORK)?)
}

/// What a fixture adds to a published 0.x store.
#[derive(Default)]
pub(super) struct Additions<'a> {
    pub(super) records: Vec<(&'a [u8], Vec<u8>)>,
    pub(super) family: Option<&'a str>,
}

/// Publishes a READY 0.x store at `path`, closes it, and writes `additions`
/// through a plain `RocksDB` handle that flushes them.
pub(super) fn fixture(path: &Path, additions: &Additions<'_>) -> TestResult<PathBuf> {
    drop(published_store(
        path,
        REORG_WINDOW,
        BlockHeight::new(4),
        BlockHeight::new(2),
    )?);
    write_additions(path, additions)?;
    Ok(path.to_path_buf())
}

/// Writes `additions` into the closed store at `path` through a plain
/// `RocksDB` handle that flushes them, as another actor would.
fn write_additions(path: &Path, additions: &Additions<'_>) -> TestResult {
    let families = DB::list_cf(&Options::default(), path)?;
    let db = DB::open_cf(&Options::default(), path, &families)?;
    for (key, record) in &additions.records {
        db.put(key, record)?;
    }
    if let Some(family) = additions.family {
        db.create_cf(family, &Options::default())?;
    }
    db.flush()?;
    drop(db);
    Ok(())
}

/// A candidate store at the baseline header.
fn candidate(path: &Path) -> TestResult<PathBuf> {
    fixture(
        path,
        &Additions {
            records: vec![(STORE_HEADER_KEY, canonical_header(1, 1)?)],
            family: None,
        },
    )
}

/// Every file under a store directory with the digest of its bytes.
type Snapshot = BTreeMap<PathBuf, [u8; 32]>;

/// Every file under `path` with the digest of its bytes.
pub(super) fn snapshot(path: &Path) -> TestResult<Snapshot> {
    let mut files = BTreeMap::new();
    for entry in std::fs::read_dir(path)? {
        let entry = entry?;
        if entry.metadata()?.is_file() {
            files.insert(
                entry.file_name().into(),
                Sha256::digest(std::fs::read(entry.path())?).into(),
            );
        }
    }
    Ok(files)
}

fn policy() -> TestResult<CanonicalReorgPolicy> {
    Ok(CanonicalReorgPolicy::new(REORG_WINDOW)?)
}

pub(super) fn open_writer(
    path: &Path,
    activations: &NetworkUpgradeActivations,
    schema: CanonicalSchemaAdmission,
) -> TestResult<Result<RocksDbCanonicalStore, CanonicalStoreError>> {
    Ok(RocksDbCanonicalStore::open_ready_for_writer_admitting(
        path,
        activations,
        RawBlobRetention::All,
        policy()?,
        RocksDbResourceBudget::for_local_tests(),
        false,
        schema,
    ))
}

pub(super) fn open_reader(
    path: &Path,
    secondary: &Path,
    schema: CanonicalSchemaAdmission,
) -> TestResult<Result<RocksDbCanonicalSecondary, CanonicalStoreError>> {
    Ok(RocksDbCanonicalSecondary::open_ready_admitting(
        path,
        secondary,
        &CanonicalStoreAdmissionExpectation::adopting_writer_schedule(
            NETWORK,
            StoredDataAdmission::Minimum(CanonicalStoreRequirements::for_blob_retention(
                RawBlobRetention::All,
            )),
            policy()?,
        )
        .admitting_schema(schema),
        RocksDbResourceBudget::for_local_tests().into(),
    ))
}

/// Returns the disposition a schema refusal or wait carries.
pub(super) fn disposition<T>(outcome: Result<T, CanonicalStoreError>) -> TestResult<Disposition> {
    match outcome {
        Err(CanonicalStoreError::SchemaNotAdmitted { disposition, .. }) => Ok(*disposition),
        Err(other) => Err(format!("expected a schema disposition, got {other}").into()),
        Ok(_) => Err("expected the open to be refused".into()),
    }
}

/// The writer's activations with one more upgrade far above the fixture tip,
/// which it admits as a future-only revision of `store_control`.
fn with_future_activation(
    activations: &NetworkUpgradeActivations,
) -> TestResult<NetworkUpgradeActivations> {
    let mut entries = activations.activations().to_vec();
    entries.push(zinder_core::NetworkUpgradeActivation {
        branch_id: zinder_core::ConsensusBranchId::new(0x0fff_fff0),
        activation_height: BlockHeight::new(1_000_000),
        name: "FutureUpgrade".to_owned(),
    });
    Ok(NetworkUpgradeActivations::new(
        activations.network(),
        entries,
    )?)
}

pub(super) fn read_header(path: &Path) -> TestResult<Option<Vec<u8>>> {
    let families = DB::list_cf(&Options::default(), path)?;
    let db = DB::open_cf_for_read_only(&Options::default(), path, &families, false)?;
    Ok(db.get(STORE_HEADER_KEY)?)
}

#[test]
fn a_candidate_store_opens_through_the_writer_and_secondary_and_keeps_its_header() -> TestResult {
    let temporary = TempDir::new()?;
    let path = candidate(&temporary.path().join("canonical"))?;
    let header_before = read_header(&path)?;
    let activations = activations()?;

    // The shipping 0.x opens keep refusing a header they do not know, and
    // change nothing.
    let before = snapshot(&path)?;
    let zero_x = open_writer(&path, &activations, CanonicalSchemaAdmission::ZeroX)?;
    assert!(
        matches!(&zero_x, Err(CanonicalStoreError::AdmissionRefused { reason, .. })
            if reason.contains("unexpected default-column-family key")),
        "{:?}",
        zero_x.err()
    );
    assert_eq!(snapshot(&path)?, before);

    // The candidate writer admits the header, then revises the schedule
    // through `store_control`, a real durable write.
    let revised = with_future_activation(&activations)?;
    let mut writer = open_writer(&path, &revised, CanonicalSchemaAdmission::CandidateV1)??;
    writer.accept_admission();
    let admitted = writer.admitted_schema().ok_or("candidate admission")?;
    assert_eq!(admitted.store().schema(), schema(1)?);
    assert_eq!(
        writer
            .network_upgrade_schedule()
            .ok_or("writer schedule")?
            .activations(),
        &revised
    );

    // A secondary opens the same store beside the writer and catches up.
    let mut reader = open_reader(
        &path,
        &temporary.path().join("secondary"),
        CanonicalSchemaAdmission::CandidateV1,
    )??;
    assert_eq!(reader.admitted_schema(), Some(admitted));
    reader.try_catch_up()?;
    assert_eq!(reader.event_fence(), writer.event_fence());
    drop(reader);
    drop(writer);

    // The writer never rewrites the header, and a reopen still admits it.
    assert_eq!(read_header(&path)?, header_before);
    let reopened = open_writer(&path, &revised, CanonicalSchemaAdmission::CandidateV1)??;
    assert_eq!(reopened.admitted_schema(), Some(admitted));
    Ok(())
}

#[test]
fn the_candidate_refuses_a_zero_x_store_the_zero_x_rule_still_opens() -> TestResult {
    let temporary = TempDir::new()?;
    let path = fixture(&temporary.path().join("canonical"), &Additions::default())?;
    let activations = activations()?;
    let before = snapshot(&path)?;
    let pre_baseline = Disposition::Refuse(RefusalReason::RebuildRequired {
        cause: RebuildCause::PreBaseline,
    });
    assert_eq!(
        disposition(open_writer(
            &path,
            &activations,
            CanonicalSchemaAdmission::CandidateV1
        )?)?,
        pre_baseline
    );
    assert_eq!(
        disposition(open_reader(
            &path,
            &temporary.path().join("secondary"),
            CanonicalSchemaAdmission::CandidateV1
        )?)?,
        pre_baseline
    );
    assert_eq!(snapshot(&path)?, before);

    let writer = open_writer(&path, &activations, CanonicalSchemaAdmission::ZeroX)??;
    assert_eq!(writer.admitted_schema(), None);
    Ok(())
}

#[test]
fn an_absent_or_empty_location_waits_for_a_writer_this_open_cannot_be() -> TestResult {
    let temporary = TempDir::new()?;
    let activations = activations()?;
    let empty = temporary.path().join("empty");
    std::fs::create_dir(&empty)?;
    let locations = [
        ("missing leaf", temporary.path().join("absent")),
        (
            "missing ancestor",
            temporary
                .path()
                .join("missing")
                .join("parent")
                .join("canonical"),
        ),
        ("empty directory", empty.clone()),
    ];
    for (name, path) in locations {
        let secondary = temporary.path().join(format!("{name} secondary"));
        // Initialization is the writer's work, which an existing-store open
        // does not perform, so it stops instead of waiting on itself.
        let writer = open_writer(&path, &activations, CanonicalSchemaAdmission::CandidateV1)?;
        assert!(
            matches!(
                disposition(writer)?,
                Disposition::Perform(SchemaWork::Initialize(_))
            ),
            "{name} writer"
        );
        let reader = open_reader(&path, &secondary, CanonicalSchemaAdmission::CandidateV1)?;
        assert!(
            reader
                .as_ref()
                .err()
                .is_some_and(CanonicalStoreError::awaits_schema_admission),
            "{name} reader"
        );
        assert_eq!(
            disposition(reader)?,
            Disposition::Wait(ReasonCode::StoreUninitialized),
            "{name} reader"
        );
        assert!(!secondary.exists(), "{name} created the secondary");
    }
    // Neither role created a store, a parent, or a file.
    assert!(!temporary.path().join("absent").exists());
    assert!(!temporary.path().join("missing").exists());
    assert_eq!(std::fs::read_dir(&empty)?.count(), 0);

    // The 0.x rule keeps its path error for a missing store.
    let absent = temporary.path().join("absent");
    for outcome in [
        open_writer(&absent, &activations, CanonicalSchemaAdmission::ZeroX)?.err(),
        open_reader(
            &absent,
            &temporary.path().join("zero-x secondary"),
            CanonicalSchemaAdmission::ZeroX,
        )?
        .err(),
    ] {
        assert!(
            matches!(&outcome, Some(CanonicalStoreError::PathUnavailable { path, source })
                if *path == absent && source.kind() == std::io::ErrorKind::NotFound),
            "{outcome:?}"
        );
    }
    assert!(!absent.exists());
    Ok(())
}

#[test]
fn a_dangling_link_stays_a_retryable_path_error_under_either_rule() -> TestResult {
    let temporary = TempDir::new()?;
    let activations = activations()?;
    let missing = temporary.path().join("missing-target");
    let link = temporary.path().join("link");
    std::os::unix::fs::symlink(&missing, &link)?;
    for (name, path) in [
        ("leaf link", link.clone()),
        ("ancestor link", link.join("canonical")),
    ] {
        for rule in [
            CanonicalSchemaAdmission::ZeroX,
            CanonicalSchemaAdmission::CandidateV1,
        ] {
            for outcome in [
                open_writer(&path, &activations, rule)?.err(),
                open_reader(&path, &temporary.path().join("secondary"), rule)?.err(),
            ] {
                assert!(
                    matches!(&outcome, Some(CanonicalStoreError::PathUnavailable { source, .. })
                        if source.kind() == std::io::ErrorKind::NotFound),
                    "{name} {rule:?}: {outcome:?}"
                );
                assert!(
                    outcome
                        .as_ref()
                        .is_some_and(CanonicalStoreError::is_transient_read_failure),
                    "{name} {rule:?}"
                );
                assert!(
                    !outcome
                        .as_ref()
                        .is_some_and(CanonicalStoreError::awaits_schema_admission),
                    "{name} {rule:?}"
                );
            }
        }
    }
    assert!(!missing.exists());
    assert!(!temporary.path().join("secondary").exists());
    Ok(())
}

#[test]
fn a_linked_store_opens_through_its_resolved_path() -> TestResult {
    let temporary = TempDir::new()?;
    let path = candidate(&temporary.path().join("canonical"))?;
    let link = temporary.path().join("linked");
    std::os::unix::fs::symlink(&path, &link)?;
    let activations = activations()?;
    let writer = open_writer(&link, &activations, CanonicalSchemaAdmission::CandidateV1)??;
    let reader = open_reader(
        &link,
        &temporary.path().join("secondary"),
        CanonicalSchemaAdmission::CandidateV1,
    )??;
    assert!(writer.admitted_schema().is_some());
    assert_eq!(reader.admitted_schema(), writer.admitted_schema());
    assert_eq!(reader.event_fence(), writer.event_fence());
    Ok(())
}

#[test]
fn header_mismatches_refuse_before_inventory_or_control_without_mutation() -> TestResult {
    let temporary = TempDir::new()?;
    let activations = activations()?;
    let mut truncated = canonical_header(1, 1)?;
    truncated.pop();
    let cases = [
        (
            "network",
            header(StoreIdentity::Canonical, Network::ZcashRegtest, 1, 1)?,
            RefusalReason::ChainEpochNetworkMismatch {
                found: Network::ZcashRegtest,
            },
        ),
        (
            "identity",
            header(StoreIdentity::Wallet, NETWORK, 1, 1)?,
            RefusalReason::StoreIdentityMismatch {
                found: StoreIdentity::Wallet,
            },
        ),
        (
            "floor",
            canonical_header(3, 2)?,
            RefusalReason::StoreNewerThanBinary {
                minimum_schema: schema(2)?,
            },
        ),
        (
            "truncated",
            truncated.clone(),
            RefusalReason::RebuildRequired {
                cause: RebuildCause::InvalidHeader {
                    defect: crate::schema_admission::HeaderDefect::Length {
                        found: truncated.len(),
                    },
                },
            },
        ),
    ];
    for (name, recorded, reason) in cases {
        // A control record no decoder accepts and a family no layout
        // explains: the header decides first, so neither is reached.
        let path = fixture(
            &temporary.path().join(name),
            &Additions {
                records: vec![
                    (STORE_HEADER_KEY, recorded),
                    (STORE_CONTROL_KEY, b"not a control record".to_vec()),
                ],
                family: Some("unexplained_family"),
            },
        )?;
        let before = snapshot(&path)?;
        let refused = Disposition::Refuse(reason);
        assert_eq!(
            disposition(open_writer(
                &path,
                &activations,
                CanonicalSchemaAdmission::CandidateV1
            )?)?,
            refused,
            "{name} writer"
        );
        let reader = open_reader(
            &path,
            &temporary.path().join(format!("{name}-secondary")),
            CanonicalSchemaAdmission::CandidateV1,
        )?;
        assert!(
            !reader
                .as_ref()
                .err()
                .is_some_and(CanonicalStoreError::awaits_schema_admission),
            "{name} reader must not wait on a refusal"
        );
        assert_eq!(disposition(reader)?, refused, "{name} reader");
        assert_eq!(snapshot(&path)?, before, "{name} changed the store");
    }
    Ok(())
}

#[test]
fn an_unfinished_journal_decides_after_lineage_and_before_inventory_or_control() -> TestResult {
    let temporary = TempDir::new()?;
    let activations = activations()?;
    let recorded = journal(1, 2, 1)?;
    let damaged = |header: Vec<u8>| Additions {
        records: vec![
            (STORE_HEADER_KEY, header),
            (MIGRATION_JOURNAL_KEY, encode_journal(recorded)),
            (STORE_CONTROL_KEY, b"not a control record".to_vec()),
        ],
        family: Some("unexplained_family"),
    };

    let path = fixture(
        &temporary.path().join("unfinished"),
        &damaged(canonical_header(1, 1)?),
    )?;
    let before = snapshot(&path)?;
    // The baseline binary cannot finish the recorded step, so its writer
    // stops, and its readers wait for a release that can.
    assert_eq!(
        disposition(open_writer(
            &path,
            &activations,
            CanonicalSchemaAdmission::CandidateV1
        )?)?,
        Disposition::Refuse(RefusalReason::MigrationInProgress {
            cause: JournalConflict::UnknownStep,
            journal: Some(recorded),
        })
    );
    let reader = open_reader(
        &path,
        &temporary.path().join("secondary"),
        CanonicalSchemaAdmission::CandidateV1,
    )?;
    assert!(
        reader
            .as_ref()
            .err()
            .is_some_and(CanonicalStoreError::awaits_schema_admission)
    );
    assert_eq!(
        disposition(reader)?,
        Disposition::Wait(ReasonCode::MigrationInProgress)
    );
    assert_eq!(snapshot(&path)?, before);

    // Lineage and network still come first.
    let foreign = fixture(
        &temporary.path().join("foreign"),
        &damaged(header(
            StoreIdentity::Canonical,
            Network::ZcashRegtest,
            1,
            1,
        )?),
    )?;
    assert_eq!(
        disposition(open_writer(
            &foreign,
            &activations,
            CanonicalSchemaAdmission::CandidateV1
        )?)?,
        Disposition::Refuse(RefusalReason::ChainEpochNetworkMismatch {
            found: Network::ZcashRegtest,
        })
    );
    Ok(())
}

#[test]
fn a_newer_compatible_header_opens_unchanged_but_added_families_are_refused() -> TestResult {
    let temporary = TempDir::new()?;
    let activations = activations()?;
    let newer = fixture(
        &temporary.path().join("newer"),
        &Additions {
            records: vec![(STORE_HEADER_KEY, canonical_header(2, 1)?)],
            family: None,
        },
    )?;
    let header_before = read_header(&newer)?;
    let revised = with_future_activation(&activations)?;
    let writer = open_writer(&newer, &revised, CanonicalSchemaAdmission::CandidateV1)??;
    let admitted = writer.admitted_schema().ok_or("candidate admission")?;
    assert!(admitted.has_newer_additions());
    let reader = open_reader(
        &newer,
        &temporary.path().join("newer-secondary"),
        CanonicalSchemaAdmission::CandidateV1,
    )??;
    assert_eq!(reader.admitted_schema(), Some(admitted));
    drop(reader);
    drop(writer);
    assert_eq!(read_header(&newer)?, header_before);

    // A family a newer schema added is one this binary cannot open, so both
    // roles refuse the store before they open it.
    let added = fixture(
        &temporary.path().join("added"),
        &Additions {
            records: vec![(STORE_HEADER_KEY, canonical_header(2, 1)?)],
            family: Some("added_by_schema_two"),
        },
    )?;
    let before = snapshot(&added)?;
    for outcome in [
        open_writer(&added, &activations, CanonicalSchemaAdmission::CandidateV1)?.err(),
        open_reader(
            &added,
            &temporary.path().join("added-secondary"),
            CanonicalSchemaAdmission::CandidateV1,
        )?
        .err(),
    ] {
        assert!(
            matches!(&outcome, Some(CanonicalStoreError::AdmissionRefused { reason, .. })
                if reason.contains("added_by_schema_two")),
            "{outcome:?}"
        );
    }
    assert_eq!(snapshot(&added)?, before);
    Ok(())
}

#[test]
fn only_one_candidate_writer_opens_while_readers_still_do() -> TestResult {
    let temporary = TempDir::new()?;
    let path = candidate(&temporary.path().join("canonical"))?;
    let activations = activations()?;
    let first = open_writer(&path, &activations, CanonicalSchemaAdmission::CandidateV1)??;
    // The second writer's preflight admits the header beside the live
    // writer; the primary lock then refuses it.
    let second = open_writer(&path, &activations, CanonicalSchemaAdmission::CandidateV1)?;
    assert!(
        matches!(
            &second,
            Err(CanonicalStoreError::RocksDbOperation {
                operation: "open ready",
                ..
            })
        ),
        "{:?}",
        second.err()
    );
    let reader = open_reader(
        &path,
        &temporary.path().join("secondary"),
        CanonicalSchemaAdmission::CandidateV1,
    )??;
    assert_eq!(reader.event_fence(), first.event_fence());
    Ok(())
}

#[test]
fn opened_handles_assess_the_header_again_instead_of_trusting_the_path() -> TestResult {
    let temporary = TempDir::new()?;
    let path = candidate(&temporary.path().join("canonical"))?;
    let activations = activations()?;
    let writer = open_writer(&path, &activations, CanonicalSchemaAdmission::CandidateV1)??;
    let admitted = writer.admitted_schema().ok_or("candidate admission")?;
    let mut reader = open_reader(
        &path,
        &temporary.path().join("secondary"),
        CanonicalSchemaAdmission::CandidateV1,
    )??;

    // An unfinished step appears after both admitted the store.
    let recorded = journal(1, 2, 1)?;
    writer
        .bounded_open
        .db
        .put(MIGRATION_JOURNAL_KEY, encode_journal(recorded))?;
    assert_eq!(
        disposition::<()>(recheck_opened_schema(
            &writer.bounded_open.db,
            &path,
            NETWORK,
            admitted,
            OpenedSchemaCheck::Writer,
        ))?,
        Disposition::Refuse(RefusalReason::MigrationInProgress {
            cause: JournalConflict::UnknownStep,
            journal: Some(recorded),
        })
    );
    // The serving reader sees it only through its own handle's catch-up,
    // and waits; a RocksDB journal is never an online step.
    let fence = reader.event_fence();
    let caught_up = reader.try_catch_up();
    assert!(
        caught_up
            .as_ref()
            .err()
            .is_some_and(CanonicalStoreError::awaits_schema_admission)
    );
    assert_eq!(
        disposition(caught_up)?,
        Disposition::Wait(ReasonCode::MigrationInProgress)
    );
    // The failed catch-up keeps the admitted fence, drops the cached
    // unsettled view, and admits nothing on its strength: the next catch-up
    // assesses the header again.
    assert_eq!(reader.event_fence(), fence);
    assert!(reader.live_tail_cache().is_none());
    assert_eq!(
        disposition(reader.try_catch_up())?,
        Disposition::Wait(ReasonCode::MigrationInProgress)
    );
    assert_eq!(
        disposition(open_reader(
            &path,
            &temporary.path().join("late-secondary"),
            CanonicalSchemaAdmission::CandidateV1
        )?)?,
        Disposition::Wait(ReasonCode::MigrationInProgress)
    );

    // Once the step is gone, the same reader catches up again.
    writer.bounded_open.db.delete(MIGRATION_JOURNAL_KEY)?;
    reader.try_catch_up()?;

    // A header the reader was not admitted at refuses its catch-up, even
    // one that still admits the binary.
    writer
        .bounded_open
        .db
        .put(STORE_HEADER_KEY, canonical_header(2, 1)?)?;
    let changed = reader.try_catch_up();
    assert!(
        matches!(&changed, Err(CanonicalStoreError::AdmissionRefused { reason, .. })
            if reason.contains("store header changed")),
        "{:?}",
        changed.err()
    );
    Ok(())
}

#[test]
fn a_live_tail_reopen_keeps_the_admitted_header_or_refuses() -> TestResult {
    let temporary = TempDir::new()?;
    let path = candidate(&temporary.path().join("canonical"))?;
    let activations = activations()?;
    let writer = open_writer(&path, &activations, CanonicalSchemaAdmission::CandidateV1)??;
    let admitted = writer.admitted_schema().ok_or("candidate admission")?;
    let mut reader = open_reader(
        &path,
        &temporary.path().join("secondary"),
        CanonicalSchemaAdmission::CandidateV1,
    )??;
    let fence = reader.event_fence();
    let height = fence.visible_tip().height;

    // Under the same header, the recovery open replaces the reader.
    reader.reopen_after_missing_live_tail(height)?;
    assert_eq!(reader.admitted_schema(), Some(admitted));
    assert_eq!(reader.event_fence(), fence);

    // A different header, even one that still admits the binary, is a
    // different admission: the fresh handle would admit it on its own, so
    // the recovery must refuse to replace the reader with it.
    writer
        .bounded_open
        .db
        .put(STORE_HEADER_KEY, canonical_header(2, 1)?)?;
    writer.bounded_open.db.flush()?;
    // The flush can schedule a background compaction that appends to the
    // manifest after `flush` returns, and an open that overlaps it reports
    // the store changed instead of assessing the header. Closing the writer
    // waits for that work, so the reopen reads one settled store.
    drop(writer);
    let reopened = reader.reopen_after_missing_live_tail(height);
    assert!(
        matches!(&reopened, Err(CanonicalStoreError::AdmissionRefused { reason, .. })
            if reason.contains("store header changed")),
        "{:?}",
        reopened.err()
    );
    // The refused reader keeps its admission and fence, serves no cached
    // unsettled view, and its next catch-up assesses the header again.
    assert_eq!(reader.admitted_schema(), Some(admitted));
    assert_eq!(reader.event_fence(), fence);
    assert!(reader.live_tail_cache().is_none());
    let caught_up = reader.try_catch_up();
    assert!(
        matches!(&caught_up, Err(CanonicalStoreError::AdmissionRefused { reason, .. })
            if reason.contains("store header changed")),
        "{:?}",
        caught_up.err()
    );
    Ok(())
}

/// What another actor writes between a candidate open's path preflight and
/// its own handle.
///
/// It adds a `store_control` no decoder accepts and a family no layout
/// explains, so an open that decodes control or lists families before it
/// assesses its handle fails differently.
fn changed_after_preflight(
    header: Vec<u8>,
    journal: Option<MigrationJournal>,
) -> Vec<(&'static [u8], Vec<u8>)> {
    let mut records = vec![
        (STORE_HEADER_KEY, header),
        (STORE_CONTROL_KEY, b"not a control record".to_vec()),
    ];
    if let Some(journal) = journal {
        records.push((MIGRATION_JOURNAL_KEY, encode_journal(journal)));
    }
    records
}

/// Opens the candidate store at `path` with `open` while the seam writes
/// `records` after the preflight, and returns the outcome with whether the
/// store's files then still match what the seam left.
fn open_changed_after_preflight<T>(
    path: &Path,
    records: Vec<(&'static [u8], Vec<u8>)>,
    open: impl FnOnce() -> TestResult<Result<T, CanonicalStoreError>>,
) -> TestResult<(Result<T, CanonicalStoreError>, bool)> {
    let left: Rc<RefCell<Option<TestResult<Snapshot>>>> = Rc::default();
    let seam = Rc::clone(&left);
    after_preflight::set(move |preflighted| {
        let changed = write_additions(
            preflighted,
            &Additions {
                records,
                family: Some("unexplained_family"),
            },
        )
        .and_then(|()| snapshot(preflighted));
        *seam.borrow_mut() = Some(changed);
    });
    let outcome = open()?;
    let left = left
        .borrow_mut()
        .take()
        .ok_or("the open never reached the seam")??;
    Ok((outcome, snapshot(path)? == left))
}

#[test]
fn a_change_after_preflight_is_refused_through_the_open_handle_before_control() -> TestResult {
    let temporary = TempDir::new()?;
    let activations = activations()?;
    let recorded = journal(1, 2, 1)?;

    // An unfinished step: the writer refuses it and a reader waits.
    let path = candidate(&temporary.path().join("journal-writer"))?;
    let (writer, unchanged) = open_changed_after_preflight(
        &path,
        changed_after_preflight(canonical_header(1, 1)?, Some(recorded)),
        || open_writer(&path, &activations, CanonicalSchemaAdmission::CandidateV1),
    )?;
    assert_eq!(
        disposition(writer)?,
        Disposition::Refuse(RefusalReason::MigrationInProgress {
            cause: JournalConflict::UnknownStep,
            journal: Some(recorded),
        })
    );
    assert!(unchanged, "the writer opened the store writable");

    let path = candidate(&temporary.path().join("journal-reader"))?;
    let secondary = temporary.path().join("journal-secondary");
    let (reader, unchanged) = open_changed_after_preflight(
        &path,
        changed_after_preflight(canonical_header(1, 1)?, Some(recorded)),
        || open_reader(&path, &secondary, CanonicalSchemaAdmission::CandidateV1),
    )?;
    assert_eq!(
        disposition(reader)?,
        Disposition::Wait(ReasonCode::MigrationInProgress)
    );
    assert!(unchanged, "the reader changed the store");

    // A different header, even one that still admits the binary.
    let path = candidate(&temporary.path().join("header-writer"))?;
    let (writer, unchanged) = open_changed_after_preflight(
        &path,
        changed_after_preflight(canonical_header(2, 1)?, None),
        || open_writer(&path, &activations, CanonicalSchemaAdmission::CandidateV1),
    )?;
    assert!(
        matches!(&writer, Err(CanonicalStoreError::AdmissionRefused { reason, .. })
            if reason.contains("store header changed")),
        "{:?}",
        writer.err()
    );
    assert!(unchanged, "the writer opened the store writable");

    let path = candidate(&temporary.path().join("header-reader"))?;
    let secondary = temporary.path().join("header-secondary");
    let (reader, unchanged) = open_changed_after_preflight(
        &path,
        changed_after_preflight(canonical_header(2, 1)?, None),
        || open_reader(&path, &secondary, CanonicalSchemaAdmission::CandidateV1),
    )?;
    assert!(
        matches!(&reader, Err(CanonicalStoreError::AdmissionRefused { reason, .. })
            if reason.contains("store header changed")),
        "{:?}",
        reader.err()
    );
    assert!(unchanged, "the reader changed the store");
    Ok(())
}
