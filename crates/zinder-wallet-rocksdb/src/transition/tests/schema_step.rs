//! In-place schema steps of a real wallet store.
//!
//! The tests here run a sample step that this binary does not declare, so
//! the finished wallet is one schema ahead of it. The tests in [`rehearsal`]
//! run as a binary that declares the rehearsal step.

use std::{
    cell::Cell,
    collections::BTreeMap,
    path::{Path, PathBuf},
};

use rust_rocksdb::{DB, IteratorMode, Options};
use tempfile::TempDir;
use zinder_core::Network;
use zinder_store::{
    RocksDbResourceBudget, SchemaUpgrade,
    header_admission::HeaderAdmissionError,
    schema_admission::{Disposition, RefusalReason, SchemaVersion, StoreObservation},
    store_header_file::observe,
};

use super::FollowedCoinbaseOnlyChain;
use crate::{
    ResumableWallet, RocksDbWalletBuildStore, RocksDbWalletError, RocksDbWalletSecondary,
    RocksDbWalletStore,
    schema_upgrade::{BATCH_ROWS, FamilyBackfill, families_at_with, support_with, upgrade_with},
    store::BLOCK_HASH_BY_HEIGHT_COLUMN_FAMILY,
};

mod rehearsal;

type TestResult<T = ()> = Result<T, Box<dyn std::error::Error>>;
type Rows = Vec<(Box<[u8]>, Box<[u8]>)>;
type Families = BTreeMap<String, Rows>;

const NETWORK: Network = Network::ZcashRegtest;
const COPIES: &str = "test_block_hash_copy";

fn schema(version: u16) -> TestResult<SchemaVersion> {
    SchemaVersion::new(version).ok_or_else(|| "invalid schema".into())
}

/// Schema 2 copies the block hashes.
fn sample_steps() -> Vec<FamilyBackfill> {
    FamilyBackfill::new(
        SchemaVersion::BASELINE,
        (BLOCK_HASH_BY_HEIGHT_COLUMN_FAMILY, COPIES),
        "same row",
        |_, encoded| Ok(encoded.to_vec()),
    )
    .into_iter()
    .collect()
}

fn upgrade(path: &Path, steps: &[FamilyBackfill]) -> Result<SchemaUpgrade, RocksDbWalletError> {
    upgrade_with(
        path,
        NETWORK,
        RocksDbResourceBudget::for_local_tests(),
        steps,
        &|| false,
    )
}

/// Every family of the closed wallet at `path`, with its rows.
#[allow(
    clippy::disallowed_methods,
    reason = "test inspects raw RocksDB column families in read-only mode outside the bounded production open path"
)]
fn closed_families(path: &Path) -> TestResult<Families> {
    let names = DB::list_cf(&Options::default(), path)?;
    let db = DB::open_cf_for_read_only(&Options::default(), path, &names, false)?;
    let mut families = Families::new();
    for name in names {
        let family = db.cf_handle(&name).ok_or("family absent")?;
        let rows = db
            .iterator_cf(&family, IteratorMode::Start)
            .collect::<Result<Rows, _>>()?;
        drop(family);
        families.insert(name, rows);
    }
    Ok(families)
}

fn rows<'families>(families: &'families Families, name: &str) -> TestResult<&'families Rows> {
    families
        .get(name)
        .ok_or_else(|| format!("no family {name}").into())
}

/// A closed READY wallet that followed several blocks, and its directory.
fn followed_wallet() -> TestResult<(TempDir, PathBuf)> {
    let FollowedCoinbaseOnlyChain {
        temporary, wallet, ..
    } = FollowedCoinbaseOnlyChain::follow()?;
    wallet.flush()?;
    drop(wallet);
    let path = temporary.path().join("wallet");
    Ok((temporary, path))
}

/// Checks the sample step's result against the wallet before it.
fn assert_upgraded(path: &Path, before: &Families) -> TestResult {
    let after = closed_families(path)?;
    for (name, source_rows) in before {
        assert_eq!(rows(&after, name)?, source_rows, "{name}");
    }
    let hashes = rows(before, BLOCK_HASH_BY_HEIGHT_COLUMN_FAMILY)?;
    assert!(hashes.len() > BATCH_ROWS, "the step needs batches");
    assert_eq!(rows(&after, COPIES)?, hashes);
    assert_eq!(after.len(), before.len() + 1);
    Ok(())
}

/// Every way this binary opens, probes, or rebuilds the wallet at `path`.
fn opens(path: &Path) -> Vec<(&'static str, Result<(), RocksDbWalletError>)> {
    let budget = RocksDbResourceBudget::for_local_tests();
    let secondary_path = path.with_extension("secondary");
    vec![
        (
            "projector open",
            RocksDbWalletStore::open_ready_for_following(path, NETWORK, budget).map(drop),
        ),
        (
            "reader open",
            RocksDbWalletSecondary::open_ready(path, secondary_path, NETWORK, budget).map(drop),
        ),
        (
            "readiness probe",
            RocksDbWalletSecondary::primary_is_ready(path, NETWORK).map(drop),
        ),
        (
            "unfinished-build open",
            RocksDbWalletBuildStore::open(path, NETWORK, budget).map(drop),
        ),
        (
            "projector start",
            RocksDbWalletStore::open_resumable(path, NETWORK, budget).map(|resumable| {
                assert!(
                    matches!(resumable, ResumableWallet::Ready(_)),
                    "the wallet was removed or is absent"
                );
            }),
        ),
    ]
}

fn is_newer_than_binary(error: &RocksDbWalletError) -> bool {
    matches!(
        error,
        RocksDbWalletError::SchemaAdmission(HeaderAdmissionError::NotAdmitted { disposition, .. })
            if matches!(
                &**disposition,
                Disposition::Refuse(RefusalReason::StoreNewerThanBinary { .. })
            )
    )
}

/// Requires that this binary, which has no step, refuses the wallet at `path`
/// as newer than itself through every entry point, and so never rebuilds it.
fn assert_refused_as_newer(path: &Path) {
    for (entry, outcome) in opens(path) {
        assert!(
            matches!(&outcome, Err(error) if is_newer_than_binary(error)),
            "{entry}: {outcome:?}"
        );
    }
}

#[test]
fn the_steps_of_this_binary_form_one_chain() {
    assert_eq!(
        support_with(&crate::schema_upgrade::steps()),
        Some(RocksDbWalletStore::schema_support())
    );
}

#[test]
fn each_schema_has_its_own_families() -> TestResult {
    let steps = sample_steps();
    let baseline = families_at_with(schema(1)?, &steps);
    assert!(!baseline.contains(&COPIES), "{baseline:?}");
    assert_eq!(baseline, families_at_with(schema(1)?, &[]));
    let mut stepped = baseline;
    stepped.push(COPIES);
    assert_eq!(families_at_with(schema(2)?, &steps), stepped);
    Ok(())
}

#[test]
fn a_step_adds_its_family_and_keeps_every_row() -> TestResult {
    let (_temporary, path) = followed_wallet()?;
    let before = closed_families(&path)?;
    assert_eq!(upgrade(&path, &[])?, SchemaUpgrade::NotPending);

    let steps = sample_steps();
    let upgraded = upgrade(&path, &steps)?;
    assert!(
        matches!(
            upgraded,
            SchemaUpgrade::Finished(header)
                if header.schema() == schema(2)? && header.compat_floor() == schema(2)?
        ),
        "{upgraded:?}"
    );
    assert_upgraded(&path, &before)?;
    assert_eq!(upgrade(&path, &steps)?, SchemaUpgrade::NotPending);

    // The floor now refuses this binary, which knows only schema 1.
    assert_refused_as_newer(&path);
    assert_upgraded(&path, &before)
}

#[test]
fn a_stopped_step_fences_the_wallet_and_continues() -> TestResult {
    let (_temporary, path) = followed_wallet()?;
    let before = closed_families(&path)?;
    let steps = sample_steps();
    let asked = Cell::new(0);
    let stopped = upgrade_with(
        &path,
        NETWORK,
        RocksDbResourceBudget::for_local_tests(),
        &steps,
        &|| asked.replace(asked.get() + 1) == 1,
    )?;
    assert_eq!(stopped, SchemaUpgrade::Stopped);
    assert_eq!(
        rows(&closed_families(&path)?, COPIES)?.len(),
        BATCH_ROWS,
        "one batch is durable"
    );
    // The unfinished step keeps every entry point out, the one that removes
    // an unfinished build included.
    assert_refused_as_newer(&path);

    // A binary whose step has the same versions but other rows must not
    // continue this one.
    let other = FamilyBackfill::new(
        SchemaVersion::BASELINE,
        (BLOCK_HASH_BY_HEIGHT_COLUMN_FAMILY, COPIES),
        "another row",
        |_, encoded| Ok(encoded.to_vec()),
    )
    .ok_or("invalid step")?;
    let recorded = observe(&path)?;
    assert_eq!(upgrade(&path, &[other])?, SchemaUpgrade::NotPending);
    assert_eq!(observe(&path)?, recorded);

    assert!(matches!(
        upgrade(&path, &steps)?,
        SchemaUpgrade::Finished(_)
    ));
    assert_upgraded(&path, &before)
}

#[test]
#[allow(
    clippy::disallowed_methods,
    reason = "test creates a raw RocksDB column family directly to exercise upgrade or corruption behavior; test inspects or mutates raw RocksDB column families outside the bounded production open path"
)]
fn a_wallet_that_cannot_be_upgraded_records_no_journal() -> TestResult {
    let steps = sample_steps();
    let unchanged = |path: &Path, recorded: &StoreObservation| -> TestResult {
        assert_eq!(&observe(path)?, recorded);
        Ok(())
    };

    // An unfinished build has no step to run: its builder rebuilds it.
    let temporary = TempDir::new()?;
    let building = temporary.path().join("building");
    let genesis =
        zinder_core::BlockId::new(zinder_core::BlockHeight::new(0), NETWORK.genesis_hash());
    drop(RocksDbWalletBuildStore::create_fresh(
        &building,
        NETWORK,
        zinder_wallet_projection::WalletProjectionBuildPlan::new(genesis),
        1,
        RocksDbResourceBudget::for_local_tests(),
    )?);
    let recorded = observe(&building)?;
    assert_eq!(upgrade(&building, &steps)?, SchemaUpgrade::NotPending);
    unchanged(&building, &recorded)?;

    // Nothing is stored at a path that does not exist, and nothing is created.
    let absent = temporary.path().join("absent");
    assert_eq!(upgrade(&absent, &steps)?, SchemaUpgrade::NotPending);
    assert!(!absent.exists());

    let (_followed, path) = followed_wallet()?;
    let recorded = observe(&path)?;

    // The projector still holds the wallet.
    let holder = RocksDbWalletStore::open_ready_for_following(
        &path,
        NETWORK,
        RocksDbResourceBudget::for_local_tests(),
    )?;
    let locked = upgrade(&path, &steps);
    assert!(
        matches!(locked, Err(RocksDbWalletError::RocksDbOperation { .. })),
        "{locked:?}"
    );
    drop(holder);
    unchanged(&path, &recorded)?;

    // The wallet of another network.
    let other_network = upgrade_with(
        &path,
        Network::ZcashMainnet,
        RocksDbResourceBudget::for_local_tests(),
        &steps,
        &|| false,
    )?;
    assert_eq!(other_network, SchemaUpgrade::NotPending);
    unchanged(&path, &recorded)?;

    // A family no finished or recorded step explains.
    let names = DB::list_cf(&Options::default(), &path)?;
    DB::open_cf(&Options::default(), &path, &names)?.create_cf(COPIES, &Options::default())?;
    let unexplained = upgrade(&path, &steps);
    assert!(
        matches!(
            unexplained,
            Err(RocksDbWalletError::SchemaStepRefused { .. })
        ),
        "{unexplained:?}"
    );
    unchanged(&path, &recorded)
}

#[cfg(unix)]
#[test]
fn a_step_killed_after_journal_continues() -> TestResult {
    kill_and_continue("wallet.schema_upgrade.after_journal")
}

#[cfg(unix)]
#[test]
fn a_step_killed_after_family_continues() -> TestResult {
    kill_and_continue("wallet.schema_upgrade.after_family")
}

#[cfg(unix)]
#[test]
fn a_step_killed_after_batch_continues() -> TestResult {
    kill_and_continue("wallet.schema_upgrade.after_batch")
}

#[cfg(unix)]
#[test]
fn a_step_killed_before_header_continues() -> TestResult {
    kill_and_continue("wallet.schema_upgrade.before_header")
}

#[cfg(unix)]
fn kill_and_continue(crash_point: &str) -> TestResult {
    let (_temporary, path) = followed_wallet()?;
    let before = closed_families(&path)?;
    zinder_testkit::process_crash::run_crash_child(
        "transition::tests::schema_step::step_crash_child_process",
        &path,
        crash_point,
    )?;
    // The journal outlives the kill, so nothing opens or rebuilds the wallet.
    assert_refused_as_newer(&path);
    for (name, source_rows) in &before {
        assert_eq!(rows(&closed_families(&path)?, name)?, source_rows, "{name}");
    }
    assert!(matches!(
        upgrade(&path, &sample_steps())?,
        SchemaUpgrade::Finished(_)
    ));
    assert_upgraded(&path, &before)
}

#[cfg(unix)]
#[test]
fn step_crash_child_process() -> TestResult {
    let Some(child) = zinder_testkit::process_crash::crash_child() else {
        return Ok(());
    };
    upgrade(child.store_path(), &sample_steps())?;
    Err("the crash point did not abort".into())
}
