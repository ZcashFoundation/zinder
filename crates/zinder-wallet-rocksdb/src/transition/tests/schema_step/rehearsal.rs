//! The wallet step that a `--cfg zinder_migration_rehearsal` build declares.
//!
//! Each test declares the step for its own thread, which makes it a binary
//! at schema 2. A cold build is then the fresh schema 2 wallet, and
//! [`downgrade`] turns it into the schema 1 wallet a release leaves behind.

use std::{cell::Cell, path::Path};

use tempfile::TempDir;
use zinder_core::BlockHeight;
use zinder_store::{
    RocksDbCanonicalSecondary, RocksDbOpenRole, RocksDbResourceBudget, SchemaUpgrade,
    open_bounded_rocksdb,
    schema_admission::{ReasonCode, SchemaVersion, StoreHeader, StoreIdentity},
    store_header_file::{Rebuild, observe, replace},
};

use super::{
    super::{
        COINBASE_ONLY_DEPTH, CoinbaseOnlyChain, apply_next_coinbase_only_event,
        next_retained_event, open_checkpointed_secondary, open_coinbase_only_wallet,
    },
    Families, NETWORK, TestResult, closed_families, opens, rows, schema,
};
use crate::{
    RocksDbWalletBuildOptions, RocksDbWalletBuildStore, RocksDbWalletError, RocksDbWalletSecondary,
    RocksDbWalletStore, build_wallet_from_canonical,
    rehearsal_step::{BLOCK_HASH_COPY_COLUMN_FAMILY as COPIES, declare_for_this_thread},
    schema_upgrade::{BATCH_ROWS, steps, upgrade_with},
    store::{BLOCK_HASH_BY_HEIGHT_COLUMN_FAMILY as HASHES, wallet_column_family_descriptors},
};

/// The tip the fresh wallet is built at.
const BUILT_TIP: u32 = 108;

const BUDGET: RocksDbResourceBudget = RocksDbResourceBudget::for_local_tests();

/// A closed wallet built at schema 2 from a coinbase-only chain.
struct BuiltWallet {
    chain: CoinbaseOnlyChain,
    secondary: RocksDbCanonicalSecondary,
    temporary: TempDir,
}

impl BuiltWallet {
    fn build() -> TestResult<Self> {
        let temporary = TempDir::new()?;
        let chain = CoinbaseOnlyChain::publish(temporary.path(), BUILT_TIP)?;
        let secondary = open_checkpointed_secondary(temporary.path(), "canonical-secondary")?;
        // The chain fixture wrote this wallet row by row. A build replaces it.
        std::fs::remove_dir_all(temporary.path().join("wallet"))?;
        cold_build(&secondary, &temporary.path().join("wallet"))?;
        Ok(Self {
            chain,
            secondary,
            temporary,
        })
    }

    fn path(&self) -> std::path::PathBuf {
        self.temporary.path().join("wallet")
    }
}

/// Builds a wallet at `path` from scratch, at this binary's schema.
fn cold_build(secondary: &RocksDbCanonicalSecondary, path: &Path) -> TestResult {
    let built = build_wallet_from_canonical(
        secondary,
        path,
        RocksDbWalletBuildOptions {
            supported_reorg_depth: COINBASE_ONLY_DEPTH,
            ..RocksDbWalletBuildOptions::for_local_tests()
        },
    )?;
    built.store.flush()?;
    Ok(())
}

fn header_at(version: u16) -> TestResult<StoreHeader> {
    let version = schema(version)?;
    StoreHeader::new(StoreIdentity::Wallet, NETWORK, version, version)
        .ok_or_else(|| "invalid header".into())
}

fn drop_copies(path: &Path) -> TestResult {
    let opened = open_bounded_rocksdb(
        RocksDbOpenRole::ExistingPrimary { path },
        BUDGET,
        wallet_column_family_descriptors,
    )?;
    opened.db.drop_cf(COPIES)?;
    Ok(())
}

/// Turns the schema 2 wallet at `path` into the schema 1 wallet a release
/// without the step wrote: the same rows, without the step's family.
fn downgrade(path: &Path) -> TestResult {
    drop_copies(path)?;
    replace(path, header_at(1)?, Rebuild::Finished, None)?;
    Ok(())
}

fn run_step(path: &Path) -> Result<SchemaUpgrade, RocksDbWalletError> {
    RocksDbWalletStore::upgrade_schema(path, NETWORK, BUDGET, || false)
}

/// Starts the step and stops it after its first batch.
fn start_step(path: &Path) -> TestResult {
    let asked = Cell::new(0);
    let stopped = upgrade_with(path, NETWORK, BUDGET, &steps(), &|| {
        asked.replace(asked.get() + 1) == 1
    })?;
    assert_eq!(stopped, SchemaUpgrade::Stopped);
    assert_eq!(rows(&closed_families(path)?, COPIES)?.len(), BATCH_ROWS);
    Ok(())
}

fn assert_finished(upgraded: SchemaUpgrade) -> TestResult {
    assert_eq!(upgraded, SchemaUpgrade::Finished(header_at(2)?));
    Ok(())
}

#[test]
fn this_binary_declares_the_step() -> TestResult {
    let baseline = RocksDbWalletStore::schema_support();
    assert_eq!(baseline.schema(), schema(1)?);
    let _declared = declare_for_this_thread();
    let support = RocksDbWalletStore::schema_support();
    assert_eq!(support.schema(), schema(2)?);
    assert_eq!(support.compat_floor(), schema(2)?);
    Ok(())
}

/// The step leaves the wallet holding what a fresh schema 2 build holds, and
/// the upgraded wallet keeps the new family maintained through more blocks
/// and a reorg.
#[test]
fn the_step_matches_a_fresh_build_and_following_maintains_it() -> TestResult {
    let _declared = declare_for_this_thread();
    let built = BuiltWallet::build()?;
    let path = built.path();
    let fresh = closed_families(&path)?;
    assert_eq!(rows(&fresh, COPIES)?, rows(&fresh, HASHES)?);
    assert!(
        rows(&fresh, COPIES)?.len() > BATCH_ROWS,
        "the step needs batches"
    );

    downgrade(&path)?;
    assert!(!closed_families(&path)?.contains_key(COPIES));
    assert_finished(run_step(&path)?)?;
    assert_eq!(closed_families(&path)?, fresh);
    assert_eq!(run_step(&path)?, SchemaUpgrade::NotPending);

    let BuiltWallet {
        chain,
        mut secondary,
        temporary,
    } = built;
    let tip = BUILT_TIP + 3;
    let chain = chain.append_through(tip)?;
    secondary.try_catch_up()?;
    let mut wallet = open_coinbase_only_wallet(temporary.path())?;
    while wallet.ready_evidence().source_position.tip.height < BlockHeight::new(tip) {
        apply_next_coinbase_only_event(&mut wallet, &secondary)?;
    }
    let appended_tip = wallet.ready_evidence().source_position.tip;
    let _chain = chain.replace_tip()?;
    secondary.try_catch_up()?;
    assert!(
        next_retained_event(&secondary, &wallet)?
            .reverted_range()
            .is_some()
    );
    apply_next_coinbase_only_event(&mut wallet, &secondary)?;
    let replaced_tip = wallet.ready_evidence().source_position.tip;
    assert_eq!(replaced_tip.height, appended_tip.height);
    assert_ne!(replaced_tip.hash, appended_tip.hash);
    wallet.flush()?;
    drop(wallet);

    let rebuilt_path = temporary.path().join("wallet-rebuilt");
    cold_build(&secondary, &rebuilt_path)?;
    let (followed, rebuilt) = (closed_families(&path)?, closed_families(&rebuilt_path)?);
    assert_eq!(rows(&followed, COPIES)?, rows(&followed, HASHES)?);
    for family in [COPIES, HASHES] {
        assert_eq!(
            rows(&followed, family)?,
            rows(&rebuilt, family)?,
            "{family}"
        );
    }
    let (height, hash) = rows(&followed, COPIES)?.last().ok_or("no copied row")?;
    assert_eq!(**height, tip.to_be_bytes());
    assert!(
        hash.windows(32)
            .any(|window| window == replaced_tip.hash.as_bytes()),
        "the copy holds the replacement block"
    );
    Ok(())
}

fn assert_awaits_step(path: &Path, code: ReasonCode, kept: &Families) -> TestResult {
    for (entry, outcome) in opens(path) {
        if entry == "readiness probe" {
            assert!(outcome.is_ok(), "{entry}: {outcome:?}");
            continue;
        }
        assert!(
            matches!(
                &outcome,
                Err(RocksDbWalletError::SchemaStepPending { code: found, .. }) if *found == code
            ),
            "{entry}: {outcome:?}"
        );
        assert!(outcome.is_err_and(|error| error.awaits_schema_step()));
    }
    assert!(!RocksDbWalletSecondary::primary_is_ready(path, NETWORK)?);
    // No build can start over the wallet either.
    let genesis = zinder_core::BlockId::new(BlockHeight::new(0), NETWORK.genesis_hash());
    let fresh = RocksDbWalletBuildStore::create_fresh(
        path,
        NETWORK,
        zinder_wallet_projection::WalletProjectionBuildPlan::new(genesis),
        1,
        BUDGET,
    );
    assert!(
        matches!(fresh, Err(RocksDbWalletError::PathNotFresh { .. })),
        "{fresh:?}"
    );
    let found = closed_families(path)?;
    for (name, kept_rows) in kept {
        assert_eq!(rows(&found, name)?, kept_rows, "{name}");
    }
    Ok(())
}

/// A wallet that awaits its step, or stopped inside it, keeps every row.
///
/// Every open refuses it as awaiting the step. The open that precedes the
/// removal of an unfinished build and the projector's start refuse it the
/// same way, so nothing rebuilds it. A reader's probe reports it as not
/// ready, and the reader serves it once the step finished.
#[test]
fn a_wallet_awaiting_its_step_is_kept_and_readers_wait_for_it() -> TestResult {
    let _declared = declare_for_this_thread();
    let built = BuiltWallet::build()?;
    let path = built.path();
    let secondary_path = built.temporary.path().join("wallet-reader");
    let open_reader =
        || RocksDbWalletSecondary::open_ready(&path, &secondary_path, NETWORK, BUDGET);
    let served = open_reader()?.ready_evidence().clone();
    let fresh = closed_families(&path)?;

    downgrade(&path)?;
    let released = closed_families(&path)?;
    assert_awaits_step(&path, ReasonCode::MigrationRequired, &released)?;

    start_step(&path)?;
    assert_awaits_step(&path, ReasonCode::MigrationInProgress, &released)?;

    assert_finished(run_step(&path)?)?;
    assert!(RocksDbWalletSecondary::primary_is_ready(&path, NETWORK)?);
    assert_eq!(open_reader()?.ready_evidence(), &served);
    assert_eq!(closed_families(&path)?, fresh);
    Ok(())
}

/// A wallet at schema 1 must not hold the step's family, and one at schema 2
/// must.
#[test]
fn each_schema_requires_exactly_its_families() -> TestResult {
    let _declared = declare_for_this_thread();
    let built = BuiltWallet::build()?;
    let path = built.path();

    replace(&path, header_at(1)?, Rebuild::Finished, None)?;
    let recorded = observe(&path)?;
    let unexplained = run_step(&path);
    assert!(
        matches!(
            unexplained,
            Err(RocksDbWalletError::SchemaStepRefused { .. })
        ),
        "{unexplained:?}"
    );
    assert_eq!(observe(&path)?, recorded);

    drop_copies(&path)?;
    replace(&path, header_at(2)?, Rebuild::Finished, None)?;
    let incomplete = RocksDbWalletStore::open_ready_for_following(&path, NETWORK, BUDGET).map(drop);
    assert!(
        matches!(
            &incomplete,
            Err(RocksDbWalletError::ColumnFamilyContractMismatch { expected, observed })
                if expected.iter().any(|name| name == COPIES)
                    && !observed.iter().any(|name| name == COPIES)
        ),
        "{incomplete:?}"
    );
    assert_eq!(SchemaVersion::BASELINE, schema(1)?);
    Ok(())
}
