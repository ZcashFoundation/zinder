//! Pinned v1 wallet store verification and upgrade-chain gates.

use std::{collections::BTreeSet, path::Path};

use rust_rocksdb::{DB, IteratorMode, Options};
use tempfile::TempDir;
use zinder_core::Network;
use zinder_store::{
    RocksDbResourceBudget, SchemaUpgrade,
    schema_admission::{
        GenerationObservation, JournalState, SchemaVersion, StoreContents, StoreHeader,
        StoreIdentity, StoreObservation,
    },
    store_header_file::observe,
};
use zinder_testkit::formats;
use zinder_wallet_projection::WALLET_STORE_CONTROL_KEY;

use crate::{
    schema_upgrade::{FamilyBackfill, upgrade_with},
    store::BLOCK_HASH_BY_HEIGHT_COLUMN_FAMILY,
};

type Rows = Vec<(Box<[u8]>, Box<[u8]>)>;
type TestResult<T = ()> = Result<T, Box<dyn std::error::Error>>;

const NETWORK: Network = Network::ZcashRegtest;
const COPY_CF: &str = "pinned_block_hash_copy";
const KEY_PREFIX_CF: &str = "pinned_block_hash_key_tag";

#[allow(
    clippy::disallowed_methods,
    reason = "test inspects raw RocksDB column families in read-only mode outside the bounded production open path"
)]
fn read_families(path: &Path) -> TestResult<Vec<(String, Rows)>> {
    let mut names = DB::list_cf(&Options::default(), path)?;
    names.sort();
    let db = DB::open_cf_for_read_only(&Options::default(), path, &names, false)?;
    let mut families = Vec::new();
    for name in names {
        let family = db.cf_handle(&name).ok_or("missing family")?;
        let rows = db
            .iterator_cf(&family, IteratorMode::Start)
            .collect::<Result<Rows, _>>()?;
        drop(family);
        families.push((name, rows));
    }
    Ok(families)
}

fn find_rows<'a>(families: &'a [(String, Rows)], name: &str) -> TestResult<&'a Rows> {
    families
        .iter()
        .find(|(family, _)| family == name)
        .map(|(_, rows)| rows)
        .ok_or_else(|| format!("missing family {name}").into())
}

fn multi_step_chain() -> TestResult<Vec<FamilyBackfill>> {
    let v1 = SchemaVersion::new(1).ok_or("invalid schema 1")?;
    let v2 = SchemaVersion::new(2).ok_or("invalid schema 2")?;
    let step_1 = FamilyBackfill::new(
        v1,
        (BLOCK_HASH_BY_HEIGHT_COLUMN_FAMILY, COPY_CF),
        "same row",
        |_, encoded| Ok(encoded.to_vec()),
    )
    .ok_or("failed to construct wallet step 1->2")?;
    let step_2 = FamilyBackfill::new(
        v2,
        (BLOCK_HASH_BY_HEIGHT_COLUMN_FAMILY, KEY_PREFIX_CF),
        "height key and block hash",
        |key, encoded| Ok([key, encoded].concat()),
    )
    .ok_or("failed to construct wallet step 2->3")?;
    Ok(vec![step_1, step_2])
}

#[test]
fn pinned_wallet_v1_upgrade_skips_version_chain() -> TestResult {
    formats::verify_fixture_sha256("wallet", 1, "wallet.zst")?;
    let temporary = TempDir::new()?;
    let wallet_path = temporary.path().join("wallet");
    formats::restore_v1_checkpoint("wallet", &wallet_path)?;
    let before = read_families(&wallet_path)?;
    let before_names: BTreeSet<&str> = before.iter().map(|(name, _)| name.as_str()).collect();
    assert!(!before_names.contains(COPY_CF));
    assert!(!before_names.contains(KEY_PREFIX_CF));
    assert!(
        find_rows(&before, "default")?
            .iter()
            .any(|(key, _)| key.as_ref() == WALLET_STORE_CONTROL_KEY)
    );

    let chain = multi_step_chain()?;
    let target = SchemaVersion::new(3).ok_or("invalid schema 3")?;
    let outcome = upgrade_with(
        &wallet_path,
        NETWORK,
        RocksDbResourceBudget::for_local_tests(),
        &chain,
        &|| false,
    )?;
    let expected_header = StoreHeader::new(StoreIdentity::Wallet, NETWORK, target, target)
        .ok_or("invalid expected header")?;
    assert_eq!(outcome, SchemaUpgrade::Finished(expected_header));

    let after = read_families(&wallet_path)?;
    for (name, source_rows) in &before {
        assert_eq!(find_rows(&after, name)?, source_rows, "{name}");
    }
    let hashes = find_rows(&before, BLOCK_HASH_BY_HEIGHT_COLUMN_FAMILY)?;
    assert_eq!(find_rows(&after, COPY_CF)?, hashes);
    let tagged: Rows = hashes
        .iter()
        .map(|(key, encoded)| {
            (
                key.clone(),
                [key.as_ref(), encoded.as_ref()].concat().into(),
            )
        })
        .collect();
    assert_eq!(find_rows(&after, KEY_PREFIX_CF)?, &tagged);

    let expected_header = StoreHeader::new(StoreIdentity::Wallet, NETWORK, target, target)
        .ok_or("invalid expected header")?;
    assert_eq!(
        observe(&wallet_path)?,
        StoreObservation::from(
            GenerationObservation::new(StoreContents::Header(expected_header))
                .with_journal(JournalState::Absent)
        )
    );

    let repeat = upgrade_with(
        &wallet_path,
        NETWORK,
        RocksDbResourceBudget::for_local_tests(),
        &chain,
        &|| false,
    )?;
    assert_eq!(repeat, SchemaUpgrade::NotPending);
    Ok(())
}

#[cfg(zinder_migration_rehearsal)]
#[test]
fn pinned_wallet_v1_rehearsal_upgrade() -> TestResult {
    use crate::{RocksDbWalletStore, rehearsal_step::BLOCK_HASH_COPY_COLUMN_FAMILY};

    formats::verify_fixture_sha256("wallet", 1, "wallet.zst")?;
    let temporary = TempDir::new()?;
    let wallet_path = temporary.path().join("wallet");
    formats::restore_v1_checkpoint("wallet", &wallet_path)?;
    let before = read_families(&wallet_path)?;

    let budget = RocksDbResourceBudget::for_local_tests();
    let outcome = RocksDbWalletStore::upgrade_schema(&wallet_path, NETWORK, budget, || false)?;
    let schema_2 = SchemaVersion::new(2).ok_or("invalid schema 2")?;
    let expected_header = StoreHeader::new(StoreIdentity::Wallet, NETWORK, schema_2, schema_2)
        .ok_or("invalid expected header")?;
    assert_eq!(outcome, SchemaUpgrade::Finished(expected_header));

    let after = read_families(&wallet_path)?;
    for (name, source_rows) in &before {
        assert_eq!(find_rows(&after, name)?, source_rows, "{name}");
    }
    assert_eq!(
        find_rows(&after, BLOCK_HASH_COPY_COLUMN_FAMILY)?,
        find_rows(&before, BLOCK_HASH_BY_HEIGHT_COLUMN_FAMILY)?
    );

    let expected_header = StoreHeader::new(StoreIdentity::Wallet, NETWORK, schema_2, schema_2)
        .ok_or("invalid expected header")?;
    assert_eq!(
        observe(&wallet_path)?,
        StoreObservation::from(
            GenerationObservation::new(StoreContents::Header(expected_header))
                .with_journal(JournalState::Absent)
        )
    );
    assert_eq!(
        RocksDbWalletStore::upgrade_schema(&wallet_path, NETWORK, budget, || false)?,
        SchemaUpgrade::NotPending
    );
    Ok(())
}
