//! Golden format and pinned v1 store upgrade gates for the canonical `RocksDB` store.

use std::{collections::BTreeMap, path::Path};
#[cfg(not(zinder_migration_rehearsal))]
use std::{collections::BTreeSet, fs};

use rust_rocksdb::{DB, IteratorMode, Options};
use tempfile::TempDir;
use zinder_core::Network;
use zinder_testkit::formats;
#[cfg(not(zinder_migration_rehearsal))]
use zinder_testkit::sample_regtest_upgrade_activations;

#[cfg(not(zinder_migration_rehearsal))]
use super::{
    CANONICAL_STORE_SCHEMA_VERSION, CanonicalReorgPolicy, RawBlobRetention,
    construction_manifest::{
        CANONICAL_CONSTRUCTION_MANIFEST_FILE_NAME, CANONICAL_CONSTRUCTION_MANIFEST_FORMAT_VERSION,
    },
    rocksdb::BLOCK_HASH_INDEX_COLUMN_FAMILY,
    schema_upgrade::{FamilyBackfill, upgrade_with},
};
use super::{
    RocksDbCanonicalStore, rocksdb::BLOCK_HEADER_COLUMN_FAMILY, schema_upgrade::SchemaUpgrade,
};
#[cfg(not(zinder_migration_rehearsal))]
use crate::schema_admission::JournalState;
use crate::{
    RocksDbResourceBudget,
    schema_admission::{SchemaVersion, StoreContents, StoreHeader, StoreIdentity},
    store_header_file::observe,
};

type Rows = Vec<(Box<[u8]>, Box<[u8]>)>;
type TestResult<T = ()> = Result<T, Box<dyn std::error::Error>>;

const NETWORK: Network = Network::ZcashRegtest;
#[cfg(not(zinder_migration_rehearsal))]
const HASHES_CF: &str = "pinned_header_hash";
#[cfg(not(zinder_migration_rehearsal))]
const COPIES_CF: &str = "pinned_hash_copy";

fn decode_hex(encoded: &str) -> TestResult<Vec<u8>> {
    let bytes = encoded.as_bytes();
    if !bytes.len().is_multiple_of(2) {
        return Err("hex string must have even length".into());
    }
    let nibble = |byte: u8| -> TestResult<u8> {
        match byte {
            b'0'..=b'9' => Ok(byte - b'0'),
            b'a'..=b'f' => Ok(byte - b'a' + 10),
            b'A'..=b'F' => Ok(byte - b'A' + 10),
            _ => Err("invalid hex character".into()),
        }
    };
    let mut decoded = Vec::with_capacity(bytes.len() / 2);
    for pair in bytes.as_chunks::<2>().0 {
        decoded.push((nibble(pair[0])? << 4) | nibble(pair[1])?);
    }
    Ok(decoded)
}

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

#[cfg(not(zinder_migration_rehearsal))]
fn multi_step_chain() -> TestResult<Vec<FamilyBackfill>> {
    let v1 = SchemaVersion::new(1).ok_or("invalid schema 1")?;
    let v2 = SchemaVersion::new(2).ok_or("invalid schema 2")?;
    let step_1 = FamilyBackfill::new(
        v1,
        (BLOCK_HEADER_COLUMN_FAMILY, HASHES_CF),
        "block hash",
        |_, encoded| Ok(encoded.iter().take(32).copied().collect()),
    )
    .ok_or("failed to construct step 1->2")?;
    let step_2 = FamilyBackfill::new(
        v2,
        (BLOCK_HASH_INDEX_COLUMN_FAMILY, COPIES_CF),
        "same row",
        |_, encoded| Ok(encoded.to_vec()),
    )
    .ok_or("failed to construct step 2->3")?;
    Ok(vec![step_1, step_2])
}

#[test]
fn golden_format_store_headers() -> TestResult {
    let encoded = serde_json::to_vec_pretty(&formats::store_header_vectors()?)?;
    let golden = formats::vector("store-headers", 1, "store-headers.json", &encoded)?;
    let decoded: BTreeMap<String, String> = serde_json::from_slice(&golden)?;
    for (name, expected_identity) in [
        ("canonical", StoreIdentity::Canonical),
        ("wallet", StoreIdentity::Wallet),
        ("materialized-views", StoreIdentity::MaterializedViews),
    ] {
        let raw = decode_hex(
            decoded
                .get(name)
                .ok_or_else(|| format!("missing header entry for {name}"))?,
        )?;
        assert!(raw.starts_with(b"ZNDRSH01"), "missing ZNDRSH01 magic");
        let header = StoreHeader::decode(&raw)?;
        assert_eq!(header.identity(), expected_identity);
        assert_eq!(header.network(), NETWORK);
        assert_eq!(header.schema(), SchemaVersion::BASELINE);
        assert_eq!(header.compat_floor(), SchemaVersion::BASELINE);
    }
    Ok(())
}

#[cfg(not(zinder_migration_rehearsal))]
#[test]
fn golden_format_canonical_store_and_manifest() -> TestResult {
    let temporary = TempDir::new()?;
    let mut writer = formats::regtest_writer()?;
    let primary_path = writer.canonical_primary_path().to_path_buf();
    let owner_guard = writer.take_canonical_primary()?;
    drop(owner_guard);
    let activations = sample_regtest_upgrade_activations();
    let mut owner = RocksDbCanonicalStore::open_ready(
        &primary_path,
        &activations,
        RawBlobRetention::All,
        CanonicalReorgPolicy::new(2)?,
        RocksDbResourceBudget::for_local_tests(),
    )?;
    let mut resolver = super::spent_outputs::SpentOutputResolver::new(0);
    while let Some(next_range) = owner.next_unrecorded_spent_output_range()? {
        let spent_run = owner.resolve_spent_outputs(&mut resolver, next_range)?;
        owner.commit_spent_outputs(&spent_run)?;
    }
    let fresh = temporary.path().join("fresh");
    owner.create_owner_checkpoint(&fresh, RocksDbResourceBudget::for_local_tests())?;
    let frozen = temporary.path().join("frozen");
    formats::checkpoint("canonical", CANONICAL_STORE_SCHEMA_VERSION, &fresh, &frozen)?;

    let rows = formats::partitioned_family_digests_with_optional(
        &fresh,
        &["light_client_proof"],
        |_, _| None,
    )?;
    let frozen_rows = formats::partitioned_family_digests_with_optional(
        &frozen,
        &["light_client_proof"],
        |_, _| None,
    )?;
    let serialized = serde_json::to_vec_pretty(&frozen_rows)?;
    formats::vector(
        "canonical",
        CANONICAL_STORE_SCHEMA_VERSION,
        "canonical.json",
        &serialized,
    )?;
    // `default` holds `store_control`, which carries random cursor_auth_key and
    // construction_manifest_sha256 (binding random construction_id). Pin the frozen
    // checkpoint's exact `default` digest in canonical.json and verify every other
    // column family matches the freshly rebuilt store identically.
    assert_eq!(rows.len(), frozen_rows.len());
    assert_eq!(
        rows.get("default").map(|(count, _)| count),
        frozen_rows.get("default").map(|(count, _)| count)
    );
    for (family, digest) in &rows {
        if family != "default" {
            assert_eq!(
                frozen_rows.get(family),
                Some(digest),
                "canonical: rebuilt store differs from frozen v1 checkpoint in {family}"
            );
        }
    }

    let raw_manifest = fs::read(fresh.join(CANONICAL_CONSTRUCTION_MANIFEST_FILE_NAME))?;
    let normalized_manifest = formats::normalize_construction_manifest(&raw_manifest)?;
    formats::vector(
        "canonical",
        CANONICAL_CONSTRUCTION_MANIFEST_FORMAT_VERSION,
        CANONICAL_CONSTRUCTION_MANIFEST_FILE_NAME,
        &normalized_manifest,
    )?;
    // The frozen checkpoint carries its own immutable 32-char lowercase hex construction_id.
    let frozen_manifest = fs::read(frozen.join(CANONICAL_CONSTRUCTION_MANIFEST_FILE_NAME))?;
    let normalized_frozen = formats::normalize_construction_manifest(&frozen_manifest)?;
    assert_eq!(normalized_manifest, normalized_frozen);
    Ok(())
}

#[cfg(not(zinder_migration_rehearsal))]
#[test]
fn pinned_canonical_v1_upgrade_skips_version_chain() -> TestResult {
    formats::verify_fixture_sha256("canonical", 1, "canonical.zst")?;
    let temporary = TempDir::new()?;
    let store_path = temporary.path().join("canonical");
    formats::restore_v1_checkpoint("canonical", &store_path)?;
    let before = read_families(&store_path)?;
    let before_names: BTreeSet<&str> = before.iter().map(|(name, _)| name.as_str()).collect();
    assert!(!before_names.contains(HASHES_CF));
    assert!(!before_names.contains(COPIES_CF));

    let chain = multi_step_chain()?;
    let target = SchemaVersion::new(3).ok_or("invalid schema 3")?;
    let outcome = upgrade_with(
        &store_path,
        NETWORK,
        RocksDbResourceBudget::for_local_tests(),
        &chain,
        &|| false,
    )?;
    let expected_header = StoreHeader::new(StoreIdentity::Canonical, NETWORK, target, target)
        .ok_or("invalid expected header")?;
    assert_eq!(outcome, SchemaUpgrade::Finished(expected_header));

    let after = read_families(&store_path)?;
    for (name, source_rows) in &before {
        assert_eq!(find_rows(&after, name)?, source_rows, "{name}");
    }
    let expected_hashes: Rows = find_rows(&before, BLOCK_HEADER_COLUMN_FAMILY)?
        .iter()
        .map(|(key, encoded)| (key.clone(), encoded.iter().take(32).copied().collect()))
        .collect();
    assert_eq!(find_rows(&after, HASHES_CF)?, &expected_hashes);
    assert_eq!(
        find_rows(&after, COPIES_CF)?,
        find_rows(&before, BLOCK_HASH_INDEX_COLUMN_FAMILY)?
    );
    let observed = observe(&store_path)?;
    let StoreContents::Header(header) = observed.active().contents() else {
        return Err("missing upgraded header".into());
    };
    assert_eq!(header.schema(), target);
    assert_eq!(header.compat_floor(), target);
    assert_eq!(observed.active().journal(), JournalState::Absent);

    let repeat = upgrade_with(
        &store_path,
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
fn pinned_canonical_v1_rehearsal_upgrade() -> TestResult {
    use super::rehearsal_step::BLOCK_SUMMARY_COLUMN_FAMILY;

    formats::verify_fixture_sha256("canonical", 1, "canonical.zst")?;
    let temporary = TempDir::new()?;
    let store_path = temporary.path().join("canonical");
    formats::restore_v1_checkpoint("canonical", &store_path)?;
    let before = read_families(&store_path)?;

    let budget = RocksDbResourceBudget::for_local_tests();
    let outcome = RocksDbCanonicalStore::upgrade_schema(&store_path, NETWORK, budget, || false)?;
    let schema_2 = SchemaVersion::new(2).ok_or("invalid schema 2")?;
    let expected_header = StoreHeader::new(StoreIdentity::Canonical, NETWORK, schema_2, schema_2)
        .ok_or("invalid expected header")?;
    assert_eq!(outcome, SchemaUpgrade::Finished(expected_header));

    let after = read_families(&store_path)?;
    for (name, source_rows) in &before {
        assert_eq!(find_rows(&after, name)?, source_rows, "{name}");
    }
    let summaries = find_rows(&after, BLOCK_SUMMARY_COLUMN_FAMILY)?;
    let headers = find_rows(&before, BLOCK_HEADER_COLUMN_FAMILY)?;
    assert_eq!(summaries.len(), headers.len());
    assert_ne!(summaries.as_slice(), []);

    let observed = observe(&store_path)?;
    let StoreContents::Header(header) = observed.active().contents() else {
        return Err("missing upgraded header".into());
    };
    assert_eq!(header.schema(), schema_2);
    assert_eq!(header.compat_floor(), schema_2);
    assert_eq!(
        RocksDbCanonicalStore::upgrade_schema(&store_path, NETWORK, budget, || false)?,
        SchemaUpgrade::NotPending
    );
    Ok(())
}
