//! Regtest fixtures for the persisted format gates.

use std::{
    collections::BTreeMap,
    fs,
    path::{Component, Path, PathBuf},
};

use eyre::{Result, ensure, eyre};
use rust_rocksdb::{DB, IteratorMode, Options};
use sha2::{Digest, Sha256};
use zinder_core::{
    BlockHeight, Network, TransactionId, TransparentOutPoint, TransparentUnspentOutput,
};
use zinder_store::{RocksDbResourceBudget, open_bounded_rocksdb_read_only_probe};

use crate::{
    CanonicalBaseline, CanonicalWriterFixture, ChainFixture, TransparentTestKey,
    sample_regtest_upgrade_activations,
};

/// Publishes two blocks with a settled prefix and a wallet credit at the live tip.
pub fn regtest_writer() -> Result<CanonicalWriterFixture> {
    let chain = ChainFixture::new(Network::ZcashRegtest).extend_blocks(2);
    let block = chain
        .block_at(BlockHeight::new(2))
        .ok_or_else(|| eyre!("missing credit block"))?;
    let credit = TransparentUnspentOutput::new(
        TransparentTestKey::from_seed(&[42; 32])?.address_script_bytes(),
        TransparentOutPoint::new(TransactionId::from_bytes([1; 32]), 0),
        10,
        block.height,
        block.hash,
    );
    let chain = chain.with_address_output_index(credit);
    CanonicalWriterFixture::publish(
        &CanonicalBaseline::new(&chain).with_settled_tip(BlockHeight::new(1)),
        &sample_regtest_upgrade_activations(),
    )
}

fn fixtures(version: u16) -> PathBuf {
    // Nextest runs each binary in its crate, including after archive remapping.
    Path::new("../../crates/zinder-testkit/tests/fixtures").join(format!("v{version}"))
}

fn writing() -> bool {
    std::env::var("ZINDER_TEST_WRITE_FORMATS").as_deref() == Ok("1")
}

/// Checks the compiled version and exact writer output against the locked vector.
/// Returns the fixture bytes so the reader exercises the checked-in representation.
pub fn vector(store: &str, version: u16, file: &str, encoded: &[u8]) -> Result<Vec<u8>> {
    let lock: serde_json::Value = serde_json::from_slice(&fs::read("../../formats.lock")?)?;
    ensure!(
        lock[store]["version"] == version,
        "{store}: version differs from formats.lock, register a migration or declare a rebuild"
    );
    let path = fixtures(version).join(file);
    if writing() {
        fs::write(&path, encoded)?;
    }
    let golden = fs::read(&path)?;
    ensure!(
        encoded == golden,
        "{store}: {file} changed, bump the format version and add a migration or declare a rebuild"
    );
    Ok(golden)
}

/// Unpacks an immutable physical checkpoint into a new directory. During initial
/// capture only, a missing seed is taken from the supplied production checkpoint.
pub fn v1_checkpoint(name: &str, fresh: &Path, destination: &Path) -> Result<()> {
    let path = fixtures(1).join(format!("{name}.zst"));
    if writing() && !path.try_exists()? {
        let mut files = BTreeMap::new();
        for entry in fs::read_dir(fresh)? {
            let entry = entry?;
            if entry.file_name() == "LOG" {
                continue;
            }
            ensure!(entry.file_type()?.is_file(), "expected a flat checkpoint");
            files.insert(
                entry
                    .file_name()
                    .into_string()
                    .map_err(|_| eyre!("non-UTF8 file"))?,
                hex::encode(fs::read(entry.path())?),
            );
        }
        if name == "canonical" {
            // The offline migration runner locks this existing file before opening the source.
            files.entry("LOCK".to_owned()).or_default();
        }
        let bytes = serde_json::to_vec(&files)?;
        fs::write(&path, zstd::encode_all(bytes.as_slice(), 12)?)?;
    }
    let files: BTreeMap<String, String> =
        serde_json::from_reader(zstd::Decoder::new(fs::File::open(path)?)?)?;
    fs::create_dir(destination)?;
    for (file, bytes) in files {
        let mut components = Path::new(&file).components();
        ensure!(
            matches!(components.next(), Some(Component::Normal(_))) && components.next().is_none(),
            "invalid fixture file name"
        );
        fs::write(destination.join(file), hex::decode(bytes)?)?;
    }
    Ok(())
}

/// Counts and hashes every family, including empty ones, in bytewise key order.
pub fn family_digests(path: &Path) -> Result<BTreeMap<String, (u64, String)>> {
    let names = DB::list_cf(&Options::default(), path)?;
    let opened = open_bounded_rocksdb_read_only_probe(
        path,
        &names,
        RocksDbResourceBudget::for_local_tests(),
    )?;
    let mut families = BTreeMap::new();
    for name in names {
        let family = opened
            .db
            .cf_handle(&name)
            .ok_or_else(|| eyre!("missing family {name}"))?;
        let mut hash = Sha256::new();
        let mut count = 0;
        for row in opened.db.iterator_cf(&family, IteratorMode::Start) {
            let (key, stored) = row?;
            for part in [key.as_ref(), stored.as_ref()] {
                hash.update(u64::try_from(part.len())?.to_be_bytes());
                hash.update(part);
            }
            count += 1;
        }
        families.insert(name, (count, hex::encode(hash.finalize())));
    }
    Ok(families)
}

#[test]
fn formats_lock_covers_all_fixtures_and_migrations() -> Result<()> {
    let checked = std::process::Command::new("python3")
        .arg("../../scripts/check-formats.py")
        .status()?;
    ensure!(checked.success(), "formats.lock verification failed");
    Ok(())
}
