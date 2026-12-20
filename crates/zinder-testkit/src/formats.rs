//! Regtest fixtures and lock verification helpers for persisted format gates.

use std::{
    collections::BTreeMap,
    fs,
    path::{Component, Path, PathBuf},
};

use eyre::{Result, WrapErr as _, ensure, eyre};
use rust_rocksdb::{DB, IteratorMode, Options};
use sha2::{Digest, Sha256};
use zinder_core::{
    BlockHeight, CommitmentTreeFrontier, CommitmentTreeFrontiers, CompactBlock,
    CompactSaplingOutput, CompactSaplingSpend, CompactShieldedAction, CompactTransaction,
    CompactTransactionData, MempoolEvictionReason, Network, SUBTREE_LEAF_COUNT, ShieldedProtocol,
    SubtreeRootHash, SubtreeRootIndex, TransactionId, TransparentInputFact, TransparentLock,
    TransparentOutPoint, TransparentSpendFact, TransparentUnspentOutput, UnixTimestampMillis,
};
use zinder_store::{
    CanonicalBuildSubtreeRoot, CanonicalReorgPolicy, DEFAULT_SETTLED_SEGMENT_BLOCKS, MempoolEvent,
    RawBlobRetention, RocksDbResourceBudget, open_bounded_rocksdb_read_only_probe,
    schema_admission::{SchemaVersion, StoreHeader, StoreIdentity},
};

use crate::{
    CanonicalBaseline, CanonicalWriterFixture, ChainFixture, FixtureTransactionRows,
    TransparentTestKey, frontier_of_size, sample_regtest_upgrade_activations,
};

const SETTLED: u32 = DEFAULT_SETTLED_SEGMENT_BLOCKS;
const TIP: BlockHeight = BlockHeight::new(SETTLED + 2);
const FUNDING_ID: TransactionId = TransactionId::from_bytes(nonuniform_id(1));
const DISPLACED_ID: TransactionId = TransactionId::from_bytes(nonuniform_id(2));
const PAYMENT_ID: TransactionId = TransactionId::from_bytes(nonuniform_id(3));
const MEMPOOL_ID: TransactionId = TransactionId::from_bytes(nonuniform_id(4));
const REPLACEMENT_COINBASE_ID: TransactionId = TransactionId::from_bytes(nonuniform_id(5));
const SHIELDED_SETTLED_ID: TransactionId = TransactionId::from_bytes(nonuniform_id(6));

/// Deterministic construction ID used when normalizing random build entropy.
pub const NORMALIZED_CONSTRUCTION_ID: &str = "00000000000000000000000000000000";

/// The payment spends the first post-quantum output after three script outputs.
pub const POST_QUANTUM_CREDIT: TransparentOutPoint = TransparentOutPoint::new(FUNDING_ID, 3);
/// Post-quantum change follows the payment's script change.
pub const POST_QUANTUM_CHANGE: TransparentOutPoint = TransparentOutPoint::new(PAYMENT_ID, 1);
/// Distinct tags and nonuniform commitment bytes expose field and byte order changes.
pub const POST_QUANTUM_LOCK: TransparentLock = TransparentLock::PostQuantum {
    format: 1,
    scheme: 2,
    commitment: *b"post-quantum-regtest-wallet-lock",
};

/// Returns a 32-byte array whose bytes are asymmetric and distinct under reversal.
#[must_use]
pub const fn nonuniform_id(seed: u8) -> [u8; 32] {
    let mut bytes = [0_u8; 32];
    let mut index = 0;
    while index < 32 {
        #[allow(
            clippy::cast_possible_truncation,
            reason = "index is bounded strictly below 32"
        )]
        let step = index as u8;
        bytes[index] = seed
            .wrapping_mul(17)
            .wrapping_add(step.wrapping_mul(7))
            .wrapping_add(1);
        index += 1;
    }
    bytes
}

/// Returns the deterministic funding transaction ID used by [`regtest_writer`].
#[must_use]
pub const fn funding_transaction_id() -> TransactionId {
    FUNDING_ID
}

/// Returns the deterministic payment transaction ID used by [`regtest_writer`].
#[must_use]
pub const fn payment_transaction_id() -> TransactionId {
    PAYMENT_ID
}

/// Returns the binary `ZNDRSH01` baseline store headers for all store identities on Regtest.
///
/// # Errors
///
/// Returns an error if constructing a baseline [`StoreHeader`] fails.
pub fn store_header_vectors() -> Result<BTreeMap<String, String>> {
    let mut headers = BTreeMap::new();
    for identity in [
        StoreIdentity::Canonical,
        StoreIdentity::Wallet,
        StoreIdentity::MaterializedViews,
    ] {
        let header = StoreHeader::new(
            identity,
            Network::ZcashRegtest,
            SchemaVersion::BASELINE,
            SchemaVersion::BASELINE,
        )
        .ok_or_else(|| eyre!("invalid baseline header for {}", identity.as_str()))?;
        headers.insert(identity.as_str().to_owned(), hex::encode(header.encode()));
    }
    Ok(headers)
}

/// Seals one segment, replaces the live tip with a transparent spend, and records a mempool event.
///
/// # Errors
///
/// Returns an error if constructing or publishing the synthetic Regtest store fails.
pub fn regtest_writer() -> Result<CanonicalWriterFixture> {
    let chain = ChainFixture::new(Network::ZcashRegtest)
        .with_raw_blob_retention(RawBlobRetention::All)
        .extend_blocks(TIP.value());
    let credit_block = chain
        .block_at(BlockHeight::new(SETTLED + 1))
        .ok_or_else(|| eyre!("missing credit block"))?;
    let credit = TransparentUnspentOutput::new(
        TransparentTestKey::from_seed(&[42; 32])?.address_script_bytes(),
        TransparentOutPoint::new(FUNDING_ID, 1),
        50_000,
        credit_block.height,
        credit_block.hash,
    );
    let funding = FixtureTransactionRows::from_raw_transaction(
        credit.outpoint.transaction_id,
        credit.block_height,
        credit.block_hash,
        0,
        [1; 16],
    );
    let tip = chain.block_at(TIP).ok_or_else(|| eyre!("missing tip"))?;
    let displaced = FixtureTransactionRows::coinbase(DISPLACED_ID, TIP, tip.hash, [2; 16]);
    let replacement = spending_branch(&chain, &credit)?;
    // Output indexes must be contiguous. Spending 1 and retaining 2 exposes
    // byte-order changes in both spent and unspent keys.
    let mut history = chain.with_transaction_rows(funding);
    for index in 0..=2 {
        let mut output = credit.clone();
        output.outpoint.output_index = index;
        history = history.with_address_output_index(output);
    }
    let post_quantum = TransparentUnspentOutput::with_lock(
        POST_QUANTUM_LOCK,
        POST_QUANTUM_CREDIT,
        12_000,
        credit.block_height,
        credit.block_hash,
    );
    let history = with_subtrees(
        history
            .with_address_output_index(post_quantum)
            .with_transaction_rows(displaced),
    )?;
    let baseline = CanonicalBaseline::new(&history)
        .through(BlockHeight::new(SETTLED + 1))
        .with_history_floor(BlockHeight::new(SETTLED - 1))
        .with_settled_tip(BlockHeight::new(SETTLED))
        .with_reorg_policy(CanonicalReorgPolicy::new(2)?)
        .with_every_block_tree_state_checkpoints()
        .with_subtree_root(CanonicalBuildSubtreeRoot {
            protocol: ShieldedProtocol::Sapling,
            subtree_index: SubtreeRootIndex::new(1),
            root_hash: SubtreeRootHash::from_bytes(nonuniform_id(0x18)),
            completing_block_height: BlockHeight::new(SETTLED),
        });
    let mut writer =
        CanonicalWriterFixture::publish(&baseline, &sample_regtest_upgrade_activations())?;
    writer.append_live_block(&history)?;
    writer.replace_live_blocks(&replacement, TIP)?;
    writer.canonical_primary()?.append_mempool_event(
        MempoolEvent::Invalidated {
            transaction_id: MEMPOOL_ID,
            reason: MempoolEvictionReason::Conflict,
        },
        UnixTimestampMillis::new(1_700_006_400_000),
    )?;
    Ok(writer)
}

fn spending_branch(
    chain: &ChainFixture,
    credit: &TransparentUnspentOutput,
) -> Result<ChainFixture> {
    let branch = chain.fork_at(TIP)?.extend_blocks(1);
    let hash = branch
        .block_at(TIP)
        .ok_or_else(|| eyre!("missing replacement"))?
        .hash;
    let mut payment =
        FixtureTransactionRows::from_raw_transaction(PAYMENT_ID, TIP, hash, 1, [3; 16]);
    // Version 7 numbers each input list independently from zero.
    payment
        .post_quantum_inputs
        .push(TransparentInputFact::new(0, POST_QUANTUM_CREDIT));
    let spend = TransparentSpendFact::new(
        credit.outpoint,
        0,
        PAYMENT_ID,
        1,
        TIP,
        hash,
        credit.value_zat,
        credit.lock_hash(),
        credit.block_height,
        credit.block_hash,
    );
    let change = TransparentUnspentOutput::with_lock(
        credit.lock.clone(),
        TransparentOutPoint::new(PAYMENT_ID, 0),
        30_000,
        TIP,
        hash,
    );
    let post_quantum_change = TransparentUnspentOutput::with_lock(
        POST_QUANTUM_LOCK,
        POST_QUANTUM_CHANGE,
        9_000,
        TIP,
        hash,
    );
    with_subtrees(
        branch
            .with_transaction_rows(FixtureTransactionRows::coinbase(
                REPLACEMENT_COINBASE_ID,
                TIP,
                hash,
                [5; 16],
            ))
            .with_transaction_rows(payment)
            .with_transparent_spend_fact(spend)
            .with_address_output_index(change)
            .with_address_output_index(post_quantum_change),
    )
}

/// Nonempty compact fields with distinct bytes for each pool and transaction.
#[must_use]
pub fn shielded_data(transaction_id: TransactionId) -> CompactTransactionData {
    let bytes = transaction_id.as_bytes();
    let field = |tag| crate::note_commitment_chain::note_commitment(tag, bytes, bytes[31]);
    let ciphertext = |tag| {
        let mut encrypted_note = [tag; 52];
        encrypted_note[..32].copy_from_slice(&bytes);
        encrypted_note
    };
    let action = |pool: u8| CompactShieldedAction {
        nullifier: field(pool + 0x10),
        commitment: field(pool),
        ephemeral_key: field(pool + 0x20),
        ciphertext: ciphertext(pool + 0x30),
    };
    CompactTransactionData {
        sapling_spends: vec![CompactSaplingSpend {
            nullifier: field(0x11),
        }],
        sapling_outputs: vec![CompactSaplingOutput {
            commitment: field(1),
            ephemeral_key: field(0x21),
            ciphertext: ciphertext(0x31),
        }],
        orchard_actions: vec![action(2)],
        ironwood_actions: vec![action(3)],
        ..CompactTransactionData::default()
    }
}

fn with_subtrees(mut chain: ChainFixture) -> Result<ChainFixture> {
    let settled = BlockHeight::new(SETTLED);
    let hash = chain
        .block_at(settled)
        .ok_or_else(|| eyre!("missing settled block"))?
        .hash;
    chain = chain.with_transaction_rows(FixtureTransactionRows::from_raw_transaction(
        SHIELDED_SETTLED_ID,
        settled,
        hash,
        0,
        [6; 16],
    ));
    // The first retained Sapling output completes subtree 1 without building 2^17 leaves.
    let floor = BlockHeight::new(SETTLED - 1);
    let size = 2 * SUBTREE_LEAF_COUNT - 1;
    let mut notes = 0;
    for block in chain
        .compact_block_artifacts()
        .into_iter()
        .filter(|block| block.height() >= floor)
    {
        let mut parts = block.into_parts();
        if parts.block_id.height == settled {
            parts.transactions.push(CompactTransaction {
                index: 0,
                transaction_id: SHIELDED_SETTLED_ID,
                data: shielded_data(SHIELDED_SETTLED_ID),
            });
            notes += 1;
        } else if parts.block_id.height == TIP
            && let Some(spend) = parts.transactions.first_mut()
        {
            spend.data = CompactTransactionData {
                transparent_inputs: std::mem::take(&mut spend.data.transparent_inputs),
                transparent_outputs: std::mem::take(&mut spend.data.transparent_outputs),
                ..shielded_data(spend.transaction_id)
            };
            notes += 1;
        }
        parts.chain_metadata.sapling_commitment_tree_size = size + notes;
        parts.chain_metadata.orchard_commitment_tree_size = notes;
        parts.chain_metadata.ironwood_commitment_tree_size = notes;
        chain = chain.with_compact_block_artifact(CompactBlock::new(
            parts.block_id,
            parts.previous_block_hash,
            parts.time,
            parts.transactions,
            parts.chain_metadata,
        )?);
    }
    Ok(chain.with_commitment_tree_frontiers_at(
        floor,
        CommitmentTreeFrontiers::from_validated_parts(
            Some(frontier_of_size(ShieldedProtocol::Sapling, size)?),
            Some(CommitmentTreeFrontier::empty(ShieldedProtocol::Orchard)),
            Some(CommitmentTreeFrontier::empty(ShieldedProtocol::Ironwood)),
        )?,
    ))
}

fn fixtures(version: u16) -> PathBuf {
    // Nextest runs each binary in its crate, including after archive remapping.
    Path::new("../../crates/zinder-testkit/tests/fixtures").join(format!("v{version}"))
}

fn writing() -> bool {
    std::env::var("ZINDER_TEST_WRITE_FORMATS").as_deref() == Ok("1")
}

/// Returns the SHA-256 hex digest of a fixture file under `v{version}/`.
///
/// # Errors
///
/// Returns an error if the fixture cannot be read.
pub fn fixture_sha256(version: u16, file: &str) -> Result<String> {
    let bytes = read_fixture(version, file)?;
    Ok(hex::encode(Sha256::digest(bytes)))
}

/// Verifies that a fixture file matches the SHA-256 recorded in `formats.lock`.
///
/// # Errors
///
/// Returns an error if `formats.lock` cannot be read, omits the file, or disagrees.
pub fn verify_fixture_sha256(store: &str, version: u16, file: &str) -> Result<()> {
    let lock: serde_json::Value = serde_json::from_slice(&fs::read("../../formats.lock")?)?;
    let key = format!("crates/zinder-testkit/tests/fixtures/v{version}/{file}");
    let expected = lock[store]["files"][&key]
        .as_str()
        .ok_or_else(|| eyre!("{store}: missing SHA-256 pin for {key} in formats.lock"))?;
    let actual = fixture_sha256(version, file)?;
    ensure!(
        actual == expected,
        "{store}: SHA-256 mismatch for {key}: expected {expected}, got {actual}"
    );
    Ok(())
}

/// Validates and normalizes `construction_id` in `canonical-construction-manifest.v1.json`
/// so golden vectors are reproducible across runs with fresh entropy.
///
/// # Errors
///
/// Returns an error if the manifest JSON is malformed or `construction_id` is not 32 lowercase hex characters.
pub fn normalize_construction_manifest(raw: &[u8]) -> Result<Vec<u8>> {
    let mut parsed: serde_json::Value = serde_json::from_slice(raw)?;
    let field = parsed
        .get_mut("construction_id")
        .ok_or_else(|| eyre!("canonical construction manifest missing construction_id"))?;
    let observed = field
        .as_str()
        .ok_or_else(|| eyre!("canonical construction manifest construction_id must be a string"))?;
    ensure!(
        observed.len() == 32
            && observed
                .bytes()
                .all(|byte| byte.is_ascii_digit() || (b'a'..=b'f').contains(&byte)),
        "construction_id must be 32 lowercase hex characters, got {observed:?}"
    );
    *field = serde_json::Value::String(NORMALIZED_CONSTRUCTION_ID.to_owned());
    // RocksDB SST properties embed host-dependent metadata (such as db.host_id), so physical
    // file_bytes can vary across machines while family, ordinal, entry_count, key bounds, and
    // ordered_key_value_digest remain deterministic.
    let staged_ssts = parsed
        .get_mut("staged_ssts")
        .and_then(serde_json::Value::as_array_mut)
        .ok_or_else(|| eyre!("canonical construction manifest staged_ssts must be an array"))?;
    for entry in staged_ssts {
        let file_bytes = entry
            .get_mut("file_bytes")
            .ok_or_else(|| eyre!("staged_ssts entry missing file_bytes"))?;
        let observed_bytes = file_bytes
            .as_u64()
            .ok_or_else(|| eyre!("staged_ssts entry file_bytes must be a positive integer"))?;
        ensure!(
            observed_bytes > 0,
            "staged_ssts entry file_bytes must be > 0"
        );
        *file_bytes = serde_json::Value::from(1_u64);
    }
    Ok(serde_json::to_vec_pretty(&parsed)?)
}

/// Reads a checkpoint file at its original version without consulting the current writer.
///
/// # Errors
///
/// Returns an error if reading the fixture fails.
pub fn read_fixture(version: u16, file: &str) -> Result<Vec<u8>> {
    fs::read(fixtures(version).join(file)).wrap_err_with(|| format!("reading v{version}/{file}"))
}

/// Checks the compiled version and exact writer output against the locked vector.
/// Returns the fixture bytes so the reader exercises the checked-in representation.
///
/// # Errors
///
/// Returns an error if the version or bytes disagree with `formats.lock`.
pub fn vector(store: &str, version: u16, file: &str, encoded: &[u8]) -> Result<Vec<u8>> {
    let lock: serde_json::Value = serde_json::from_slice(&fs::read("../../formats.lock")?)?;
    if !writing() {
        ensure!(
            lock[store]["version"] == version,
            "{store}: version differs from formats.lock, register a migration or declare a rebuild"
        );
    }
    let path = fixtures(version).join(file);
    // PostgreSQL dumps and blobs are the migration source, like the RocksDB checkpoints.
    if writing() && (!matches!(store, "postgres" | "postgres-wallet") || !path.try_exists()?) {
        fs::create_dir_all(fixtures(version))?;
        fs::write(&path, encoded)?;
    }
    let golden = read_fixture(version, file)?;
    ensure!(
        encoded == golden,
        "{store}: {file} changed, bump the format version and add a migration or declare a rebuild"
    );
    Ok(golden)
}

/// Restores the v1 source used by migration and recovery tests.
///
/// # Errors
///
/// Returns an error if capturing or restoring the checkpoint fails.
pub fn v1_checkpoint(name: &str, fresh: &Path, destination: &Path) -> Result<()> {
    checkpoint(name, 1, fresh, destination)
}

/// Unpacks an immutable physical checkpoint into a new directory. During initial
/// capture only, a missing seed is taken from the supplied production checkpoint.
///
/// # Errors
///
/// Returns an error if capturing or restoring the archive fails.
pub fn checkpoint(name: &str, version: u16, fresh: &Path, destination: &Path) -> Result<()> {
    let path = fixtures(version).join(format!("{name}.zst"));
    if writing() && !path.try_exists()? {
        fs::create_dir_all(fixtures(version))?;
        let mut files = BTreeMap::new();
        capture_files(fresh, fresh, &mut files)?;
        if name == "canonical" {
            // The offline migration runner locks this existing file before opening the source.
            files.entry("LOCK".to_owned()).or_default();
        }
        let bytes = serde_json::to_vec(&files)?;
        #[allow(
            clippy::disallowed_methods,
            reason = "Test fixture generator compresses checked-in checkpoint archives once."
        )]
        fs::write(&path, zstd::encode_all(bytes.as_slice(), 12)?)?;
    }
    restore_checkpoint(&path, destination)
}

/// Restores a frozen v1 checkpoint without consulting the current writer.
///
/// # Errors
///
/// Returns an error if reading or extracting the archive fails.
pub fn restore_v1_checkpoint(name: &str, destination: &Path) -> Result<()> {
    restore_checkpoint(&fixtures(1).join(format!("{name}.zst")), destination)
}

fn restore_checkpoint(path: &Path, destination: &Path) -> Result<()> {
    #[allow(
        clippy::disallowed_methods,
        reason = "Test fixture loader decompresses checked-in checkpoint archives."
    )]
    let files: BTreeMap<String, String> =
        serde_json::from_reader(zstd::Decoder::new(fs::File::open(path)?)?)?;
    fs::create_dir(destination)?;
    for (file, bytes) in files {
        let relative = Path::new(&file);
        ensure!(
            !file.is_empty()
                && relative
                    .components()
                    .all(|part| matches!(part, Component::Normal(_))),
            "invalid fixture file name"
        );
        let target = destination.join(relative);
        if let Some(parent) = target.parent() {
            fs::create_dir_all(parent)?;
        }
        fs::write(target, hex::decode(bytes)?)?;
    }
    Ok(())
}

fn capture_files(
    root: &Path,
    directory: &Path,
    files: &mut BTreeMap<String, String>,
) -> Result<()> {
    for entry in fs::read_dir(directory)? {
        let entry = entry?;
        let path = entry.path();
        if entry.file_type()?.is_dir() {
            capture_files(root, &path, files)?;
        } else if entry.file_name() != "LOG" {
            ensure!(entry.file_type()?.is_file(), "expected a checkpoint file");
            let name = path
                .strip_prefix(root)?
                .to_str()
                .ok_or_else(|| eyre!("non-UTF8 file"))?;
            files.insert(name.to_owned(), hex::encode(fs::read(&path)?));
        }
    }
    Ok(())
}

/// Counts and hashes every family in bytewise key order, requiring at least one encoded row.
///
/// # Errors
///
/// Returns an error if opening the store fails or any column family is empty.
pub fn family_digests(path: &Path) -> Result<BTreeMap<String, (u64, String)>> {
    partitioned_family_digests(path, |_, _| None)
}

/// Separates independently versioned rows in shared families while checking
/// that every physical family has at least one row.
///
/// # Errors
///
/// Returns an error if opening the store fails or any column family is empty.
pub fn partitioned_family_digests(
    path: &Path,
    partition: impl Fn(&str, &[u8]) -> Option<String>,
) -> Result<BTreeMap<String, (u64, String)>> {
    partitioned_family_digests_with_optional(path, &[], partition)
}

/// Like [`partitioned_family_digests`], permitting named families (such as an unused `default`
/// column family) to be present with zero rows while still pinning them in the inventory.
///
/// # Errors
///
/// Returns an error if opening the store fails or any required column family is empty.
pub fn partitioned_family_digests_with_optional(
    path: &Path,
    optional_empty: &[&str],
    partition: impl Fn(&str, &[u8]) -> Option<String>,
) -> Result<BTreeMap<String, (u64, String)>> {
    let names = DB::list_cf(&Options::default(), path)?;
    let opened = open_bounded_rocksdb_read_only_probe(
        path,
        &names,
        RocksDbResourceBudget::for_local_tests(),
    )?;
    let mut families = BTreeMap::<String, (u64, Sha256)>::new();
    for name in names {
        let family = opened
            .db
            .cf_handle(&name)
            .ok_or_else(|| eyre!("missing family {name}"))?;
        let mut populated = false;
        for row in opened.db.iterator_cf(&family, IteratorMode::Start) {
            let (key, stored) = row?;
            populated = true;
            let group = partition(&name, &key).unwrap_or_else(|| name.clone());
            let (count, hash) = families.entry(group).or_default();
            for part in [key.as_ref(), stored.as_ref()] {
                hash.update(u64::try_from(part.len())?.to_be_bytes());
                hash.update(part);
            }
            *count += 1;
        }
        if !populated {
            ensure!(
                optional_empty.contains(&name.as_str()),
                "{}: empty column family {name}, add a fixture row through its writer",
                path.display()
            );
            families.entry(name).or_default();
        }
    }
    Ok(families
        .into_iter()
        .map(|(name, (count, hash))| (name, (count, hex::encode(hash.finalize()))))
        .collect())
}

#[test]
fn formats_lock_covers_all_fixtures_and_store_headers() -> Result<()> {
    use std::collections::BTreeSet;
    use zinder_explorer_views::MaterializedViewStore;

    let lock: BTreeMap<String, serde_json::Value> =
        serde_json::from_slice(&fs::read("../../formats.lock")?)?;
    let locked: BTreeSet<_> = lock
        .keys()
        .filter_map(|key| key.strip_prefix("view:"))
        .collect();
    let bundled: BTreeSet<_> = MaterializedViewStore::bundled_consumers()
        .iter()
        .map(|schema| schema.name.as_str())
        .collect();
    assert_eq!(
        locked, bundled,
        "formats.lock must match the bundled view schemas"
    );

    let checked = std::process::Command::new("python3")
        .arg("../../scripts/check-formats.py")
        .status()?;
    ensure!(checked.success(), "formats.lock verification failed");
    Ok(())
}
