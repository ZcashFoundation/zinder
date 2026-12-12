//! Regtest fixtures for the persisted format gates.

use std::{
    collections::BTreeMap,
    fs,
    path::{Component, Path, PathBuf},
};

use eyre::{Result, WrapErr as _, ensure, eyre};
use rust_rocksdb::{DB, IteratorMode, Options};
use sha2::{Digest, Sha256};
use zinder_core::{
    BlockHeight, CommitmentTreeFrontier, CommitmentTreeFrontiers, CompactBlockArtifact,
    CompactSaplingOutput, CompactSaplingSpend, CompactShieldedAction, CompactTransaction,
    CompactTransactionData, MempoolEvictionReason, Network, SUBTREE_LEAF_COUNT, ShieldedProtocol,
    SubtreeRootHash, SubtreeRootIndex, TransactionId, TransparentInputFact, TransparentLock,
    TransparentOutPoint, TransparentSpendFact, TransparentUnspentOutput, UnixTimestampMillis,
};
use zinder_store::{
    CanonicalBuildSubtreeRoot, CanonicalReorgPolicy, DEFAULT_SETTLED_SEGMENT_BLOCKS, MempoolEvent,
    RawBlobRetention, RocksDbResourceBudget, open_bounded_rocksdb_read_only_probe,
};

use crate::{
    CanonicalBaseline, CanonicalWriterFixture, ChainFixture, FixtureTransactionRows,
    TransparentTestKey, frontier_of_size, sample_regtest_upgrade_activations,
};

const SETTLED: u32 = DEFAULT_SETTLED_SEGMENT_BLOCKS;
const TIP: BlockHeight = BlockHeight::new(SETTLED + 2);
const FUNDING_ID: TransactionId = TransactionId::from_bytes([1; 32]);
const PAYMENT_ID: TransactionId = TransactionId::from_bytes([3; 32]);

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

/// Seals one segment, replaces the live tip with a transparent spend, and records a mempool event.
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
    let displaced = FixtureTransactionRows::coinbase(
        TransactionId::from_bytes([2; 32]),
        TIP,
        tip.hash,
        [2; 16],
    );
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
            root_hash: SubtreeRootHash::from_bytes([0x18; 32]),
            completing_block_height: BlockHeight::new(SETTLED),
        });
    let mut writer =
        CanonicalWriterFixture::publish(&baseline, &sample_regtest_upgrade_activations())?;
    writer.append_live_block(&history)?;
    writer.replace_live_blocks(&replacement, TIP)?;
    writer.canonical_primary()?.append_mempool_event(
        MempoolEvent::Invalidated {
            transaction_id: TransactionId::from_bytes([4; 32]),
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
                TransactionId::from_bytes([5; 32]),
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
pub fn shielded_data(id: TransactionId) -> CompactTransactionData {
    let bytes = id.as_bytes();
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
    let id = TransactionId::from_bytes([6; 32]);
    chain = chain.with_transaction_rows(FixtureTransactionRows::from_raw_transaction(
        id, settled, hash, 0, [6; 16],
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
                transaction_id: id,
                data: shielded_data(id),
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
        chain = chain.with_compact_block_artifact(CompactBlockArtifact::new(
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

/// Reads a checkpoint file at its original version without consulting the current writer.
pub fn read_fixture(version: u16, file: &str) -> Result<Vec<u8>> {
    fs::read(fixtures(version).join(file)).wrap_err_with(|| format!("reading v{version}/{file}"))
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
    // PostgreSQL dumps and blobs are the migration source, like the RocksDB checkpoints.
    if writing() && (store != "postgres" || !path.try_exists()?) {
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
pub fn v1_checkpoint(name: &str, fresh: &Path, destination: &Path) -> Result<()> {
    checkpoint(name, 1, fresh, destination)
}

/// Unpacks an immutable physical checkpoint into a new directory. During initial
/// capture only, a missing seed is taken from the supplied production checkpoint.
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
        fs::write(&path, zstd::encode_all(bytes.as_slice(), 12)?)?;
    }
    restore_checkpoint(&path, destination)
}

/// Restores a frozen v1 checkpoint without consulting the current writer.
pub fn restore_v1_checkpoint(name: &str, destination: &Path) -> Result<()> {
    restore_checkpoint(&fixtures(1).join(format!("{name}.zst")), destination)
}

fn restore_checkpoint(path: &Path, destination: &Path) -> Result<()> {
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
pub fn family_digests(path: &Path) -> Result<BTreeMap<String, (u64, String)>> {
    partitioned_family_digests(path, |_, _| None)
}

/// Separates independently versioned rows in shared families while checking
/// that every physical family has at least one row.
pub fn partitioned_family_digests(
    path: &Path,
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
        ensure!(
            populated,
            "{}: empty column family {name}, add a fixture row through its writer",
            path.display()
        );
    }
    Ok(families
        .into_iter()
        .map(|(name, (count, hash))| (name, (count, hex::encode(hash.finalize()))))
        .collect())
}

#[test]
fn formats_lock_covers_all_fixtures_and_migrations() -> Result<()> {
    use std::collections::BTreeSet;
    use zinder_materialized_views::MaterializedViewStore;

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
