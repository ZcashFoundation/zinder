//! The confined `RocksDB` inspection worker.
//!
//! A store that makes `RocksDB` allocate more than the worker's address-space
//! ceiling must end the worker, not the parent, which exits 1 with nothing on
//! stdout. The fixed headroom is far larger than a test should write, so
//! these tests emulate a tight container instead: `prlimit` gives the parent
//! the smallest address-space limit under which it still inspects a valid
//! store, and the worker inherits that limit, because it never raises one.
//! A record or log as large as the whole limit then cannot fit in the
//! worker. The oversized record is written past the log and flushed as
//! compressed zeros, so it stays small on disk, and every log is
//! uncompressed, as Zinder writers leave it, so the compressed-log refusal
//! never answers first. Each test requires the worker to end by the abort an
//! allocation failure raises, and shows with a control that the same store
//! reads past that point under the fixed headroom. The parent runs one Tokio
//! worker thread to keep its own limit low.
//!
//! A compressed log is refused before it is replayed, because the pinned
//! `RocksDB` drops a compressed record it cannot decompress without an error.
//! Its test walks a ladder of inherited limits around the one where the
//! journal once vanished and the store read as open.

use std::{
    fs,
    os::unix::fs::symlink,
    path::Path,
    process::{Command, Output},
    time::{Duration, Instant},
};

use eyre::{Result, ensure, eyre};
use rust_rocksdb::{DB, DBCompressionType, Options, WriteOptions};
use zinder_core::Network;

use super::{REGTEST, field, fingerprint, header_bytes, journal_bytes, migrate, rocksdb_store};

mod worker_process;

const MIB: u64 = 1 << 20;
/// Step of the limit search.
const LIMIT_STEP: u64 = 32 * MIB;
/// Largest limit the search tries before it fails the test.
const LIMIT_SEARCH_END: u64 = 1024 * MIB;
/// Size of each logged write in the recovery fixture.
const LOGGED_WRITE_BYTES: usize = 4 * 1024 * 1024;

const RENDERINGS: [&[&str]; 3] = [&["status", "--json"], &["status"], &["plan"]];

/// How the parent reports a worker that an allocation failure aborted.
const WORKER_ABORTED: &str = concat!(
    "cannot read the canonical RocksDB store: ",
    "the inspection worker ended by signal 6 before reporting."
);
/// Fragments of the worker's refusals, which must never stand in for its
/// confinement.
const REFUSALS: [&str; 3] = [
    " is compressed; ",
    " has no data record in its first block",
    " is not a regular file",
];

/// Runs `zinder migrate` under an inherited address-space limit, with core
/// dumps off for any process that exceeds it.
fn confined(store: &Path, limit: u64, rendering: &[&str]) -> Result<Output> {
    Ok(Command::new("prlimit")
        .arg(format!("--as={limit}"))
        .arg("--core=0")
        .arg("--")
        .arg(zinder_testkit::bin_exe!("zinder"))
        .env_clear()
        .env("TOKIO_WORKER_THREADS", "1")
        .env("ZINDER_STORAGE__PATH", store)
        .env("ZINDER_NETWORK__NAME", REGTEST)
        .arg("migrate")
        .args(rendering)
        .output()?)
}

/// A tight container's address-space limit for `zinder migrate`.
///
/// It is one step above the smallest limit, in steps, under which the
/// command inspects the valid store at `store` in every rendering. The extra
/// step keeps the parent clear of the edge, where address-space layout
/// varies from run to run.
fn container_limit(store: &Path) -> Result<u64> {
    let mut limit = 4 * LIMIT_STEP;
    while limit <= LIMIT_SEARCH_END {
        let mut passed = true;
        for rendering in RENDERINGS {
            passed &= confined(store, limit, rendering)?.status.success();
        }
        if passed {
            return Ok(limit + LIMIT_STEP);
        }
        limit += LIMIT_STEP;
    }
    Err(eyre!(
        "zinder migrate cannot inspect a valid store under {LIMIT_SEARCH_END} bytes"
    ))
}

fn baseline_header() -> Vec<u8> {
    header_bytes(Network::ZcashRegtest, 1, 1)
}

/// Compressed tables and, when `compressed_log` is set, a compressed log.
/// Zinder writers compress tables but never the log.
fn writer_options(compressed_log: bool) -> Options {
    let mut options = Options::default();
    options.create_if_missing(true);
    options.set_compression_type(DBCompressionType::Zstd);
    if compressed_log {
        options.set_wal_compression_type(DBCompressionType::Zstd);
    }
    options
}

/// A store whose header, `bytes` long, exists only in a compressed table.
///
/// The write skips the log, which stays empty and uncompressed, and the
/// flush moves the record into a table, so the worker can reach the record
/// only by reading it.
fn store_with_oversized_header(bytes: u64) -> Result<tempfile::TempDir> {
    let data_dir = tempfile::tempdir()?;
    let store = data_dir.path().join("canonical");
    let db = DB::open(&writer_options(false), &store)?;
    let mut unlogged = WriteOptions::default();
    unlogged.disable_wal(true);
    db.put_opt(b"store_header", vec![0; usize::try_from(bytes)?], &unlogged)?;
    db.flush()?;
    drop(db);
    for log in logs(&store)? {
        ensure!(
            fs::metadata(&log)?.len() == 0,
            "{} is not empty",
            log.display()
        );
    }
    Ok(data_dir)
}

/// The store's write-ahead logs.
fn logs(store: &Path) -> Result<Vec<std::path::PathBuf>> {
    let mut logs = Vec::new();
    for entry in fs::read_dir(store)? {
        let path = entry?.path();
        if path.extension().is_some_and(|extension| extension == "log") {
            logs.push(path);
        }
    }
    Ok(logs)
}

/// Requires every log to be empty or to start with a data record, so no log
/// carries a compression marker.
fn logs_start_plain(store: &Path) -> Result<()> {
    let logs = logs(store)?;
    ensure!(!logs.is_empty(), "the store has no write-ahead log");
    for log in logs {
        let contents = fs::read(&log)?;
        // Byte 6 is the type of the first record: full, first, or the
        // recyclable forms.
        ensure!(
            contents.is_empty() || matches!(contents.get(6), Some(1 | 2 | 5 | 6)),
            "{} does not start with a data record",
            log.display()
        );
    }
    Ok(())
}

/// A store with a flushed header and at least `bytes` of `default`-family
/// writes left in the write-ahead log.
///
/// The log is uncompressed, as the canonical writer leaves it, so the
/// fixture takes `bytes` of disk.
fn store_with_logged_writes(bytes: u64) -> Result<tempfile::TempDir> {
    let data_dir = rocksdb_store(&[(b"store_header", baseline_header())])?;
    let mut options = Options::default();
    // No memtable fills, so closing leaves every write only in the log.
    options.set_write_buffer_size(usize::try_from(bytes)? * 2);
    let db = DB::open(&options, data_dir.path().join("canonical"))?;
    let write = vec![0; LOGGED_WRITE_BYTES];
    let writes = bytes.div_ceil(u64::try_from(LOGGED_WRITE_BYTES)?);
    for index in 0..writes {
        db.put(format!("logged-{index:08}"), &write)?;
    }
    drop(db);
    logs_start_plain(&data_dir.path().join("canonical"))?;
    Ok(data_dir)
}

/// A store with a flushed header whose zstd-compressed log holds 192 MiB of
/// zeros and then an unfinished migration journal.
///
/// The zeros compress to a few kilobytes, but replaying them makes zstd
/// allocate. Under some inherited limits that allocation failed, and the
/// engine dropped the journal record without an error.
fn store_with_compressed_journal() -> Result<tempfile::TempDir> {
    let data_dir = rocksdb_store(&[(b"store_header", baseline_header())])?;
    let mut options = writer_options(true);
    options.set_write_buffer_size(512 * 1024 * 1024);
    let db = DB::open(&options, data_dir.path().join("canonical"))?;
    let write = vec![0; LOGGED_WRITE_BYTES];
    for index in 0..48 {
        db.put(format!("logged-{index:08}"), &write)?;
    }
    db.put(b"migration_journal", journal_bytes(1, 2, 1, Some((3, 8))))?;
    drop(db);
    Ok(data_dir)
}

/// Requires every rendering under `limit` to end the worker by an abort,
/// not by a refusal or another error, while the parent exits 1 with an
/// empty stdout and leaves the store unchanged.
fn worker_aborted_unchanged(store: &Path, limit: u64) -> Result<()> {
    let before = fingerprint(store)?;
    for rendering in RENDERINGS {
        let output = confined(store, limit, rendering)?;
        let stderr = String::from_utf8(output.stderr)?;
        ensure!(
            output.status.code() == Some(1),
            "{rendering:?} under {limit} bytes: {:?} {stderr}",
            output.status
        );
        ensure!(output.stdout.is_empty(), "{rendering:?} printed a report");
        ensure!(
            stderr.contains(WORKER_ABORTED),
            "{rendering:?} under {limit} bytes did not end the worker by an abort: {stderr}"
        );
        ensure!(
            !REFUSALS.iter().any(|refusal| stderr.contains(refusal)),
            "{rendering:?} under {limit} bytes was refused: {stderr}"
        );
    }
    ensure!(
        fingerprint(store)? == before,
        "inspection changed the store"
    );
    Ok(())
}

/// Requires `zinder migrate status --json` under the fixed headroom alone to
/// read `store` without the worker ending by a signal, and returns its
/// output.
fn read_under_fixed_headroom(store: &Path) -> Result<Output> {
    let before = fingerprint(store)?;
    let output = migrate(&["status", "--json"], Some(REGTEST), store)?;
    let stderr = String::from_utf8_lossy(&output.stderr);
    ensure!(
        output.status.code().is_some() && !stderr.contains("ended by signal"),
        "the fixed headroom alone did not read the store: {:?} {stderr}",
        output.status
    );
    ensure!(
        !REFUSALS.iter().any(|refusal| stderr.contains(refusal)),
        "the store was refused: {stderr}"
    );
    ensure!(
        fingerprint(store)? == before,
        "inspection changed the store"
    );
    Ok(output)
}

#[test]
fn oversized_flushed_record_ends_only_the_worker() -> Result<()> {
    let valid = rocksdb_store(&[(b"store_header", baseline_header())])?;
    let limit = container_limit(&valid.path().join("canonical"))?;
    let oversized = store_with_oversized_header(limit)?;
    let store = oversized.path().join("canonical");
    worker_aborted_unchanged(&store, limit)?;
    // Under the fixed headroom the worker loads the record and assesses it
    // as a damaged header, so only the limit ended it above.
    let output = read_under_fixed_headroom(&store)?;
    ensure!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    let status: serde_json::Value = serde_json::from_slice(&output.stdout)?;
    // An all-zero header lacks the magic, which only a loaded record shows.
    assert_eq!(field(&status, "/store/defect/kind")?, "missing_magic");
    Ok(())
}

#[test]
fn excessive_log_recovery_ends_only_the_worker() -> Result<()> {
    let valid = rocksdb_store(&[(b"store_header", baseline_header())])?;
    let limit = container_limit(&valid.path().join("canonical"))?;
    let logged = store_with_logged_writes(limit)?;
    let store = logged.path().join("canonical");
    worker_aborted_unchanged(&store, limit)?;
    // The fixed headroom replays the same log and reports the store.
    let output = read_under_fixed_headroom(&store)?;
    ensure!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    let status: serde_json::Value = serde_json::from_slice(&output.stdout)?;
    assert_eq!(field(&status, "/engine")?, "rocksdb");
    Ok(())
}

/// No inherited limit, and not the fixed headroom alone, lets a compressed
/// log read as a store without a journal.
#[test]
fn compressed_log_is_refused_under_every_limit() -> Result<()> {
    let valid = rocksdb_store(&[(b"store_header", baseline_header())])?;
    let container = container_limit(&valid.path().join("canonical"))?;
    let data_dir = store_with_compressed_journal()?;
    let store = data_dir.path().join("canonical");
    let before = fingerprint(&store)?;
    // 168 to 320 MiB brackets the 192 MiB limit at which the journal once
    // vanished; the container limit and its neighbours follow.
    let mut limits: Vec<Option<u64>> = (21..=40).map(|step| Some(step * 8 * MIB)).collect();
    limits.extend([container - LIMIT_STEP, container, container + LIMIT_STEP].map(Some));
    limits.push(None);
    for limit in limits {
        for rendering in RENDERINGS {
            let output = match limit {
                Some(limit) => confined(&store, limit, rendering)?,
                None => migrate(rendering, Some(REGTEST), &store)?,
            };
            let stderr = String::from_utf8(output.stderr)?;
            ensure!(
                !output.status.success() && output.stdout.is_empty(),
                "{rendering:?} under {limit:?} reported a compressed store: {stderr}"
            );
            // Where the parent itself fits, the refusal is the reason.
            if limit.is_none_or(|limit| limit >= container) {
                ensure!(
                    output.status.code() == Some(1) && stderr.contains(" is compressed; "),
                    "{rendering:?} under {limit:?}: {:?} {stderr}",
                    output.status
                );
            }
        }
    }
    ensure!(
        fingerprint(&store)? == before,
        "inspection changed the store"
    );
    Ok(())
}

#[test]
fn ordinary_logged_writes_are_read_beside_a_live_writer() -> Result<()> {
    let data_dir = rocksdb_store(&[(b"store_header", baseline_header())])?;
    let store = data_dir.path().join("canonical");
    let writer = DB::open(&writer_options(false), &store)?;
    writer.put(b"migration_journal", journal_bytes(1, 2, 1, Some((3, 8))))?;
    writer.put(b"unrelated", vec![0; LOGGED_WRITE_BYTES])?;
    let before = fingerprint(&store)?;
    let output = migrate(&["status", "--json"], Some(REGTEST), &store)?;
    ensure!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    let status: serde_json::Value = serde_json::from_slice(&output.stdout)?;
    assert_eq!(field(&status, "/code")?, "MIGRATION_IN_PROGRESS");
    assert_eq!(field(&status, "/journal/progress/completed_units")?, 3);
    // Every rendering reads the live store under a tight container's limit.
    container_limit(&store)?;
    ensure!(
        fingerprint(&store)? == before,
        "inspection changed the store"
    );
    drop(writer);
    Ok(())
}

#[test]
fn transient_read_failures_are_retried_in_fresh_workers_then_reported() -> Result<()> {
    let root = tempfile::tempdir()?;
    let unmounted = root.path().join("unmounted");
    let volume = root.path().join("volume");
    symlink(&unmounted, &volume)?;
    let started = Instant::now();
    let output = migrate(
        &["status", "--json"],
        Some(REGTEST),
        &volume.join("canonical"),
    )?;
    let elapsed = started.elapsed();
    let stderr = String::from_utf8(output.stderr)?;
    ensure!(output.status.code() == Some(1), "{stderr}");
    ensure!(output.stdout.is_empty(), "printed a report");
    ensure!(
        stderr.contains("cannot read the canonical RocksDB store: "),
        "{stderr}"
    );
    ensure!(
        !stderr.contains("inspection worker"),
        "a transient read failure is the store's error: {stderr}"
    );
    // Three attempts sleep twice between them.
    ensure!(elapsed >= Duration::from_millis(500), "{elapsed:?}");
    ensure!(!unmounted.exists(), "the probe created the link target");
    Ok(())
}
