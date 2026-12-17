//! Manifest consistency and engine-read file guards of the shared probe, on
//! a layout whose 0.x recognition lists the store and opens it a second
//! time, as the wallet and view-container layouts do.
//!
//! A real read-only open is held at the engine's `IDENTITY` read, between
//! its manifest read and its log listing, by serving `IDENTITY` from a FIFO.
//! A live writer then changes the store before the open resumes. Every held
//! call runs on its own thread with a ten-second bound.
//!
//! The pinned engine, `RocksDB` 11.12 from `rust-librocksdb-sys`
//! 0.49.1+11.12.0, reads `IDENTITY` buffered, even in a direct-I/O attempt,
//! in `SetupDBId`, after `versions_->Recover` has read the manifest and
//! loaded the table files it names. A direct attempt the filesystem refuses
//! can fail in that recovery or table load, before `IDENTITY`, and then only
//! its buffered retry reads `IDENTITY`. Only a direct attempt that fails
//! after its `IDENTITY` read makes the buffered retry read it a second time.
//! The holder tells the opens apart by the held thread's column-family
//! listings: the change meant for the open after the `n`th listing is
//! applied only at a read held after exactly `n` listings. One read held
//! before that listing, such a repeated read by the previous open, is
//! released unchanged. These tests tolerate that repeated read but never
//! require it: none forces a direct attempt to fail, and a forced failure
//! would be synthetic, not the engine's own path. Once the last change is
//! applied, `IDENTITY` is a regular file again, so a buffered retry of the
//! last open reads it at once.
//!
//! Every exit of a held call, its failures included, restores the regular
//! `IDENTITY`, then releases every `IDENTITY` server, and removes the FIFOs
//! beside the store before the held thread is joined, each wait bounded, and
//! a cleanup failure never hides the failure that came first, nor another
//! cleanup failure.

use std::{
    io::ErrorKind,
    os::unix::fs::FileTypeExt,
    path::{Path, PathBuf},
    sync::{
        Arc,
        atomic::{AtomicU64, Ordering},
        mpsc::{Receiver, RecvTimeoutError, Sender, TryRecvError, channel},
    },
    thread::JoinHandle,
    time::{Duration, Instant},
};

use rust_rocksdb::{DB, Options};
use tempfile::TempDir;
use zinder_core::Network;

use super::{
    DerivedStoreReadiness, MIGRATION_JOURNAL_KEY, ManifestIdentity, PinnedManifest, ProbeRecord,
    RocksDbSchemaLayout, RocksDbSchemaProbe, RocksDbSchemaProbeError, STORE_HEADER_KEY,
    STORE_READINESS_KEY, encode_journal, observe_rocksdb_schema, observe_rocksdb_store,
};
use crate::{
    kv::{column_family_listing_counter, column_family_listings},
    schema_admission::{
        HeaderDefect, JournalState, MigrationJournal, RebuildState, SchemaVersion, StoreContents,
        StoreHeader, StoreIdentity, StoreObservation,
    },
};

type TestResult<T = ()> = Result<T, Box<dyn std::error::Error>>;

const ROWS: &str = "rows";
const ROW_KEY: &[u8] = b"row";
const BOUND: Duration = Duration::from_secs(10);

/// Recognizes a store whose opened `rows` family holds its row.
fn reads_rows(probe: &RocksDbSchemaProbe) -> Result<bool, RocksDbSchemaProbeError> {
    let row = probe.read(ROWS, ROW_KEY, 8, |_| ())?;
    Ok(probe.has_family(ROWS) == Some(true) && row == ProbeRecord::Inspected(()))
}

/// A derived layout that lists the store and opens `rows` a second time to
/// recognize a 0.x store.
const LISTING_LAYOUT: RocksDbSchemaLayout = RocksDbSchemaLayout {
    identity: StoreIdentity::Wallet,
    pre_baseline_families: &[ROWS],
    pre_baseline_reads: &[ROWS],
    recognize_pre_baseline: reads_rows,
};

/// Makes a FIFO at `path`, failing the test when `mkfifo` cannot, so no FIFO
/// case is skipped.
fn make_fifo(path: &Path) -> TestResult {
    let status = std::process::Command::new("mkfifo").arg(path).status()?;
    if !status.success() {
        return Err(format!("mkfifo {} failed: {status}", path.display()).into());
    }
    if !std::fs::symlink_metadata(path)?.file_type().is_fifo() {
        return Err(format!("mkfifo made no FIFO at {}", path.display()).into());
    }
    Ok(())
}

/// Opens a live writer on a 0.x-shaped store at `path`: `default` and
/// `rows`, with the row flushed, so only later writes are in its log.
fn live_writer(path: &Path) -> TestResult<DB> {
    let mut options = Options::default();
    options.create_if_missing(true);
    options.create_missing_column_families(true);
    let db = DB::open_cf(&options, path, [ROWS])?;
    {
        let rows = db.cf_handle(ROWS).ok_or("rows family missing")?;
        db.put_cf(&rows, ROW_KEY, b"1")?;
    }
    db.flush_cf(&db.cf_handle(ROWS).ok_or("rows family missing")?)?;
    Ok(db)
}

fn wallet_header() -> TestResult<StoreHeader> {
    StoreHeader::new(
        StoreIdentity::Wallet,
        Network::ZcashRegtest,
        SchemaVersion::BASELINE,
        SchemaVersion::BASELINE,
    )
    .ok_or_else(|| "invalid header".into())
}

fn blocking_journal() -> TestResult<MigrationJournal> {
    let next = SchemaVersion::new(2).ok_or("schema zero")?;
    MigrationJournal::new(
        SchemaVersion::BASELINE,
        next,
        SchemaVersion::BASELINE,
        [7; 32],
    )
    .ok_or_else(|| "invalid journal".into())
}

/// Serves the store's `IDENTITY` through a FIFO to engine reads in turn,
/// holding each one until released.
///
/// The engine reads `IDENTITY` after it has read the manifest and before it
/// lists the write-ahead logs to replay, so a reader held here has fixed its
/// manifest state and not yet chosen its logs. A listing does not read
/// `IDENTITY`, so only opens are held. Each read gets its own FIFO: once a
/// reader holds one, the next FIFO, or a regular file with the same
/// contents once no more reads are to be held, takes its place, so a reader
/// that keeps the previous FIFO open is never taken for the next read.
///
/// Each FIFO is made under a stable name beside the store, its sidecar, and
/// a hard link puts it in `IDENTITY`'s place. Its server starts only once
/// that link is in place, so a failed setup leaves no server waiting for a
/// reader, and [`Self::stop`] wakes a waiting server through its sidecar,
/// whatever `IDENTITY` is by then.
struct HeldIdentity {
    path: PathBuf,
    identity: Vec<u8>,
    /// The server whose FIFO the most recent open holds.
    holding: Option<usize>,
    held: Receiver<()>,
    held_sender: Sender<()>,
    releases: Vec<Sender<()>>,
    /// Every FIFO made beside the store, served or not.
    sidecars: Vec<PathBuf>,
    servers: Vec<JoinHandle<std::io::Result<()>>>,
}

impl HeldIdentity {
    fn install(path: &Path) -> TestResult<Self> {
        let identity = std::fs::read(path.join("IDENTITY"))?;
        let (held_sender, held) = channel();
        let mut installed = Self {
            path: path.to_path_buf(),
            identity,
            holding: None,
            held,
            held_sender,
            releases: Vec::new(),
            sidecars: Vec::new(),
            servers: Vec::new(),
        };
        if let Err(error) = installed.serve_next(true) {
            return keep_first_failure(Err(error), installed.stop());
        }
        Ok(installed)
    }

    /// The `index`th FIFO's stable name beside the store.
    fn sidecar(&self, index: usize) -> TestResult<PathBuf> {
        let name = self.path.file_name().ok_or("no store name")?;
        Ok(self
            .path
            .with_file_name(format!("{}-identity-{index}", name.to_string_lossy())))
    }

    /// Puts the next FIFO, when `hold` asks for another held read, or the
    /// regular file in place of `IDENTITY`.
    fn serve_next(&mut self, hold: bool) -> TestResult {
        use std::io::Write;

        let identity = self.path.join("IDENTITY");
        let staged = self.path.join("IDENTITY.staged");
        // A staged name left by a failed setup may be a FIFO link, which
        // writing would block on.
        remove_if_present(&staged)?;
        if !hold {
            std::fs::write(&staged, &self.identity)?;
            std::fs::rename(&staged, &identity)?;
            return Ok(());
        }
        let served = self.sidecar(self.sidecars.len())?;
        make_fifo(&served)?;
        self.sidecars.push(served.clone());
        std::fs::hard_link(&served, &staged)?;
        std::fs::rename(&staged, &identity)?;
        // Only now can an open reach this FIFO.
        let (release, release_receiver) = channel::<()>();
        let held_sender = self.held_sender.clone();
        let contents = self.identity.clone();
        // Opening a FIFO to write blocks until a reader opens it.
        self.servers.push(std::thread::spawn(move || {
            let mut writer = std::fs::OpenOptions::new().write(true).open(&served)?;
            if held_sender.send(()).is_err() || release_receiver.recv().is_err() {
                return Ok(());
            }
            writer.write_all(&contents)
        }));
        self.releases.push(release);
        Ok(())
    }

    /// Waits for the next open to hold `IDENTITY`, or for `finished` to
    /// deliver the held call's result, which it returns. Once an open holds
    /// it, the caller puts the next FIFO or the regular file in its place
    /// with [`Self::serve_next`] before releasing it. A held call that
    /// stopped without a result fails at once.
    fn wait_held<T>(&mut self, finished: &Receiver<T>) -> TestResult<Option<T>> {
        let deadline = Instant::now() + BOUND;
        while Instant::now() < deadline {
            match finished.try_recv() {
                Ok(outcome) => return Ok(Some(outcome)),
                Err(TryRecvError::Disconnected) => {
                    return Err("the held call stopped without a result".into());
                }
                Err(TryRecvError::Empty) => {}
            }
            if self.held.recv_timeout(Duration::from_millis(10)).is_ok() {
                self.holding = self.releases.len().checked_sub(1);
                return Ok(None);
            }
        }
        Err("no read-only open reached IDENTITY and the call never finished".into())
    }

    /// Lets the most recently held open read `IDENTITY` and finish.
    fn release(&self) -> TestResult {
        self.holding
            .and_then(|server| self.releases.get(server))
            .ok_or("no held open")?
            .send(())
            .map_err(|_| "the IDENTITY server stopped".into())
    }

    /// Puts the regular `IDENTITY` back, releases every server, joins the
    /// servers within [`BOUND`], and removes every sidecar.
    ///
    /// `IDENTITY` is restored first, so a reader that a released server
    /// leaves with an empty read, and that opens `IDENTITY` again, finds the
    /// regular file and never a FIFO whose server is gone, which a blocking
    /// open would wait on forever. A server still holding a reader returns
    /// without writing, so that reader sees an empty `IDENTITY` and its open
    /// fails. One still waiting for a reader is woken by a nonblocking reader
    /// of its sidecar, which opens at once. Every step runs even when an
    /// earlier one fails, and the failures are reported together.
    fn stop(mut self) -> TestResult {
        use rustix::fs::{Mode, OFlags, open};

        let mut failures = Vec::new();
        if let Err(error) = self.serve_next(false) {
            failures.push(format!("restoring IDENTITY: {error}"));
        }
        self.releases.clear();
        // The wakers stay open until every server is joined.
        let mut wakers = Vec::new();
        for sidecar in &self.sidecars {
            match open(
                sidecar,
                OFlags::RDONLY | OFlags::NONBLOCK | OFlags::CLOEXEC,
                Mode::empty(),
            ) {
                Ok(waker) => wakers.push(waker),
                Err(error) => failures.push(format!("waking {}: {error}", sidecar.display())),
            }
        }
        for server in self.servers.drain(..) {
            match join_within(server, BOUND) {
                Ok(Ok(())) => {}
                Ok(Err(error)) => failures.push(format!("an IDENTITY server failed: {error}")),
                Err(error) => failures.push(error.to_string()),
            }
        }
        drop(wakers);
        for sidecar in self
            .sidecars
            .drain(..)
            .chain([self.path.join("IDENTITY.staged")])
        {
            if let Err(error) = remove_if_present(&sidecar) {
                failures.push(format!("removing {}: {error}", sidecar.display()));
            }
        }
        if failures.is_empty() {
            Ok(())
        } else {
            Err(failures.join("; ").into())
        }
    }
}

fn remove_if_present(path: &Path) -> std::io::Result<()> {
    match std::fs::remove_file(path) {
        Err(error) if error.kind() != ErrorKind::NotFound => Err(error),
        Ok(()) | Err(_) => Ok(()),
    }
}

/// Joins `thread` once it finishes, failing when it is still running after
/// `bound` or panicked. A thread still running is left detached.
fn join_within<T>(thread: JoinHandle<T>, bound: Duration) -> TestResult<T> {
    let deadline = Instant::now() + bound;
    while !thread.is_finished() {
        if Instant::now() >= deadline {
            return Err("a held thread never finished".into());
        }
        std::thread::sleep(Duration::from_millis(5));
    }
    thread.join().map_err(|_| "a held thread panicked".into())
}

/// Returns `outcome`, or `cleanup`'s failure when only cleanup failed. When
/// both failed, the first failure leads and names the cleanup failure.
fn keep_first_failure<T>(outcome: TestResult<T>, cleanup: TestResult) -> TestResult<T> {
    match (outcome, cleanup) {
        (Ok(found), Ok(())) => Ok(found),
        (Ok(_), Err(cleanup)) => Err(cleanup),
        (Err(error), Ok(())) => Err(error),
        (Err(error), Err(cleanup)) => {
            Err(format!("{error}; cleanup also failed: {cleanup}").into())
        }
    }
}

/// What the live writer does while one held open waits.
#[derive(Clone, Copy, Debug)]
enum WriterChange {
    /// Nothing.
    Idle,
    /// Appends a header to its log. The manifest stays the same.
    LogHeader,
    /// Appends a migration journal to its log. The manifest stays the same.
    LogJournal,
    /// Appends a READY readiness record to its log. The manifest stays the
    /// same.
    LogReadiness,
    /// Writes and flushes `rows`, which edits the manifest.
    Flush,
}

impl WriterChange {
    fn apply(self, writer: &DB) -> TestResult {
        match self {
            Self::Idle => {}
            Self::LogHeader => writer.put(STORE_HEADER_KEY, wallet_header()?.encode())?,
            Self::LogJournal => {
                writer.put(MIGRATION_JOURNAL_KEY, encode_journal(blocking_journal()?))?;
            }
            Self::LogReadiness => {
                writer.put(STORE_READINESS_KEY, DerivedStoreReadiness::Ready.encode())?;
            }
            Self::Flush => {
                let rows = writer.cf_handle(ROWS).ok_or("rows family missing")?;
                writer.put_cf(&rows, b"other", b"1")?;
                writer.flush_cf(&rows)?;
            }
        }
        Ok(())
    }
}

/// Runs `call` on its own thread, holding one `IDENTITY` read per entry of
/// `changes`.
///
/// The change at index `n` is applied while a read is held after exactly
/// `n` of the call's column-family listings, so it reaches the open that
/// follows the `n`th listing. A read held after `n - 1` listings, once, is
/// the buffered retry of an earlier open whose direct attempt failed after
/// reading `IDENTITY`, and is released unchanged; no open is required to
/// repeat its read. Any other read, and a call that finishes before reaching
/// every change, fails, so no expected change is skipped or applied to the
/// wrong open. Once the last change is applied, `IDENTITY` is the regular
/// file again, so a buffered retry of the last open reads it at once.
///
/// However it ends, `IDENTITY` is restored, then every server is released,
/// and every sidecar is removed before the call's thread is joined, each
/// within [`BOUND`]. A failure of that cleanup never replaces the failure
/// that came first, and a failure to stop the servers and a failure to join
/// the call are both reported.
fn hold_each_open<T: Send + 'static>(
    path: &Path,
    writer: &DB,
    changes: &[WriterChange],
    call: impl FnOnce(PathBuf, ManifestIdentity) -> T + Send + 'static,
) -> TestResult<T> {
    let before = ManifestIdentity::read(path)?;
    let mut held = HeldIdentity::install(path)?;
    let (start_sender, start_receiver) = channel::<(Arc<AtomicU64>, u64)>();
    let (sender, receiver) = channel();
    let probe_path = path.to_path_buf();
    let probe = std::thread::spawn(move || {
        // The baseline is read on this thread before the call lists
        // anything, so no listing of the call is missed.
        let listings = column_family_listing_counter();
        let first = listings.load(Ordering::SeqCst);
        // A receiver is gone only when the test already failed.
        if start_sender.send((listings, first)).is_ok() {
            let _ignored = sender.send(call(probe_path, before));
        }
    });
    let outcome = drive_held_opens(&mut held, writer, changes, &start_receiver, &receiver);
    // `IDENTITY` is restored and the servers released before the held
    // thread is joined, so a call held at a FIFO can finish. Both cleanup
    // failures are kept.
    let stopped = held.stop();
    let joined = join_within(probe, BOUND);
    keep_first_failure(outcome, both_cleanups(stopped, joined))
}

/// Combines two cleanup results, keeping both failures when both failed.
fn both_cleanups(first: TestResult, second: TestResult) -> TestResult {
    match (first, second) {
        (Ok(()), Ok(())) => Ok(()),
        (Err(failure), Ok(())) | (Ok(()), Err(failure)) => Err(failure),
        (Err(first), Err(second)) => Err(format!("{first}; {second}").into()),
    }
}

/// Applies `changes` to the opens of the call `start` and `finished` report
/// on, as [`hold_each_open`] describes, and returns the call's result.
fn drive_held_opens<T>(
    held: &mut HeldIdentity,
    writer: &DB,
    changes: &[WriterChange],
    start: &Receiver<(Arc<AtomicU64>, u64)>,
    finished: &Receiver<T>,
) -> TestResult<T> {
    let (listings, first) = start.recv_timeout(BOUND).map_err(|error| match error {
        RecvTimeoutError::Timeout => "the held call never started",
        RecvTimeoutError::Disconnected => "the held call stopped before it started",
    })?;
    for (reached, change) in changes.iter().enumerate() {
        let expected = u64::try_from(reached)?;
        let mut retried = false;
        loop {
            if held.wait_held(finished)?.is_some() {
                return Err(format!(
                    "the call finished after {reached} of {} held reads, before {change:?}",
                    changes.len()
                )
                .into());
            }
            let listed = listings.load(Ordering::SeqCst) - first;
            if listed == expected {
                break;
            }
            if !retried && listed + 1 == expected {
                // A buffered retry that repeats the previous open's read.
                retried = true;
                held.serve_next(true)?;
                held.release()?;
                continue;
            }
            return Err(format!(
                "a read held after {listed} listings, expecting {expected} for {change:?}"
            )
            .into());
        }
        held.serve_next(reached + 1 < changes.len())?;
        change.apply(writer)?;
        held.release()?;
    }
    finished.recv_timeout(BOUND).map_err(|error| {
        match error {
            RecvTimeoutError::Timeout => "the held call never finished",
            RecvTimeoutError::Disconnected => "the held call stopped without a result",
        }
        .into()
    })
}

fn assert_changed(
    outcome: &Result<impl std::fmt::Debug, RocksDbSchemaProbeError>,
    changed: &Path,
    case: &str,
) {
    assert!(
        matches!(outcome, Err(RocksDbSchemaProbeError::ChangedDuringOpen { path })
            if path == changed),
        "{case}: {outcome:?}"
    );
    if let Err(error) = outcome {
        assert!(error.is_transient_read_failure(), "{case}: {error:?}");
    }
}

/// A change at either open of an observation is retried, never observed.
///
/// The observation opens `default`, lists the store, and opens `rows`. It
/// never returns a 0.x observation that joins two states of the store, and a
/// retry once the writer is quiet observes what the writer left. A change at
/// the first open is caught before the listing. A record appended to the
/// log at the second open leaves the manifest as it was and is caught by
/// that open's recheck.
#[test]
fn a_change_between_or_during_an_observations_opens_is_retried() -> TestResult {
    use WriterChange::{Flush, Idle, LogHeader, LogJournal, LogReadiness};

    let temporary = TempDir::new()?;
    let pre_baseline = StoreObservation::new(StoreContents::PreBaseline);
    let header_only = StoreObservation::new(StoreContents::Header(wallet_header()?))
        .with_rebuild(RebuildState::Unreadable);
    let missing_header = StoreObservation::new(StoreContents::InvalidHeader {
        defect: HeaderDefect::MissingHeader,
    });
    let journal_only = missing_header.with_journal(JournalState::Recorded(blocking_journal()?));
    let readiness_only = missing_header.with_rebuild(RebuildState::Unreadable);
    for (case, changes, listed, retried) in [
        ("idle", &[Idle, Idle][..], 1, None),
        ("flush-at-first-open", &[Flush][..], 0, Some(&pre_baseline)),
        (
            "flush-at-second-open",
            &[Idle, Flush][..],
            1,
            Some(&pre_baseline),
        ),
        (
            "logged-header-at-second-open",
            &[Idle, LogHeader][..],
            1,
            Some(&header_only),
        ),
        (
            "logged-journal-at-second-open",
            &[Idle, LogJournal][..],
            1,
            Some(&journal_only),
        ),
        (
            "logged-readiness-at-second-open",
            &[Idle, LogReadiness][..],
            1,
            Some(&readiness_only),
        ),
    ] {
        let path = temporary.path().join(case);
        let writer = live_writer(&path)?;
        let manifest = ManifestIdentity::read(&path)?;
        let outcome = hold_each_open(&path, &writer, changes, |path, before| {
            let listings = column_family_listings();
            let observed = observe_rocksdb_store(
                &PinnedManifest {
                    path: &path,
                    before: Some(before),
                },
                &LISTING_LAYOUT,
            );
            (observed, column_family_listings() - listings)
        })?;
        drop(writer);
        let (observed, listings) = outcome;
        assert_eq!(listings, listed, "{case}: listings");
        let flushed = changes.iter().any(|change| matches!(change, Flush));
        assert_eq!(
            ManifestIdentity::read(&path)? != manifest,
            flushed,
            "{case}: manifest changed"
        );
        let Some(retried) = retried else {
            assert_eq!(observed?, pre_baseline, "{case}");
            continue;
        };
        assert_changed(&observed, &path, case);
        assert_eq!(
            &observe_rocksdb_schema(&path, &LISTING_LAYOUT)?,
            retried,
            "{case}: retry"
        );
    }
    Ok(())
}

/// A public open lists the store and then opens it, and its open must find
/// the manifest the guards read before the listing.
#[test]
fn a_public_open_retries_a_manifest_change_after_its_listing() -> TestResult {
    let temporary = TempDir::new()?;
    for (case, change, changed) in [
        ("idle", WriterChange::Idle, false),
        ("flush", WriterChange::Flush, true),
    ] {
        let path = temporary.path().join(case);
        let writer = live_writer(&path)?;
        let listing = vec!["default".to_owned(), ROWS.to_owned()];
        let opened = hold_each_open(&path, &writer, &[change], move |path, before| {
            RocksDbSchemaProbe::open_listed(
                &PinnedManifest {
                    path: &path,
                    before: Some(before),
                },
                &[ROWS],
                listing,
            )
            .and_then(|probe| probe.read(ROWS, ROW_KEY, 8, |_| ()))
        })?;
        drop(writer);
        if changed {
            assert_changed(&opened, &path, case);
        } else {
            assert_eq!(opened?, ProbeRecord::Inspected(()), "{case}");
        }
    }
    Ok(())
}

/// A location with no `CURRENT` before the first engine call is never
/// observed or opened, even if a writer completes it meanwhile.
#[test]
fn an_engine_call_without_a_manifest_before_it_is_retried() -> TestResult {
    let temporary = TempDir::new()?;
    let path = temporary.path().join("store");
    drop(live_writer(&path)?);
    let pinned = PinnedManifest {
        path: &path,
        before: None,
    };
    assert_changed(
        &observe_rocksdb_store(&pinned, &LISTING_LAYOUT),
        &path,
        "observe",
    );
    assert_changed(
        &RocksDbSchemaProbe::open_listed(&pinned, &[ROWS], vec!["default".to_owned()]).map(|_| ()),
        &path,
        "open",
    );
    Ok(())
}

/// A failed listing or open whose manifest recheck fails permanently returns
/// the recheck's error, not the engine's retryable one.
///
/// `CURRENT` pads the name of a manifest that does not exist with zeros past
/// the longest manifest name. The engine accepts the padded number and fails
/// to find the file, which is retryable; the recheck refuses the length,
/// which is permanent. The listing is the one a public open and a 0.x
/// recognition make; the open is the one every observation makes.
#[test]
fn a_permanent_recheck_after_a_failed_engine_call_is_not_retried() -> TestResult {
    let temporary = TempDir::new()?;
    let path = temporary.path().join("store");
    drop(live_writer(&path)?);
    let before = ManifestIdentity::read(&path)?;
    let current = path.join("CURRENT");
    std::fs::write(&current, format!("MANIFEST-{}999\n", "0".repeat(32)))?;
    let pinned = PinnedManifest {
        path: &path,
        before: Some(before),
    };
    let unchecked_listing = super::list_column_families(&path).map(|_| ());
    let unchecked_open =
        super::open_schema_inspection(&path, &[rust_rocksdb::DEFAULT_COLUMN_FAMILY_NAME])
            .map(|_| ());
    for (case, unchecked, checked) in [
        (
            "listing",
            unchecked_listing,
            pinned
                .confirm(super::list_column_families(&path))
                .map(|_| ()),
        ),
        (
            "open",
            unchecked_open,
            pinned
                .open(&[rust_rocksdb::DEFAULT_COLUMN_FAMILY_NAME])
                .map(|_| ()),
        ),
    ] {
        let engine_error = unchecked
            .err()
            .ok_or_else(|| format!("{case}: the call must fail without the manifest"))?;
        assert!(
            matches!(engine_error, RocksDbSchemaProbeError::RocksDb { .. })
                && engine_error.is_transient_read_failure(),
            "{case}: {engine_error:?}"
        );
        let error = checked
            .err()
            .ok_or_else(|| format!("{case}: a failed call must not be confirmed"))?;
        assert!(
            matches!(&error, RocksDbSchemaProbeError::PathUnavailable { path: failed, source }
                if failed == &current && source.kind() == ErrorKind::InvalidData),
            "{case}: {error:?}"
        );
        assert!(!error.is_transient_read_failure(), "{case}: {error:?}");
    }
    Ok(())
}

/// A derived observation refuses a FIFO in place of the table holding its
/// flushed header, directly or through a link, before any engine call, and
/// lists nothing.
#[test]
fn a_derived_observation_refuses_a_special_table_before_the_open() -> TestResult {
    let temporary = TempDir::new()?;
    let elsewhere = temporary.path().join("elsewhere");
    std::fs::create_dir(&elsewhere)?;
    for (case, linked) in [("table", false), ("linked-table", true)] {
        let path = temporary.path().join(case);
        {
            let writer = live_writer(&path)?;
            writer.put(STORE_HEADER_KEY, wallet_header()?.encode())?;
            writer.flush()?;
        }
        let entries: Vec<PathBuf> = std::fs::read_dir(&path)?
            .map(|entry| entry.map(|entry| entry.path()))
            .collect::<Result<_, _>>()?;
        let table = entries
            .into_iter()
            .find(|file| file.extension().is_some_and(|extension| extension == "sst"))
            .ok_or("no table file")?;
        std::fs::remove_file(&table)?;
        if linked {
            let fifo = elsewhere.join(case);
            make_fifo(&fifo)?;
            std::os::unix::fs::symlink(&fifo, &table)?;
        } else {
            make_fifo(&table)?;
        }
        let (sender, receiver) = channel();
        std::thread::spawn(move || {
            let listings = column_family_listings();
            let observed = observe_rocksdb_schema(&path, &LISTING_LAYOUT);
            let _ignored = sender.send((observed, column_family_listings() - listings));
        });
        let (observed, listings) = receiver
            .recv_timeout(BOUND)
            .map_err(|_| format!("{case}: the observation blocked"))?;
        assert!(
            matches!(&observed, Err(RocksDbSchemaProbeError::PathUnavailable { path, source })
                if path == &table && source.kind() == ErrorKind::InvalidData),
            "{case}: {observed:?}"
        );
        if let Err(error) = &observed {
            assert!(!error.is_transient_read_failure(), "{case}: {error:?}");
        }
        assert_eq!(listings, 0, "{case}: listings");
    }
    Ok(())
}

/// The FIFOs [`HeldIdentity`] left beside the store at `path`.
fn sidecars_of(path: &Path) -> TestResult<Vec<PathBuf>> {
    let name = path.file_name().ok_or("no store name")?.to_string_lossy();
    let prefix = format!("{name}-identity-");
    let parent = path.parent().ok_or("no parent")?;
    let mut found = Vec::new();
    for entry in std::fs::read_dir(parent)? {
        let entry = entry?;
        if entry.file_name().to_string_lossy().starts_with(&prefix) {
            found.push(entry.path());
        }
    }
    Ok(found)
}

/// Requires that `path` holds its regular `IDENTITY` with `identity`, no
/// staged name, and no sidecar beside it.
fn assert_cleaned_up(path: &Path, identity: &[u8], case: &str) -> TestResult {
    let restored = path.join("IDENTITY");
    assert!(
        std::fs::symlink_metadata(&restored)?.file_type().is_file(),
        "{case}: IDENTITY is not a regular file"
    );
    assert_eq!(std::fs::read(&restored)?, identity, "{case}: IDENTITY");
    assert!(
        !path.join("IDENTITY.staged").exists(),
        "{case}: a staged IDENTITY remains"
    );
    assert_eq!(
        sidecars_of(path)?,
        Vec::<PathBuf>::new(),
        "{case}: sidecars"
    );
    Ok(())
}

/// A held call that ends early fails with its own error, and the holder
/// still releases its servers, restores `IDENTITY`, and removes every FIFO
/// beside the store, within the bound.
#[test]
fn a_held_call_that_ends_early_keeps_its_error_and_cleans_up() -> TestResult {
    use WriterChange::Idle;

    let temporary = TempDir::new()?;
    let path = temporary.path().join("store");
    let writer = live_writer(&path)?;
    let identity = std::fs::read(path.join("IDENTITY"))?;
    let started = Instant::now();
    // The observation makes two opens, so a third change is never reached.
    let outcome = hold_each_open(&path, &writer, &[Idle, Idle, Idle], |path, before| {
        observe_rocksdb_store(
            &PinnedManifest {
                path: &path,
                before: Some(before),
            },
            &LISTING_LAYOUT,
        )
        .map(|_| ())
    });
    drop(writer);
    let Err(error) = outcome else {
        return Err("the call reached a third held read".into());
    };
    let message = error.to_string();
    assert!(
        message.starts_with("the call finished after 2 of 3 held reads"),
        "{message}"
    );
    assert!(!message.contains("cleanup also failed"), "{message}");
    assert!(
        started.elapsed() < BOUND * 3,
        "cleanup took {:?}",
        started.elapsed()
    );
    assert_cleaned_up(&path, &identity, "early end")
}

/// A FIFO whose setup fails starts no server.
///
/// The setup fails before its link replaces `IDENTITY`, and stopping still
/// wakes the server waiting at the previous FIFO through its sidecar, though
/// `IDENTITY` no longer names that FIFO.
#[test]
fn a_failed_fifo_setup_starts_no_server_and_stop_still_cleans_up() -> TestResult {
    let temporary = TempDir::new()?;
    let path = temporary.path().join("store");
    drop(live_writer(&path)?);
    let identity = std::fs::read(path.join("IDENTITY"))?;
    let mut held = HeldIdentity::install(&path)?;
    // A directory in `IDENTITY`'s place makes the next rename fail.
    std::fs::remove_file(path.join("IDENTITY"))?;
    std::fs::create_dir_all(path.join("IDENTITY").join("occupied"))?;
    assert!(held.serve_next(true).is_err(), "the rename succeeded");
    assert_eq!(held.servers.len(), 1, "a failed setup started a server");
    assert_eq!(held.sidecars.len(), 2, "sidecars");
    std::fs::remove_dir_all(path.join("IDENTITY"))?;
    let started = Instant::now();
    held.stop()?;
    assert!(
        started.elapsed() < BOUND,
        "stop took {:?}",
        started.elapsed()
    );
    assert_cleaned_up(&path, &identity, "failed setup")
}

/// A reader that a stopped server leaves with an empty read, and that opens
/// `IDENTITY` again at once, finds the regular file with its contents.
///
/// `stop` restores `IDENTITY` before it releases any server, so the late
/// open never reaches a FIFO whose server is gone. The late open does not
/// block, so a FIFO there would read empty and fail this test, not hang it.
#[test]
fn a_late_open_after_stop_reads_the_regular_identity() -> TestResult {
    use std::io::Read;

    use rustix::fs::{Mode, OFlags, fstat, open};

    let temporary = TempDir::new()?;
    let path = temporary.path().join("store");
    drop(live_writer(&path)?);
    let identity = std::fs::read(path.join("IDENTITY"))?;
    let mut held = HeldIdentity::install(&path)?;
    let reader_path = path.join("IDENTITY");
    let reader = std::thread::spawn(move || -> std::io::Result<(Vec<u8>, bool, Vec<u8>)> {
        let mut first = Vec::new();
        std::fs::File::open(&reader_path)?.read_to_end(&mut first)?;
        let late = std::fs::File::from(open(
            &reader_path,
            OFlags::RDONLY | OFlags::NONBLOCK | OFlags::CLOEXEC,
            Mode::empty(),
        )?);
        let regular = rustix::fs::FileType::from_raw_mode(fstat(&late)?.st_mode).is_file();
        let mut second = Vec::new();
        (&late).read_to_end(&mut second)?;
        Ok((first, regular, second))
    });
    let (_never, finished) = channel::<()>();
    let waited = held.wait_held(&finished);
    let stopped = held.stop();
    let joined = join_within(reader, BOUND);
    if waited?.is_some() {
        return Err("no read was held".into());
    }
    stopped?;
    let (first, regular, second) = joined??;
    assert!(first.is_empty(), "the stopped server wrote {first:?}");
    assert!(regular, "the late open reached a FIFO");
    assert_eq!(second, identity, "the late open's IDENTITY");
    assert_cleaned_up(&path, &identity, "late open")
}
