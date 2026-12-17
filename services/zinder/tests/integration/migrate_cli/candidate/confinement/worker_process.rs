//! The worker's own confinement, observed from outside while it runs.
//!
//! These tests start the real worker entry point from a shell that stands in
//! for `zinder migrate`, so the test can hold the worker still and end its
//! parent. The shell passes its own process id, as the command does, and
//! starts with a nonzero core limit, so the worker must lower that limit
//! itself. The worker's stdout is a pipe the test filled beforehand: once
//! the worker has confined itself and read the store, it blocks writing its
//! status document until the test ends it. The test keeps the pipe open, so
//! a closed pipe never stands in for the parent's exit, and every process it
//! starts is killed and reaped on every path.

use std::{
    fs,
    io::{self, PipeReader, PipeWriter, Write as _},
    os::unix::{fs::MetadataExt as _, process::ExitStatusExt as _},
    path::Path,
    process::{Child, Command, Stdio},
    thread,
    time::{Duration, Instant},
};

use eyre::{Result, ensure, eyre};
use rustix::{
    fs::{OFlags, fcntl_getfl, fcntl_setfl},
    process::{Pid, Resource, Signal, geteuid, getppid, getrlimit, kill_process},
};

use super::super::{REGTEST, fingerprint, rocksdb_store};
use super::baseline_header;

/// The first argument that selects the worker.
const WORKER_ARGUMENT: &str = "__zinder-migrate-rocksdb-worker";
/// The shell's core limit, soft and hard, when the hard limit allows it.
const CORE_LIMIT: u64 = 1 << 20;
/// Longest any wait for a process to change state takes.
const DEADLINE: Duration = Duration::from_secs(5);
const POLL: Duration = Duration::from_millis(20);

/// A process, told apart from a later one that reuses its id.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct Process {
    pid: i32,
    start: u64,
}

/// The fields of `/proc/<pid>/stat` the tests read.
struct Stat {
    state: char,
    parent: i32,
    start: u64,
}

/// `/proc/<pid>/stat`, or `None` once the process is gone.
fn stat(pid: i32) -> Option<Stat> {
    let line = fs::read_to_string(format!("/proc/{pid}/stat")).ok()?;
    // The command name may hold spaces and parentheses; the fields after
    // the last `)` start with the state, the third field.
    let (_, fields) = line.rsplit_once(')')?;
    let fields: Vec<&str> = fields.split_ascii_whitespace().collect();
    Some(Stat {
        state: fields.first()?.chars().next()?,
        parent: fields.get(1)?.parse().ok()?,
        start: fields.get(19)?.parse().ok()?,
    })
}

/// Whether `process` still runs: it exists, is not a zombie, and its id was
/// not reused.
fn running(process: Process) -> bool {
    stat(process.pid)
        .is_some_and(|stat| stat.start == process.start && !matches!(stat.state, 'Z' | 'X' | 'x'))
}

/// Polls `observe` until it returns `Some`, or fails after the deadline
/// with the last state `describe` reports.
fn wait_for<T>(
    what: &str,
    mut observe: impl FnMut() -> Option<T>,
    mut describe: impl FnMut() -> String,
) -> Result<T> {
    let started = Instant::now();
    loop {
        if let Some(observed) = observe() {
            return Ok(observed);
        }
        if started.elapsed() > DEADLINE {
            return Err(eyre!("{what} within {DEADLINE:?}: {}", describe()));
        }
        thread::sleep(POLL);
    }
}

/// A pipe whose buffer is full, so a blocking write to it waits for a
/// reader.
fn full_pipe() -> Result<(PipeReader, PipeWriter)> {
    let (reader, mut writer) = io::pipe()?;
    let flags = fcntl_getfl(&writer)?;
    fcntl_setfl(&writer, flags | OFlags::NONBLOCK)?;
    // Each write fits a page and is atomic, so the buffer fills exactly.
    let page = [0_u8; 4096];
    loop {
        match writer.write(&page) {
            Ok(_) => {}
            Err(error) if error.kind() == io::ErrorKind::WouldBlock => break,
            Err(error) => return Err(error.into()),
        }
    }
    fcntl_setfl(&writer, flags)?;
    Ok((reader, writer))
}

/// A worker blocked on its full stdout, under a shell that started it.
struct BlockedWorker {
    shell: Child,
    worker: Process,
    _stdout: PipeReader,
    _scratch: tempfile::TempDir,
}

impl BlockedWorker {
    /// Starts the worker on the store at `store` and waits until it is
    /// running.
    fn start(store: &Path) -> Result<Self> {
        let hard = getrlimit(Resource::Core).maximum.unwrap_or(u64::MAX);
        let core = CORE_LIMIT.min(hard);
        ensure!(
            core > 0,
            "the confinement test needs a nonzero hard core limit"
        );
        let scratch = tempfile::tempdir()?;
        let (reader, writer) = full_pipe()?;
        let mut shell = Command::new("prlimit")
            .arg(format!("--core={core}"))
            .args(["--", "sh", "-c"])
            .arg(format!(
                "\"$0\" {WORKER_ARGUMENT} \"$$\" {REGTEST} \"$1\"; exit 0"
            ))
            .arg(zinder_testkit::bin_exe!("zinder"))
            .arg(store)
            .env_clear()
            .stdin(Stdio::null())
            .stdout(writer)
            .stderr(fs::File::create(scratch.path().join("stderr"))?)
            .spawn()?;
        let parent = i32::try_from(shell.id())?;
        let found = wait_for(
            "the shell did not start the worker",
            || find_child(parent),
            || format!("shell status {:?}", shell.try_wait()),
        );
        let worker = match found {
            Ok(worker) => worker,
            Err(error) => {
                let _ = shell.kill();
                let _ = shell.wait();
                return Err(error);
            }
        };
        Ok(Self {
            shell,
            worker,
            _stdout: reader,
            _scratch: scratch,
        })
    }

    fn shell_pid(&self) -> Result<i32> {
        Ok(i32::try_from(self.shell.id())?)
    }

    /// Waits until the worker shows every confinement it applies, then
    /// returns what `/proc` shows of it.
    fn confined(&self) -> Result<Confinement> {
        wait_for(
            "the worker did not confine itself",
            || Confinement::of(self.worker.pid).filter(Confinement::is_complete),
            || format!("{:?}", Confinement::of(self.worker.pid)),
        )
    }
}

impl Drop for BlockedWorker {
    fn drop(&mut self) {
        if running(self.worker)
            && let Some(pid) = Pid::from_raw(self.worker.pid)
        {
            let _ = kill_process(pid, Signal::KILL);
        }
        let _ = self.shell.kill();
        let _ = self.shell.wait();
    }
}

/// The process whose parent is `parent`, if one has started.
fn find_child(parent: i32) -> Option<Process> {
    fs::read_dir("/proc").ok()?.flatten().find_map(|entry| {
        let pid: i32 = entry.file_name().to_str()?.parse().ok()?;
        let stat = stat(pid)?;
        (stat.parent == parent).then_some(Process {
            pid,
            start: stat.start,
        })
    })
}

/// What `/proc` shows of a process's confinement.
#[derive(Debug)]
struct Confinement {
    oom_score_adj: String,
    core: (String, String),
    address_space: (String, String),
    owner: u32,
}

impl Confinement {
    fn of(pid: i32) -> Option<Self> {
        let limits = fs::read_to_string(format!("/proc/{pid}/limits")).ok()?;
        Some(Self {
            oom_score_adj: fs::read_to_string(format!("/proc/{pid}/oom_score_adj"))
                .ok()?
                .trim()
                .to_owned(),
            core: limit(&limits, "Max core file size")?,
            address_space: limit(&limits, "Max address space")?,
            owner: fs::metadata(format!("/proc/{pid}/status")).ok()?.uid(),
        })
    }

    /// Core limits of 0, the out-of-memory score, and process files that
    /// the kernel hands to root once a process is not dumpable. Under root
    /// the owner cannot tell, so the other checks stand alone.
    fn is_complete(&self) -> bool {
        let euid = geteuid().as_raw();
        self.oom_score_adj == "1000"
            && self.core == ("0".to_owned(), "0".to_owned())
            && (euid == 0 || self.owner != euid)
    }
}

/// The soft and hard columns of `name` in `/proc/<pid>/limits`.
fn limit(limits: &str, name: &str) -> Option<(String, String)> {
    let mut columns = limits
        .lines()
        .find_map(|line| line.strip_prefix(name))?
        .split_ascii_whitespace();
    Some((columns.next()?.to_owned(), columns.next()?.to_owned()))
}

#[test]
fn worker_confines_itself_before_it_reports() -> Result<()> {
    let data_dir = rocksdb_store(&[(b"store_header", baseline_header())])?;
    let store = data_dir.path().join("canonical");
    let before = fingerprint(&store)?;
    let blocked = BlockedWorker::start(&store)?;
    let confinement = blocked.confined()?;
    let (soft, hard) = &confinement.address_space;
    ensure!(
        soft == hard && soft != "unlimited",
        "the address space is not capped: {confinement:?}"
    );
    // The worker lowered only its own limits: the shell keeps its nonzero
    // core limit and the score it inherited from this test.
    let shell = Confinement::of(blocked.shell_pid()?).ok_or_else(|| eyre!("the shell is gone"))?;
    let inherited = fs::read_to_string("/proc/self/oom_score_adj")?;
    ensure!(
        inherited.trim() != "1000",
        "the test already runs with the worker's score, so it cannot show the worker set it"
    );
    ensure!(
        shell.core.0 != "0" && shell.core.1 != "0" && shell.oom_score_adj == inherited.trim(),
        "the shell's limits changed: {shell:?}"
    );
    ensure!(
        running(blocked.worker),
        "the worker ended before it reported"
    );
    drop(blocked);
    ensure!(
        fingerprint(&store)? == before,
        "inspection changed the store"
    );
    Ok(())
}

#[test]
fn worker_dies_with_the_parent_that_started_it() -> Result<()> {
    let data_dir = rocksdb_store(&[(b"store_header", baseline_header())])?;
    let store = data_dir.path().join("canonical");
    let mut blocked = BlockedWorker::start(&store)?;
    // The death signal is requested first, so a confined worker has it.
    blocked.confined()?;
    blocked.shell.kill()?;
    let status = blocked.shell.wait()?;
    ensure!(
        status.signal() == Some(9),
        "the shell was not killed: {status:?}"
    );
    let worker = blocked.worker;
    wait_for(
        "the worker did not end with its parent",
        || (!running(worker)).then_some(()),
        || format!("{:?}", Confinement::of(worker.pid)),
    )?;
    Ok(())
}

#[test]
fn worker_refuses_a_parent_that_did_not_start_it() -> Result<()> {
    let data_dir = rocksdb_store(&[(b"store_header", baseline_header())])?;
    let store = data_dir.path().join("canonical");
    let before = fingerprint(&store)?;
    // This test's own parent is alive but did not start the worker, and the
    // largest process id names no process at all.
    let grandparent = getppid().map_or(1, Pid::as_raw_pid);
    for claimed in [grandparent, i32::MAX] {
        let output = Command::new(zinder_testkit::bin_exe!("zinder"))
            .args([WORKER_ARGUMENT, &claimed.to_string(), REGTEST])
            .arg(&store)
            .env_clear()
            .stdin(Stdio::null())
            .output()?;
        let stderr = String::from_utf8(output.stderr)?;
        ensure!(
            output.status.code() == Some(1),
            "{:?} {stderr}",
            output.status
        );
        ensure!(
            output.stdout.is_empty(),
            "the worker reported for {claimed}"
        );
        ensure!(
            stderr.contains(&format!(
                "cannot confine the inspection worker: its parent is not process {claimed}"
            )),
            "{stderr}"
        );
    }
    ensure!(
        fingerprint(&store)? == before,
        "inspection changed the store"
    );
    Ok(())
}
