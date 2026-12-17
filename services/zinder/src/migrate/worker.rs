//! The confined process that reads a canonical `RocksDB` store for
//! `zinder migrate`.
//!
//! `RocksDB` replays the write-ahead log into memory and loads each record a
//! read returns, and the pinned engine offers no setting that caps either.
//! The parent therefore never opens the store itself: it starts this same
//! binary with [`WORKER_ARGUMENT`], a cleared environment, and no shell.
//! Before it opens anything, the worker:
//!
//! - refuses when its cgroup or a visible ancestor sets the cgroup v2
//!   out-of-memory group policy `memory.oom.group`, which could kill its
//!   parent with it, or when it cannot tell; the refusal is conservative and
//!   does not depend on which limit would run out; see `oom_group`;
//! - requires its parent to be the process named on its command line, and
//!   asks to be killed when the thread that started it exits;
//! - sets its `oom_score_adj` to 1000;
//! - caps its address space at the size measured when it starts plus
//!   [`ADDRESS_SPACE_HEADROOM_BYTES`], or at the inherited limit when that is
//!   lower, and makes the cap its hard limit too, so it can never be raised;
//! - writes no core dump, through both soft and hard core limits of 0 and
//!   the non-dumpable flag, which a piped `core_pattern` also honours.
//!
//! The cap makes an allocation fail when it would cross the cap, so an
//! oversized record or log ends the worker rather than growing it. It does
//! not isolate the parent. The
//! worker shares the parent's cgroup, so the memory it does commit is
//! charged there and can push the parent and every other process in the
//! cgroup into reclaim, `memory.high` throttling, or an out-of-memory kill.
//! The `oom_score_adj` only biases the killer's choice: it can still choose
//! the parent, for example when another process carries the same score, when
//! the kernel kills the allocating task (`vm.oom_kill_allocating_task`), or
//! when an ancestor the worker cannot see sets a group policy. Passing the
//! group-policy check therefore promises nothing about which processes an
//! out-of-memory kill ends.
//!
//! The pinned `RocksDB` drops a compressed log record it cannot decompress
//! without reporting corruption, so near the ceiling a compressed log could
//! silently lose the migration journal. The worker refuses a store with a
//! compressed write-ahead log before it opens the store and again after it
//! reads, so a log that appears during the read is also caught; see
//! `compressed_log`.
//!
//! The worker assesses the observation and prints the shared status document
//! on stdout. It runs before the Tokio runtime exists, so no runtime thread
//! counts against the cap.

use std::{
    ffi::OsString,
    fs,
    io::{self, Write as _},
    path::PathBuf,
    process::ExitCode,
};

use rustix::process::{
    DumpableBehavior, Pid, Resource, Rlimit, Signal, getppid, getrlimit, set_dumpable_behavior,
    set_parent_process_death_signal, setrlimit,
};
use thiserror::Error;
use zinder_core::wire::decode_zinder_native_chain_name;
use zinder_store::{RocksDbCanonicalStore, schema_admission::AdmissionContext};

mod compressed_log;
mod oom_group;

/// The first argument that selects the worker. It is not a `clap` command,
/// so help never lists it.
pub(crate) const WORKER_ARGUMENT: &str = "__zinder-migrate-rocksdb-worker";

/// Exit status of a read failure that a bounded retry can clear.
pub(crate) const TRANSIENT_READ_EXIT: u8 = 75;

/// Address space the worker may map beyond what it maps when it starts.
///
/// It is fixed, so no store contents can raise it. The probe opens only the
/// `default` family with a 4 MiB block cache, and the canonical writer keeps
/// each logged batch far below this bound.
pub(crate) const ADDRESS_SPACE_HEADROOM_BYTES: u64 = 1 << 30;

/// The worker cannot apply its limits, so it never opens the store.
#[derive(Debug, Error)]
enum ConfinementError {
    #[error("cannot set the {0} limit: {1}")]
    Limit(&'static str, rustix::io::Errno),
    #[error("cannot disable core dumps: {0}")]
    Dumpable(rustix::io::Errno),
    #[error("cannot follow the parent's exit: {0}")]
    ParentDeath(rustix::io::Errno),
    #[error("its parent is not process {0}, which started it, and may have exited")]
    WrongParent(i32),
    #[error("cannot read or set {0}: {1}")]
    Procfs(&'static str, io::Error),
    #[error("cannot measure the starting address space")]
    UnreadableSize,
    #[error("the address-space limit reads back as {0:?}, not {1}")]
    NotApplied(Option<u64>, u64),
}

/// Runs the worker when `arguments` select it, and returns its exit status.
pub(crate) fn run_if_selected(arguments: &[OsString]) -> Option<ExitCode> {
    if arguments
        .get(1)
        .is_none_or(|first| first != WORKER_ARGUMENT)
    {
        return None;
    }
    Some(run(arguments.get(2..).unwrap_or_default()))
}

fn run(arguments: &[OsString]) -> ExitCode {
    let [parent, network, path] = arguments else {
        return report(
            1,
            "the inspection worker needs its parent, a network, and a store path",
        );
    };
    let Some(parent) = parent
        .to_str()
        .and_then(|pid| pid.parse().ok())
        .and_then(Pid::from_raw)
    else {
        return report(1, "the inspection worker received an invalid parent");
    };
    if let Err(message) = prepare(parent, &oom_group::CgroupView::live()) {
        return report(1, &message);
    }
    let Some(network) = network
        .to_str()
        .and_then(|name| decode_zinder_native_chain_name(name).ok())
    else {
        return report(1, "the inspection worker received an unknown network");
    };
    let path = PathBuf::from(path);
    if let Err(refusal) = compressed_log::refuse_compressed_logs(&path) {
        return report(1, &refusal.to_string());
    }
    #[expect(
        clippy::disallowed_methods,
        reason = "the worker has capped its address space and core dumps before this open and every read"
    )]
    let observed = RocksDbCanonicalStore::observe_schema(&path);
    match observed {
        Ok(observation) => {
            // A log created while the store was open may have been replayed.
            if let Err(refusal) = compressed_log::refuse_compressed_logs(&path) {
                return report(1, &refusal.to_string());
            }
            let assessment =
                AdmissionContext::new(RocksDbCanonicalStore::schema_support(), network)
                    .assess(observation);
            match serde_json::to_string_pretty(&assessment) {
                Ok(document) => match io::stdout().lock().write_all(document.as_bytes()) {
                    Ok(()) => ExitCode::SUCCESS,
                    Err(error) => report(1, &format!("cannot write the status document: {error}")),
                },
                Err(error) => report(1, &format!("cannot render the status document: {error}")),
            }
        }
        Err(error) if error.is_transient_read_failure() => {
            report(TRANSIENT_READ_EXIT, &with_causes(&error))
        }
        Err(error) => report(1, &with_causes(&error)),
    }
}

/// Renders `error` followed by each cause its message does not already
/// carry, so a refused open names `RocksDB`'s own reason, such as a store
/// whose write-ahead logs are gone.
fn with_causes(error: &dyn std::error::Error) -> String {
    let mut message = error.to_string();
    let mut cause = error.source();
    while let Some(current) = cause {
        let text = current.to_string();
        if !message.contains(&text) {
            message.push_str(": ");
            message.push_str(&text);
        }
        cause = current.source();
    }
    message
}

/// Writes `message` on stderr for the parent, then exits with `status`.
fn report(status: u8, message: &str) -> ExitCode {
    // Nothing is left to tell anyone when stderr itself is gone.
    let _ = io::stderr().lock().write_all(message.as_bytes());
    ExitCode::from(status)
}

/// Refuses a group-killing cgroup, then confines the worker. Both happen
/// before anything reads the store, and the refusal changes nothing.
fn prepare(parent: Pid, cgroups: &oom_group::CgroupView) -> Result<(), String> {
    oom_group::refuse_group_kill(cgroups).map_err(|refusal| refusal.to_string())?;
    confine(parent).map_err(|error| format!("cannot confine the inspection worker: {error}"))
}

/// Applies every limit before the store is opened.
fn confine(parent: Pid) -> Result<(), ConfinementError> {
    // The signal follows the thread that started the worker, which in the
    // command is a runtime thread that lives as long as the command.
    set_parent_process_death_signal(Some(Signal::KILL)).map_err(ConfinementError::ParentDeath)?;
    // The kernel cannot signal a worker whose parent exited before it asked,
    // and a worker started by anyone else is not the command's.
    if getppid() != Some(parent) {
        return Err(ConfinementError::WrongParent(parent.as_raw_pid()));
    }
    // Procfs files of a non-dumpable process belong to root, so both are
    // used before core dumps are disabled.
    fs::write("/proc/self/oom_score_adj", "1000")
        .map_err(|error| ConfinementError::Procfs("/proc/self/oom_score_adj", error))?;
    let status = fs::read_to_string("/proc/self/status")
        .map_err(|error| ConfinementError::Procfs("/proc/self/status", error))?;
    let starting = virtual_size(&status).ok_or(ConfinementError::UnreadableSize)?;
    let ceiling = address_space_ceiling(starting, getrlimit(Resource::As));
    let limit = Rlimit {
        current: Some(ceiling),
        maximum: Some(ceiling),
    };
    setrlimit(Resource::As, limit)
        .map_err(|error| ConfinementError::Limit("address-space", error))?;
    let applied = getrlimit(Resource::As);
    if applied.current != Some(ceiling) || applied.maximum != Some(ceiling) {
        return Err(ConfinementError::NotApplied(applied.maximum, ceiling));
    }
    let no_core = Rlimit {
        current: Some(0),
        maximum: Some(0),
    };
    setrlimit(Resource::Core, no_core).map_err(|error| ConfinementError::Limit("core", error))?;
    // A piped `core_pattern` ignores the core limit but not this.
    set_dumpable_behavior(DumpableBehavior::NotDumpable).map_err(ConfinementError::Dumpable)?;
    Ok(())
}

/// `VmSize` from `/proc/self/status`, in bytes.
fn virtual_size(status: &str) -> Option<u64> {
    let kibibytes = status
        .lines()
        .find_map(|line| line.strip_prefix("VmSize:"))?
        .trim()
        .strip_suffix("kB")?
        .trim()
        .parse::<u64>()
        .ok()?;
    kibibytes.checked_mul(1024)
}

/// The starting size plus the fixed headroom, never above an inherited
/// limit.
fn address_space_ceiling(starting: u64, inherited: Rlimit) -> u64 {
    [
        Some(starting.saturating_add(ADDRESS_SPACE_HEADROOM_BYTES)),
        inherited.current,
        inherited.maximum,
    ]
    .into_iter()
    .flatten()
    .min()
    .unwrap_or(u64::MAX)
}

#[cfg(test)]
mod tests {
    use std::fs;

    use rustix::process::{Pid, Resource, Rlimit, getrlimit};

    use super::{
        ADDRESS_SPACE_HEADROOM_BYTES, address_space_ceiling, oom_group::CgroupView, prepare,
        virtual_size, with_causes,
    };

    const MIB: u64 = 1 << 20;

    #[test]
    fn ceiling_adds_the_fixed_headroom_to_the_starting_size() {
        let unlimited = Rlimit {
            current: None,
            maximum: None,
        };
        assert_eq!(
            address_space_ceiling(100 * MIB, unlimited),
            100 * MIB + ADDRESS_SPACE_HEADROOM_BYTES
        );
    }

    #[test]
    fn ceiling_never_raises_an_inherited_limit() {
        let soft = Rlimit {
            current: Some(300 * MIB),
            maximum: None,
        };
        assert_eq!(address_space_ceiling(100 * MIB, soft), 300 * MIB);
        let hard = Rlimit {
            current: None,
            maximum: Some(200 * MIB),
        };
        assert_eq!(address_space_ceiling(100 * MIB, hard), 200 * MIB);
        let huge = Rlimit {
            current: None,
            maximum: None,
        };
        assert_eq!(address_space_ceiling(u64::MAX, huge), u64::MAX);
    }

    /// A failure whose message, like `RocksDbOperation`'s, omits its cause.
    #[derive(Debug, thiserror::Error)]
    #[error("read-only open failed")]
    struct OpenFailed(#[source] std::io::Error);

    #[test]
    fn failure_names_each_cause_once() {
        let lost = || std::io::Error::other("Opening an existing DB with no WAL files");
        assert_eq!(
            with_causes(&OpenFailed(lost())),
            "read-only open failed: Opening an existing DB with no WAL files"
        );
        // An `io::Error` wrapping another displays the inner message and also
        // returns it as its source, so the cause is named once.
        let wrapped = std::io::Error::new(std::io::ErrorKind::InvalidData, lost());
        assert_eq!(
            with_causes(&wrapped),
            "Opening an existing DB with no WAL files"
        );
    }

    #[test]
    fn virtual_size_reads_the_status_line() {
        let status = "Name:\tzinder\nVmPeak:\t  300 kB\nVmSize:\t  123456 kB\nVmLck:\t0 kB\n";
        assert_eq!(virtual_size(status), Some(123_456 * 1024));
        assert_eq!(virtual_size("Name:\tzinder\n"), None);
        assert_eq!(virtual_size("VmSize:\t12 MB\n"), None);
    }

    /// A group-killing cgroup is refused before the worker confines itself,
    /// so the refusal leaves this test process's limits as they were.
    #[test]
    fn group_kill_is_refused_before_any_limit_changes() -> Result<(), Box<dyn std::error::Error>> {
        let hierarchy = tempfile::tempdir()?;
        let mount = hierarchy.path().join("cgroup");
        let service = mount.join("zinder.service");
        fs::create_dir_all(&service)?;
        fs::write(mount.join("cgroup.controllers"), "memory\n")?;
        fs::write(service.join("cgroup.controllers"), "memory\n")?;
        fs::write(service.join("memory.oom.group"), "1\n")?;
        let process = rustix::process::getpid()
            .as_raw_nonzero()
            .get()
            .unsigned_abs();
        fs::write(service.join("cgroup.procs"), format!("{process}\n"))?;
        let membership = hierarchy.path().join("membership");
        fs::write(&membership, "0::/zinder.service\n")?;
        let view = CgroupView {
            membership,
            mounts: vec![mount],
            process,
        };
        let limits = |resource| {
            let limit = getrlimit(resource);
            (limit.current, limit.maximum)
        };
        let before = (
            limits(Resource::As),
            limits(Resource::Core),
            fs::read_to_string("/proc/self/oom_score_adj")?,
        );
        // Not this process's parent, so a confinement that ran by mistake
        // would stop at its parent check, and its message would differ.
        let parent = Pid::from_raw(i32::MAX).ok_or("no such process id")?;
        let refusal = prepare(parent, &view)
            .err()
            .ok_or("the group kill was accepted")?;
        assert!(
            refusal.contains("cgroup /zinder.service sets memory.oom.group to 1"),
            "{refusal}"
        );
        let after = (
            limits(Resource::As),
            limits(Resource::Core),
            fs::read_to_string("/proc/self/oom_score_adj")?,
        );
        assert_eq!(before, after);
        Ok(())
    }
}
