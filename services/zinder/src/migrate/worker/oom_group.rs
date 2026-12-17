//! Refuses to read a store when the worker's cgroups show an out-of-memory
//! group policy that could take the command with the worker.
//!
//! The worker's `oom_score_adj` of 1000 only biases which process the
//! kernel's out-of-memory killer chooses. Linux cgroup v2 can widen a kill.
//! The killer works within the cgroup whose limit ran out, its out-of-memory
//! domain, or the whole system. After it chooses a victim, it looks for
//! `memory.oom.group` set to 1 on the victim's cgroup and its ancestors up to
//! that domain, and kills the tasks of the highest such cgroup together,
//! except tasks whose `oom_score_adj` is -1000. A setting on an ancestor
//! above the domain does not apply. The worker shares its cgroup with the
//! command, so a group kill that covers that cgroup can end the command too.
//!
//! Which limit runs out first, and so which settings apply, is not known in
//! advance. The check is therefore conservative: before it opens the store,
//! the worker reads `memory.oom.group` in its own cgroup and in every
//! ancestor visible through the cgroup v2 mount, and refuses when any of them
//! is 1, even when the shortage that occurs would not reach that cgroup. It
//! refuses too when it cannot tell: its cgroup is not visible with the worker
//! in it, the path leaves the visible hierarchy, a cgroup with the memory
//! controller lacks the file, or a file cannot be read or holds anything but
//! 0 or 1. It creates no cgroup and changes none. It reads `cgroup.procs` a
//! line at a time and every other file up to a small fixed size, because it
//! runs before the address-space cap exists.
//!
//! Passing the check is not a promise that the command survives. Ancestors
//! above a cgroup namespace's root are hidden, so a group policy configured
//! there is not refused, a setting written after the check takes effect
//! without one, and the killer can still choose the command for other
//! reasons. Without the memory controller on cgroup v2, no group policy
//! exists, so cgroup v1 memory accounting and a system without cgroup v2
//! pass.

use std::{
    fs::File,
    io::{self, BufRead, BufReader, Read},
    path::{Path, PathBuf},
};

use thiserror::Error;

/// Where the running process's cgroup memberships are listed.
const LIVE_MEMBERSHIP: &str = "/proc/self/cgroup";
/// Where a cgroup v2 hierarchy is mounted, unified first, then the hybrid
/// layout's `unified` mount.
const LIVE_MOUNTS: [&str; 2] = ["/sys/fs/cgroup", "/sys/fs/cgroup/unified"];
/// The most the check reads of the membership list, `cgroup.controllers`,
/// or `memory.oom.group`. Each is far smaller on any real system.
const CONTROL_FILE_BYTES: u64 = 64 * 1024;
/// The longest `cgroup.procs` line the check accepts. A process ID has at
/// most 10 digits.
const PROCS_LINE_BYTES: u64 = 32;

/// The cgroup files the check reads, and the process it checks.
#[derive(Debug)]
pub(super) struct CgroupView {
    /// The membership list, `/proc/self/cgroup` in production.
    pub(super) membership: PathBuf,
    /// Candidate cgroup v2 mounts, tried in order.
    pub(super) mounts: Vec<PathBuf>,
    /// The process that must appear in its own cgroup's `cgroup.procs`.
    pub(super) process: u32,
}

impl CgroupView {
    /// The running process, through the standard mounts.
    pub(super) fn live() -> Self {
        Self {
            membership: PathBuf::from(LIVE_MEMBERSHIP),
            mounts: LIVE_MOUNTS.iter().map(PathBuf::from).collect(),
            process: rustix::process::getpid()
                .as_raw_nonzero()
                .get()
                .unsigned_abs(),
        }
    }
}

/// The worker's visible cgroups set, or may set, an out-of-memory group
/// policy.
#[derive(Debug, Error)]
pub(super) enum GroupKillRefusal {
    #[error(
        "cgroup {0} sets memory.oom.group to 1, so an out-of-memory kill of the inspection worker \
         could also kill this command; the command refuses any group policy it can see, \
         whichever limit would trigger it, so run it where neither its cgroup nor a visible \
         ancestor sets memory.oom.group"
    )]
    GroupKill(String),
    #[error(
        "cannot tell whether the inspection worker's cgroups set an out-of-memory group policy, \
         so the command refuses to read the store: {0}"
    )]
    Indeterminate(String),
}

/// Refuses when the process in `view` sits in, or below, a visible cgroup
/// that sets an out-of-memory group policy, or when that cannot be
/// determined.
pub(super) fn refuse_group_kill(view: &CgroupView) -> Result<(), GroupKillRefusal> {
    let membership = read(&view.membership)?;
    let Some(components) = unified_path(&membership)? else {
        return Ok(());
    };
    let cgroup = shown(&components);
    let leaf = |mount: &PathBuf| {
        components
            .iter()
            .fold(mount.clone(), |path, part| path.join(part))
    };
    let mount = view
        .mounts
        .iter()
        .find(|mount| lists_process(&leaf(mount), view.process))
        .ok_or_else(|| {
            GroupKillRefusal::Indeterminate(format!(
                "cgroup {cgroup} is not visible with the worker in it under {}",
                view.mounts
                    .iter()
                    .map(|mount| mount.display().to_string())
                    .collect::<Vec<_>>()
                    .join(" or ")
            ))
        })?;
    for depth in (0..=components.len()).rev() {
        let level = &components[..depth];
        let directory = level
            .iter()
            .fold(mount.clone(), |path, part| path.join(part));
        check_level(&directory, &shown(level), depth == 0)?;
    }
    // A move between cgroups during the walk could leave the checked
    // hierarchy behind.
    if read(&view.membership)? != membership {
        return Err(GroupKillRefusal::Indeterminate(
            "the worker moved to another cgroup while it was checked".to_owned(),
        ));
    }
    Ok(())
}

/// The components of the cgroup v2 path in `membership`.
///
/// `None` means no cgroup v2 memory controller can apply: the memory
/// controller is bound to a cgroup v1 hierarchy, or the system has no
/// cgroup v2 hierarchy.
fn unified_path(membership: &str) -> Result<Option<Vec<String>>, GroupKillRefusal> {
    let mut unified = None;
    for line in membership.lines().filter(|line| !line.is_empty()) {
        let mut fields = line.splitn(3, ':');
        let (Some(hierarchy), Some(controllers), Some(path)) =
            (fields.next(), fields.next(), fields.next())
        else {
            return Err(GroupKillRefusal::Indeterminate(format!(
                "the cgroup membership line {line:?} is malformed"
            )));
        };
        if hierarchy == "0" && controllers.is_empty() {
            unified = Some(path);
        } else if controllers
            .split(',')
            .any(|controller| controller == "memory")
        {
            return Ok(None);
        }
    }
    let Some(path) = unified else {
        return Ok(None);
    };
    // The kernel prints a cgroup outside the reader's namespace with `..`.
    let Some(relative) = path.strip_prefix('/') else {
        return Err(outside(path));
    };
    if relative.is_empty() {
        return Ok(Some(Vec::new()));
    }
    let components: Vec<String> = relative.split('/').map(str::to_owned).collect();
    if components
        .iter()
        .any(|part| part.is_empty() || part == "." || part == "..")
    {
        return Err(outside(path));
    }
    Ok(Some(components))
}

fn outside(path: &str) -> GroupKillRefusal {
    GroupKillRefusal::Indeterminate(format!(
        "the worker's cgroup {path:?} is outside the visible cgroup hierarchy"
    ))
}

/// Whether `directory`'s `cgroup.procs` lists `process`, which shows that
/// the mount presents the worker's own cgroup.
///
/// The file can list every process in a large cgroup, so it is read a line
/// at a time into one bounded buffer. An unreadable file or an overlong
/// line counts as not listing the process.
fn lists_process(directory: &Path, process: u32) -> bool {
    let Ok(file) = File::open(directory.join("cgroup.procs")) else {
        return false;
    };
    let mut reader = BufReader::new(file);
    let mut line = Vec::new();
    loop {
        line.clear();
        let Ok(length) = (&mut reader)
            .take(PROCS_LINE_BYTES)
            .read_until(b'\n', &mut line)
        else {
            return false;
        };
        if length == 0 {
            return false;
        }
        if !line.ends_with(b"\n") && u64::try_from(length).is_ok_and(|n| n >= PROCS_LINE_BYTES) {
            return false;
        }
        let listed = std::str::from_utf8(&line)
            .ok()
            .and_then(|text| text.trim().parse::<u32>().ok());
        if listed == Some(process) {
            return true;
        }
    }
}

/// Refuses when the cgroup at `directory` kills as a group or its setting
/// cannot be read.
///
/// The memory controller's files appear in a cgroup whose
/// `cgroup.controllers` lists `memory`, except in the hierarchy's root,
/// which has no `memory.oom.group`. A cgroup namespace's root is not the
/// hierarchy's root and has the file.
fn check_level(directory: &Path, cgroup: &str, mount_root: bool) -> Result<(), GroupKillRefusal> {
    let controllers = read_capped(&directory.join("cgroup.controllers")).map_err(|error| {
        GroupKillRefusal::Indeterminate(format!(
            "cannot read cgroup.controllers of cgroup {cgroup}: {error}"
        ))
    })?;
    let memory = controllers
        .split_ascii_whitespace()
        .any(|controller| controller == "memory");
    match read_capped(&directory.join("memory.oom.group")) {
        Ok(setting) => match setting.trim() {
            "0" => Ok(()),
            "1" => Err(GroupKillRefusal::GroupKill(cgroup.to_owned())),
            other => Err(GroupKillRefusal::Indeterminate(format!(
                "memory.oom.group of cgroup {cgroup} reads {other:?}"
            ))),
        },
        Err(error) if error.kind() == io::ErrorKind::NotFound && (!memory || mount_root) => Ok(()),
        Err(error) => Err(GroupKillRefusal::Indeterminate(format!(
            "cannot read memory.oom.group of cgroup {cgroup}: {error}"
        ))),
    }
}

fn read(path: &Path) -> Result<String, GroupKillRefusal> {
    read_capped(path).map_err(|error| {
        GroupKillRefusal::Indeterminate(format!("cannot read {}: {error}", path.display()))
    })
}

/// Reads a control file of at most [`CONTROL_FILE_BYTES`].
fn read_capped(path: &Path) -> io::Result<String> {
    let mut contents = String::new();
    File::open(path)?
        .take(CONTROL_FILE_BYTES + 1)
        .read_to_string(&mut contents)?;
    if !u64::try_from(contents.len()).is_ok_and(|length| length <= CONTROL_FILE_BYTES) {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            format!("longer than {CONTROL_FILE_BYTES} bytes"),
        ));
    }
    Ok(contents)
}

/// A cgroup path as the kernel prints it.
fn shown(components: &[String]) -> String {
    format!("/{}", components.join("/"))
}

#[cfg(test)]
mod tests;
