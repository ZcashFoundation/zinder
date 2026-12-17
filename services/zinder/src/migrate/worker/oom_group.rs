//! Refuses to read a store when an out-of-memory kill of the worker would
//! also kill the command that started it.
//!
//! The worker's `oom_score_adj` of 1000 only biases which process the
//! kernel's out-of-memory killer chooses. Linux cgroup v2 can widen that
//! choice: when the cgroup of the chosen process, or an ancestor up to the
//! cgroup whose limit ran out, sets `memory.oom.group` to 1, the kernel kills
//! every process in the highest such cgroup together. The worker shares its
//! cgroup with the command, so a group kill ends both, whichever cgroup
//! carries the setting and whichever carries the `memory.max` that ran out.
//!
//! Before it opens the store, the worker therefore reads `memory.oom.group`
//! in its own cgroup and in every ancestor visible through the cgroup v2
//! mount, and refuses when any of them is 1. It refuses too when it cannot
//! tell: its cgroup is not visible with the worker in it, the path leaves
//! the visible hierarchy, a cgroup with the memory controller lacks the
//! file, or a file cannot be read or holds anything but 0 or 1. It creates
//! no cgroup and changes none.
//!
//! The check sees only what the mount shows. Ancestors above a cgroup
//! namespace's root are hidden, so a group kill configured there is not
//! refused, and a setting written after the check takes effect without one.
//! Without the memory controller on cgroup v2, no group kill exists, so
//! cgroup v1 memory accounting and a system without cgroup v2 pass.

use std::{
    fs, io,
    path::{Path, PathBuf},
};

use thiserror::Error;

/// Where the running process's cgroup memberships are listed.
const LIVE_MEMBERSHIP: &str = "/proc/self/cgroup";
/// Where a cgroup v2 hierarchy is mounted, unified first, then the hybrid
/// layout's `unified` mount.
const LIVE_MOUNTS: [&str; 2] = ["/sys/fs/cgroup", "/sys/fs/cgroup/unified"];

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

/// An out-of-memory kill of the worker could also kill its parent.
#[derive(Debug, Error)]
pub(super) enum GroupKillRefusal {
    #[error(
        "cgroup {0} sets memory.oom.group to 1, so an out-of-memory kill of the inspection worker \
         would also kill this command and every other process in that cgroup; run the command \
         where neither its cgroup nor any ancestor sets memory.oom.group"
    )]
    GroupKill(String),
    #[error(
        "cannot tell whether an out-of-memory kill of the inspection worker would also kill \
         this command: {0}"
    )]
    Indeterminate(String),
}

/// Refuses when the process in `view` sits in, or below, a cgroup that
/// kills as a group, or when that cannot be determined.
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
fn lists_process(directory: &Path, process: u32) -> bool {
    fs::read_to_string(directory.join("cgroup.procs")).is_ok_and(|procs| {
        procs
            .lines()
            .any(|line| line.trim().parse::<u32>().ok() == Some(process))
    })
}

/// Refuses when the cgroup at `directory` kills as a group or its setting
/// cannot be read.
///
/// The memory controller's files appear in a cgroup whose
/// `cgroup.controllers` lists `memory`, except in the hierarchy's root,
/// which has no `memory.oom.group`. A cgroup namespace's root is not the
/// hierarchy's root and has the file.
fn check_level(directory: &Path, cgroup: &str, mount_root: bool) -> Result<(), GroupKillRefusal> {
    let controllers =
        fs::read_to_string(directory.join("cgroup.controllers")).map_err(|error| {
            GroupKillRefusal::Indeterminate(format!(
                "cannot read cgroup.controllers of cgroup {cgroup}: {error}"
            ))
        })?;
    let memory = controllers
        .split_ascii_whitespace()
        .any(|controller| controller == "memory");
    match fs::read_to_string(directory.join("memory.oom.group")) {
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
    fs::read_to_string(path).map_err(|error| {
        GroupKillRefusal::Indeterminate(format!("cannot read {}: {error}", path.display()))
    })
}

/// A cgroup path as the kernel prints it.
fn shown(components: &[String]) -> String {
    format!("/{}", components.join("/"))
}

#[cfg(test)]
mod tests;
