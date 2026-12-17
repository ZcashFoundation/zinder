//! The group-kill check on synthetic cgroup v2 hierarchies.
//!
//! Each hierarchy is a temporary directory laid out as the kernel presents
//! a cgroup v2 mount: `cgroup.controllers` in every cgroup, the memory
//! controller's files where it is enabled, and the process listed in its own
//! cgroup's `cgroup.procs`. Nothing touches a real cgroup.

use std::{
    fs,
    path::{Path, PathBuf},
};

use tempfile::TempDir;

use super::{CgroupView, GroupKillRefusal, refuse_group_kill};

type TestResult = Result<(), Box<dyn std::error::Error>>;

const PROCESS: u32 = 4242;
const MIB: u64 = 1 << 20;

/// A synthetic cgroup v2 mount and membership file.
struct Hierarchy {
    root: TempDir,
}

impl Hierarchy {
    /// A mount whose root is the hierarchy's root: it lists the memory
    /// controller but has no `memory.oom.group`.
    fn new() -> Result<Self, std::io::Error> {
        let hierarchy = Self {
            root: tempfile::tempdir()?,
        };
        fs::create_dir_all(hierarchy.mount())?;
        fs::write(
            hierarchy.mount().join("cgroup.controllers"),
            "cpu io memory pids\n",
        )?;
        Ok(hierarchy)
    }

    fn mount(&self) -> PathBuf {
        self.root.path().join("sys-fs-cgroup")
    }

    fn membership(&self) -> PathBuf {
        self.root.path().join("proc-self-cgroup")
    }

    /// Adds a cgroup at `path` with the memory controller enabled and
    /// `memory.oom.group` set to `group`.
    fn memory_cgroup(&self, path: &str, group: &str) -> Result<PathBuf, std::io::Error> {
        let directory = self.cgroup(path, "cpu memory pids")?;
        fs::write(directory.join("memory.oom.group"), format!("{group}\n"))?;
        fs::write(directory.join("memory.max"), "max\n")?;
        Ok(directory)
    }

    /// Adds a cgroup at `path` whose parent enables `controllers`.
    fn cgroup(&self, path: &str, controllers: &str) -> Result<PathBuf, std::io::Error> {
        let directory = self.mount().join(path);
        fs::create_dir_all(&directory)?;
        fs::write(
            directory.join("cgroup.controllers"),
            format!("{controllers}\n"),
        )?;
        Ok(directory)
    }

    /// Places the process in the cgroup at `path`, relative to the mount.
    fn join(&self, path: &str) -> Result<(), std::io::Error> {
        fs::write(self.membership(), format!("0::/{path}\n"))?;
        fs::write(
            self.mount().join(path).join("cgroup.procs"),
            format!("1\n{PROCESS}\n"),
        )
    }

    fn view(&self) -> CgroupView {
        CgroupView {
            membership: self.membership(),
            mounts: vec![self.mount()],
            process: PROCESS,
        }
    }

    fn check(&self) -> Result<(), GroupKillRefusal> {
        refuse_group_kill(&self.view())
    }
}

/// A systemd-like hierarchy, `system.slice/zinder.service`, with every
/// `memory.oom.group` at 0.
fn ordinary() -> Result<Hierarchy, std::io::Error> {
    let hierarchy = Hierarchy::new()?;
    hierarchy.memory_cgroup("system.slice", "0")?;
    hierarchy.memory_cgroup("system.slice/zinder.service", "0")?;
    hierarchy.join("system.slice/zinder.service")?;
    Ok(hierarchy)
}

fn set(directory: &Path, file: &str, contents: &str) -> Result<(), std::io::Error> {
    fs::write(directory.join(file), format!("{contents}\n"))
}

fn group_kill(outcome: Result<(), GroupKillRefusal>) -> Option<String> {
    match outcome {
        Err(GroupKillRefusal::GroupKill(cgroup)) => Some(cgroup),
        Ok(()) | Err(GroupKillRefusal::Indeterminate(_)) => None,
    }
}

fn indeterminate(outcome: Result<(), GroupKillRefusal>) -> Option<String> {
    match outcome {
        Err(GroupKillRefusal::Indeterminate(reason)) => Some(reason),
        Ok(()) | Err(GroupKillRefusal::GroupKill(_)) => None,
    }
}

#[test]
fn ordinary_hierarchy_without_group_kill_is_accepted() -> TestResult {
    let hierarchy = ordinary()?;
    // A finite limit alone shows no group policy, so nothing is refused.
    set(
        &hierarchy.mount().join("system.slice"),
        "memory.max",
        &(512 * MIB).to_string(),
    )?;
    hierarchy.check()?;
    Ok(())
}

#[test]
fn ancestor_group_kill_is_refused_even_under_a_lower_leaf_limit() -> TestResult {
    let hierarchy = ordinary()?;
    let slice = hierarchy.mount().join("system.slice");
    let service = slice.join("zinder.service");
    set(&slice, "memory.oom.group", "1")?;
    set(&slice, "memory.max", &(1024 * MIB).to_string())?;
    // When the leaf's lower limit runs out, the leaf is the out-of-memory
    // domain and the slice's setting does not apply; a slice-level or
    // system-wide shortage would apply it. The check cannot know which limit
    // runs out first, so it refuses any visible setting.
    set(&service, "memory.max", &(256 * MIB).to_string())?;
    assert_eq!(
        group_kill(hierarchy.check()).as_deref(),
        Some("/system.slice")
    );
    Ok(())
}

#[test]
fn leaf_group_kill_is_refused_under_an_ancestor_limit() -> TestResult {
    let hierarchy = ordinary()?;
    let slice = hierarchy.mount().join("system.slice");
    set(&slice, "memory.max", &(256 * MIB).to_string())?;
    set(&slice.join("zinder.service"), "memory.oom.group", "1")?;
    assert_eq!(
        group_kill(hierarchy.check()).as_deref(),
        Some("/system.slice/zinder.service")
    );
    Ok(())
}

#[test]
fn namespace_root_group_kill_is_refused() -> TestResult {
    // In a container with its own cgroup namespace the mount's root is the
    // container's cgroup, which has the memory controller's files.
    let hierarchy = Hierarchy::new()?;
    let mount = hierarchy.mount();
    set(&mount, "memory.oom.group", "1")?;
    hierarchy.join("")?;
    assert_eq!(group_kill(hierarchy.check()).as_deref(), Some("/"));
    Ok(())
}

#[test]
fn namespace_root_without_group_kill_is_accepted_without_seeing_hidden_ancestors() -> TestResult {
    let hierarchy = Hierarchy::new()?;
    let mount = hierarchy.mount();
    set(&mount, "memory.oom.group", "0")?;
    hierarchy.join("")?;
    // The host's ancestors of the namespace root are not mounted, so a
    // group kill configured there cannot be seen or refused.
    let hidden_ancestor = hierarchy.root.path().join("memory.oom.group");
    set(hierarchy.root.path(), "memory.oom.group", "1")?;
    hierarchy.check()?;
    assert!(hidden_ancestor.exists());
    Ok(())
}

#[test]
fn cgroups_without_the_memory_controller_are_accepted() -> TestResult {
    let hierarchy = Hierarchy::new()?;
    hierarchy.cgroup("init.scope", "cpu pids")?;
    hierarchy.join("init.scope")?;
    hierarchy.check()?;
    Ok(())
}

#[test]
fn memory_on_cgroup_v1_is_accepted_without_a_unified_mount() -> TestResult {
    let hierarchy = Hierarchy::new()?;
    fs::write(
        hierarchy.membership(),
        "12:pids:/user.slice\n4:cpu,cpuacct,memory:/user.slice\n1:name=systemd:/user.slice\n0::/user.slice\n",
    )?;
    let view = CgroupView {
        membership: hierarchy.membership(),
        mounts: vec![hierarchy.root.path().join("not-mounted")],
        process: PROCESS,
    };
    refuse_group_kill(&view)?;
    // Without any cgroup v2 hierarchy no group kill exists either.
    fs::write(hierarchy.membership(), "4:memory:/user.slice\n")?;
    refuse_group_kill(&view)?;
    fs::write(hierarchy.membership(), "1:name=systemd:/user.slice\n")?;
    refuse_group_kill(&view)?;
    Ok(())
}

#[test]
fn hybrid_unified_mount_is_found_by_membership() -> TestResult {
    let hierarchy = ordinary()?;
    let view = CgroupView {
        membership: hierarchy.membership(),
        mounts: vec![hierarchy.root.path().join("v1-tmpfs"), hierarchy.mount()],
        process: PROCESS,
    };
    fs::create_dir_all(
        hierarchy
            .root
            .path()
            .join("v1-tmpfs/system.slice/zinder.service"),
    )?;
    refuse_group_kill(&view)?;
    set(
        &hierarchy.mount().join("system.slice"),
        "memory.oom.group",
        "1",
    )?;
    assert_eq!(
        group_kill(refuse_group_kill(&view)).as_deref(),
        Some("/system.slice")
    );
    Ok(())
}

#[test]
fn a_cgroup_that_does_not_list_the_process_is_indeterminate() -> TestResult {
    // A mount from another cgroup namespace can show a cgroup with the same
    // name that is not the worker's.
    let hierarchy = ordinary()?;
    fs::write(
        hierarchy
            .mount()
            .join("system.slice/zinder.service/cgroup.procs"),
        "1\n",
    )?;
    let reason = indeterminate(hierarchy.check()).ok_or("not refused")?;
    assert!(
        reason.contains("not visible with the worker in it"),
        "{reason}"
    );
    // A cgroup that is not mounted at all is refused the same way.
    hierarchy.join("system.slice/zinder.service")?;
    fs::write(hierarchy.membership(), "0::/system.slice/missing.service\n")?;
    assert!(indeterminate(hierarchy.check()).is_some());
    Ok(())
}

#[test]
fn paths_outside_the_visible_hierarchy_are_indeterminate() -> TestResult {
    let hierarchy = ordinary()?;
    for membership in [
        "0::/../../system.slice/zinder.service\n",
        "0::/system.slice/../system.slice/zinder.service\n",
        "0::system.slice/zinder.service\n",
        "0::/system.slice//zinder.service\n",
        "0::\n",
        "0:/system.slice\n",
    ] {
        fs::write(hierarchy.membership(), membership)?;
        assert!(
            indeterminate(hierarchy.check()).is_some(),
            "{membership:?} was not refused"
        );
    }
    Ok(())
}

#[test]
fn unreadable_or_unexpected_controls_are_indeterminate() -> TestResult {
    let hierarchy = ordinary()?;
    let slice = hierarchy.mount().join("system.slice");
    // The memory controller is enabled but its setting is missing.
    fs::remove_file(slice.join("memory.oom.group"))?;
    let reason = indeterminate(hierarchy.check()).ok_or("missing setting accepted")?;
    assert!(
        reason.contains("memory.oom.group of cgroup /system.slice"),
        "{reason}"
    );
    // A setting that is a directory cannot be read.
    fs::create_dir(slice.join("memory.oom.group"))?;
    assert!(indeterminate(hierarchy.check()).is_some());
    fs::remove_dir(slice.join("memory.oom.group"))?;
    for unexpected in ["2", "", "on", "-1"] {
        set(&slice, "memory.oom.group", unexpected)?;
        assert!(
            indeterminate(hierarchy.check()).is_some(),
            "{unexpected:?} was accepted"
        );
    }
    set(&slice, "memory.oom.group", "0")?;
    hierarchy.check()?;
    // Without `cgroup.controllers` the controller's presence is unknown.
    fs::remove_file(slice.join("cgroup.controllers"))?;
    assert!(indeterminate(hierarchy.check()).is_some());
    Ok(())
}

#[test]
fn unreadable_membership_is_indeterminate() -> TestResult {
    let hierarchy = ordinary()?;
    fs::remove_file(hierarchy.membership())?;
    assert!(indeterminate(hierarchy.check()).is_some());
    Ok(())
}

#[test]
fn cgroup_procs_is_read_a_line_at_a_time() -> TestResult {
    let hierarchy = ordinary()?;
    let procs = hierarchy
        .mount()
        .join("system.slice/zinder.service/cgroup.procs");
    // A cgroup with many processes lists the worker anywhere among them.
    let many = (10_000..60_000)
        .chain([PROCESS])
        .map(|pid| pid.to_string())
        .collect::<Vec<_>>()
        .join("\n")
        + "\n";
    fs::write(&procs, &many)?;
    hierarchy.check()?;
    // A final line without a newline still counts.
    fs::write(&procs, format!("1\n{PROCESS}"))?;
    hierarchy.check()?;
    // An overlong line stops the read before the worker's line.
    fs::write(&procs, format!("{}\n{PROCESS}\n", "9".repeat(4096)))?;
    let reason = indeterminate(hierarchy.check()).ok_or("overlong line accepted")?;
    assert!(
        reason.contains("not visible with the worker in it"),
        "{reason}"
    );
    Ok(())
}

#[test]
fn oversized_control_files_are_indeterminate() -> TestResult {
    let hierarchy = ordinary()?;
    let slice = hierarchy.mount().join("system.slice");
    fs::write(slice.join("memory.oom.group"), "0".repeat(128 * 1024))?;
    let reason = indeterminate(hierarchy.check()).ok_or("oversized setting accepted")?;
    assert!(reason.contains("bytes"), "{reason}");
    set(&slice, "memory.oom.group", "0")?;
    hierarchy.check()?;
    Ok(())
}
