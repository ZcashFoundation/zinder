//! Process and cgroup memory samples for runtimes that throttle their own work.
//!
//! A runtime that runs rebuildable background work, such as materialized-view
//! replay, samples memory cheaply and lossily so that work can back off before
//! it competes with the writers that share its container.

use std::{
    fs,
    path::{Path, PathBuf},
};

use crate::ProcessMemory;

const CGROUP_ROOT: &str = "/sys/fs/cgroup";
const PROC_SELF_CGROUP: &str = "/proc/self/cgroup";

/// Point-in-time process and cgroup v2 memory sample.
///
/// Every field is absent when its source is unreadable, such as outside a
/// cgroup v2 hierarchy or on a platform without `/proc`.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
#[allow(
    clippy::struct_field_names,
    reason = "the byte suffix keeps memory metric units explicit at every call site"
)]
pub struct RuntimeMemorySnapshot {
    /// Memory charged to the process's cgroup (`memory.current`).
    pub cgroup_current_bytes: Option<u64>,
    /// Hard cgroup limit (`memory.max`), absent when unlimited.
    pub cgroup_max_bytes: Option<u64>,
    /// Soft cgroup throttle (`memory.high`), absent when unlimited.
    pub cgroup_high_bytes: Option<u64>,
    /// Swap charged to the cgroup (`memory.swap.current`).
    pub cgroup_swap_current_bytes: Option<u64>,
    /// Anonymous memory charged to the cgroup (`anon` in `memory.stat`).
    pub cgroup_anon_bytes: Option<u64>,
    /// File-backed page cache charged to the cgroup (`file` in `memory.stat`).
    pub cgroup_file_bytes: Option<u64>,
    /// Inactive file cache, the part the kernel reclaims first.
    pub cgroup_inactive_file_bytes: Option<u64>,
    /// Active file cache.
    pub cgroup_active_file_bytes: Option<u64>,
    /// Kernel memory charged to the cgroup.
    pub cgroup_kernel_bytes: Option<u64>,
    /// Slab memory charged to the cgroup.
    pub cgroup_slab_bytes: Option<u64>,
    /// Process resident set size (`VmRSS`).
    pub process_rss_bytes: Option<u64>,
    /// Process anonymous resident memory (`RssAnon`).
    pub process_rss_anon_bytes: Option<u64>,
}

impl RuntimeMemorySnapshot {
    /// Samples the current process and its cgroup.
    #[must_use]
    pub fn sample() -> Self {
        Self::sample_from_paths(
            Path::new(CGROUP_ROOT),
            Path::new(PROC_SELF_CGROUP),
            ProcessMemory::sample(),
        )
    }

    fn sample_from_paths(cgroup_root: &Path, proc_cgroup: &Path, process: ProcessMemory) -> Self {
        let cgroup_dir = cgroup_v2_dir(cgroup_root, proc_cgroup);
        let cgroup_memory_stat = read_cgroup_memory_stat(&cgroup_dir);
        Self {
            cgroup_current_bytes: read_cgroup_u64(&cgroup_dir, "memory.current"),
            cgroup_max_bytes: read_cgroup_u64(&cgroup_dir, "memory.max"),
            cgroup_high_bytes: read_cgroup_u64(&cgroup_dir, "memory.high"),
            cgroup_swap_current_bytes: read_cgroup_u64(&cgroup_dir, "memory.swap.current"),
            cgroup_anon_bytes: cgroup_memory_stat.anon,
            cgroup_file_bytes: cgroup_memory_stat.file,
            cgroup_inactive_file_bytes: cgroup_memory_stat.inactive_file,
            cgroup_active_file_bytes: cgroup_memory_stat.active_file,
            cgroup_kernel_bytes: cgroup_memory_stat.kernel,
            cgroup_slab_bytes: cgroup_memory_stat.slab,
            process_rss_bytes: process.rss_bytes,
            process_rss_anon_bytes: process.rss_anon_bytes,
        }
    }

    /// Returns non-reclaimable memory over the cgroup limit, the ratio that
    /// throttling decisions use.
    #[must_use]
    pub fn pressure_ratio(self) -> Option<f64> {
        let current = self.non_reclaimable_bytes()?;
        let limit = self.container_memory_budget_bytes()?;
        Some(u64_to_f64(current) / u64_to_f64(limit))
    }

    /// Returns all charged memory, including page cache, over the cgroup limit.
    #[must_use]
    pub fn current_pressure_ratio(self) -> Option<f64> {
        let current = self.cgroup_current_bytes?;
        let limit = self.container_memory_budget_bytes()?;
        Some(u64_to_f64(current) / u64_to_f64(limit))
    }

    /// Returns charged memory minus the inactive file cache.
    #[must_use]
    pub fn working_set_bytes(self) -> Option<u64> {
        let current = self.cgroup_current_bytes?;
        Some(current.saturating_sub(self.cgroup_inactive_file_bytes.unwrap_or(0)))
    }

    /// Returns anonymous memory, from the cgroup when known and the process otherwise.
    #[must_use]
    pub fn non_reclaimable_bytes(self) -> Option<u64> {
        self.cgroup_anon_bytes.or(self.process_rss_anon_bytes)
    }

    /// Returns the cgroup budget: `memory.high` when set, else `memory.max`.
    ///
    /// A zero limit counts as absent.
    #[must_use]
    pub fn container_memory_budget_bytes(self) -> Option<u64> {
        let limit = self.cgroup_high_bytes.or(self.cgroup_max_bytes)?;
        if limit == 0 { None } else { Some(limit) }
    }
}

fn cgroup_v2_dir(cgroup_root: &Path, proc_cgroup: &Path) -> PathBuf {
    let Ok(cgroup_text) = fs::read_to_string(proc_cgroup) else {
        return cgroup_root.to_path_buf();
    };
    for line in cgroup_text.lines() {
        let mut parts = line.splitn(3, ':');
        let Some(hierarchy_id) = parts.next() else {
            continue;
        };
        let Some(controllers) = parts.next() else {
            continue;
        };
        let Some(relative_path) = parts.next() else {
            continue;
        };
        if hierarchy_id == "0" && controllers.is_empty() {
            return cgroup_root.join(relative_path.trim_start_matches('/'));
        }
    }
    cgroup_root.to_path_buf()
}

fn read_cgroup_u64(cgroup_dir: &Path, file_name: &str) -> Option<u64> {
    let file_text = fs::read_to_string(cgroup_dir.join(file_name)).ok()?;
    let trimmed = file_text.trim();
    if trimmed == "max" {
        return None;
    }
    trimmed.parse::<u64>().ok()
}

#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
struct CgroupMemoryStat {
    anon: Option<u64>,
    file: Option<u64>,
    inactive_file: Option<u64>,
    active_file: Option<u64>,
    kernel: Option<u64>,
    slab: Option<u64>,
}

fn read_cgroup_memory_stat(cgroup_dir: &Path) -> CgroupMemoryStat {
    let Ok(stat_text) = fs::read_to_string(cgroup_dir.join("memory.stat")) else {
        return CgroupMemoryStat::default();
    };
    let mut stat = CgroupMemoryStat::default();
    for line in stat_text.lines() {
        let mut parts = line.split_whitespace();
        let Some(key) = parts.next() else {
            continue;
        };
        let Some(sample_bytes) = parts
            .next()
            .and_then(|sample_text| sample_text.parse::<u64>().ok())
        else {
            continue;
        };
        match key {
            "anon" => stat.anon = Some(sample_bytes),
            "file" => stat.file = Some(sample_bytes),
            "inactive_file" => stat.inactive_file = Some(sample_bytes),
            "active_file" => stat.active_file = Some(sample_bytes),
            "kernel" => stat.kernel = Some(sample_bytes),
            "slab" => stat.slab = Some(sample_bytes),
            _ => {}
        }
    }
    stat
}

#[allow(
    clippy::cast_precision_loss,
    reason = "Prometheus gauges use f64 samples; runtime memory values are diagnostic magnitudes"
)]
fn u64_to_f64(sample: u64) -> f64 {
    sample as f64
}

#[cfg(test)]
mod tests {
    use std::{error::Error, fs};

    use tempfile::tempdir;

    use super::*;

    #[test]
    fn samples_nested_cgroup_v2_memory_files() -> Result<(), Box<dyn Error>> {
        let tempdir = tempdir()?;
        let cgroup_root = tempdir.path().join("sys-fs-cgroup");
        let service_dir = cgroup_root.join("docker/abc");
        fs::create_dir_all(&service_dir)?;
        fs::write(tempdir.path().join("cgroup"), "0::/docker/abc\n")?;
        fs::write(service_dir.join("memory.current"), "900\n")?;
        fs::write(service_dir.join("memory.max"), "1000\n")?;
        fs::write(service_dir.join("memory.high"), "max\n")?;
        fs::write(service_dir.join("memory.swap.current"), "10\n")?;
        fs::write(
            service_dir.join("memory.stat"),
            "anon 400\nfile 500\ninactive_file 300\nactive_file 200\nkernel 50\nslab 20\n",
        )?;
        let snapshot = RuntimeMemorySnapshot::sample_from_paths(
            &cgroup_root,
            &tempdir.path().join("cgroup"),
            ProcessMemory {
                rss_bytes: Some(42 * 1024),
                rss_anon_bytes: Some(40 * 1024),
            },
        );

        assert_eq!(snapshot.cgroup_current_bytes, Some(900));
        assert_eq!(snapshot.cgroup_max_bytes, Some(1000));
        assert_eq!(snapshot.cgroup_high_bytes, None);
        assert_eq!(snapshot.cgroup_swap_current_bytes, Some(10));
        assert_eq!(snapshot.cgroup_anon_bytes, Some(400));
        assert_eq!(snapshot.cgroup_file_bytes, Some(500));
        assert_eq!(snapshot.cgroup_inactive_file_bytes, Some(300));
        assert_eq!(snapshot.cgroup_active_file_bytes, Some(200));
        assert_eq!(snapshot.cgroup_kernel_bytes, Some(50));
        assert_eq!(snapshot.cgroup_slab_bytes, Some(20));
        assert_eq!(snapshot.working_set_bytes(), Some(600));
        assert_eq!(snapshot.process_rss_bytes, Some(42 * 1024));
        assert_eq!(snapshot.process_rss_anon_bytes, Some(40 * 1024));
        assert_eq!(snapshot.current_pressure_ratio(), Some(0.9));
        assert_eq!(snapshot.pressure_ratio(), Some(0.4));

        Ok(())
    }

    #[test]
    fn pressure_ratio_prefers_cgroup_high_when_set() {
        let snapshot = RuntimeMemorySnapshot {
            cgroup_current_bytes: Some(900),
            cgroup_max_bytes: Some(2000),
            cgroup_high_bytes: Some(1000),
            cgroup_swap_current_bytes: None,
            cgroup_anon_bytes: Some(900),
            cgroup_file_bytes: None,
            cgroup_inactive_file_bytes: None,
            cgroup_active_file_bytes: None,
            cgroup_kernel_bytes: None,
            cgroup_slab_bytes: None,
            process_rss_bytes: None,
            process_rss_anon_bytes: None,
        };

        assert_eq!(snapshot.pressure_ratio(), Some(0.9));
    }

    #[test]
    fn pressure_ratio_ignores_reclaimable_file_cache_when_available() {
        let snapshot = RuntimeMemorySnapshot {
            cgroup_current_bytes: Some(900),
            cgroup_max_bytes: Some(1000),
            cgroup_high_bytes: None,
            cgroup_swap_current_bytes: None,
            cgroup_anon_bytes: Some(200),
            cgroup_file_bytes: Some(700),
            cgroup_inactive_file_bytes: Some(500),
            cgroup_active_file_bytes: Some(200),
            cgroup_kernel_bytes: None,
            cgroup_slab_bytes: None,
            process_rss_bytes: None,
            process_rss_anon_bytes: None,
        };

        assert_eq!(snapshot.working_set_bytes(), Some(400));
        assert_eq!(snapshot.current_pressure_ratio(), Some(0.9));
        assert_eq!(snapshot.pressure_ratio(), Some(0.2));
    }

    #[test]
    fn pressure_ratio_falls_back_to_process_rss_anon() {
        let snapshot = RuntimeMemorySnapshot {
            cgroup_current_bytes: Some(900),
            cgroup_max_bytes: Some(1000),
            cgroup_high_bytes: None,
            cgroup_swap_current_bytes: None,
            cgroup_anon_bytes: None,
            cgroup_file_bytes: Some(700),
            cgroup_inactive_file_bytes: Some(500),
            cgroup_active_file_bytes: Some(200),
            cgroup_kernel_bytes: None,
            cgroup_slab_bytes: None,
            process_rss_bytes: Some(900),
            process_rss_anon_bytes: Some(250),
        };

        assert_eq!(snapshot.pressure_ratio(), Some(0.25));
    }

    #[test]
    fn container_budget_prefers_high_over_max() {
        let snapshot = RuntimeMemorySnapshot {
            cgroup_max_bytes: Some(24 * 1024 * 1024 * 1024),
            cgroup_high_bytes: Some(20 * 1024 * 1024 * 1024),
            ..RuntimeMemorySnapshot::default()
        };
        assert_eq!(
            snapshot.container_memory_budget_bytes(),
            Some(20 * 1024 * 1024 * 1024),
            "memory.high is the soft throttle Zinder should stay under"
        );
    }

    #[test]
    fn container_budget_falls_back_to_max_when_high_unset() {
        let snapshot = RuntimeMemorySnapshot {
            cgroup_max_bytes: Some(24 * 1024 * 1024 * 1024),
            cgroup_high_bytes: None,
            ..RuntimeMemorySnapshot::default()
        };
        assert_eq!(
            snapshot.container_memory_budget_bytes(),
            Some(24 * 1024 * 1024 * 1024),
        );
    }

    #[test]
    fn container_budget_is_none_when_cgroup_absent() {
        let snapshot = RuntimeMemorySnapshot::default();
        assert_eq!(snapshot.container_memory_budget_bytes(), None);
    }

    #[test]
    fn container_budget_treats_zero_limit_as_absent() {
        let snapshot = RuntimeMemorySnapshot {
            cgroup_max_bytes: Some(0),
            cgroup_high_bytes: None,
            ..RuntimeMemorySnapshot::default()
        };
        assert_eq!(snapshot.container_memory_budget_bytes(), None);
    }
}
