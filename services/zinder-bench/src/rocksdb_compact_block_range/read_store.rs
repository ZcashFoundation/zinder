//! Common admission and report provenance for READY secondaries.

use std::{
    fs,
    path::{Path, PathBuf},
    time::Instant,
};

use clap::Args;
use serde::Serialize;
use zinder_bench::{
    BenchError, fixture::FixtureManifest, range_streaming::RANGE_STREAMING_NO_EVICTION,
};
use zinder_core::NetworkUpgradeActivations;
use zinder_store::{
    CanonicalReorgPolicy, CanonicalStoreReadyEvidence, RawBlobRetention, RocksDbCanonicalSecondary,
    RocksDbIoMode, RocksDbResourceBudget, RocksDbStatisticsLevel,
};

use crate::build_provenance::BuildProvenance;

#[derive(Args)]
pub(crate) struct ReadStoreArgs {
    /// Directory containing the fixture manifest used to construct the store.
    #[arg(long)]
    fixture: PathBuf,
    /// Existing READY canonical primary store.
    #[arg(long)]
    canonical_store: PathBuf,
    /// Absent directory for disposable secondaries, outside the primary.
    #[arg(long)]
    secondary_root: PathBuf,
    /// Exact source revision of the measured binary.
    #[arg(long)]
    pub(crate) software_revision: String,
    /// Persisted canonical replacement depth.
    #[arg(long, default_value_t = zinder_store::DEFAULT_REORG_WINDOW_BLOCKS)]
    supported_reorg_depth: u32,
    /// Raw-blob retention persisted in the canonical store.
    #[arg(long, default_value = "none", value_parser = crate::rocksdb_wallet_rebuild::parse_raw_blob_retention)]
    raw_blob_retention: RawBlobRetention,
    /// Collect engine statistics at off, tickers, or full (including histograms).
    #[arg(long, default_value = "tickers", value_parser = parse_statistics_level)]
    rocksdb_statistics_level: RocksDbStatisticsLevel,
    /// I/O mode of the canonical secondary: `direct` tries direct reads, as
    /// production does, and falls back to buffered reads when the filesystem
    /// rejects them; `buffered` skips the direct attempt.
    #[arg(
        long = "canonical-io-mode",
        default_value = "direct",
        value_parser = parse_io_mode
    )]
    canonical_io_mode: RocksDbIoMode,
    /// Write JSON to a new file outside the primary instead of stdout.
    #[arg(long)]
    pub(crate) report: Option<PathBuf>,
}

fn parse_io_mode(text: &str) -> Result<RocksDbIoMode, String> {
    match text {
        "direct" => Ok(RocksDbIoMode::Direct),
        "buffered" => Ok(RocksDbIoMode::Buffered),
        _ => Err("expected direct or buffered".to_owned()),
    }
}

fn parse_statistics_level(text: &str) -> Result<RocksDbStatisticsLevel, String> {
    RocksDbStatisticsLevel::parse(text).ok_or_else(|| "expected off, tickers, or full".to_owned())
}

pub(crate) struct ReadStore {
    pub(crate) primary: PathBuf,
    pub(crate) secondary_root: PathBuf,
    pub(crate) activations: NetworkUpgradeActivations,
    pub(crate) raw_blob_retention: RawBlobRetention,
    pub(crate) reorg_policy: CanonicalReorgPolicy,
    pub(crate) budget: RocksDbResourceBudget,
}

#[derive(Serialize)]
pub(crate) struct ReadEnvironment {
    software_revision: String,
    fixture_manifest_digest_sha256: String,
    canonical_store: PathBuf,
    build: BuildProvenance,
    host_cpu_model: Option<String>,
    statistics_level: &'static str,
    preferred_io_mode: &'static str,
    page_cache_eviction: &'static str,
    block_cache_bytes: u64,
}

impl ReadStoreArgs {
    pub(crate) fn prepare(&self) -> Result<(ReadStore, ReadEnvironment), BenchError> {
        if self.software_revision.trim().is_empty() {
            return Err(BenchError::invalid_argument(
                "--software-revision must not be empty",
            ));
        }
        let manifest = FixtureManifest::read(&self.fixture)?;
        let primary = fs::canonicalize(&self.canonical_store)
            .map_err(|source| BenchError::io(&self.canonical_store, source))?;
        let secondary_root = output_path(&self.secondary_root, &primary)?;
        if let Some(report) = &self.report {
            output_path(report, &primary)?;
        }
        let store = ReadStore {
            primary: primary.clone(),
            secondary_root,
            activations: manifest.activations_typed()?,
            raw_blob_retention: self.raw_blob_retention,
            reorg_policy: CanonicalReorgPolicy::new(self.supported_reorg_depth)?,
            budget: RocksDbResourceBudget {
                statistics_level: self.rocksdb_statistics_level,
                preferred_io_mode: self.canonical_io_mode,
                ..RocksDbResourceBudget::canonical_reader_defaults()
            },
        };
        let environment = ReadEnvironment {
            software_revision: self.software_revision.clone(),
            fixture_manifest_digest_sha256: manifest.digest_sha256()?,
            canonical_store: primary,
            build: BuildProvenance::of_this_binary(),
            host_cpu_model: fs::read_to_string("/proc/cpuinfo")
                .ok()
                .and_then(|cpuinfo| {
                    cpuinfo
                        .lines()
                        .filter_map(|line| line.split_once(':'))
                        .find(|(key, _)| key.trim() == "model name")
                        .map(|(_, model)| model.trim().to_owned())
                }),
            statistics_level: self.rocksdb_statistics_level.as_str(),
            preferred_io_mode: self.canonical_io_mode.as_str(),
            page_cache_eviction: RANGE_STREAMING_NO_EVICTION,
            block_cache_bytes: store.budget.block_cache_bytes,
        };
        fs::create_dir(&store.secondary_root)
            .map_err(|source| BenchError::io(&store.secondary_root, source))?;
        Ok((store, environment))
    }
}

impl ReadEnvironment {
    #[cfg(test)]
    pub(super) fn for_test(canonical_store: PathBuf, block_cache_bytes: u64) -> Self {
        Self {
            software_revision: "test-rev".to_owned(),
            fixture_manifest_digest_sha256: "0".repeat(64),
            canonical_store,
            build: BuildProvenance::of_this_binary(),
            host_cpu_model: None,
            statistics_level: RocksDbStatisticsLevel::Tickers.as_str(),
            preferred_io_mode: RocksDbIoMode::Buffered.as_str(),
            page_cache_eviction: RANGE_STREAMING_NO_EVICTION,
            block_cache_bytes,
        }
    }
}

fn output_path(path: &Path, primary: &Path) -> Result<PathBuf, BenchError> {
    let name = path
        .file_name()
        .ok_or_else(|| BenchError::invalid_argument("output path lacks a file name"))?;
    let parent = path
        .parent()
        .filter(|path| !path.as_os_str().is_empty())
        .unwrap_or_else(|| Path::new("."));
    let resolved = fs::canonicalize(parent)
        .map_err(|source| BenchError::io(parent, source))?
        .join(name);
    if resolved.starts_with(primary) || primary.starts_with(&resolved) {
        return Err(BenchError::invalid_argument(
            "secondary and report paths must be disjoint from --canonical-store",
        ));
    }
    Ok(resolved)
}

impl ReadStore {
    pub(crate) fn open(
        &self,
        name: &str,
        fence: Option<&CanonicalStoreReadyEvidence>,
    ) -> Result<(RocksDbCanonicalSecondary, f64), BenchError> {
        let start = Instant::now();
        let secondary = RocksDbCanonicalSecondary::open_ready(
            &self.primary,
            self.secondary_root.join(name),
            &self.activations,
            zinder_store::CanonicalStoreRequirements::for_blob_retention(self.raw_blob_retention),
            self.reorg_policy,
            self.budget,
        )?;
        let seconds = start.elapsed().as_secs_f64();
        if fence.is_some_and(|expected| *expected != secondary.ready_evidence()) {
            return Err(BenchError::report_format(
                "canonical READY fence changed between measurements",
            ));
        }
        Ok((secondary, seconds))
    }
}

#[derive(Serialize)]
pub(crate) struct ReadyFenceSummary {
    first_retained_height: u32,
    visible_tip_height: u32,
    visible_tip_hash_hex: String,
    visible_epoch_id: u64,
    visible_event_sequence: u64,
    settled_tip_height: u32,
    settled_tip_hash_hex: String,
    visible_sequence_digest_sha256: String,
}

impl From<CanonicalStoreReadyEvidence> for ReadyFenceSummary {
    fn from(ready: CanonicalStoreReadyEvidence) -> Self {
        let settled = ready.sequence_checkpoint.through();
        Self {
            first_retained_height: ready.first_retained_block.height.value(),
            visible_tip_height: ready.visible_tip.height.value(),
            visible_tip_hash_hex: hex::encode(ready.visible_tip.hash.as_bytes()),
            visible_epoch_id: ready.visible_epoch.value(),
            visible_event_sequence: ready.visible_event_sequence,
            settled_tip_height: settled.height.value(),
            settled_tip_hash_hex: hex::encode(settled.hash.as_bytes()),
            visible_sequence_digest_sha256: hex::encode(ready.visible_sequence_digest),
        }
    }
}

#[cfg(test)]
mod tests {
    use std::fs;

    use super::output_path;

    #[test]
    fn outputs_cannot_be_created_beneath_a_primary() -> Result<(), Box<dyn std::error::Error>> {
        let root = tempfile::tempdir()?;
        let primary = root.path().join("primary");
        fs::create_dir(&primary)?;
        let primary = fs::canonicalize(primary)?;
        assert!(output_path(&primary.join("secondary"), &primary).is_err());
        assert!(output_path(&primary.join("report.json"), &primary).is_err());
        assert!(output_path(&root.path().join("secondary"), &primary).is_ok());
        #[cfg(unix)]
        {
            let alias = root.path().join("alias");
            std::os::unix::fs::symlink(&primary, &alias)?;
            assert!(output_path(&alias.join("report.json"), &primary).is_err());
        }
        Ok(())
    }
}
