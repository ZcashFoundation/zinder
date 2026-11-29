//! Matched build-time and size comparison between the segmented `PostgreSQL`
//! arm and a fixture-fed `RocksDB` lifecycle baseline.
//!
//! Both arms split into a canonical and a wallet part. The canonical parts do
//! the same preparation work; the comparison names any required stage either
//! arm did not run and then withholds the combined build ratio. The wallet
//! parts do not hold the same families, so the wallet ratios are always marked
//! provisional and the combined ratios carry that limitation explicitly.

use serde::Serialize;

use crate::postgres_segmented::PostgresSegmentedRunReport;
use crate::preparation_stages::{
    PreparationStageSeconds, REQUIRED_MATCHED_PREPARATION_STAGES, missing_required_stages,
};

/// Statistic the build-time gate compares.
pub const BUILD_GATE_STATISTIC: &str = "combined-canonical-plus-wallet-seconds";
/// Statistic the size gate compares.
pub const SIZE_GATE_STATISTIC: &str = "combined-relations-plus-retained-wal-bytes";
/// Provisional wallet tables the `PostgreSQL` arm builds.
pub const POSTGRES_WALLET_TABLES: [&str; 2] = ["wallet_utxo", "wallet_address_tx"];
/// `RocksDB` wallet families with no `PostgreSQL` counterpart in the provisional schema.
pub const ROCKSDB_WALLET_FAMILIES_ABSENT_IN_POSTGRES: [&str; 5] = [
    "transparent_address_balance",
    "reorg_undo",
    "block_hash_by_height",
    "utxo_set_commitment",
    "wallet_projection_digest",
];

/// Build timing and stored-set evidence parsed from a fixture-fed lifecycle report.
#[derive(Clone, Debug, Default, PartialEq)]
pub struct RocksDbBuildBaseline {
    /// Canonical construction through canonical cold reopen, in seconds.
    pub canonical_seconds: f64,
    /// Wallet build and final cold reopen, in seconds.
    pub wallet_seconds: f64,
    /// Complete lifecycle wall time, the build gate denominator.
    pub total_seconds: f64,
    /// Canonical store bytes, including its WAL files.
    pub canonical_physical_bytes: u64,
    /// Wallet store bytes, including its WAL files.
    pub wallet_physical_bytes: u64,
    /// Canonical store WAL file bytes.
    pub canonical_wal_bytes: u64,
    /// Wallet store WAL file bytes.
    pub wallet_wal_bytes: u64,
    /// Blocks the `RocksDB` writer parsed concurrently.
    pub block_prepare_concurrency: u32,
    /// Threads the `RocksDB` writer hashed commitment trees on.
    pub tree_hashing_workers: u32,
    /// Preparation stages the `RocksDB` writer recorded.
    pub preparation_stages: Vec<PreparationStageSeconds>,
}

/// Block preparation settings and stages the `PostgreSQL` arm ran.
#[derive(Clone, Debug, Serialize)]
pub struct PostgresSegmentedPreparationSummary {
    /// Blocks parsed concurrently.
    pub block_prepare_concurrency: u32,
    /// Threads hashing commitment trees.
    pub tree_hashing_workers: u32,
    /// Whether note commitments were hashed into commitment trees.
    pub commitment_tree_hashing: bool,
    /// Stage timings: bench-timed ordered stages plus the ingest block-local stages.
    pub stages: Vec<PreparationStageSeconds>,
}

/// Which preparation work each arm ran, and whether it matches.
#[derive(Clone, Debug, Serialize)]
pub struct PreparationComparison {
    /// Stages both arms must run for a matched build comparison.
    pub required_stages: Vec<&'static str>,
    /// Required stages the `PostgreSQL` arm did not run (named exclusions).
    pub missing_in_postgres: Vec<String>,
    /// Required stages the `RocksDB` baseline did not record.
    pub missing_in_rocksdb: Vec<String>,
    /// `RocksDB` block-preparation concurrency, when a baseline was supplied.
    pub rocksdb_block_prepare_concurrency: Option<u32>,
    /// `RocksDB` tree-hashing workers, when a baseline was supplied.
    pub rocksdb_tree_hashing_workers: Option<u32>,
    /// `RocksDB` preparation stages, when a baseline was supplied.
    pub rocksdb_stages: Vec<PreparationStageSeconds>,
    /// `true` when both arms ran every required stage with the same concurrency.
    pub matched: Option<bool>,
}

/// Canonical, wallet, and combined build times for both arms.
#[derive(Clone, Debug, Serialize)]
pub struct PostgresSegmentedBuildComparison {
    /// `PostgreSQL` canonical build seconds, fresh validation and durable checkpoint included.
    pub canonical_seconds: f64,
    /// `PostgreSQL` provisional wallet build seconds.
    pub wallet_seconds: f64,
    /// `canonical_seconds + wallet_seconds`.
    pub combined_seconds: f64,
    /// `RocksDB` canonical seconds.
    pub rocksdb_canonical_seconds: Option<f64>,
    /// `RocksDB` wallet seconds.
    pub rocksdb_wallet_seconds: Option<f64>,
    /// `RocksDB` complete lifecycle seconds.
    pub rocksdb_combined_seconds: Option<f64>,
    /// Canonical ratio (`postgres / rocksdb`).
    pub canonical_ratio: Option<f64>,
    /// Wallet ratio, provisional because the wallet families differ.
    pub wallet_ratio: Option<f64>,
    /// Combined ratio, the ADR-0004 build statistic.
    pub combined_ratio: Option<f64>,
    /// Statistic the build gate compares.
    pub gate_statistic: &'static str,
    /// Always `true` while the `PostgreSQL` wallet schema is a provisional subset.
    pub wallet_comparison_provisional: bool,
    /// Wallet tables the `PostgreSQL` arm builds.
    pub postgres_wallet_tables: Vec<&'static str>,
    /// `RocksDB` wallet families the `PostgreSQL` arm does not build.
    pub rocksdb_wallet_families_absent_in_postgres: Vec<&'static str>,
    /// Preparation work each arm ran.
    pub preparation: PreparationComparison,
}

/// Canonical, wallet, and combined sizes for both arms, with and without WAL.
#[derive(Clone, Debug, Serialize)]
pub struct PostgresSegmentedSizeComparison {
    /// `PostgreSQL` canonical and operational relation bytes.
    pub canonical_bytes: u64,
    /// `PostgreSQL` provisional wallet relation bytes.
    pub wallet_bytes: u64,
    /// `PostgreSQL` relation bytes without WAL.
    pub total_bytes_without_wal: u64,
    /// `PostgreSQL` WAL retained in `pg_wal`, when measured.
    pub retained_wal_bytes: Option<u64>,
    /// `PostgreSQL` relation bytes plus retained WAL.
    pub total_bytes_with_retained_wal: Option<u64>,
    /// `RocksDB` canonical store bytes without WAL files.
    pub rocksdb_canonical_bytes: Option<u64>,
    /// `RocksDB` wallet store bytes without WAL files.
    pub rocksdb_wallet_bytes: Option<u64>,
    /// `RocksDB` WAL file bytes across both stores.
    pub rocksdb_wal_bytes: Option<u64>,
    /// `RocksDB` bytes of both stores without WAL files.
    pub rocksdb_total_bytes_without_wal: Option<u64>,
    /// `RocksDB` bytes of both stores with WAL files.
    pub rocksdb_total_bytes_with_wal: Option<u64>,
    /// Canonical ratio without WAL.
    pub canonical_ratio: Option<f64>,
    /// Wallet ratio without WAL, provisional.
    pub wallet_ratio: Option<f64>,
    /// Combined ratio without WAL.
    pub combined_ratio_without_wal: Option<f64>,
    /// Combined ratio with retained WAL, the ADR-0004 size statistic.
    pub combined_ratio_with_wal: Option<f64>,
    /// Statistic the size gate compares.
    pub gate_statistic: &'static str,
    /// Always `true` while the `PostgreSQL` wallet schema is a provisional subset.
    pub wallet_comparison_provisional: bool,
}

/// Seconds of the `PostgreSQL` canonical and wallet build parts.
#[must_use]
pub(super) fn postgres_build_parts(run: &PostgresSegmentedRunReport) -> (f64, f64) {
    let timings = &run.timings;
    let canonical = timings.prepare_seconds
        + timings.schema_create_seconds
        + timings.seal_seconds
        + (timings.bulk_copy_seconds - timings.wallet_copy_seconds)
        + (timings.finalize_seconds - timings.wallet_finalize_seconds)
        + timings.durable_checkpoint_seconds
        + timings.fresh_validation_seconds;
    let wallet = timings.wallet_projection_seconds
        + timings.wallet_copy_seconds
        + timings.wallet_finalize_seconds;
    (canonical, wallet)
}

/// Summarizes the preparation the `PostgreSQL` arm ran, merging its own
/// stage timers with the ingest block-local stage metrics.
#[must_use]
pub(super) fn postgres_preparation_summary(
    run: &PostgresSegmentedRunReport,
    construction_stage_metrics: &[PreparationStageSeconds],
) -> PostgresSegmentedPreparationSummary {
    let mut stages = run
        .preparation
        .timers
        .stages(run.preparation.commitment_tree_hashing);
    let extra: Vec<_> = construction_stage_metrics
        .iter()
        .filter(|metric| !stages.iter().any(|stage| stage.stage == metric.stage))
        .cloned()
        .collect();
    stages.extend(extra);
    PostgresSegmentedPreparationSummary {
        block_prepare_concurrency: run.preparation.block_prepare_concurrency.get(),
        tree_hashing_workers: 1,
        commitment_tree_hashing: run.preparation.commitment_tree_hashing,
        stages,
    }
}

fn compare_preparation(
    postgres: &PostgresSegmentedPreparationSummary,
    baseline: Option<&RocksDbBuildBaseline>,
) -> PreparationComparison {
    let missing_in_postgres = missing_required_stages(&postgres.stages);
    let missing_in_rocksdb = baseline.map_or_else(Vec::new, |base| {
        missing_required_stages(&base.preparation_stages)
    });
    PreparationComparison {
        required_stages: REQUIRED_MATCHED_PREPARATION_STAGES.to_vec(),
        matched: baseline.map(|base| {
            missing_in_postgres.is_empty()
                && missing_in_rocksdb.is_empty()
                && base.block_prepare_concurrency == postgres.block_prepare_concurrency
                && base.tree_hashing_workers == postgres.tree_hashing_workers
        }),
        missing_in_postgres,
        missing_in_rocksdb,
        rocksdb_block_prepare_concurrency: baseline.map(|base| base.block_prepare_concurrency),
        rocksdb_tree_hashing_workers: baseline.map(|base| base.tree_hashing_workers),
        rocksdb_stages: baseline.map_or_else(Vec::new, |base| base.preparation_stages.clone()),
    }
}

/// Compares build times; ratios appear only for a full-fixture bulk build
/// against a matched baseline.
#[must_use]
pub(super) fn compare_build(
    run: &PostgresSegmentedRunReport,
    postgres_preparation: &PostgresSegmentedPreparationSummary,
    baseline: Option<&RocksDbBuildBaseline>,
) -> PostgresSegmentedBuildComparison {
    let (canonical_seconds, wallet_seconds) = postgres_build_parts(run);
    let combined_seconds = canonical_seconds + wallet_seconds;
    let full_fixture_bulk_run =
        run.tip_follow_block_count == 0 && run.bulk_block_count == run.total_block_count;
    let comparable = baseline.filter(|_| full_fixture_bulk_run);
    let ratio = |numerator: f64, denominator: f64| {
        (denominator.is_finite() && denominator > 0.0).then(|| numerator / denominator)
    };
    PostgresSegmentedBuildComparison {
        canonical_seconds,
        wallet_seconds,
        combined_seconds,
        rocksdb_canonical_seconds: comparable.map(|base| base.canonical_seconds),
        rocksdb_wallet_seconds: comparable.map(|base| base.wallet_seconds),
        rocksdb_combined_seconds: comparable.map(|base| base.total_seconds),
        canonical_ratio: comparable
            .and_then(|base| ratio(canonical_seconds, base.canonical_seconds)),
        wallet_ratio: comparable.and_then(|base| ratio(wallet_seconds, base.wallet_seconds)),
        combined_ratio: comparable.and_then(|base| ratio(combined_seconds, base.total_seconds)),
        gate_statistic: BUILD_GATE_STATISTIC,
        wallet_comparison_provisional: true,
        postgres_wallet_tables: POSTGRES_WALLET_TABLES.to_vec(),
        rocksdb_wallet_families_absent_in_postgres: ROCKSDB_WALLET_FAMILIES_ABSENT_IN_POSTGRES
            .to_vec(),
        preparation: compare_preparation(postgres_preparation, baseline),
    }
}

/// Compares sizes with and without WAL.
#[must_use]
pub(super) fn compare_size(
    run: &PostgresSegmentedRunReport,
    baseline: Option<&RocksDbBuildBaseline>,
) -> PostgresSegmentedSizeComparison {
    let footprint = &run.footprint;
    let rocksdb_total_with_wal = baseline.map(|base| {
        base.canonical_physical_bytes
            .saturating_add(base.wallet_physical_bytes)
    });
    let rocksdb_wal = baseline.map(|base| {
        base.canonical_wal_bytes
            .saturating_add(base.wallet_wal_bytes)
    });
    let rocksdb_canonical = baseline.map(|base| {
        base.canonical_physical_bytes
            .saturating_sub(base.canonical_wal_bytes)
    });
    let rocksdb_wallet = baseline.map(|base| {
        base.wallet_physical_bytes
            .saturating_sub(base.wallet_wal_bytes)
    });
    let rocksdb_total_without_wal = rocksdb_canonical
        .zip(rocksdb_wallet)
        .map(|(canonical, wallet)| canonical.saturating_add(wallet));
    let ratio = |numerator: u64, denominator: Option<u64>| {
        denominator
            .filter(|bytes| *bytes > 0)
            .map(|bytes| u64_to_f64(numerator) / u64_to_f64(bytes))
    };
    PostgresSegmentedSizeComparison {
        canonical_bytes: footprint.canonical_storage_bytes,
        wallet_bytes: footprint.wallet_storage_bytes,
        total_bytes_without_wal: footprint.total_storage_bytes,
        retained_wal_bytes: footprint.retained_wal_bytes,
        total_bytes_with_retained_wal: footprint.total_storage_bytes_with_retained_wal,
        rocksdb_canonical_bytes: rocksdb_canonical,
        rocksdb_wallet_bytes: rocksdb_wallet,
        rocksdb_wal_bytes: rocksdb_wal,
        rocksdb_total_bytes_without_wal: rocksdb_total_without_wal,
        rocksdb_total_bytes_with_wal: rocksdb_total_with_wal,
        canonical_ratio: ratio(footprint.canonical_storage_bytes, rocksdb_canonical),
        wallet_ratio: ratio(footprint.wallet_storage_bytes, rocksdb_wallet),
        combined_ratio_without_wal: ratio(footprint.total_storage_bytes, rocksdb_total_without_wal),
        combined_ratio_with_wal: footprint
            .total_storage_bytes_with_retained_wal
            .and_then(|total| ratio(total, rocksdb_total_with_wal)),
        gate_statistic: SIZE_GATE_STATISTIC,
        wallet_comparison_provisional: true,
    }
}

#[allow(
    clippy::cast_precision_loss,
    reason = "byte counts convert to f64 only to report ratios"
)]
const fn u64_to_f64(count: u64) -> f64 {
    count as f64
}
