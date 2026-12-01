//! Matched build-time, size, and streaming comparison between the segmented
//! `PostgreSQL` arm and fixture-fed `RocksDB` baselines.
//!
//! Both build arms split into a canonical and a wallet part. The canonical
//! parts do the same preparation work within the same aggregate resources:
//! the `PostgreSQL` client and database containers together have the CPU and
//! memory limits of the `RocksDB` container, and the pooler runs outside that
//! envelope. The comparison names any required stage either arm did not run,
//! or an aggregate envelope that differs, and then withholds the combined
//! build ratio. Neither arm's build time includes a full read-back of its
//! stored rows. The wallet parts do not hold the same families, so the wallet
//! ratios are always marked provisional and the combined ratios carry that
//! limitation explicitly.

use serde::Serialize;

use super::PostgresSegmentedRuntimeEvidence;
use crate::postgres_segmented::PostgresSegmentedRunReport;
use crate::preparation_stages::{
    PreparationStageSeconds, REQUIRED_MATCHED_PREPARATION_STAGES, missing_required_stages,
};
use crate::range_streaming::{
    RANGE_STREAMING_AFTER_VALIDATION_CACHE_TREATMENT, RANGE_STREAMING_NO_EVICTION,
    RANGE_STREAMING_WARM_CACHE_TREATMENT,
};

/// Statistic the build-time gate compares at the ADR-0004 boundary: durable
/// and published state without a read-back.
pub const BUILD_GATE_STATISTIC: &str = "combined-canonical-plus-wallet-seconds";
/// Statistic the build-time gate compares at the #246 boundary, which adds
/// each engine's own validation of what it built.
pub const VALIDATED_BUILD_GATE_STATISTIC: &str = "combined-seconds-with-validation";
/// Statistic the size gate compares.
pub const SIZE_GATE_STATISTIC: &str = "combined-relations-plus-recovery-wal-bytes";
/// Size statistic that counts every file in the cluster's `pg_wal`.
pub const SIZE_WITH_PG_WAL_DIRECTORY_STATISTIC: &str =
    "combined-relations-plus-pg-wal-directory-bytes";
/// `RocksDB` canonical publication mode a matched build baseline runs: READY on
/// the fresh writer's construction evidence, as ingest publishes, with no
/// re-read of the stored rows.
pub const MATCHED_CANONICAL_PUBLICATION_MODE: &str = "trusted-fresh";
/// Provisional wallet tables the `PostgreSQL` arm builds.
pub const POSTGRES_WALLET_TABLES: [&str; 5] =
    crate::postgres_segmented::schema::WALLET_PROJECTION_TABLES;
/// `RocksDB` wallet families with no `PostgreSQL` counterpart in the provisional schema.
pub const ROCKSDB_WALLET_FAMILIES_ABSENT_IN_POSTGRES: [&str; 4] = [
    "transparent_address_balance",
    "block_hash_by_height",
    "utxo_set_commitment",
    "wallet_projection_digest",
];

/// Build timing and stored-set evidence parsed from a fixture-fed lifecycle report.
#[derive(Clone, Debug, Default, PartialEq)]
pub struct RocksDbBuildBaseline {
    /// Canonical construction through canonical cold reopen, in seconds.
    pub canonical_seconds: f64,
    /// Wallet build and final cold reopen, without the wallet cold validation, in seconds.
    pub wallet_seconds: f64,
    /// Complete lifecycle wall time without the wallet cold validation, the
    /// build gate denominator.
    pub total_seconds: f64,
    /// Wallet cold validation the lifecycle ran, a full read-back of every
    /// wallet family, excluded from `wallet_seconds` and `total_seconds`.
    pub wallet_cold_validation_seconds: f64,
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
    /// CPU limit of the `RocksDB` lifecycle container, in logical cores.
    pub cpu_limit_cores: Option<f64>,
    /// Memory limit of the `RocksDB` lifecycle container, in bytes.
    pub memory_limit_bytes: Option<u64>,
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

/// Which preparation work each arm ran, with which client resources, and
/// whether it matches.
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
    /// CPU limit of the `PostgreSQL` client container, which runs the preparation.
    pub postgres_client_cpu_limit_cores: Option<f64>,
    /// Memory limit of the `PostgreSQL` client container.
    pub postgres_client_memory_limit_bytes: Option<u64>,
    /// CPU limits of the `PostgreSQL` client and database containers together.
    pub postgres_arm_cpu_limit_cores: Option<f64>,
    /// Memory limits of the `PostgreSQL` client and database containers together.
    pub postgres_arm_memory_limit_bytes: Option<u64>,
    /// CPU limit of the `RocksDB` lifecycle container, when a baseline was supplied.
    pub rocksdb_cpu_limit_cores: Option<f64>,
    /// Memory limit of the `RocksDB` lifecycle container, when a baseline was supplied.
    pub rocksdb_memory_limit_bytes: Option<u64>,
    /// `true` when both arms ran every required stage with the same
    /// concurrency, and the `PostgreSQL` client and database together had the
    /// CPU and memory limits of the `RocksDB` container.
    pub matched: Option<bool>,
}

/// Canonical, wallet, and combined build times for both arms, at the
/// ADR-0004 boundary and at the #246 boundary that adds validation.
#[derive(Clone, Debug, Serialize)]
pub struct PostgresSegmentedBuildComparison {
    /// `PostgreSQL` canonical build seconds through the durable checkpoint.
    pub canonical_seconds: f64,
    /// `PostgreSQL` provisional wallet build seconds.
    pub wallet_seconds: f64,
    /// `PostgreSQL` work after the durable checkpoint until the schema is
    /// marked complete: `VACUUM (FREEZE)` with its `CHECKPOINT`, subtree-root
    /// verification, and the completing transaction.
    pub publication_seconds: f64,
    /// `canonical_seconds + wallet_seconds + publication_seconds`: the
    /// ADR-0004 boundary, durable and published without a read-back.
    pub combined_seconds: f64,
    /// `PostgreSQL` fresh-reader validation seconds, outside the ADR-0004
    /// boundary because the matched baseline publishes without a re-read.
    pub excluded_postgres_fresh_validation_seconds: f64,
    /// `combined_seconds` plus the fresh-reader validation: the #246
    /// boundary, which includes validation and publication.
    pub validated_combined_seconds: f64,
    /// `RocksDB` canonical publication mode of a matched baseline (`trusted-fresh`).
    pub rocksdb_canonical_publication_mode: Option<&'static str>,
    /// `RocksDB` canonical seconds.
    pub rocksdb_canonical_seconds: Option<f64>,
    /// `RocksDB` wallet seconds.
    pub rocksdb_wallet_seconds: Option<f64>,
    /// `RocksDB` complete lifecycle seconds without the wallet cold validation.
    pub rocksdb_combined_seconds: Option<f64>,
    /// `RocksDB` complete lifecycle seconds with the wallet cold validation.
    pub rocksdb_validated_combined_seconds: Option<f64>,
    /// `RocksDB` wallet cold validation seconds, a full read-back of every
    /// wallet family, measured but excluded from the `RocksDB` wallet and
    /// combined seconds because the `PostgreSQL` arm reads nothing back in its build.
    pub excluded_rocksdb_wallet_cold_validation_seconds: Option<f64>,
    /// Canonical ratio (`postgres / rocksdb`).
    pub canonical_ratio: Option<f64>,
    /// Wallet ratio, provisional because the wallet families differ.
    pub wallet_ratio: Option<f64>,
    /// Combined ratio, the ADR-0004 build statistic.
    pub combined_ratio: Option<f64>,
    /// Ratio of the validated combined seconds, the #246 build statistic.
    pub validated_combined_ratio: Option<f64>,
    /// Statistic the build gate compares.
    pub gate_statistic: &'static str,
    /// Statistic the build gate compares at the #246 boundary.
    pub validated_gate_statistic: &'static str,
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
    /// `PostgreSQL` WAL crash recovery needs after the durable checkpoint, when measured.
    pub recovery_wal_bytes: Option<u64>,
    /// `PostgreSQL` relation bytes plus recovery WAL.
    pub total_bytes_with_recovery_wal: Option<u64>,
    /// Every file in the cluster's `pg_wal`, including recycled segments.
    pub pg_wal_directory_bytes: Option<u64>,
    /// `PostgreSQL` relation bytes plus every file in `pg_wal`.
    pub total_bytes_with_pg_wal_directory: Option<u64>,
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
    /// Combined ratio with recovery WAL, the ADR-0004 size statistic.
    pub combined_ratio_with_wal: Option<f64>,
    /// Combined ratio with every file in `pg_wal` against both `RocksDB`
    /// stores with their WAL files.
    pub combined_ratio_with_pg_wal_directory: Option<f64>,
    /// Statistic the size gate compares.
    pub gate_statistic: &'static str,
    /// Statistic of the size comparison that counts the whole `pg_wal`.
    pub pg_wal_directory_gate_statistic: &'static str,
    /// Always `true` while the `PostgreSQL` wallet schema is a provisional subset.
    pub wallet_comparison_provisional: bool,
}

/// Cache state, preparation, and client resources each arm streamed with.
#[derive(Clone, Debug, Serialize)]
pub struct PostgresSegmentedStreamingComparison {
    /// Cache state the `PostgreSQL` readers started from: `warm-after-full-read`
    /// after an untimed pre-read of the exact range with one reader, or
    /// `after-fresh-validation` without it.
    pub postgres_cache_treatment: &'static str,
    /// Cache state the `RocksDB` readers started from, when a baseline was supplied.
    pub rocksdb_cache_treatment: Option<String>,
    /// Page-cache eviction before the `PostgreSQL` stream; the client cannot
    /// evict the database server's caches, so it is always `not-requested`.
    pub postgres_page_cache_eviction: &'static str,
    /// Page-cache eviction before the `RocksDB` stream, when a baseline was supplied.
    pub rocksdb_page_cache_eviction: Option<String>,
    /// Whether the `PostgreSQL` client closed the writer connection and
    /// dropped the writer's in-memory state before streaming; only the step
    /// that consumes the writer session sets it.
    pub postgres_writer_state_released: bool,
    /// CPU limit of the `PostgreSQL` client container, which decodes and digests the range.
    pub postgres_client_cpu_limit_cores: Option<f64>,
    /// Memory limit of the `PostgreSQL` client container.
    pub postgres_client_memory_limit_bytes: Option<u64>,
    /// CPU limits of the `PostgreSQL` client and database containers together.
    pub postgres_arm_cpu_limit_cores: Option<f64>,
    /// Memory limits of the `PostgreSQL` client and database containers together.
    pub postgres_arm_memory_limit_bytes: Option<u64>,
    /// CPU limit of the `RocksDB` streaming container, when a baseline was supplied.
    pub rocksdb_cpu_limit_cores: Option<f64>,
    /// Memory limit of the `RocksDB` streaming container, when a baseline was supplied.
    pub rocksdb_memory_limit_bytes: Option<u64>,
    /// `true` when both arms started from the same cache treatment after the
    /// same page-cache eviction, and the `PostgreSQL` client and database
    /// together had the CPU and memory limits of the `RocksDB` container.
    pub matched: Option<bool>,
}

/// CPU and memory limits of one container or of several together.
#[derive(Clone, Copy, Debug, Default, PartialEq)]
pub(super) struct ResourceEnvelope {
    /// CPU limit in logical cores, `None` when unlimited.
    pub(super) cpu_limit_cores: Option<f64>,
    /// Memory limit in bytes, `None` when unlimited.
    pub(super) memory_limit_bytes: Option<u64>,
}

/// The `PostgreSQL` client container's limits, and the aggregate limits of
/// the client and database containers, which the `RocksDB` container matches.
#[derive(Clone, Copy, Debug, Default, PartialEq)]
pub(super) struct PostgresEnvelopes {
    /// The client container, which prepares, decodes, and digests blocks.
    pub(super) client: ResourceEnvelope,
    /// The client and database containers together; the pooler is outside it.
    pub(super) arm: ResourceEnvelope,
}

impl PostgresEnvelopes {
    /// Reads the client and aggregate limits from the runtime evidence. The
    /// aggregate is unlimited when either container is.
    #[must_use]
    pub(super) fn of(evidence: &PostgresSegmentedRuntimeEvidence) -> Self {
        Self {
            client: ResourceEnvelope {
                cpu_limit_cores: evidence.client_cpu_limit_cores,
                memory_limit_bytes: evidence.client_memory_limit_bytes,
            },
            arm: ResourceEnvelope {
                cpu_limit_cores: evidence
                    .client_cpu_limit_cores
                    .zip(evidence.database_cpu_limit_cores)
                    .map(|(client, database)| client + database),
                memory_limit_bytes: evidence
                    .client_memory_limit_bytes
                    .zip(evidence.database_memory_limit_bytes)
                    .and_then(|(client, database)| client.checked_add(database)),
            },
        }
    }
}

impl ResourceEnvelope {
    /// Whether both envelopes have the same limits; two unlimited envelopes on
    /// one host match. CPU limits are decimal flags whose sums may round, so
    /// they compare within a relative `1e-9`.
    pub(super) fn matches(self, other: Self) -> bool {
        let cpus_match = match (self.cpu_limit_cores, other.cpu_limit_cores) {
            (None, None) => true,
            (Some(left), Some(right)) => cpu_limits_equal(left, right),
            _ => false,
        };
        cpus_match && self.memory_limit_bytes == other.memory_limit_bytes
    }
}

/// Whether two CPU limits agree within the rounding of summed decimal flags.
pub(super) fn cpu_limits_equal(left: f64, right: f64) -> bool {
    (left - right).abs() <= left.abs().max(right.abs()).max(1.0) * 1e-9
}

/// Seconds of the `PostgreSQL` canonical and wallet build parts.
///
/// Both run through the durable checkpoint. Fresh-reader validation is
/// excluded: the matched `trusted-fresh` baseline publishes READY without
/// re-reading its rows.
#[must_use]
pub(super) fn postgres_build_parts(run: &PostgresSegmentedRunReport) -> (f64, f64) {
    let timings = &run.timings;
    let canonical = timings.prepare_seconds
        + timings.schema_create_seconds
        + timings.seal_seconds
        + (timings.bulk_copy_seconds - timings.wallet_copy_seconds)
        + (timings.finalize_seconds - timings.wallet_finalize_seconds)
        + timings.durable_checkpoint_seconds;
    let wallet = timings.wallet_projection_seconds
        + timings.wallet_copy_seconds
        + timings.wallet_finalize_seconds;
    (canonical, wallet)
}

/// Seconds after the durable checkpoint until the schema is marked complete.
#[must_use]
pub(super) fn postgres_publication_seconds(run: &PostgresSegmentedRunReport) -> f64 {
    run.timings.post_build_vacuum_seconds + run.timings.completion_seconds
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
    envelopes: PostgresEnvelopes,
    baseline: Option<&RocksDbBuildBaseline>,
) -> PreparationComparison {
    let missing_in_postgres = missing_required_stages(&postgres.stages);
    let missing_in_rocksdb = baseline.map_or_else(Vec::new, |base| {
        missing_required_stages(&base.preparation_stages)
    });
    let rocksdb_envelope = baseline.map(|base| ResourceEnvelope {
        cpu_limit_cores: base.cpu_limit_cores,
        memory_limit_bytes: base.memory_limit_bytes,
    });
    PreparationComparison {
        required_stages: REQUIRED_MATCHED_PREPARATION_STAGES.to_vec(),
        matched: baseline.zip(rocksdb_envelope).map(|(base, envelope)| {
            missing_in_postgres.is_empty()
                && missing_in_rocksdb.is_empty()
                && base.block_prepare_concurrency == postgres.block_prepare_concurrency
                && base.tree_hashing_workers == postgres.tree_hashing_workers
                && envelopes.arm.matches(envelope)
        }),
        missing_in_postgres,
        missing_in_rocksdb,
        rocksdb_block_prepare_concurrency: baseline.map(|base| base.block_prepare_concurrency),
        rocksdb_tree_hashing_workers: baseline.map(|base| base.tree_hashing_workers),
        rocksdb_stages: baseline.map_or_else(Vec::new, |base| base.preparation_stages.clone()),
        postgres_client_cpu_limit_cores: envelopes.client.cpu_limit_cores,
        postgres_client_memory_limit_bytes: envelopes.client.memory_limit_bytes,
        postgres_arm_cpu_limit_cores: envelopes.arm.cpu_limit_cores,
        postgres_arm_memory_limit_bytes: envelopes.arm.memory_limit_bytes,
        rocksdb_cpu_limit_cores: rocksdb_envelope.and_then(|envelope| envelope.cpu_limit_cores),
        rocksdb_memory_limit_bytes: rocksdb_envelope
            .and_then(|envelope| envelope.memory_limit_bytes),
    }
}

/// Whether the run built the whole fixture in the bulk phase, the only work a
/// `RocksDB` lifecycle baseline matches.
fn full_fixture_bulk_run(run: &PostgresSegmentedRunReport) -> bool {
    run.attached_build.is_none()
        && run.tip_follow_block_count == 0
        && run.bulk_block_count == run.total_block_count
}

/// Compares build times; ratios appear only for a full-fixture bulk build
/// against a matched baseline.
#[must_use]
pub(super) fn compare_build(
    run: &PostgresSegmentedRunReport,
    postgres_preparation: &PostgresSegmentedPreparationSummary,
    envelopes: PostgresEnvelopes,
    baseline: Option<&RocksDbBuildBaseline>,
) -> PostgresSegmentedBuildComparison {
    let (canonical_seconds, wallet_seconds) = postgres_build_parts(run);
    let publication_seconds = postgres_publication_seconds(run);
    let combined_seconds = canonical_seconds + wallet_seconds + publication_seconds;
    let validated_combined_seconds = combined_seconds + run.timings.fresh_validation_seconds;
    let comparable = baseline.filter(|_| full_fixture_bulk_run(run));
    let ratio = |numerator: f64, denominator: f64| {
        (denominator.is_finite() && denominator > 0.0).then(|| numerator / denominator)
    };
    PostgresSegmentedBuildComparison {
        canonical_seconds,
        wallet_seconds,
        publication_seconds,
        combined_seconds,
        excluded_postgres_fresh_validation_seconds: run.timings.fresh_validation_seconds,
        validated_combined_seconds,
        rocksdb_canonical_publication_mode: baseline.map(|_| MATCHED_CANONICAL_PUBLICATION_MODE),
        rocksdb_canonical_seconds: comparable.map(|base| base.canonical_seconds),
        rocksdb_wallet_seconds: comparable.map(|base| base.wallet_seconds),
        rocksdb_combined_seconds: comparable.map(|base| base.total_seconds),
        rocksdb_validated_combined_seconds: comparable
            .map(|base| base.total_seconds + base.wallet_cold_validation_seconds),
        excluded_rocksdb_wallet_cold_validation_seconds: comparable
            .map(|base| base.wallet_cold_validation_seconds),
        canonical_ratio: comparable
            .and_then(|base| ratio(canonical_seconds, base.canonical_seconds)),
        wallet_ratio: comparable.and_then(|base| ratio(wallet_seconds, base.wallet_seconds)),
        combined_ratio: comparable.and_then(|base| ratio(combined_seconds, base.total_seconds)),
        validated_combined_ratio: comparable.and_then(|base| {
            ratio(
                validated_combined_seconds,
                base.total_seconds + base.wallet_cold_validation_seconds,
            )
        }),
        gate_statistic: BUILD_GATE_STATISTIC,
        validated_gate_statistic: VALIDATED_BUILD_GATE_STATISTIC,
        wallet_comparison_provisional: true,
        postgres_wallet_tables: POSTGRES_WALLET_TABLES.to_vec(),
        rocksdb_wallet_families_absent_in_postgres: ROCKSDB_WALLET_FAMILIES_ABSENT_IN_POSTGRES
            .to_vec(),
        preparation: compare_preparation(postgres_preparation, envelopes, baseline),
    }
}

/// Compares sizes with and without WAL; `RocksDB` figures appear only for a
/// full-fixture bulk build, whose stored set the lifecycle baseline matches.
#[must_use]
pub(super) fn compare_size(
    run: &PostgresSegmentedRunReport,
    baseline: Option<&RocksDbBuildBaseline>,
) -> PostgresSegmentedSizeComparison {
    let footprint = &run.footprint;
    let baseline = baseline.filter(|_| full_fixture_bulk_run(run));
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
        recovery_wal_bytes: footprint.recovery_wal_bytes,
        total_bytes_with_recovery_wal: footprint.total_storage_bytes_with_recovery_wal,
        pg_wal_directory_bytes: footprint.pg_wal_directory_bytes,
        total_bytes_with_pg_wal_directory: footprint
            .pg_wal_directory_bytes
            .and_then(|wal| footprint.total_storage_bytes.checked_add(wal)),
        rocksdb_canonical_bytes: rocksdb_canonical,
        rocksdb_wallet_bytes: rocksdb_wallet,
        rocksdb_wal_bytes: rocksdb_wal,
        rocksdb_total_bytes_without_wal: rocksdb_total_without_wal,
        rocksdb_total_bytes_with_wal: rocksdb_total_with_wal,
        canonical_ratio: ratio(footprint.canonical_storage_bytes, rocksdb_canonical),
        wallet_ratio: ratio(footprint.wallet_storage_bytes, rocksdb_wallet),
        combined_ratio_without_wal: ratio(footprint.total_storage_bytes, rocksdb_total_without_wal),
        combined_ratio_with_wal: footprint
            .total_storage_bytes_with_recovery_wal
            .and_then(|total| ratio(total, rocksdb_total_with_wal)),
        combined_ratio_with_pg_wal_directory: footprint
            .pg_wal_directory_bytes
            .and_then(|wal| footprint.total_storage_bytes.checked_add(wal))
            .and_then(|total| ratio(total, rocksdb_total_with_wal)),
        gate_statistic: SIZE_GATE_STATISTIC,
        pg_wal_directory_gate_statistic: SIZE_WITH_PG_WAL_DIRECTORY_STATISTIC,
        wallet_comparison_provisional: true,
    }
}

/// Records the cache state, preparation, and client resources each arm
/// streamed with.
///
/// A `PostgreSQL` stream follows the fresh-reader validation and then, with
/// a pre-read, streams the exact range once with one reader, as the `RocksDB`
/// warm-up does. Neither arm evicts pages first. `writer_state_released`
/// records whether the run released its writer session before streaming.
#[must_use]
pub(super) fn compare_streaming(
    envelopes: PostgresEnvelopes,
    (pre_read, writer_state_released): (bool, bool),
    baseline: Option<&super::PostgresSegmentedStreamingBaselineInput>,
) -> PostgresSegmentedStreamingComparison {
    let postgres_cache_treatment = if pre_read {
        RANGE_STREAMING_WARM_CACHE_TREATMENT
    } else {
        RANGE_STREAMING_AFTER_VALIDATION_CACHE_TREATMENT
    };
    let rocksdb_envelope = baseline.map(|base| ResourceEnvelope {
        cpu_limit_cores: base.cpu_limit_cores,
        memory_limit_bytes: base.memory_limit_bytes,
    });
    PostgresSegmentedStreamingComparison {
        postgres_cache_treatment,
        rocksdb_cache_treatment: baseline.map(|base| base.cache_treatment.clone()),
        postgres_page_cache_eviction: RANGE_STREAMING_NO_EVICTION,
        rocksdb_page_cache_eviction: baseline.map(|base| base.page_cache_eviction.clone()),
        postgres_writer_state_released: writer_state_released,
        postgres_client_cpu_limit_cores: envelopes.client.cpu_limit_cores,
        postgres_client_memory_limit_bytes: envelopes.client.memory_limit_bytes,
        postgres_arm_cpu_limit_cores: envelopes.arm.cpu_limit_cores,
        postgres_arm_memory_limit_bytes: envelopes.arm.memory_limit_bytes,
        rocksdb_cpu_limit_cores: rocksdb_envelope.and_then(|envelope| envelope.cpu_limit_cores),
        rocksdb_memory_limit_bytes: rocksdb_envelope
            .and_then(|envelope| envelope.memory_limit_bytes),
        matched: baseline.zip(rocksdb_envelope).map(|(base, envelope)| {
            base.cache_treatment == postgres_cache_treatment
                && base.page_cache_eviction == RANGE_STREAMING_NO_EVICTION
                && envelopes.arm.matches(envelope)
        }),
    }
}

#[allow(
    clippy::cast_precision_loss,
    reason = "byte counts convert to f64 only to report ratios"
)]
const fn u64_to_f64(count: u64) -> f64 {
    count as f64
}
