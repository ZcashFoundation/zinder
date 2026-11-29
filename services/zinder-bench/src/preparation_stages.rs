//! Canonical block preparation stages shared by the `RocksDB` and segmented
//! `PostgreSQL` build reports.
//!
//! Both arms name a stage the same way when they run the same code or the same
//! work: block-local stages come from the ingest preparation metric both arms
//! record, and the ordered stages use the `RocksDB` loader's stage names. A
//! build comparison is matched only when both arms ran every required stage.

use serde::{Deserialize, Serialize};

use crate::metrics_scrape::parse_prometheus_samples;

/// Ingest histogram recording each block-local preparation stage.
pub const BLOCK_CONSTRUCTION_STAGE_METRIC: &str =
    "zinder_ingest_canonical_block_construction_stage_duration_seconds";
/// Ingest histogram recording each ordered loader stage.
pub const BLOCK_LOAD_STAGE_METRIC: &str =
    "zinder_ingest_canonical_block_load_stage_duration_seconds";

/// Stages both arms must run for their build times to compare the same work.
pub const REQUIRED_MATCHED_PREPARATION_STAGES: [&str; 8] = [
    "block_parse",
    "transaction_facts",
    "compact_artifacts",
    "block_replay",
    "commitment_extract",
    "position",
    "tree_hashing_append",
    "tree_hashing_checkpoint",
];

/// Loader stages that measure waiting rather than work.
const IDLE_STAGES: [&str; 1] = ["receive_wait"];

/// One named preparation stage with its summed duration and sample count.
#[derive(Clone, Debug, Deserialize, PartialEq, Serialize)]
pub struct PreparationStageSeconds {
    /// Stage name, shared across arms where the work is the same.
    pub stage: String,
    /// Summed stage duration in seconds.
    pub seconds: f64,
    /// Blocks or batches the stage processed.
    pub samples: u64,
}

impl PreparationStageSeconds {
    /// Builds one stage entry.
    #[must_use]
    pub fn new(stage: &str, seconds: f64, samples: u64) -> Self {
        Self {
            stage: stage.to_owned(),
            seconds,
            samples,
        }
    }
}

/// Reads every recorded preparation stage from a Prometheus exposition,
/// summing the `ok` and `error` series of each block-local stage and skipping
/// idle loader stages.
#[must_use]
pub fn preparation_stages_from_prometheus(exposition: &str) -> Vec<PreparationStageSeconds> {
    let samples = parse_prometheus_samples(exposition);
    let mut stages: Vec<PreparationStageSeconds> = Vec::new();
    for metric in [BLOCK_CONSTRUCTION_STAGE_METRIC, BLOCK_LOAD_STAGE_METRIC] {
        let sum_name = format!("{metric}_sum");
        let count_name = format!("{metric}_count");
        for sample in samples
            .iter()
            .filter(|sample| sample.name == sum_name || sample.name == count_name)
        {
            let Some(stage) = sample.label("stage") else {
                continue;
            };
            if IDLE_STAGES.contains(&stage) {
                continue;
            }
            let index = stages
                .iter()
                .position(|entry| entry.stage == stage)
                .unwrap_or_else(|| {
                    stages.push(PreparationStageSeconds::new(stage, 0.0, 0));
                    stages.len() - 1
                });
            let Some(entry) = stages.get_mut(index) else {
                continue;
            };
            if sample.name == sum_name {
                entry.seconds += sample.reading;
            } else {
                entry.samples = entry
                    .samples
                    .saturating_add(reading_to_count(sample.reading));
            }
        }
    }
    stages
}

/// Names the required stages that `stages` did not run.
#[must_use]
pub fn missing_required_stages(stages: &[PreparationStageSeconds]) -> Vec<String> {
    REQUIRED_MATCHED_PREPARATION_STAGES
        .iter()
        .filter(|required| {
            !stages
                .iter()
                .any(|stage| stage.stage == **required && stage.samples > 0)
        })
        .map(|required| (*required).to_owned())
        .collect()
}

#[allow(
    clippy::cast_possible_truncation,
    clippy::cast_sign_loss,
    reason = "Prometheus counts are non-negative integers rendered as floats"
)]
fn reading_to_count(reading: f64) -> u64 {
    if reading.is_finite() && reading >= 0.0 {
        reading.round() as u64
    } else {
        0
    }
}

#[cfg(test)]
mod tests {
    use super::{missing_required_stages, preparation_stages_from_prometheus};

    #[test]
    fn parses_construction_and_loader_stages_and_skips_idle_time() {
        let exposition = "\
zinder_ingest_canonical_block_construction_stage_duration_seconds_sum{stage=\"block_parse\",status=\"ok\"} 1.5
zinder_ingest_canonical_block_construction_stage_duration_seconds_count{stage=\"block_parse\",status=\"ok\"} 10
zinder_ingest_canonical_block_construction_stage_duration_seconds_sum{stage=\"block_parse\",status=\"error\"} 0.5
zinder_ingest_canonical_block_construction_stage_duration_seconds_count{stage=\"block_parse\",status=\"error\"} 1
zinder_ingest_canonical_block_load_stage_duration_seconds_sum{stage=\"tree_hashing_append\"} 2.0
zinder_ingest_canonical_block_load_stage_duration_seconds_count{stage=\"tree_hashing_append\"} 4
zinder_ingest_canonical_block_load_stage_duration_seconds_sum{stage=\"receive_wait\"} 9.0
zinder_ingest_canonical_block_load_stage_duration_seconds_count{stage=\"receive_wait\"} 4
";
        let stages = preparation_stages_from_prometheus(exposition);
        assert_eq!(stages.len(), 2);
        assert_eq!(stages[0].stage, "block_parse");
        assert!((stages[0].seconds - 2.0).abs() < 1e-9);
        assert_eq!(stages[0].samples, 11);
        assert_eq!(stages[1].stage, "tree_hashing_append");
        assert_eq!(stages[1].samples, 4);
        let missing = missing_required_stages(&stages);
        assert!(missing.contains(&"position".to_owned()));
        assert!(!missing.contains(&"block_parse".to_owned()));
    }
}
