//! Deterministic nearest-rank latency percentiles shared by benchmark arms.

use serde::Serialize;

/// Smallest sample count at which the nearest-rank `p99` is a different
/// observation than `max`.
pub const P99_DISTINCT_FROM_MAX_MIN_SAMPLES: u64 = 100;

/// Nearest-rank latency percentiles in milliseconds (`p50`, `p95`, `p99`, `max`).
#[derive(Clone, Debug, Default, PartialEq, Serialize)]
pub struct LatencyPercentilesMillis {
    /// Number of observations included.
    pub sample_count: u64,
    /// Median latency (`p50`).
    pub p50_ms: f64,
    /// 95th-percentile latency (`p95`).
    pub p95_ms: f64,
    /// 99th-percentile latency (`p99`).
    pub p99_ms: f64,
    /// Maximum observed latency (`max`).
    pub max_ms: f64,
}

impl LatencyPercentilesMillis {
    /// Computes deterministic nearest-rank percentiles over millisecond samples.
    #[must_use]
    pub fn from_samples(raw_samples: &[f64]) -> Self {
        if raw_samples.is_empty() {
            return Self::default();
        }
        let mut sorted = raw_samples.to_vec();
        sorted.sort_by(f64::total_cmp);
        let sample_count = u64::try_from(sorted.len()).unwrap_or(u64::MAX);
        Self {
            sample_count,
            p50_ms: nearest_rank(&sorted, 50),
            p95_ms: nearest_rank(&sorted, 95),
            p99_ms: nearest_rank(&sorted, 99),
            max_ms: sorted.last().copied().unwrap_or(0.0),
        }
    }

    /// Returns whether enough samples exist for `p99` to differ from `max`.
    #[must_use]
    pub const fn p99_distinct_from_max(&self) -> bool {
        self.sample_count >= P99_DISTINCT_FROM_MAX_MIN_SAMPLES
    }
}

fn nearest_rank(sorted: &[f64], percentile: usize) -> f64 {
    let len = sorted.len();
    if len == 0 {
        return 0.0;
    }
    let idx = (len.saturating_mul(percentile))
        .div_ceil(100)
        .saturating_sub(1)
        .min(len - 1);
    sorted[idx]
}

#[cfg(test)]
mod tests {
    use super::LatencyPercentilesMillis;

    #[test]
    fn nearest_rank_percentiles_match_standard_boundaries() {
        let empty = LatencyPercentilesMillis::from_samples(&[]);
        assert_eq!(empty.sample_count, 0);
        assert_eq!(empty.max_ms, 0.0);

        let one = LatencyPercentilesMillis::from_samples(&[4.2]);
        assert_eq!(one.sample_count, 1);
        assert_eq!(one.p50_ms, 4.2);
        assert_eq!(one.p95_ms, 4.2);
        assert_eq!(one.p99_ms, 4.2);
        assert_eq!(one.max_ms, 4.2);

        let samples: Vec<f64> = (1..=100).rev().map(f64::from).collect();
        let stats = LatencyPercentilesMillis::from_samples(&samples);
        assert_eq!(stats.sample_count, 100);
        assert_eq!(stats.p50_ms, 50.0);
        assert_eq!(stats.p95_ms, 95.0);
        assert_eq!(stats.p99_ms, 99.0);
        assert_eq!(stats.max_ms, 100.0);
    }

    #[test]
    fn p99_separates_from_max_only_from_one_hundred_samples() {
        let ninety_nine: Vec<f64> = (1..=99).map(f64::from).collect();
        let short = LatencyPercentilesMillis::from_samples(&ninety_nine);
        assert_eq!(short.p99_ms, short.max_ms);
        assert!(!short.p99_distinct_from_max());

        let hundred: Vec<f64> = (1..=100).map(f64::from).collect();
        let enough = LatencyPercentilesMillis::from_samples(&hundred);
        assert!(enough.p99_ms < enough.max_ms);
        assert!(enough.p99_distinct_from_max());
    }
}
