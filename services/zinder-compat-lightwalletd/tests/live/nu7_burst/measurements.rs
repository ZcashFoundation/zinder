use std::{
    collections::BTreeMap,
    sync::{
        Arc,
        atomic::{AtomicU64, Ordering},
    },
};

use eyre::Result;
use metrics::{
    Counter, Gauge, GaugeFn, Histogram, Key, KeyName, Metadata, Recorder, SharedString, Unit,
};
use parking_lot::Mutex;
use zinder_query::BROADCAST_BYTE_BUDGET;

use super::{SendSample, TipProbes};

#[derive(Clone, Default)]
pub(super) struct BurstMetrics {
    report_enabled: bool,
    bytes: Arc<InFlightBytes>,
    refusals: Arc<AtomicU64>,
    receive_refusals: Arc<AtomicU64>,
    slot_waits: Arc<AtomicU64>,
}

impl BurstMetrics {
    pub(super) fn install(report_enabled: bool) -> Result<Self> {
        let metrics = Self {
            report_enabled,
            ..Self::default()
        };
        metrics::set_global_recorder(metrics.clone())?;
        Ok(metrics)
    }

    pub(super) fn start(&self) {
        let mut bytes = self.bytes.0.lock();
        assert!(bytes.current.abs() < f64::EPSILON);
        bytes.peak = 0.0;
        drop(bytes);
        self.refusals.store(0, Ordering::Relaxed);
        self.receive_refusals.store(0, Ordering::Relaxed);
        self.slot_waits.store(0, Ordering::Relaxed);
    }

    pub(super) fn refusals(&self) -> u64 {
        self.refusals.load(Ordering::Relaxed)
    }

    pub(super) fn receive_refusals(&self) -> usize {
        usize::try_from(self.receive_refusals.load(Ordering::Relaxed)).unwrap_or(usize::MAX)
    }

    pub(super) fn report(
        &self,
        mode: &str,
        phase: &str,
        results: &[SendSample],
        probes: &TipProbes,
    ) {
        if !self.report_enabled {
            return;
        }
        let mut error_codes = BTreeMap::new();
        let mut grpc_codes = BTreeMap::new();
        let mut latencies: Vec<_> = results.iter().map(|sample| sample.latency).collect();
        latencies.sort_unstable();
        let percentile =
            |percent: usize| latencies[(latencies.len() * percent).div_ceil(100) - 1].as_micros();
        for sample in results {
            match &sample.reply {
                Ok(response) => *error_codes.entry(response.error_code).or_insert(0) += 1,
                Err(status) => *grpc_codes.entry(status.code() as i32).or_insert(0) += 1,
            }
        }
        let min_tx_bytes = results.iter().map(|sample| sample.bytes).min().unwrap_or(1);
        let max_tx_bytes = results.iter().map(|sample| sample.bytes).max().unwrap_or(1);
        let peak_in_flight_bytes = self.bytes.0.lock().peak;
        tracing::info!(
            event = "nu7_broadcast_burst",
            mode,
            phase,
            clients = results.len(),
            min_tx_bytes,
            max_tx_bytes,
            budget_transactions_at_max_size = BROADCAST_BYTE_BUDGET / max_tx_bytes,
            peak_in_flight_bytes,
            budget_refusals = self.refusals(),
            receive_refusals = self.receive_refusals(),
            node_call_slot_waits = self.slot_waits.load(Ordering::Relaxed),
            send_p50_us = percentile(50),
            send_p99_us = percentile(99),
            ?error_codes,
            ?grpc_codes,
            tip_checks = probes.successes,
            tip_receive_refusals = probes.receive_refusals,
        );
    }
}

impl Recorder for BurstMetrics {
    fn describe_counter(&self, _: KeyName, _: Option<Unit>, _: SharedString) {}
    fn describe_gauge(&self, _: KeyName, _: Option<Unit>, _: SharedString) {}
    fn describe_histogram(&self, _: KeyName, _: Option<Unit>, _: SharedString) {}

    fn register_counter(&self, key: &Key, _: &Metadata<'_>) -> Counter {
        match key.name() {
            "zinder_query_broadcast_budget_refusals_total" => {
                Counter::from_arc(self.refusals.clone())
            }
            "zinder_grpc_request_receive_refusals_total"
                if key
                    .labels()
                    .any(|label| label.key() == "pool" && label.value() == "request") =>
            {
                Counter::from_arc(self.receive_refusals.clone())
            }
            "zinder_node_request_admission_waits_total"
                if key.labels().any(|label| {
                    label.key() == "method" && label.value() == "sendrawtransaction"
                }) =>
            {
                Counter::from_arc(self.slot_waits.clone())
            }
            _ => Counter::noop(),
        }
    }

    fn register_gauge(&self, key: &Key, _: &Metadata<'_>) -> Gauge {
        if key.name() == "zinder_query_broadcast_in_flight_bytes" {
            Gauge::from_arc(self.bytes.clone())
        } else {
            Gauge::noop()
        }
    }

    fn register_histogram(&self, _: &Key, _: &Metadata<'_>) -> Histogram {
        Histogram::noop()
    }
}

#[derive(Default)]
struct InFlightBytes(Mutex<ByteCounts>);

#[derive(Default)]
struct ByteCounts {
    current: f64,
    peak: f64,
}

impl GaugeFn for InFlightBytes {
    fn increment(&self, amount: f64) {
        let mut bytes = self.0.lock();
        bytes.current += amount;
        bytes.peak = bytes.peak.max(bytes.current);
    }

    fn decrement(&self, amount: f64) {
        self.0.lock().current -= amount;
    }

    fn set(&self, amount: f64) {
        let mut bytes = self.0.lock();
        bytes.current = amount;
        bytes.peak = bytes.peak.max(amount);
    }
}
