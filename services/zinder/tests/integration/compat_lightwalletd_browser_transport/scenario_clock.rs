//! Phase timing and a scenario deadline for the browser range tests.
//!
//! Each test names its phases (fixture construction, listener startup, and
//! every stream wait). The clock writes one stderr line per phase, so the
//! captured output of a run that nextest terminates still shows the last phase
//! that started. Every await runs under one scenario deadline set below the
//! kill window, so a stalled stream fails with the operation it was waiting on.

use std::{
    fmt::{self, Display},
    future::Future,
    time::{Duration, Instant},
};

use eyre::{Result, eyre};

/// Bounds a browser range scenario below nextest's 20 s kill window.
pub(super) const SCENARIO_DEADLINE: Duration = Duration::from_secs(18);

pub(super) struct ScenarioClock {
    scenario: &'static str,
    started: Instant,
    deadline: Instant,
    budget: Duration,
}

impl ScenarioClock {
    pub(super) fn start(scenario: &'static str) -> Self {
        Self::with_budget(scenario, SCENARIO_DEADLINE)
    }

    pub(super) fn with_budget(scenario: &'static str, budget: Duration) -> Self {
        let started = Instant::now();
        Self {
            scenario,
            started,
            deadline: started + budget,
            budget,
        }
    }

    /// Runs a synchronous phase, such as fixture construction, and reports its
    /// duration. A blocking phase cannot be interrupted, so the deadline is
    /// checked once it returns.
    pub(super) fn run<T>(&self, phase: &str, work: impl FnOnce() -> Result<T>) -> Result<T> {
        self.report(format_args!("start {phase}"));
        let phase_started = Instant::now();
        let outcome = work()?;
        self.report(format_args!(
            "done {phase} in {:.3}s",
            phase_started.elapsed().as_secs_f64()
        ));
        if Instant::now() > self.deadline {
            return Err(self.expired(phase));
        }
        Ok(outcome)
    }

    /// Awaits `wait` until the scenario deadline and names `operation` if the
    /// deadline expires first.
    pub(super) async fn wait_for<T>(
        &self,
        operation: impl Display,
        wait: impl Future<Output = Result<T>>,
    ) -> Result<T> {
        self.report(format_args!("start {operation}"));
        let phase_started = Instant::now();
        let outcome = tokio::time::timeout_at(self.deadline.into(), wait)
            .await
            .map_err(|_| self.expired(&operation))??;
        self.report(format_args!(
            "done {operation} in {:.3}s",
            phase_started.elapsed().as_secs_f64()
        ));
        Ok(outcome)
    }

    fn expired(&self, operation: impl Display) -> eyre::Report {
        eyre!(
            "{}: the {:?} scenario deadline expired after {:.3}s while waiting for {operation}",
            self.scenario,
            self.budget,
            self.started.elapsed().as_secs_f64()
        )
    }

    #[allow(
        clippy::print_stderr,
        reason = "Phase lines stay in the captured output of a test that nextest terminates."
    )]
    fn report(&self, line: fmt::Arguments<'_>) {
        eprintln!(
            "[{} +{:.3}s] {line}",
            self.scenario,
            self.started.elapsed().as_secs_f64()
        );
    }
}
