//! Yield during a long resolution without discarding the current batch.

use std::time::{Duration, Instant};

use parking_lot::Mutex;

const SAMPLE_INTERVAL: Duration = Duration::from_millis(2);
const CONTENDED_SAMPLE_INTERVAL: Duration = Duration::from_micros(500);
const QUEUE_DELAY: Duration = Duration::from_micros(150);
const BUSY_INTERVAL: Duration = Duration::from_millis(80);
const MAX_WAIT: Duration = Duration::from_millis(16);

#[derive(Debug, Default)]
pub(super) struct BackgroundPacing(Mutex<Schedule>);

impl BackgroundPacing {
    pub(super) fn begin_run(&mut self) {
        // Runs may land on different blocking threads. Charge only CPU
        // used by this run, even when the thread just handled another job.
        self.0.get_mut().begin_run(Instant::now(), Usage::read());
    }

    pub(super) fn yield_if_contended(&self, stopped: impl Fn() -> bool) {
        let delay = self.0.lock().delay(Instant::now(), Usage::read);
        wait_while_running(delay, stopped, std::thread::sleep);
    }
}

fn wait_while_running(
    mut left: Duration,
    stopped: impl Fn() -> bool,
    mut sleep: impl FnMut(Duration),
) {
    while !left.is_zero() && !stopped() {
        let slice = left.min(SAMPLE_INTERVAL);
        sleep(slice);
        left -= slice;
    }
}

/// Linux schedstat counts CPU time separately from the time a thread was
/// runnable but waiting for CPU. Waiting on a disk does not indicate CPU demand.
#[derive(Clone, Copy, Debug, Default)]
struct Usage {
    running: Duration,
    queued: Duration,
}

impl Usage {
    fn read() -> Option<Self> {
        let counters = std::fs::read_to_string("/proc/thread-self/schedstat").ok()?;
        let mut fields = counters.split_ascii_whitespace();
        Some(Self {
            running: Duration::from_nanos(fields.next()?.parse().ok()?),
            queued: Duration::from_nanos(fields.next()?.parse().ok()?),
        })
    }
}

#[derive(Debug, Default)]
struct Schedule {
    previous: Option<(Instant, Usage)>,
    last_delay: Option<Instant>,
    contended: bool,
}

impl Schedule {
    fn begin_run(&mut self, now: Instant, usage: Option<Usage>) {
        self.previous = usage.map(|usage| (now, usage));
    }

    fn delay(&mut self, now: Instant, read: impl FnOnce() -> Option<Usage>) -> Duration {
        let Some((resume, previous)) = self.previous else {
            return Duration::ZERO;
        };
        let interval = if self.contended {
            CONTENDED_SAMPLE_INTERVAL
        } else {
            SAMPLE_INTERVAL
        };
        if now.saturating_duration_since(resume) < interval {
            return Duration::ZERO;
        }
        let Some(usage) = read() else {
            *self = Self::default();
            return Duration::ZERO;
        };
        self.previous = Some((now, usage));
        // A single preemption also occurs on an otherwise idle machine.
        if self
            .last_delay
            .is_some_and(|last| now - last >= BUSY_INTERVAL)
        {
            self.last_delay = None;
            self.contended = false;
        }
        if usage.queued.saturating_sub(previous.queued) >= QUEUE_DELAY {
            self.contended = self.last_delay.replace(now).is_some();
        }
        if !self.contended {
            return Duration::ZERO;
        }
        // Aim for one eighth of a core. Time already spent off CPU counts
        // towards the wait. Never repay a long read with an unbounded pause.
        let running = usage.running.saturating_sub(previous.running);
        let delay = running
            .saturating_mul(8)
            .saturating_sub(now - resume)
            .min(MAX_WAIT);
        self.previous = Some((now + delay, usage));
        delay
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn usage(running_ms: u64, queued_ms: u64) -> Usage {
        Usage {
            running: Duration::from_millis(running_ms),
            queued: Duration::from_millis(queued_ms),
        }
    }

    #[test]
    fn a_busy_worker_yields_in_place_and_recovers_after_quiet_samples() {
        let mut schedule = Schedule::default();
        let start = Instant::now();
        schedule.begin_run(start, Some(usage(0, 0)));
        let mut at = |millis, running, queued| {
            schedule
                .delay(start + Duration::from_millis(millis), || {
                    Some(usage(running, queued))
                })
                .as_millis()
        };
        assert_eq!(at(0, 0, 0), 0);
        assert_eq!(at(2, 2, 0), 0);
        assert_eq!(at(5, 4, 1), 0);
        assert_eq!(at(8, 6, 2), 13);
        assert_eq!(at(26, 8, 2), 11);
        assert_eq!(at(67, 10, 14), 0);
        assert_eq!(at(87, 30, 14), 16);
        assert_eq!(at(147, 74, 14), 0);
        assert_eq!(at(150, 76, 15), 0);
    }

    #[test]
    fn a_contended_worker_yields_after_half_a_millisecond_of_cpu() {
        let start = Instant::now();
        let mut schedule = Schedule {
            previous: Some((start, usage(0, 0))),
            last_delay: Some(start),
            contended: true,
        };
        let running = Duration::from_micros(500);
        let delay = schedule.delay(start + running, || {
            Some(Usage {
                running,
                queued: Duration::ZERO,
            })
        });
        assert_eq!(delay, Duration::from_micros(3_500));
    }

    #[test]
    fn sparse_checks_and_unavailable_counters_do_not_delay_a_run() {
        let start = Instant::now();
        let mut schedule = Schedule::default();
        schedule.begin_run(start, Some(usage(1, 0)));
        let mut sampled = false;
        assert_eq!(
            schedule.delay(start, || {
                sampled = true;
                None
            }),
            Duration::ZERO
        );
        assert!(!sampled);
        let later = start + Duration::from_millis(20);
        assert_eq!(schedule.delay(later, || Some(usage(2, 2))), Duration::ZERO);
        assert_eq!(
            schedule.delay(later + SAMPLE_INTERVAL, || None),
            Duration::ZERO
        );
        assert_eq!(
            schedule.delay(later + SAMPLE_INTERVAL * 2, || Some(usage(6, 2))),
            Duration::ZERO
        );
        assert!(schedule.previous.is_none());
    }

    #[test]
    fn changing_workers_does_not_charge_another_jobs_cpu_or_queue_time() {
        let start = Instant::now();
        let mut schedule = Schedule::default();
        schedule.begin_run(start, Some(usage(1, 0)));
        let _ = schedule.delay(start + SAMPLE_INTERVAL, || Some(usage(2, 1)));
        schedule.begin_run(start + SAMPLE_INTERVAL * 2, Some(usage(500, 300)));
        let delay = schedule.delay(start + SAMPLE_INTERVAL * 3, || Some(usage(502, 300)));
        assert!(delay.is_zero());
        assert!(!schedule.contended);
    }

    #[test]
    fn cancellation_ends_a_wait_after_the_current_slice() {
        let stopped = std::cell::Cell::new(false);
        let mut slept = Duration::ZERO;
        wait_while_running(
            MAX_WAIT,
            || stopped.get(),
            |duration| {
                slept += duration;
                stopped.set(true);
            },
        );
        assert_eq!(slept, SAMPLE_INTERVAL);
    }
}
