//! Hold background recording to one eighth of a core while its worker
//! competes for CPU, without discarding the batch it is resolving.
//!
//! Under contention every unit of CPU time the worker uses since it last
//! resumed is owed back as seven units of time off the CPU. Time the worker
//! spent waiting in the run queue during that sample already counts, so the
//! sleep it owes is seven times its CPU time less that wait, and CPU, queue
//! wait, and sleep span at least eight times the CPU used. Time spent waiting
//! on a disk never pays the debt down: it only lowers the share further.
//!
//! Two queue delays within 80 ms of awake time start contention, and 16 ms of
//! awake time without one ends it and drops the debt. The debt is bounded at
//! 100 ms, so one long stretch of work never stalls the worker for long.

use std::{
    thread::ThreadId,
    time::{Duration, Instant},
};

use parking_lot::Mutex;

const SAMPLE_INTERVAL: Duration = Duration::from_millis(2);
const CONTENDED_SAMPLE_INTERVAL: Duration = Duration::from_micros(500);
const QUEUE_DELAY: Duration = Duration::from_micros(150);
/// A sample shows CPU demand only when the worker also waited for a CPU at
/// least this fraction of the time it ran.
const QUEUE_SHARE_OF_CPU: u32 = 16;
/// Awake time within which a second queue delay starts contention.
const ENTRY_INTERVAL: Duration = Duration::from_millis(80);
/// Awake time without a new queue delay after which contention has ended.
const EXIT_AWAKE_INTERVAL: Duration = Duration::from_millis(16);
/// Time off the CPU owed per unit of CPU time under contention: one core
/// divided by the one-eighth share, less the CPU time itself.
const SLEEP_PER_CPU: u32 = 7;
/// Most sleep the worker owes at once, so neither a long stretch of work
/// nor a counter jump stalls it.
const MAX_OWED: Duration = Duration::from_millis(100);
/// Longest single sleep, so a stop ends a wait promptly.
const CANCEL_POLL_INTERVAL: Duration = Duration::from_millis(20);

#[derive(Debug, Default)]
pub(super) struct BackgroundPacing {
    schedule: Mutex<Schedule>,
    /// The thread whose step already set the baseline for the next run.
    step: Option<ThreadId>,
}

impl BackgroundPacing {
    /// Starts charging this thread's CPU time, including work before the
    /// next run such as catching a secondary up, and first waits out the
    /// sleep the previous step still owes.
    pub(super) fn begin_step(&mut self, stopped: impl Fn() -> bool) {
        let now = Instant::now();
        let schedule = self.schedule.get_mut();
        schedule.rebase(now, Usage::read());
        self.step = Some(std::thread::current().id());
        let wait = schedule.settle(now);
        if !wait.is_zero() {
            let woke = sleep_until(now + wait, stopped, Instant::now, std::thread::sleep);
            schedule.wake(now, woke);
        }
    }

    /// Ends a step whether or not it reached a run, so a step that returned
    /// early leaves no baseline for a later run to continue.
    pub(super) fn end_step(&mut self) {
        self.step = None;
        self.schedule.get_mut().resume = None;
    }

    pub(super) fn begin_run(&mut self) {
        // Runs may land on different blocking threads. Charge only CPU used
        // by this step, even when the thread just handled another job.
        if self.step.take() != Some(std::thread::current().id()) {
            self.schedule
                .get_mut()
                .rebase(Instant::now(), Usage::read());
        }
    }

    /// Charges the CPU time the run used after its last checkpoint. The
    /// next step waits it out, so the commit is not delayed.
    pub(super) fn end_run(&mut self) {
        let schedule = self.schedule.get_mut();
        schedule.charge_tail(Instant::now(), Usage::read());
    }

    pub(super) fn yield_if_contended(&self, stopped: impl Fn() -> bool) {
        let now = Instant::now();
        let wait = self.schedule.lock().delay(now, Usage::read);
        if wait.is_zero() {
            return;
        }
        let woke = sleep_until(now + wait, stopped, Instant::now, std::thread::sleep);
        self.schedule.lock().wake(now, woke);
    }

    /// Whether no step is armed and no run baseline is held.
    #[cfg(test)]
    pub(super) fn is_idle(&mut self) -> bool {
        self.step.is_none() && self.schedule.get_mut().resume.is_none()
    }
}

/// Sleeps until `deadline` or a stop, and returns when it woke.
///
/// It sleeps at most [`CANCEL_POLL_INTERVAL`] at a time, and each slice aims
/// at the deadline itself, so a late wake-up shortens the next slice instead
/// of adding up.
fn sleep_until(
    deadline: Instant,
    stopped: impl Fn() -> bool,
    mut clock: impl FnMut() -> Instant,
    mut sleep: impl FnMut(Duration),
) -> Instant {
    loop {
        let now = clock();
        if now >= deadline || stopped() {
            return now;
        }
        sleep((deadline - now).min(CANCEL_POLL_INTERVAL));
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
    /// When the worker last resumed and its counters then.
    resume: Option<(Instant, Usage)>,
    /// Time off the CPU charged but not yet taken.
    owed: Duration,
    /// When the worker last waited for CPU, moved later by its own sleeps so
    /// the entry and exit intervals measure awake time.
    last_delay: Option<Instant>,
    contended: bool,
}

impl Schedule {
    fn rebase(&mut self, now: Instant, usage: Option<Usage>) {
        self.resume = usage.map(|usage| (now, usage));
    }

    fn delay(&mut self, now: Instant, read: impl FnOnce() -> Option<Usage>) -> Duration {
        let Some((resume, _)) = self.resume else {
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
        self.charge(now, usage);
        self.settle(now)
    }

    fn charge_tail(&mut self, now: Instant, usage: Option<Usage>) {
        if self.resume.is_none() {
            return;
        }
        match usage {
            Some(usage) => self.charge(now, usage),
            None => *self = Self::default(),
        }
        self.resume = None;
    }

    /// Charges the CPU time used since the worker resumed, less the time it
    /// waited in the run queue meanwhile. Time on a disk never reduces the
    /// charge.
    fn charge(&mut self, now: Instant, usage: Usage) {
        let Some((since, previous)) = self.resume.replace((now, usage)) else {
            return;
        };
        let running = usage.running.saturating_sub(previous.running);
        let queued = usage.queued.saturating_sub(previous.queued);
        // A long sample collects stray preemptions even on an idle machine.
        if queued >= QUEUE_DELAY.max(running / QUEUE_SHARE_OF_CPU) {
            // The delay fell somewhere in this sample, so only the quiet time
            // before the sample began can end contention. A single
            // preemption also occurs on an otherwise idle machine, so it
            // takes a second delay within the entry interval to start.
            self.expire_contention(since);
            self.contended = self.last_delay.is_some();
            self.last_delay = Some(now);
        } else {
            self.expire_contention(now);
        }
        if self.contended {
            let sample_owed = running.saturating_mul(SLEEP_PER_CPU).saturating_sub(queued);
            self.owed = self.owed.saturating_add(sample_owed).min(MAX_OWED);
        }
    }

    /// Returns the sleep owed, to take now.
    fn settle(&mut self, now: Instant) -> Duration {
        self.expire_contention(now);
        let wait = std::mem::take(&mut self.owed);
        if self.contended { wait } else { Duration::ZERO }
    }

    /// Records a sleep that began at `slept_from` and ended at `woke`: the
    /// next sample starts at the actual wake-up, and the sleep does not count
    /// toward the awake time that ends contention.
    fn wake(&mut self, slept_from: Instant, woke: Instant) {
        if let Some((resume, _)) = &mut self.resume {
            *resume = woke;
        }
        if let Some(last) = &mut self.last_delay {
            *last += woke.saturating_duration_since(slept_from);
        }
    }

    fn expire_contention(&mut self, now: Instant) {
        let Some(last) = self.last_delay else {
            return;
        };
        let quiet = now.saturating_duration_since(last);
        if self.contended && quiet >= EXIT_AWAKE_INTERVAL {
            self.contended = false;
            self.owed = Duration::ZERO;
        }
        if quiet >= ENTRY_INTERVAL {
            self.last_delay = None;
        }
    }
}

#[cfg(test)]
mod tests {
    use std::cell::Cell;

    use super::*;

    fn usage(running_ms: u64, queued_ms: u64) -> Usage {
        Usage {
            running: Duration::from_millis(running_ms),
            queued: Duration::from_millis(queued_ms),
        }
    }

    fn contended(start: Instant) -> Schedule {
        Schedule {
            resume: Some((start, usage(0, 0))),
            owed: Duration::ZERO,
            last_delay: Some(start),
            contended: true,
        }
    }

    /// Samples at `now` and sleeps exactly the delay owed, returning it.
    fn paced(schedule: &mut Schedule, now: Instant, counters: Usage) -> Duration {
        let wait = schedule.delay(now, || Some(counters));
        if !wait.is_zero() {
            schedule.wake(now, now + wait);
        }
        wait
    }

    #[test]
    fn a_busy_worker_yields_in_place_and_recovers_after_quiet_samples() {
        let mut schedule = Schedule::default();
        let start = Instant::now();
        schedule.rebase(start, Some(usage(0, 0)));
        let mut at = |millis, running, queued| {
            paced(
                &mut schedule,
                start + Duration::from_millis(millis),
                usage(running, queued),
            )
            .as_millis()
        };
        assert_eq!(at(0, 0, 0), 0);
        assert_eq!(at(2, 2, 0), 0);
        // The first queue delay alone is not contention.
        assert_eq!(at(5, 4, 1), 0);
        // The second within 80 ms is: two milliseconds of CPU owe fourteen,
        // less the millisecond spent in the run queue.
        assert_eq!(at(8, 6, 2), 13);
        // The 13 ms sleep is not awake time, so 16 ms of wall time after the
        // last queue delay does not end contention.
        assert_eq!(at(24, 8, 2), 14);
        // 16 ms of awake time after the last queue delay ends it, although
        // 44 ms of wall time passed.
        assert_eq!(at(52, 10, 2), 0);
        assert_eq!(at(56, 14, 2), 0);
    }

    #[test]
    fn entry_and_exit_use_separate_awake_windows() {
        let start = Instant::now();
        let ms = Duration::from_millis;

        // Two queue delays 70 ms apart start contention: longer than the
        // exit window, shorter than the entry window.
        let mut entering = Schedule::default();
        entering.rebase(start, Some(usage(0, 0)));
        assert!(
            entering
                .delay(start + ms(2), || Some(usage(1, 1)))
                .is_zero()
        );
        assert!(
            entering
                .delay(start + ms(40), || Some(usage(20, 1)))
                .is_zero()
        );
        assert_eq!(
            entering.delay(start + ms(72), || Some(usage(22, 2))),
            ms(13)
        );
        assert!(entering.contended);

        // Two queue delays more than 80 ms apart do not.
        let mut sparse = Schedule::default();
        sparse.rebase(start, Some(usage(0, 0)));
        assert!(sparse.delay(start + ms(2), || Some(usage(1, 1))).is_zero());
        assert!(
            sparse
                .delay(start + ms(84), || Some(usage(20, 1)))
                .is_zero()
        );
        assert!(
            sparse
                .delay(start + ms(87), || Some(usage(22, 2)))
                .is_zero()
        );
        assert!(!sparse.contended);

        // Once contended, 16 ms of awake time without a queue delay ends
        // contention and drops the debt.
        let owing = || {
            let mut schedule = contended(start);
            schedule.charge_tail(start + ms(5), Some(usage(3, 1)));
            assert_eq!(schedule.owed, ms(20));
            schedule
        };
        assert_eq!(owing().settle(start + ms(20)), ms(20));
        let mut exited = owing();
        assert!(exited.settle(start + ms(21)).is_zero());
        assert!(!exited.contended);
        assert!(exited.owed.is_zero());
        // A queue delay still inside the entry window starts it again.
        exited.rebase(start + ms(21), Some(usage(3, 1)));
        assert_eq!(exited.delay(start + ms(24), || Some(usage(4, 2))), ms(6));
        assert!(exited.contended);
    }

    #[test]
    fn an_io_stall_does_not_erase_the_backoff() {
        let start = Instant::now();
        let ms = Duration::from_millis;
        let mut schedule = contended(start);
        // 2 ms of CPU across 50 ms spent mostly waiting on a disk, with a
        // 1 ms queue delay that renews contention, owes 14 ms less the queue
        // delay: the disk wait pays nothing.
        assert_eq!(paced(&mut schedule, start + ms(50), usage(2, 1)), ms(13));
        // Time in the run queue is already time off the CPU, so it counts.
        assert_eq!(paced(&mut schedule, start + ms(93), usage(4, 3)), ms(12));
        // A sample that waited in the queue longer than it owes takes no
        // sleep, but stays contended.
        assert!(paced(&mut schedule, start + ms(106), usage(5, 13)).is_zero());
        assert!(schedule.contended);
    }

    #[test]
    fn checkpoints_further_apart_than_the_quiet_interval_still_detect_contention() {
        let start = Instant::now();
        let mut schedule = Schedule::default();
        schedule.rebase(start, Some(usage(0, 0)));
        // Each 130 ms sample holds 10 ms of CPU and 10 ms in the run queue.
        assert!(
            schedule
                .delay(start + Duration::from_millis(130), || Some(usage(10, 10)))
                .is_zero()
        );
        assert_eq!(
            schedule.delay(start + Duration::from_millis(260), || Some(usage(20, 20))),
            Duration::from_millis(60)
        );
    }

    #[test]
    fn stray_preemptions_in_a_long_sample_are_not_contention() {
        let start = Instant::now();
        let mut schedule = Schedule::default();
        schedule.rebase(start, Some(usage(0, 0)));
        let mut at = start;
        for sample in 1..=10 {
            at += Duration::from_millis(100);
            // 1 ms of queueing for each 30 ms of CPU.
            let delay = schedule.delay(at, || Some(usage(30 * sample, sample)));
            assert!(delay.is_zero());
        }
        assert!(!schedule.contended);
    }

    #[test]
    fn a_contended_worker_yields_after_half_a_millisecond_of_cpu() {
        let start = Instant::now();
        let mut schedule = contended(start);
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
    fn the_debt_is_capped_at_100_ms_and_repaid_in_full() {
        let start = Instant::now();
        let ms = Duration::from_millis;
        let mut schedule = contended(start);
        // 10 ms of CPU in one stretch, mostly on a disk, owes 69 ms.
        assert_eq!(paced(&mut schedule, start + ms(60), usage(10, 1)), ms(69));
        // A contended stretch of 200 ms of CPU owes at most 100 ms.
        let at = start + ms(400);
        let wait = schedule.delay(at, || Some(usage(210, 51)));
        assert_eq!(wait, MAX_OWED);
        assert!(schedule.owed.is_zero());
        // The whole capped debt is slept, to its deadline.
        let clock = Cell::new(at);
        let woke = sleep_until(
            at + wait,
            || false,
            || clock.get(),
            |slice| clock.set(clock.get() + slice),
        );
        assert_eq!(woke, at + MAX_OWED);
        schedule.wake(at, woke);
        assert_eq!(schedule.last_delay, Some(at + MAX_OWED));
        // A run's tail is capped the same way.
        schedule.charge_tail(woke + ms(1), Some(usage(400, 51)));
        assert_eq!(schedule.owed, MAX_OWED);
        assert_eq!(schedule.settle(woke + ms(1)), MAX_OWED);
    }

    #[test]
    fn a_sleep_overshoot_restarts_the_sample_at_the_wake_up() {
        let start = Instant::now();
        let ms = Duration::from_millis;
        let mut schedule = contended(start);
        let at = start + ms(1);
        let wait = schedule.delay(at, || Some(usage(1, 0)));
        assert_eq!(wait, ms(7));
        // The sleep overshoots its deadline by 5 ms.
        let woke = at + wait + ms(5);
        schedule.wake(at, woke);
        assert_eq!(schedule.resume.map(|(resume, _)| resume), Some(woke));
        // The whole 12 ms asleep is not awake time.
        assert_eq!(schedule.last_delay, Some(start + ms(12)));
        // The next check right after waking reads no counters.
        let mut sampled = false;
        let delay = schedule.delay(woke + Duration::from_micros(100), || {
            sampled = true;
            None
        });
        assert!(delay.is_zero());
        assert!(!sampled);
        assert!(schedule.contended);
    }

    /// Simulates a worker that alternates CPU work and disk reads on a host
    /// that keeps it waiting for CPU.
    ///
    /// Returns its CPU time and the wall time it took from its first sleep,
    /// after which every sample is charged, and the same over the whole run.
    fn simulate(
        cpu_per_unit: Duration,
        io_per_unit: Duration,
        units: u32,
    ) -> ((Duration, Duration), (Duration, Duration)) {
        let start = Instant::now();
        let mut schedule = Schedule::default();
        schedule.rebase(start, Some(usage(0, 0)));
        let mut now = start;
        let mut counters = Usage::default();
        let mut paced_from = None;
        for unit in 0..units {
            // A long unpaced stretch every hundred units.
            let cpu = if unit % 100 == 99 {
                cpu_per_unit * 40
            } else {
                cpu_per_unit
            };
            let queued = Duration::from_micros(200);
            counters.running += cpu;
            counters.queued += queued;
            now += cpu + queued + io_per_unit;
            let wait = paced(&mut schedule, now, counters);
            now += wait;
            if !wait.is_zero() && paced_from.is_none() {
                paced_from = Some((counters.running, now));
            }
        }
        let (running_from, paced_start) = paced_from.unwrap_or((counters.running, now));
        (
            (
                counters.running.saturating_sub(running_from),
                now - paced_start,
            ),
            (counters.running, now - start),
        )
    }

    #[test]
    fn a_contended_worker_stays_within_its_share_and_advances() {
        for (cpu, io) in [
            (Duration::from_micros(300), Duration::ZERO),
            (Duration::from_micros(300), Duration::from_millis(3)),
            (Duration::from_micros(100), Duration::from_millis(20)),
        ] {
            let ((running, wall), (total_running, total_wall)) = simulate(cpu, io, 3_000);
            assert!(!running.is_zero(), "never paced for {cpu:?} and {io:?}");
            // Once paced, CPU, queue wait, and sleep span at least eight
            // times the CPU used.
            assert!(
                wall >= running * 8,
                "{running:?} of CPU in {wall:?} for {cpu:?} and {io:?}"
            );
            // Pacing adds only the sleep it owes, so the worker keeps at
            // least an eighth of the speed it has with the same I/O.
            let share = total_running.as_secs_f64() / total_wall.as_secs_f64();
            let unpaced = cpu.as_secs_f64() / (cpu + io + Duration::from_micros(200)).as_secs_f64();
            assert!(
                share >= unpaced / 8.0,
                "share {share} below the floor for {cpu:?} and {io:?}"
            );
        }
    }

    #[test]
    fn an_idle_host_never_delays_the_worker() {
        let start = Instant::now();
        let mut schedule = Schedule::default();
        schedule.rebase(start, Some(usage(0, 0)));
        for millis in 1..=1_000 {
            // One isolated preemption a second is not contention.
            let queued = u64::from(millis == 500);
            let delay = schedule.delay(start + Duration::from_millis(millis * 2), || {
                Some(usage(millis * 2, queued))
            });
            assert!(delay.is_zero());
        }
    }

    #[test]
    fn sparse_checks_and_unavailable_counters_do_not_delay_a_run() {
        let start = Instant::now();
        let mut schedule = Schedule::default();
        schedule.rebase(start, Some(usage(1, 0)));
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
        assert!(schedule.resume.is_none());
    }

    #[test]
    fn changing_workers_does_not_charge_another_jobs_cpu_or_queue_time() {
        let start = Instant::now();
        let mut schedule = Schedule::default();
        schedule.rebase(start, Some(usage(1, 0)));
        let _ = schedule.delay(start + SAMPLE_INTERVAL, || Some(usage(2, 1)));
        schedule.rebase(start + SAMPLE_INTERVAL * 2, Some(usage(500, 300)));
        let delay = schedule.delay(start + SAMPLE_INTERVAL * 3, || Some(usage(502, 300)));
        assert!(delay.is_zero());
        assert!(!schedule.contended);
    }

    #[test]
    fn a_runs_tail_is_owed_to_the_next_step_unless_contention_ended() {
        let start = Instant::now();
        let mut schedule = contended(start);
        schedule.charge_tail(start + Duration::from_millis(5), Some(usage(3, 1)));
        assert!(schedule.resume.is_none());
        assert_eq!(schedule.owed, Duration::from_millis(20));
        let mut next = schedule;
        let step = start + Duration::from_millis(10);
        next.rebase(step, Some(usage(9, 9)));
        assert_eq!(next.settle(step), Duration::from_millis(20));

        let mut idle = contended(start);
        idle.charge_tail(start + Duration::from_millis(5), Some(usage(3, 1)));
        let later = start + Duration::from_secs(1);
        idle.rebase(later, Some(usage(9, 9)));
        assert!(idle.settle(later).is_zero());
        assert!(!idle.contended);
    }

    #[test]
    fn a_step_sets_the_baseline_its_run_continues_on_the_same_thread() {
        let mut pacing = BackgroundPacing::default();
        pacing.begin_step(|| false);
        let stepped = pacing.schedule.get_mut().resume.map(|(at, _)| at);
        pacing.begin_run();
        assert_eq!(pacing.schedule.get_mut().resume.map(|(at, _)| at), stepped);
        assert!(pacing.step.is_none());
        // A run without a step on this thread takes its own baseline.
        std::thread::sleep(Duration::from_millis(1));
        pacing.begin_run();
        let rebased = pacing.schedule.get_mut().resume.map(|(at, _)| at);
        assert!(stepped.is_none() || rebased > stepped);
    }

    #[test]
    fn a_step_that_ends_without_a_run_leaves_no_baseline() {
        let mut pacing = BackgroundPacing::default();
        pacing.begin_step(|| false);
        assert_eq!(pacing.step, Some(std::thread::current().id()));
        pacing.end_step();
        assert!(pacing.is_idle());
        // Ending a step after its run is harmless.
        pacing.begin_step(|| false);
        pacing.begin_run();
        pacing.end_run();
        pacing.end_step();
        assert!(pacing.is_idle());
    }

    #[test]
    fn a_wait_sleeps_to_its_deadline_in_bounded_slices() {
        let start = Instant::now();
        let clock = Cell::new(start);
        let mut slices = Vec::new();
        // Each slice wakes 3 ms late; the deadline absorbs it.
        let woke = sleep_until(
            start + Duration::from_millis(100),
            || false,
            || clock.get(),
            |slice| {
                slices.push(slice);
                clock.set(clock.get() + slice + Duration::from_millis(3));
            },
        );
        let ms = Duration::from_millis;
        assert_eq!(slices, [ms(20), ms(20), ms(20), ms(20), ms(8)]);
        assert_eq!(woke, start + ms(103));
    }

    #[test]
    fn cancellation_ends_a_wait_after_the_current_slice() {
        let start = Instant::now();
        let clock = Cell::new(start);
        let stopped = Cell::new(false);
        let mut slept = Duration::ZERO;
        let woke = sleep_until(
            start + MAX_OWED,
            || stopped.get(),
            || clock.get(),
            |slice| {
                slept += slice;
                clock.set(clock.get() + slice);
                stopped.set(true);
            },
        );
        assert_eq!(slept, CANCEL_POLL_INTERVAL);
        assert_eq!(woke, start + CANCEL_POLL_INTERVAL);
    }
}
