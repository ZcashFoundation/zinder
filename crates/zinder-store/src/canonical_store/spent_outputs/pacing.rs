//! Hold background recording to one eighth of a core while its worker
//! competes for CPU, without discarding the batch it is resolving.
//!
//! Under contention the worker keeps a debt of wall time, a token bucket
//! that never holds tokens. Each sample adds eight times the CPU time the
//! worker used since the last one and subtracts the wall time since the debt
//! last moved, however the worker spent it: on the CPU, in the run queue, on
//! a disk, asleep, or between steps. The debt never drops below zero, so an
//! idle stretch repays debt but banks no credit for a later burst. Summed
//! over samples, eight times the CPU used is at most the wall time plus the
//! debt still owed. A wait repays the whole debt before the worker resumes,
//! so whenever it resumes it has used at most one eighth of the wall time
//! since contention began.
//!
//! A wait sleeps toward a fixed deadline at most 20 ms at a time and ends
//! early on a stop. The debt a stop leaves unpaid carries to the next step,
//! less the wall time until then.
//!
//! Two queue delays within 80 ms start contention, each at least 150
//! microseconds and one sixteenth of the sample's CPU time. A queue delay of
//! 20 microseconds and one sixteenth renews it. The counters carry across a
//! sleep, so a wait for a CPU on waking counts in the next sample. Contention
//! ends, and drops any debt, only after 16 ms of the worker's CPU time
//! without a renewing delay; disk waits and the gaps between steps add no CPU
//! time, so neither ends it.

use std::{
    thread::ThreadId,
    time::{Duration, Instant},
};

use parking_lot::Mutex;

const SAMPLE_INTERVAL: Duration = Duration::from_millis(2);
const CONTENDED_SAMPLE_INTERVAL: Duration = Duration::from_micros(500);
/// Shortest queue delay that can start contention, so a stray preemption in
/// a short sample does not.
const ENTRY_QUEUE_DELAY: Duration = Duration::from_micros(150);
/// Shortest queue delay that renews contention. Contended samples are
/// short, so a steady share of queueing renews it even when each sample's
/// delay is below [`ENTRY_QUEUE_DELAY`].
const RENEWAL_QUEUE_DELAY: Duration = Duration::from_micros(20);
/// A sample shows CPU demand only when the worker also waited for a CPU at
/// least this fraction of the time it ran.
const QUEUE_SHARE_OF_CPU: u32 = 16;
/// Wall time within which a second queue delay starts contention.
const ENTRY_INTERVAL: Duration = Duration::from_millis(80);
/// CPU time without a renewing queue delay after which contention has ended.
const EXIT_CPU: Duration = Duration::from_millis(16);
/// Wall time each unit of CPU time must span under contention: one core
/// divided by the one-eighth share.
const WALL_PER_CPU: u32 = 8;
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
    /// debt the previous step left, less the wall time since.
    pub(super) fn begin_step(&mut self, stopped: impl Fn() -> bool) {
        let schedule = self.schedule.get_mut();
        let deadline = schedule.begin(read_counters());
        self.step = Some(std::thread::current().id());
        if let Some(deadline) = deadline {
            let woke = sleep_until(deadline, stopped, Instant::now, std::thread::sleep);
            schedule.elapse(woke);
        }
    }

    /// Ends a step whether or not it reached a run. A step that returned
    /// early is charged for the CPU time it used, and leaves no baseline for
    /// a later run to continue.
    pub(super) fn end_step(&mut self) {
        let schedule = self.schedule.get_mut();
        if self.step.take() == Some(std::thread::current().id()) {
            schedule.charge_tail(read_counters);
        }
        schedule.baseline = None;
    }

    pub(super) fn begin_run(&mut self) {
        // Runs may land on different blocking threads. Charge only CPU used
        // by this step, even when the thread just handled another job.
        if self.step.take() != Some(std::thread::current().id()) {
            self.schedule.get_mut().rebase(read_counters());
        }
    }

    /// Charges the CPU time the run used after its last checkpoint. The
    /// next step waits it out, so the commit is not delayed.
    pub(super) fn end_run(&mut self) {
        self.schedule.get_mut().charge_tail(read_counters);
    }

    pub(super) fn yield_if_contended(&self, stopped: impl Fn() -> bool) {
        let Some(deadline) = self.schedule.lock().delay(Instant::now(), read_counters) else {
            return;
        };
        let woke = sleep_until(deadline, stopped, Instant::now, std::thread::sleep);
        self.schedule.lock().elapse(woke);
    }

    /// Whether no step is armed and no run baseline is held.
    #[cfg(test)]
    pub(super) fn is_idle(&mut self) -> bool {
        self.step.is_none() && self.schedule.get_mut().baseline.is_none()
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
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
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

/// Reads this thread's counters, then the clock that ends their sample.
fn read_counters() -> Option<(Usage, Instant)> {
    let usage = Usage::read()?;
    Some((usage, Instant::now()))
}

#[derive(Debug, Default, PartialEq, Eq)]
struct Schedule {
    /// The counters the next sample is measured from, held only during a
    /// step or a run. They carry across sleeps.
    baseline: Option<Usage>,
    /// Wall time the worker still owes off the CPU. It never drops below
    /// zero, so no credit is banked.
    owed: Duration,
    /// The instant through which wall time has repaid the debt.
    last_at: Option<Instant>,
    /// When the worker last waited for CPU.
    last_delay: Option<Instant>,
    /// CPU time charged since the last renewing queue delay while contended.
    cpu_since_delay: Duration,
    contended: bool,
}

impl Schedule {
    /// Starts a step from `counters` and returns the deadline that repays
    /// what the previous step still owes, less the time since.
    fn begin(&mut self, counters: Option<(Usage, Instant)>) -> Option<Instant> {
        self.rebase(counters);
        self.deadline()
    }

    /// Measures the next sample from `counters`, crediting the wall time
    /// since the debt last moved. Without counters the schedule resets.
    fn rebase(&mut self, counters: Option<(Usage, Instant)>) {
        let Some((usage, at)) = counters else {
            *self = Self::default();
            return;
        };
        self.elapse(at);
        self.baseline = Some(usage);
    }

    /// Charges the sample `read` takes once enough time has passed since
    /// the debt last moved, and returns the deadline that repays it.
    fn delay(
        &mut self,
        now: Instant,
        read: impl FnOnce() -> Option<(Usage, Instant)>,
    ) -> Option<Instant> {
        self.baseline?;
        let last_at = self.last_at?;
        let interval = if self.contended {
            CONTENDED_SAMPLE_INTERVAL
        } else {
            SAMPLE_INTERVAL
        };
        if now.saturating_duration_since(last_at) < interval {
            return None;
        }
        let Some((usage, sampled_at)) = read() else {
            *self = Self::default();
            return None;
        };
        self.charge(usage, sampled_at);
        self.deadline()
    }

    /// Charges what was used since the baseline, if one is held, and clears
    /// it. The next step repays the debt.
    fn charge_tail(&mut self, read: impl FnOnce() -> Option<(Usage, Instant)>) {
        if self.baseline.is_none() {
            return;
        }
        match read() {
            Some((usage, sampled_at)) => self.charge(usage, sampled_at),
            None => *self = Self::default(),
        }
        self.baseline = None;
    }

    /// Charges eight times the CPU time used since the baseline while
    /// contended, then credits the wall time up to `sampled_at`.
    fn charge(&mut self, usage: Usage, sampled_at: Instant) {
        let Some(since) = self.baseline.replace(usage) else {
            return;
        };
        let started = self.last_at.unwrap_or(sampled_at);
        let running = usage.running.saturating_sub(since.running);
        let queued = usage.queued.saturating_sub(since.queued);
        let floor = if self.contended {
            RENEWAL_QUEUE_DELAY
        } else {
            ENTRY_QUEUE_DELAY
        };
        // A long sample collects stray preemptions even on an idle machine.
        if queued >= floor.max(running / QUEUE_SHARE_OF_CPU) {
            // The delay fell somewhere in this sample, so only the time
            // before the sample began counts toward the entry interval. A
            // single preemption also occurs on an otherwise idle machine, so
            // it takes a second delay within that interval to start.
            self.forget_stale_delay(started);
            self.contended |= self.last_delay.is_some();
            self.last_delay = Some(sampled_at);
            self.cpu_since_delay = Duration::ZERO;
        } else {
            self.forget_stale_delay(sampled_at);
            if self.contended {
                self.cpu_since_delay = self.cpu_since_delay.saturating_add(running);
                if self.cpu_since_delay >= EXIT_CPU {
                    self.contended = false;
                    self.owed = Duration::ZERO;
                    self.cpu_since_delay = Duration::ZERO;
                }
            }
        }
        if self.contended {
            self.owed = self
                .owed
                .saturating_add(running.saturating_mul(WALL_PER_CPU));
        }
        self.elapse(sampled_at);
    }

    /// Credits the wall time from the last instant the debt moved to `now`,
    /// never below zero.
    fn elapse(&mut self, now: Instant) {
        if let Some(last_at) = self.last_at {
            self.owed = self
                .owed
                .saturating_sub(now.saturating_duration_since(last_at));
        }
        self.last_at = Some(self.last_at.map_or(now, |last_at| last_at.max(now)));
    }

    /// The instant at which sleeping repays the whole debt, if one is owed.
    fn deadline(&self) -> Option<Instant> {
        if !self.contended || self.owed.is_zero() {
            return None;
        }
        self.last_at?.checked_add(self.owed)
    }

    fn forget_stale_delay(&mut self, at: Instant) {
        if self
            .last_delay
            .is_some_and(|last| at.saturating_duration_since(last) >= ENTRY_INTERVAL)
        {
            self.last_delay = None;
        }
    }
}

#[cfg(test)]
mod tests {
    use std::cell::Cell;

    use super::*;

    fn ms(millis: u64) -> Duration {
        Duration::from_millis(millis)
    }

    fn us(micros: u64) -> Duration {
        Duration::from_micros(micros)
    }

    fn usage(running_ms: u64, queued_ms: u64) -> Usage {
        Usage {
            running: ms(running_ms),
            queued: ms(queued_ms),
        }
    }

    /// Counters as [`read_counters`] returns them, read at `at`.
    #[allow(
        clippy::unnecessary_wraps,
        reason = "it stands in for read_counters, which can fail"
    )]
    fn counters(at: Instant, usage: Usage) -> Option<(Usage, Instant)> {
        Some((usage, at))
    }

    fn contended(start: Instant) -> Schedule {
        Schedule {
            baseline: Some(Usage::default()),
            last_at: Some(start),
            last_delay: Some(start),
            contended: true,
            ..Schedule::default()
        }
    }

    /// Samples `usage` at `at` and returns the sleep it owes from there.
    fn owes(schedule: &mut Schedule, at: Instant, usage: Usage) -> Duration {
        schedule
            .delay(at, || counters(at, usage))
            .map_or(Duration::ZERO, |deadline| deadline - at)
    }

    /// A worker's clock and counters, advanced one sample at a time.
    struct Worker {
        schedule: Schedule,
        start: Instant,
        now: Instant,
        counters: Usage,
        /// Time spent in the run queue after each sleep, before the worker
        /// reads its clock.
        wake_queued: Duration,
    }

    impl Worker {
        fn new(schedule: Schedule, start: Instant) -> Self {
            Self {
                schedule,
                start,
                now: start,
                counters: Usage::default(),
                wake_queued: Duration::ZERO,
            }
        }

        fn waking_after(mut self, wake_queued: Duration) -> Self {
            self.wake_queued = wake_queued;
            self
        }

        /// Runs `running`, waits `queued` for a CPU and `blocked` on a disk,
        /// then sleeps what it owes, returning the sleep.
        fn work(&mut self, running: Duration, queued: Duration, blocked: Duration) -> Duration {
            self.counters.running += running;
            self.counters.queued += queued;
            self.now += running + queued + blocked;
            let (now, sampled) = (self.now, self.counters);
            let Some(deadline) = self.schedule.delay(now, || counters(now, sampled)) else {
                return Duration::ZERO;
            };
            self.counters.queued += self.wake_queued;
            self.now = deadline + self.wake_queued;
            self.schedule.elapse(self.now);
            deadline - now
        }

        fn share(&self) -> f64 {
            self.counters.running.as_secs_f64() / (self.now - self.start).as_secs_f64()
        }
    }

    #[test]
    fn a_busy_worker_yields_in_place_and_recovers_after_quiet_cpu_time() {
        let start = Instant::now();
        let mut schedule = Schedule::default();
        schedule.rebase(counters(start, usage(0, 0)));
        let mut worker = Worker::new(schedule, start);
        assert!(worker.work(ms(2), ms(0), ms(0)).is_zero());
        // The first queue delay alone is not contention.
        assert!(worker.work(ms(2), ms(1), ms(0)).is_zero());
        // The second within 80 ms is: two milliseconds of CPU must span
        // sixteen, and the sample already spans three.
        assert_eq!(worker.work(ms(2), ms(1), ms(0)), ms(13));
        // A 50 ms disk wait is time off the CPU, so it repays the sample's
        // debt. It is not CPU time, so contention lasts.
        assert!(worker.work(ms(2), ms(0), ms(50)).is_zero());
        assert!(worker.schedule.contended);
        for _ in 0..6 {
            assert_eq!(worker.work(ms(2), ms(0), ms(0)), ms(14));
        }
        assert!(worker.schedule.contended);
        // 16 ms of CPU time after the last queue delay ends it.
        assert!(worker.work(ms(2), ms(0), ms(0)).is_zero());
        assert!(!worker.schedule.contended);
        assert!(worker.work(ms(4), ms(0), ms(0)).is_zero());
    }

    #[test]
    fn two_queue_delays_within_80_ms_start_contention() {
        let start = Instant::now();

        // Two queue delays 71 ms apart start contention.
        let mut entering = Schedule::default();
        entering.rebase(counters(start, usage(0, 0)));
        let at = |millis, running, queued| {
            let instant = start + ms(millis);
            (instant, move || counters(instant, usage(running, queued)))
        };
        let (two, read) = at(2, 1, 1);
        assert!(entering.delay(two, read).is_none());
        let (seventy, read) = at(70, 20, 1);
        assert!(entering.delay(seventy, read).is_none());
        // Two milliseconds of CPU in a 3 ms sample owe 13 ms more.
        let (seventy_three, read) = at(73, 22, 2);
        assert_eq!(
            entering.delay(seventy_three, read),
            Some(seventy_three + ms(13))
        );
        assert!(entering.contended);

        // Two queue delays more than 80 ms apart do not.
        let mut sparse = Schedule::default();
        sparse.rebase(counters(start, usage(0, 0)));
        let (two, read) = at(2, 1, 1);
        assert!(sparse.delay(two, read).is_none());
        let (eighty_four, read) = at(84, 20, 1);
        assert!(sparse.delay(eighty_four, read).is_none());
        let (eighty_seven, read) = at(87, 22, 2);
        assert!(sparse.delay(eighty_seven, read).is_none());
        assert!(!sparse.contended);
    }

    #[test]
    fn disk_waits_and_gaps_between_steps_do_not_end_contention() {
        let start = Instant::now();

        // Under contention each unit of CPU time must span eight of wall
        // time. A sample of 4 ms of CPU and a 20 ms disk wait spans 24 ms of
        // its 32, so it sleeps the other 8. The disk wait repays debt like
        // any time off the CPU, but it is not CPU time, so contention lasts.
        let mut schedule = contended(start);
        assert_eq!(owes(&mut schedule, start + ms(24), usage(4, 0)), ms(8));
        assert!(schedule.contended);

        // A run's tail of 3 ms of CPU in 5 ms owes 19 ms. A one-second pause
        // before the next step repays it, and contention lasts.
        let mut schedule = contended(start);
        schedule.charge_tail(|| counters(start + ms(5), usage(3, 1)));
        assert!(schedule.baseline.is_none());
        assert_eq!(schedule.owed, ms(19));
        let step = start + Duration::from_secs(1);
        assert!(schedule.begin(counters(step, usage(9, 9))).is_none());
        assert!(schedule.owed.is_zero());
        assert!(schedule.contended);

        // Only 16 ms of CPU time without a queue delay ends contention, and
        // drops the debt: 15 ms of CPU in 20 ms still owes 100 ms.
        schedule.charge(usage(24, 9), step + ms(20));
        assert!(schedule.contended);
        assert_eq!(schedule.owed, ms(100));
        schedule.charge(usage(25, 9), step + ms(22));
        assert!(!schedule.contended);
        assert!(schedule.owed.is_zero());
        assert!(schedule.deadline().is_none());
    }

    #[test]
    fn an_io_stall_does_not_erase_the_backoff() {
        let start = Instant::now();
        let mut schedule = contended(start);
        // 10 ms of CPU must span 80 ms of wall time. 10 have passed, so the
        // worker owes a 70 ms sleep.
        assert_eq!(owes(&mut schedule, start + ms(10), usage(10, 0)), ms(70));
        // A stop ends the wait after 20 ms, leaving 50 ms owed.
        schedule.elapse(start + ms(30));
        assert_eq!(schedule.owed, ms(50));
        // 1 ms of CPU then 100 ms on a disk: the stall is time off the CPU,
        // so it repays the 58 ms owed, but the debt stops at zero and the
        // other 43 ms bank nothing.
        assert!(owes(&mut schedule, start + ms(131), usage(11, 0)).is_zero());
        assert!(schedule.owed.is_zero());
        assert!(schedule.contended);
        // So the next burst still owes its full share: 2 ms of CPU must span
        // 16, and time in the run queue is already time off the CPU.
        assert_eq!(owes(&mut schedule, start + ms(134), usage(13, 1)), ms(13));
        schedule.elapse(start + ms(147));
        // A sample that waited in the queue longer than it owes takes no
        // sleep, but stays contended.
        assert!(owes(&mut schedule, start + ms(161), usage(14, 14)).is_zero());
        assert!(schedule.contended);
        // Over the whole stretch, 14 ms of CPU spanned 161 ms of wall time,
        // within an eighth: the stall repaid debt but never let a burst run
        // ahead of its share.
    }

    #[test]
    fn an_idle_gap_repays_debt_and_banks_no_credit() {
        let start = Instant::now();

        // A run's tail of 3 ms of CPU owes 21 ms. The next step, 10 ms
        // later, sleeps the other 11.
        let mut schedule = contended(start);
        schedule.charge_tail(|| counters(start + ms(3), usage(3, 0)));
        assert_eq!(schedule.owed, ms(21));
        let step = start + ms(13);
        assert_eq!(
            schedule.begin(counters(step, usage(3, 0))),
            Some(step + ms(11))
        );

        // A one-second gap repays the debt to zero and banks none of the
        // rest, so 2 ms of CPU right after it still owes 14 ms.
        let mut schedule = contended(start);
        schedule.charge_tail(|| counters(start + ms(3), usage(3, 0)));
        let step = start + ms(1_003);
        assert!(schedule.begin(counters(step, usage(3, 0))).is_none());
        assert!(schedule.owed.is_zero());
        assert_eq!(owes(&mut schedule, step + ms(2), usage(5, 0)), ms(14));
    }

    #[test]
    fn a_steady_queued_worker_sleeps_its_share() {
        let start = Instant::now();
        // Each sample runs 500 microseconds, and the worker waits another
        // 500 for a CPU each time it wakes. The late wake-up repays nothing
        // beyond the debt, so every sample owes 4 ms less the 500
        // microseconds it spans.
        let mut worker = Worker::new(contended(start), start).waking_after(us(500));
        for _ in 0..2_000 {
            assert_eq!(
                worker.work(us(500), Duration::ZERO, Duration::ZERO),
                us(3_500)
            );
        }
        assert!(worker.schedule.contended);
        assert!(worker.share() <= 1.0 / 8.0, "share {}", worker.share());

        // Queueing within the sample is time it already spans, so it sleeps
        // 3 ms and holds exactly an eighth.
        let mut worker = Worker::new(contended(start), start);
        for _ in 0..2_000 {
            assert_eq!(worker.work(us(500), us(500), Duration::ZERO), ms(3));
        }
        assert!(worker.schedule.contended);
        assert!(worker.share() <= 1.0 / 8.0, "share {}", worker.share());
    }

    #[test]
    fn wake_up_queueing_renews_contention() {
        let start = Instant::now();
        // A worker that wakes promptly and never waits for a CPU shows no
        // renewing delay, so after 16 ms of CPU time contention ends.
        let mut prompt = Worker::new(contended(start), start);
        for _ in 0..31 {
            assert_eq!(
                prompt.work(us(500), Duration::ZERO, Duration::ZERO),
                us(3_500)
            );
        }
        assert!(
            prompt
                .work(us(500), Duration::ZERO, Duration::ZERO)
                .is_zero()
        );
        assert!(!prompt.schedule.contended);

        // One that waits for a CPU each time it wakes counts that wait in the
        // next sample, since its counters carry across the sleep, so it stays
        // paced well past 16 ms of CPU time.
        let mut queued = Worker::new(contended(start), start).waking_after(us(500));
        for _ in 0..200 {
            assert_eq!(
                queued.work(us(500), Duration::ZERO, Duration::ZERO),
                us(3_500)
            );
        }
        assert!(queued.schedule.contended);
        assert_eq!(queued.counters.running, ms(100));
    }

    #[test]
    fn a_steady_share_of_short_queue_delays_keeps_contention() {
        let start = Instant::now();
        // Each contended sample runs 500 microseconds and waits 50 for a
        // CPU: a tenth of its CPU time, below the 150 microseconds that
        // start contention.
        let mut worker = Worker::new(contended(start), start);
        for _ in 0..2_000 {
            assert_eq!(worker.work(us(500), us(50), Duration::ZERO), us(3_450));
        }
        assert!(worker.schedule.contended);
        assert!(worker.share() <= 1.0 / 8.0, "share {}", worker.share());

        // The same delays do not start contention.
        let mut schedule = Schedule::default();
        schedule.rebase(counters(start, usage(0, 0)));
        let mut idle = Worker::new(schedule, start);
        for _ in 0..1_000 {
            assert!(idle.work(ms(2), us(50), Duration::ZERO).is_zero());
        }
        assert!(!idle.schedule.contended);
    }

    #[test]
    fn checkpoints_further_apart_than_the_quiet_interval_still_detect_contention() {
        let start = Instant::now();
        let mut schedule = Schedule::default();
        schedule.rebase(counters(start, usage(0, 0)));
        // Each 130 ms sample holds 10 ms of CPU and 10 ms in the run queue.
        assert!(owes(&mut schedule, start + ms(130), usage(10, 10)).is_zero());
        assert!(!schedule.contended);
        // The second starts contention. Its 10 ms of CPU already spans more
        // than eight times as much wall time, so it owes nothing yet.
        let second = start + ms(260);
        assert!(owes(&mut schedule, second, usage(20, 20)).is_zero());
        assert!(schedule.contended);
        // The next burst is paced.
        assert_eq!(owes(&mut schedule, second + ms(2), usage(22, 20)), ms(14));
    }

    #[test]
    fn stray_preemptions_in_a_long_sample_are_not_contention() {
        let start = Instant::now();
        let mut schedule = Schedule::default();
        schedule.rebase(counters(start, usage(0, 0)));
        let mut at = start;
        for millis in 1..=10 {
            at += ms(100);
            // 1 ms of queueing for each 30 ms of CPU.
            assert!(owes(&mut schedule, at, usage(30 * millis, millis)).is_zero());
        }
        assert!(!schedule.contended);
    }

    #[test]
    fn a_contended_worker_yields_after_half_a_millisecond_of_cpu() {
        let start = Instant::now();
        let mut schedule = contended(start);
        let running = us(500);
        let sampled = Usage {
            running,
            queued: Duration::ZERO,
        };
        assert_eq!(owes(&mut schedule, start + running, sampled), us(3_500));
    }

    #[test]
    fn a_20_ms_cpu_sample_sleeps_its_full_debt_in_bounded_slices() {
        let start = Instant::now();
        // Each sample runs 20 ms and waits 2 ms for a CPU, which renews
        // contention. Its 20 ms of CPU must span 160 ms of wall time: the
        // 22 ms the sample took and a 138 ms sleep.
        let mut worker = Worker::new(contended(start), start);
        for _ in 0..50 {
            assert_eq!(worker.work(ms(20), ms(2), Duration::ZERO), ms(138));
            assert!(worker.schedule.owed.is_zero());
        }
        assert!(worker.schedule.contended);
        assert!(worker.share() <= 1.0 / 8.0, "share {}", worker.share());

        // The sleep reaches its deadline in slices of at most 20 ms.
        let at = start + ms(22);
        let mut schedule = contended(start);
        assert_eq!(owes(&mut schedule, at, usage(20, 2)), ms(138));
        let clock = Cell::new(at);
        let mut slices = 0;
        let woke = sleep_until(
            at + ms(138),
            || false,
            || clock.get(),
            |slice| {
                assert!(slice <= CANCEL_POLL_INTERVAL);
                slices += 1;
                clock.set(clock.get() + slice);
            },
        );
        assert_eq!(woke, at + ms(138));
        assert_eq!(slices, 7);
        schedule.elapse(woke);
        assert!(schedule.owed.is_zero());
        assert_eq!(woke - start, ms(20) * WALL_PER_CPU);

        // A contended stretch of 200 ms of CPU and 50 ms queued owes
        // 1,350 ms more, slept in 68 slices.
        let mut schedule = contended(start);
        let at = start + ms(250);
        assert_eq!(owes(&mut schedule, at, usage(200, 50)), ms(1_350));
        let clock = Cell::new(at);
        let mut slices = 0;
        let woke = sleep_until(
            at + ms(1_350),
            || false,
            || clock.get(),
            |slice| {
                assert!(slice <= CANCEL_POLL_INTERVAL);
                slices += 1;
                clock.set(clock.get() + slice);
            },
        );
        assert_eq!(woke, at + ms(1_350));
        assert_eq!(slices, 68);
    }

    #[test]
    fn a_stop_during_a_wait_carries_the_rest_of_the_debt() -> Result<(), &'static str> {
        let start = Instant::now();
        let mut schedule = contended(start);
        let at = start + ms(10);
        let deadline = schedule
            .delay(at, || counters(at, usage(10, 0)))
            .ok_or("a contended sample owes a wait")?;
        assert_eq!(deadline, at + ms(70));
        // A stop ends the wait after its first slice.
        schedule.elapse(at + CANCEL_POLL_INTERVAL);
        assert_eq!(schedule.owed, ms(50));
        schedule.charge_tail(|| counters(at + CANCEL_POLL_INTERVAL, usage(10, 0)));
        // The next step, 40 ms later, owes the 10 ms the pause left.
        let step = at + ms(60);
        assert_eq!(
            schedule.begin(counters(step, usage(10, 0))),
            Some(step + ms(10))
        );
        Ok(())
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
        schedule.rebase(counters(start, usage(0, 0)));
        let mut worker = Worker::new(schedule, start);
        let mut paced_from = None;
        for unit in 0..units {
            // A long unpaced stretch every hundred units.
            let cpu = if unit % 100 == 99 {
                cpu_per_unit * 40
            } else {
                cpu_per_unit
            };
            let wait = worker.work(cpu, us(200), io_per_unit);
            if !wait.is_zero() && paced_from.is_none() {
                paced_from = Some((worker.counters.running, worker.now));
            }
        }
        let (running_from, paced_start) =
            paced_from.unwrap_or((worker.counters.running, worker.now));
        (
            (
                worker.counters.running.saturating_sub(running_from),
                worker.now - paced_start,
            ),
            (worker.counters.running, worker.now - start),
        )
    }

    #[test]
    fn a_contended_worker_stays_within_its_share_and_advances() {
        for (cpu, io) in [
            (us(300), Duration::ZERO),
            (us(300), ms(3)),
            (us(100), ms(20)),
        ] {
            let ((running, wall), (total_running, total_wall)) = simulate(cpu, io, 3_000);
            assert!(!running.is_zero(), "never paced for {cpu:?} and {io:?}");
            // Once paced, wall time is at least eight times the CPU used: the
            // debt each sample adds is repaid by wall time before the next.
            assert!(
                wall >= running * 8,
                "{running:?} of CPU in {wall:?} for {cpu:?} and {io:?}"
            );
            // Pacing adds only the sleep it owes, so the worker keeps at
            // least an eighth of the speed it has with the same I/O.
            let share = total_running.as_secs_f64() / total_wall.as_secs_f64();
            let unpaced = cpu.as_secs_f64() / (cpu + io + us(200)).as_secs_f64();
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
        schedule.rebase(counters(start, usage(0, 0)));
        for millis in 1..=1_000 {
            // One isolated preemption a second is not contention.
            let queued = u64::from(millis == 500);
            let at = start + ms(millis * 2);
            assert!(owes(&mut schedule, at, usage(millis * 2, queued)).is_zero());
        }
    }

    #[test]
    fn sparse_checks_and_unavailable_counters_do_not_delay_a_run() {
        let start = Instant::now();
        let mut schedule = Schedule::default();
        schedule.rebase(counters(start, usage(1, 0)));
        let mut sampled = false;
        assert!(
            schedule
                .delay(start, || {
                    sampled = true;
                    None
                })
                .is_none()
        );
        assert!(!sampled);
        let later = start + ms(20);
        assert!(owes(&mut schedule, later, usage(2, 2)).is_zero());
        assert!(schedule.delay(later + SAMPLE_INTERVAL, || None).is_none());
        assert!(owes(&mut schedule, later + SAMPLE_INTERVAL * 2, usage(6, 2)).is_zero());
        assert!(schedule.baseline.is_none());
    }

    #[test]
    fn unavailable_counters_impose_no_sleep() {
        let start = Instant::now();
        // A step that cannot read its counters drops the debt it inherits.
        let mut schedule = contended(start);
        schedule.charge_tail(|| counters(start + ms(1), usage(1, 0)));
        assert_eq!(schedule.owed, ms(7));
        assert!(schedule.begin(None).is_none());
        assert_eq!(schedule, Schedule::default());

        // So does a sample that cannot.
        let mut schedule = contended(start);
        schedule.owed = ms(50);
        assert!(schedule.delay(start + ms(1), || None).is_none());
        assert_eq!(schedule, Schedule::default());

        // And a run's tail.
        let mut schedule = contended(start);
        schedule.owed = ms(50);
        schedule.charge_tail(|| None);
        assert_eq!(schedule, Schedule::default());
    }

    #[test]
    fn changing_workers_does_not_charge_another_jobs_cpu_or_queue_time() {
        let start = Instant::now();
        let mut schedule = Schedule::default();
        schedule.rebase(counters(start, usage(1, 0)));
        let _ = owes(&mut schedule, start + SAMPLE_INTERVAL, usage(2, 1));
        schedule.rebase(counters(start + SAMPLE_INTERVAL * 2, usage(500, 300)));
        assert!(owes(&mut schedule, start + SAMPLE_INTERVAL * 3, usage(502, 300)).is_zero());
        assert!(!schedule.contended);
    }

    #[test]
    fn a_runs_tail_is_owed_to_the_next_step() {
        let start = Instant::now();
        let mut schedule = contended(start);
        // 3 ms of CPU in a 5 ms tail owes 19 ms more.
        schedule.charge_tail(|| counters(start + ms(5), usage(3, 1)));
        assert!(schedule.baseline.is_none());
        assert_eq!(schedule.owed, ms(19));
        // The step 5 ms later sleeps the other 14.
        let step = start + ms(10);
        assert_eq!(
            schedule.begin(counters(step, usage(9, 9))),
            Some(step + ms(14))
        );
        schedule.elapse(step + ms(14));
        assert!(schedule.owed.is_zero());
    }

    #[test]
    fn an_early_returning_step_charges_what_it_used() {
        let start = Instant::now();
        let mut schedule = Schedule {
            last_delay: Some(start),
            contended: true,
            ..Schedule::default()
        };
        assert!(schedule.begin(counters(start, usage(0, 0))).is_none());
        // The step catches a secondary up for 5 ms of CPU, then returns
        // before a run. It owes 35 ms more and leaves no baseline.
        schedule.charge_tail(|| counters(start + ms(5), usage(5, 0)));
        assert!(schedule.baseline.is_none());
        assert_eq!(schedule.owed, ms(35));
        // The next step sleeps it out.
        let step = start + ms(5);
        assert_eq!(
            schedule.begin(counters(step, usage(5, 0))),
            Some(step + ms(35))
        );
    }

    #[test]
    fn a_step_sets_the_baseline_its_run_continues_on_the_same_thread() {
        let mut pacing = BackgroundPacing::default();
        pacing.begin_step(|| false);
        let stepped = pacing.schedule.get_mut().last_at;
        pacing.begin_run();
        assert_eq!(pacing.schedule.get_mut().last_at, stepped);
        assert!(pacing.step.is_none());
        // A run without a step on this thread takes its own baseline.
        std::thread::sleep(ms(1));
        pacing.begin_run();
        let rebased = pacing.schedule.get_mut().last_at;
        assert!(stepped.is_none() || rebased > stepped);
    }

    #[test]
    fn a_step_that_ends_without_a_run_leaves_no_baseline() {
        let mut pacing = BackgroundPacing::default();
        pacing.begin_step(|| false);
        assert_eq!(pacing.step, Some(std::thread::current().id()));
        let stepped = pacing.schedule.get_mut().last_at;
        std::thread::sleep(ms(1));
        pacing.end_step();
        assert!(pacing.is_idle());
        // Ending the step charged it, which moved the debt forward.
        let ended = pacing.schedule.get_mut().last_at;
        assert!(stepped.is_none() || ended > stepped);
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
            start + ms(100),
            || false,
            || clock.get(),
            |slice| {
                slices.push(slice);
                clock.set(clock.get() + slice + ms(3));
            },
        );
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
            start + ms(100),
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
