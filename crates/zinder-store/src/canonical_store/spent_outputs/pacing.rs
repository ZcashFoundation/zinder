//! Hold background recording to one eighth of a core while its worker
//! competes for CPU, without discarding the batch it is resolving.
//!
//! Under contention every unit of CPU time the worker uses since it last
//! resumed is owed back as seven units of time off the CPU. Time the worker
//! spent waiting in the run queue during that sample already counts, so the
//! sleep it owes is seven times its CPU time less that wait. Each wait runs
//! from the instant paired with the sample that charged it, read after the
//! counters, and the next sample starts from counters read at wake-up, so
//! no queue wait is credited twice: once by the charge and again by the
//! deadline. While contention lasts, CPU, queue wait, and sleep therefore
//! span at least eight times the CPU used. Time spent waiting on a disk
//! never pays the debt down: it only lowers the share further.
//!
//! A wait repays the whole debt before the worker resumes, so even a long
//! stretch of work between checkpoints stays within the share. It sleeps
//! toward its deadline at most 20 ms at a time and ends early on a stop, and
//! the debt a stop leaves unpaid carries to the next step.
//!
//! Two queue delays within 80 ms of awake time start contention. Contention
//! ends, and drops any unpaid debt, only after 16 ms of the worker's CPU
//! time without a queue delay; disk waits and the gaps between steps add no
//! CPU time, so neither ends it.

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
/// Awake time within which a second queue delay starts contention.
const ENTRY_INTERVAL: Duration = Duration::from_millis(80);
/// CPU time without a new queue delay after which contention has ended.
const EXIT_CPU: Duration = Duration::from_millis(16);
/// Time off the CPU owed per unit of CPU time under contention: one core
/// divided by the one-eighth share, less the CPU time itself.
const SLEEP_PER_CPU: u32 = 7;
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
        let schedule = self.schedule.get_mut();
        let sample = Sample::read();
        schedule.rebase(sample);
        self.step = Some(std::thread::current().id());
        let from = sample.map_or_else(Instant::now, |sample| sample.at);
        if let Some(wait) = schedule.settle(from) {
            sleep_until(wait.until, stopped, Instant::now, std::thread::sleep);
            schedule.wake(wait, Sample::read());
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
            self.schedule.get_mut().rebase(Sample::read());
        }
    }

    /// Charges the CPU time the run used after its last checkpoint. The
    /// next step waits it out, so the commit is not delayed.
    pub(super) fn end_run(&mut self) {
        self.schedule.get_mut().charge_tail(Sample::read());
    }

    pub(super) fn yield_if_contended(&self, stopped: impl Fn() -> bool) {
        let Some(wait) = self.schedule.lock().delay(Instant::now(), Sample::read) else {
            return;
        };
        sleep_until(wait.until, stopped, Instant::now, std::thread::sleep);
        self.schedule.lock().wake(wait, Sample::read());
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

/// The worker's counters and the instant they describe.
#[derive(Clone, Copy, Debug)]
struct Sample {
    at: Instant,
    usage: Usage,
}

impl Sample {
    /// Reads the counters, then the clock, so a queue delay during the read
    /// is credited by the counters and never again by a wait timed from
    /// `at`.
    fn read() -> Option<Self> {
        let usage = Usage::read()?;
        Some(Self {
            at: Instant::now(),
            usage,
        })
    }
}

/// A sleep the worker owes, from the sample that charged it.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct Wait {
    from: Instant,
    until: Instant,
}

#[derive(Debug, Default)]
struct Schedule {
    /// The counters when the worker last resumed.
    resume: Option<Sample>,
    /// Time off the CPU charged but not yet taken.
    owed: Duration,
    /// When the worker last waited for CPU, moved later by its own sleeps so
    /// the entry interval measures awake time.
    last_delay: Option<Instant>,
    /// CPU time charged since the last queue delay while contended.
    cpu_since_delay: Duration,
    contended: bool,
}

impl Schedule {
    fn rebase(&mut self, sample: Option<Sample>) {
        self.resume = sample;
    }

    /// Charges the sample `read` takes once enough time has passed since
    /// the worker resumed, and returns the wait it owes.
    fn delay(&mut self, now: Instant, read: impl FnOnce() -> Option<Sample>) -> Option<Wait> {
        let resume = self.resume?;
        let interval = if self.contended {
            CONTENDED_SAMPLE_INTERVAL
        } else {
            SAMPLE_INTERVAL
        };
        if now.saturating_duration_since(resume.at) < interval {
            return None;
        }
        let Some(sample) = read() else {
            *self = Self::default();
            return None;
        };
        self.charge(sample);
        self.settle(sample.at)
    }

    fn charge_tail(&mut self, sample: Option<Sample>) {
        if self.resume.is_none() {
            return;
        }
        match sample {
            Some(sample) => self.charge(sample),
            None => *self = Self::default(),
        }
        self.resume = None;
    }

    /// Charges the CPU time used since the worker resumed, less the time it
    /// waited in the run queue meanwhile. Time on a disk never reduces the
    /// charge.
    fn charge(&mut self, sample: Sample) {
        let Some(since) = self.resume.replace(sample) else {
            return;
        };
        let running = sample.usage.running.saturating_sub(since.usage.running);
        let queued = sample.usage.queued.saturating_sub(since.usage.queued);
        let floor = if self.contended {
            RENEWAL_QUEUE_DELAY
        } else {
            ENTRY_QUEUE_DELAY
        };
        // A long sample collects stray preemptions even on an idle machine.
        if queued >= floor.max(running / QUEUE_SHARE_OF_CPU) {
            // The delay fell somewhere in this sample, so only the awake time
            // before the sample began counts toward the entry interval. A
            // single preemption also occurs on an otherwise idle machine, so
            // it takes a second delay within that interval to start.
            self.forget_stale_delay(since.at);
            self.contended |= self.last_delay.is_some();
            self.last_delay = Some(sample.at);
            self.cpu_since_delay = Duration::ZERO;
        } else {
            self.forget_stale_delay(sample.at);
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
            let sample_owed = running.saturating_mul(SLEEP_PER_CPU).saturating_sub(queued);
            self.owed = self.owed.saturating_add(sample_owed);
        }
    }

    /// Returns the wait that repays the whole debt from `from`.
    fn settle(&mut self, from: Instant) -> Option<Wait> {
        let wait = std::mem::take(&mut self.owed);
        (self.contended && !wait.is_zero()).then(|| Wait {
            from,
            until: from + wait,
        })
    }

    /// Records a wait that ended at the `woke` sample. Its deadline already
    /// absorbed every wake-up delay, so the next sample starts from the
    /// counters at wake-up, and the sleep does not count toward the awake
    /// time of the entry interval. A wait a stop cut short still owes the
    /// rest.
    fn wake(&mut self, wait: Wait, woke: Option<Sample>) {
        let Some(woke) = woke else {
            *self = Self::default();
            return;
        };
        self.resume = Some(woke);
        self.owed = self
            .owed
            .saturating_add(wait.until.saturating_duration_since(woke.at));
        if let Some(last) = &mut self.last_delay {
            *last += woke.at.saturating_duration_since(wait.from);
        }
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

    fn sample(at: Instant, usage: Usage) -> Sample {
        Sample { at, usage }
    }

    fn length(wait: Option<Wait>) -> Duration {
        wait.map_or(Duration::ZERO, |wait| wait.until - wait.from)
    }

    fn contended(start: Instant) -> Schedule {
        Schedule {
            resume: Some(sample(start, usage(0, 0))),
            last_delay: Some(start),
            contended: true,
            ..Schedule::default()
        }
    }

    /// Samples at `now` and sleeps exactly the wait owed, without using CPU
    /// or waiting for one meanwhile, returning the wait.
    fn paced(schedule: &mut Schedule, now: Instant, counters: Usage) -> Duration {
        let Some(wait) = schedule.delay(now, || Some(sample(now, counters))) else {
            return Duration::ZERO;
        };
        schedule.wake(wait, Some(sample(wait.until, counters)));
        wait.until - wait.from
    }

    /// A worker's clock and counters, advanced one sample at a time.
    struct Worker {
        schedule: Schedule,
        start: Instant,
        now: Instant,
        counters: Usage,
    }

    impl Worker {
        fn new(schedule: Schedule, start: Instant) -> Self {
            Self {
                schedule,
                start,
                now: start,
                counters: Usage::default(),
            }
        }

        /// Runs `running`, waits `queued` for a CPU and `blocked` on a disk,
        /// then sleeps what it owes, returning the sleep.
        fn work(&mut self, running: Duration, queued: Duration, blocked: Duration) -> Duration {
            self.counters.running += running;
            self.counters.queued += queued;
            self.now += running + queued + blocked;
            let wait = paced(&mut self.schedule, self.now, self.counters);
            self.now += wait;
            wait
        }

        fn share(&self) -> f64 {
            self.counters.running.as_secs_f64() / (self.now - self.start).as_secs_f64()
        }
    }

    #[test]
    fn a_busy_worker_yields_in_place_and_recovers_after_quiet_cpu_time() {
        let start = Instant::now();
        let mut schedule = Schedule::default();
        schedule.rebase(Some(sample(start, usage(0, 0))));
        let mut worker = Worker::new(schedule, start);
        assert!(worker.work(ms(2), ms(0), ms(0)).is_zero());
        // The first queue delay alone is not contention.
        assert!(worker.work(ms(2), ms(1), ms(0)).is_zero());
        // The second within 80 ms is: two milliseconds of CPU owe fourteen,
        // less the millisecond spent in the run queue.
        assert_eq!(worker.work(ms(2), ms(1), ms(0)), ms(13));
        // Neither the sleep nor a 50 ms disk wait is CPU time, so neither
        // ends contention.
        assert_eq!(worker.work(ms(2), ms(0), ms(50)), ms(14));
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
    fn two_queue_delays_within_80_ms_of_awake_time_start_contention() {
        let start = Instant::now();

        // Two queue delays 70 ms apart start contention.
        let mut entering = Schedule::default();
        entering.rebase(Some(sample(start, usage(0, 0))));
        let at = |millis, running, queued| {
            move || Some(sample(start + ms(millis), usage(running, queued)))
        };
        assert!(entering.delay(start + ms(2), at(2, 1, 1)).is_none());
        assert!(entering.delay(start + ms(40), at(40, 20, 1)).is_none());
        assert_eq!(
            length(entering.delay(start + ms(72), at(72, 22, 2))),
            ms(13)
        );
        assert!(entering.contended);

        // Two queue delays more than 80 ms apart do not.
        let mut sparse = Schedule::default();
        sparse.rebase(Some(sample(start, usage(0, 0))));
        assert!(sparse.delay(start + ms(2), at(2, 1, 1)).is_none());
        assert!(sparse.delay(start + ms(84), at(84, 20, 1)).is_none());
        assert!(sparse.delay(start + ms(87), at(87, 22, 2)).is_none());
        assert!(!sparse.contended);
    }

    #[test]
    fn disk_waits_and_gaps_between_steps_do_not_end_contention() {
        let start = Instant::now();

        // A contended sample of 4 ms of CPU and a 20 ms disk wait owes
        // 28 ms: the disk wait is not CPU time, so contention lasts.
        let mut schedule = contended(start);
        assert_eq!(
            length(schedule.delay(start + ms(24), || Some(sample(start + ms(24), usage(4, 0))))),
            ms(28)
        );
        assert!(schedule.contended);

        // A run's tail stays owed across a slow commit and a long pause
        // before the next step.
        let mut schedule = contended(start);
        schedule.charge_tail(Some(sample(start + ms(5), usage(3, 1))));
        assert!(schedule.resume.is_none());
        assert_eq!(schedule.owed, ms(20));
        let step = start + Duration::from_secs(1);
        schedule.rebase(Some(sample(step, usage(9, 9))));
        assert_eq!(length(schedule.settle(step)), ms(20));
        assert!(schedule.contended);

        // Only 16 ms of CPU time without a queue delay ends contention, and
        // drops the debt.
        schedule.charge(Sample {
            at: step + ms(20),
            usage: usage(24, 9),
        });
        assert!(schedule.contended);
        assert_eq!(schedule.owed, ms(105));
        schedule.charge(Sample {
            at: step + ms(22),
            usage: usage(25, 9),
        });
        assert!(!schedule.contended);
        assert!(schedule.owed.is_zero());
        assert!(schedule.settle(step + ms(22)).is_none());
    }

    #[test]
    fn an_io_stall_does_not_erase_the_backoff() {
        let start = Instant::now();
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
    fn a_queue_delay_during_the_counter_read_is_credited_once() {
        let start = Instant::now();
        let mut schedule = contended(start);
        // The worker ran 3 ms, then waited 10 ms for a CPU while reading its
        // counters, so the sample's instant is 10 ms after the check began.
        let check = start + ms(3);
        let read = start + ms(13);
        let wait = schedule.delay(check, || Some(sample(read, usage(3, 10))));
        // It owes 21 ms less the 10 ms queued, timed from the read: CPU,
        // queue wait, and sleep span 24 ms, eight times the CPU used.
        assert_eq!(
            wait,
            Some(Wait {
                from: read,
                until: read + ms(11)
            })
        );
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
        schedule.rebase(Some(sample(start, usage(0, 0))));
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
        schedule.rebase(Some(sample(start, usage(0, 0))));
        // Each 130 ms sample holds 10 ms of CPU and 10 ms in the run queue.
        let first = start + ms(130);
        assert!(
            schedule
                .delay(first, || Some(sample(first, usage(10, 10))))
                .is_none()
        );
        let second = start + ms(260);
        assert_eq!(
            length(schedule.delay(second, || Some(sample(second, usage(20, 20))))),
            ms(60)
        );
    }

    #[test]
    fn stray_preemptions_in_a_long_sample_are_not_contention() {
        let start = Instant::now();
        let mut schedule = Schedule::default();
        schedule.rebase(Some(sample(start, usage(0, 0))));
        let mut at = start;
        for millis in 1..=10 {
            at += ms(100);
            // 1 ms of queueing for each 30 ms of CPU.
            let delay = schedule.delay(at, || Some(sample(at, usage(30 * millis, millis))));
            assert!(delay.is_none());
        }
        assert!(!schedule.contended);
    }

    #[test]
    fn a_contended_worker_yields_after_half_a_millisecond_of_cpu() {
        let start = Instant::now();
        let mut schedule = contended(start);
        let running = us(500);
        let delay = schedule.delay(start + running, || {
            Some(sample(
                start + running,
                Usage {
                    running,
                    queued: Duration::ZERO,
                },
            ))
        });
        assert_eq!(length(delay), us(3_500));
    }

    #[test]
    fn long_samples_repay_their_whole_debt() {
        let start = Instant::now();
        // Each sample runs 20 ms and waits 2 ms for a CPU, so it owes 138 ms.
        let mut worker = Worker::new(contended(start), start);
        for _ in 0..50 {
            assert_eq!(worker.work(ms(20), ms(2), Duration::ZERO), ms(138));
            assert!(worker.schedule.owed.is_zero());
        }
        assert!(worker.share() <= 1.0 / 8.0, "share {}", worker.share());

        // A contended stretch of 200 ms of CPU owes 1,350 ms, slept to its
        // deadline in slices of at most 20 ms.
        let mut schedule = contended(start);
        let at = start + ms(250);
        let wait = schedule.delay(at, || Some(sample(at, usage(200, 50))));
        assert_eq!(length(wait), ms(1_350));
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
        let wait = schedule
            .delay(at, || Some(sample(at, usage(10, 0))))
            .ok_or("a contended sample owes a wait")?;
        assert_eq!(wait.until, at + ms(70));
        // A stop ends the wait after its first slice.
        schedule.wake(wait, Some(sample(at + CANCEL_POLL_INTERVAL, usage(10, 0))));
        assert_eq!(schedule.owed, ms(50));
        let step = at + ms(500);
        schedule.rebase(Some(sample(step, usage(10, 0))));
        assert_eq!(length(schedule.settle(step)), ms(50));
        Ok(())
    }

    #[test]
    fn a_wait_restarts_both_counters_at_the_wake_up() -> Result<(), &'static str> {
        let start = Instant::now();
        let mut schedule = contended(start);
        let at = start + ms(1);
        let wait = schedule
            .delay(at, || Some(sample(at, usage(1, 0))))
            .ok_or("a contended sample owes a wait")?;
        assert_eq!(wait.until, at + ms(7));
        // Each slice woke late, 2 ms in all spent waiting for a CPU, and
        // the last overshot the deadline by 5 ms. The deadline absorbed it.
        let woke = wait.until + ms(5);
        schedule.wake(wait, Some(sample(woke, usage(1, 2))));
        assert_eq!(schedule.resume.map(|resume| resume.at), Some(woke));
        assert!(schedule.owed.is_zero());
        // The whole 12 ms asleep is not awake time.
        assert_eq!(schedule.last_delay, Some(start + ms(12)));
        // The next check right after waking reads no counters.
        let mut sampled = false;
        let delay = schedule.delay(woke + us(100), || {
            sampled = true;
            None
        });
        assert!(delay.is_none());
        assert!(!sampled);
        assert!(schedule.contended);
        // The next sample owes its whole 1 ms of CPU: the wake-up delays
        // already counted toward the deadline and are not credited again.
        let next = woke + ms(1);
        assert_eq!(
            length(schedule.delay(next, || Some(sample(next, usage(2, 2))))),
            ms(7)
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
        schedule.rebase(Some(sample(start, usage(0, 0))));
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
            // Once paced, CPU, queue wait, and sleep span at least eight
            // times the CPU used.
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
        schedule.rebase(Some(sample(start, usage(0, 0))));
        for millis in 1..=1_000 {
            // One isolated preemption a second is not contention.
            let queued = u64::from(millis == 500);
            let at = start + ms(millis * 2);
            let delay = schedule.delay(at, || Some(sample(at, usage(millis * 2, queued))));
            assert!(delay.is_none());
        }
    }

    #[test]
    fn sparse_checks_and_unavailable_counters_do_not_delay_a_run() {
        let start = Instant::now();
        let mut schedule = Schedule::default();
        schedule.rebase(Some(sample(start, usage(1, 0))));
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
        assert!(
            schedule
                .delay(later, || Some(sample(later, usage(2, 2))))
                .is_none()
        );
        assert!(schedule.delay(later + SAMPLE_INTERVAL, || None).is_none());
        let last = later + SAMPLE_INTERVAL * 2;
        assert!(
            schedule
                .delay(last, || Some(sample(last, usage(6, 2))))
                .is_none()
        );
        assert!(schedule.resume.is_none());
    }

    #[test]
    fn changing_workers_does_not_charge_another_jobs_cpu_or_queue_time() {
        let start = Instant::now();
        let mut schedule = Schedule::default();
        schedule.rebase(Some(sample(start, usage(1, 0))));
        let first = start + SAMPLE_INTERVAL;
        let _ = schedule.delay(first, || Some(sample(first, usage(2, 1))));
        schedule.rebase(Some(sample(start + SAMPLE_INTERVAL * 2, usage(500, 300))));
        let next = start + SAMPLE_INTERVAL * 3;
        let delay = schedule.delay(next, || Some(sample(next, usage(502, 300))));
        assert!(delay.is_none());
        assert!(!schedule.contended);
    }

    #[test]
    fn a_runs_tail_is_owed_to_the_next_step() {
        let start = Instant::now();
        let mut schedule = contended(start);
        schedule.charge_tail(Some(sample(start + ms(5), usage(3, 1))));
        assert!(schedule.resume.is_none());
        assert_eq!(schedule.owed, ms(20));
        let step = start + ms(10);
        schedule.rebase(Some(sample(step, usage(9, 9))));
        assert_eq!(
            schedule.settle(step),
            Some(Wait {
                from: step,
                until: step + ms(20)
            })
        );
        assert!(schedule.owed.is_zero());
    }

    #[test]
    fn a_step_sets_the_baseline_its_run_continues_on_the_same_thread() {
        let mut pacing = BackgroundPacing::default();
        pacing.begin_step(|| false);
        let stepped = pacing.schedule.get_mut().resume.map(|resume| resume.at);
        pacing.begin_run();
        assert_eq!(
            pacing.schedule.get_mut().resume.map(|resume| resume.at),
            stepped
        );
        assert!(pacing.step.is_none());
        // A run without a step on this thread takes its own baseline.
        std::thread::sleep(ms(1));
        pacing.begin_run();
        let rebased = pacing.schedule.get_mut().resume.map(|resume| resume.at);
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
