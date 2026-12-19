//! Pool-local feedback. Only workers own hot counters.
//! The controller never runs user code or waits for a worker to report.
use crossbeam_utils::atomic::AtomicCell;
use std::{
    io,
    sync::Mutex,
    time::{Duration, Instant},
};

/// A fixed duration or an adaptive value with inclusive limits.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Budget {
    Fixed(Duration),
    Auto {
        initial: Duration,
        min: Duration,
        max: Duration,
    },
}

impl Budget {
    pub(super) fn bounds(self) -> (Duration, Duration, Duration) {
        match self {
            Self::Fixed(x) => (x, x, x),
            Self::Auto { initial, min, max } => (min, initial, max),
        }
    }

    pub(super) fn lag_bounds(self) -> io::Result<(u64, u64, u64)> {
        let (min, initial, max) = self.bounds();
        if !(min..=max).contains(&initial) {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "lag limit must satisfy min <= initial <= max",
            ));
        }
        let nanos = |value: Duration| {
            u64::try_from(value.as_nanos()).map_err(|_| {
                io::Error::new(
                    io::ErrorKind::InvalidInput,
                    "lag limit exceeds u64 nanoseconds",
                )
            })
        };
        Ok((nanos(min)?, nanos(initial)?, nanos(max)?))
    }

    fn initial(self) -> u64 {
        self.bounds().1.as_nanos() as u64
    }

    fn limit(self, candidate: u64) -> u64 {
        let (lo, _, hi) = self.bounds();
        candidate.clamp(lo.as_nanos() as u64, hi.as_nanos() as u64)
    }

    fn step(self, old: u64, candidate: u64) -> u64 {
        let delta = (old / 4).max(1);
        self.limit(candidate.clamp(old.saturating_sub(delta), old.saturating_add(delta)))
    }
}

/// Turn budget for a runnable task. The worker snapshot also uses this
/// type for Long, whose turn can be limited to a single poll.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ShortTurn {
    /// Cumulative poll time since this dispatch, checked after each poll.
    Service(Duration),
    /// Number of polls including the initial poll. One rotates on every yield.
    Polls(usize),
}

/// All durations must be positive and fit in u64 nanoseconds.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct TwoClassConfig {
    /// Live threshold for cumulative service, checked after each Short poll.
    /// Starts at 5 ms and adapts within 8 µs to 5 ms by default.
    pub short_allowance: Budget,
    /// Up to 500 µs of consecutive poll service by default. Checked
    /// after each poll, independently of the lifetime allowance.
    pub short_turn: ShortTurn,
    /// Keep ready continuations at the turn limit in a separate global
    /// FIFO, allowing new arrivals to bypass large waves of returns.
    pub separate_returns: bool,
    /// Default deadline increment for Long. Explicit requests take precedence.
    pub long_request: Budget,
    /// Long service before checking for a replacement.
    pub long_residency: Budget,
    /// Desired time in the global Long FIFO under sustained competition.
    pub target_wait: Duration,
    /// Minimum time between pool-wide observations.
    pub aggregation: Duration,
    /// Exponential half-life of completed lifetime samples.
    pub half_life: Duration,
    /// Minimum time between steady-state allowance updates.
    pub adjustment: Duration,
    /// Minimum time between EEVDF request updates.
    pub request_interval: Duration,
    /// Minimum independent samples for calibration or a new estimate.
    pub samples: usize,
}

impl Default for TwoClassConfig {
    fn default() -> Self {
        let auto = |a, b, c| Budget::Auto {
            min: Duration::from_micros(a),
            initial: Duration::from_micros(b),
            max: Duration::from_micros(c),
        };
        Self {
            short_allowance: auto(8, 5_000, 5_000),
            short_turn: ShortTurn::Service(Duration::from_micros(500)),
            separate_returns: true,
            long_request: auto(2, 8, 128),
            long_residency: auto(8, 16, 1024),
            target_wait: Duration::from_millis(20),
            aggregation: Duration::from_millis(100),
            half_life: Duration::from_secs(1),
            adjustment: Duration::from_millis(500),
            request_interval: Duration::from_secs(2),
            samples: 256,
        }
    }
}

impl TwoClassConfig {
    pub(super) fn validate(self) -> io::Result<()> {
        let valid = |d: Duration| !d.is_zero() && d.as_nanos() <= u128::from(u64::MAX);
        let budgets = [self.short_allowance, self.long_request, self.long_residency];
        let valid_turn = match self.short_turn {
            ShortTurn::Service(duration) => valid(duration),
            ShortTurn::Polls(n) => n != 0,
        };
        if !valid_turn
            || self.samples == 0
            || ![
                self.target_wait,
                self.aggregation,
                self.half_life,
                self.adjustment,
                self.request_interval,
            ]
            .into_iter()
            .all(valid)
            || self.adjustment < self.aggregation
            || self.request_interval < self.aggregation
            || budgets.into_iter().any(|b| {
                let (lo, x, hi) = b.bounds();
                !valid(lo) || !valid(hi) || !(lo..=hi).contains(&x)
            })
        {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "invalid scheduler budget or learning window",
            ));
        }
        Ok(())
    }
}

/// Long scheduling state for the selected policy.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum LongScheduling {
    /// Per-task service before checking for replacement.
    Residency(Duration),
    /// Service across all Long tasks on each worker, in worker index order.
    Rotation(Box<[WorkerTuning]>),
}

/// Worker-local estimates at the most recent service or Long pressure
/// sample. Parking restores the idle values. Depths exclude the running job.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct WorkerTuning {
    /// Local Fresh queue plus this worker's share of global intake.
    pub fresh_depth: usize,
    /// Waiting residents, an outstanding offer and a share of the FIFO.
    pub short_depth: usize,
    /// Smoothed global Long FIFO depth per worker.
    pub long_pressure: usize,
    /// Current Long service between exchange attempts.
    pub long_period: Duration,
    /// Estimated Fresh turn at the sampled depth.
    pub fresh_turn: ShortTurn,
    /// Estimated Short turn including the sampled competition cap.
    pub short_turn: ShortTurn,
    /// Next Long turn budget. Its first poll can further limit repolls.
    pub long_turn: ShortTurn,
}

/// Worker batches may still be outstanding. Counts are cumulative per pool.
#[derive(Clone, Debug)]
pub struct TuningSnapshot {
    /// Learned threshold before the transient three-class pressure cap.
    pub short_allowance: Duration,
    /// Default deadline increment for the ranked class or classes.
    pub rank_request: Duration,
    pub long: LongScheduling,
    pub completions: u64,
    pub demotions: u64,
    pub recalibrations: u64,
    /// Entry k counts tasks reaching 2^k ns, including unfinished tasks.
    pub reached: [u64; 64],
}

#[derive(Clone, Copy)]
pub(super) struct Settings {
    pub allowance: u64,
    pub request: u64,
    pub residency: u64,
    calibrated: bool,
}

// Four cells per octave. Upper endpoints avoid placing the budget
// below a common lifetime merely because the times share a cell.
#[derive(Clone)]
struct Histogram([f64; 252]);

impl Default for Histogram {
    fn default() -> Self {
        Self([0.; 252])
    }
}

impl Histogram {
    fn add(&mut self, ns: u64) {
        let n = ns.saturating_sub(1);
        let cell = if n < 8 {
            n as usize
        } else {
            let e = n.ilog2();
            ((e - 1) * 4) as usize + ((n >> (e - 2)) & 3) as usize
        };
        self.0[cell] += 1.;
    }

    fn merge(&mut self, other: &Self, retain: f64) {
        for (to, from) in self.0.iter_mut().zip(&other.0) {
            *to = *to * retain + from;
        }
    }

    fn percentile(&self, fraction: f64) -> u64 {
        let mut target = self.0.iter().sum::<f64>() * fraction;
        for (i, count) in self.0.iter().enumerate() {
            target -= count;
            if target <= 0. {
                if i < 8 {
                    return i as u64 + 1;
                }
                return (((5 + i % 4) as u128) << (i / 4 - 1)).min(u64::MAX.into()) as u64;
            }
        }
        u64::MAX
    }
}

// A poll reaching several milestones performs just two local writes.
// Prefix summation is deferred until this worker reports its batch.
struct Crossings([i64; 65]);

impl Default for Crossings {
    fn default() -> Self {
        Self([0; 65])
    }
}

#[derive(Default)]
struct Observations {
    lifetime: Histogram,
    long_poll: Histogram,
    crossings: Crossings,
    completed: u64,
    demotions: u64,
    long_ns: u64,
    long_count: u64,
}

impl Observations {
    fn record(
        &mut self,
        previous: u64,
        total: u64,
        elapsed: u64,
        short: bool,
        done: bool,
        demoted: bool,
    ) {
        let start = 64 - previous.leading_zeros() as usize;
        let end = 64 - total.leading_zeros() as usize;
        if start != end {
            self.crossings.0[start] += 1;
            self.crossings.0[end] -= 1;
        }
        if done {
            self.completed += 1;
            self.lifetime.add(total);
        }
        if demoted {
            self.demotions += 1;
        }
        if !short {
            self.long_ns = self.long_ns.saturating_add(elapsed);
            self.long_count += 1;
            self.long_poll.add(elapsed);
        }
    }
}

// Compare increments, never the pool's cumulative population. Each
// job can cross a particular threshold at most once, even after a steal.
struct Milestones([u64; 64]);

impl Milestones {
    fn sample(&mut self, reached: [u64; 64], completed: u64, need: u64) -> u64 {
        let starts = reached[0].saturating_sub(self.0[0]);
        let population = starts.max(completed);
        if population < need {
            return 0;
        }
        // A threshold exceeded by more than 5% contradicts a lower
        // completion p95. Crossings from older cohorts can only veto a
        // decrease or raise the estimate, never force it down.
        let floor = (0..64)
            .rev()
            .find(|&i| reached[i].saturating_sub(self.0[i]) > population / 20)
            .map_or(0, |i| 1u64 << i);
        // Starts alone may raise the floor, but only a completed sample
        // consumes the milestones that guard its lifetime estimate.
        if completed >= need {
            self.0 = reached;
        }
        floor
    }
}

struct Controller {
    guard: Option<Box<Milestones>>,
    settings: Settings,
    last: Instant,
    adjusted: Instant,
    requested: Instant,
    completions: u64,
    demotions: u64,
    recalibrations: u64,
    reached: [u64; 64],
    history: Histogram,
    previous_p95: u64,
    recent: Histogram,
    window: Histogram,
    samples: u64,
    poll: Histogram,
    polls: u64,
    long_ns: u64,
}

impl Controller {
    fn new(c: TwoClassConfig, now: Instant) -> Self {
        Self {
            guard: None,
            settings: Settings {
                allowance: c.short_allowance.initial(),
                request: c.long_request.initial(),
                residency: c.long_residency.initial(),
                calibrated: false,
            },
            last: now,
            adjusted: now,
            requested: now,
            completions: 0,
            demotions: 0,
            recalibrations: 0,
            reached: [0; 64],
            history: Histogram::default(),
            previous_p95: 0,
            recent: Histogram::default(),
            window: Histogram::default(),
            samples: 0,
            poll: Histogram::default(),
            polls: 0,
            long_ns: 0,
        }
    }

    fn update(
        &mut self,
        c: TwoClassConfig,
        data: &Observations,
        now: Instant,
        waiting: usize,
        workers: usize,
    ) {
        let dt = now.saturating_duration_since(self.last);
        // An idle pool has no timer thread. Decay stale evidence on return.
        if dt >= c.half_life.saturating_mul(5) {
            if let Some(guard) = &mut self.guard {
                guard.0 = self.reached;
            }
            self.recent = Histogram::default();
            self.window = Histogram::default();
            self.poll = Histogram::default();
            self.samples = 0;
            self.polls = 0;
            self.long_ns = 0;
        }
        self.completions = self.completions.saturating_add(data.completed);
        self.demotions = self.demotions.saturating_add(data.demotions);
        let mut n = 0i64;
        for (count, delta) in self.reached.iter_mut().zip(data.crossings.0) {
            n += delta;
            debug_assert!(n >= 0);
            *count = count.saturating_add(n as u64);
        }
        if data.completed > 0 {
            self.window.merge(&data.lifetime, 1.);
        }
        self.samples = self.samples.saturating_add(data.completed);
        if data.long_count > 0 {
            self.poll.merge(&data.long_poll, 1.);
        }
        self.polls = self.polls.saturating_add(data.long_count);
        self.long_ns = self.long_ns.saturating_add(data.long_ns);
        let need = c.samples as u64;
        let cold = !self.settings.calibrated && self.samples >= need;
        if dt < c.aggregation && !cold {
            return;
        }
        self.last = now;
        let s = &mut self.settings;
        if waiting > 0 && self.long_ns > 0 && !dt.is_zero() {
            // Average occupied Long workers, capped for delayed batches.
            let capacity = (self.long_ns as f64 / dt.as_nanos() as f64).min(workers as f64);
            let target = c.target_wait.as_nanos() as f64 * capacity / waiting as f64;
            s.residency = c.long_residency.step(s.residency, target as u64);
        }
        self.long_ns = 0;
        if now.saturating_duration_since(self.requested) >= c.request_interval && self.polls >= need
        {
            // Aim for about two typical polls per deadline renewal.
            let target = self.poll.percentile(0.75).saturating_mul(2);
            s.request = c.long_request.step(s.request, target);
            self.poll = Histogram::default();
            self.polls = 0;
            self.requested = now;
        }
        let age = now.saturating_duration_since(self.adjusted);
        if !cold && (age < c.adjustment || (!s.calibrated && self.guard.is_none())) {
            return;
        }
        let floor = self
            .guard
            .as_mut()
            .map_or(0, |g| g.sample(self.reached, self.samples, need));
        if floor > s.allowance {
            s.allowance = c.short_allowance.limit(floor.saturating_add(floor / 4));
        }
        if !cold && !s.calibrated {
            // Keep sparse completions until calibration. Milestones alone
            // cannot establish an upper bound on the lifetime percentile.
            self.adjusted = now;
            return;
        }
        self.adjusted = now;
        let decay = (-age.as_secs_f64() / c.half_life.as_secs_f64()).exp2();
        // Decay each window once. Keep the new cohort separate until it
        // can be compared with the estimate before the first sparse window.
        self.recent.merge(&self.window, decay);
        self.history.merge(&self.window, decay);
        self.window = Histogram::default();
        if self.samples < need {
            return;
        }
        let recent = self.recent.percentile(0.95);
        let old = self.previous_p95;
        let reset = cold || recent >= old.saturating_mul(4) || old >= recent.saturating_mul(4);
        if reset {
            self.history = self.recent.clone();
        }
        let p = self.history.percentile(0.95);
        self.previous_p95 = p;
        let target = p.saturating_add(p / 4);
        s.allowance = if floor > p {
            // A sample dominated by fast completions cannot justify
            // reducing grants for the tasks that are still queued.
            s.allowance
        } else if reset {
            if matches!(c.short_allowance, Budget::Auto { .. }) {
                self.recalibrations = self.recalibrations.saturating_add(1);
            }
            c.short_allowance.limit(target)
        } else {
            c.short_allowance.step(s.allowance, target)
        };
        s.calibrated = true;
        self.samples = 0;
        self.recent = Histogram::default();
    }
}

pub(super) struct Tuner {
    // Publish one scalar across workers. A change can affect any subsequent
    // poll, including on a worker resuming from an idle period.
    allowance: AtomicCell<u64>,
    config: TwoClassConfig,
    state: Mutex<Controller>,
    pub(super) workers: Vec<crossbeam_utils::CachePadded<Mutex<WorkerTuning>>>,
}

impl Tuner {
    pub fn new(config: TwoClassConfig) -> Self {
        Self {
            config,
            allowance: AtomicCell::new(config.short_allowance.initial()),
            state: Mutex::new(Controller::new(config, Instant::now())),
            workers: Vec::new(),
        }
    }

    pub(super) fn allowance(&self) -> u64 {
        self.allowance.load()
    }

    pub(super) fn pressure_floor(&self, elapsed: u64) -> u64 {
        // Reserve 1 ms plus up to 250 µs of headroom. Discount one
        // observed poll to avoid a full extra coarse poll under load.
        // A fixed budget can never be reduced by pressure.
        (self.config.short_allowance.bounds().0.as_nanos() as u64)
            .max(1_250_000 - elapsed.min(250_000))
    }

    pub(super) fn guard_allowance(&mut self) {
        if matches!(self.config.short_allowance, Budget::Auto { .. }) {
            self.state.get_mut().unwrap().guard = Some(Box::new(Milestones([0; 64])));
        }
    }

    pub fn snapshot(&self) -> TuningSnapshot {
        let rotation = (!self.workers.is_empty()).then(|| {
            LongScheduling::Rotation(self.workers.iter().map(|w| *w.lock().unwrap()).collect())
        });
        let c = self.state.lock().unwrap();
        TuningSnapshot {
            short_allowance: Duration::from_nanos(c.settings.allowance),
            rank_request: Duration::from_nanos(c.settings.request),
            long: rotation.unwrap_or_else(|| {
                LongScheduling::Residency(Duration::from_nanos(c.settings.residency))
            }),
            completions: c.completions,
            demotions: c.demotions,
            recalibrations: c.recalibrations,
            reached: c.reached,
        }
    }
}

pub(super) struct Meter<'a> {
    pub settings: Settings,
    tuner: &'a Tuner,
    local: Observations,
    last: Instant,
    count: u64,
    elapsed: u64,
}

impl<'a> Meter<'a> {
    pub fn new(tuner: &'a Tuner) -> Self {
        Self {
            settings: tuner.state.lock().unwrap().settings,
            tuner,
            local: Observations::default(),
            last: Instant::now(),
            count: 0,
            elapsed: 0,
        }
    }

    pub fn record(
        &mut self,
        previous: u64,
        total: u64,
        elapsed: u64,
        short: bool,
        done: bool,
        demoted: bool,
    ) {
        self.local
            .record(previous, total, elapsed, short, done, demoted);
        self.count += 1;
        self.elapsed = self.elapsed.saturating_add(elapsed);
    }

    pub fn tick(&mut self, pool: &super::Shared, parking: bool) {
        if self.count == 0 {
            return;
        }
        let c = self.tuner.config;
        let cold = !self.settings.calibrated && self.local.completed >= c.samples as u64;
        if !parking && !cold {
            if !self.count.is_multiple_of(64) && self.elapsed < 1_000_000 {
                return;
            }
            self.elapsed = 0;
            if self.last.elapsed() < c.aggregation {
                return;
            }
        }
        let mut state = self.tuner.state.lock().unwrap();
        self.last = Instant::now();
        state.update(
            c,
            &self.local,
            self.last,
            pool.long_backlog(),
            pool.peers.len(),
        );
        // Serialize publication with the update so a delayed worker cannot
        // overwrite a newer estimate after dropping the controller lock.
        if self.tuner.allowance.load() != state.settings.allowance {
            self.tuner.allowance.store(state.settings.allowance);
        }
        self.settings = state.settings;
        drop(state);
        self.local = Observations::default();
        self.count = 0;
        self.elapsed = 0;
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn batch(ns: u64, n: usize) -> Observations {
        let mut x = Observations::default();
        for _ in 0..n {
            x.record(0, ns, ns, true, true, false);
        }
        x
    }

    #[test]
    fn long_backlog_includes_work_published_after_exhaustion() {
        use super::super::{Executor, Policy};
        use std::sync::mpsc;

        let pool = Executor::new(1, Policy::Local).unwrap();
        let spawn = pool.spawner();
        let (started_tx, started_rx) = mpsc::channel();
        let (release_tx, release_rx) = mpsc::channel();
        spawn
            .spawn_detached(async move {
                started_tx.send(()).unwrap();
                release_rx.recv_timeout(Duration::from_secs(5)).unwrap();
            })
            .unwrap();
        started_rx.recv_timeout(Duration::from_secs(5)).unwrap();
        spawn.spawn_detached(async {}).unwrap();
        pool.shared
            .exhausted
            .store(true, std::sync::atomic::Ordering::Relaxed);
        spawn.spawn_detached(async {}).unwrap();
        let depth = pool.shared.long_backlog();
        release_tx.send(()).unwrap();
        assert_eq!(depth, 2);
    }

    #[test]
    fn histogram_covers_the_entire_counter() {
        for bit in 0..64 {
            for n in [1u64 << bit, (1u64 << bit).saturating_add(1), u64::MAX] {
                let a = batch(n, 1).lifetime.percentile(0.95);
                assert!(a >= n && a - n <= n.div_ceil(4));
            }
        }
    }

    #[test]
    fn default_short_starts_at_five_ms_and_caps_feedback() {
        let c = TwoClassConfig::default();
        c.validate().unwrap();
        let start = Instant::now();
        let mut ctl = Controller::new(c, start);
        assert_eq!(ctl.settings.allowance, 5_000_000);
        ctl.update(c, &batch(20_000_000, 256), start, 0, 4);
        assert_eq!(ctl.settings.allowance, 5_000_000);
        ctl.update(c, &batch(10_000, 256), start + c.adjustment, 0, 4);
        assert_eq!(ctl.settings.allowance, 12_800);
    }

    #[test]
    fn calibration_decay_sparse_samples_and_step_limit() {
        let c = TwoClassConfig::default();
        let start = Instant::now();
        let mut ctl = Controller::new(c, start);
        ctl.update(c, &batch(1_000_000, 255), start, 0, 4);
        assert_eq!(ctl.settings.allowance, 5_000_000);
        ctl.update(c, &batch(1_000_000, 1), start, 0, 4);
        assert_eq!(ctl.settings.allowance, 1_310_720);
        ctl.update(c, &batch(2_000_000, 1), start + c.half_life, 0, 4);
        assert_eq!(ctl.history.0.iter().sum::<f64>(), 129.);
        assert_eq!(ctl.settings.allowance, 1_310_720);
        ctl.update(
            c,
            &batch(2_000_000, 256),
            start + c.half_life + c.adjustment,
            0,
            4,
        );
        assert_eq!(ctl.settings.allowance, 1_638_400);
        assert_eq!(ctl.recalibrations, 1);
    }

    #[test]
    fn sparse_windows_accumulate_after_calibration() {
        let c = TwoClassConfig::default();
        let start = Instant::now();
        let mut ctl = Controller::new(c, start);
        ctl.update(c, &batch(10_000, 256), start, 0, 4);
        ctl.update(c, &batch(1_000_000, 200), start + c.adjustment, 0, 4);
        assert_eq!(ctl.settings.allowance, 12_800);
        ctl.update(c, &batch(1_000_000, 56), start + c.adjustment * 2, 0, 4);
        assert_eq!(ctl.settings.allowance, 1_310_720);
        assert_eq!(ctl.recalibrations, 2);
        ctl.update(c, &batch(10_000, 255), start + c.adjustment * 3, 0, 4);
        ctl.update(c, &batch(10_000, 1), start + c.half_life * 8, 0, 4);
        assert_eq!(ctl.settings.allowance, 1_310_720);
        assert_eq!(ctl.samples, 1);
    }

    #[test]
    fn sparse_milestones_guard_the_whole_sample() {
        let c = TwoClassConfig::default();
        let now = Instant::now();
        for unfinished in [20, 55, 56, 256] {
            let mut ctl = Controller::new(c, now);
            ctl.guard = Some(Box::new(Milestones([0; 64])));
            ctl.update(c, &batch(1_000_000, 256), now, 0, 4);
            let mut first = batch(10_000, 200);
            for _ in 0..unfinished {
                first.record(0, 500_000, 500_000, true, false, false);
            }
            ctl.update(c, &first, now + c.adjustment, 0, 4);
            ctl.update(c, &batch(10_000, 56), now + c.adjustment * 2, 0, 4);
            assert_eq!(ctl.settings.allowance, 1_310_720, "unfinished={unfinished}");
        }
    }

    #[test]
    fn a_step_change_in_both_directions_bypasses_smoothing() {
        let c = TwoClassConfig::default();
        let start = Instant::now();
        let mut ctl = Controller::new(c, start);
        for (i, ns) in [10_000, 1_000_000, 10_000].into_iter().enumerate() {
            ctl.update(c, &batch(ns, 256), start + c.adjustment * i as u32, 0, 4);
            assert_eq!(ctl.recalibrations, 1 + i as u64);
            assert_eq!(
                ctl.settings.allowance,
                if i == 1 { 1_310_720 } else { 12_800 }
            );
        }
    }

    #[test]
    fn nonterminating_tasks_and_independent_long_controls() {
        let c = TwoClassConfig::default();
        let start = Instant::now();
        let mut ctl = Controller::new(c, start);
        let mut d = Observations::default();
        d.record(0, 1_000_000, 1_000_000, true, false, true);
        for i in 1..=1000 {
            d.record(
                i * 1_000_000,
                (i + 1) * 1_000_000,
                1_000_000,
                false,
                false,
                false,
            );
        }
        ctl.update(c, &d, start + c.aggregation, 20_000, 4);
        assert_eq!(ctl.completions, 0);
        assert_eq!(ctl.demotions, 1);
        assert_eq!(ctl.reached[0], 1);
        assert_eq!(ctl.reached[29], 1);
        assert_eq!(ctl.reached[30], 0);
        assert_eq!(ctl.settings.request, 8_000);
        assert_eq!(ctl.settings.residency, 12_000);
        ctl.update(c, &d, start + c.request_interval, 1, 4);
        assert_eq!(ctl.settings.request, 10_000);
        assert_eq!(ctl.settings.residency, 15_000);
        assert_eq!(ctl.settings.allowance, 5_000_000);
    }

    #[test]
    fn bounds_fixed_mode_and_invalid_configuration() {
        let fixed = Budget::Fixed(Duration::from_micros(19));
        let mut c = TwoClassConfig {
            short_allowance: fixed,
            long_residency: fixed,
            long_request: fixed,
            ..Default::default()
        };
        let start = Instant::now();
        let mut ctl = Controller::new(c, start);
        ctl.update(c, &batch(1_000_000, 500), start + c.request_interval, 1, 4);
        assert_eq!(ctl.settings.allowance, 19_000);
        assert_eq!(fixed.step(19_000, u64::MAX), 19_000);
        assert_eq!(ctl.recalibrations, 0);
        c.short_allowance = Budget::Auto {
            min: Duration::from_nanos(10),
            initial: Duration::from_nanos(1),
            max: Duration::MAX,
        };
        assert!(c.validate().is_err());
        c.short_allowance = Budget::Fixed(Duration::ZERO);
        assert!(c.validate().is_err());
        c.short_allowance = fixed;
        c.samples = 0;
        assert!(c.validate().is_err());
    }

    #[test]
    fn unfinished_requests_veto_probe_calibration_then_age_out() {
        let c = TwoClassConfig::default();
        let now = Instant::now();
        let mut ctl = Controller::new(c, now);
        ctl.guard = Some(Box::new(Milestones([0; 64])));
        let mut d = batch(10_000, 256);
        for _ in 0..256 {
            d.record(0, 250_000, 250_000, true, false, false);
            d.record(250_000, 500_000, 250_000, true, false, false);
        }
        ctl.update(c, &d, now, 0, 4);
        assert_eq!(ctl.settings.allowance, 5_000_000);
        assert_eq!(ctl.reached[18], 256);
        assert_eq!(ctl.recalibrations, 0);
        ctl.update(c, &batch(10_000, 512), now + c.adjustment, 0, 4);
        assert_eq!(ctl.settings.allowance, 3_750_000);
        assert_eq!(ctl.reached[18], 256);
    }

    #[test]
    fn milestones_can_raise_a_small_grant_before_any_job_finishes() {
        let c = TwoClassConfig {
            short_allowance: Budget::Auto {
                initial: Duration::from_micros(10),
                min: Duration::from_micros(8),
                max: Duration::from_millis(5),
            },
            ..Default::default()
        };
        let now = Instant::now();
        let mut ctl = Controller::new(c, now);
        ctl.guard = Some(Box::new(Milestones([0; 64])));
        let mut d = Observations::default();
        for _ in 0..256 {
            d.record(0, 1_000_000, 1_000_000, true, false, true);
        }
        ctl.update(c, &d, now + c.adjustment, 0, 4);
        assert_eq!(ctl.settings.allowance, 655_360);
        assert_eq!(ctl.completions, 0);
        assert!(!ctl.settings.calibrated);
        ctl.update(c, &batch(10_000, 256), now + c.half_life * 6, 0, 4);
        assert_eq!(ctl.settings.allowance, 12_800);
    }

    #[test]
    fn sparse_outliers_do_not_block_learning_and_fixed_is_immutable() {
        let c = TwoClassConfig::default();
        let now = Instant::now();
        let mut d = batch(1_000_000, 256);
        for _ in 0..4 {
            d.record(0, 10_000_000, 10_000_000, true, false, true);
        }
        for (budget, expected) in [
            (c.short_allowance, 1_310_720),
            (Budget::Fixed(Duration::from_micros(20)), 20_000),
        ] {
            let c = TwoClassConfig {
                short_allowance: budget,
                ..c
            };
            let mut tuner = Tuner::new(c);
            tuner.guard_allowance();
            tuner.state.get_mut().unwrap().update(c, &d, now, 0, 4);
            assert_eq!(tuner.snapshot().short_allowance.as_nanos(), expected);
        }
    }
}
