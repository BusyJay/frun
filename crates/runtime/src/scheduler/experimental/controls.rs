//! Policy controls for comparing admission, ordering and exchange on
//! the same executor. The adaptive entry point lives in the parent.
use super::*;

impl Executor {
    /// Start the workers. Zero workers is invalid.
    pub fn new(workers: usize, policy: Policy) -> io::Result<Self> {
        Self::build(workers, policy, None, None, None)
    }

    /// Start a shared FIFO/EEVDF pool with independently tunable budgets.
    ///
    /// ```
    /// use frun_runtime::experimental::{Executor, TwoClassConfig};
    /// let pool = Executor::two_class(2, TwoClassConfig::default()).unwrap();
    /// assert!(pool.tuning().is_some());
    /// ```
    pub fn two_class(workers: usize, config: TwoClassConfig) -> io::Result<Self> {
        config.validate()?;
        Self::build(workers, Policy::Eevdf, Some(config), None, None)
    }

    /// Start a bounded local Short EEVDF pool with FIFO Long residency.
    ///
    /// ```
    /// use frun_runtime::experimental::{Executor, FairShortConfig};
    /// let pool = Executor::fair_short(4, FairShortConfig::default()).unwrap();
    /// assert!(pool.tuning().is_some());
    /// ```
    pub fn fair_short(workers: usize, config: FairShortConfig) -> io::Result<Self> {
        Self::fair_short_with_admission(workers, config, ShortAdmission::default())
    }

    /// Choose how Short jobs compete for service during bursts.
    ///
    /// ```
    /// use frun_runtime::experimental::{Executor, ShortAdmission};
    /// let admission = ShortAdmission { adaptive_turn: true, reserve: true };
    /// let pool = Executor::fair_short_with_admission(4, Default::default(), admission).unwrap();
    /// ```
    pub fn fair_short_with_admission(
        workers: usize,
        config: FairShortConfig,
        admission: ShortAdmission,
    ) -> io::Result<Self> {
        let mut settings = config.settings()?;
        settings.separate_returns = admission.reserve;
        Self::build(
            workers,
            Policy::Eevdf,
            Some(settings),
            Some((config.short_capacity, admission)),
            None,
        )
    }

    /// Compare Short queue orders under identical Fresh and Long policies.
    /// Ordinary submissions get one Fresh turn with the same repoll
    /// limit as Short. Sleeping ends the turn even with budget left.
    /// Milestones guard automatic grants against biased completion samples.
    /// Use `three_class_with_tuning` to select each feedback mechanism.
    ///
    /// ```
    /// use frun_runtime::experimental::{Executor, ShortOrder};
    /// let pool = Executor::three_class(4, Default::default(), ShortOrder::LocalEevdf).unwrap();
    /// ```
    pub fn three_class(
        workers: usize,
        config: FairShortConfig,
        order: ShortOrder,
    ) -> io::Result<Self> {
        Self::three_class_with_tuning(workers, config, order, ThreeClassTuning::default())
    }

    /// Select independent three-class feedback mechanisms.
    pub fn three_class_with_tuning(
        workers: usize,
        config: FairShortConfig,
        order: ShortOrder,
        tuning: ThreeClassTuning,
    ) -> io::Result<Self> {
        let policy = match order {
            ShortOrder::LocalEevdf => Policy::Eevdf,
            _ => Policy::Fifo,
        };
        Self::build(
            workers,
            policy,
            Some(config.settings()?),
            Some((config.short_capacity, ShortAdmission::default())),
            Some((order, tuning, None)),
        )
    }

    /// Use bounded local Short and Long EEVDF with periodic exchange.
    /// The exchange configuration supersedes the single Long residency.
    pub fn three_class_with_exchange(
        workers: usize,
        config: FairShortConfig,
        tuning: ThreeClassTuning,
        exchange: ExchangeConfig,
    ) -> io::Result<Self> {
        Self::exchanging(
            workers,
            config,
            tuning,
            exchange,
            None,
            ExchangePolicy::Depth,
        )
    }

    /// Advance Short and Long virtual clocks by service per local task.
    /// Limit the magnitude of imported credit and debt on each transfer.
    /// A zero limit places imports at the destination virtual time.
    pub fn three_class_with_clock(
        workers: usize,
        config: FairShortConfig,
        tuning: ThreeClassTuning,
        exchange: ExchangeConfig,
        lag_limit: Duration,
    ) -> io::Result<Self> {
        Self::three_class_with_lag_budget(
            workers,
            config,
            tuning,
            exchange,
            Budget::Fixed(lag_limit),
        )
    }

    /// Use a fixed transfer limit or learn one per worker and class.
    /// Every 32 ranked polls, move halfway toward the bounded mean poll
    /// time. Only subsequent imports see the new credit and debt limit.
    pub fn three_class_with_lag_budget(
        workers: usize,
        config: FairShortConfig,
        tuning: ThreeClassTuning,
        exchange: ExchangeConfig,
        lag_limit: Budget,
    ) -> io::Result<Self> {
        Self::exchanging(
            workers,
            config,
            tuning,
            exchange,
            Some(lag_limit),
            ExchangePolicy::Depth,
        )
    }

    /// Adjust adaptive exchange periods using per-class poll durations.
    /// A fixed exchange configuration disables period learning. The lag
    /// budget independently controls imported credit and debt.
    pub fn three_class_with_poll_exchange(
        workers: usize,
        config: FairShortConfig,
        tuning: ThreeClassTuning,
        exchange: ExchangeConfig,
        lag_limit: Budget,
    ) -> io::Result<Self> {
        Self::exchanging(
            workers,
            config,
            tuning,
            exchange,
            Some(lag_limit),
            ExchangePolicy::Poll,
        )
    }

    /// Limit the adaptive Short period using a target for one trip through
    /// the waiting FIFO. This is a heuristic, not a deadline.
    /// Start with a 10 ms target for bursty mixed traffic. A Fresh backlog,
    /// pure Short service, or turns spanning the depth period retain the
    /// poll-aware limit. Adaptive Long periods also account for competing
    /// service and poll variability. Fixed periods bypass learning.
    pub fn three_class_with_short_wait(
        workers: usize,
        config: FairShortConfig,
        tuning: ThreeClassTuning,
        exchange: ExchangeConfig,
        lag_limit: Budget,
        target: Duration,
    ) -> io::Result<Self> {
        if target.is_zero() || target.as_nanos() > u64::MAX.into() {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "invalid Short wait target",
            ));
        }
        Self::exchanging(
            workers,
            config,
            tuning,
            exchange,
            Some(lag_limit),
            ExchangePolicy::ShortWait(target.as_nanos() as u64),
        )
    }

    /// Use poll-aware exchange and displace the largest local virtual
    /// runtime, including the just-polled runnable, in Short and Long.
    /// A resident may be evicted again before receiving a poll.
    pub fn three_class_with_max_vruntime(
        workers: usize,
        config: FairShortConfig,
        tuning: ThreeClassTuning,
        exchange: ExchangeConfig,
        lag_limit: Budget,
    ) -> io::Result<Self> {
        Self::exchanging(
            workers,
            config,
            tuning,
            exchange,
            Some(lag_limit),
            ExchangePolicy::MaxVruntime,
        )
    }

    /// Like [Self::three_class_with_max_vruntime], but a Short or Long
    /// resident must run once per admission before exchange can evict it.
    /// This does not bound the time until dispatch.
    pub fn three_class_with_served_max_vruntime(
        workers: usize,
        config: FairShortConfig,
        tuning: ThreeClassTuning,
        exchange: ExchangeConfig,
        lag_limit: Budget,
    ) -> io::Result<Self> {
        Self::exchanging(
            workers,
            config,
            tuning,
            exchange,
            Some(lag_limit),
            ExchangePolicy::ServedMaxVruntime,
        )
    }
}
