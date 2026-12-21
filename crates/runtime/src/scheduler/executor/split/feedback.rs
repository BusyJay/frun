//! Worker-local feedback for the three-class executor.
use super::*;

/// Independent feedback controls for `Executor::three_class_with_tuning`.
#[derive(Clone, Copy, Debug)]
pub struct ThreeClassTuning {
    /// Use service milestones to guard the automatic lifetime estimate.
    pub guard_allowance: bool,
    /// Shorten time-based turns at the first yield under queue pressure.
    pub adaptive_turn: bool,
    /// Adjust service ratios from measured demand on this worker.
    pub adaptive_shares: bool,
}

impl ThreeClassTuning {
    /// Reproduce the original three-class policy, including its learner.
    pub const OFF: Self = Self {
        guard_allowance: false,
        adaptive_turn: false,
        adaptive_shares: false,
    };

    /// Enable all three mechanisms together.
    pub const ALL: Self = Self {
        guard_allowance: true,
        adaptive_turn: true,
        adaptive_shares: true,
    };
}

impl Default for ThreeClassTuning {
    fn default() -> Self {
        Self {
            guard_allowance: true,
            ..Self::OFF
        }
    }
}

#[derive(Default, Clone, Copy)]
pub(super) struct Demand {
    fresh: usize,
    short: usize,
}

impl Demand {
    fn sample(fifo: &Fifo<'_>, three: &Continuations, ranked: usize) -> Self {
        let workers = fifo.shared.peers.len();
        let slot = fifo.owner.borrow();
        let local = &slot.as_ref().unwrap().queue;
        let fresh = local.capacity() - local.spare_capacity();
        Self {
            fresh: fresh.saturating_add(fifo.shared.queue.backlog().div_ceil(workers)),
            short: ranked.saturating_add(three.queue.backlog().div_ceil(workers)),
        }
    }

    // Sample the number of unstarted peers at the first yield. A quiet
    // turn may finish small jobs. During bursts share 180 us across them.
    fn fresh_limit(self, limit: i128) -> i128 {
        if self.fresh <= 1 {
            limit.max(1_250_000)
        } else {
            limit.min((180_000 / self.fresh as i128).max(1_000))
        }
    }

    fn budget(self, fresh: bool, cap: i128, adaptive: bool) -> i128 {
        if fresh && adaptive {
            // The generic queue discount can fall below the Fresh floor.
            self.fresh_limit(cap)
        } else {
            self.limit(fresh, cap).max(1)
        }
    }

    fn limit(self, fresh: bool, cap: i128) -> i128 {
        // Don't accelerate transfers into an already saturated Short queue.
        if fresh && self.short >= BATCH {
            return cap;
        }
        let waiting = if fresh { self.fresh } else { self.short };
        let period = cap / (1 + waiting / BATCH) as i128;
        // Amortize dispatch during a drain. A new arrival removes this
        // floor at the next decision, and the configured cap still wins.
        if !fresh && self.fresh == 0 {
            period.max(cap.min(80_000))
        } else {
            period
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) struct Shares {
    // Multipliers for service debt. The class with the smaller charge
    // receives proportionally more time.
    pub fresh_cost: i128,
    pub short_cost: i128,
    pub long_cost: i128,
}

impl Default for Shares {
    fn default() -> Self {
        Self {
            fresh_cost: 1,
            short_cost: 1,
            long_cost: 4,
        }
    }
}

#[derive(Default)]
pub(super) struct Feedback {
    pub shares: Shares,
    total: i128,
    fresh_service: i128,
    starts: usize,
    previous: usize,
    pub(super) short_limit: Option<i128>,
}

impl Feedback {
    pub fn limit(
        fifo: &Fifo<'_>,
        three: &Continuations,
        ranked: usize,
        fresh: bool,
        cap: i128,
        adaptive: bool,
    ) -> i128 {
        Demand::sample(fifo, three, ranked).budget(fresh, cap, adaptive)
    }

    pub fn record(&mut self, fresh: bool, service: i128) -> bool {
        self.total += service;
        if fresh {
            self.starts += 1;
            self.fresh_service += service;
        }
        self.total >= 2_000_000
    }

    // Sampling needs queue estimates and a coherent copy for diagnostics.
    // Keep both the queue reads and publication off the common turn path.
    #[cold]
    pub(super) fn sample(
        &mut self,
        fifo: &Fifo<'_>,
        three: &Continuations,
        fair: &fair::Fair,
        ranked: usize,
        pool: &Shared,
        service_due: bool,
    ) {
        let pending = pool
            .timers
            .get()
            .map_or(0, |t| t.lanes[fifo.id].len.load(Relaxed));
        let demand = Demand::sample(fifo, three, fair.waiting(ranked).saturating_add(pending));
        if service_due {
            if three.tuning.adaptive_shares {
                self.update(demand, pool.long_backlog());
            } else {
                *self = Self::default();
            }
        }
        if let Some(exchange) = &fair.exchange {
            let report = self.snapshot(demand, fifo.shared.turn, three, Some(exchange));
            *fifo.shared.tuner.workers[fifo.id].lock().unwrap() = report;
        }
    }

    #[cold]
    pub(super) fn snapshot(
        &self,
        demand: Demand,
        turn: Turn,
        three: &Continuations,
        exchange: Option<&exchange::Exchange>,
    ) -> WorkerTuning {
        let settings = three.exchange.unwrap();
        let adaptive = settings.policy == ExchangePolicy::Adaptive;
        let estimate = |fresh: bool| {
            if turn.ns == i128::MAX {
                return ShortTurn::Polls(turn.polls as usize);
            }
            let mut cap = turn.ns;
            if three.tuning.adaptive_turn {
                if !fresh && let Some(limit) = self.short_limit {
                    cap = cap.min(limit);
                }
                cap = demand.budget(fresh, cap, adaptive);
            }
            ShortTurn::Service(Duration::from_nanos(cap as u64))
        };
        let (long_pressure, long_period, long_turn) = exchange.map_or(
            (0, settings.config.long_interval, ShortTurn::Polls(1)),
            |x| x.snapshot(adaptive),
        );
        WorkerTuning {
            fresh_depth: demand.fresh,
            short_depth: demand.short,
            long_pressure,
            long_period,
            fresh_turn: estimate(true),
            short_turn: estimate(false),
            long_turn,
        }
    }

    fn update(&mut self, demand: Demand, long: usize) {
        // Starts plus growth in the pending population approximate new
        // arrivals per worker. Use observed Fresh cost to distinguish
        // sustained demand from draining a burst of tiny submissions.
        let arrivals = self
            .starts
            .saturating_add(demand.fresh)
            .saturating_sub(self.previous);
        // A nonempty queue already qualifies. With fresh == 0 the
        // arrival estimate is at most the starts in this sample.
        let busy = demand.fresh == 0
            && self.starts > 0
            && self.fresh_service * arrivals as i128 * 5 >= self.total * self.starts as i128 * 2;
        let (fresh_cost, short_cost) = if demand.fresh > 0 || busy {
            (1, 2)
        } else if demand.short > 0 {
            (2, 1)
        } else {
            (1, 1)
        };
        let long_cost = if demand.short >= BATCH || demand.fresh >= BATCH {
            9
        } else if long > 0 && demand.short == 0 && demand.fresh == 0 {
            2
        } else {
            4
        };
        self.shares = Shares {
            fresh_cost,
            short_cost,
            long_cost,
        };
        // A worker can spend substantial service on arrivals yet see
        // an empty Fresh queue at almost every Short dispatch. Under
        // competition spread 1 ms across waiting continuations, keeping
        // a positive floor for cheap polls. Recompute at every sample.
        self.short_limit =
            (demand.short >= BATCH && self.fresh_service * 8 >= self.total && self.total > 0)
                .then(|| (1_000_000 / demand.short as i128).max(12_000));
        self.previous = demand.fresh;
        self.total = 0;
        self.fresh_service = 0;
        self.starts = 0;
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn snapshot_includes_both_queue_discounts_and_the_short_cap() {
        let mut three = Continuations::new(ShortOrder::LocalEevdf, ThreeClassTuning::ALL);
        three.exchange = Some(ExchangeSettings {
            config: ExchangeConfig::default(),
            lag_limit: None,
            policy: ExchangePolicy::Adaptive,
        });
        let mut feedback = Feedback::default();
        let demand = Demand {
            fresh: 200,
            short: 32,
        };
        assert!(feedback.record(true, 2_000_000));
        feedback.update(demand, 0);
        let turn = Turn::new(ShortTurn::Service(Duration::from_micros(500)));
        let sample = feedback.snapshot(demand, turn, &three, None);
        assert_eq!((sample.fresh_depth, sample.short_depth), (200, 32));
        assert_eq!(
            sample.fresh_turn,
            ShortTurn::Service(Duration::from_micros(1))
        );
        // The competition cap is 1 ms / 32. Four batches divide it by five.
        assert_eq!(
            sample.short_turn,
            ShortTurn::Service(Duration::from_nanos(6250))
        );
    }

    #[test]
    fn fresh_budget_scales_with_unstarted_work() {
        for (fresh, expected) in [
            (0, 1_250_000),
            (1, 1_250_000),
            (2, 90_000),
            (180, 1_000),
            (usize::MAX, 1_000),
        ] {
            let demand = Demand {
                fresh,
                short: BATCH,
            };
            assert_eq!(demand.fresh_limit(500_000), expected);
        }
        assert_eq!(Demand { fresh: 2, short: 0 }.fresh_limit(30_000), 30_000);
    }

    #[test]
    fn adaptive_fresh_floor_survives_an_empty_short_queue() {
        let (mut locals, shared) = lanes(Some(TwoClassConfig::default()), 1);
        let shared = shared.unwrap();
        let three = Continuations::new(ShortOrder::GlobalFifo, ThreeClassTuning::ALL);
        let owner = RefCell::new(Some(Local {
            pool: 0,
            queue: locals.pop().unwrap().unwrap(),
            foreground: false,
        }));
        let fifo = Fifo {
            shared: &shared,
            owner: &owner,
            id: 0,
            seed: 0,
            turns: 0,
            revealed: false,
        };
        let mut depth = 0;
        for target in [3_999, 4_000, 8_000] {
            while depth < target {
                let task = Runnable::new(Work::detached(async {}));
                shared
                    .queue
                    .tickets
                    .push(Packet::Fresh(task, Duration::ZERO));
                depth += 1;
            }
            assert_eq!(
                Feedback::limit(&fifo, &three, 0, true, 500_000, true),
                1_000,
                "Fresh depth {depth}"
            );
        }
        assert_eq!(Feedback::limit(&fifo, &three, 0, true, 500_000, false), 499);
        for _ in 0..depth {
            assert!(shared.queue.pop().is_some());
        }
        for _ in 0..4_000 {
            let task = Runnable::new(Work::detached(async {}));
            shared
                .queue
                .push_overflow(Packet::Fresh(task, Duration::ZERO));
        }
        for _ in 0..64 {
            let task = Runnable::new(Work::detached(async {}));
            three.queue.push_overflow(Packet::Timed(task, 1, 1, 0));
        }
        let demand = Demand::sample(&fifo, &three, 0);
        assert_eq!((demand.fresh, demand.short), (4_000, 64));
        assert_eq!(
            Feedback::limit(&fifo, &three, 0, true, 500_000, true),
            1_000
        );
    }

    #[test]
    fn turn_follows_own_queue_and_avoids_flooding_short() {
        let mut d = Demand {
            fresh: BATCH,
            short: 0,
        };
        assert_eq!(d.limit(true, 500_000), 250_000);
        assert_eq!(d.limit(false, 500_000), 500_000);
        d.short = BATCH * 3;
        assert_eq!(d.limit(false, 500_000), 125_000);
        assert_eq!(d.limit(true, 500_000), 500_000);
        d.short = usize::MAX;
        assert!(d.limit(false, 500_000) <= 1);
        d.fresh = 0;
        assert_eq!(d.limit(false, 500_000), 80_000);
        assert_eq!(d.limit(false, 25_000), 25_000);
        d.fresh = 1;
        assert!(d.limit(false, 500_000) <= 1);
    }

    #[test]
    fn shares_follow_arrivals_and_recover() {
        let mut feedback = Feedback::default();
        assert!(!feedback.record(true, 800_000));
        assert!(feedback.record(false, 1_200_000));
        feedback.update(Demand::default(), 0);
        assert_eq!(feedback.shares.short_cost, 2);
        feedback.update(
            Demand {
                fresh: BATCH,
                short: BATCH,
            },
            1,
        );
        assert_eq!(feedback.shares.long_cost, 9);
        assert_eq!(feedback.shares.short_cost, 2);
        // Draining prior submissions is not sustained arrival demand.
        assert!(feedback.record(true, 2_000_000));
        feedback.update(
            Demand {
                fresh: 0,
                short: BATCH,
            },
            1,
        );
        assert_eq!(feedback.shares.fresh_cost, 2);
        feedback.update(Demand::default(), 32);
        assert_eq!(feedback.shares.long_cost, 2);
        feedback.update(Demand::default(), 0);
        assert_eq!(feedback.shares, Shares::default());
    }

    #[test]
    fn short_turn_uses_recent_intake_and_recovers_on_the_next_sample() {
        let mut feedback = Feedback::default();
        for (fresh, short, expected) in [
            (249_999, 32, None),
            (250_000, BATCH - 1, None),
            (250_000, 32, Some(31_250)),
            (500_000, usize::MAX, Some(12_000)),
            (0, 256, None),
        ] {
            if fresh > 0 {
                assert!(!feedback.record(true, fresh));
            }
            assert!(feedback.record(false, 2_000_000 - fresh));
            // Arrivals have already left the FIFO.
            feedback.update(Demand { fresh: 0, short }, 0);
            assert_eq!(feedback.short_limit, expected);
        }
    }

    #[test]
    fn service_balance_remains_bounded_across_ratio_changes() {
        let mut outer = Balance::default();
        let mut fair = fair::Fair::new(8, 8000, ShortAdmission::default());
        for (fresh_cost, short_cost, long_cost, expected) in [
            (1, 2, 9, [60, 30, 10]),
            (2, 1, 9, [30, 60, 10]),
            (1, 1, 4, [40, 40, 20]),
            (1, 1, 2, [33, 33, 33]),
        ] {
            let mut totals = [0i128; 3];
            for i in 0..10_000 {
                let service = 1 + i * 31 % 101;
                let short = outer.debt <= 0;
                outer.charge_weighted(short, service, long_cost);
                if short {
                    let fresh = fair.prefers_intake();
                    fair.charge_intake(
                        fresh,
                        service * if fresh { fresh_cost } else { short_cost },
                    );
                    totals[usize::from(!fresh)] += service;
                } else {
                    totals[2] += service;
                }
            }
            let total = totals.iter().sum::<i128>();
            for (got, want) in totals.into_iter().zip(expected) {
                assert!((100 * got - want * total).abs() < total);
            }
        }
    }
}
