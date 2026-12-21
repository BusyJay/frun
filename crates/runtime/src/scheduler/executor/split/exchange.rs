//! Bounded continuation ranks and independent service clocks.
use super::*;

/// Per-worker service periods for two local EEVDF ranks.
/// The periods are upper limits in adaptive mode. A dispatch may overshoot.
#[derive(Clone, Copy, Debug)]
pub struct ExchangeConfig {
    /// Maximum admitted Long tasks, including the running task (1..=128).
    pub long_capacity: usize,
    /// Aggregate Short service between exchanges, excluding Fresh.
    pub short_interval: Duration,
    /// Aggregate Long service between exchanges.
    pub long_interval: Duration,
    /// Shorten each period independently under sustained queue pressure.
    pub adaptive: bool,
}

impl Default for ExchangeConfig {
    fn default() -> Self {
        Self {
            long_capacity: 4,
            short_interval: Duration::from_millis(2),
            long_interval: Duration::from_millis(8),
            adaptive: true,
        }
    }
}

impl ExchangeConfig {
    pub(in super::super) fn validate(self) -> io::Result<()> {
        if !(1..=CAP).contains(&self.long_capacity)
            || [self.short_interval, self.long_interval]
                .into_iter()
                .any(|t| t.is_zero() || t.as_nanos() > u64::MAX.into())
        {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "invalid exchange configuration",
            ));
        }
        Ok(())
    }
}

// Reuse individual poll charges, not cumulative turn service.
#[derive(Default)]
struct PollWindow {
    low: u64,
    high: u64,
    count: u8,
    target: Option<u64>,
}

impl PollWindow {
    fn observe(&mut self, elapsed: u64) {
        let elapsed = elapsed.max(1);
        if self.count == 0 {
            self.low = elapsed;
            self.high = elapsed;
        } else {
            self.low = self.low.min(elapsed);
            self.high = self.high.max(elapsed);
        }
        self.count += 1;
        if self.count == 32 {
            self.target = (self.high / 2 >= self.low).then(|| u64::midpoint(self.low, self.high));
            self.count = 0;
        }
    }

    fn limit(&self, depth: u64, cap: u64) -> u64 {
        let floor = (depth / 16).max(1);
        let ceiling = depth.saturating_mul(3).min(cap);
        self.target.unwrap_or(depth).clamp(floor, ceiling)
    }
}

// Measure class capacity in charged worker time. Queue samples
// are taken at the beginning of a Short turn's accounting, so that turn
// belongs to the next window along with the intervening Fresh and Long work.
#[derive(Clone, Copy, Default)]
struct WaitWindow {
    target: u64,
    total: u64,
    short: u64,
    turns: u64,
}

impl WaitWindow {
    fn record(&mut self, short: bool, elapsed: u64) {
        self.total = self.total.saturating_add(elapsed);
        if short {
            self.short = self.short.saturating_add(elapsed);
            self.turns = self.turns.saturating_add(1);
        }
    }

    fn clear(&mut self) {
        *self = Self {
            target: self.target,
            ..Self::default()
        };
    }

    fn sample(&mut self, pressure: usize, depth: u64, limit: u64) -> u64 {
        let w = *self;
        self.clear();
        // Pure Short service needs no cross-class correction. Keep the
        // existing mixed-poll policy when a typical turn already spans
        // the whole depth-based period.
        if pressure == 0 || w.short == 0 || w.short == w.total {
            return limit;
        }
        let turn = w.short.div_ceil(w.turns);
        if turn >= depth {
            return limit;
        }
        let budget =
            u128::from(w.target) * u128::from(w.short) / u128::from(w.total) / pressure as u128;
        // S <= A, so the quotient fits in u64. Reserve the overshoot
        // up to, but excluding, one mean turn. An exact fit is allowed.
        let reserve = turn - 1;
        limit.min((budget as u64).saturating_sub(reserve).max(1))
    }
}

/// Worker-local prediction for repeated Long polls within one turn.
#[derive(Default)]
pub(super) struct LongCost(u64);

impl LongCost {
    pub(super) fn limit(&self, budget: i128, first: i128) -> u64 {
        let budget = u64::try_from(budget).unwrap_or(u64::MAX);
        let first = u64::try_from(first).unwrap_or(u64::MAX).max(1);
        let cost = if self.0 == 0 {
            first
        } else {
            // Bound the influence of a predecessor with a different cost.
            self.0
                .clamp(first.div_ceil(2), first.saturating_add(first / 4))
        };
        budget.div_ceil(cost).clamp(1, 16)
    }

    pub(super) fn record(&mut self, service: i128, polls: u64) {
        let sample = u64::try_from(service / i128::from(polls))
            .unwrap_or(u64::MAX)
            .max(1);
        self.0 = if self.0 == 0 {
            sample
        } else {
            ((u128::from(self.0) * 7 + u128::from(sample)) / 8) as u64
        };
    }
}

struct Period {
    wait: Option<WaitWindow>,
    window: Option<PollWindow>,
    cap: u64,
    limit: u64,
    service: u64,
    sample_in: u64,
    pressure: usize,
    adaptive: bool,
    round: bool,
    competing_samples: u8,
}

impl Period {
    fn new(cap: Duration, adaptive: bool, poll_aware: bool) -> Self {
        let cap = cap.as_nanos() as u64;
        Self {
            wait: None,
            window: (adaptive && poll_aware).then(PollWindow::default),
            cap,
            limit: cap,
            round: false,
            competing_samples: 0,
            service: 0,
            sample_in: 0,
            pressure: 0,
            adaptive,
        }
    }

    fn turn_budget(&self) -> i128 {
        let remaining = self.limit.saturating_sub(self.service);
        i128::from(
            (self.limit / 4)
                .min(125_000)
                .min(remaining)
                .min(self.sample_in)
                .max(1),
        )
    }

    fn reset(&mut self) {
        self.service = 0;
        self.sample_in = 0;
        self.pressure = 0;
        self.competing_samples = 0;
        self.limit = self.cap;
        if let Some(wait) = &mut self.wait {
            wait.clear();
        }
        if let Some(w) = &mut self.window {
            *w = PollWindow::default();
        }
    }

    // A round consumes less Long service when other classes
    // compete. Preserve longer visits for a mix of cheap and costly polls
    // so the latter cannot absorb nearly all the service in one FIFO trip.
    fn round_limit(&self, competing: bool) -> u64 {
        let depth = self.pressure as u64;
        let divisor = if competing && !self.window.as_ref().is_some_and(|w| w.target.is_some()) {
            depth.saturating_mul(8).saturating_add(1)
        } else {
            depth.div_ceil(4) + 1
        };
        (self.cap / divisor).max(16_000.min(self.cap))
    }

    fn due(&mut self, elapsed: i128, waiting: impl FnOnce() -> usize) -> bool {
        let elapsed = u64::try_from(elapsed).unwrap_or(u64::MAX);
        if self.adaptive && self.sample_in == 0 {
            let pressure = waiting();
            self.pressure = pressure + self.pressure.saturating_sub(pressure) / 2;
            let batches = self.pressure.div_ceil(BATCH).min(255);
            let depth = (self.cap / (1 + batches as u64)).max(1);
            self.limit = depth;
            if self.pressure > 0
                && let Some(w) = &self.window
            {
                self.limit = w.limit(self.limit, self.cap);
            }
            if let Some(wait) = &mut self.wait {
                self.limit = wait.sample(self.pressure, depth, self.limit);
            }
            if self.round {
                let competing = self.competing_samples != 0;
                self.competing_samples = self.competing_samples.saturating_sub(1);
                self.limit = self.round_limit(competing);
            }
            self.sample_in = 1_000_000;
        }
        self.sample_in = self.sample_in.saturating_sub(elapsed);
        self.service = self.service.saturating_add(elapsed);
        if self.service < self.limit {
            return false;
        }
        self.service = 0;
        true
    }
}

pub(super) struct Exchange {
    pub(super) long: Rank<Runnable>,
    capacity: usize,
    request: u64,
    queue: LocalQueue<Packet>,
    origin: Option<i128>,
    seed: usize,
    short_period: Period,
    long_period: Period,
}

impl Exchange {
    pub(super) fn new(
        config: ExchangeConfig,
        poll_aware: bool,
        queue: LocalQueue<Packet>,
        id: usize,
        request: u64,
    ) -> Self {
        let mut long = Rank::new(false);
        long.scale(request);
        Self {
            long,
            capacity: config.long_capacity,
            request,
            queue,
            origin: None,
            seed: id.wrapping_add(31).max(1),
            short_period: Period::new(config.short_interval, config.adaptive, poll_aware),
            long_period: Period::new(config.long_interval, config.adaptive, poll_aware),
        }
    }

    pub(super) fn reset(&mut self) {
        self.short_period.reset();
        self.long_period.reset();
    }

    fn period(&mut self, short: bool) -> &mut Period {
        if short {
            &mut self.short_period
        } else {
            &mut self.long_period
        }
    }

    pub(super) fn observe(&mut self, short: bool, elapsed: u64) {
        if let Some(w) = &mut self.period(short).window {
            w.observe(elapsed);
        }
    }

    pub(super) fn long_budget(&self) -> i128 {
        self.long_period.turn_budget()
    }

    pub(super) fn sampling_long(&self) -> bool {
        self.long_period.adaptive && self.long_period.sample_in == 0
    }

    pub(super) fn snapshot(&self, adaptive: bool) -> (usize, Duration, ShortTurn) {
        let p = &self.long_period;
        let turn = if adaptive && p.sample_in > 0 {
            ShortTurn::Service(Duration::from_nanos(p.turn_budget() as u64))
        } else {
            ShortTurn::Polls(1)
        };
        (p.pressure, Duration::from_nanos(p.limit), turn)
    }

    pub(super) fn tune_short(&mut self, target: u64) {
        if self.short_period.adaptive {
            self.short_period.wait = Some(WaitWindow {
                target,
                ..WaitWindow::default()
            });
        }
    }

    pub(super) fn tune_round(&mut self) {
        if self.long_period.adaptive && self.short_period.wait.is_some() {
            self.long_period.round = true;
        }
    }

    pub(super) fn finish_turn(
        &mut self,
        pool: &Shared,
        fresh: bool,
        short: bool,
        service: i128,
    ) -> bool {
        // A backlog of unstarted work is typical of a finite burst.
        // Preserve locality until intake catches up. Only read its queue
        // at an adaptive Short sample boundary, never on each poll.
        if short
            && !fresh
            && self.short_period.sample_in == 0
            && let Some(wait) = &mut self.short_period.wait
            && pool.short.as_ref().unwrap().queue.backlog() > pool.peers.len()
        {
            wait.clear();
        }
        // A worker can temporarily miss a stream while peers take
        // arrivals. Let both Fresh and Short refresh three Long samples.
        if short {
            self.long_period.competing_samples = 3;
        }
        let due = !fresh
            && self.period(short).due(service, || {
                let waiting = if short {
                    pool.short
                        .as_ref()
                        .unwrap()
                        .three
                        .as_ref()
                        .unwrap()
                        .queue
                        .backlog()
                } else {
                    pool.long_backlog()
                };
                waiting.div_ceil(pool.peers.len())
            });
        if let Some(w) = &mut self.short_period.wait {
            w.record(
                short && !fresh,
                service.clamp(0, i128::from(u64::MAX)) as u64,
            );
        }
        due
    }

    // At most one outstanding Long offer. The owner holds only its
    // reference time while the deque owns the packet.
    pub(super) fn offers(&self) -> usize {
        usize::from(self.origin.is_some())
    }

    pub(super) fn offer(&mut self) -> bool {
        if self.origin.is_some() {
            return false;
        }
        let Some(item) = self.long.export() else {
            return false;
        };
        let origin = self.long.reference();
        match self.queue.try_push_front(item.into()) {
            Ok(()) => {
                self.origin = Some(origin);
                true
            }
            Err(Full(packet)) => {
                let mut item = packet.unpack();
                item.time.shift(origin);
                self.long.restore_offer(item);
                false
            }
        }
    }

    fn pop(&self, pool: &Shared) -> Option<Ready> {
        let packet = pool.global[0].pop().or_else(|| pool.excess())?;
        let mut item = self.long.unpack(packet);
        // Demotion clears the Short keys, including the deadline.
        if item.time.d == item.time.v {
            item.time.d += if item.time.slice == 0 {
                self.request.into()
            } else {
                item.time.slice
            };
        }
        Some(item)
    }

    fn reclaim(&mut self) {
        // Only offer() publishes into this deque. Each Long peer follows
        // the same one-offer rule, so a successful batch steal returns
        // its only packet directly and cannot leave a staged suffix.
        if let Some(origin) = self.origin.take()
            && let Some(packet) = self.queue.pop()
        {
            let mut item = packet.unpack();
            item.time.shift(origin);
            self.long.restore_offer(item);
        }
    }

    pub(super) fn next(&mut self, pool: &Shared, full_search: bool) -> Steal<Ready> {
        self.reclaim();
        if self.long.len() < self.capacity
            && let Some(next) = self.pop(pool)
        {
            self.long.admit(next);
        }
        if let Some(item) = self.long.take() {
            return Steal::Success(item);
        }
        let peers = &pool
            .short
            .as_ref()
            .unwrap()
            .three
            .as_ref()
            .unwrap()
            .long_peers;
        if peers.len() > 1 {
            return match search_peers(&mut self.queue, peers, &mut self.seed, |peer| {
                full_search || peer.may_have_work()
            }) {
                Steal::Success(packet) => {
                    let mut item = packet.unpack();
                    self.long.start_single(&mut item.time);
                    Steal::Success(item)
                }
                Steal::Retry => Steal::Retry,
                Steal::Empty => Steal::Empty,
            };
        }
        Steal::Empty
    }

    fn full_for_exchange(&mut self) -> bool {
        // The running task still occupies one slot. Count the offer for
        // service until turn end, then check whether a peer took it before
        // claiming a replacement. Leave offers exposed if we have room.
        if self.long.len() + self.offers() + 1 < self.capacity {
            return false;
        }
        self.reclaim();
        self.long.len() + 1 >= self.capacity
    }

    pub(super) fn retain(&mut self, pool: &Shared, mut item: Ready, due: bool, evict_max: bool) {
        if due
            && self.full_for_exchange()
            && let Some(next) = self.pop(pool)
        {
            if evict_max {
                if let Some(outgoing) = self.long.replace_max(item, next, self.capacity) {
                    pool.publish(outgoing);
                }
            } else {
                item.time.shift(-self.long.reference());
                self.long.admit(next);
                pool.publish(item);
            }
        } else {
            self.long.insert(item);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn stealing_a_long_offer_leaves_no_staged_packet_to_reclaim() {
        let (src, peer) = LocalQueue::new(2).unwrap();
        let (mut dst, _) = LocalQueue::new(2).unwrap();
        let mut x = Exchange::new(ExchangeConfig::default(), true, src, 0, 1000);
        for ns in [1, 2] {
            let task = Runnable::new(Work::Detached(Box::pin(async {})));
            x.long
                .admit(Packet::Fresh(task, Duration::from_nanos(ns)).unpack());
        }
        assert!(x.offer());
        assert!(!x.offer());
        let Steal::Success(packet) = search_peers(&mut dst, &[peer], &mut 13, |_| true) else {
            panic!()
        };
        assert_eq!(packet.unpack().time.slice, 1);
        assert!(dst.pop().is_none());
        x.reclaim();
        assert_eq!(x.offers(), 0);
        assert!(x.offer());
        x.reclaim();
        assert_eq!(x.long.take().unwrap().time.slice, 2);
        assert_eq!(x.long.len(), 0);
    }

    #[test]
    fn long_exchange_requires_a_full_rank_after_reconciling_the_offer() {
        use std::sync::mpsc;

        let pool = Executor::new(1, Policy::Local).unwrap();
        let (started_tx, started_rx) = mpsc::channel();
        let (release_tx, release_rx) = mpsc::channel();
        pool.spawner()
            .spawn_detached(async move {
                started_tx.send(()).unwrap();
                release_rx.recv_timeout(Duration::from_secs(5)).unwrap();
            })
            .unwrap();
        started_rx.recv_timeout(Duration::from_secs(5)).unwrap();
        let packet = |ns| {
            Packet::Fresh(
                Runnable::new(Work::Detached(Box::pin(async {}))),
                Duration::from_nanos(ns),
            )
        };
        for stolen in [true, false] {
            let (queue, peer) = LocalQueue::new(2).unwrap();
            let config = ExchangeConfig {
                long_capacity: 2,
                ..ExchangeConfig::default()
            };
            let mut exchange = Exchange::new(config, true, queue, 0, 1000);
            exchange.long.admit(packet(2).unpack());
            assert!(exchange.offer());
            if stolen {
                assert!(matches!(peer.steal(), Steal::Success(_)));
            }
            pool.shared.global[0].push(packet(3));
            exchange.retain(&pool.shared, packet(1).unpack(), true, false);
            let waiting = pool.shared.global[0].pop().unwrap().unpack();
            assert_eq!(waiting.time.slice, if stolen { 3 } else { 1 });
            assert_eq!(exchange.long.len(), if stolen { 1 } else { 2 });
            assert_eq!(exchange.offers(), 0);
        }
        release_tx.send(()).unwrap();
    }

    #[test]
    fn wait_cap_reserves_only_the_indivisible_part_of_a_turn() {
        let mut w = WaitWindow {
            target: 10_000_000,
            ..WaitWindow::default()
        };
        assert_eq!(w.sample(128, 50_000, 50_000), 50_000);
        for (pressure, expected) in [
            (0, 50_000),
            (128, 26_876),
            (256, 3438),
            (512, 1),
            (1, 50_000),
        ] {
            for _ in 0..3 {
                w.record(true, 20_000);
            }
            w.record(false, 40_000);
            assert_eq!(w.sample(pressure, 50_000, 50_000), expected);
            assert_eq!((w.total, w.short, w.turns), (0, 0, 0));
        }
        w.record(true, 20_000);
        assert_eq!(w.sample(250, 50_000, 50_000), 50_000);
        w.record(true, 20_000);
        w.record(false, 20_000);
        assert_eq!(w.sample(125, 50_000, 50_000), 20_001);
        w.record(true, 20_000);
        w.record(false, 20_000);
        assert_eq!(w.sample(125, 20_000, 60_000), 60_000);
        w.target = u64::MAX;
        w.record(true, u64::MAX - 1);
        w.record(false, u64::MAX);
        assert_eq!(w.sample(usize::MAX, u64::MAX, u64::MAX), 1);
    }

    #[test]
    fn short_wait_learning_is_optional_and_clears_after_parking() {
        for adaptive in [true, false] {
            let (queue, _peer) = LocalQueue::new(2).unwrap();
            let cfg = ExchangeConfig {
                adaptive,
                ..ExchangeConfig::default()
            };
            let mut x = Exchange::new(cfg, true, queue, 0, 1000);
            x.tune_short(10_000_000);
            x.tune_round();
            assert_eq!(x.long_period.round, adaptive);
            assert!(x.long_period.wait.is_none());
            assert_eq!(x.short_period.wait.is_some(), adaptive);
            if adaptive {
                let p = &mut x.short_period;
                assert!(!p.due(20_000, || 256));
                p.wait.as_mut().unwrap().record(false, 1_000_000);
                for _ in 0..50 {
                    p.wait.as_mut().unwrap().record(true, 20_000);
                    p.due(20_000, || 256);
                }
                assert_eq!(p.limit, 1);
                p.wait.as_mut().unwrap().record(true, 10_000);
                p.wait.as_mut().unwrap().record(false, 50_000);
                x.reset();
                assert!(!x.short_period.due(20_000, || 256));
                assert_eq!(x.short_period.limit, 2_000_000 / 33);
            }
        }
    }

    #[test]
    fn poll_hint_tracks_complete_windows_and_forgets_the_previous_mix() {
        let mut w = PollWindow::default();
        for _ in 0..31 {
            w.observe(250_000);
        }
        assert_eq!(w.target, None);
        w.observe(1_000_000);
        assert_eq!(w.target, Some(625_000));
        assert_eq!(w.limit(242_424, 8_000_000), 625_000);
        assert_eq!(w.limit(888_888, 8_000_000), 625_000);
        assert_eq!(w.limit(200_000, 8_000_000), 600_000);
        assert_eq!(w.limit(250_000, 500_000), 500_000);
        for _ in 0..31 {
            w.observe(100_000);
        }
        assert_eq!(w.target, Some(625_000));
        w.observe(199_999);
        assert_eq!(w.target, None);
        assert_eq!(w.limit(123, 456), 123);
        for _ in 0..31 {
            w.observe(0);
        }
        w.observe(2);
        assert_eq!(w.target, Some(1));
        assert_eq!(w.limit(1600, 3200), 100);
        assert_eq!(w.limit(1, 1), 1);
    }

    #[test]
    fn poll_windows_are_independent_and_reset_on_sleep() {
        let (queue, _peer) = LocalQueue::new(2).unwrap();
        let mut x = Exchange::new(ExchangeConfig::default(), true, queue, 0, 1000);
        for _ in 0..16 {
            x.observe(true, 25_000);
            x.observe(true, 100_000);
            x.observe(false, 250_000);
            x.observe(false, 1_000_000);
        }
        // A learned limit only applies under pressure, on a queue sample.
        assert!(!x.short_period.due(500_000, || 0));
        assert_eq!(x.short_period.limit, 2_000_000);
        assert!(!x.short_period.due(500_000, || unreachable!()));
        assert!(x.short_period.due(10, || 64));
        assert_eq!(x.short_period.limit, 62_500);
        assert!(!x.long_period.due(500_000, || 252));
        assert_eq!(x.long_period.limit, 625_000);
        x.observe(false, u64::MAX);
        x.reset();
        for p in [&x.short_period, &x.long_period] {
            let w = p.window.as_ref().unwrap();
            assert_eq!(w.count, 0);
            assert_eq!(w.target, None);
            assert_eq!(p.limit, p.cap);
        }
        assert!(x.long_period.due(250_000, || 252));
        assert_eq!(x.long_period.limit, 8_000_000 / 33);
    }

    #[test]
    fn long_round_tracks_competition_and_preserves_charged_service() {
        let (queue, _peer) = LocalQueue::new(2).unwrap();
        let mut x = Exchange::new(ExchangeConfig::default(), true, queue, 0, 1000);
        x.tune_round();
        assert!(!x.long_period.round);
        x.tune_short(10_000_000);
        x.tune_round();
        assert!(!x.short_period.round);
        let p = &mut x.long_period;
        assert!(!p.due(1_000_000, || 0));
        p.competing_samples = 1;
        assert!(p.due(1, || 252));
        assert_eq!(p.limit, 16_000);
        assert_eq!(p.competing_samples, 0);
        assert!(!p.due(15_999, || unreachable!()));
        assert!(p.due(1, || unreachable!()));
        assert!(p.due(1_000_000, || unreachable!()));
        assert!(!p.due(1, || 252));
        assert_eq!(p.limit, p.cap / 64);
        for _ in 0..16 {
            x.observe(false, 25_000);
            x.observe(false, 2_000_000);
        }
        let p = &mut x.long_period;
        assert!(p.due(1_000_000, || unreachable!()));
        p.competing_samples = 1;
        assert!(!p.due(1, || 252));
        assert_eq!(p.limit, p.cap / 64);
        p.competing_samples = 1;
        x.reset();
        assert_eq!(x.long_period.competing_samples, 0);
        assert!(x.long_period.round);
        assert_eq!(x.long_period.limit, 8_000_000);
    }

    #[test]
    fn competing_service_ages_by_long_samples_not_polls() {
        let mut p = Period::new(Duration::from_millis(8), true, true);
        p.round = true;
        p.competing_samples = 3;
        for left in [2, 1, 0] {
            assert!(!p.due(1, || 32));
            assert_eq!(p.limit, 8_000_000 / 257);
            assert_eq!(p.competing_samples, left);
            assert!(p.due(999_999, || unreachable!()));
            assert_eq!(p.competing_samples, left);
        }
        assert!(!p.due(1, || 32));
        assert_eq!(p.limit, 8_000_000 / 9);
        p.reset();
        p.competing_samples = 3;
        assert!(p.due(1_000_000, || 32));
        p.reset();
        assert!(!p.due(1, || 32));
        assert_eq!(p.limit, 8_000_000 / 9);
    }

    #[test]
    fn round_is_bounded_at_extreme_depths_and_tiny_caps() {
        for cap in [1, 15_999, 16_000, 8_000_000, u64::MAX] {
            let mut p = Period::new(Duration::from_nanos(cap), true, false);
            for competing in [true, false] {
                let mut last = cap;
                for depth in [0, 1, 8, 128, 256, 4096, usize::MAX] {
                    p.pressure = depth;
                    let limit = p.round_limit(competing);
                    assert!((cap.min(16_000)..=last).contains(&limit));
                    last = limit;
                }
            }
        }
    }

    #[test]
    fn fixed_counts_aggregate_service_and_discards_overshoot() {
        let mut p = Period::new(Duration::from_micros(500), false, true);
        assert!(p.window.is_none());
        for (elapsed, due) in [
            (200_000, false),
            (300_000, true),
            (1_500_000, true),
            (1, false),
        ] {
            assert_eq!(
                p.due(elapsed, || panic!("fixed period sampled backlog")),
                due
            );
        }
    }

    #[test]
    fn adaptive_reacts_to_pressure_and_relaxes_after_drain() {
        let mut p = Period::new(Duration::from_millis(8), true, false);
        assert!(!p.due(250_000, || 0));
        assert!(!p.due(750_000, || unreachable!()));
        assert!(p.due(250_000, || 256));
        assert_eq!(p.limit, 8_000_000 / 33);
        assert!(p.due(750_000, || unreachable!()));
        p.due(1_000_000, || 0);
        assert_eq!(p.limit, 8_000_000 / 17);
        for _ in 0..8 {
            p.due(1_000_000, || 0);
        }
        assert_eq!(p.limit, p.cap);
        assert!(p.due(1_000_000, || usize::MAX));
        assert_eq!(p.limit, p.cap / 256);
        p.reset();
        assert!(!p.due(1, || 0));
        assert_eq!(p.limit, p.cap);
    }
}

#[cfg(test)]
mod turn_tests {
    use super::*;

    #[test]
    fn long_poll_prediction_is_bounded_and_tracks_service() {
        let mut cost = LongCost::default();
        assert_eq!(cost.limit(125_000, 1), 16);
        assert_eq!(cost.limit(100_000, 20_000), 5);
        cost.record(2_000_000, 1);
        assert_eq!(cost.limit(100_000, 20_000), 4);
        cost.record(200_000, 2);
        assert_eq!(cost.0, 1_762_500);
        assert_eq!(cost.limit(1, i128::MAX), 1);
    }

    #[test]
    fn long_turn_respects_next_sample_and_rotation() {
        let mut period = Period::new(Duration::from_millis(8), true, true);
        assert_eq!(period.turn_budget(), 1);
        period.sample_in = 1_000_000;
        assert_eq!(period.turn_budget(), 125_000);
        period.limit = 250_000;
        assert_eq!(period.turn_budget(), 62_500);
        period.service = 220_000;
        assert_eq!(period.turn_budget(), 30_000);
        period.sample_in = 500;
        assert_eq!(period.turn_budget(), 500);
        period.reset();
        assert_eq!(period.turn_budget(), 1);
    }
}
