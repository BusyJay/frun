//! Shared workers for the two-class and three-class policies.
mod exchange;
pub use exchange::ExchangeConfig;
mod fair;
mod feedback;
mod retire;
mod search;
mod timers;
use super::super::worker::search_peers;
use super::*;
pub use fair::{FairShortConfig, ShortAdmission};
pub use feedback::ThreeClassTuning;
use feedback::{Demand, Feedback};
use std::cell::RefCell;
pub(super) use timers::{TimerLane, resume_timers};

pub(super) enum End {
    Foreground,
    Background,
}

// The worker owns the deque for its whole lifetime. Borrow it only for
// queue operations, never across polling, notification or a user drop.
// Identity is compared while both pools are live. No pointer is dereferenced.
struct Local {
    pool: usize,
    queue: LocalQueue<Packet>,
    foreground: bool,
}
thread_local! {
    static OWNER: RefCell<Option<Local>> = const { RefCell::new(None) };
}

// Resolve the policy once per pool. Every poll already reports service
// before any virtual-time change on promotion. No extra clock reads.
#[derive(Clone, Copy)]
struct Turn {
    polls: u64,
    ns: i128,
}

impl Turn {
    fn new(limit: ShortTurn) -> Self {
        match limit {
            ShortTurn::Service(d) => Self {
                polls: u64::MAX,
                ns: d.as_nanos() as i128,
            },
            ShortTurn::Polls(polls) => Self {
                polls: polls as u64,
                ns: i128::MAX,
            },
        }
    }

    fn exhausted(&self, polls: u64, service: i128) -> bool {
        polls >= self.polls || service >= self.ns
    }
}

/// Order for runnable Short jobs after their Fresh turn.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ShortOrder {
    /// Rotate through the shared FIFO at every Short turn.
    GlobalFifo,
    /// Admit to a bounded worker-local FIFO and offer its head to peers.
    LocalFifo,
    /// Use the same admission policy with local virtual deadlines.
    LocalEevdf,
}

// Keep Short wakes out of Fresh even if a ticket space is exhausted.
pub(super) struct Continuations {
    pub(super) exchange: Option<ExchangeSettings>,
    pub(super) long_peers: Vec<Stealer<Packet>>,
    order: ShortOrder,
    tuning: ThreeClassTuning,
    queue: Lane,
}

#[derive(Clone, Copy, PartialEq, Eq)]
pub(super) enum ExchangePolicy {
    Adaptive,
    Depth,
    Poll,
    ShortWait(u64),
    MaxVruntime,
    ServedMaxVruntime,
}

#[derive(Clone, Copy)]
pub(super) struct ExchangeSettings {
    pub(super) config: ExchangeConfig,
    pub(super) lag_limit: Option<Budget>,
    pub(super) policy: ExchangePolicy,
}

impl Continuations {
    pub(super) fn enable_exchange(
        &mut self,
        short: &mut Short,
        config: ExchangeSettings,
        workers: usize,
    ) {
        self.exchange = Some(config);
        let idle = Feedback::default().snapshot(Demand::default(), short.turn, self, None);
        short.tuner.workers = (0..workers)
            .map(|_| CachePadded::new(Mutex::new(idle)))
            .collect();
    }

    pub(super) fn new(order: ShortOrder, tuning: ThreeClassTuning) -> Self {
        Self {
            order,
            tuning,
            exchange: None,
            long_peers: Vec::new(),
            queue: Lane::new(),
        }
    }

    fn pop(&self) -> Option<Ready> {
        self.queue.pop().map(Packet::unpack)
    }
}

// Ticket exhaustion is permanent for one lane. Keep its overflow in
// the same scheduling class, behind all remaining ticketed packets.
struct Lane {
    tickets: GlobalQueue<Packet>,
    overflow: Mutex<VecDeque<Packet>>,
    pending: AtomicUsize,
}

impl Lane {
    fn new() -> Self {
        Self {
            tickets: GlobalQueue::with_block_size(256).unwrap(),
            overflow: Mutex::new(VecDeque::new()),
            pending: AtomicUsize::new(0),
        }
    }

    fn backlog(&self) -> usize {
        self.tickets
            .backlog()
            .saturating_add(self.pending.load(Relaxed))
    }

    fn publish(&self, pool: &Shared, item: Packet) {
        match self.tickets.try_push(item) {
            Ok(()) => pool.parking.signal_after_ticket(),
            Err(item) => {
                self.push_overflow(item);
                pool.parking.signal();
            }
        }
    }

    fn push_overflow(&self, item: Packet) {
        let mut queue = self.overflow.lock().unwrap();
        queue.push_back(item);
        self.pending.store(queue.len(), Release);
    }

    fn pop_overflow(&self) -> Option<Packet> {
        if self.pending.load(Acquire) == 0 {
            return None;
        }
        let mut queue = self.overflow.lock().unwrap();
        let item = queue.pop_front();
        self.pending.store(queue.len(), Release);
        item
    }

    fn pop(&self) -> Option<Packet> {
        self.tickets.pop().or_else(|| self.pop_overflow())
    }
}

pub(super) struct Short {
    search: CachePadded<search::Group>,
    pub(super) three: Option<Continuations>,
    queue: Lane,
    turn: Turn,
    returns: Option<Lane>,
    peers: Vec<Stealer<Packet>>,
    pub(super) tuner: tuning::Tuner,
}

pub(super) fn lanes(
    config: Option<TwoClassConfig>,
    count: usize,
) -> (Vec<Option<LocalQueue<Packet>>>, Option<Box<Short>>) {
    let Some(config) = config else {
        return ((0..count).map(|_| None).collect(), None);
    };
    let (locals, peers) = (0..count)
        .map(|_| {
            let (q, s) = LocalQueue::new(CAP).unwrap();
            (Some(q), s)
        })
        .unzip();
    (
        locals,
        Some(Box::new(Short {
            search: CachePadded::new(search::Group::default()),
            queue: Lane::new(),
            turn: Turn::new(config.short_turn),
            returns: config.separate_returns.then(Lane::new),
            peers,
            three: None,
            tuner: tuning::Tuner::new(config),
        })),
    )
}

// Divide a 20 ms service window across waiting continuations per worker.
// This cap is independent of the Long queue's wait target and disappears
// as the shared Short queue drains.
fn pressure_cap(waiting: usize, workers: usize, floor: u64) -> u64 {
    if waiting == 0 {
        return u64::MAX;
    }
    let depth = waiting.div_ceil(workers);
    (20_000_000 / depth as u64).max(floor)
}

impl Short {
    fn allowance(&self, lifetime: u64, elapsed: u64) -> u64 {
        let learned = self.tuner.allowance();
        if let Some(three) = &self.three {
            let floor = self.tuner.pressure_floor(elapsed);
            if lifetime >= floor && lifetime < learned {
                // Intake can still be deep before continuations accumulate.
                let waiting = three.queue.backlog().saturating_add(self.queue.backlog());
                return learned.min(pressure_cap(waiting, self.peers.len(), floor));
            }
        }
        learned
    }

    // Sample pressure only at the first yield in this turn. Every poll
    // costs at least one ns, so zero identifies a fresh future.
    fn backlogged(&self, before: i128) -> bool {
        self.returns.as_ref().is_some_and(|returns| {
            let queue = if before == 0 { &self.queue } else { returns };
            queue.backlog() >= REFILL
        })
    }

    pub(super) fn place(&self, pool: &Shared, item: Packet, end: End) {
        // Keep ownership on a pool mismatch, reentry or TLS teardown.
        let mut pending = Some(item);
        let _ = OWNER.try_with(|slot| {
            let Ok(mut slot) = slot.try_borrow_mut() else {
                return;
            };
            let Some(local) = slot.as_mut() else { return };
            if local.pool != std::ptr::from_ref(pool).addr() {
                return;
            }
            let item = pending.take().unwrap();
            let push = match end {
                End::Foreground => local.queue.try_push(item),
                End::Background => local.queue.try_push_front(item),
            };
            if let Err(Full(item)) = push {
                pending = Some(item);
            } else if matches!(end, End::Foreground) {
                local.foreground = true;
            }
        });
        if let Some(item) = pending {
            self.put(pool, item);
        } else if pool.peers.len() > 1 {
            pool.parking.signal();
        }
    }

    pub(super) fn put(&self, pool: &Shared, item: Packet) {
        self.queue.publish(pool, item);
    }

    fn rotate(&self, pool: &Shared, item: Packet) {
        let lane = if let Some(three) = &self.three {
            &three.queue
        } else {
            self.returns.as_ref().unwrap_or(&self.queue)
        };
        lane.publish(pool, item);
    }
}

pub(super) fn resume(pool: &Shared, short: bool, item: Ready) {
    if short {
        let shared = pool.short.as_ref().unwrap();
        if shared.three.is_some() {
            shared.rotate(pool, item.into());
        } else {
            shared.put(pool, item.into());
        }
    } else {
        pool.publish(item);
    }
}

struct Fifo<'a> {
    shared: &'a Short,
    owner: &'a RefCell<Option<Local>>,
    id: usize,
    seed: usize,
    turns: usize,
    revealed: bool,
}

fn unpack(packet: Packet) -> Ready {
    let default = matches!(packet, Packet::Fresh(_, Duration::ZERO));
    let mut entry = packet.unpack();
    if default {
        entry.time.slice = 0;
    }
    entry
}

impl Fifo<'_> {
    fn next(&mut self, full_search: bool) -> Steal<Ready> {
        self.next_from(full_search, self.shared.returns.as_ref())
    }

    // With reserved admission, deferred work has its own service share.
    // It must never enter through either of the ordinary refill paths.
    fn next_from(&mut self, full_search: bool, returns: Option<&Lane>) -> Steal<Ready> {
        let mut slot = self.owner.borrow_mut();
        let local = slot.as_mut().unwrap();
        // Check global arrivals even during a chain of local spawns.
        // On a separate turn use the normal steal claim on our own deque
        // so recursive foreground work cannot monopolize the owner end.
        let probe = match self.turns % BATCH {
            n if n == BATCH - 1 => Some(&self.shared.queue),
            n if n == BATCH / 2 - 1 => returns,
            _ => None,
        };
        let rotate =
            self.turns % (2 * BATCH) == 2 * BATCH - 2 && std::mem::take(&mut local.foreground);
        let result = if let Some(item) = probe.and_then(Lane::pop) {
            Steal::Success(item)
        } else if rotate && let Steal::Success(item) = self.shared.peers[self.id].steal() {
            Steal::Success(item)
        } else if let Some(item) = local.queue.pop() {
            Steal::Success(item)
        } else {
            local.foreground = false;
            // Stage fresh arrivals in batches. Pull one continuation at a
            // time so a full return batch cannot delay the next arrival.
            let result = match local
                .queue
                .refill_from::<REFILL>(&self.shared.queue.tickets)
                .or_else(|| self.shared.queue.pop_overflow())
                .or_else(|| returns.and_then(Lane::pop))
            {
                Some(item) => Steal::Success(item),
                None => search_peers(
                    &mut local.queue,
                    &self.shared.peers,
                    &mut self.seed,
                    |peer| full_search || peer.may_have_work(),
                ),
            };
            self.revealed = matches!(result, Steal::Success(_));
            result
        };
        match result {
            Steal::Success(p) => {
                self.turns = self.turns.wrapping_add(1);
                Steal::Success(unpack(p))
            }
            Steal::Retry => Steal::Retry,
            Steal::Empty => Steal::Empty,
        }
    }
}

#[derive(Default)]
struct Balance {
    debt: i128,
    defer: usize,
    searches: u8,
}

impl Balance {
    fn charge(&mut self, short: bool, elapsed: i128) {
        self.charge_weighted(short, elapsed, 4);
    }

    fn charge_weighted(&mut self, short: bool, elapsed: i128, long_cost: i128) {
        if short == (self.debt <= 0) {
            self.debt += if short { elapsed } else { -long_cost * elapsed };
        }
    }

    fn pick<const FAIR: bool>(
        &mut self,
        fifo: &mut Fifo<'_>,
        worker: &mut Worker<'_>,
        fair: &mut fair::Fair,
        final_check: bool,
    ) -> Steal<(Ready, bool)> {
        self.searches = self.searches.wrapping_add(1);
        let prefer_long = self.debt > 0;
        let skip = prefer_long && !final_check && self.defer > 0;
        let first_short = !prefer_long || skip;
        let mut miss = Steal::Empty;
        for short in [first_short, !first_short] {
            // Only skip speculative reservations on apparently empty peers.
            // Bypass hints every 64 dispatches and always before sleeping.
            let full_search = final_check || self.searches.is_multiple_of(64);
            // Long submissions and demotions set the injector hint
            // before publication. Even a stale zero cannot skip the
            // registered search or the periodic full probe.
            if FAIR && !short && !full_search && worker.pool.used.load(Relaxed) == 0 {
                continue;
            }
            let result = if FAIR {
                if short {
                    fair.next_short(worker, fifo, full_search)
                } else {
                    fair.next_long(worker.pool, full_search)
                }
            } else if short {
                fifo.next(full_search)
            } else {
                worker.next()
            };
            match result {
                Steal::Success(task) => {
                    if !short {
                        self.defer = 0;
                    } else if skip {
                        self.defer -= 1;
                    }
                    return Steal::Success((task, short));
                }
                Steal::Retry => miss = Steal::Retry,
                Steal::Empty if !short => self.defer = 7,
                Steal::Empty => {}
            }
        }
        miss
    }
}

fn classify(time: &mut rank::Service, allowance: i128, request: u64) -> bool {
    if time.v < allowance {
        true
    } else {
        // Enter Long at neutral relative time with a fresh request.
        let slice = if time.slice == 0 {
            i128::from(request)
        } else {
            time.slice
        };
        time.v = 0;
        time.d = slice;
        false
    }
}

pub(super) fn run(
    worker: Worker<'_>,
    local: LocalQueue<Packet>,
    long: Option<LocalQueue<Packet>>,
    options: Option<(usize, ShortAdmission)>,
) {
    OWNER.with(|slot| {
        *slot.borrow_mut() = Some(Local {
            pool: Arc::as_ptr(worker.pool).addr(),
            queue: local,
            foreground: false,
        });
        match options {
            Some((capacity, admission)) => drive::<true>(worker, slot, capacity, admission, long),
            None => drive::<false>(worker, slot, 0, ShortAdmission::default(), None),
        }
        let local = slot.take();
        drop(local);
    });
}

fn drive<const FAIR: bool>(
    mut worker: Worker<'_>,
    owner: &RefCell<Option<Local>>,
    capacity: usize,
    admission: ShortAdmission,
    long: Option<LocalQueue<Packet>>,
) {
    let pool = worker.pool;
    let shared = pool.short.as_ref().unwrap();
    let mut fifo = Fifo {
        shared,
        owner,
        id: worker.id,
        seed: worker.id.wrapping_add(13).max(1),
        turns: 0,
        revealed: false,
    };
    let mut balance = Balance::default();
    let mut feedback = Feedback::default();

    let mut retired = retire::Retired::default();
    let mut clock = clock::Clock::new();
    let mut meter = tuning::Meter::new(&shared.tuner);
    let mut fair = fair::Fair::new(capacity, meter.settings.request, admission);
    let mut evict_max = false;
    let mut adaptive = false;
    let mut long_cost = exchange::LongCost::default();
    if let Some(queue) = long {
        let config = shared.three.as_ref().unwrap().exchange.unwrap();
        evict_max = matches!(
            config.policy,
            ExchangePolicy::MaxVruntime | ExchangePolicy::ServedMaxVruntime
        );
        let mut exchange = Box::new(exchange::Exchange::new(
            config.config,
            config.policy != ExchangePolicy::Depth,
            queue,
            worker.id,
            meter.settings.request,
        ));
        adaptive = config.policy == ExchangePolicy::Adaptive;
        if adaptive {
            exchange.tune_short(10_000_000);
        } else if let ExchangePolicy::ShortWait(target) = config.policy {
            exchange.tune_short(target);
        }
        if let Some(limit) = config.lag_limit {
            for rank in [worker.private.as_mut().unwrap(), &mut exchange.long] {
                rank.enable_clock(limit)
                    .expect("lag bounds validated before spawning workers");
                if config.policy == ExchangePolicy::ServedMaxVruntime {
                    rank.protect_imports();
                }
            }
        }
        exchange.tune_round();
        fair.exchange = Some(exchange);
    }
    worker
        .private
        .as_mut()
        .unwrap()
        .scale(meter.settings.request);
    let observe = shared
        .three
        .as_ref()
        .is_some_and(|t| t.tuning.adaptive_shares || t.exchange.is_some());
    while !pool.stopped() {
        let old_request = meter.settings.request;
        meter.tick(pool, false);
        if old_request != meter.settings.request {
            worker
                .private
                .as_mut()
                .unwrap()
                .scale(meter.settings.request);
        }
        let mut result = balance.pick::<FAIR>(&mut fifo, &mut worker, &mut fair, false);
        if matches!(result, Steal::Empty) {
            retired.flush(pool);
            // A shared check cannot see another worker's private rank.
            let group = (adaptive
                && search::Group::supported(shared.peers.len())
                && fair.waiting(worker.private.as_ref().unwrap().len()) == 0
                && fair
                    .exchange
                    .as_ref()
                    .is_some_and(|x| x.long.len() == 0 && x.offers() == 0))
            .then_some(&shared.search);
            if let Some(group) = group {
                group.enter();
            }
            let id = worker.id;
            pool.parking.register(id);
            if pool.stopped() {
                pool.parking.withdraw(id);
                if let Some(group) = group {
                    group.leave(0);
                }
                break;
            }
            if let Some(group) = group {
                let (found, wake) = group.check(
                    || balance.pick::<FAIR>(&mut fifo, &mut worker, &mut fair, true),
                    || pool.parking.withdraw(id),
                );
                if wake != 0 {
                    pool.parking.signal_many(wake);
                }
                result = found;
            } else {
                result = balance.pick::<FAIR>(&mut fifo, &mut worker, &mut fair, true);
            }
            if matches!(result, Steal::Empty) {
                meter.tick(pool, true);
                feedback = Feedback::default();
                long_cost = exchange::LongCost::default();
                if let Some(exchange) = &mut fair.exchange {
                    exchange.reset();
                    let idle = feedback.snapshot(
                        Demand::default(),
                        shared.turn,
                        shared.three.as_ref().unwrap(),
                        Some(exchange),
                    );
                    *shared.tuner.workers[worker.id].lock().unwrap() = idle;
                }
                pool.parking.sleep(worker.id);
                worker
                    .private
                    .as_mut()
                    .unwrap()
                    .scale(meter.settings.request);
            }
            // A successful or contested group search already withdrew
            // before passing its remaining checks to other workers.
            if group.is_none() || matches!(result, Steal::Empty) {
                pool.parking.withdraw(id);
            }
        }
        let (mut item, short) = match result {
            Steal::Success(pair) => pair,
            Steal::Empty => continue,
            Steal::Retry => {
                thread::yield_now();
                continue;
            }
        };
        if !short {
            worker.step = worker.step.wrapping_add(1);
        }
        if FAIR {
            if worker.private.as_ref().unwrap().len() != 0 {
                fair.offer(&mut worker);
            }
            if pool.peers.len() > 1
                && let Some(exchange) = &mut fair.exchange
                && exchange.long.len() != 0
            {
                worker.revealed |= exchange.offer();
            }
        }
        // Refill and steal can expose a new suffix. Requeues retain
        // their own unconditional release signal after publication.
        let revealed = std::mem::take(&mut fifo.revealed) | std::mem::take(&mut worker.revealed);
        if pool.peers.len() > 1 && (revealed || pool.parking.has_idle()) {
            let short_slots = {
                let slot = owner.borrow();
                let queue = &slot.as_ref().unwrap().queue;
                queue.capacity() - queue.spare_capacity()
            };
            pool.parking.signal_many(
                short_slots
                    + worker.public.public_slots()
                    + fair.exchange.as_ref().map_or(0, |x| x.offers()),
            );
        }
        // Self-wakes share the initial turn. Charge all its polls to
        // Fresh, then route any continuation to Short or Long.
        let fresh = FAIR && short && shared.three.is_some() && fair.intake();
        let mut stay_short = false;
        let rank = worker.private.as_mut().unwrap();
        let settings = meter.settings;
        let mut turn = shared.turn;
        let batch_long = adaptive && !short;
        let mut polls = 0;
        let mut service = 0;
        let outcome = loop {
            // Apply the sampled cap only to time-based Short turns.
            if polls == 0
                && short
                && !fresh
                && turn.ns != i128::MAX
                && let Some(limit) = feedback.short_limit
                && shared
                    .three
                    .as_ref()
                    .is_some_and(|t| t.tuning.adaptive_turn)
            {
                turn.ns = turn.ns.min(limit);
            }
            let before = item.time.v;
            #[cfg(feature = "trace")]
            let prior_service = service;
            let outcome = Task::run(&mut item, pool, &mut clock, |time, account, result| {
                let delta = time.v - before;
                service += delta;
                let elapsed = delta.min(i128::from(u64::MAX)) as u64;
                if FAIR
                    && !fresh
                    && let Some(exchange) = &mut fair.exchange
                {
                    exchange.observe(short, elapsed);
                }
                let previous = account.lifetime;
                account.lifetime = previous.saturating_add(elapsed);
                // A terminal Fresh poll has no rank or future placement.
                let reference = if fresh && result != Some(Poll::Pending) {
                    0
                } else if short {
                    let allowance = shared.allowance(account.lifetime, elapsed);
                    if FAIR {
                        // Service keys are relative to a worker. Lifetime
                        // stays absolute through steals and real sleeps.
                        if time.slice == 0 && time.d == time.v {
                            time.d += i128::from(settings.request);
                        }
                        let reference = if fair.ranked() {
                            rank.finish_poll(*time, delta, fair.waiting(0))
                        } else {
                            // Outside the rank service is relative to the
                            // task itself. Preserve its outstanding request.
                            time.v
                        };
                        stay_short = account.lifetime < allowance;
                        if stay_short {
                            reference
                        } else {
                            time.v = 0;
                            time.d = 0;
                            0
                        }
                    } else {
                        stay_short = classify(time, i128::from(allowance), settings.request);
                        0
                    }
                } else if FAIR {
                    if let Some(exchange) = &mut fair.exchange {
                        if time.slice == 0 && time.d == time.v {
                            time.d += i128::from(settings.request);
                        }
                        exchange.long.finish_poll(*time, delta, exchange.offers())
                    } else {
                        account.long_service = account.long_service.saturating_add(elapsed);
                        0
                    }
                } else {
                    // A zero default renews at v in Service::charge. Explicit
                    // requests always renew at their original distance.
                    if time.slice == 0 && time.d == time.v {
                        time.d += i128::from(settings.request);
                    }
                    account.long_service = account.long_service.saturating_add(elapsed);
                    rank.finish(*time)
                };
                meter.record(
                    previous,
                    account.lifetime,
                    elapsed,
                    short,
                    result == Some(Poll::Ready(())),
                    short && !stay_short && result == Some(Poll::Pending),
                );
                (stay_short, reference)
            });
            #[cfg(feature = "trace")]
            trace::finish(fresh, short, service - prior_service);
            polls += 1;
            // Only the first adaptive Fresh yield can extend the initial
            // service limit. Check it against the sampled budget below.
            let sample_fresh = fresh && adaptive && polls == 1 && turn.ns != i128::MAX;
            if (!stay_short && !batch_long)
                || (turn.exhausted(polls, service) && !sample_fresh)
                || !matches!(outcome, Outcome::Requeue)
                || (!FAIR && polls == 1 && shared.backlogged(before))
                || pool.stopped()
            {
                break outcome;
            }
            if FAIR && polls == 1 && turn.ns != i128::MAX {
                if batch_long {
                    turn.ns = fair.exchange.as_ref().unwrap().long_budget();
                    turn.polls = long_cost.limit(turn.ns, service);
                } else if let Some(three) = &shared.three {
                    if three.tuning.adaptive_turn {
                        turn.ns = Feedback::limit(
                            &fifo,
                            three,
                            fair.short_waiting(pool, fifo.id, rank.len()),
                            fresh,
                            turn.ns,
                            adaptive,
                        );
                    }
                } else if admission.adaptive_turn {
                    turn.ns = fair.limit(&fifo, rank.len(), turn.ns);
                }
                if turn.exhausted(polls, service) {
                    break outcome;
                }
            }
        };
        if batch_long && service > 0 {
            long_cost.record(service, polls);
        }
        let mut sample_long = false;
        let due = FAIR
            && fair.exchange.as_mut().is_some_and(|x| {
                sample_long = !short && x.sampling_long();
                x.finish_turn(pool, fresh, short, service)
            });
        if FAIR && let Some(three) = &shared.three {
            let shares = feedback.shares;
            balance.charge_weighted(short, service, shares.long_cost);
            if short {
                let cost = if fresh {
                    shares.fresh_cost
                } else {
                    shares.short_cost
                };
                fair.charge_intake(fresh, cost * service);
            }
            let sample = observe && feedback.record(fresh, service);
            if sample || sample_long {
                feedback.sample(&fifo, three, &fair, rank.len(), pool, sample);
            }
        } else {
            balance.charge(short, service);
            if FAIR && short && admission.reserve {
                fair.charge(service);
            }
        }
        if matches!(outcome, Outcome::Retire) {
            let Runnable::Resume(task, _) = item.value else {
                unreachable!()
            };
            retired.push(pool, task);
            continue;
        }
        if !matches!(outcome, Outcome::Requeue) || pool.stopped() {
            continue;
        }
        if stay_short && FAIR && fair.ranked() {
            if due && let Some(next) = fair.replacement(pool, fifo.id, rank, &mut worker.public) {
                if evict_max {
                    if let Some(outgoing) = rank.replace_max(item, next, capacity) {
                        shared.rotate(pool, outgoing.into());
                    }
                } else {
                    item.time.shift(-rank.reference());
                    rank.admit(next);
                    shared.rotate(pool, item.into());
                }
            } else {
                rank.insert(item);
            }
        } else if stay_short && FAIR {
            item.time.shift(-item.time.v);
            shared.rotate(pool, item.into());
        } else if stay_short {
            shared.rotate(pool, item.into());
        } else if short {
            pool.publish(item);
        } else if FAIR {
            if let Some(exchange) = &mut fair.exchange {
                exchange.retain(pool, item, due, evict_max);
            } else {
                fair.retain(pool, item, settings.residency);
            }
        } else {
            let Runnable::Resume(_, account) = &mut item.value else {
                unreachable!()
            };
            if account.long_service >= settings.residency {
                let replacement = worker
                    .staged
                    .as_mut()
                    .and_then(VecDeque::pop_front)
                    .or_else(|| pool.excess())
                    .or_else(|| pool.global[0].pop());
                if let Some(next) = replacement {
                    account.long_service -= settings.residency;
                    item.time.shift(-rank.reference());
                    pool.publish(item);
                    rank.admit(rank.unpack(next));
                    continue;
                }
                account.long_service = 0;
            }
            rank.insert(item);
        }
    }
    retired.flush(pool);
    meter.tick(pool, true);
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn fresh_overflow_keeps_fifo_order_and_counts_toward_pressure() {
        let (mut locals, shared) = lanes(Some(TwoClassConfig::default()), 1);
        let shared = shared.unwrap();
        let owner = RefCell::new(Some(Local {
            pool: 0,
            queue: locals.pop().unwrap().unwrap(),
            foreground: false,
        }));
        let mut fifo = Fifo {
            shared: &shared,
            owner: &owner,
            id: 0,
            seed: 13,
            turns: 0,
            revealed: false,
        };
        let packet = |ns| {
            Packet::Fresh(
                Runnable::new(Work::detached(async {})),
                Duration::from_nanos(ns),
            )
        };
        shared.queue.tickets.push(packet(1));
        for _ in 0..REFILL {
            shared.queue.push_overflow(packet(2));
        }
        let Steal::Success(first) = fifo.next(false) else {
            panic!()
        };
        assert_eq!(first.time.slice, 1);
        assert_eq!(fifo.turns, 1);
        assert!(shared.backlogged(0));
        assert!(!shared.backlogged(1));
        for _ in 0..REFILL {
            assert!(matches!(fifo.next(false), Steal::Success(_)));
        }
        assert_eq!(fifo.turns, REFILL + 1);
        assert!(!shared.backlogged(0));
        let returns = shared.returns.as_ref().unwrap();
        returns.push_overflow(packet(3));
        assert!(matches!(fifo.next_from(true, None), Steal::Empty));
        let Steal::Success(deferred) = fifo.next(true) else {
            panic!()
        };
        assert_eq!(deferred.time.slice, 3);
        assert_eq!(returns.backlog(), 0);
    }

    #[test]
    fn pressure_cap_tracks_the_shared_queue_and_respects_bounds() {
        let floor = 1_250_000;
        assert_eq!(pressure_cap(0, 4, floor), u64::MAX);
        assert_eq!(pressure_cap(32, 4, floor), 2_500_000);
        assert_eq!(pressure_cap(33, 4, floor), 20_000_000 / 9);
        assert_eq!(pressure_cap(usize::MAX, 4, floor), floor);
        assert_eq!(pressure_cap(128, 4, 3_000_000), 3_000_000);
    }

    #[test]
    fn short_pressure_relaxes_without_changing_the_learned_or_fixed_budget() {
        let initial = Duration::from_millis(5);
        for (budget, expected) in [
            (TwoClassConfig::default().short_allowance, 1_250_000),
            (
                Budget::Auto {
                    initial,
                    min: Duration::from_millis(2),
                    max: initial,
                },
                2_000_000,
            ),
            (Budget::Fixed(initial), 5_000_000),
        ] {
            let (_, shared) = lanes(
                Some(TwoClassConfig {
                    short_allowance: budget,
                    ..Default::default()
                }),
                2,
            );
            let mut shared = shared.unwrap();
            shared.three = Some(Continuations::new(
                ShortOrder::GlobalFifo,
                ThreeClassTuning::ALL,
            ));
            let three = shared.three.as_ref().unwrap();
            let lifetime = 2_000_000;
            assert_eq!(shared.allowance(lifetime, 0), 5_000_000);
            for _ in 0..64 {
                let task = Runnable::new(Work::detached(async {}));
                three.queue.tickets.push(Packet::Timed(task, 1, 1, 0));
            }
            assert_eq!(shared.allowance(lifetime, 0), expected);
            assert_eq!(shared.tuner.snapshot().short_allowance, initial);
            for _ in 0..64 {
                assert!(three.pop().is_some());
            }
            assert_eq!(shared.allowance(lifetime, 0), 5_000_000);
        }
    }

    #[test]
    fn fresh_pressure_accounts_for_coarse_polls_and_the_configured_minimum() {
        for (min, expected) in [(8, 1_000_000), (1_150, 1_150_000)] {
            let initial = Duration::from_millis(5);
            let (_, shared) = lanes(
                Some(TwoClassConfig {
                    short_allowance: Budget::Auto {
                        initial,
                        min: Duration::from_micros(min),
                        max: initial,
                    },
                    ..Default::default()
                }),
                2,
            );
            let mut shared = shared.unwrap();
            shared.three = Some(Continuations::new(
                ShortOrder::LocalEevdf,
                ThreeClassTuning::ALL,
            ));
            for _ in 0..64 {
                let task = Runnable::new(Work::detached(async {}));
                shared.queue.tickets.push(Packet::Timed(task, 1, 1, 0));
            }
            assert_eq!(shared.allowance(expected - 1, 500_000), 5_000_000);
            assert_eq!(shared.allowance(expected, 500_000), expected);
            assert_eq!(shared.allowance(1_250_000, 20_000), 1_230_000);
            assert_eq!(shared.tuner.pressure_floor(u64::MAX), expected);
            for _ in 0..64 {
                assert!(shared.queue.pop().is_some());
            }
            assert_eq!(shared.allowance(expected, 500_000), 5_000_000);
        }
    }

    #[test]
    fn speculative_search_preserves_full_rings_and_global_work() {
        for cap in [1, 3, CAP] {
            let global = GlobalQueue::new();
            let (mut source, peer) = LocalQueue::new(cap).unwrap();
            let (target, _) = LocalQueue::new(cap).unwrap();
            let peers = [peer];
            let mut queues = WorkerQueues::new(target, &global, &peers, 0);
            assert!(!peers[0].may_have_work());
            for id in 0..cap {
                source.try_push(id).unwrap();
            }
            // A full ring has equal indices but opposite laps.
            assert!(peers[0].may_have_work());
            global.push(cap);
            let mut pick = |check: fn(&Stealer<usize>) -> bool| {
                queues.refill_or_steal([&global].into_iter(), check)
            };
            assert_eq!(pick(|_| false), Steal::Success(cap));
            assert_eq!(pick(|_| false), Steal::Empty);
            assert_eq!(pick(Stealer::may_have_work), Steal::Success(0));
            while source.pop().is_some() {}
            assert!(!peers[0].may_have_work());
            source.try_push_front(cap + 1).unwrap();
            assert!(peers[0].may_have_work());
            assert_eq!(peers[0].steal(), Steal::Success(cap + 1));
            assert!(!peers[0].may_have_work());
        }
    }

    #[test]
    fn rotation_preserves_service_in_the_same_fifo_as_fresh_work() {
        let (mut locals, shared) = lanes(
            Some(TwoClassConfig {
                separate_returns: false,
                ..Default::default()
            }),
            1,
        );
        let shared = shared.unwrap();
        let owner = RefCell::new(Some(Local {
            pool: 0,
            queue: locals.pop().unwrap().unwrap(),
            foreground: false,
        }));
        let mut fifo = Fifo {
            shared: &shared,
            owner: &owner,
            id: 0,
            seed: 13,
            turns: 0,
            revealed: false,
        };
        let task = || Runnable::new(Work::detached(async {}));
        shared
            .queue
            .tickets
            .push(Packet::Fresh(task(), Duration::ZERO));
        shared
            .queue
            .tickets
            .push(Packet::Timed(task(), 1_000_000, 0, 0));
        for service in [0, 1_000_000] {
            let Steal::Success(entry) = fifo.next(false) else {
                panic!()
            };
            assert_eq!(entry.time.v, service);
        }
        assert!(matches!(fifo.next(true), Steal::Empty));
    }

    #[test]
    fn pressure_is_specific_to_fresh_or_resumed_work() {
        for separate_returns in [true, false] {
            let (_, shared) = lanes(
                Some(TwoClassConfig {
                    separate_returns,
                    ..Default::default()
                }),
                1,
            );
            let shared = shared.unwrap();
            let task = || Runnable::new(Work::detached(async {}));
            for _ in 0..REFILL {
                shared
                    .queue
                    .tickets
                    .push(Packet::Fresh(task(), Duration::ZERO));
            }
            assert_eq!(shared.backlogged(0), separate_returns);
            assert!(!shared.backlogged(1));
            if let Some(returns) = &shared.returns {
                drop(shared.queue.pop());
                for _ in 0..REFILL {
                    returns.tickets.push(Packet::Timed(task(), 1, 0, 0));
                }
                assert!(!shared.backlogged(0));
                assert!(shared.backlogged(1));
                drop(returns.pop());
                assert!(!shared.backlogged(1));
            }
        }
    }

    #[test]
    fn turn_uses_incremental_service_and_resets_independently() {
        for duration in [Duration::ZERO, Duration::MAX] {
            let config = TwoClassConfig {
                short_turn: ShortTurn::Service(duration),
                ..Default::default()
            };
            assert!(config.validate().is_err());
        }
        let turn = Turn::new(ShortTurn::Service(Duration::from_micros(250)));
        let mut lifetime = 0;
        for deltas in [[1, 179_999, 70_000], [50_000, 50_000, 900_000]] {
            let mut service = 0;
            for (poll, delta) in deltas.into_iter().enumerate() {
                lifetime += delta;
                service += delta;
                assert_eq!(turn.exhausted(poll as u64 + 1, service), poll == 2);
            }
        }
        assert_eq!(lifetime, 1_250_000);
    }

    #[test]
    fn default_short_boundary_is_cumulative() {
        let c = TwoClassConfig::default();
        let Budget::Auto { initial, .. } = c.short_allowance else {
            panic!("expected an adaptive allowance");
        };
        let mut t = rank::Service::new(SLICE);
        let allowance = initial.as_nanos() as i128;
        for _ in 0..19 {
            t.charge(250_000);
            assert!(classify(&mut t, allowance, 8_000));
        }
        t.charge(250_000);
        assert!(!classify(&mut t, allowance, 8_000));
        assert_eq!(t.v, 0);
    }

    #[test]
    fn cumulative_boundary_and_overrun() {
        let mut time = rank::Service::new(SLICE);
        time.charge(19);
        assert!(classify(&mut time, 20, 8000));
        time.charge(1);
        assert!(!classify(&mut time, 20, 8000));
        assert_eq!((time.v, time.d), (0, 8000));
        time.charge(9000);
        assert!(!classify(&mut time, 20, 8000));
        assert_eq!((time.v, time.d), (0, 8000));
    }
    #[test]
    fn service_error_and_borrowing() {
        let mut balance = Balance::default();
        let mut total = 0;
        let mut bulk = 0;
        for i in 0..2000 {
            let short = balance.debt <= 0;
            let t = 1 + i * 31 % 101;
            let old = balance.debt;
            balance.charge(!short, 100000);
            assert_eq!(balance.debt, old);
            balance.charge(short, t);
            total += t;
            if !short {
                bulk += t;
            }
            assert_eq!(total - 5 * bulk, balance.debt);
            assert!((-404..=101).contains(&balance.debt));
        }
    }
}
