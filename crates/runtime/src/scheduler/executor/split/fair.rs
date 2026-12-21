//! Short admission and the single-resident Long control.
//! Dual exchange adds an independent Long rank and a second offer.
use super::*;

/// Independent queue-pressure controls. Both default to off.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct ShortAdmission {
    /// Shorten service turns at the first yield according to waiting work.
    /// Explicit poll counts are unaffected.
    pub adaptive_turn: bool,
    /// Allow intake outside a busy rank and share service with its returns.
    pub reserve: bool,
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum Source {
    Ranked,
    Intake,
    Deferred,
}

/// Short admission, turns and single-resident Long settings.
#[derive(Clone, Copy, Debug)]
pub struct FairShortConfig {
    /// Live cumulative service threshold. In three-class pools, shared
    /// Fresh and Short backlogs can temporarily lower an automatic threshold.
    pub short_allowance: Budget,
    /// Limit per Short dispatch, also used for the initial Fresh turn
    /// in a three-class pool. The first poll counts toward the limit.
    pub short_turn: ShortTurn,
    /// Default virtual deadline increment for admitted Short jobs.
    pub short_request: Duration,
    /// Admitted Short jobs per worker, including the running job (1..=128).
    pub short_capacity: usize,
    /// Long poll service between replacements in single-resident mode.
    pub long_residency: Duration,
}

impl Default for FairShortConfig {
    fn default() -> Self {
        let c = TwoClassConfig::default();
        Self {
            short_allowance: c.short_allowance,
            short_turn: c.short_turn,
            short_request: SLICE,
            short_capacity: BATCH,
            long_residency: Duration::from_millis(100),
        }
    }
}

impl FairShortConfig {
    pub(in super::super) fn settings(self) -> io::Result<TwoClassConfig> {
        if !(1..=CAP).contains(&self.short_capacity) {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "invalid Short capacity",
            ));
        }
        // Only the lifetime allowance learns. The controller's request
        // field tracks the ranked class, which here is Short.
        let config = TwoClassConfig {
            short_allowance: self.short_allowance,
            short_turn: self.short_turn,
            separate_returns: false,
            long_request: Budget::Fixed(self.short_request),
            long_residency: Budget::Fixed(self.long_residency),
            ..Default::default()
        };
        config.validate()?;
        Ok(config)
    }
}

pub(super) struct Fair {
    pub(super) exchange: Option<Box<exchange::Exchange>>,
    admission: ShortAdmission,
    source: Source,
    intake_debt: i128,
    deferred: Balance,
    capacity: usize,
    request: u64,
    admissions: usize,
    timer_turns: usize,
    resident: Option<Ready>,
    offered_at: Option<i128>,
}

fn waiting(pool: &Shared) -> Option<Ready> {
    let mut item = pool.global[0].pop().or_else(|| pool.excess())?.unpack();
    // A true sleep gave up the previous slot. A wake starts a new stay.
    if let Runnable::Resume(_, account) = &mut item.value {
        account.long_service = 0;
    }
    Some(item)
}

impl Fair {
    pub(super) fn new(capacity: usize, request: u64, admission: ShortAdmission) -> Self {
        Self {
            admission,
            exchange: None,
            source: Source::Ranked,
            intake_debt: 0,
            deferred: Balance::default(),
            capacity,
            request,
            admissions: 0,
            timer_turns: 0,
            resident: None,
            offered_at: None,
        }
    }

    pub(super) fn next_long(&mut self, pool: &Shared, full_search: bool) -> Steal<Ready> {
        if let Some(exchange) = &mut self.exchange {
            return exchange.next(pool, full_search);
        }
        self.resident
            .take()
            .or_else(|| waiting(pool))
            .map_or(Steal::Empty, Steal::Success)
    }

    pub(super) fn retain(&mut self, pool: &Shared, mut item: Ready, limit: u64) {
        let Runnable::Resume(_, account) = &mut item.value else {
            unreachable!()
        };
        debug_assert!(self.resident.is_none());
        if account.long_service >= limit {
            account.long_service = 0;
            // Claim before appending. A lone resident must never rotate
            // through the injector or accidentally reclaim its own ticket.
            if let Some(next) = waiting(pool) {
                self.resident = Some(next);
                pool.publish(item);
                return;
            }
        }
        self.resident = Some(item);
    }

    // In fair mode worker.public is reserved for Short offers. Fresh
    // refills and local spawns use Fifo::owner, and the ordinary worker
    // loop never runs on these workers. Expose at most one task. The
    // owner restores the exact old keys on a miss. A thief imports the
    // relative keys at its own mean. Only a successful pop owns the item.
    pub(super) fn offer(&mut self, worker: &mut Worker<'_>) {
        if worker.pool.peers.len() == 1 || self.offered_at.is_some() {
            return;
        }
        let rank = worker.private.as_mut().unwrap();
        if let Some(item) = rank.export() {
            let origin = rank.reference();
            match worker.public.try_push_front(item.into()) {
                Ok(()) => {
                    self.offered_at = Some(origin);
                    worker.revealed = true;
                }
                Err(Full(item)) => {
                    // A concurrent thief can still pin a deque slot.
                    let mut item = item.unpack();
                    item.time.shift(origin);
                    rank.restore_offer(item);
                }
            }
        }
    }

    pub(super) fn ranked(&self) -> bool {
        self.source == Source::Ranked
    }

    pub(super) fn waiting(&self, ranked: usize) -> usize {
        ranked + usize::from(self.offered_at.is_some())
    }

    pub(super) fn intake(&self) -> bool {
        self.source == Source::Intake
    }

    pub(super) fn prefers_intake(&self) -> bool {
        self.intake_debt <= 0
    }

    pub(super) fn charge_intake(&mut self, intake: bool, service: i128) {
        if intake == self.prefers_intake() {
            self.intake_debt += if intake { service } else { -service };
        }
    }

    pub(super) fn charge(&mut self, service: i128) {
        // Only account for a source when it was owed service. Using
        // otherwise idle time must not create debt against future work.
        self.deferred
            .charge(self.source != Source::Deferred, service);
        if self.source != Source::Deferred {
            self.charge_intake(self.intake(), service);
        }
    }

    pub(super) fn limit(&self, fifo: &Fifo<'_>, ranked: usize, ns: i128) -> i128 {
        let slot = fifo.owner.borrow();
        // The intake deque never holds the offer in worker.public.
        let intake = &slot.as_ref().unwrap().queue;
        let waiting = self.waiting(ranked) + (intake.capacity() - intake.spare_capacity());
        let mut global = fifo.shared.queue.backlog();
        if self.source == Source::Deferred {
            global = global.saturating_add(fifo.shared.returns.as_ref().unwrap().backlog());
        }
        scaled(ns, waiting, global, fifo.shared.peers.len())
    }

    fn take_deferred(&mut self, queue: &Lane) -> Option<Ready> {
        let item = queue.pop()?;
        self.source = Source::Deferred;
        Some(item.unpack())
    }

    fn reclaim(&mut self, rank: &mut Rank<Runnable>, public: &mut WorkerQueues<'_, Packet>) {
        if let Some(origin) = self.offered_at.take()
            && let Some(packet) = public.pop_local()
        {
            let mut item = packet.unpack();
            item.time.shift(origin);
            rank.restore_offer(item);
        }
    }

    // The lane contributes to Short demand, but occupies no rank slots.
    pub(super) fn short_waiting(&self, pool: &Shared, id: usize, ranked: usize) -> usize {
        let pending = pool
            .timers
            .get()
            .map_or(0, |t| t.lanes[id].len.load(Relaxed));
        self.waiting(ranked).saturating_add(pending)
    }

    pub(super) fn replacement(
        &mut self,
        pool: &Shared,
        id: usize,
        rank: &mut Rank<Runnable>,
        public: &mut WorkerQueues<'_, Packet>,
    ) -> Option<Ready> {
        if !self.full_for_exchange(rank, public) {
            return None;
        }
        let three = pool.short.as_ref().unwrap().three.as_ref().unwrap();
        three.next_ready(pool, id, false, &mut self.timer_turns)
    }

    fn full_for_exchange(
        &mut self,
        rank: &mut Rank<Runnable>,
        public: &mut WorkerQueues<'_, Packet>,
    ) -> bool {
        // A peer may have claimed the offer during the poll. Charge it
        // for that turn, but reconcile before removing a FIFO replacement.
        if self.waiting(rank.len()) + 1 < self.capacity {
            return false;
        }
        self.reclaim(rank, public);
        rank.len() + 1 >= self.capacity
    }

    pub(super) fn next_short(
        &mut self,
        worker: &mut Worker<'_>,
        fifo: &mut Fifo<'_>,
        full_search: bool,
    ) -> Steal<Ready> {
        let rank = worker.private.as_mut().unwrap();
        self.reclaim(rank, &mut worker.public);
        if let Some(three) = &fifo.shared.three {
            return self.next_three(worker, fifo, three, full_search);
        }
        self.source = Source::Ranked;
        if !self.admission.reserve {
            return self.select(worker, fifo, full_search);
        }
        let returns = fifo.shared.returns.as_ref().unwrap();
        let due = self.deferred.debt > 0;
        if due && let Some(item) = self.take_deferred(returns) {
            return Steal::Success(item);
        }

        // Use an extra running slot without evicting an admitted task.
        if (self.prefers_intake() || rank.len() == 0)
            && (rank.len() == self.capacity || fifo.shared.queue.backlog() >= REFILL)
            && let Steal::Success(mut item) = fifo.next_from(full_search, None)
        {
            self.source = Source::Intake;
            self.initialize(&mut item);
            return Steal::Success(item);
        }
        let result = self.select(worker, fifo, full_search);
        if !due
            && !matches!(result, Steal::Success(_))
            && let Some(item) = self.take_deferred(returns)
        {
            return Steal::Success(item);
        }
        result
    }

    fn next_three(
        &mut self,
        worker: &mut Worker<'_>,
        fifo: &mut Fifo<'_>,
        three: &Continuations,
        full_search: bool,
    ) -> Steal<Ready> {
        // An empty local rank and FIFO usually mean an expensive miss
        // on every peer. Try intake first for at most BATCH - 1 hits.
        // Always try both on a miss and ignore hints before parking.
        let fresh_first = self.prefers_intake()
            || (!full_search
                && !fifo.turns.is_multiple_of(BATCH)
                && worker.private.as_ref().unwrap().len() == 0
                && three.queue.backlog() == 0
                && worker
                    .pool
                    .timers
                    .get()
                    .is_none_or(|t| t.lanes[fifo.id].len.load(Relaxed) == 0));
        let mut miss = Steal::Empty;
        for fresh in [fresh_first, !fresh_first] {
            let result = if fresh {
                self.source = Source::Intake;
                fifo.next_from(full_search, None)
            } else if three.order == ShortOrder::GlobalFifo {
                self.source = Source::Deferred;
                three
                    .next_ready(worker.pool, fifo.id, full_search, &mut self.timer_turns)
                    .map_or(Steal::Empty, Steal::Success)
            } else {
                self.source = Source::Ranked;
                self.select(worker, fifo, full_search)
            };
            match result {
                Steal::Success(mut item) => {
                    debug_assert_eq!(matches!(item.value, Runnable::New(_)), fresh);
                    if fresh {
                        self.initialize(&mut item);
                    }
                    return Steal::Success(item);
                }
                Steal::Retry => miss = Steal::Retry,
                Steal::Empty => {}
            }
        }
        miss
    }

    fn initialize(&self, item: &mut Ready) {
        if item.time.slice == 0 && matches!(item.value, Runnable::New(_)) {
            item.time.d = i128::from(self.request);
        }
    }

    fn select(
        &mut self,
        worker: &mut Worker<'_>,
        fifo: &mut Fifo<'_>,
        full_search: bool,
    ) -> Steal<Ready> {
        let rank = worker.private.as_mut().unwrap();
        let mut miss = Steal::Empty;
        // Even a continuous stream of shorter explicit deadlines must
        // occasionally leave the admitted set alone for a selection.
        let drain = rank.len() != 0 && self.admissions >= BATCH;
        if drain {
            self.admissions = 0;
        } else if rank.len() < self.capacity {
            let incoming = match &fifo.shared.three {
                Some(three) => three
                    .next_ready(worker.pool, fifo.id, full_search, &mut self.timer_turns)
                    .map_or(Steal::Empty, Steal::Success),
                None => fifo.next_from(full_search, None),
            };
            match incoming {
                Steal::Success(mut item) => {
                    self.initialize(&mut item);
                    // With one candidate the choice is known. Avoid a
                    // round trip through the index for single-poll work.
                    if rank.len() == 0 {
                        self.admissions = 0;
                        rank.start_single(&mut item.time);
                        return Steal::Success(item);
                    }
                    self.admissions += 1;
                    rank.admit(item);
                }
                Steal::Retry => miss = Steal::Retry,
                Steal::Empty => {}
            }
        }
        if let Some(item) = rank.take() {
            return Steal::Success(item);
        }
        // With no local work, steal an exposed Short. Each public deque
        // holds at most one offer, so a claim never stages a suffix.
        if worker.pool.peers.len() > 1 {
            match worker.public.refill_or_steal(std::iter::empty(), |peer| {
                full_search || peer.may_have_work()
            }) {
                Steal::Success(packet) => {
                    let mut item = packet.unpack();
                    rank.start_single(&mut item.time);
                    return Steal::Success(item);
                }
                Steal::Retry => miss = Steal::Retry,
                Steal::Empty => {}
            }
        }
        miss
    }
}

// The service limit has already been validated to fit u64 nanoseconds.
// Hints are advisory. Even a saturated snapshot permits the first poll.
fn scaled(ns: i128, local: usize, global: usize, workers: usize) -> i128 {
    let contenders = (1 + local).saturating_add(global.div_ceil(workers));
    i128::from((ns as u64 / contenders as u64).max(1))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn short_offer_is_independent_of_the_intake_deque() {
        let pool = Executor::new(2, Policy::Local).unwrap();
        let (local, peer) = LocalQueue::new(CAP).unwrap();
        let mut worker = Worker {
            sources: Sources {
                home: 0,
                searches: 0,
            },
            pool: &pool.shared,
            public: WorkerQueues::new(local, &pool.shared.global[0], &[], 0),
            private: Some(Rank::new(false)),
            staged: None,
            id: 0,
            step: 0,
            peer: 0,
            revealed: false,
            offered: false,
        };
        let (mut locals, shared) = lanes(Some(TwoClassConfig::default()), 2);
        let owner = RefCell::new(Some(Local {
            pool: 0,
            queue: locals.pop().unwrap().unwrap(),
            foreground: false,
        }));
        let mut fifo = Fifo {
            shared: shared.as_ref().unwrap(),
            owner: &owner,
            id: 0,
            seed: 13,
            turns: 0,
            revealed: false,
        };
        let mut fair = Fair::new(2, 8000, ShortAdmission::default());
        let packet = |ns| {
            Packet::Fresh(
                Runnable::new(Work::detached(async {})),
                Duration::from_nanos(ns),
            )
        };
        for stolen in [false, true] {
            worker.private.as_mut().unwrap().admit(packet(1).unpack());
            fair.offer(&mut worker);
            fair.offer(&mut worker);
            assert_eq!(worker.public.public_slots(), 1);
            assert_eq!(fair.limit(&fifo, 0, 600), 300);
            assert!(
                owner
                    .borrow_mut()
                    .as_mut()
                    .unwrap()
                    .queue
                    .try_push(packet(2))
                    .is_ok()
            );
            assert_eq!(fair.limit(&fifo, 0, 600), 200);
            if stolen {
                assert!(matches!(peer.steal(), Steal::Success(_)));
            }
            assert_eq!(
                fair.full_for_exchange(worker.private.as_mut().unwrap(), &mut worker.public),
                !stolen
            );
            let restored = worker
                .private
                .as_mut()
                .unwrap()
                .take()
                .map(|e| e.time.slice);
            assert_eq!(restored, (!stolen).then_some(1));
            assert_eq!(worker.public.public_slots(), 0);
            let Steal::Success(intake) = fifo.next(false) else {
                panic!()
            };
            assert_eq!(intake.time.slice, 2);
        }
    }

    #[test]
    fn adaptive_limit_tracks_contenders_and_recovers() {
        let limit = 500_000;
        assert_eq!(scaled(limit, 0, 0, 4), limit);
        assert_eq!(scaled(limit, 1, 0, 4), 250_000);
        assert_eq!(scaled(limit, 0, 4, 4), 250_000);
        assert_eq!(scaled(limit, 1, 5, 4), 125_000);
        assert_eq!(scaled(limit, 0, 1024, 4), 1_945);
        assert_eq!(scaled(limit, CAP, usize::MAX, 1), 1);
        assert_eq!(scaled(limit, 0, 0, 4), limit);
    }

    #[test]
    fn shares_charge_service_and_do_not_bank_idle_time() {
        let mut fair = Fair::new(
            1,
            8000,
            ShortAdmission {
                reserve: true,
                adaptive_turn: true,
            },
        );
        let mut ns = [0; 3];
        for _ in 0..1000 {
            let (source, elapsed) = if fair.deferred.debt > 0 {
                (Source::Deferred, 20)
            } else if fair.intake_debt <= 0 {
                (Source::Intake, 100)
            } else {
                (Source::Ranked, 10)
            };
            ns[source as usize] += elapsed;
            fair.source = source;
            fair.charge(elapsed);
        }
        let [ranked, intake, deferred] = ns;
        assert!((0..=100).contains(&(intake - ranked)));
        assert!((-80..=100).contains(&(ranked + intake - 4 * deferred)));
        fair.source = Source::Intake;
        fair.charge(100);
        let debt = (fair.deferred.debt, fair.intake_debt);
        for _ in 0..100 {
            fair.charge(100);
        }
        assert_eq!(debt, (fair.deferred.debt, fair.intake_debt));
    }
}
