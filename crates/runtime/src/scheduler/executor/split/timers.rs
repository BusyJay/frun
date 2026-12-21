//! Short continuations from native timer batches. Local admission uses
//! the same rank as global Short work. No user code runs under a lane lock.
use super::*;

const CAPACITY: usize = 2048;
const PROBE: usize = 16;

#[derive(Default)]
pub(in super::super) struct TimerLane {
    queue: Mutex<VecDeque<Ready>>,
    pub(super) len: AtomicUsize,
}

impl TimerLane {
    // Ignore hints for the final scan after registering to park.
    fn take(&self, local: bool, full: bool) -> Option<Ready> {
        if !full && self.len.load(Acquire) == 0 {
            return None;
        }
        let mut queue = self.queue.lock().unwrap();
        let item = if local {
            queue.pop_front()
        } else {
            queue.pop_back()
        }?;
        self.len.store(queue.len(), Release);
        Some(item)
    }
}

impl Continuations {
    pub(super) fn next_ready(
        &self,
        pool: &Shared,
        id: usize,
        full: bool,
        turns: &mut usize,
    ) -> Option<Ready> {
        let Some(t) = pool.timers.get() else {
            return self.pop();
        };
        // Periodically check the shared queue during an uninterrupted burst.
        // Check one peer on a different turn, even under steady local load.
        let turn = *turns;
        *turns = turn.wrapping_add(1);
        let global = turn.is_multiple_of(PROBE);
        if global && let Some(item) = self.pop() {
            return Some(item);
        }
        if turn % PROBE == PROBE / 2 && t.lanes.len() > 1 {
            let other = (id + 1 + turn / PROBE % (t.lanes.len() - 1)) % t.lanes.len();
            if let Some(item) = t.lanes[other].take(false, false) {
                return Some(item);
            }
        }
        if let Some(item) = t.lanes[id].take(true, full) {
            return Some(item);
        }
        if !global && let Some(item) = self.pop() {
            return Some(item);
        }
        for offset in 1..t.lanes.len() {
            if let Some(item) = t.lanes[(id + offset) % t.lanes.len()].take(false, full) {
                return Some(item);
            }
        }
        None
    }
}

// Publish a leading Short run under one lock. Long work, excess Short
// packets and calls from another pool follow the original routing.
pub(in super::super) fn resume_timers(pool: &Shared, ready: impl Iterator<Item = (bool, Ready)>) {
    let mut ready = ready.peekable();
    let mut n = 0;
    if let Some(t) = pool.timers.get()
        && let Some(id) = time::worker_id(pool)
        && !pool.stopped()
    {
        let lane = &t.lanes[id];
        let mut q = lane.queue.lock().unwrap();
        while q.len() < CAPACITY
            && let Some((_, item)) = ready.next_if(|(short, _)| *short)
        {
            q.push_back(item);
            n += 1;
        }
        lane.len.store(q.len(), Release);
    }

    for (short, item) in ready {
        if pool.stopped() {
            break;
        }
        if short {
            let shared = pool.short.as_ref().unwrap();
            let lane = shared
                .three
                .as_ref()
                .map_or(&shared.queue, |three| &three.queue);
            if let Err(item) = lane.tickets.try_push(item.into()) {
                lane.push_overflow(item);
            }
        } else {
            pool.push_on(0, item.into());
        }
        n += 1;
    }
    if n > 0 {
        pool.parking.signal_many(n);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    // Block both workers so we can inspect the two admission paths
    // deterministically. Synthetic entries carry distinct scheduling keys.
    #[test]
    fn timer_admission_checks_peers_and_the_shared_queue_during_a_burst() {
        let pool = Executor::adaptive_with_timers(2).unwrap();
        let (tx, rx) = std::sync::mpsc::channel();
        let mut releases = Vec::new();
        for _ in 0..2 {
            let tx = tx.clone();
            let (release, gate) = std::sync::mpsc::channel::<()>();
            releases.push(release);
            pool.spawner()
                .spawn_detached(async move {
                    tx.send(()).unwrap();
                    let _ = gate.recv_timeout(Duration::from_secs(5));
                })
                .unwrap();
        }
        for _ in 0..2 {
            rx.recv_timeout(Duration::from_secs(5)).unwrap();
        }
        let t = pool.shared.timers.get().unwrap();
        let three = pool.shared.short.as_ref().unwrap().three.as_ref().unwrap();
        let make = |ns| {
            Packet::Fresh(
                Runnable::new(Work::detached(async {})),
                Duration::from_nanos(ns),
            )
        };
        let fill = |id: usize, n: usize, key| {
            let lane = &t.lanes[id];
            lane.queue
                .lock()
                .unwrap()
                .extend((0..n).map(|_| make(key).unpack()));
            lane.len.store(n, Release);
        };
        fill(0, 32, 1);
        fill(1, 1, 2);
        three.queue.tickets.push(make(3));
        let mut turns = 1;
        let mut keys = Vec::new();
        for _ in 0..PROBE {
            if let Some(item) = three.next_ready(&pool.shared, 0, false, &mut turns) {
                keys.push(item.time.slice);
            }
        }
        t.lanes[1].len.store(0, Release);
        let leftovers = std::mem::take(&mut *t.lanes[0].queue.lock().unwrap());
        drop(leftovers);
        t.lanes[0].len.store(0, Release);
        t.lanes[1].queue.lock().unwrap().push_back(make(4).unpack());
        let final_search = three.next_ready(&pool.shared, 0, true, &mut turns);
        drop(releases);
        assert_eq!(keys.len(), PROBE);
        assert!(keys.contains(&2) && keys.contains(&3));
        assert_eq!(final_search.unwrap().time.slice, 4);
    }

    #[test]
    fn timer_backlog_affects_first_yield_and_full_rank_exchange() {
        let pool = Executor::adaptive_with_timers(1).unwrap();
        let shared = pool.shared.clone();
        let (tx, rx) = std::sync::mpsc::channel();
        pool.spawner()
            .spawn_detached(async move {
                // Inspect both decisions before the sole worker can drain the lane.
                let make = |ns| {
                    Packet::Fresh(
                        Runnable::new(Work::detached(async {})),
                        Duration::from_nanos(ns),
                    )
                    .unpack()
                };
                resume_timers(&shared, (0..BATCH).map(|_| (true, make(2))));
                let mut fair = fair::Fair::new(BATCH, 8000, ShortAdmission::default());
                let short = shared.short.as_ref().unwrap();
                let budget = OWNER.with(|owner| {
                    let fifo = Fifo {
                        shared: short,
                        owner,
                        id: 0,
                        seed: 1,
                        turns: 0,
                        revealed: false,
                    };
                    Feedback::limit(
                        &fifo,
                        short.three.as_ref().unwrap(),
                        fair.short_waiting(&shared, 0, 0),
                        false,
                        500_000,
                        true,
                    )
                });
                let (local, _peer) = LocalQueue::new(CAP).unwrap();
                let mut public = WorkerQueues::new(local, &shared.global[0], &[], 0);
                let mut rank = Rank::new(false);
                // One item is running and the other slots are occupied.
                for _ in 1..BATCH {
                    rank.admit(make(1));
                }
                let next = fair.replacement(&shared, 0, &mut rank, &mut public);
                let lane = &shared.timers.get().unwrap().lanes[0];
                drop(std::mem::take(&mut *lane.queue.lock().unwrap()));
                lane.len.store(0, Release);
                tx.send((budget, next.map(|item| item.time.slice))).unwrap();
            })
            .unwrap();
        assert_eq!(
            rx.recv_timeout(Duration::from_secs(5)).unwrap(),
            (250_000, Some(2))
        );
    }

    // Keep the only consumer inside this poll while inspecting publication.
    #[test]
    fn full_timer_lane_preserves_short_overflow_and_long_routing() {
        let pool = Executor::adaptive_with_timers(1).unwrap();
        let shared = pool.shared.clone();
        let (tx, rx) = std::sync::mpsc::channel();
        pool.spawner()
            .spawn_detached(async move {
                let make = |ns| {
                    Packet::Fresh(
                        Runnable::new(Work::detached(async {})),
                        Duration::from_nanos(ns),
                    )
                    .unpack()
                };
                let burst = (0..CAPACITY).map(|_| (true, make(1)));
                resume_timers(&shared, burst.chain([(true, make(2)), (false, make(3))]));
                let lane = &shared.timers.get().unwrap().lanes[0];
                let len = lane.len.load(Acquire);
                let items = std::mem::take(&mut *lane.queue.lock().unwrap());
                lane.len.store(0, Release);
                let short = shared.short.as_ref().unwrap().three.as_ref().unwrap().pop();
                let long = shared.global[0].pop().map(Packet::unpack);
                tx.send((
                    len,
                    items.len(),
                    short.unwrap().time.slice,
                    long.unwrap().time.slice,
                ))
                .unwrap();
            })
            .unwrap();
        assert_eq!(
            rx.recv_timeout(Duration::from_secs(5)).unwrap(),
            (CAPACITY, CAPACITY, 2, 3)
        );
    }
}
