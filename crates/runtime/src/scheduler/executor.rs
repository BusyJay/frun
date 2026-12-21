//! Work-stealing executor. See RFC 0006.
//!
//! ```
//! use frun_runtime::{Executor, yield_now};
//! let pool = Executor::adaptive(2).unwrap();
//! let (tx, rx) = std::sync::mpsc::channel();
//! let join = pool.spawner().spawn(async { yield_now().await; 42 }).unwrap();
//! pool.spawner().spawn_detached(async move {
//!     tx.send(join.await.unwrap()).unwrap();
//! }).unwrap();
//! assert_eq!(rx.recv().unwrap(), 42);
//! ```
mod clock;
mod controls;
mod join;
mod parking;
mod rank;
mod split;
mod task;
#[cfg(feature = "trace")]
#[doc(hidden)]
pub mod trace;
mod tuning;
pub use split::{ExchangeConfig, FairShortConfig, ShortAdmission, ShortOrder, ThreeClassTuning};
pub use tuning::{Budget, LongScheduling, ShortTurn, TuningSnapshot, TwoClassConfig, WorkerTuning};

use super::{
    queue::{Full, GlobalQueue, LocalQueue, Steal, Stealer},
    worker::{REFILL, WorkerQueues},
};
use crossbeam_utils::CachePadded;
pub use join::{Join, JoinError};
use parking::Parking;
use rank::{CAP, Rank};
use split::ExchangePolicy;
use std::{
    collections::{HashMap, VecDeque},
    future::{Future, poll_fn},
    io,
    sync::{
        Arc, Mutex, Weak,
        atomic::{
            AtomicBool, AtomicUsize,
            Ordering::{Acquire, Relaxed, Release},
        },
    },
    task::Poll,
    thread::{self, JoinHandle},
    time::Duration,
};
use task::{Outcome, Ready, Runnable, Task, Work};

type Packet = rank::Packet<Runnable>;

/// Scheduling policy for the executor.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Policy {
    /// RFC 0004 local-first selection, including its strict local preference.
    Local,
    /// FIFO control with the same admission and transfers as Eevdf.
    Fifo,
    /// Equal weights, adaptive scan and bitmap, with periodic injector checks.
    Eevdf,
}

const SLICE: Duration = Duration::from_micros(8);
const SHARDS: usize = 32;
const INJECTORS: usize = 4;
const SUBMITTERS: usize = 8;
const BATCH: usize = 8;
const BALANCE_INTERVAL: usize = 32;
// Keep this poll budget local to the platform measured in the wake tests.
const WAKE_PROBES: usize = 128;
const MAX_SKIP: u8 = 31;

/// Submission failed because the executor stopped.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Closed;

// Distinct producer threads need not write the same Arc header on
// every submission. Collisions and thread-local teardown are harmless.
struct Submitter {
    pool: Arc<Shared>,
    queue: usize,
}

type Submission = CachePadded<Submitter>;
thread_local! {
    // Dedicated threads stay workers through queue and TLS destruction.
    static WORKER: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
    static SUBMITTER: usize = {
        static NEXT: AtomicUsize = AtomicUsize::new(0);
        NEXT.fetch_add(1, Relaxed) % SUBMITTERS
    };
}

/// A non-owning submission handle. Clones do not prevent shutdown.
#[derive(Clone)]
pub struct Spawner(Arc<[Weak<Submission>; SUBMITTERS]>);

enum Admission {
    Default,
    Local(split::End),
    Long,
    Slice(Duration),
}

impl Spawner {
    /// Submit a future with the default service slice. In a two-class
    /// pool this enters the global Short FIFO. Three-class pools use Fresh.
    pub fn spawn<F>(&self, future: F) -> Result<Join<F::Output>, Closed>
    where
        F: Future + Send + 'static,
        F::Output: Send + 'static,
    {
        self.spawn_at(future, Admission::Default)
    }

    /// Submit known long-running work directly to Long in a two-class
    /// or three-class pool. The task remains Long across wakes and still needs to yield.
    /// Other policies use ordinary submission.
    pub fn spawn_long<F>(&self, future: F) -> Result<Join<F::Output>, Closed>
    where
        F: Future + Send + 'static,
        F::Output: Send + 'static,
    {
        self.spawn_at(future, Admission::Long)
    }

    /// Prefer the next local Short (two-class) or Fresh (three-class)
    /// slot. Consecutive foreground submissions run newest first locally.
    /// Falls back to ordinary spawn when local placement is unavailable.
    /// The hint only affects initial placement and cannot preempt a poll.
    pub fn spawn_foreground<F>(&self, future: F) -> Result<Join<F::Output>, Closed>
    where
        F: Future + Send + 'static,
        F::Output: Send + 'static,
    {
        self.spawn_at(future, Admission::Local(split::End::Foreground))
    }

    /// Place a child behind existing local Short (two-class) or Fresh
    /// (three-class) work. A peer may steal it immediately. Falls back to
    /// ordinary spawn when local placement is unavailable.
    pub fn spawn_background<F>(&self, future: F) -> Result<Join<F::Output>, Closed>
    where
        F: Future + Send + 'static,
        F::Output: Send + 'static,
    {
        self.spawn_at(future, Admission::Local(split::End::Background))
    }

    fn spawn_at<F>(&self, future: F, admission: Admission) -> Result<Join<F::Output>, Closed>
    where
        F: Future + Send + 'static,
        F::Output: Send + 'static,
    {
        let (join, work) = join::wrap(future);
        self.submit(work, admission)?;
        Ok(join)
    }

    /// A shorter service request favors earlier virtual deadlines. It
    /// cannot preempt a poll. A zero slice is treated as one nanosecond.
    pub fn spawn_with_slice<F>(&self, slice: Duration, future: F) -> Result<Join<F::Output>, Closed>
    where
        F: Future + Send + 'static,
        F::Output: Send + 'static,
    {
        self.spawn_at(future, Admission::Slice(slice))
    }

    /// Submit work without allocating a result slot.
    pub fn spawn_detached(
        &self,
        future: impl Future<Output = ()> + Send + 'static,
    ) -> Result<(), Closed> {
        self.submit(Work::detached(future), Admission::Default)
    }

    fn submit(&self, work: Work, admission: Admission) -> Result<(), Closed> {
        let index = SUBMITTER.try_with(|&i| i).unwrap_or(0);
        let submitter = self.0[index].upgrade().ok_or(Closed)?;
        let pool = &submitter.pool;
        if pool.stopped() {
            return Err(Closed);
        }
        // Zero is the internal marker for a tunable default request.
        let slice = match admission {
            Admission::Slice(s) => s.max(Duration::from_nanos(1)),
            _ if pool.short.is_some() => Duration::ZERO,
            _ => SLICE,
        };
        let item = Packet::Fresh(Runnable::new(work), slice);
        if let Some(short) = &pool.short {
            match admission {
                // Residency rotation and tuning both use injector zero.
                Admission::Long => pool.publish_on(0, item),
                Admission::Local(end) => short.place(pool, item, end),
                _ => short.put(pool, item),
            }
        } else {
            pool.publish_on(submitter.queue, item);
        }
        Ok(())
    }
}

/// Offer another selection opportunity. The caller must propagate
/// Pending to the outer poll. Another task need not run first.
pub async fn yield_now() {
    let mut yielded = false;
    poll_fn(|cx| {
        if yielded {
            Poll::Ready(())
        } else {
            yielded = true;
            cx.waker().wake_by_ref();
            Poll::Pending
        }
    })
    .await
}

/// Owns a fixed-size worker pool. Drop closes admission and cancels
/// unfinished tasks. A non-worker drop waits for running polls to return.
/// Drops on any frun worker skip joining, even across different pools.
pub struct Executor {
    shared: Arc<Shared>,
    threads: Vec<JoinHandle<()>>,
    // Keep the strong ends outside Shared. Otherwise this would make
    // a cycle and retain unpolled futures after shutdown.
    _submitters: [Arc<Submission>; SUBMITTERS],
    spawner: Spawner,
}

impl Executor {
    /// Start the adaptive Fresh, Short and Long scheduler.
    ///
    /// New tasks get a first turn before competing with continuations.
    /// The pool adjusts turn lengths, Short eligibility and Long
    /// rotation from the service observed on its own workers.
    /// A zero worker count is invalid.
    pub fn adaptive(workers: usize) -> io::Result<Self> {
        Self::exchanging(
            workers,
            FairShortConfig::default(),
            ThreeClassTuning::ALL,
            ExchangeConfig {
                // Short can exchange the current task after every turn.
                short_interval: Duration::from_nanos(1),
                ..ExchangeConfig::default()
            },
            Some(Budget::Fixed(Duration::from_micros(250))),
            ExchangePolicy::Adaptive,
        )
    }

    fn exchanging(
        workers: usize,
        config: FairShortConfig,
        tuning: ThreeClassTuning,
        exchange: ExchangeConfig,
        lag_limit: Option<Budget>,
        policy: ExchangePolicy,
    ) -> io::Result<Self> {
        if let Some(limit) = lag_limit {
            limit.lag_bounds()?;
        }
        exchange.validate()?;
        Self::build(
            workers,
            Policy::Eevdf,
            Some(config.settings()?),
            Some((config.short_capacity, ShortAdmission::default())),
            Some((
                ShortOrder::LocalEevdf,
                tuning,
                Some(split::ExchangeSettings {
                    config: exchange,
                    lag_limit,
                    policy,
                }),
            )),
        )
    }

    /// Latest aggregated estimates. Ordinary policies return None.
    /// Exchange pools report independent worker samples in index order.
    ///
    /// ```
    /// use frun_runtime::{Executor, LongScheduling};
    /// let pool = Executor::adaptive(2).unwrap();
    /// let LongScheduling::Rotation(workers) = pool.tuning().unwrap().long else {
    ///     unreachable!()
    /// };
    /// assert_eq!(workers.len(), 2);
    /// assert_eq!(workers[0].long_period, std::time::Duration::from_millis(8));
    /// ```
    pub fn tuning(&self) -> Option<TuningSnapshot> {
        self.shared.short.as_ref().map(|s| s.tuner.snapshot())
    }

    fn build(
        workers: usize,
        policy: Policy,
        config: Option<TwoClassConfig>,
        fair: Option<(usize, ShortAdmission)>,
        three: Option<(
            ShortOrder,
            ThreeClassTuning,
            Option<split::ExchangeSettings>,
        )>,
    ) -> io::Result<Self> {
        if workers == 0 {
            return Err(io::Error::new(io::ErrorKind::InvalidInput, "zero workers"));
        }
        let (locals, peers): (Vec<_>, Vec<_>) = (0..workers)
            .map(|_| LocalQueue::new(CAP).expect("valid local capacity"))
            .unzip();
        let (shorts, mut short) = split::lanes(config, workers);
        let mut longs = Vec::new();
        if let Some((order, tuning, exchange)) = three {
            let short = short.as_mut().unwrap();
            if tuning.guard_allowance {
                short.tuner.guard_allowance();
            }
            let mut queues = split::Continuations::new(order, tuning);
            if let Some(config) = exchange {
                queues.enable_exchange(short, config, workers);
                for _ in 0..workers {
                    let (owner, peer) = LocalQueue::new(2).unwrap();
                    longs.push(owner);
                    queues.long_peers.push(peer);
                }
            }
            short.three = Some(queues);
        }
        let shared = Arc::new(Shared {
            short,
            // Limit the cost of initializing a block on a live submission.
            global: (0..workers.min(INJECTORS))
                .map(|_| GlobalQueue::with_block_size(256).expect("valid injector block size"))
                .collect(),
            used: AtomicUsize::new(0),
            peers,
            loads: (0..workers)
                .map(|_| CachePadded::new(AtomicUsize::new(0)))
                .collect(),
            closed: AtomicBool::new(false),
            parking: Parking::new(workers),
            live: std::array::from_fn(|_| Mutex::new(HashMap::new())),
            exhausted: AtomicBool::new(false),
            excess: Mutex::new(VecDeque::new()),
        });
        let submitters = std::array::from_fn(|i| {
            Arc::new(CachePadded::new(Submitter {
                pool: shared.clone(),
                queue: i % shared.global.len(),
            }))
        });
        let spawner = Spawner(Arc::new(std::array::from_fn(|i| {
            Arc::downgrade(&submitters[i])
        })));
        let mut pool = Self {
            _submitters: submitters,
            spawner,
            shared,
            threads: Vec::new(),
        };
        let mut longs = longs.into_iter();
        for (i, (local, short)) in locals.into_iter().zip(shorts).enumerate() {
            let long = longs.next();
            let shared = pool.shared.clone();
            let worker = thread::Builder::new()
                .name(format!("frun-{i}"))
                .spawn(move || Worker::run(&shared, i, local, policy, short, long, fair))?;
            pool.threads.push(worker);
        }
        Ok(pool)
    }

    /// Obtain a clonable handle suitable for use from any thread.
    pub fn spawner(&self) -> Spawner {
        self.spawner.clone()
    }
}

impl Drop for Executor {
    fn drop(&mut self) {
        let pool = &self.shared;
        pool.closed.store(true, Release);
        pool.parking.wake_all();
        // Workers in different pools can drop each other's executors.
        // Joining any pool from a worker can close a wait cycle.
        if !WORKER.get() {
            for worker in self.threads.drain(..) {
                let _ = worker.join();
            }
        }
        for shard in &pool.live {
            let tasks = std::mem::take(&mut *shard.lock().unwrap());
            for task in tasks.into_values() {
                task.close()
            }
        }
    }
}

struct Shared {
    short: Option<Box<split::Short>>,
    global: Box<[GlobalQueue<Packet>]>,
    used: AtomicUsize,
    peers: Vec<Stealer<Packet>>,
    loads: Box<[CachePadded<AtomicUsize>]>,
    closed: AtomicBool,
    parking: Parking,
    live: [Mutex<HashMap<usize, Task>>; SHARDS],
    exhausted: AtomicBool,
    excess: Mutex<VecDeque<Packet>>,
}

impl Shared {
    fn stopped(&self) -> bool {
        self.closed.load(Acquire)
    }

    fn register(&self, task: &Task) -> bool {
        let key = task.key();
        let mut live = self.live[(key >> 6) % SHARDS].lock().unwrap();
        if self.stopped() {
            return false;
        }
        live.insert(key, task.clone());
        true
    }

    fn retire(&self, task: &Task) {
        let key = task.key();
        self.live[(key >> 6) % SHARDS].lock().unwrap().remove(&key);
    }

    fn publish(&self, item: impl Into<Packet>) {
        if !self.stopped() {
            self.publish_on(0, item.into());
        }
    }

    // The caller observed an open pool and holds a strong reference
    // throughout publication, including if shutdown races this push.
    fn publish_on(&self, index: usize, item: Packet) {
        // Set each hint once. A stale read can only defer a new source
        // until the next periodic search. No RMW in the steady state.
        let bit = 1 << index;
        if self.used.load(Relaxed) & bit == 0 {
            self.used.fetch_or(bit, Relaxed);
        }
        // The global queue already issues one ticket for every push.
        // Avoid a duplicate reservation on a second shared cache line.
        if self.exhausted.load(Relaxed) {
            self.excess.lock().unwrap().push_back(item);
        } else if let Err(item) = self.global[index].try_push(item) {
            self.exhausted.store(true, Relaxed);
            self.excess.lock().unwrap().push_back(item);
        } else {
            self.parking.signal_after_ticket();
            return;
        }
        // Overflow storage has no reservation to pair with registration.
        self.parking.signal();
    }

    // Split policies publish all Long work to injector zero.
    fn long_backlog(&self) -> usize {
        let queued = self.global[0].backlog();
        if self.exhausted.load(Relaxed) {
            queued.saturating_add(self.excess.lock().unwrap().len())
        } else {
            queued
        }
    }

    fn excess(&self) -> Option<Packet> {
        if self.exhausted.load(Relaxed) {
            // Exhaustion redirects new publications, including requeues,
            // to excess. Drain the finite injector backlog first so a
            // steady stream of self-wakes cannot strand older packets.
            self.global
                .iter()
                .find_map(GlobalQueue::pop)
                .or_else(|| self.excess.lock().unwrap().pop_front())
        } else {
            None
        }
    }
}

// Probe at most once after a resumed task went idle and the ordinary
// search missed. A sparse producer should not cost a full spin window
// on every wake. Double the interval on misses, reset it on a hit.
#[derive(Default)]
struct WakeProbe {
    skip: u8,
    remaining: u8,
}

impl WakeProbe {
    fn search<T>(&mut self, mut pop: impl FnMut() -> Option<T>) -> Option<T> {
        if self.remaining != 0 {
            self.remaining -= 1;
            return None;
        }
        for _ in 0..WAKE_PROBES {
            std::hint::spin_loop();
            if let Some(item) = pop() {
                self.skip = 0;
                return Some(item);
            }
        }
        self.remaining = self.skip;
        self.skip = (2 * self.skip + 1).min(MAX_SKIP);
        None
    }
}

// Keep most refills on one injector, but give every other injector
// first choice periodically even when the preferred one never empties.
struct Sources {
    home: usize,
    searches: usize,
}

impl Sources {
    fn order<'a, T>(&mut self, queues: &'a [T]) -> impl Iterator<Item = &'a T> + use<'a, T> {
        let turn = self.searches;
        self.searches = turn.wrapping_add(1);
        let start = if turn % BATCH == BATCH - 1 {
            (turn / BATCH) % queues.len()
        } else {
            self.home
        };
        let (before, after) = queues.split_at(start);
        after.iter().chain(before)
    }
}

struct Worker<'a> {
    sources: Sources,
    pool: &'a Arc<Shared>,
    public: WorkerQueues<'a, Packet>,
    private: Option<Rank<Runnable>>,
    staged: Option<VecDeque<Packet>>,
    id: usize,
    step: usize,
    peer: usize,
    revealed: bool,
    offered: bool,
}

impl<'a> Worker<'a> {
    fn run(
        pool: &'a Arc<Shared>,
        id: usize,
        local: LocalQueue<Packet>,
        policy: Policy,
        short: Option<LocalQueue<Packet>>,
        long: Option<LocalQueue<Packet>>,
        fair: Option<(usize, ShortAdmission)>,
    ) {
        WORKER.set(true);
        pool.parking.attach(id);
        let home = id % pool.global.len();
        let mut worker = Self {
            sources: Sources { home, searches: 0 },
            id,
            pool,
            public: WorkerQueues::new(local, &pool.global[home], &pool.peers, id),
            staged: (pool.peers.len() == 1 && policy != Policy::Local)
                .then(|| VecDeque::with_capacity(REFILL)),
            private: (policy != Policy::Local).then(|| Rank::new(policy == Policy::Fifo)),
            step: 0,
            peer: id,
            revealed: false,
            offered: false,
        };
        if let Some(local) = short {
            return split::run(worker, local, long, fair);
        }

        let mut clock = clock::Clock::new();
        let mut probe = WakeProbe::default();
        let mut probe_wake = false;
        while !pool.stopped() {
            let result = match worker.next() {
                Steal::Empty => {
                    // A single claim leaves a concurrent burst available to
                    // peers. On a miss, wait still registers and searches
                    // again before parking.
                    if std::mem::take(&mut probe_wake)
                        && let Some(item) = probe.search(|| pool.global[0].pop())
                    {
                        Steal::Success(worker.start_batch(item))
                    } else {
                        worker.wait()
                    }
                }
                found => found,
            };
            let mut entry = match result {
                Steal::Success(entry) => entry,
                Steal::Retry => {
                    thread::yield_now();
                    continue;
                }
                // After waking, search as an active worker before
                // offering another idle registration. Otherwise a burst
                // can assign multiple notifications to one worker.
                Steal::Empty => continue,
            };
            worker.step = worker.step.wrapping_add(1);
            // Announce new parallel work unconditionally. A local hit
            // with a previously announced backlog needs no notification
            // unless another worker has gone idle.
            let revealed = std::mem::take(&mut worker.revealed);
            if pool.peers.len() > 1 && (revealed || pool.parking.has_idle()) {
                // A single refill can absorb several submissions whose
                // original wakeups raced this worker's registration.
                // Hand one notification to each remaining public item.
                pool.parking.signal_many(worker.public.public_slots());
            }
            let outcome = Task::run(&mut entry, pool, &mut clock, |time, _, _| {
                (
                    false,
                    worker.private.as_mut().map_or(time.v, |q| q.finish(*time)),
                )
            });
            probe_wake = cfg!(all(target_os = "linux", target_arch = "x86_64"))
                && matches!(outcome, Outcome::ResumedIdle);
            if matches!(outcome, Outcome::Retire) {
                let Runnable::Resume(task, _) = &entry.value else {
                    unreachable!()
                };
                pool.retire(task);
            }
            if matches!(outcome, Outcome::Requeue) && !pool.stopped() {
                if let Some(rank) = &mut worker.private {
                    if rank.len() == CAP {
                        // A full-set probe admitted a replacement. Transfer
                        // the task that actually got service to the injector.
                        entry.time.shift(-rank.reference());
                        pool.publish(entry)
                    } else {
                        rank.insert(entry)
                    }
                } else if let Err(Full(item)) = worker.public.try_push(entry.into()) {
                    pool.publish(item)
                }
            }
        }
    }

    fn wait(&mut self) -> Steal<Ready> {
        let pool = self.pool;
        pool.parking.register(self.id);
        if pool.stopped() {
            pool.parking.withdraw(self.id);
            return Steal::Empty;
        }
        let result = self.search();
        if matches!(result, Steal::Empty) {
            pool.parking.sleep(self.id);
        }
        pool.parking.withdraw(self.id);
        match result {
            Steal::Success(entry) => Steal::Success(self.start_batch(entry)),
            Steal::Empty => Steal::Empty,
            Steal::Retry => Steal::Retry,
        }
    }

    fn refill(pool: &Shared, staged: &mut VecDeque<Packet>) -> Option<Packet> {
        if staged.is_empty() {
            pool.global[0].refill(staged, REFILL);
        }
        staged.pop_front()
    }

    fn search(&mut self) -> Steal<Packet> {
        // Finish an existing refill before accepting overflow work.
        // Overflow can stay nonempty even when every poll completes.
        if let Some(staged) = &mut self.staged {
            Self::refill(self.pool, staged)
                .or_else(|| self.pool.excess())
                .map_or(Steal::Empty, Steal::Success)
        } else if let Some(item) = self.public.pop_local() {
            Steal::Success(item)
        } else if let Some(item) = self.pool.excess() {
            Steal::Success(item)
        } else {
            // A refill or a steal starts a new public batch.
            self.offered = false;
            let found = self
                .public
                .refill_or_steal(self.sources.order(&self.pool.global), |_| true);
            self.revealed = matches!(found, Steal::Success(_));
            found
        }
    }

    fn start_batch(&mut self, packet: Packet) -> Ready {
        let Some(rank) = &mut self.private else {
            return packet.unpack();
        };
        let mut entry = rank.unpack(packet);
        // With peers, keep the entire refill suffix stealable across
        // the first poll. The only admitted task wins by construction.
        let Some(staged) = &mut self.staged else {
            entry.time.shift(rank.mean());
            return entry;
        };
        rank.admit(entry);
        for _ in 1..BATCH {
            let Some(item) = staged.pop_front() else {
                break;
            };
            rank.admit(rank.unpack(item));
        }
        self.pick()
    }

    // A single hot continuation can prevent the ordinary idle steal path
    // indefinitely. Sample one peer without skipping an injector probe.
    fn balance(&mut self, private: usize) -> Option<Packet> {
        let n = self.pool.peers.len();
        let load = private + self.public.public_slots();
        // Hints may lag, including after a peer drains its private set.
        // A pinned slot can also inflate the count. Only a successful
        // steal transfers an item. A difference of one needs no transfer.
        self.pool.loads[self.id].store(load, Relaxed);
        self.peer = (self.peer + 1) % n;
        if self.peer == self.id {
            self.peer = (self.peer + 1) % n;
        }
        if private < CAP
            && load + 1 < self.pool.loads[self.peer].load(Relaxed)
            && let Steal::Success(item) = self.pool.peers[self.peer].steal()
        {
            return Some(item);
        }
        None
    }

    // The flag identifies a public entry previously selected by this
    // worker for a peer. A reclaimed offer must run on this turn.
    fn incoming(&mut self, len: usize) -> Option<(Packet, bool)> {
        let probe = self.step.is_multiple_of(BATCH);
        let halfway = self.step % BATCH == BATCH / 2;
        // At capacity avoid evicting a task on every self-wake.
        if len == CAP && !probe && !halfway {
            return None;
        }
        if self.step % BALANCE_INTERVAL == 3
            && self.pool.peers.len() > 1
            && let Some(item) = self.balance(len)
        {
            return Some((item, false));
        }
        let mut inject = || {
            self.pool
                .excess()
                .or_else(|| {
                    // A busy worker should not inspect three unused
                    // injectors on every yield. Periodic probes, refills
                    // and the final search ignore this advisory hint.
                    if !probe {
                        let used = self.pool.used.load(Relaxed);
                        if used.is_power_of_two() {
                            return self.pool.global[used.trailing_zeros() as usize].pop();
                        }
                    }
                    self.sources
                        .order(&self.pool.global)
                        .find_map(GlobalQueue::pop)
                })
                .map(|t| (t, false))
        };
        if let Some(staged) = &mut self.staged {
            // A periodic probe still samples new arrivals ahead of the
            // staged suffix. At the halfway point only use staged work
            // if the private set is full.
            if staged.is_empty() && (len < CAP || probe) {
                return self
                    .pool
                    .excess()
                    .or_else(|| Self::refill(self.pool, staged))
                    .map(|t| (t, false));
            }
            if probe && let Some(item) = inject() {
                return Some(item);
            }
            return staged.pop_front().map(|t| (t, false));
        }
        let mut local = || self.public.pop_local().map(|t| (t, self.offered));
        if probe {
            inject().or_else(local)
        } else if halfway {
            local().or_else(|| (len < CAP).then(inject).flatten())
        } else if self.offered {
            // Leave a handle for a peer until the next rotation.
            inject()
        } else {
            local().or_else(inject)
        }
    }

    #[inline]
    fn next(&mut self) -> Steal<Ready> {
        // Only the sole ranked worker stages work. Between probes,
        // it can consume one packet directly while there is space.
        // A miss, a full set or a probe uses the usual admission rules.
        if let Some(staged) = &mut self.staged
            && !self.step.is_multiple_of(BATCH)
            && !staged.is_empty()
            && let Some(rank) = self.private.as_mut()
            && (1..CAP).contains(&rank.len())
        {
            return Steal::Success(rank.admit_and_take(rank.unpack(staged.pop_front().unwrap())));
        }
        self.select()
    }

    fn select(&mut self) -> Steal<Ready> {
        let len = self.private.as_ref().map_or(0, Rank::len);
        if len == 0 {
            return match self.search() {
                Steal::Success(entry) => Steal::Success(self.start_batch(entry)),
                Steal::Empty => Steal::Empty,
                Steal::Retry => Steal::Retry,
            };
        }
        // The two-class owner replaces a resident after paid service.
        // Leave room for an outstanding offer and reclaim it periodically.
        let incoming = if self.pool.short.is_some()
            && (len == CAP || (len == CAP - 1 && self.offered && self.public.public_slots() > 0))
        {
            if len < CAP && self.step % BATCH == BATCH / 2 {
                self.public.pop_local().map(|p| (p, true))
            } else {
                None
            }
        } else {
            self.incoming(len)
        };
        let rank = self.private.as_mut().unwrap();
        if let Some((packet, offered)) = incoming {
            let mut item = rank.unpack(packet);
            if offered {
                // This owner already selected the task for dispatch. If
                // nobody stole it, deferring it to the back of the queue
                // can make the same tasks miss every rotation.
                item.time.shift(rank.mean());
                self.expose();
                return Steal::Success(item);
            }
            if len == CAP {
                let next = self.pick();
                self.private.as_mut().unwrap().admit(item);
                return Steal::Success(next);
            }
            // With peers, pick must also expose work for stealing.
            if self.pool.peers.len() == 1 {
                return Steal::Success(rank.admit_and_take(item));
            }
            rank.admit(item);
        }
        Steal::Success(self.pick())
    }

    fn pick(&mut self) -> Ready {
        let next = self.private.as_mut().unwrap().take().unwrap();
        self.expose();
        next
    }

    fn expose(&mut self) {
        let rank = self.private.as_mut().unwrap();
        if rank.len() > 0 && self.pool.peers.len() > 1 && self.public.public_slots() == 0 {
            // A peer may be searching, or about to park. Waiting for
            // a sleeper count before sharing could strand the entire
            // batch behind a single blocking poll.
            self.revealed = true;
            self.offered = true;
            let count = if self.pool.parking.has_idle() {
                rank.len().div_ceil(2).min(BATCH)
            } else {
                1
            };
            for _ in 0..count {
                let item = rank.export().unwrap();
                if let Err(Full(item)) = self.public.try_push_front(item.into()) {
                    self.pool.publish(item);
                }
            }
        }
    }
}

#[cfg(test)]
mod tests;
