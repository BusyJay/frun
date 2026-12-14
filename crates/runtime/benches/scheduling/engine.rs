use super::{
    BULK, Config, Policy, Task, US,
    clock::Clock,
    scheduler::{Network, Worker},
    workload::{Arrival, Job, Step},
};
use std::{
    cmp::Reverse,
    collections::{BTreeSet, BinaryHeap, HashMap},
    hint::black_box,
    sync::{
        Mutex, OnceLock,
        atomic::{AtomicUsize, Ordering::Relaxed},
        mpsc,
    },
    thread::{self, Thread},
    time::{Duration, Instant},
};

#[derive(Clone, Copy, Debug)]
pub struct Sample {
    pub task: Task,
    pub start: u64,
    pub end: u64,
}

#[derive(Default)]
pub struct Data {
    pub samples: Vec<Sample>,
    pub rejected: Vec<usize>,
    pub parks: usize,
    pub cpu: Option<u64>,
    pub rounds: u64,
    pub last_submission: u64,
}

struct State<'a> {
    c: &'a Config,
    trace: &'a [Arrival],
    policy: Policy,
    net: Network,
    children: Vec<AtomicUsize>,
    live: [AtomicUsize; 2],
    outstanding: AtomicUsize,
    threads: OnceLock<Vec<Thread>>,
    idle: Mutex<Vec<usize>>,
    epoch: OnceLock<Clock>,
}

struct Runner<'a> {
    queues: Worker<'a>,
    balance: i128,
    samples: Vec<Sample>,
    parks: usize,
}

impl State<'_> {
    fn notify(&self, count: usize) {
        if let Some(threads) = self.threads.get() {
            let mut idle = self.idle.lock().unwrap();
            for _ in 0..count {
                let Some(i) = idle.pop() else { break };
                threads[i].unpark();
            }
        }
    }

    fn unregister(&self, i: usize) {
        let mut idle = self.idle.lock().unwrap();
        if let Some(pos) = idle.iter().position(|&id| id == i) {
            idle.swap_remove(pos);
        }
    }

    fn next_native(&self, i: usize, w: &mut Runner<'_>) -> Option<Task> {
        loop {
            if self.outstanding.load(Relaxed) == 0 {
                return None;
            }
            if let Some(task) = self.pick(w) {
                return Some(task);
            }

            // Register before the final search. Earlier publications are
            // visible after taking the lock. A later notifier can remove
            // this entry and leave a token even before the thread parks.
            self.idle.lock().unwrap().push(i);
            let task = self.pick(w);
            if task.is_none() && self.outstanding.load(Relaxed) != 0 {
                w.parks += 1;
                thread::park_timeout(Duration::from_millis(1));
            }
            self.unregister(i);
            if task.is_some() {
                return task;
            }
        }
    }

    fn resolve(&self) {
        // A zero horizon (including solo) must not broadcast to all
        // sleepers while the first request is still running.
        if self.outstanding.fetch_sub(1, Relaxed) == 1 {
            self.notify(self.c.workers);
        }
    }

    fn inject(&self, id: usize, rejected: &mut Vec<usize>) {
        let job = self.trace[id].job;
        let active = &self.live[job.class];
        if self.c.limit != 0 && active.load(Relaxed) >= self.c.limit {
            rejected.push(id);
            self.resolve();
            return;
        }
        // One producer increments. Workers only release admission slots.
        active.fetch_add(1, Relaxed);
        // Timestamp only after admission. A prior request may have released
        // the last slot while the producer was waiting to acquire it.
        let ready = self
            .epoch
            .get()
            .map_or(self.trace[id].at, |clock| clock.read());
        self.net.push(
            self.policy.lane(job.class),
            Task {
                id,
                ready,
                step: job.first(),
            },
        );
        self.notify(1);
    }

    fn pick(&self, w: &mut Runner<'_>) -> Option<Task> {
        let preferred = usize::from(w.balance > 0);
        let pop = |owner: &mut Worker<'_>, lane| self.net.pop(owner, lane, self.policy.local());
        pop(&mut w.queues, preferred).or_else(|| {
            if self.policy.lane(BULK) == 0 {
                None
            } else {
                pop(&mut w.queues, 1 - preferred)
            }
        })
    }

    fn finish(&self, w: &mut Runner<'_>, s: Sample) {
        let Task { id, step, .. } = s.task;
        let job = self.trace[id].job;
        let lane = self.policy.lane(job.class);
        if lane == usize::from(w.balance > 0) {
            // Validate raw handoffs after joining. A skewed counter must
            // not unwind one worker and leave the others waiting forever.
            let time = i128::from(s.end.saturating_sub(s.start));
            match self.policy {
                Policy::Weighted | Policy::LocalWeighted => {
                    w.balance += time * (i128::from(self.c.share) - 100 * lane as i128)
                }
                Policy::Turns => w.balance += 1 - 2 * lane as i128,
                _ => {}
            }
        }
        w.samples.push(s);
        let mut enqueue = |next| {
            let task = Task {
                id,
                step: next,
                ready: if matches!(next, Step::Join) {
                    // A sibling may have finished between the timestamp and
                    // the decrement that made us responsible for the join.
                    self.epoch.get().map_or(s.end, |clock| clock.read())
                } else {
                    s.end
                },
            };
            if self.policy.local() && !job.pingpong {
                self.net.enqueue(&mut w.queues, lane, task);
            } else {
                self.net.push(lane, task);
            }
        };
        match step {
            Step::Fork => {
                for _ in 0..job.parts {
                    enqueue(Step::Part(job.work));
                }
                self.notify(job.parts);
            }
            Step::Part(left) if left > job.slice => {
                enqueue(Step::Part(left - job.slice));
                if job.pingpong {
                    self.notify(1);
                }
            }
            Step::Part(_) if job.fork && self.children[id].fetch_sub(1, Relaxed) != 1 => {}
            Step::Part(_) if job.join => {
                enqueue(Step::Join);
            }
            _ => {
                self.live[job.class].fetch_sub(1, Relaxed);
                self.resolve();
            }
        }
    }

    fn simulate(&self, workers: &mut [Runner<'_>], rejected: &mut Vec<usize>) {
        let mut idle: BTreeSet<_> = (0..workers.len()).collect();
        let mut running = vec![None; workers.len()];
        let mut events: BinaryHeap<Reverse<(u64, usize)>> = BinaryHeap::new();
        let mut next = 0;
        while next < self.trace.len() || !events.is_empty() {
            let arrival = self.trace.get(next).map_or(u64::MAX, |a| a.at);
            let now = events
                .peek()
                .map_or(arrival, |&Reverse((end, _))| arrival.min(end));
            while let Some(&Reverse((end, i))) = events.peek() {
                if end != now {
                    break;
                }
                events.pop();
                let s = running[i].take().unwrap();
                self.finish(&mut workers[i], s);
                idle.insert(i);
            }
            while next < self.trace.len() && self.trace[next].at == now {
                self.inject(next, rejected);
                next += 1;
            }
            while let Some(&i) = idle.first() {
                // With no concurrent steals a complete search sees every queue.
                let Some(task) = self.pick(&mut workers[i]) else {
                    break;
                };
                idle.remove(&i);
                let end = now + self.trace[task.id].job.cost(task.step);
                running[i] = Some(Sample {
                    task,
                    start: now,
                    end,
                });
                events.push(Reverse((end, i)));
            }
        }
    }

    fn native(
        &self,
        workers: &mut [Runner<'_>],
        data: &mut Data,
        horizon: u64,
        rounds: u64,
    ) -> Result<(u64, u64), String> {
        thread::scope(|scope| {
            // If any spawn fails, dropping the private start senders cancels
            // the workers already waiting. No fixed-size barrier is needed.
            let mut starts = Vec::with_capacity(workers.len());
            let (ready, registrations) = mpsc::channel();
            let mut handles = Vec::with_capacity(workers.len());
            for (i, w) in workers.iter_mut().enumerate() {
                let ready = ready.clone();
                let (start, signal) = mpsc::channel();
                starts.push(start);
                let handle = thread::Builder::new()
                    .spawn_scoped(scope, move || {
                        if !register(i, signal, ready) {
                            return;
                        }
                        // The first publication uses the normal idle list.
                        // Ignore spurious wakes before the epoch exists.
                        let clock = loop {
                            thread::park_timeout(Duration::from_millis(1));
                            if let Some(clock) = self.epoch.get() {
                                break *clock;
                            }
                        };
                        self.unregister(i);
                        while let Some(task) = self.next_native(i, w) {
                            let job = self.trace[task.id].job;
                            let cost = job.cost(task.step);
                            let start = clock.read();
                            if job.sleep {
                                thread::sleep(Duration::from_nanos(cost));
                            } else {
                                compute((rounds * cost / US).max(1));
                            }
                            let end = clock.read();
                            self.finish(w, Sample { task, start, end });
                        }
                    })
                    .map_err(|e| format!("failed to spawn worker {i}: {e}"))?;
                handles.push(handle);
            }
            drop(ready);
            self.threads
                .set(handles.iter().map(|h| h.thread().clone()).collect())
                .unwrap();
            for start in starts {
                start.send(()).unwrap();
            }
            // Account for the complete pool before sampling either clock.
            let mut idle = self.idle.lock().unwrap();
            idle.extend(registrations);
            assert_eq!(idle.len(), handles.len());
            drop(idle);
            let cpu = cpu_ns();
            let before = Instant::now();
            let clock = *self.epoch.get_or_init(|| self.c.clock.start());
            let after = Instant::now();
            for (id, arrival) in self.trace.iter().enumerate() {
                wait_until(clock, arrival.at);
                self.inject(id, &mut data.rejected);
            }
            // Bracket this single read instead of tracking a running
            // maximum on the submission path. A transient jump can
            // disappear by the time the workers finish draining.
            let previous = clock.read();
            let last_submission = clock.read();
            let next = clock.read();
            wait_until(clock, horizon);
            for handle in handles {
                handle.join().unwrap();
            }
            data.cpu = cpu.zip(cpu_ns()).map(|(a, b)| b.saturating_sub(a));
            // Bracket both endpoints to exclude preemption between reads.
            let lower = after.elapsed().as_nanos();
            let limit = clock.read();
            let elapsed = u128::from(clock.ns(limit));
            let upper = before.elapsed().as_nanos();
            let tolerance = 5_000 + upper / 500;
            if elapsed + tolerance < lower || elapsed > upper + tolerance {
                return Err("clock drift during replay, rerun with --clock system".into());
            }
            validate_submission(previous, last_submission, next, limit)?;
            Ok((last_submission, limit))
        })
    }
}

fn register(i: usize, signal: mpsc::Receiver<()>, ready: mpsc::Sender<usize>) -> bool {
    signal.recv().is_ok() && ready.send(i).is_ok()
}

fn validate_submission(
    previous: u64,
    last_submission: u64,
    next: u64,
    limit: u64,
) -> Result<(), String> {
    if ![previous, last_submission, next, limit].is_sorted() {
        return Err("invalid submission clock order, rerun with --clock system".into());
    }
    Ok(())
}

fn wait_until(clock: Clock, target: u64) {
    loop {
        let left = target.saturating_sub(clock.ns(clock.read()));
        if left == 0 {
            return;
        }
        if left > 100 * US {
            thread::sleep(Duration::from_nanos(left - 50 * US));
        } else {
            std::hint::spin_loop();
        }
    }
}

// Fixed work, so descheduling a worker does not count as useful computation.
#[inline(never)]
fn compute(rounds: u64) {
    let mut x = black_box(7u64);
    for _ in 0..rounds {
        x = x.rotate_left(13).wrapping_mul(0x9e3779b97f4a7c15);
    }
    black_box(x);
}

#[cfg(any(target_os = "linux", target_os = "macos"))]
fn cpu_ns() -> Option<u64> {
    let mut ts = std::mem::MaybeUninit::uninit();
    // SAFETY: the output is a writable timespec, read only after success.
    if unsafe { libc::clock_gettime(libc::CLOCK_PROCESS_CPUTIME_ID, ts.as_mut_ptr()) } != 0 {
        return None;
    }
    // SAFETY: clock_gettime initialized both fields.
    let ts = unsafe { ts.assume_init() };
    Some(ts.tv_sec as u64 * 1_000_000_000 + ts.tv_nsec as u64)
}

#[cfg(not(any(target_os = "linux", target_os = "macos")))]
fn cpu_ns() -> Option<u64> {
    None
}

pub struct Replay<'a> {
    c: &'a Config,
    rounds: u64,
}

impl<'a> Replay<'a> {
    pub fn new(c: &'a Config, native: bool) -> Self {
        let rounds = if native && c.rounds != 0 {
            c.rounds
        } else if native {
            let mut timings = [0; 5];
            for t in &mut timings {
                let start = Instant::now();
                compute(1_000_000);
                *t = (start.elapsed().as_nanos() as u64).max(1);
            }
            timings.sort();
            (1_000_000 * US / timings[2]).max(1)
        } else {
            0
        };
        Self { c, rounds }
    }

    pub fn execute(&self, trace: &[Arrival], policy: Policy, horizon: u64) -> Result<Data, String> {
        let (net, owners) = Network::new(self.c.workers);
        let state = State {
            c: self.c,
            trace,
            policy,
            net,
            children: trace
                .iter()
                .map(|a| AtomicUsize::new(a.job.parts))
                .collect(),
            live: [AtomicUsize::new(0), AtomicUsize::new(0)],
            outstanding: AtomicUsize::new(trace.len()),
            threads: OnceLock::new(),
            idle: Mutex::new(Vec::with_capacity(self.c.workers)),
            epoch: OnceLock::new(),
        };
        let mut workers: Vec<_> = owners
            .into_iter()
            .enumerate()
            .map(|(i, owner)| Runner {
                queues: state.net.worker(owner, i),
                balance: 0,
                samples: vec![],
                parks: 0,
            })
            .collect();
        let mut data = Data {
            rounds: self.rounds,
            ..Data::default()
        };
        if self.rounds == 0 {
            state.simulate(&mut workers, &mut data.rejected);
        } else {
            let (last_submission, limit) =
                state.native(&mut workers, &mut data, horizon, self.rounds)?;
            validate_ticks(
                workers.iter().map(|w| w.samples.as_slice()),
                trace,
                last_submission,
                limit,
            )?;
            data.last_submission = state.epoch.get().unwrap().ns(last_submission);
            // The final arrival may have been rejected without a sample.
            if trace.last().is_some_and(|a| a.at > data.last_submission) {
                return Err(
                    "submission ended before final arrival, rerun with --clock system".into(),
                );
            }
        }
        assert_eq!(state.outstanding.load(Relaxed), 0);
        for mut worker in workers {
            if let Some(clock) = state.epoch.get() {
                for s in &mut worker.samples {
                    s.task.ready = clock.ns(s.task.ready);
                    s.start = clock.ns(s.start);
                    s.end = clock.ns(s.end);
                }
            }
            data.samples.extend(worker.samples);
            data.parks += worker.parks;
        }
        Ok(data)
    }

    pub fn solo(&self, trace: &[Arrival]) -> Result<HashMap<Job, u64>, String> {
        let mut result = HashMap::new();
        for a in trace {
            if let std::collections::hash_map::Entry::Vacant(entry) = result.entry(a.job) {
                let mut times = [0; 3];
                for t in &mut times {
                    let data = self.execute(&[Arrival { at: 0, job: a.job }], Policy::Fifo, 0)?;
                    *t = data.samples.iter().map(|s| s.end).max().unwrap();
                }
                times.sort();
                if times[1] == 0 {
                    return Err(
                        "solo replay below clock resolution, increase the work per job".into(),
                    );
                }
                entry.insert(times[1]);
            }
        }
        Ok(result)
    }
}

fn validate_ticks<'a>(
    workers: impl IntoIterator<Item = &'a [Sample]>,
    trace: &[Arrival],
    last_submission: u64,
    limit: u64,
) -> Result<(), String> {
    // Worker buffers can be visited in either order. Keep both endpoints
    // until all siblings have been seen, without touching the poll path.
    let mut joins = HashMap::new();
    for samples in workers {
        let mut previous_end = 0;
        for s in samples {
            if s.start < previous_end || s.task.ready > s.start || s.start > s.end || s.end > limit
            {
                return Err("clock went backwards, rerun with --clock system".into());
            }
            previous_end = s.end;
            let job = trace[s.task.id].job;
            // Only the first step is published by the submitter.
            if s.task.ready > last_submission && s.task.step == job.first() {
                return Err("submission ended before admission, rerun with --clock system".into());
            }
            if job.join {
                let (latest, ready) = joins.entry(s.task.id).or_insert((0, u64::MAX));
                match s.task.step {
                    Step::Fork => {}
                    Step::Part(_) => *latest = (*latest).max(s.end),
                    Step::Join => *ready = s.task.ready,
                }
            }
        }
    }
    if joins.values().any(|(latest, ready)| latest > ready) {
        return Err("join ready before child completion, rerun with --clock system".into());
    }
    Ok(())
}

fn check_ticks(job: Job) {
    // Ties are valid. A one-tick jump can reverse before the replay ends.
    validate_submission(5, 5, 5, 5).unwrap();
    assert!(validate_submission(5, 4, 6, 9).is_err());
    assert!(validate_submission(5, 7, 6, 9).is_err());
    assert!(validate_submission(5, 7, 8, 6).is_err());

    let trace = [Arrival {
        at: 0,
        job: Job {
            fork: true,
            join: true,
            parts: 2,
            ..job
        },
    }];
    let sample = |step, ready, start, end| Sample {
        task: Task { id: 0, step, ready },
        start,
        end,
    };
    let fork = &[sample(Step::Fork, 1, 1, 1)][..];
    assert!(validate_ticks([fork], &trace, 0, 5).is_err());
    validate_ticks([fork], &trace, 1, 5).unwrap();
    let child = sample(Step::Part(US), 1, 2, 5);
    let sibling = sample(Step::Part(US), 1, 2, 3);
    let join = sample(Step::Join, 5, 5, 5);
    let left = &[child][..];
    let right = &[sibling, join][..];
    validate_ticks([left, right], &trace, 1, 5).unwrap();
    // One tick of skew can disappear in the conversion to nanoseconds.
    let early = &[sibling, sample(Step::Join, 4, 5, 5)][..];
    for workers in [[left, early], [early, left]] {
        assert!(validate_ticks(workers, &trace, 1, 5).is_err());
    }
    let overlapping = &[child, sibling, join][..];
    assert!(validate_ticks([overlapping], &trace, 1, 5).is_err());
}

fn check_native(job: Job) {
    // Force one continuation per admitted request. Do not assume how
    // many requests the workers finish while the submitter is active.
    let config = Config {
        workers: 2,
        limit: 1,
        rounds: 1,
        ..Config::default()
    };
    let job = Job {
        work: 2 * US,
        slice: US,
        ..job
    };
    let arrivals = [Arrival { at: 0, job }; 8];
    let mut data = Replay::new(&config, true)
        .execute(&arrivals, Policy::Local, 0)
        .unwrap();
    // Samples are collected in worker order, including equal timestamps.
    data.samples
        .sort_by_key(|s| (s.task.id, s.task.step != job.first()));
    let mut polls = data.samples.iter();
    let mut previous_end = 0;
    for id in (0..arrivals.len()).filter(|id| !data.rejected.contains(id)) {
        let first = polls.next().unwrap();
        let second = polls.next().unwrap();
        assert_eq!((first.task.id, first.task.step), (id, job.first()));
        assert_eq!((second.task.id, second.task.step), (id, Step::Part(US)));
        assert!(previous_end <= first.task.ready);
        assert_eq!(first.end, second.task.ready);
        previous_end = second.end;
    }
    assert!(!data.samples.is_empty() && polls.next().is_none());
}

pub fn check() {
    // A partially started pool must join even if no start signal is sent.
    thread::scope(|scope| {
        let (ready, registrations) = mpsc::channel();
        let (start, signal) = mpsc::channel();
        let worker = scope.spawn(move || register(0, signal, ready));
        drop(start);
        assert!(!worker.join().unwrap());
        assert!(registrations.recv().is_err());
    });
    use super::workload::trace;
    let c = Config {
        workers: 1,
        duration_ms: 8,
        load: 100,
        ..Config::default()
    };
    let input = trace(&c, "mixed").unwrap();
    let single = Config {
        parts: 1,
        bulk_us: 1,
        ..Config::default()
    };
    let fork = trace(&single, "steal").unwrap();
    let samples = Replay::new(&single, false)
        .execute(&fork, Policy::Local, 0)
        .unwrap()
        .samples;
    assert_eq!(samples.len(), 2);
    assert!(matches!(samples[0].task.step, Step::Fork));
    assert!(matches!(samples[1].task.step, Step::Part(US)));
    let replay = Replay::new(&c, false);
    let run = || replay.execute(&input, Policy::Weighted, 0).unwrap();
    let a = run();
    let b = run();
    assert_eq!(a.samples.len(), b.samples.len());
    for (x, y) in a.samples.iter().zip(b.samples) {
        assert_eq!((x.task.id, x.start, x.end), (y.task.id, y.start, y.end));
    }
    let job = input[0].job;
    check_ticks(job);
    check_native(job);
    let same = [Arrival { at: 0, job }; 4];
    let c = Config { limit: 2, ..c };
    let data = Replay::new(&c, false)
        .execute(&same, Policy::Fifo, 0)
        .unwrap();
    assert_eq!(data.rejected, [2, 3]);
    assert_eq!(data.samples[1].end, 2 * job.work);

    // With one worker and a full backlog, 25 us of responsive work
    // selects a 100 us bulk poll. The next twelve short polls repay it.
    let c = Config {
        workers: 1,
        ..Config::default()
    };
    let replay = Replay::new(&c, false);
    let mut arrivals = vec![Arrival { at: 0, job }; 32];
    let bulk = input.iter().find(|a| a.job.class == BULK).unwrap().job;
    arrivals.push(Arrival { at: 0, job: bulk });
    for (policy, positions) in [
        (Policy::Weighted, [1, 14]),
        (Policy::Turns, [1, 3]),
        (Policy::ShortFirst, [32, 33]),
    ] {
        let data = replay.execute(&arrivals, policy, 0).unwrap();
        let actual: Vec<_> = data
            .samples
            .iter()
            .enumerate()
            .filter_map(|(idx, s)| (s.task.id == 32).then_some(idx))
            .take(2)
            .collect();
        assert_eq!(actual, positions);
    }

    // A local self-waker keeps an external arrival waiting until it
    // finishes. FIFO returns to the injector at the next poll boundary.
    let arrivals = [Arrival { at: 0, job: bulk }, Arrival { at: US, job }];
    for (policy, expected) in [(Policy::Fifo, bulk.slice), (Policy::Local, bulk.work)] {
        let data = replay.execute(&arrivals, policy, 0).unwrap();
        assert_eq!(
            data.samples.iter().find(|s| s.task.id == 1).unwrap().start,
            expected
        );
    }
}
