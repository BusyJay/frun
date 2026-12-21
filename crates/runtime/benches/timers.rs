//! Fixed work. Run with cargo bench -p frun-runtime
//! --bench timers -- <cancel|burst|tasks|spread|fanout|latency|external> <workers> <count> <lead_ms>.
use frun_runtime::{
    Executor,
    time::{Sleep, sleep_until},
};
use std::{
    future::{Future, poll_fn},
    pin::pin,
    sync::{
        Arc,
        atomic::{AtomicBool, AtomicUsize, Ordering::Relaxed},
        mpsc,
    },
    task::{Context, Poll, Wake, Waker},
    time::{Duration, Instant},
};

const WAIT: Duration = Duration::from_secs(120);

fn rss() -> u64 {
    std::fs::read_to_string("/proc/self/status")
        .unwrap_or_default()
        .lines()
        .find_map(|s| {
            s.strip_prefix("VmRSS:")?
                .split_whitespace()
                .next()?
                .parse()
                .ok()
        })
        .unwrap_or(0)
}

struct Counter {
    count: AtomicUsize,
    deadline: Instant,
    tx: mpsc::Sender<Result<Instant, &'static str>>,
}
struct Target(Arc<Counter>, AtomicBool);
impl Wake for Target {
    fn wake(self: Arc<Self>) {
        // The runtime isolates callback panics. Report errors to the driver.
        if self.1.swap(true, Relaxed) {
            let _ = self.0.tx.send(Err("duplicate wake"));
            return;
        }
        let now = Instant::now();
        if now < self.0.deadline {
            let _ = self.0.tx.send(Err("early wake"));
            return;
        }
        if self.0.count.fetch_sub(1, Relaxed) == 1 {
            let _ = self.0.tx.send(Ok(Instant::now()));
        }
    }
}

fn bulk(pool: &Executor, n: usize, lead: Duration, burst: bool) {
    let (tx, rx) = mpsc::channel();
    let (done, events) = mpsc::channel();
    let sender = pool.spawner();
    let start = Instant::now();
    let deadline = start + lead;
    let mut groups = 0;
    for first in (0..n).step_by(4096) {
        let len = (n - first).min(4096);
        let tx = tx.clone();
        let done = done.clone();
        groups += 1;
        sender
            .spawn_detached(async move {
                let count = Arc::new(Counter {
                    count: AtomicUsize::new(len),
                    deadline,
                    tx: done,
                });
                let mut arms: Vec<_> = Vec::with_capacity(len);
                for _ in 0..len {
                    let waker = if burst {
                        Waker::from(Arc::new(Target(count.clone(), AtomicBool::new(false))))
                    } else {
                        Waker::noop().clone()
                    };
                    // The fixture transfers handles to another thread.
                    let mut sleep = Box::pin(sleep_until(deadline));
                    assert!(
                        sleep
                            .as_mut()
                            .poll(&mut Context::from_waker(&waker))
                            .is_pending()
                    );
                    arms.push(sleep);
                }
                tx.send(arms).unwrap();
            })
            .unwrap();
    }
    drop(tx);
    drop(done);
    let arms: Vec<_> = (0..groups)
        .map(|_| rx.recv_timeout(WAIT).unwrap())
        .collect();
    let setup = start.elapsed();
    assert!(setup < lead, "increase lead_ms");
    println!("armed_ns={} rss_kib={}", setup.as_nanos(), rss());
    if burst {
        let last = (0..groups)
            .map(|_| events.recv_timeout(WAIT).unwrap().unwrap())
            .max()
            .unwrap();
        drop(arms);
        // A late duplicate may arrive after the last unique callback.
        match events.recv_timeout(WAIT) {
            Err(mpsc::RecvTimeoutError::Disconnected) => {}
            Ok(Err(error)) => panic!("{error}"),
            other => panic!("expected all targets to be released, got {other:?}"),
        }
        println!("last_wake_ns={}", (last - deadline).as_nanos());
    } else {
        let (tx, rx) = mpsc::channel();
        let begin = Instant::now();
        for group in arms {
            let tx = tx.clone();
            sender
                .spawn_detached(async move {
                    drop(group);
                    tx.send(()).unwrap();
                })
                .unwrap();
        }
        for _ in 0..groups {
            rx.recv_timeout(WAIT).unwrap();
        }
        println!("cancel_ns={}", begin.elapsed().as_nanos());
    }
}

fn tasks(pool: &Executor, n: usize, lead: Duration, case: &str) {
    // One result slot per task. Shard bookkeeping and keep the channel
    // out of the poll path. Release sequences publish the measurements.
    use crossbeam_utils::atomic::AtomicCell;
    use std::sync::atomic::Ordering::{Acquire, Release};
    struct Group {
        armed: AtomicUsize,
        done: AtomicUsize,
        elapsed: Box<[AtomicCell<u64>]>,
    }
    let start = Instant::now();
    let deadline = start + lead;
    let spawner = pool.spawner();
    let mut groups = Vec::new();
    for first in (0..n).step_by(4096) {
        let len = (n - first).min(4096);
        let group = Arc::new(Group {
            armed: AtomicUsize::new(0),
            done: AtomicUsize::new(0),
            elapsed: (0..len).map(|_| AtomicCell::new(0)).collect(),
        });
        if case == "fanout" {
            // Up to 128 children share the parent task's waker.
            for offset in (0..len).step_by(128) {
                let group = group.clone();
                let count = (len - offset).min(128);
                spawner
                    .spawn_detached(async move {
                        let mut timers: Vec<_> = (0..count)
                            .map(|_| Some(Box::pin(sleep_until(deadline))))
                            .collect();
                        let mut initial = true;
                        poll_fn(|cx| {
                            let mut pending = false;
                            for (index, child) in timers.iter_mut().enumerate() {
                                let Some(timer) = child else { continue };
                                match timer.as_mut().poll(cx) {
                                    Poll::Pending => pending = true,
                                    Poll::Ready(result) => {
                                        result.unwrap();
                                        assert!(!initial, "increase lead_ms");
                                        let delay = Instant::now()
                                            .checked_duration_since(deadline)
                                            .unwrap();
                                        group.elapsed[offset + index]
                                            .store(delay.as_nanos() as u64);
                                        *child = None;
                                    }
                                }
                            }
                            if std::mem::take(&mut initial) {
                                group.armed.fetch_add(count, Release);
                            }
                            if pending {
                                Poll::Pending
                            } else {
                                Poll::Ready(())
                            }
                        })
                        .await;
                        group.done.fetch_add(count, Release);
                    })
                    .unwrap();
            }
            groups.push(group);
            continue;
        }
        for i in 0..len {
            // A coprime stride covers one second in microsecond steps.
            let deadline = if case == "spread" {
                deadline + Duration::from_micros((first + i) as u64 * 104_729 % 1_000_000)
            } else {
                deadline
            };
            let group = group.clone();
            spawner
                .spawn_detached(async move {
                    let mut first = true;
                    let mut sleep = pin!(sleep_until(deadline));
                    poll_fn(|cx| {
                        let result = sleep.as_mut().poll(cx);
                        if first {
                            assert!(result.is_pending());
                            first = false;
                            group.armed.fetch_add(1, Release);
                        }
                        result
                    })
                    .await
                    .unwrap();
                    let elapsed = Instant::now().checked_duration_since(deadline).unwrap();
                    group.elapsed[i].store(elapsed.as_nanos() as u64);
                    group.done.fetch_add(1, Release);
                })
                .unwrap();
        }
        groups.push(group);
    }
    for group in &groups {
        while group.armed.load(Acquire) != group.elapsed.len() {
            assert!(Instant::now() < deadline, "increase lead_ms");
            std::thread::sleep(Duration::from_micros(100));
        }
    }
    println!("armed_ns={} rss_kib={}", start.elapsed().as_nanos(), rss());
    assert!(Instant::now() < deadline, "increase lead_ms");
    for group in &groups {
        while group.done.load(Acquire) != group.elapsed.len() {
            assert!(start.elapsed() < WAIT);
            std::thread::sleep(Duration::from_micros(100));
        }
    }
    report(
        groups
            .iter()
            .flat_map(|g| g.elapsed.iter().map(|t| Duration::from_nanos(t.load())))
            .collect(),
    );
}

fn check_callbacks() {
    for early in [false, true] {
        let (tx, rx) = mpsc::channel();
        let counter = Arc::new(Counter {
            count: AtomicUsize::new(1),
            deadline: Instant::now() + if early { WAIT } else { Duration::ZERO },
            tx,
        });
        let target = Arc::new(Target(counter, AtomicBool::new(false)));
        if early {
            target.wake();
            assert_eq!(rx.recv_timeout(WAIT).unwrap(), Err("early wake"));
        } else {
            target.clone().wake();
            target.wake();
            rx.recv_timeout(WAIT).unwrap().unwrap();
            assert_eq!(rx.recv_timeout(WAIT).unwrap(), Err("duplicate wake"));
        }
    }
}

fn rank(p: u128, len: usize) -> usize {
    (p * len as u128).div_ceil(1000) as usize
}

fn report(mut samples: Vec<Duration>) {
    samples.sort_unstable();
    for p in [500_u128, 990, 999, 1000] {
        println!("q{p}_ns={}", samples[rank(p, samples.len()) - 1].as_nanos());
    }
}

fn external(pool: &Executor, n: usize) {
    struct Signal(std::thread::Thread);
    impl Wake for Signal {
        fn wake(self: Arc<Self>) {
            self.0.unpark();
        }
    }
    let waker = Waker::from(Arc::new(Signal(std::thread::current())));
    let mut cx = Context::from_waker(&waker);
    let handle = pool.timer_handle().unwrap();
    let mut samples = Vec::with_capacity(n);
    for _ in 0..n {
        let deadline = Instant::now() + Duration::from_millis(1);
        let mut sleep = pin!(handle.sleep_until(deadline));
        loop {
            if let std::task::Poll::Ready(result) = sleep.as_mut().poll(&mut cx) {
                result.unwrap();
                samples.push(Instant::now().checked_duration_since(deadline).unwrap());
                break;
            }
            std::thread::park_timeout(WAIT);
            assert!(Instant::now().saturating_duration_since(deadline) < WAIT);
        }
    }
    report(samples);
}

fn main() {
    let args: Vec<_> = std::env::args()
        .skip(1)
        .filter(|x| x != "--bench")
        .collect();
    let case = args.first().map(String::as_str).unwrap_or("latency");
    let workers = args.get(1).map_or(4, |x| x.parse().unwrap());
    let n = args.get(2).map_or(1000, |x| x.parse().unwrap());
    assert!(n > 0, "count must be positive");
    let lead = if case == "cancel" {
        Duration::from_secs(3600)
    } else {
        Duration::from_millis(args.get(3).map_or(2000, |x| x.parse().unwrap()))
    };
    let pool = Executor::adaptive_with_timers(workers).unwrap();
    println!(
        "case={case} workers={workers} n={n} lead_ms={} sleep_bytes={}",
        lead.as_millis(),
        size_of::<Sleep>()
    );
    match case {
        "cancel" => bulk(&pool, n, lead, false),
        "burst" => bulk(&pool, n, lead, true),
        "tasks" | "spread" | "fanout" => tasks(&pool, n, lead, case),
        "--test" => {
            check_callbacks();
            assert_eq!(rank(1000, usize::MAX), usize::MAX);
            assert_eq!(rank(500, 257), 129);
            for mode in ["tasks", "spread", "fanout"] {
                tasks(&pool, 257, Duration::from_millis(100), mode);
            }
            bulk(&pool, 257, Duration::from_millis(100), true);
            bulk(&pool, 257, Duration::from_secs(3600), false);
            external(&pool, 4);
        }
        "external" => external(&pool, n),
        "latency" => {
            let (tx, rx) = mpsc::channel();
            pool.spawner()
                .spawn_detached(async move {
                    let mut samples = Vec::new();
                    for _ in 0..n {
                        let deadline = Instant::now() + Duration::from_millis(1);
                        sleep_until(deadline).await.unwrap();
                        samples.push(Instant::now().checked_duration_since(deadline).unwrap());
                    }
                    tx.send(samples).unwrap();
                })
                .unwrap();
            report(rx.recv_timeout(WAIT).unwrap());
        }
        _ => panic!("unknown workload"),
    }
}
