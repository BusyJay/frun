//! Open-loop workloads on the live adaptive executor. See README.md.
mod metrics;

use frun_runtime::experimental::{
    Executor, Spawner,
    trace::{self, Class, Sample},
};
use std::{
    future::poll_fn,
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering::Relaxed},
        mpsc::{self, Receiver},
    },
    task::Poll,
    thread,
    time::{Duration, Instant},
};

fn recv<T>(rx: &Receiver<T>) -> T {
    rx.recv_timeout(Duration::from_secs(15))
        .expect("executor stalled")
}

fn burn(us: u64) {
    let start = Instant::now();
    while start.elapsed() < Duration::from_micros(us) {
        std::hint::spin_loop();
    }
}

fn wait(at: Instant) {
    while let Some(left) = at.checked_duration_since(Instant::now()) {
        if left > Duration::from_micros(100) {
            thread::sleep(left - Duration::from_micros(100));
        } else {
            std::hint::spin_loop();
        }
    }
}

// Saturate the pool before starting the arrival clock. Drain every
// background job after the last measured response.
fn with_load(workers: usize, loaded: bool, run: impl FnOnce(&Spawner)) {
    let pool = Executor::adaptive(workers).unwrap();
    let spawn = pool.spawner();
    let stop = Arc::new(AtomicBool::new(false));
    let (tx, rx) = mpsc::channel();
    let jobs = if loaded { 8 * workers } else { 0 };
    for _ in 0..jobs {
        let stop = stop.clone();
        let tx = tx.clone();
        let mut first = true;
        drop(
            spawn
                .spawn_long(poll_fn(move |cx| {
                    if std::mem::take(&mut first) {
                        tx.send(()).unwrap();
                    }
                    if stop.load(Relaxed) {
                        tx.send(()).unwrap();
                        return Poll::Ready(());
                    }
                    burn(20);
                    cx.waker().wake_by_ref();
                    Poll::Pending
                }))
                .unwrap(),
        );
    }
    for _ in 0..jobs {
        recv(&rx);
    }
    run(&spawn);
    stop.store(true, Relaxed);
    for _ in 0..jobs {
        recv(&rx);
    }
}

fn bursts(smoke: bool, workers: usize, loaded: bool) {
    with_load(workers, loaded, |spawn| {
        let (tx, rx) = mpsc::channel();
        let count: usize = if smoke { 64 } else { 3200 };
        let epoch = Instant::now() + Duration::from_millis(5);
        for id in 0..count {
            let due = epoch + Duration::from_millis(2 * (id / 32) as u64);
            wait(due);
            let tx = tx.clone();
            // The first poll can precede the return from spawn_detached.
            let submit = Instant::now();
            spawn
                .spawn_detached(async move {
                    tx.send((due, submit, Instant::now())).unwrap();
                })
                .unwrap();
        }
        metrics::latency(
            "burst",
            workers,
            loaded,
            epoch,
            ["arrival_to_poll", "arrival_to_submit", "submit_to_poll"],
            (0..count).map(|_| metrics::burst_delays(recv(&rx))),
        );
    });
}

fn wakes(smoke: bool, loaded: bool) {
    with_load(2, loaded, |spawn| {
        let (tx, rx) = mpsc::channel();
        let (parked, ready) = mpsc::channel();
        let (handles, wake) = mpsc::channel();
        let count: usize = if smoke { 32 } else { 1024 };
        for id in 0..count {
            let (tx, handles, parked) = (tx.clone(), handles.clone(), parked.clone());
            let time = Arc::new(std::sync::OnceLock::new());
            let mut stamp = Some(time.clone());
            spawn
                .spawn_detached(poll_fn(move |cx| {
                    if let Some(stamp) = stamp.take() {
                        trace::mark(id, &parked);
                        handles.send((id, cx.waker().clone(), stamp)).unwrap();
                        return Poll::Pending;
                    }
                    let now = Instant::now();
                    tx.send((now, now - *time.get().unwrap())).unwrap();
                    Poll::Ready(())
                }))
                .unwrap();
        }
        // A waker alone does not prove that Pending has been committed.
        for _ in 0..count {
            recv(&ready);
        }
        let mut handles: Vec<_> = (0..count).map(|_| recv(&wake)).collect();
        handles.sort_unstable_by_key(|h| h.0);
        let epoch = Instant::now() + Duration::from_millis(5);
        for (id, waker, stamp) in handles {
            wait(epoch + Duration::from_micros(100 * id as u64));
            stamp.set(Instant::now()).unwrap();
            waker.wake_by_ref();
            waker.wake();
        }
        metrics::latency(
            "wake",
            2,
            loaded,
            epoch,
            [""],
            (0..count).map(|_| {
                let (at, delay) = recv(&rx);
                (at, [delay])
            }),
        );
    });
}

fn mixed(smoke: bool) {
    let pool = Executor::adaptive(2).unwrap();
    let spawn = pool.spawner();
    let (tx, rx) = mpsc::channel();
    let bursts = if smoke { 3 } else { 60 };
    let jobs = 16 + bursts * 32;
    let mut ready = Vec::with_capacity(jobs);
    let mut expected = Vec::with_capacity(jobs);
    let epoch = Instant::now() + Duration::from_millis(5);
    for id in 0..jobs {
        let long = id < 16;
        let burst = id.saturating_sub(16) / 32;
        wait(epoch + Duration::from_millis(burst as u64));
        let mut left = if long { bursts * 10 } else { 16 };
        expected.push(left);
        let tx = tx.clone();
        let task = poll_fn(move |cx| {
            trace::mark(id, &tx);
            burn(if long { 20 } else { 12 });
            left -= 1;
            if left == 0 {
                Poll::Ready(())
            } else {
                cx.waker().wake_by_ref();
                Poll::Pending
            }
        });
        ready.push(Instant::now());
        if long {
            drop(spawn.spawn_long(task).unwrap());
        } else {
            drop(spawn.spawn(task).unwrap());
        }
    }
    drop(tx);
    let events = (0..expected.iter().sum::<usize>())
        .map(|_| {
            let event = recv(&rx);
            expected[event.id] = expected[event.id].checked_sub(1).unwrap();
            event
        })
        .collect();
    assert!(expected.iter().all(|&n| n == 0));
    metrics::shares(epoch, ready, events);
}

// A single worker publishes suspension reports in the same order as the
// wakers. Resume only after a real suspension so cheap jobs enter Short.
fn step(smoke: bool) {
    let pool = Executor::adaptive(1).unwrap();
    let spawn = pool.spawner();
    let (tx, rx) = mpsc::channel::<Sample>();
    let (parked, ready) = mpsc::channel();
    let (handles, wake) = mpsc::channel();
    let phase = if smoke { 32 } else { 2400 };
    let helper = thread::spawn(move || {
        for _ in 0..2 * phase {
            let report: Sample = recv(&ready);
            let (id, waker): (usize, std::task::Waker) = recv(&wake);
            assert_eq!(report.id, id);
            waker.wake();
        }
    });
    let epoch = Instant::now() + Duration::from_millis(5);
    let change = epoch + Duration::from_micros(phase as u64 * 500);
    let mut estimates = Vec::new();
    let mut total = 0;
    for id in 0..2 * phase {
        wait(epoch + Duration::from_micros(id as u64 * 500));
        if id % 20 == 0 {
            estimates.push((Instant::now(), pool.tuning().unwrap().short_allowance));
        }
        let mut left = if id < phase { 2 } else { 20 };
        total += left;
        let mut first = true;
        let (tx, handles, parked) = (tx.clone(), handles.clone(), parked.clone());
        spawn
            .spawn_detached(poll_fn(move |cx| {
                if std::mem::take(&mut first) {
                    trace::mark(id, &parked);
                    handles.send((id, cx.waker().clone())).unwrap();
                    return Poll::Pending;
                }
                trace::mark(id, &tx);
                burn(10);
                left -= 1;
                if left == 0 {
                    Poll::Ready(())
                } else {
                    cx.waker().wake_by_ref();
                    Poll::Pending
                }
            }))
            .unwrap();
    }
    helper.join().unwrap();
    drop(tx);
    let mut seen = vec![[0usize; 2]; 2 * phase];
    for _ in 0..total {
        let event = recv(&rx);
        assert_ne!(event.class, Class::Fresh);
        seen[event.id][usize::from(event.class == Class::Long)] += 1;
    }
    for (i, cohort) in seen.chunks(phase).enumerate() {
        let expected = if i == 0 { 2 } else { 20 };
        assert!(cohort.iter().all(|s| s[0] + s[1] == expected));
        let entered = cohort.iter().filter(|s| s[0] > 0).count();
        let demoted = cohort.iter().filter(|s| s[0] > 0 && s[1] > 0).count();
        assert!(entered > 0);
        println!(
            "step phase={i} workers=1 offered={phase} accepted={phase} completed={phase} entered_short={entered} demoted={demoted} fraction={:.6}",
            demoted as f64 / entered as f64
        );
    }
    metrics::settling(change, estimates);
}

fn main() {
    let smoke = std::env::args().any(|arg| arg == "--test");
    if smoke {
        metrics::check();
    }
    metrics::metadata(smoke);
    for run in 1..=if smoke { 1 } else { 3 } {
        println!("run={run}");
        for loaded in [false, true] {
            for workers in [1, 2] {
                metrics::measure(|| bursts(smoke, workers, loaded));
            }
            metrics::measure(|| wakes(smoke, loaded));
        }
        metrics::measure(|| mixed(smoke));
        metrics::measure(|| step(smoke));
    }
}
