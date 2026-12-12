//! Per-notification latency distributions complement Criterion's throughput
//! estimates. The producer retries until it selects an actual waiting thread.
use frun_sync::WaitWord;
use std::{
    hint::spin_loop,
    sync::{
        Barrier,
        atomic::{
            AtomicUsize,
            Ordering::{Acquire, Release},
        },
    },
    thread,
    time::{Duration, Instant},
};

#[cfg(any(target_os = "linux", target_os = "macos"))]
fn cpu_ns() -> Option<u128> {
    let mut ts = std::mem::MaybeUninit::uninit();
    // SAFETY: clock_gettime initializes a timespec on success.
    if unsafe { libc::clock_gettime(libc::CLOCK_PROCESS_CPUTIME_ID, ts.as_mut_ptr()) } != 0 {
        return None;
    }
    let ts = unsafe { ts.assume_init() };
    Some(ts.tv_sec as u128 * 1_000_000_000 + ts.tv_nsec as u128)
}
#[cfg(not(any(target_os = "linux", target_os = "macos")))]
fn cpu_ns() -> Option<u128> {
    None
}

fn handoff(name: &str, pairs: usize, shared: bool, sparse: bool, count: usize) {
    let words: Vec<_> = (0..if shared { 1 } else { pairs })
        .map(|_| Box::pin(WaitWord::new(0)))
        .collect();
    let ready = Barrier::new(pairs + words.len() + 1);
    let mut samples = Vec::with_capacity(pairs * count);
    let counters: Vec<_> = words.iter().map(|_| AtomicUsize::new(0)).collect();
    let (elapsed, cpu) = thread::scope(|scope| {
        let ready = &ready;
        let mut jobs = vec![];
        let mut receivers = vec![];
        for i in 0..pairs {
            let slot = if shared { 0 } else { i };
            let word = words[slot].as_ref();
            let ack = &counters[slot];
            receivers.push(scope.spawn(move || {
                ready.wait();
                for _ in 0..count {
                    word.wait_blocking(0);
                    ack.fetch_add(1, Release);
                }
            }));
        }
        for (slot, word) in words.iter().enumerate() {
            let word = word.as_ref();
            let ack = &counters[slot];
            let n = if shared { pairs * count } else { count };
            jobs.push(scope.spawn(move || {
                let mut latencies = Vec::with_capacity(n);
                ready.wait();
                for i in 0..n {
                    if sparse {
                        thread::sleep(Duration::from_micros(50));
                    }
                    let start = loop {
                        let t = Instant::now();
                        if word.wake_one() {
                            break t;
                        }
                        spin_loop();
                    };
                    while ack.load(Acquire) == i {
                        spin_loop();
                    }
                    latencies.push(start.elapsed().as_nanos() as u64);
                }
                latencies
            }));
        }
        let start_cpu = cpu_ns();
        let start = Instant::now();
        ready.wait();
        for j in jobs {
            samples.extend(j.join().unwrap());
        }
        for r in receivers {
            r.join().unwrap();
        }
        (
            start.elapsed(),
            cpu_ns()
                .zip(start_cpu)
                .map(|(end, begin)| (end - begin) / samples.len() as u128),
        )
    });
    samples.sort_unstable();
    let n = samples.len();
    println!(
        "{name},{n},{:.0},{},{},{}",
        n as f64 / elapsed.as_secs_f64(),
        samples[n / 2],
        samples[n * 99 / 100],
        cpu.map(|n| n.to_string()).unwrap_or_default()
    );
}

fn main() {
    let smoke = std::env::args().any(|s| s == "--test");
    let rounds = if smoke { 20 } else { 25_000 };
    println!("case,samples,ops_per_sec,p50_ns,p99_ns,process_cpu_ns_per_op");
    handoff("single", 1, false, false, rounds);
    handoff("sparse", 1, false, true, rounds.min(2000));
    handoff("shared", 4, true, false, rounds);
    handoff("independent", 4, false, false, rounds);
}
