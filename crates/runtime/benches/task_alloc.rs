//! Count allocations during submission and the first owned wake of
//! non-empty futures. Exclude queue growth by reporting the minimum
//! for submissions, and report every allocation during waker cloning.
#[path = "support/alloc.rs"]
mod alloc;
use alloc::COUNT;
use frun_runtime::Executor;
use std::{future::poll_fn, sync::mpsc, task::Poll, time::Duration};

fn main() {
    const N: usize = 1024;
    let test = std::env::args().any(|arg| arg == "--test");
    let pool = Executor::adaptive(1).unwrap();
    let spawner = pool.spawner();
    for joined in [false, true] {
        let (tx, rx) = mpsc::channel();
        let mut minimum = usize::MAX;
        let mut joins = Vec::with_capacity(N);
        for _ in 0..N {
            let tx = tx.clone();
            let mut count = None;
            let job = poll_fn(move |cx| {
                if let Some(value) = count {
                    tx.send(value).unwrap();
                    return Poll::Ready(());
                }
                COUNT.set(Some(0));
                let waker = cx.waker().clone();
                count = COUNT.take();
                waker.wake();
                Poll::Pending
            });
            COUNT.set(Some(0));
            if joined {
                joins.push(spawner.spawn(job).unwrap());
            } else {
                spawner.spawn_detached(job).unwrap();
            }
            minimum = minimum.min(COUNT.take().unwrap());
        }
        let clones: usize = (0..N)
            .map(|_| rx.recv_timeout(Duration::from_secs(10)).unwrap())
            .sum();
        println!("joined={joined} n={N} min_submit_allocs={minimum} first_clone_allocs={clones}");
        if test {
            assert_eq!(minimum, 1);
            assert_eq!(clones, 0);
        }
    }
}
