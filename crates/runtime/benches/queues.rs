//! Count completed transfers. Each element includes submission and removal.
use criterion::{Criterion, SamplingMode, Throughput, criterion_group, criterion_main};
use std::{
    hint::{black_box, spin_loop},
    sync::{
        Barrier,
        atomic::{AtomicUsize, Ordering},
    },
    thread,
    time::{Duration, Instant},
};

// Compile the scheduler sources here to exercise the private queue API.
#[path = "../src/scheduler"]
mod scheduler {
    #[allow(dead_code, unused_imports)]
    mod queue;
    #[allow(dead_code, unused_imports)]
    mod worker;

    use super::*;
    use queue::{GlobalQueue, LocalQueue, Steal};
    use worker::WorkerQueues;

    const CAPACITY: usize = 256;
    const BATCH: usize = 16;
    const TASKS: usize = 65_536;

    pub(super) fn serial(c: &mut Criterion) {
        let mut group = c.benchmark_group("serial");
        group.throughput(Throughput::Elements(1));
        group.bench_function("local_last", |b| {
            let (mut local, _) = LocalQueue::new(CAPACITY).unwrap();
            b.iter(|| {
                local.try_push(black_box(1usize)).unwrap();
                local.pop().unwrap()
            })
        });
        group.bench_function("local_front_empty", |b| {
            let (mut local, _) = LocalQueue::new(CAPACITY).unwrap();
            b.iter(|| {
                local.try_push_front(black_box(1usize)).unwrap();
                local.pop().unwrap()
            })
        });
        group.bench_function("local_front_nonempty", |b| {
            let (mut local, _) = LocalQueue::new(CAPACITY).unwrap();
            // Each owner pop leaves the front insertion for the next round.
            local.try_push(0).unwrap();
            b.iter(|| {
                local.try_push_front(black_box(1usize)).unwrap();
                local.pop().unwrap()
            });
            assert_eq!(local.pop(), Some(1));
            assert_eq!(local.pop(), None);
        });
        group.bench_function("local_nonempty", |b| {
            let (mut local, _) = LocalQueue::new(CAPACITY).unwrap();
            // Leave one older task in place to avoid the last-item race.
            local.try_push(0).unwrap();
            b.iter(|| {
                local.try_push(black_box(1usize)).unwrap();
                local.pop().unwrap()
            })
        });
        group.bench_function("global", |b| {
            let global = GlobalQueue::new();
            b.iter(|| {
                global.push(black_box(1usize));
                global.pop().unwrap()
            })
        });

        group.throughput(Throughput::Elements(BATCH as u64));
        group.bench_function("worker_refill_16", |b| {
            let global = GlobalQueue::new();
            let (local, _) = LocalQueue::new(CAPACITY).unwrap();
            let mut worker = WorkerQueues::new(local, &global, &[], 0);
            b.iter(|| {
                for id in 0..BATCH {
                    global.push(black_box(id));
                }
                for _ in 0..BATCH {
                    let Steal::Success(id) = worker.next_task() else {
                        panic!("lost task")
                    };
                    black_box(id);
                }
            });
        });
    }

    #[derive(Clone, Copy)]
    enum Path {
        Pop,
        Batch,
        Refill,
        Steal,
        StealBatch,
    }

    // Each reader keeps its own totals. Only check producer progress on a
    // miss, then try once more after observing the final publication.
    fn drain(
        ready: &Barrier,
        live: &AtomicUsize,
        mut next: impl FnMut() -> Steal<usize>,
    ) -> (Instant, usize, u64) {
        let mut count = 0;
        let mut sum = 0;
        let mut finished = false;
        ready.wait();
        ready.wait();
        loop {
            match next() {
                Steal::Success(id) => {
                    count += 1;
                    sum += id as u64;
                }
                Steal::Retry => spin_loop(),
                Steal::Empty if finished => break,
                Steal::Empty => {
                    finished = live.load(Ordering::Acquire) == 0;
                    spin_loop();
                }
            }
        }
        (Instant::now(), count, sum)
    }

    fn transfer(path: Path, writers: usize, readers: usize) -> Duration {
        let global = &GlobalQueue::new();
        let (mut owner, peer) = LocalQueue::new(CAPACITY).unwrap();
        let peer = &peer;
        let ready = &Barrier::new(writers + readers + 1);
        let live = &AtomicUsize::new(writers);
        thread::scope(|s| {
            match path {
                Path::Steal | Path::StealBatch => {
                    assert_eq!(writers, 1);
                    s.spawn(move || {
                        ready.wait();
                        ready.wait();
                        for id in 0..TASKS {
                            while owner.try_push(id).is_err() {
                                spin_loop();
                            }
                        }
                        live.fetch_sub(1, Ordering::Release);
                    });
                }
                Path::Pop | Path::Batch | Path::Refill => {
                    for writer in 0..writers {
                        s.spawn(move || {
                            let mut producer = global.producer();
                            ready.wait();
                            ready.wait();
                            for id in (writer..TASKS).step_by(writers) {
                                producer.push(id);
                            }
                            live.fetch_sub(1, Ordering::Release);
                        });
                    }
                }
            }
            let mut jobs = Vec::new();
            for index in 0..readers {
                jobs.push(s.spawn(move || match path {
                    Path::Pop => drain(ready, live, || {
                        global.pop().map_or(Steal::Empty, Steal::Success)
                    }),
                    Path::Batch => {
                        let mut batch = Vec::with_capacity(BATCH);
                        drain(ready, live, || {
                            if batch.is_empty() {
                                global.pop_batch(&mut batch, BATCH);
                            }
                            batch.pop().map_or(Steal::Empty, Steal::Success)
                        })
                    }
                    Path::Refill => {
                        let (local, _) = LocalQueue::new(CAPACITY).unwrap();
                        let mut worker = WorkerQueues::new(local, global, &[], index);
                        drain(ready, live, || worker.next_task())
                    }
                    Path::Steal => drain(ready, live, || peer.steal()),
                    Path::StealBatch => {
                        let (mut dst, _) = LocalQueue::new(CAPACITY).unwrap();
                        drain(ready, live, || {
                            dst.pop()
                                .map_or_else(|| peer.steal_batch_and_pop(&mut dst), Steal::Success)
                        })
                    }
                }));
            }

            // All queues, buffers and threads are ready before the timed gate.
            ready.wait();
            let start = Instant::now();
            ready.wait();
            let mut end = start;
            let mut count = 0;
            let mut sum = 0;
            for job in jobs {
                let (stop, n, checksum) = job.join().unwrap();
                end = end.max(stop);
                count += n;
                sum += checksum;
            }
            assert_eq!(count, TASKS);
            assert_eq!(sum, TASKS as u64 * (TASKS - 1) as u64 / 2);
            end - start
        })
    }

    pub(super) fn concurrent(c: &mut Criterion) {
        let mut group = c.benchmark_group("concurrent");
        group.sampling_mode(SamplingMode::Flat);
        group.throughput(Throughput::Elements(TASKS as u64));
        for (name, path, writers, readers) in [
            ("global_1p1c", Path::Pop, 1, 1),
            ("global_4p4c", Path::Pop, 4, 4),
            ("global_batch16_4p4c", Path::Batch, 4, 4),
            ("worker_refill_4p4c", Path::Refill, 4, 4),
            ("steal_1", Path::Steal, 1, 1),
            ("steal_batch_1", Path::StealBatch, 1, 1),
            ("steal_batch_4", Path::StealBatch, 1, 4),
        ] {
            group.bench_function(name, |b| {
                b.iter_custom(|iters| (0..iters).map(|_| transfer(path, writers, readers)).sum())
            });
        }
    }
}

criterion_group! {
    name = queues;
    config = Criterion::default().warm_up_time(Duration::from_millis(500)).measurement_time(Duration::from_secs(2)).sample_size(30);
    targets = scheduler::serial, scheduler::concurrent
}
criterion_main!(queues);
