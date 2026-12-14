//! Use `cargo bench --bench wait_word`. No executor or external service required.
use criterion::{Criterion, Throughput, criterion_group, criterion_main};
use frun_sync::{Wait, WaitWord};
use std::{
    hint::black_box,
    mem::size_of,
    pin::{Pin, pin},
    sync::{
        Barrier,
        atomic::Ordering::{Acquire, Release},
    },
    task::{Context, Waker},
    thread,
    time::{Duration, Instant},
};

fn register(word: Pin<&WaitWord>, cx: &mut Context<'_>) {
    let mut wait = pin!(word.wait(0));
    assert!(wait.as_mut().poll(cx).is_pending());
    word.wake_one();
    assert!(wait.as_mut().poll(cx).is_ready());
}

fn uncontended(c: &mut Criterion) {
    eprintln!(
        "WaitWord {} B, Wait {} B",
        size_of::<WaitWord>(),
        size_of::<Wait<'_>>()
    );
    let mut group = c.benchmark_group("wait_word");
    let storage = pin!(WaitWord::new(0));
    let word = storage.as_ref();
    let mut cx = Context::from_waker(Waker::noop());
    group.throughput(Throughput::Elements(1));
    group.bench_function("blocking_mismatch", |b| {
        b.iter(|| word.wait_blocking(black_box(1)))
    });
    group.bench_function("wake_empty", |b| b.iter(|| word.wake_one()));
    group.bench_function("wake_all_empty", |b| b.iter(|| word.wake_all()));
    group.bench_function("async_cancel", |b| {
        b.iter(|| {
            let mut wait = pin!(word.wait(0));
            assert!(wait.as_mut().poll(&mut cx).is_pending());
        })
    });
    group.bench_function("async_wake_poll", |b| b.iter(|| register(word, &mut cx)));
    const COUNT: usize = 32;
    group.throughput(Throughput::Elements(COUNT as u64));
    group.bench_function("async_broadcast_32", |b| {
        // Reuse pinned storage. Allocation is outside the timed loop.
        let mut waits = std::array::from_fn::<_, COUNT, _>(|_| Box::pin(word.wait(0)));
        b.iter(|| {
            for wait in &mut waits {
                wait.set(word.wait(0));
                assert!(wait.as_mut().poll(&mut cx).is_pending());
            }
            word.wake_all();
        })
    });
    group.finish();
}

fn ping_pong(count: u64) -> Duration {
    let storage = pin!(WaitWord::new(0));
    let word = storage.as_ref();
    let start = Barrier::new(2);
    thread::scope(|s| {
        s.spawn(|| {
            start.wait();
            for _ in 0..count {
                while word.atomic().load(Acquire) == 0 {
                    word.wait_blocking(0)
                }
                word.atomic().store(0, Release);
                word.wake_one();
            }
        });
        start.wait();
        let now = Instant::now();
        for _ in 0..count {
            word.atomic().store(1, Release);
            word.wake_one();
            while word.atomic().load(Acquire) == 1 {
                word.wait_blocking(1)
            }
        }
        now.elapsed()
    })
}

#[repr(align(128))]
struct Slot(WaitWord);
impl Slot {
    fn word(self: Pin<&Self>) -> Pin<&WaitWord> {
        // SAFETY: Slot never moves out its structurally pinned field.
        unsafe { self.map_unchecked(|slot| &slot.0) }
    }
}

fn parallel(count: u64, threads: usize, shared: bool) -> Duration {
    let words: Vec<_> = (0..threads)
        .map(|_| Box::pin(Slot(WaitWord::new(0))))
        .collect();
    let ready = Barrier::new(threads);
    thread::scope(|s| {
        let jobs: Vec<_> = (0..threads)
            .map(|id| {
                let word = words[if shared { 0 } else { id }].as_ref().word();
                let ready = &ready;
                s.spawn(move || {
                    let mut cx = Context::from_waker(Waker::noop());
                    ready.wait();
                    let now = Instant::now();
                    for _ in 0..count {
                        let mut wait = pin!(word.wait(0));
                        assert!(wait.as_mut().poll(&mut cx).is_pending());
                        // Another worker may take our wake. Dropping cancels
                        // any registration that remains.
                        word.wake_one();
                    }
                    now.elapsed()
                })
            })
            .collect();
        jobs.into_iter().map(|j| j.join().unwrap()).max().unwrap()
    })
}

fn contention(c: &mut Criterion) {
    let mut group = c.benchmark_group("contention");
    group.throughput(Throughput::Elements(1));
    group.bench_function("thread_round_trip", |b| b.iter_custom(ping_pong));
    for n in [2, 4, 8] {
        group.throughput(Throughput::Elements(n as u64));
        for (name, shared) in [("shared", true), ("independent", false)] {
            group.bench_function(format!("{name}/{n}"), |b| {
                b.iter_custom(|count| parallel(count, n, shared))
            });
        }
    }
    group.finish();
}

criterion_group! {
    name=benches;
    config=Criterion::default().warm_up_time(Duration::from_millis(500)).measurement_time(Duration::from_secs(2)).sample_size(30);
    targets=uncontended,contention
}
criterion_main!(benches);
