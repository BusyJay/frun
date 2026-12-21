//! Measure polling-thread allocations for timer registration, reset and drop.
use frun_runtime::{
    Executor,
    time::{Sleep, sleep, sleep_until},
};
use std::{
    future::{Future, poll_fn},
    pin::pin,
    sync::mpsc,
    task::{Context, Poll, Waker},
    time::{Duration, Instant},
};

#[path = "support/alloc.rs"]
mod alloc;
use alloc::COUNT;

const LONG: Duration = Duration::from_secs(3600);

fn measure(run: impl FnOnce()) -> (usize, Duration) {
    let start = Instant::now();
    COUNT.set(Some(0));
    run();
    (COUNT.take().unwrap(), start.elapsed())
}

fn lifecycle(n: u32, make: impl Fn() -> Sleep, cx: &mut Context<'_>) -> (usize, Duration) {
    let earlier = Instant::now() + LONG / 2;
    measure(|| {
        for _ in 0..n {
            let mut timer = pin!(make());
            assert!(timer.as_mut().poll(cx).is_pending());
            timer.as_mut().reset(earlier);
            assert!(timer.as_mut().poll(cx).is_pending());
            // The pinned local is dropped inside the measured loop.
        }
    })
}

// Measure first polls independently of storage and cancellation costs.
fn registrations(n: u32) -> (usize, Duration) {
    let deadline = Instant::now() + LONG;
    let mut timers: Vec<_> = (0..n).map(|_| Box::pin(sleep_until(deadline))).collect();
    let mut cx = Context::from_waker(Waker::noop());
    measure(|| {
        for timer in &mut timers {
            assert!(timer.as_mut().poll(&mut cx).is_pending());
        }
    })
}

// Arm every timer before timing the operation on a single worker.
fn bulk(n: u32, case: &str) -> (usize, Duration) {
    let deadline = Instant::now() + LONG;
    let mut cx = Context::from_waker(Waker::noop());
    let mut timers: Vec<_> = (0..n)
        .map(|_| {
            let mut timer = Box::pin(sleep_until(deadline));
            assert!(timer.as_mut().poll(&mut cx).is_pending());
            timer
        })
        .collect();
    let next = match case {
        "cancel" => return measure(|| timers.clear()),
        "postpone" => deadline + Duration::from_secs(1),
        "shorten" => deadline - Duration::from_secs(1),
        _ => unreachable!(),
    };
    measure(|| {
        for timer in &mut timers {
            timer.as_mut().reset(next);
            assert!(timer.as_mut().poll(&mut cx).is_pending());
        }
    })
}

fn extend(n: u32) -> (usize, Duration) {
    let initial = Instant::now() + LONG;
    let mut timer = pin!(sleep_until(initial));
    let mut cx = Context::from_waker(Waker::noop());
    assert!(timer.as_mut().poll(&mut cx).is_pending());
    measure(|| {
        for i in 1..=n {
            timer
                .as_mut()
                .reset(initial + Duration::from_nanos(i.into()));
            assert!(timer.as_mut().poll(&mut cx).is_pending());
        }
    })
}

async fn periodic(n: u32) -> (usize, Duration) {
    let mut timer = pin!(sleep(Duration::from_millis(1)));
    timer.as_mut().await.unwrap();
    let start = Instant::now();
    let mut allocations = 0;
    for _ in 0..n {
        let deadline = Instant::now() + Duration::from_millis(1);
        timer.as_mut().reset(deadline);
        poll_fn(|cx| {
            COUNT.set(Some(0));
            let r = timer.as_mut().poll(cx);
            allocations += COUNT.take().unwrap();
            r
        })
        .await
        .unwrap();
        assert!(Instant::now() >= deadline);
    }
    (allocations, start.elapsed())
}

fn main() {
    let mut args = std::env::args().skip(1).filter(|s| s != "--bench");
    let case = args.next().unwrap_or_else(|| "--test".into());
    let n = args.next().map_or(1000, |s| s.parse::<u32>().unwrap());
    let pool = Executor::adaptive_with_timers(1).unwrap();
    if case == "--test" {
        let handle = pool.timer_handle().unwrap();
        let mut cx = Context::from_waker(Waker::noop());
        assert_eq!(lifecycle(n, || handle.sleep(LONG), &mut cx).0, 0);
        assert_eq!(
            lifecycle(n, || handle.sleep_until(Instant::now() + LONG), &mut cx).0,
            0
        );
    }
    let (tx, rx) = mpsc::channel();
    pool.spawner()
        .spawn_detached(async move {
            let (allocations, elapsed) = match case.as_str() {
                "register" => registrations(n),
                "cancel" | "postpone" | "shorten" => bulk(n, &case),
                "extend" => extend(n),
                "periodic" => periodic(n).await,
                "lifecycle" | "--test" => {
                    let sample = poll_fn(|cx| Poll::Ready(lifecycle(n, || sleep(LONG), cx))).await;
                    if case == "--test" {
                        assert_eq!(registrations(n).0, 0);
                        assert_eq!(extend(n).0, 0);
                        for op in ["cancel", "postpone", "shorten"] {
                            assert_eq!(bulk(n, op).0, 0);
                        }
                    }
                    sample
                }
                _ => panic!("unknown timer_reuse case"),
            };
            println!(
                "case={case} n={n} elapsed_ns={} allocations={allocations} sleep_bytes={}",
                elapsed.as_nanos(),
                size_of::<Sleep>()
            );
            tx.send(allocations).unwrap();
        })
        .unwrap();
    assert_eq!(rx.recv_timeout(Duration::from_secs(120)).unwrap(), 0);
}
