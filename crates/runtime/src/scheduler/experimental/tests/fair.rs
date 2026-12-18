use super::*;

#[test]
fn validate_limits() {
    let c = FairShortConfig::default();
    assert!(Executor::fair_short(0, c).is_err());
    for bad in [
        FairShortConfig {
            short_capacity: 0,
            ..c
        },
        FairShortConfig {
            short_capacity: CAP + 1,
            ..c
        },
        FairShortConfig {
            short_request: Duration::ZERO,
            ..c
        },
        FairShortConfig {
            short_turn: ShortTurn::Polls(0),
            ..c
        },
        FairShortConfig {
            long_residency: Duration::MAX,
            ..c
        },
        FairShortConfig {
            long_residency: Duration::ZERO,
            ..c
        },
    ] {
        assert!(Executor::fair_short(1, bad).is_err());
    }
}

// Queue both jobs before the worker can choose. A resident yields to
// Short work, but keeps its place relative to the waiting Long job.
#[test]
fn short_interrupts_long_without_displacing_the_resident() {
    let pool = Executor::fair_short(
        1,
        FairShortConfig {
            long_residency: Duration::from_secs(60),
            ..Default::default()
        },
    )
    .unwrap();
    let s = pool.spawner();
    let (tx, rx) = mpsc::channel();
    drop(
        pool.spawner()
            .spawn_long(async move {
                let a = tx.clone();
                drop(s.spawn_long(async move { a.send(3).unwrap() }).unwrap());
                let b = tx.clone();
                s.spawn_detached(async move { b.send(1).unwrap() }).unwrap();
                yield_now().await;
                tx.send(2).unwrap();
            })
            .unwrap(),
    );
    assert_eq!(std::array::from_fn::<_, 3, _>(|_| recv(&rx)), [1, 2, 3]);
}

#[test]
fn true_sleep_releases_long_and_wake_joins_the_tail() {
    let pool = Executor::fair_short(
        1,
        FairShortConfig {
            short_allowance: Budget::Fixed(Duration::from_nanos(1)),
            ..Default::default()
        },
    )
    .unwrap();
    let s = pool.spawner();
    let (wake, wakers) = mpsc::channel();
    let (tx, rx) = mpsc::channel();
    let finish = tx.clone();
    let mut first = true;
    // Exhaust the grant on the first yield, then sleep as a Long resident.
    s.spawn_detached(async move {
        yield_now().await;
        poll_fn(move |cx| {
            if std::mem::take(&mut first) {
                wake.send(cx.waker().clone()).unwrap();
                Poll::Pending
            } else {
                Poll::Ready(())
            }
        })
        .await;
        yield_now().await;
        finish.send(3).unwrap();
    })
    .unwrap();
    let waker = recv(&wakers);
    wait_for_park(&pool);
    let nested = s.clone();
    drop(
        s.spawn_long(async move {
            let other = tx.clone();
            drop(
                nested
                    .spawn_long(async move { other.send(2).unwrap() })
                    .unwrap(),
            );
            waker.wake();
            tx.send(1).unwrap();
        })
        .unwrap(),
    );
    assert_eq!(std::array::from_fn::<_, 3, _>(|_| recv(&rx)), [1, 2, 3]);
    wait_for_park(&pool);
    assert_eq!(pool.tuning().unwrap().demotions, 1);
}

#[test]
fn residency_rotation_serves_the_tail_behind_perpetual_tasks() {
    for n in [1, 4] {
        let pool = Executor::fair_short(
            n,
            FairShortConfig {
                long_residency: Duration::from_nanos(1),
                ..Default::default()
            },
        )
        .unwrap();
        let (tx, rx) = mpsc::channel();
        let count = 2 * CAP + 1;
        for id in 0..count {
            let tx = tx.clone();
            drop(
                pool.spawner()
                    .spawn_long(async move {
                        yield_now().await;
                        tx.send(id).unwrap();
                        loop {
                            yield_now().await;
                        }
                    })
                    .unwrap(),
            );
        }
        let mut seen = vec![false; count];
        for _ in 0..count {
            assert!(!std::mem::replace(&mut seen[recv(&rx)], true));
        }
    }
}

#[test]
fn short_capacity_and_deadline_control_the_next_poll() {
    // With two slots, the admitted child has a shorter deadline than
    // the parent at the same virtual service. With one it must wait.
    for (capacity, expected) in [(1, [1, 2]), (2, [2, 1])] {
        let pool = Executor::fair_short(
            1,
            FairShortConfig {
                short_capacity: capacity,
                short_allowance: Budget::Fixed(Duration::from_secs(60)),
                short_turn: ShortTurn::Polls(1),
                ..Default::default()
            },
        )
        .unwrap();
        let s = pool.spawner();
        let (tx, rx) = mpsc::channel();
        drop(
            pool.spawner()
                .spawn_with_slice(Duration::from_secs(60), async move {
                    let child = tx.clone();
                    drop(
                        s.spawn_with_slice(Duration::from_nanos(1), async move {
                            child.send(2).unwrap();
                        })
                        .unwrap(),
                    );
                    yield_now().await;
                    tx.send(1).unwrap();
                })
                .unwrap(),
        );
        assert_eq!([recv(&rx), recv(&rx)], expected);
    }
}

#[test]
fn shorter_deadlines_cannot_keep_displacing_the_only_resident() {
    let pool = Executor::fair_short(
        1,
        FairShortConfig {
            short_turn: ShortTurn::Polls(1),
            short_allowance: Budget::Fixed(Duration::from_secs(60)),
            ..Default::default()
        },
    )
    .unwrap();
    let s = pool.spawner();
    let (tx, rx) = mpsc::channel();
    drop(
        pool.spawner()
            .spawn_with_slice(Duration::from_secs(60), async move {
                for _ in 0..BATCH * 3 {
                    let child = tx.clone();
                    drop(
                        s.spawn_with_slice(Duration::from_nanos(1), async move {
                            child.send(false).unwrap();
                        })
                        .unwrap(),
                    );
                }
                yield_now().await;
                tx.send(true).unwrap();
            })
            .unwrap(),
    );
    let events: Vec<_> = (0..=BATCH * 3).map(|_| recv(&rx)).collect();
    assert_eq!(events.iter().position(|&parent| parent), Some(BATCH));
}

#[test]
fn runnable_demotion_releases_the_short_slot() {
    let pool = Executor::fair_short(
        1,
        FairShortConfig {
            short_capacity: 1,
            short_allowance: Budget::Fixed(Duration::from_nanos(1)),
            short_turn: ShortTurn::Polls(100),
            ..Default::default()
        },
    )
    .unwrap();
    let s = pool.spawner();
    let (tx, rx) = mpsc::channel();
    pool.spawner()
        .spawn_detached(async move {
            let long = tx.clone();
            drop(s.spawn_long(async move { long.send(1).unwrap() }).unwrap());
            yield_now().await;
            tx.send(2).unwrap();
        })
        .unwrap();
    assert_eq!([recv(&rx), recv(&rx)], [1, 2]);
    let deadline = Instant::now() + WAIT;
    while pool.tuning().unwrap().completions < 2 {
        assert!(Instant::now() < deadline);
        thread::yield_now();
    }
    assert_eq!(pool.tuning().unwrap().demotions, 1);
}
