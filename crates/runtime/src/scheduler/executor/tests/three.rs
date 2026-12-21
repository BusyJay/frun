use super::*;

pub(super) const ORDERS: [ShortOrder; 3] = [
    ShortOrder::GlobalFifo,
    ShortOrder::LocalFifo,
    ShortOrder::LocalEevdf,
];

pub(super) fn pool(workers: usize, order: ShortOrder) -> Executor {
    Executor::three_class(
        workers,
        FairShortConfig {
            short_allowance: Budget::Fixed(Duration::from_secs(60)),
            short_turn: ShortTurn::Polls(1),
            ..Default::default()
        },
        order,
    )
    .unwrap()
}

#[test]
fn fresh_repoll_stops_at_the_short_turn_limit() {
    for order in ORDERS {
        for (turn, expected) in [
            (ShortTurn::Polls(1), [1, 2, 3]),
            (ShortTurn::Polls(2), [2, 1, 3]),
            (ShortTurn::Service(Duration::from_nanos(1)), [1, 2, 3]),
            (ShortTurn::Service(Duration::from_secs(60)), [2, 3, 1]),
        ] {
            check_fresh_turn(order, turn, expected);
        }
    }
}

fn check_fresh_turn(order: ShortOrder, turn: ShortTurn, expected: [u8; 3]) {
    let pool = Executor::three_class(
        1,
        FairShortConfig {
            short_allowance: Budget::Fixed(Duration::from_secs(60)),
            short_turn: turn,
            ..Default::default()
        },
        order,
    )
    .unwrap();
    let s = pool.spawner();
    let (tx, rx) = mpsc::channel();
    let (wake, wakers) = mpsc::channel();
    let mut first = true;
    let sleeper = tx.clone();
    s.spawn_detached(poll_fn(move |cx| {
        if std::mem::take(&mut first) {
            wake.send(cx.waker().clone()).unwrap();
            Poll::Pending
        } else {
            sleeper.send(1).unwrap();
            Poll::Ready(())
        }
    }))
    .unwrap();
    let waker = recv(&wakers);
    wait_for_park(&pool);
    s.spawn_detached(async move {
        // Queue a Short competitor before the first self-wake.
        waker.wake();
        yield_now().await;
        tx.send(2).unwrap();
        yield_now().await;
        tx.send(3).unwrap();
    })
    .unwrap();
    assert_eq!(
        [recv(&rx), recv(&rx), recv(&rx)],
        expected,
        "{order:?} {turn:?}"
    );
}

#[test]
fn first_poll_can_exhaust_the_grant_and_bypass_short() {
    for order in ORDERS {
        let pool = Executor::three_class(
            1,
            FairShortConfig {
                short_allowance: Budget::Fixed(Duration::from_nanos(1)),
                ..Default::default()
            },
            order,
        )
        .unwrap();
        let s = pool.spawner();
        let (tx, rx) = mpsc::channel();
        pool.spawner()
            .spawn_detached(async move {
                let long = tx.clone();
                drop(
                    s.spawn_long(async move {
                        yield_now().await;
                        long.send(1).unwrap();
                    })
                    .unwrap(),
                );
                yield_now().await;
                tx.send(2).unwrap();
            })
            .unwrap();
        assert_eq!([recv(&rx), recv(&rx)], [1, 2], "{order:?}");
        let until = Instant::now() + WAIT;
        while pool.tuning().unwrap().completions < 2 {
            assert!(Instant::now() < until);
            thread::yield_now();
        }
        assert_eq!(pool.tuning().unwrap().demotions, 1);
    }
}

#[test]
fn local_short_can_be_stolen_after_first_poll() {
    for order in [ShortOrder::LocalFifo, ShortOrder::LocalEevdf] {
        check_steal(pool(2, order));
    }
}

#[test]
fn fresh_and_short_both_progress_during_repeated_yields() {
    for order in ORDERS {
        let pool = pool(1, order);
        let (tx, rx) = mpsc::channel();
        let s = pool.spawner();
        let child = tx.clone();
        pool.spawner()
            .spawn_detached(async move {
                for _ in 0..4 * BATCH {
                    let x = child.clone();
                    s.spawn_detached(async move {
                        x.send(1).unwrap();
                    })
                    .unwrap();
                }
                for _ in 0..8 {
                    yield_now().await;
                }
                tx.send(2).unwrap();
            })
            .unwrap();
        let events: Vec<_> = (0..=4 * BATCH).map(|_| recv(&rx)).collect();
        assert_eq!(events.iter().filter(|&&id| id == 2).count(), 1);
        assert_eq!(events.iter().filter(|&&id| id == 1).count(), 4 * BATCH);
        wait_for_park(&pool);
    }
}

#[test]
fn deadline_only_reorders_admitted_local_eevdf_jobs() {
    for order in [ShortOrder::LocalFifo, ShortOrder::LocalEevdf] {
        let pool = pool(1, order);
        let (tx, rx) = mpsc::channel();
        let (wake, wakers) = mpsc::channel();
        let mut first = true;
        let sleeper = tx.clone();
        drop(
            pool.spawner()
                .spawn_with_slice(
                    Duration::from_nanos(1),
                    poll_fn(move |cx| {
                        if std::mem::take(&mut first) {
                            wake.send(cx.waker().clone()).unwrap();
                            Poll::Pending
                        } else {
                            sleeper.send(2).unwrap();
                            Poll::Ready(())
                        }
                    }),
                )
                .unwrap(),
        );
        let waker = recv(&wakers);
        wait_for_park(&pool);
        drop(
            pool.spawner()
                .spawn_with_slice(Duration::from_secs(60), async move {
                    yield_now().await;
                    // Wake the sleeper during a Short turn. Its virtual service
                    // matches the sole resident when admitted at the next selection.
                    waker.wake();
                    yield_now().await;
                    tx.send(1).unwrap();
                })
                .unwrap(),
        );
        let expected = if order == ShortOrder::LocalFifo {
            [1, 2]
        } else {
            [2, 1]
        };
        assert_eq!([recv(&rx), recv(&rx)], expected, "{order:?}");
    }
}

#[test]
fn feedback_keeps_all_three_classes_runnable_and_honors_poll_counts() {
    for order in ORDERS {
        let pool = Executor::three_class_with_tuning(
            1,
            FairShortConfig {
                short_turn: ShortTurn::Polls(2),
                short_allowance: Budget::Fixed(Duration::from_secs(60)),
                ..Default::default()
            },
            order,
            ThreeClassTuning::ALL,
        )
        .unwrap();
        let s = pool.spawner();
        let (tx, rx) = mpsc::channel();
        pool.spawner()
            .spawn_detached(async move {
                for _ in 0..4 * BATCH {
                    let tx = tx.clone();
                    s.spawn_detached(async move {
                        tx.send(0).unwrap();
                    })
                    .unwrap();
                }
                let child = tx.clone();
                drop(
                    s.spawn_long(async move {
                        child.send(1).unwrap();
                        loop {
                            yield_now().await;
                        }
                    })
                    .unwrap(),
                );
                tx.send(2).unwrap();
                yield_now().await;
                tx.send(3).unwrap();
                for _ in 0..256 {
                    yield_now().await;
                }
                tx.send(4).unwrap();
            })
            .unwrap();
        assert_eq!([recv(&rx), recv(&rx)], [2, 3]);
        let events: Vec<_> = (0..4 * BATCH + 2).map(|_| recv(&rx)).collect();
        assert_eq!(events.iter().filter(|&&v| v == 0).count(), 4 * BATCH);
        assert!(events.contains(&1) && events.contains(&4));
        assert_eq!(
            pool.tuning().unwrap().short_allowance,
            Duration::from_secs(60)
        );
    }
}
