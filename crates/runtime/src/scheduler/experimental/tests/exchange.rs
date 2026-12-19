use super::*;

#[test]
fn tuning_distinguishes_residency_from_worker_rotation() {
    let single = Executor::fair_short(1, FairShortConfig::default()).unwrap();
    assert_eq!(
        single.tuning().unwrap().long,
        LongScheduling::Residency(Duration::from_millis(100))
    );
    let rotating = pool(2, 4, false);
    let LongScheduling::Rotation(workers) = rotating.tuning().unwrap().long else {
        panic!("missing exchange samples")
    };
    assert_eq!(workers.len(), 2);
    for worker in workers {
        assert_eq!(worker.long_period, Duration::from_nanos(1));
        assert_eq!(worker.short_turn, ShortTurn::Polls(1));
        assert_eq!(worker.long_turn, ShortTurn::Polls(1));
    }
}

#[test]
fn adaptive_tuning_tracks_long_pressure_and_resets_at_idle() {
    let pool = Executor::adaptive(1).unwrap();
    let read = || {
        let LongScheduling::Rotation(workers) = pool.tuning().unwrap().long else {
            panic!("missing worker sample")
        };
        workers[0]
    };
    let idle = read();
    assert_eq!(idle.long_period, Duration::from_millis(8));
    assert_eq!(idle.long_pressure, 0);
    assert_eq!(
        idle.fresh_turn,
        ShortTurn::Service(Duration::from_micros(1250))
    );
    assert_eq!(
        idle.short_turn,
        ShortTurn::Service(Duration::from_micros(500))
    );
    assert_eq!(idle.long_turn, ShortTurn::Polls(1));

    let spawn = pool.spawner();
    let (tx, rx) = mpsc::channel();
    let (release, blocked) = mpsc::channel();
    drop(
        spawn
            .spawn_long(async move {
                tx.send(()).unwrap();
                recv(&blocked);
                task::POLL_SERVICE_NS.set(Some(500));
            })
            .unwrap(),
    );
    recv(&rx);
    let (arrived, running) = mpsc::channel();
    let (finish, gate) = mpsc::channel();
    drop(
        spawn
            .spawn_long(async move {
                arrived.send(()).unwrap();
                recv(&gate);
            })
            .unwrap(),
    );
    for _ in 0..15 {
        drop(spawn.spawn_long(async {}).unwrap());
    }
    release.send(()).unwrap();
    recv(&running);
    let busy = read();
    finish.send(()).unwrap();
    assert_eq!(busy.long_pressure, 16);
    assert_eq!(busy.long_period, Duration::from_micros(1600));
    assert_eq!(
        busy.long_turn,
        ShortTurn::Service(Duration::from_micros(125))
    );
    let until = Instant::now() + WAIT;
    while read() != idle {
        assert!(Instant::now() < until);
        thread::yield_now();
    }
}

pub(super) fn pool(n: usize, capacity: usize, demote: bool) -> Executor {
    configured(n, capacity, demote, false)
}

pub(super) fn clock_pool(n: usize, capacity: usize, demote: bool) -> Executor {
    configured(n, capacity, demote, true)
}

fn configured(n: usize, capacity: usize, demote: bool, clock: bool) -> Executor {
    let build = if clock {
        |n, c, t, e| Executor::three_class_with_clock(n, c, t, e, Duration::from_micros(250))
    } else {
        Executor::three_class_with_exchange
    };
    build(
        n,
        FairShortConfig {
            short_turn: ShortTurn::Polls(1),
            short_allowance: Budget::Fixed(if demote {
                Duration::from_nanos(1)
            } else {
                Duration::from_secs(60)
            }),
            short_capacity: capacity,
            ..Default::default()
        },
        ThreeClassTuning::default(),
        ExchangeConfig {
            long_capacity: capacity,
            short_interval: Duration::from_nanos(1),
            long_interval: Duration::from_nanos(1),
            adaptive: false,
        },
    )
    .unwrap()
}

#[test]
fn reject_invalid_exchange_limits() {
    assert!(
        Executor::three_class_with_clock(
            1,
            Default::default(),
            Default::default(),
            Default::default(),
            Duration::MAX
        )
        .is_err()
    );
    for target in [Duration::ZERO, Duration::MAX] {
        let result = Executor::three_class_with_short_wait(
            1,
            Default::default(),
            ThreeClassTuning::ALL,
            Default::default(),
            Budget::Fixed(Duration::ZERO),
            target,
        );
        assert!(matches!(result, Err(e) if e.kind() == std::io::ErrorKind::InvalidInput));
    }
    for (min, initial, max) in [(2, 1, 3), (1, 3, 2), (1, 2, u64::MAX)] {
        let result = Executor::three_class_with_lag_budget(
            1,
            Default::default(),
            Default::default(),
            Default::default(),
            Budget::Auto {
                min: Duration::from_secs(min),
                initial: Duration::from_secs(initial),
                max: Duration::from_secs(max),
            },
        );
        assert!(matches!(result, Err(e) if e.kind() == std::io::ErrorKind::InvalidInput));
    }
    let d = ExchangeConfig::default();
    for config in [
        ExchangeConfig {
            long_capacity: 0,
            ..d
        },
        ExchangeConfig {
            long_capacity: CAP + 1,
            ..d
        },
        ExchangeConfig {
            short_interval: Duration::ZERO,
            ..d
        },
        ExchangeConfig {
            long_interval: Duration::MAX,
            ..d
        },
    ] {
        assert!(
            Executor::three_class_with_exchange(1, Default::default(), Default::default(), config)
                .is_err()
        );
    }
}

// A task reports only after a continuation dispatch. No job releases its
// slot voluntarily, so a full set must exchange to reach the tail.
#[test]
fn all_continuations_progress_past_both_bounds() {
    for n in [1, 4] {
        for capacity in [1, 4] {
            let adaptive = |build: fn(_, _, _, _, _) -> std::io::Result<Executor>| {
                build(
                    n,
                    FairShortConfig {
                        short_turn: ShortTurn::Polls(1),
                        short_allowance: Budget::Fixed(Duration::from_secs(60)),
                        short_capacity: capacity,
                        ..Default::default()
                    },
                    ThreeClassTuning::ALL,
                    ExchangeConfig {
                        long_capacity: capacity,
                        ..Default::default()
                    },
                    Budget::Fixed(Duration::from_micros(250)),
                )
                .unwrap()
            };
            for pool in [
                Executor::adaptive(n).unwrap(),
                pool(n, capacity, false),
                clock_pool(n, capacity, false),
                adaptive(Executor::three_class_with_poll_exchange),
                adaptive(Executor::three_class_with_max_vruntime),
                adaptive(Executor::three_class_with_served_max_vruntime),
            ] {
                let s = pool.spawner();
                let (tx, rx) = mpsc::channel();
                for i in 0..96 {
                    let tx = tx.clone();
                    let f = async move {
                        for _ in 0..3 {
                            yield_now().await;
                        }
                        tx.send(i).unwrap();
                        loop {
                            yield_now().await;
                        }
                    };
                    if i % 2 == 0 {
                        drop(s.spawn_long(f).unwrap());
                    } else {
                        s.spawn_detached(f).unwrap();
                    }
                }
                let mut seen = [false; 96];
                for _ in 0..96 {
                    let i = recv(&rx);
                    assert!(!std::mem::replace(&mut seen[i], true));
                }
            }
        }
    }
}

#[test]
fn long_survives_sleep_and_repeated_yields_after_demotion() {
    for direct in [false, true] {
        let pool = pool(2, 2, true);
        let s = pool.spawner();
        let (tx, rx) = mpsc::channel();
        let (wake, wakers) = mpsc::channel();
        let mut first = true;
        let f = async move {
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
            for _ in 0..32 {
                yield_now().await;
            }
            tx.send(()).unwrap();
        };
        if direct {
            drop(s.spawn_long(f).unwrap());
        } else {
            s.spawn_detached(f).unwrap();
        }
        let w = recv(&wakers);
        wait_for_park(&pool);
        w.wake();
        recv(&rx);
    }
}

#[test]
fn peer_claims_waiting_long_from_busy_owner() {
    let pool = Executor::three_class_with_exchange(
        2,
        Default::default(),
        Default::default(),
        ExchangeConfig {
            long_interval: Duration::from_secs(60),
            ..Default::default()
        },
    )
    .unwrap();
    let s = pool.spawner();
    let (tx, rx) = mpsc::channel();
    for _ in 0..2 {
        let tx = tx.clone();
        s.spawn_detached(async move {
            let (release, blocked) = mpsc::channel();
            tx.send((thread::current().id(), release)).unwrap();
            recv(&blocked);
        })
        .unwrap();
    }
    let (owner, start) = recv(&rx);
    let (peer, release) = recv(&rx);
    let (tx, rx) = mpsc::channel();
    for i in 0..4 {
        let tx = tx.clone();
        drop(
            s.spawn_long(async move {
                tx.send((i, thread::current().id())).unwrap();
                while thread::current().id() == owner {
                    yield_now().await;
                }
                tx.send((i, thread::current().id())).unwrap();
            })
            .unwrap(),
        );
    }
    start.send(()).unwrap();
    for _ in 0..4 {
        assert_eq!(recv(&rx).1, owner);
    }
    release.send(()).unwrap();
    assert_eq!(recv(&rx).1, peer);
    // Keep the receiver alive until all in-flight reports finish.
    drop(pool);
}
