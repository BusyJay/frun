use super::*;

fn pool_with_limit(n: usize) -> Executor {
    Executor::two_class(
        1,
        TwoClassConfig {
            short_allowance: Budget::Fixed(Duration::from_secs(30)),
            short_turn: ShortTurn::Polls(n),
            ..Default::default()
        },
    )
    .unwrap()
}

#[test]
fn local_ends_run_in_opposite_orders_while_spawn_stays_global() {
    let pool = pool_with_limit(1);
    let (tx, rx) = mpsc::channel();
    let s = pool.spawner();
    pool.spawner()
        .spawn_detached(async move {
            let task = |id| {
                let tx = tx.clone();
                async move { tx.send(id).unwrap() }
            };
            drop(s.spawn(task(5)).unwrap());
            drop(s.spawn_background(task(3)).unwrap());
            drop(s.spawn_foreground(task(2)).unwrap());
            drop(s.spawn_background(task(4)).unwrap());
            drop(s.spawn_foreground(task(1)).unwrap());
        })
        .unwrap();
    assert_eq!(
        std::array::from_fn::<_, 5, _>(|_| recv(&rx)),
        [1, 2, 3, 4, 5]
    );
}

#[test]
fn cross_pool_children_run_on_the_target_even_if_the_parent_blocks() {
    let source = pool_with_limit(1);
    for target in test_pools(1) {
        let s = target.spawner();
        let thread = target.threads[0].thread().id();
        let (tx, rx) = mpsc::channel();
        let (done, release) = mpsc::channel();
        source
            .spawner()
            .spawn_detached(async move {
                let child = |tx: mpsc::Sender<_>| async move {
                    tx.send(thread::current().id()).unwrap();
                };
                drop(s.spawn_foreground(child(tx.clone())).unwrap());
                drop(s.spawn_background(child(tx)).unwrap());
                recv(&release);
            })
            .unwrap();
        assert_eq!(recv(&rx), thread);
        assert_eq!(recv(&rx), thread);
        done.send(()).unwrap();
    }
}

#[test]
fn external_submission_joins_and_rejects_after_shutdown() {
    let pool = pool_with_limit(1);
    let s = pool.spawner();
    let a = s.spawn_foreground(async { 15 }).unwrap();
    let b = s.spawn_background(async { 27 }).unwrap();
    let (tx, rx) = mpsc::channel();
    s.spawn_detached(async move {
        tx.send(a.await.unwrap() + b.await.unwrap()).unwrap();
    })
    .unwrap();
    assert_eq!(recv(&rx), 42);
    drop(pool);
    assert!(matches!(s.spawn_background(async {}), Err(Closed)));
    assert!(matches!(s.spawn_foreground(async {}), Err(Closed)));
}

#[test]
fn notifications_rotate_at_n_pending_polls() {
    let config = TwoClassConfig {
        short_turn: ShortTurn::Polls(0),
        ..Default::default()
    };
    assert!(Executor::two_class(1, config).is_err());
    for n in [1, 2, 4, 8, 16] {
        let pool = pool_with_limit(n);
        let s = pool.spawner();
        let (tx, rx) = mpsc::channel();
        pool.spawner()
            .spawn_detached(async move {
                let other = tx.clone();
                drop(s.spawn(async move { other.send(0).unwrap() }).unwrap());
                for i in 1..=n + 1 {
                    tx.send(i).unwrap();
                    yield_now().await;
                }
            })
            .unwrap();
        for expected in (1..=n).chain([0, n + 1]) {
            assert_eq!(recv(&rx), expected);
        }
    }
}

#[test]
fn promotion_preempts_a_short_turn_and_long_can_spawn_locally() {
    let pool = Executor::two_class(
        1,
        TwoClassConfig {
            short_allowance: Budget::Fixed(Duration::from_nanos(1)),
            short_turn: ShortTurn::Polls(16),
            ..Default::default()
        },
    )
    .unwrap();
    let s = pool.spawner();
    let (tx, rx) = mpsc::channel();
    pool.spawner()
        .spawn_detached(async move {
            yield_now().await;
            let other = tx.clone();
            drop(s.spawn(async move { other.send(2).unwrap() }).unwrap());
            drop(
                s.spawn_foreground(async move { tx.send(1).unwrap() })
                    .unwrap(),
            );
        })
        .unwrap();
    assert_eq!([recv(&rx), recv(&rx)], [1, 2]);
    wait_for_park(&pool);
    let until = Instant::now() + WAIT;
    while pool.tuning().unwrap().demotions == 0 {
        assert!(Instant::now() < until);
        thread::yield_now();
    }
    assert_eq!(pool.tuning().unwrap().demotions, 1);
}

#[test]
fn rejected_local_pushes_preserve_every_child_exactly_once() {
    for workers in [1, 4] {
        let pool = Executor::two_class(workers, TwoClassConfig::default()).unwrap();
        let s = pool.spawner();
        let (tx, rx) = mpsc::channel();
        let count = 8 * CAP;
        pool.spawner()
            .spawn_detached(async move {
                for id in 0..count {
                    let tx = tx.clone();
                    let child = async move { tx.send(id).unwrap() };
                    drop(
                        if id % 2 == 0 {
                            s.spawn_foreground(child)
                        } else {
                            s.spawn_background(child)
                        }
                        .unwrap(),
                    );
                }
            })
            .unwrap();
        let mut ids: Vec<_> = (0..count).map(|_| recv(&rx)).collect();
        ids.sort_unstable();
        assert_eq!(ids, (0..count).collect::<Vec<_>>());
        assert_eq!(
            rx.recv_timeout(WAIT),
            Err(mpsc::RecvTimeoutError::Disconnected)
        );
    }
}

#[test]
fn a_parked_peer_can_steal_from_a_blocked_parent() {
    for foreground in [false, true] {
        let pool = Executor::two_class(2, TwoClassConfig::default()).unwrap();
        wait_for_park(&pool);
        let s = pool.spawner();
        let (tx, rx) = mpsc::channel();
        let (done, release) = mpsc::channel();
        pool.spawner()
            .spawn_detached(async move {
                let parent = thread::current().id();
                let child = async move { tx.send(parent != thread::current().id()).unwrap() };
                drop(
                    if foreground {
                        s.spawn_foreground(child)
                    } else {
                        s.spawn_background(child)
                    }
                    .unwrap(),
                );
                recv(&release);
            })
            .unwrap();
        assert!(recv(&rx));
        done.send(()).unwrap();
    }
}

#[test]
fn recursive_foreground_leaves_turns_for_both_queues() {
    fn chain(s: Spawner, count: Arc<AtomicUsize>, done: mpsc::Sender<()>) {
        let next = s.clone();
        drop(
            s.spawn_foreground(async move {
                if count.fetch_add(1, Relaxed) < 100 {
                    chain(next, count, done);
                } else {
                    done.send(()).unwrap();
                }
            })
            .unwrap(),
        );
    }
    let pool = pool_with_limit(1);
    let s = pool.spawner();
    let (tx, rx) = mpsc::channel();
    let (done, finished) = mpsc::channel();
    pool.spawner()
        .spawn_detached(async move {
            let count = Arc::new(AtomicUsize::new(0));
            let sample = |local| {
                let count = count.clone();
                let tx = tx.clone();
                async move { tx.send((local, count.load(Relaxed))).unwrap() }
            };
            drop(s.spawn_background(sample(true)).unwrap());
            drop(s.spawn(sample(false)).unwrap());
            chain(s, count, done);
        })
        .unwrap();
    let (local, global_delay) = recv(&rx);
    assert!(!local && global_delay > 0 && global_delay < BATCH);
    let (local, local_delay) = recv(&rx);
    assert!(local && local_delay > 0 && local_delay < 2 * BATCH);
    // Keep admission open until the last recursive spawn succeeds.
    recv(&finished);
}

#[test]
fn service_limit_ends_a_turn_before_promotion() {
    for separate_returns in [false, true] {
        for (limit, expected) in [
            (Duration::from_nanos(1), [1, 2, 3]),
            (Duration::from_secs(10), [1, 3, 2]),
        ] {
            let pool = Executor::two_class(
                1,
                TwoClassConfig {
                    short_turn: ShortTurn::Service(limit),
                    short_allowance: Budget::Fixed(Duration::from_secs(30)),
                    separate_returns,
                    ..Default::default()
                },
            )
            .unwrap();
            let s = pool.spawner();
            let (tx, rx) = mpsc::channel();
            pool.spawner()
                .spawn_detached(async move {
                    let child = tx.clone();
                    drop(s.spawn(async move { child.send(2).unwrap() }).unwrap());
                    tx.send(1).unwrap();
                    yield_now().await;
                    tx.send(3).unwrap();
                })
                .unwrap();
            assert_eq!([recv(&rx), recv(&rx), recv(&rx)], expected);
        }
    }
}

#[test]
fn fresh_arrivals_can_bypass_a_return_only_with_separation() {
    for separate_returns in [false, true] {
        let pool = Executor::two_class(
            1,
            TwoClassConfig {
                short_turn: ShortTurn::Polls(1),
                short_allowance: Budget::Fixed(Duration::from_secs(30)),
                separate_returns,
                ..Default::default()
            },
        )
        .unwrap();
        let s = pool.spawner();
        let (tx, rx) = mpsc::channel();
        pool.spawner()
            .spawn_detached(async move {
                let child = tx.clone();
                let nested = s.clone();
                drop(
                    s.spawn_foreground(async move {
                        drop(nested.spawn(async move { child.send(1).unwrap() }).unwrap());
                    })
                    .unwrap(),
                );
                yield_now().await;
                tx.send(2).unwrap();
            })
            .unwrap();
        assert_eq!(
            [recv(&rx), recv(&rx)],
            if separate_returns { [1, 2] } else { [2, 1] }
        );
    }
}

#[test]
fn a_fresh_batch_can_end_the_first_turn_early() {
    let pool = Executor::two_class(
        1,
        TwoClassConfig {
            short_allowance: Budget::Fixed(Duration::from_secs(30)),
            short_turn: ShortTurn::Service(Duration::from_secs(10)),
            separate_returns: true,
            ..Default::default()
        },
    )
    .unwrap();
    let (tx, rx) = mpsc::channel();
    let s = pool.spawner();
    pool.spawner()
        .spawn_detached(async move {
            for _ in 0..REFILL {
                let tx = tx.clone();
                drop(s.spawn(async move { tx.send(1).unwrap() }).unwrap());
            }
            yield_now().await;
            tx.send(2).unwrap();
            yield_now().await;
            tx.send(3).unwrap();
        })
        .unwrap();
    let order: Vec<_> = (0..REFILL + 2).map(|_| recv(&rx)).collect();
    let start = order.iter().position(|&n| n == 2).unwrap();
    assert!(start > 0 && start < BATCH);
    assert_eq!(order[start + 1], 3);
}

#[test]
fn direct_long_stays_long_through_sleep_wake_and_yield() {
    let config = TwoClassConfig {
        // Even the shortest completed poll would cause a Short demotion.
        short_allowance: Budget::Fixed(Duration::from_nanos(1)),
        ..Default::default()
    };
    assert_eq!(
        config.short_turn,
        ShortTurn::Service(Duration::from_micros(500))
    );
    let pool = Executor::two_class(1, config).unwrap();
    let s = pool.spawner();
    let (tx, rx) = mpsc::channel();
    let mut first = true;
    let mut join = std::pin::pin!(
        s.spawn_long(async move {
            poll_fn(move |cx| {
                if std::mem::take(&mut first) {
                    tx.send(cx.waker().clone()).unwrap();
                    Poll::Pending
                } else {
                    Poll::Ready(())
                }
            })
            .await;
            yield_now().await;
            42
        })
        .unwrap()
    );
    let wake = recv(&rx);
    wait_for_park(&pool);
    wake.wake();
    let until = Instant::now() + WAIT;
    loop {
        let stats = pool.tuning().unwrap();
        assert_eq!(stats.demotions, 0);
        if stats.completions == 1 {
            break;
        }
        assert!(Instant::now() < until);
        thread::yield_now();
    }
    assert_eq!(
        join.as_mut().poll(&mut Context::from_waker(Waker::noop())),
        Poll::Ready(Ok(42))
    );
    drop(pool);
    assert!(matches!(s.spawn_long(async {}), Err(Closed)));
}

#[test]
fn nested_long_submission_joins_on_every_policy() {
    for pool in test_pools(1) {
        let (tx, rx) = mpsc::channel();
        let s = pool.spawner();
        pool.spawner()
            .spawn_detached(async move {
                let child = s
                    .spawn_long(async {
                        yield_now().await;
                        42
                    })
                    .unwrap();
                tx.send(child.await).unwrap();
            })
            .unwrap();
        assert_eq!(recv(&rx), Ok(42));
    }
}

#[test]
fn direct_long_backlog_rotates_past_resident_capacity() {
    for workers in [1, 4] {
        let pool = Executor::two_class(
            workers,
            TwoClassConfig {
                long_residency: Budget::Fixed(Duration::from_nanos(1)),
                ..Default::default()
            },
        )
        .unwrap();
        let (tx, rx) = mpsc::channel();
        let s = pool.spawner();
        let count = 2 * workers * CAP + 1;
        for id in 0..count {
            let tx = tx.clone();
            drop(
                s.spawn_long(async move {
                    // Test rotation at equal cost. A host deschedule during
                    // one poll can otherwise put that task milliseconds
                    // ahead of hundreds of sub-microsecond EEVDF peers.
                    task::POLL_SERVICE_NS.set(Some(500));
                    yield_now().await;
                    tx.send(id).unwrap();
                    loop {
                        task::POLL_SERVICE_NS.set(Some(500));
                        yield_now().await;
                    }
                })
                .unwrap(),
            );
        }
        let mut ids: Vec<_> = (0..count).map(|_| recv(&rx)).collect();
        ids.sort_unstable();
        assert_eq!(ids, (0..count).collect::<Vec<_>>());
    }
}
