use super::*;
use std::sync::atomic::AtomicUsize;
use std::{
    sync::mpsc::{self, Receiver},
    task::{Context, Waker},
    time::Instant,
};

const WAIT: Duration = Duration::from_secs(5);

fn test_pools(n: usize) -> impl Iterator<Item = Executor> {
    [Policy::Local, Policy::Fifo, Policy::Eevdf]
        .into_iter()
        .map(move |policy| Executor::new(n, policy).unwrap())
        .chain(std::iter::once_with(move || Executor::adaptive(n).unwrap()))
        .chain([1, 50_000_000].into_iter().map(move |ns| {
            Executor::two_class(
                n,
                TwoClassConfig {
                    short_allowance: Budget::Fixed(Duration::from_nanos(ns)),
                    ..Default::default()
                },
            )
            .unwrap()
        }))
        .chain([1, 50_000_000].into_iter().map(move |ns| {
            Executor::fair_short(
                n,
                FairShortConfig {
                    short_allowance: Budget::Fixed(Duration::from_nanos(ns)),
                    ..Default::default()
                },
            )
            .unwrap()
        }))
        .chain([1, 50_000_000].into_iter().map(move |ns| {
            Executor::fair_short_with_admission(
                n,
                FairShortConfig {
                    short_allowance: Budget::Fixed(Duration::from_nanos(ns)),
                    short_capacity: 2,
                    short_turn: ShortTurn::Polls(1),
                    ..Default::default()
                },
                ShortAdmission {
                    adaptive_turn: true,
                    reserve: true,
                },
            )
            .unwrap()
        }))
        .chain(
            [false, true]
                .into_iter()
                .map(move |demote| exchange::pool(n, 4, demote)),
        )
        .chain(
            [false, true]
                .into_iter()
                .map(move |demote| exchange::clock_pool(n, 4, demote)),
        )
        .chain(std::iter::once_with(move || {
            Executor::three_class_with_short_wait(
                n,
                Default::default(),
                ThreeClassTuning::ALL,
                Default::default(),
                Budget::Fixed(Duration::from_micros(250)),
                Duration::from_millis(10),
            )
            .unwrap()
        }))
        .chain(
            three::ORDERS
                .into_iter()
                .map(move |order| three::pool(n, order)),
        )
}

fn recv<T>(rx: &Receiver<T>) -> T {
    rx.recv_timeout(WAIT).expect("worker made no progress")
}

fn wait_for_park(pool: &Executor) {
    let deadline = Instant::now() + WAIT;
    loop {
        if pool.shared.parking.idle_count() == pool.threads.len() {
            return;
        }
        assert!(Instant::now() < deadline, "workers did not park");
        thread::yield_now();
    }
}

#[test]
fn concurrent_wakes_during_poll_coalesce_and_stale_wakes_are_harmless() {
    for pool in test_pools(4) {
        let (wake, wakers) = mpsc::channel();
        let (release, blocked) = mpsc::channel();
        let polls = Arc::new(AtomicUsize::new(0));
        let count = polls.clone();
        pool.spawner()
            .spawn_detached(poll_fn(move |cx| {
                let n = count.fetch_add(1, Relaxed);
                wake.send(cx.waker().clone()).unwrap();
                if n == 0 {
                    recv(&blocked);
                    Poll::Pending
                } else {
                    Poll::Ready(())
                }
            }))
            .unwrap();
        let w = recv(&wakers);
        thread::scope(|s| {
            for _ in 0..4 {
                s.spawn(|| {
                    for _ in 0..100 {
                        w.wake_by_ref();
                    }
                });
            }
        });
        assert_eq!(polls.load(Relaxed), 1);
        release.send(()).unwrap();
        recv(&wakers).wake();
        wait_for_park(&pool);
        w.wake();
        drop(pool);
        assert_eq!(polls.load(Relaxed), 2);
    }
}

#[test]
fn wake_search_is_bounded_and_resets_after_success() {
    let mut probe = WakeProbe::default();
    for skipped in [0, 1, 3, 7, 15, 31, 31] {
        let mut calls = 0;
        assert_eq!(
            probe.search(|| {
                calls += 1;
                None::<u32>
            }),
            None
        );
        assert_eq!(calls, WAKE_PROBES);
        for _ in 0..skipped {
            assert_eq!(probe.search(|| Some(1)), None);
        }
    }
    assert_eq!(probe.search(|| Some(2)), Some(2));
    assert_eq!(probe.search(|| None::<u32>), None);
    assert_eq!(probe.search(|| Some(3)), Some(3));
}

#[test]
fn repeated_foreign_wakes_can_alternate_with_parking() {
    for pool in test_pools(1) {
        let (tx, rx) = mpsc::channel();
        let mut n = 0;
        pool.spawner()
            .spawn_detached(poll_fn(move |cx| {
                tx.send((n, cx.waker().clone())).unwrap();
                n += 1;
                if n == 129 {
                    Poll::Ready(())
                } else {
                    Poll::Pending
                }
            }))
            .unwrap();
        for expected in 0..128 {
            let (n, waker) = recv(&rx);
            assert_eq!(n, expected);
            // Some wakes can race the poll's return. For others, force
            // the entire bounded search and final registration to finish.
            if n % 16 == 2 {
                wait_for_park(&pool);
            }
            waker.wake();
        }
        assert_eq!(recv(&rx).0, 128);
        wait_for_park(&pool);
    }
}

#[test]
fn wide_slice_survives_external_wake_and_queue_overflow() {
    for pool in test_pools(2) {
        let (tx, rx) = mpsc::channel();
        let mut polls = 0;
        let join = pool
            .spawner()
            .spawn_with_slice(
                Duration::MAX,
                poll_fn(move |cx| {
                    polls += 1;
                    if polls == 3 {
                        tx.send(None).unwrap();
                        return Poll::Ready(());
                    }
                    tx.send(Some(cx.waker().clone())).unwrap();
                    Poll::Pending
                }),
            )
            .unwrap();
        for exhausted in [false, true] {
            let waker = recv(&rx).unwrap();
            wait_for_park(&pool);
            pool.shared.exhausted.store(exhausted, Relaxed);
            waker.wake();
        }
        assert!(recv(&rx).is_none());
        drop(join);
    }
}

#[test]
fn foreign_wake_after_parking_and_ticket_exhaustion() {
    for pool in test_pools(2) {
        let (tx, rx) = mpsc::channel();
        let mut first = true;
        pool.spawner()
            .spawn_detached(poll_fn(move |cx| {
                tx.send(cx.waker().clone()).unwrap();
                if std::mem::take(&mut first) {
                    Poll::Pending
                } else {
                    Poll::Ready(())
                }
            }))
            .unwrap();
        let w = recv(&rx);
        wait_for_park(&pool);
        pool.shared.exhausted.store(true, Relaxed);
        w.wake();
        recv(&rx);
    }
}

#[test]
fn zero_workers_is_invalid_input() {
    assert!(matches!(
        Executor::adaptive(0),
        Err(err) if err.kind() == io::ErrorKind::InvalidInput
    ));
    for policy in [Policy::Local, Policy::Fifo, Policy::Eevdf] {
        assert!(matches!(
            Executor::new(0, policy),
            Err(err) if err.kind() == io::ErrorKind::InvalidInput
        ));
    }
}

#[test]
fn join_yield_and_panic_do_not_lose_the_worker() {
    for pool in test_pools(1) {
        let spawn = pool.spawner();
        let (tx, rx) = mpsc::channel();
        let nested = spawn.clone();
        spawn
            .spawn_detached(async move {
                let bad = nested
                    .spawn(async { panic!("expected poll panic") })
                    .unwrap();
                assert_eq!(bad.await, Err(JoinError));
                let ok = nested
                    .spawn_with_slice(Duration::ZERO, async {
                        yield_now().await;
                        42
                    })
                    .unwrap();
                tx.send(ok.await).unwrap();
            })
            .unwrap();
        assert_eq!(recv(&rx), Ok(42));
    }
}

#[test]
fn shutdown_breaks_self_waker_cycles_and_resolves_join() {
    let pool = Executor::new(2, Policy::Eevdf).unwrap();
    let spawn = pool.spawner();
    let (tx, rx) = mpsc::channel();
    let mut retained = None;
    let mut join = std::pin::pin!(
        spawn
            .spawn(poll_fn(move |cx| {
                let old = retained.replace(cx.waker().clone());
                assert!(old.is_none());
                tx.send(cx.waker().clone()).unwrap();
                Poll::<()>::Pending
            }))
            .unwrap()
    );
    let stale = recv(&rx);
    wait_for_park(&pool);
    drop(pool);
    assert_eq!(spawn.spawn_detached(async {}), Err(Closed));
    assert_eq!(
        join.as_mut().poll(&mut Context::from_waker(Waker::noop())),
        Poll::Ready(Err(JoinError))
    );
    stale.wake();
    assert!(
        rx.recv_timeout(WAIT)
            .is_err_and(|e| e == mpsc::RecvTimeoutError::Disconnected)
    );
}

#[test]
fn workers_can_close_each_others_executors() {
    for count in [2, 3] {
        let mut pools: Vec<_> = (0..count).map(|_| Executor::adaptive(1).unwrap()).collect();
        let spawners: Vec<_> = pools.iter().map(Executor::spawner).collect();
        pools.rotate_left(1);
        let running = Arc::new(std::sync::Barrier::new(count));
        let (tx, rx) = mpsc::channel();
        for (spawn, other) in spawners.iter().zip(pools) {
            let running = running.clone();
            let tx = tx.clone();
            spawn
                .spawn_detached(async move {
                    // All destructors must run inside active polls. Otherwise
                    // shutdown could cancel a neighbor before its first poll.
                    running.wait();
                    drop(other);
                    tx.send(()).unwrap();
                })
                .unwrap();
        }
        drop(tx);
        for _ in 0..count {
            recv(&rx);
        }
        for spawn in spawners {
            assert_eq!(spawn.spawn_detached(async {}), Err(Closed));
        }
    }
}

#[test]
fn executor_can_close_on_its_own_worker() {
    let pool = Executor::new(2, Policy::Eevdf).unwrap();
    let spawn = pool.spawner();
    let (tx, rx) = mpsc::channel();
    spawn
        .spawn_detached(async move {
            drop(pool);
            tx.send(()).unwrap()
        })
        .unwrap();
    recv(&rx);
    assert_eq!(spawn.spawn_detached(async {}), Err(Closed));
}

#[test]
fn staged_ties_preserve_order_and_leave_room_for_a_periodic_probe() {
    for policy in [Policy::Eevdf, Policy::Fifo] {
        let pool = Executor::new(1, policy).unwrap();
        let spawn = pool.spawner();
        let (entered, started) = mpsc::channel();
        let (release, gate) = mpsc::channel();
        spawn
            .spawn_detached(async move {
                entered.send(()).unwrap();
                recv(&gate);
            })
            .unwrap();
        recv(&started);

        // Fill exactly one refill. The shorter request stays in the
        // injector until the periodic check, even with staged ties left.
        let (tx, rx) = mpsc::channel();
        for id in 0..REFILL {
            let tx = tx.clone();
            spawn
                .spawn_detached(async move { tx.send(id).unwrap() })
                .unwrap();
        }
        drop(
            spawn
                .spawn_with_slice(
                    Duration::from_nanos(1),
                    async move { tx.send(REFILL).unwrap() },
                )
                .unwrap(),
        );
        release.send(()).unwrap();
        let actual: Vec<_> = (0..=REFILL).map(|_| recv(&rx)).collect();
        // The gate took the first turn. EEVDF selects the short request
        // on admission. FIFO admits it behind the current private set.
        let mut expected: Vec<_> = (0..REFILL).collect();
        let position = if policy == Policy::Eevdf {
            BATCH - 1
        } else {
            2 * (BATCH - 1)
        };
        expected.insert(position, REFILL);
        assert_eq!(actual, expected, "{policy:?}");
    }
}

#[test]
fn ticket_exhaustion_does_not_strand_older_submissions() {
    for policy in [Policy::Fifo, Policy::Eevdf] {
        for requeue in [false, true] {
            let pool = Executor::new(1, policy).unwrap();
            let spawn = pool.spawner();
            let (started, ready) = mpsc::channel();
            let (release, blocked) = mpsc::channel();
            spawn
                .spawn_detached(async move {
                    started.send(()).unwrap();
                    recv(&blocked);
                    // Exercise both an empty worker and a busy rank.
                    if requeue {
                        yield_now().await;
                    }
                })
                .unwrap();
            recv(&ready);
            let (tx, rx) = mpsc::channel();
            let marker = tx.clone();
            spawn
                .spawn_detached(async move { marker.send(true).unwrap() })
                .unwrap();
            pool.shared.exhausted.store(true, Relaxed);
            // One more task than fits in the rank keeps excess nonempty.
            let polls = Arc::new(AtomicUsize::new(0));
            for _ in 0..=CAP {
                let (polls, tx) = (polls.clone(), tx.clone());
                spawn
                    .spawn_detached(poll_fn(move |cx| {
                        if polls.fetch_add(1, Relaxed) == CAP * BATCH {
                            let _ = tx.send(false);
                        }
                        cx.waker().wake_by_ref();
                        Poll::Pending
                    }))
                    .unwrap();
            }
            release.send(()).unwrap();
            assert!(recv(&rx), "{policy:?}, requeue={requeue}");
        }
    }
}

#[test]
fn ticket_exhaustion_does_not_strand_a_local_refill() {
    for pool in test_pools(2) {
        let spawn = pool.spawner();
        let block = || {
            let (started, ready) = mpsc::channel();
            let (release, blocked) = mpsc::channel();
            spawn
                .spawn_detached(async move {
                    started.send(()).unwrap();
                    recv(&blocked);
                })
                .unwrap();
            (ready, release)
        };
        let (peer, release_peer) = block();
        recv(&peer);
        let (owner, start) = block();
        recv(&owner);
        // The owner refills both packets together. Keep its peer busy
        // so the marker remains local while the first packet runs.
        let (refilled, resume) = block();
        let (tx, rx) = mpsc::channel();
        let marker = tx.clone();
        spawn
            .spawn_detached(async move { marker.send(true).unwrap() })
            .unwrap();
        start.send(()).unwrap();
        recv(&refilled);
        pool.shared.exhausted.store(true, Relaxed);
        for _ in 0..2 * BATCH {
            let tx = tx.clone();
            spawn
                .spawn_detached(async move {
                    let _ = tx.send(false);
                })
                .unwrap();
        }
        resume.send(()).unwrap();
        let progressed = (0..=BATCH).any(|_| recv(&rx));
        release_peer.send(()).unwrap();
        assert!(progressed);
    }
}

fn check_adaptive_fresh_turn(depth: usize, ns: i128, budget: i128) {
    let pool = Executor::adaptive(1).unwrap();
    let s = pool.spawner();
    let (tx, rx) = mpsc::channel();
    let fresh = async move {
        // One worker keeps the Fresh backlog fixed until the first yield.
        for _ in 0..depth {
            s.spawn_detached(async {}).unwrap();
        }
        // Long wins the next dispatch without adding to Fresh depth.
        let other = tx.clone();
        drop(
            s.spawn_long(async move { other.send("long").unwrap() })
                .unwrap(),
        );
        task::POLL_SERVICE_NS.set(Some(ns));
        yield_now().await;
        tx.send("resume").unwrap();
    };
    // A worker that parked before submission may defer Long probes after
    // an empty search. A successful Long dispatch clears that deferral.
    // Publish Fresh from this poll so no empty search can intervene.
    let start = pool.spawner();
    drop(
        pool.spawner()
            .spawn_long(async move {
                start.spawn_detached(fresh).unwrap();
            })
            .unwrap(),
    );
    let expected = if ns < budget {
        ["resume", "long"]
    } else {
        ["long", "resume"]
    };
    assert_eq!(
        [recv(&rx), recv(&rx)],
        expected,
        "depth {depth}, first poll: {ns} ns"
    );
}

#[test]
fn adaptive_fresh_counts_the_first_poll_against_its_own_budget() {
    for ns in [499_000, 500_000, 501_000, 1_249_999, 1_250_000] {
        check_adaptive_fresh_turn(0, ns, 1_250_000);
    }
}

#[test]
fn adaptive_fresh_preserves_the_one_microsecond_floor_under_pressure() {
    // The generic turn limit drops below 1 µs at depth 4,000.
    for ns in [498, 499, 999, 1_000] {
        check_adaptive_fresh_turn(8_000, ns, 1_000);
    }
    check_adaptive_fresh_turn(3_999, 750, 1_000);
    check_adaptive_fresh_turn(4_000, 999, 1_000);
}

#[test]
fn hot_self_wake_does_not_block_new_arrivals() {
    let pool = Executor::new(1, Policy::Eevdf).unwrap();
    let spawn = pool.spawner();
    let (start, ready) = mpsc::channel();
    let (tx, rx) = mpsc::channel();
    let mut first = true;
    spawn
        .spawn_detached(poll_fn(move |cx| {
            if std::mem::take(&mut first) {
                start.send(()).unwrap()
            }
            cx.waker().wake_by_ref();
            Poll::Pending
        }))
        .unwrap();
    recv(&ready);
    spawn
        .spawn_detached(async move { tx.send(()).unwrap() })
        .unwrap();
    recv(&rx);
}

#[test]
fn multiple_workers_and_overflow_preserve_every_continuation() {
    for n in [1, 4] {
        for pool in test_pools(n) {
            let spawn = pool.spawner();
            let (tx, rx) = mpsc::channel();
            let mut done = [false; CAP * 5];
            for id in 0..done.len() {
                let tx = tx.clone();
                spawn
                    .spawn_detached(async move {
                        for _ in 0..40 {
                            yield_now().await
                        }
                        tx.send(id).unwrap()
                    })
                    .unwrap();
            }
            drop(tx);
            for _ in 0..done.len() {
                assert!(!std::mem::replace(&mut done[recv(&rx)], true));
            }
            wait_for_park(&pool);
            assert!(pool.shared.live.len() == 0);
        }
    }
}

#[test]
fn idle_peer_can_steal_from_a_busy_private_set() {
    check_steal(Executor::new(2, Policy::Eevdf).unwrap());
    check_steal(
        Executor::fair_short(
            2,
            FairShortConfig {
                short_allowance: Budget::Fixed(Duration::from_secs(30)),
                short_turn: ShortTurn::Polls(1),
                ..Default::default()
            },
        )
        .unwrap(),
    );
}

fn check_steal(pool: Executor) {
    let spawn = pool.spawner();
    // Occupy both workers until exactly one can claim the entire batch.
    let (tx, rx) = mpsc::channel();
    for _ in 0..2 {
        let tx = tx.clone();
        spawn
            .spawn_detached(async move {
                let (release, blocked) = mpsc::channel();
                tx.send((thread::current().id(), release)).unwrap();
                recv(&blocked);
            })
            .unwrap();
    }
    let (owner, start) = recv(&rx);
    let (peer, release) = recv(&rx);
    let (seen, ids) = mpsc::channel();
    let (stolen, ready) = mpsc::channel();
    for i in 0..BATCH {
        let (seen, stolen) = (seen.clone(), stolen.clone());
        let mut first = true;
        spawn
            .spawn_detached(poll_fn(move |cx| {
                if std::mem::take(&mut first) {
                    seen.send((i, thread::current().id())).unwrap();
                }
                if thread::current().id() == peer {
                    stolen.send(i).unwrap();
                    Poll::Ready(())
                } else {
                    cx.waker().wake_by_ref();
                    Poll::Pending
                }
            }))
            .unwrap();
    }
    start.send(()).unwrap();
    for _ in 0..BATCH {
        assert_eq!(recv(&ids).1, owner);
    }
    release.send(()).unwrap();
    assert!(recv(&ready) < BATCH);
    // More stolen tasks may report before shutdown. Keep ready alive
    // until the last worker has returned from its poll.
    drop(pool);
}

#[test]
fn unclaimed_offers_do_not_skip_the_same_fifo_task_forever() {
    let pool = Executor::new(2, Policy::Fifo).unwrap();
    let spawn = pool.spawner();
    let (tx, rx) = mpsc::channel();
    // One worker remains busy while the other repeatedly reclaims its
    // own offers. Seven tasks line up with the rotation interval.
    let block = || {
        let tx = tx.clone();
        spawn
            .spawn_detached(async move {
                let (release, blocked) = mpsc::channel();
                tx.send(release).unwrap();
                recv(&blocked);
            })
            .unwrap();
        recv(&rx)
    };
    let busy = block();
    let start = block();
    let (done, result) = mpsc::channel();
    let ticks = Arc::new(AtomicUsize::new(0));
    let seen = Arc::new(AtomicUsize::new(0));
    for id in 0..7 {
        let (done, ticks, seen) = (done.clone(), ticks.clone(), seen.clone());
        spawn
            .spawn_detached(poll_fn(move |cx| {
                seen.fetch_or(1 << id, Relaxed);
                if ticks.fetch_add(1, Relaxed) == 255 {
                    done.send(seen.load(Relaxed)).unwrap();
                }
                cx.waker().wake_by_ref();
                Poll::Pending
            }))
            .unwrap();
    }
    start.send(()).unwrap();
    let mask = recv(&result);
    busy.send(()).unwrap();
    assert_eq!(mask, 0b1111111);
}

#[test]
fn queued_work_is_owned_until_shutdown_without_registration() {
    let pool = Executor::new(1, Policy::Eevdf).unwrap();
    let spawner = pool.spawner();
    let (started, ready) = mpsc::channel();
    let (release, hold) = mpsc::channel();
    spawner
        .spawn_detached(async move {
            started.send(()).unwrap();
            recv(&hold);
        })
        .unwrap();
    recv(&ready);
    let joins: Vec<_> = (0..600)
        .map(|_| spawner.spawn(async { 1 }).unwrap())
        .collect();
    assert!(pool.shared.live.len() == 0);
    let closed = Arc::downgrade(&pool.shared);
    let shutdown = thread::spawn(move || drop(pool));
    let until = Instant::now() + WAIT;
    while !closed.upgrade().unwrap().stopped() {
        assert!(Instant::now() < until);
        thread::yield_now();
    }
    release.send(()).unwrap();
    shutdown.join().unwrap();
    assert!(closed.upgrade().is_none());
    for mut join in joins {
        assert_eq!(
            std::pin::Pin::new(&mut join).poll(&mut Context::from_waker(Waker::noop())),
            Poll::Ready(Err(JoinError))
        );
    }
}

#[test]
fn retained_first_poll_waker_cannot_target_another_future() {
    let pool = Executor::new(1, Policy::Eevdf).unwrap();
    let spawner = pool.spawner();
    let (tx, rx) = mpsc::channel();
    spawner
        .spawn_detached(poll_fn(move |cx| {
            tx.send(cx.waker().clone()).unwrap();
            Poll::Ready(())
        }))
        .unwrap();
    let stale = recv(&rx);
    let (tx, rx) = mpsc::channel();
    spawner
        .spawn_detached(poll_fn(move |cx| {
            tx.send(cx.waker().clone()).unwrap();
            Poll::Pending
        }))
        .unwrap();
    let current = recv(&rx);
    assert!(!stale.will_wake(&current));
    wait_for_park(&pool);
    stale.wake();
    let (tx, barrier) = mpsc::channel();
    spawner
        .spawn_detached(async move { tx.send(()).unwrap() })
        .unwrap();
    recv(&barrier);
    wait_for_park(&pool);
    assert!(rx.try_recv().is_err());
    current.wake();
    recv(&rx);
}

#[test]
fn repeated_idle_bursts_wake_every_worker() {
    let pool = Executor::new(4, Policy::Eevdf).unwrap();
    let spawner = pool.spawner();
    for _ in 0..32 {
        wait_for_park(&pool);
        let (tx, rx) = mpsc::channel();
        for _ in 0..4 {
            let tx = tx.clone();
            spawner
                .spawn_detached(async move {
                    let (release, hold) = mpsc::channel();
                    tx.send(release).unwrap();
                    recv(&hold);
                })
                .unwrap();
        }
        let releases: Vec<_> = (0..4).map(|_| recv(&rx)).collect();
        for release in releases {
            release.send(()).unwrap();
        }
    }
}

#[test]
fn busy_worker_with_one_continuation_can_help_a_busier_peer() {
    let pool = Executor::new(2, Policy::Eevdf).unwrap();
    let spawner = pool.spawner();
    let (gate, gates) = mpsc::channel();
    let (helped, assistance) = mpsc::channel();
    for _ in 0..2 {
        let gate = gate.clone();
        let mut first = true;
        spawner
            .spawn_detached(poll_fn(move |cx| {
                if std::mem::take(&mut first) {
                    let (release, held) = mpsc::channel();
                    gate.send((thread::current().id(), release)).unwrap();
                    recv(&held);
                }
                cx.waker().wake_by_ref();
                Poll::Pending
            }))
            .unwrap();
    }
    let (helper, resume) = recv(&gates);
    let (_, load) = recv(&gates);
    let (seen, started) = mpsc::channel();
    for _ in 0..BATCH {
        let (seen, helped) = (seen.clone(), helped.clone());
        let mut first = true;
        spawner
            .spawn_detached(poll_fn(move |cx| {
                if std::mem::take(&mut first) {
                    seen.send(()).unwrap();
                }
                if thread::current().id() == helper {
                    let _ = helped.send(());
                    return Poll::Ready(());
                }
                cx.waker().wake_by_ref();
                Poll::Pending
            }))
            .unwrap();
    }
    // The first worker stays in its initial poll until the other worker
    // has admitted all new tasks. Both workers now have local work forever.
    load.send(()).unwrap();
    for _ in 0..BATCH {
        recv(&started);
    }
    resume.send(()).unwrap();
    recv(&assistance);
}

#[test]
fn rotating_search_visits_every_injector_even_with_a_busy_home() {
    for n in 1..=INJECTORS {
        let ids = (0..n).collect::<Vec<_>>();
        for home in 0..n {
            let mut sources = Sources { home, searches: 0 };
            let mut first = vec![0; n];
            for _ in 0..BATCH * n {
                let mut order = sources.order(&ids).copied().collect::<Vec<_>>();
                first[order[0]] += 1;
                order.sort_unstable();
                assert_eq!(order, ids);
            }
            assert!(first.into_iter().all(|times| times >= 1));
        }
    }
}

#[test]
fn shared_spawner_wakes_parked_workers_from_multiple_threads() {
    check_concurrent_arrivals(Executor::new(INJECTORS, Policy::Eevdf).unwrap());
}

#[test]
fn delegated_search_handles_concurrent_arrivals() {
    check_concurrent_arrivals(Executor::adaptive_with_timers(INJECTORS).unwrap());
}

#[test]
fn running_poll_does_not_cover_a_registered_search() {
    let pool = Executor::adaptive_with_timers(4).unwrap();
    let (started, ready) = mpsc::channel();
    let mut gates = Vec::new();
    for _ in 0..3 {
        let (release, gate) = mpsc::channel::<()>();
        gates.push(release);
        let started = started.clone();
        pool.spawner()
            .spawn_detached(async move {
                started.send(()).unwrap();
                let _ = gate.recv_timeout(WAIT * 2);
            })
            .unwrap();
        recv(&ready);
    }
    let (done, completions) = mpsc::channel();
    for round in 0..32 {
        let done = done.clone();
        pool.spawner()
            .spawn_detached(async move {
                time::sleep(Duration::from_micros(64)).await.unwrap();
                done.send(round).unwrap();
            })
            .unwrap();
        assert_eq!(recv(&completions), round);
    }
    drop(gates);
    wait_for_park(&pool);
}

fn check_concurrent_arrivals(pool: Executor) {
    let spawner = pool.spawner();
    let (finished, results) = mpsc::channel();
    let mut releases = Vec::new();
    thread::scope(|scope| {
        for id in 0..SUBMITTERS {
            let (release, ready) = mpsc::channel();
            releases.push(release);
            let spawner = &spawner;
            let finished = finished.clone();
            scope.spawn(move || {
                for round in 0..16 {
                    recv(&ready);
                    let finished = finished.clone();
                    spawner
                        .spawn_detached(async move {
                            finished.send((round, id)).unwrap();
                        })
                        .unwrap();
                }
            });
        }
        for round in 0..16 {
            wait_for_park(&pool);
            for release in &releases {
                release.send(()).unwrap();
            }
            let mut seen = [false; SUBMITTERS];
            for _ in 0..SUBMITTERS {
                let (r, id) = recv(&results);
                assert_eq!(r, round);
                assert!(!std::mem::replace(&mut seen[id], true));
            }
        }
    });
}

#[test]
fn retained_spawners_release_every_injector_on_shutdown() {
    let pool = Executor::new(INJECTORS, Policy::Eevdf).unwrap();
    let spawn = pool.spawner();
    let (started, ready) = mpsc::channel();
    let mut gates = Vec::new();
    for _ in 0..INJECTORS {
        let (release, hold) = mpsc::channel();
        gates.push(release);
        let started = started.clone();
        spawn
            .spawn_detached(async move {
                started.send(()).unwrap();
                recv(&hold);
            })
            .unwrap();
        recv(&ready);
    }
    let (drops, dropped) = mpsc::channel::<()>();
    for slot in spawn.0.iter() {
        let submitter = slot.upgrade().unwrap();
        let drops = drops.clone();
        let handle = spawn.clone();
        // A queued future can itself own a spawner.
        let work = Work::detached(async move { drop((handle, drops)) });
        submitter
            .pool
            .publish_on(submitter.queue, Packet::Fresh(Runnable::new(work), SLICE));
    }
    drop(drops);
    let closed = Arc::downgrade(&pool.shared);
    let shutdown = thread::spawn(move || drop(pool));
    let until = Instant::now() + WAIT;
    while !closed.upgrade().unwrap().stopped() {
        assert!(Instant::now() < until);
        thread::yield_now();
    }
    for gate in gates {
        gate.send(()).unwrap();
    }
    shutdown.join().unwrap();
    assert!(closed.upgrade().is_none());
    assert!(spawn.0.iter().all(|slot| slot.upgrade().is_none()));
    assert_eq!(
        dropped.recv_timeout(WAIT),
        Err(mpsc::RecvTimeoutError::Disconnected)
    );
}

#[test]
fn racing_ticket_and_registration_cannot_both_miss() {
    use std::sync::Barrier;

    let parking = Parking::new(1);
    let queue = GlobalQueue::with_block_size(8).unwrap();
    let rendezvous = Barrier::new(2);
    // There is one ticket and one consumer in each round. Do not use
    // a timeout to infer a missed wake. Once the publisher has finished,
    // an empty final check must have a corresponding cleared idle bit.
    thread::scope(|scope| {
        scope.spawn(|| {
            for id in 0..64 {
                rendezvous.wait();
                queue.push(id);
                parking.signal_after_ticket();
                rendezvous.wait();
            }
        });
        parking.attach(0);
        let mut ok = true;
        for id in 0..64 {
            rendezvous.wait();
            parking.register(0);
            let item = queue.pop();
            rendezvous.wait();
            ok &= item.is_some() || !parking.has_idle();
            ok &= item.or_else(|| queue.pop()) == Some(id);
            parking.withdraw(0);
        }
        assert!(ok);
    });
}

#[test]
fn stale_single_source_hint_cannot_hide_work_from_a_busy_worker() {
    let pool = Executor::new(2, Policy::Eevdf).unwrap();
    let spawn = pool.spawner();
    let (started, ready) = mpsc::channel();
    let (release, hold) = mpsc::channel();
    spawn
        .spawn_detached(async move {
            started.send(()).unwrap();
            recv(&hold);
        })
        .unwrap();
    recv(&ready);

    let polls = Arc::new(AtomicUsize::new(0));
    let count = polls.clone();
    let (started, ready) = mpsc::channel();
    let (resume, paused) = mpsc::channel();
    spawn
        .spawn_detached(poll_fn(move |cx| {
            let n = count.fetch_add(1, Relaxed);
            if n == 0 {
                started.send(()).unwrap();
                recv(&paused);
            }
            if n == 8 * BATCH {
                return Poll::Ready(());
            }
            cx.waker().wake_by_ref();
            Poll::Pending
        }))
        .unwrap();
    recv(&ready);

    let (tx, rx) = mpsc::channel();
    let work = Work::detached(async move {
        tx.send(polls.load(Relaxed)).unwrap();
    });
    pool.shared
        .publish_on(1, Packet::Fresh(Runnable::new(work), SLICE));
    // Simulate an indefinitely stale load that points only at queue 0.
    pool.shared.used.store(1, Relaxed);
    resume.send(()).unwrap();
    let observed = recv(&rx);
    release.send(()).unwrap();
    // The full probe admits the task at BATCH. If the running task
    // wins selection, the newcomer is offered to the blocked peer and
    // reclaimed at the halfway check on the next rotation.
    assert!(observed <= BATCH + BATCH / 2, "ran after {observed} polls");
}

#[test]
fn sleeping_short_task_observes_recalibration_on_resume() {
    let pool = Executor::two_class(
        1,
        TwoClassConfig {
            short_allowance: Budget::Auto {
                initial: Duration::from_secs(2),
                min: Duration::from_micros(1),
                max: Duration::from_secs(2),
            },
            samples: 1,
            ..Default::default()
        },
    )
    .unwrap();
    let (tx, rx) = mpsc::channel();
    pool.spawner()
        .spawn_detached(poll_fn(move |cx| {
            let start = Instant::now();
            while start.elapsed() < Duration::from_millis(2) {
                std::hint::spin_loop();
            }
            tx.send(cx.waker().clone()).unwrap();
            Poll::Pending
        }))
        .unwrap();
    let wake = recv(&rx);
    // A tiny completion on the same worker calibrates the pool while
    // the first task sleeps. No additional service is charged for sleep.
    pool.spawner().spawn_detached(async {}).unwrap();
    let deadline = Instant::now() + WAIT;
    while pool.tuning().unwrap().completions == 0 {
        assert!(Instant::now() < deadline);
        thread::yield_now();
    }
    let s = pool.tuning().unwrap();
    assert_eq!(s.demotions, 0);
    assert!(s.short_allowance < Duration::from_millis(2));
    wake.wake();
    let _wake = recv(&rx);
    // Wait for the second poll's counters to be flushed on this worker.
    pool.spawner().spawn_detached(async {}).unwrap();
    while pool.tuning().unwrap().completions < 2 {
        assert!(Instant::now() < deadline);
        thread::yield_now();
    }
    assert_eq!(pool.tuning().unwrap().demotions, 1);
}

#[test]
fn learning_preserves_lifetime_after_demotion_and_external_wake() {
    let config = TwoClassConfig {
        short_allowance: Budget::Auto {
            initial: Duration::from_nanos(1),
            min: Duration::from_nanos(1),
            max: Duration::from_millis(4),
        },
        samples: 1,
        ..Default::default()
    };
    let pool = Executor::two_class(1, config).unwrap();
    let (tx, rx) = mpsc::channel();
    let mut first = true;
    pool.spawner()
        .spawn_detached(poll_fn(move |cx| {
            // Use a lower bound, allowing preemption and slow test machines.
            let start = Instant::now();
            while start.elapsed() < Duration::from_micros(600) {
                std::hint::spin_loop()
            }
            if std::mem::take(&mut first) {
                tx.send(Some(cx.waker().clone())).unwrap();
                Poll::Pending
            } else {
                tx.send(None).unwrap();
                Poll::Ready(())
            }
        }))
        .unwrap();
    let wake = recv(&rx).unwrap();
    wait_for_park(&pool);
    wake.wake();
    assert!(recv(&rx).is_none());
    let deadline = Instant::now() + WAIT;
    loop {
        let s = pool.tuning().unwrap();
        if s.completions == 1 {
            assert_eq!((s.demotions, s.recalibrations, s.reached[20]), (1, 1, 1));
            assert!(s.short_allowance > Duration::from_millis(1));
            break;
        }
        assert!(Instant::now() < deadline);
        thread::yield_now();
    }
}

#[test]
fn every_waiting_id_can_replace_a_resident() {
    for workers in [1, 4] {
        let count = workers * CAP * 2 + 1;
        let pool = Executor::two_class(
            workers,
            TwoClassConfig {
                short_allowance: Budget::Fixed(Duration::from_nanos(1)),
                long_residency: Budget::Fixed(Duration::from_micros(16)),
                ..Default::default()
            },
        )
        .unwrap();
        let (tx, rx) = mpsc::channel();
        for id in 0..count {
            let tx = tx.clone();
            let mut polls = 0;
            pool.spawner()
                .spawn_detached(poll_fn(move |cx| {
                    polls += 1;
                    if polls == 2 {
                        tx.send(id).unwrap();
                    }
                    cx.waker().wake_by_ref();
                    Poll::Pending
                }))
                .unwrap();
        }
        let mut seen = vec![false; count];
        for _ in 0..count {
            assert!(!std::mem::replace(&mut seen[recv(&rx)], true));
        }
    }
}

mod admission;
mod exchange;
mod fair;
mod placement;
mod three;

// Force every task through the registry before publishing the burst.
// All roots must be removed even without another submission.
#[test]
fn timer_workers_release_all_suspended_roots_before_parking() {
    let pool = Executor::adaptive_with_timers(1).unwrap();
    let (ready, waiting) = mpsc::channel();
    let (done, finished) = mpsc::channel();
    const N: usize = 1031;
    for i in 0..N {
        let ready = ready.clone();
        let done = done.clone();
        pool.spawner()
            .spawn_detached(async move {
                let mut first = true;
                poll_fn(|cx| {
                    if std::mem::take(&mut first) {
                        ready.send(cx.waker().clone()).unwrap();
                        Poll::Pending
                    } else {
                        Poll::Ready(())
                    }
                })
                .await;
                done.send(i).unwrap();
            })
            .unwrap();
    }
    let wakes: Vec<_> = (0..N).map(|_| recv(&waiting)).collect();
    wait_for_park(&pool);
    let live = || pool.shared.live.len();
    assert_eq!(live(), N);
    for w in wakes {
        w.wake();
    }
    let mut seen = vec![false; N];
    for _ in 0..N {
        assert!(!std::mem::replace(&mut seen[recv(&finished)], true));
    }
    wait_for_park(&pool);
    assert_eq!(live(), 0);
}
#[test]
fn registry_holds_detached_pending_without_a_waker() {
    let pool = Executor::adaptive_with_timers(2).unwrap();
    let (started, rx) = mpsc::channel();
    let (held, dropped) = mpsc::channel::<()>();
    pool.spawner()
        .spawn_detached(async move {
            started.send(()).unwrap();
            std::future::pending::<()>().await;
            drop(held);
        })
        .unwrap();
    recv(&rx);
    wait_for_park(&pool);
    assert_eq!(dropped.try_recv(), Err(mpsc::TryRecvError::Empty));
    drop(pool);
    assert_eq!(dropped.try_recv(), Err(mpsc::TryRecvError::Disconnected));
}

#[test]
fn registry_survives_cross_worker_close_and_stale_wakes() {
    use std::sync::atomic::Ordering::SeqCst;
    struct Count(Arc<AtomicUsize>);
    impl Drop for Count {
        fn drop(&mut self) {
            self.0.fetch_add(1, SeqCst);
        }
    }
    const N: usize = 4099;
    for _ in 0..4 {
        let pool = Executor::adaptive_with_timers(4).unwrap();
        let count = Arc::new(AtomicUsize::new(0));
        let (tx, rx) = mpsc::channel();
        for _ in 0..N {
            let guard = Count(count.clone());
            let tx = tx.clone();
            pool.spawner()
                .spawn_detached(async move {
                    let mut first = true;
                    poll_fn(|cx| {
                        if std::mem::take(&mut first) {
                            tx.send(cx.waker().clone()).unwrap();
                            Poll::Pending
                        } else {
                            Poll::Ready(())
                        }
                    })
                    .await;
                    drop(guard);
                })
                .unwrap();
        }
        let wakers: Vec<_> = (0..N).map(|_| recv(&rx)).collect();
        let (done, rx) = mpsc::channel();
        let spawn = pool.spawner();
        for w in wakers.iter().step_by(2) {
            w.wake_by_ref();
        }
        spawn
            .spawn_detached(async move {
                drop(pool);
                done.send(()).unwrap();
            })
            .unwrap();
        for w in wakers.iter().rev() {
            w.wake_by_ref();
        }
        recv(&rx);
        let until = Instant::now() + WAIT;
        while count.load(SeqCst) != N {
            assert!(Instant::now() < until);
            thread::yield_now();
        }
        for w in wakers {
            w.wake();
        }
        assert_eq!(count.load(SeqCst), N);
    }
}

#[test]
fn registry_keeps_pending_roots_across_retirement_waves() {
    // Each wave repopulates the same chain on one lane.
    // Keep exactly one unwakeable task per wave until shutdown.
    let pool = Executor::adaptive_with_timers(1).unwrap();
    let (tx, rx) = mpsc::channel();
    let (done, finished) = mpsc::channel();
    let (held, dropped) = mpsc::channel::<()>();
    const N: usize = 128 * 65;
    for wave in 1..=3 {
        let guard = held.clone();
        let (first, started) = mpsc::channel();
        pool.spawner()
            .spawn_detached(async move {
                first.send(()).unwrap();
                std::future::pending::<()>().await;
                drop(guard);
            })
            .unwrap();
        recv(&started);
        for _ in 0..N {
            let tx = tx.clone();
            let done = done.clone();
            pool.spawner()
                .spawn_detached(async move {
                    let mut first = true;
                    poll_fn(|cx| {
                        if std::mem::take(&mut first) {
                            tx.send(cx.waker().clone()).unwrap();
                            Poll::Pending
                        } else {
                            Poll::Ready(())
                        }
                    })
                    .await;
                    done.send(()).unwrap();
                })
                .unwrap();
        }
        let mut wakes: Vec<_> = (0..N).map(|_| recv(&rx)).collect();
        wait_for_park(&pool);
        assert_eq!(pool.shared.live.len(), N + wave);
        // Alternate interior, head and tail removals.
        while !wakes.is_empty() {
            let index = wakes.len() / 2;
            wakes.swap_remove(index).wake();
        }
        for _ in 0..N {
            recv(&finished);
        }
        wait_for_park(&pool);
        assert_eq!(pool.shared.live.len(), wave);
    }
    drop(held);
    assert_eq!(dropped.try_recv(), Err(mpsc::TryRecvError::Empty));
    drop(pool);
    assert_eq!(dropped.try_recv(), Err(mpsc::TryRecvError::Disconnected));
}
#[test]
fn registry_mixed_alignment_retirement_and_shutdown() {
    #[repr(align(1024))]
    struct Aligned(Arc<AtomicUsize>);
    impl Drop for Aligned {
        fn drop(&mut self) {
            self.0.fetch_add(1, Relaxed);
        }
    }
    async fn wait<const N: usize>(guard: Aligned, signal: mpsc::Sender<Waker>) -> usize {
        let mut first = true;
        poll_fn(|cx| {
            if std::mem::take(&mut first) {
                signal.send(cx.waker().clone()).unwrap();
                Poll::Pending
            } else {
                Poll::Ready(())
            }
        })
        .await;
        drop(guard);
        N
    }
    let pool = Executor::adaptive_with_timers(4).unwrap();
    let drops = Arc::new(AtomicUsize::new(0));
    let (tx, rx) = mpsc::channel();
    let mut joins = Vec::new();
    for i in 0..1024 {
        let guard = Aligned(drops.clone());
        let handle = match i % 4 {
            0 => pool.spawner().spawn(wait::<0>(guard, tx.clone())),
            1 => pool.spawner().spawn(wait::<1>(guard, tx.clone())),
            2 => pool.spawner().spawn(wait::<2>(guard, tx.clone())),
            _ => pool.spawner().spawn(wait::<3>(guard, tx.clone())),
        };
        joins.push(handle.unwrap());
    }
    let wakes: Vec<_> = (0..joins.len()).map(|_| recv(&rx)).collect();
    wait_for_park(&pool);
    assert_eq!(pool.shared.live.len(), joins.len());
    for w in wakes.iter().step_by(2) {
        w.wake_by_ref();
    }
    let until = Instant::now() + WAIT;
    while drops.load(Relaxed) < 512 {
        assert!(Instant::now() < until);
        thread::yield_now();
    }
    wait_for_park(&pool);
    assert_eq!(pool.shared.live.len(), 512);
    drop(pool);
    for w in wakes {
        w.wake();
    }
    let mut finished = 0;
    for (i, mut join) in joins.into_iter().enumerate() {
        match std::pin::Pin::new(&mut join).poll(&mut Context::from_waker(Waker::noop())) {
            Poll::Ready(Ok(n)) => {
                assert_eq!(n, i % 4);
                finished += 1;
            }
            Poll::Ready(Err(JoinError)) => {}
            Poll::Pending => panic!("unresolved join after shutdown"),
        }
    }
    assert_eq!(finished, 512);
    assert_eq!(drops.load(Relaxed), 1024);
}
