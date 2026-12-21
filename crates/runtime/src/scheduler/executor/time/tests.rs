use super::*;
use std::{
    pin::pin,
    sync::{
        atomic::AtomicUsize,
        mpsc::{self, Receiver, Sender},
    },
    task::Wake,
};

const WAIT: Duration = Duration::from_secs(5);
const LONG: Duration = Duration::from_secs(3600);

struct Alert(Sender<Instant>);
impl Wake for Alert {
    fn wake(self: Arc<Self>) {
        let _ = self.0.send(Instant::now());
    }
}
fn alert() -> (Waker, Receiver<Instant>) {
    let (tx, rx) = mpsc::channel();
    (Waker::from(Arc::new(Alert(tx))), rx)
}
fn poll(s: &mut Pin<impl std::ops::DerefMut<Target = Sleep>>, w: &Waker) -> Poll<Result> {
    s.as_mut().poll(&mut Context::from_waker(w))
}

#[test]
fn native_tasks_resume_and_reset() {
    let pool = Executor::adaptive_with_timers(4).unwrap();
    let (tx, rx) = mpsc::channel();
    for _ in 0..512 {
        let tx = tx.clone();
        pool.spawner()
            .spawn_detached(async move {
                let mut s = pin!(sleep(LONG));
                std::future::poll_fn(|cx| {
                    assert!(s.as_mut().poll(cx).is_pending());
                    Poll::Ready(())
                })
                .await;
                for _ in 0..2 {
                    let d = Instant::now() + Duration::from_millis(2);
                    s.as_mut().reset(d);
                    s.as_mut().await.unwrap();
                    assert!(Instant::now() >= d);
                }
                tx.send(()).unwrap();
            })
            .unwrap();
    }
    drop(tx);
    for _ in 0..512 {
        rx.recv_timeout(WAIT).unwrap();
    }
}

#[test]
fn rounds_up_at_fifty_microseconds_and_resets_without_early_completion() {
    let pool = Executor::adaptive_with_timers(2).unwrap();
    let service = pool.shared.timers.get().unwrap();
    let origin = service.signal.offset;
    for (ns, tick) in [
        (0, 0),
        (1, 1),
        (49_999, 1),
        (50_000, 1),
        (50_001, 2),
        (100_000, 2),
        (1_000_000, 20),
    ] {
        assert_eq!(service.signal.key(origin + ns), tick);
        assert_eq!(elapsed_ticks(Duration::from_nanos(ns)), ns / 50_000);
    }
    let (tx, rx) = mpsc::channel();
    pool.spawner()
        .spawn_detached(async move {
            let mut timer = pin!(sleep(LONG));
            for delay in [25, 999, 1001, 4097] {
                let deadline = Instant::now() + Duration::from_micros(delay);
                timer.as_mut().reset(deadline);
                timer.as_mut().await.unwrap();
                assert!(Instant::now() >= deadline);
            }
            tx.send(()).unwrap();
        })
        .unwrap();
    rx.recv_timeout(WAIT).unwrap();

    let (w, ready) = alert();
    let deadline = Instant::now() + Duration::from_millis(20);
    let mut timer = pin!(pool.timer_handle().unwrap().sleep_until(deadline));
    if poll(&mut timer, &w).is_pending() {
        assert!(ready.recv_timeout(WAIT).unwrap() >= deadline);
    }
    assert_eq!(poll(&mut timer, &w), Poll::Ready(Ok(())));
    assert!(Instant::now() >= deadline);
}

#[test]
fn external_replaces_waker_and_interrupts_an_earlier_wait() {
    let pool = Executor::adaptive_with_timers(1).unwrap();
    let handle = pool.timer_handle().unwrap();
    let (old, first) = alert();
    let (new, second) = alert();
    let mut far = pin!(handle.sleep(LONG));
    assert!(poll(&mut far, &old).is_pending());
    let d = Instant::now() + Duration::from_millis(40);
    let mut near = pin!(handle.sleep_until(d));
    assert!(poll(&mut near, &old).is_pending());
    assert!(poll(&mut near, &new).is_pending());
    assert!(second.recv_timeout(WAIT).unwrap() >= d);
    assert!(first.try_recv().is_err());
    assert_eq!(poll(&mut near, &new), Poll::Ready(Ok(())));
    drop(pool);
    first.recv_timeout(WAIT).unwrap();
    assert_eq!(poll(&mut far, &old), Poll::Ready(Err(TimerError::Closed)));
    assert_eq!(
        poll(&mut pin!(handle.sleep(LONG)), &old),
        Poll::Ready(Err(TimerError::Closed))
    );
}

#[test]
fn external_cancel_and_expiry_use_the_original_deadline() {
    let pool = Executor::adaptive_with_timers(1).unwrap();
    let (go, hold) = mpsc::channel();
    let (tx, started) = mpsc::channel();
    pool.spawner()
        .spawn_detached(async move {
            tx.send(()).unwrap();
            hold.recv_timeout(WAIT).unwrap();
        })
        .unwrap();
    started.recv_timeout(WAIT).unwrap();
    let handle = pool.timer_handle().unwrap();
    let (old, rx) = alert();
    let mut cancelled = Box::pin(handle.sleep(LONG));
    assert!(poll(&mut cancelled, &old).is_pending());
    drop(cancelled);
    let (w, ready) = alert();
    let mut timer = pin!(handle.sleep(Duration::from_millis(20)));
    assert!(poll(&mut timer, &w).is_pending());
    thread::sleep(Duration::from_millis(25));
    go.send(()).unwrap();
    ready.recv_timeout(WAIT).unwrap();
    assert_eq!(poll(&mut timer, &w), Poll::Ready(Ok(())));
    drop(pool);
    assert!(rx.try_recv().is_err());
}

#[test]
fn shutdown_closes_registration_while_worker_is_blocked() {
    let pool = Executor::adaptive_with_timers(1).unwrap();
    let (go, hold) = mpsc::channel();
    let (tx, started) = mpsc::channel();
    pool.spawner()
        .spawn_detached(async move {
            tx.send(()).unwrap();
            hold.recv_timeout(WAIT).unwrap();
        })
        .unwrap();
    started.recv_timeout(WAIT).unwrap();
    let (w, rx) = alert();
    let mut timer = pin!(pool.timer_handle().unwrap().sleep(LONG));
    assert!(poll(&mut timer, &w).is_pending());
    let pool_ref = Arc::downgrade(&pool.shared);
    let closer = thread::spawn(move || drop(pool));
    let start = Instant::now();
    while pool_ref.upgrade().is_some_and(|pool| !pool.stopped()) {
        assert!(start.elapsed() < WAIT);
        thread::yield_now();
    }
    go.send(()).unwrap();
    closer.join().unwrap();
    rx.recv_timeout(WAIT).unwrap();
    assert_eq!(poll(&mut timer, &w), Poll::Ready(Err(TimerError::Closed)));
}

#[test]
fn peer_can_visit_while_owner_is_blocked() {
    let pool = Executor::adaptive_with_timers(2).unwrap();
    let (w, rx) = alert();
    let (release, hold) = mpsc::channel();
    let (tx, registered) = mpsc::channel();
    pool.spawner()
        .spawn_detached(async move {
            let d = Instant::now() + Duration::from_millis(30);
            let mut timer = pin!(sleep_until(d));
            assert!(poll(&mut timer, &w).is_pending());
            tx.send(d).unwrap();
            hold.recv_timeout(WAIT).unwrap();
            assert_eq!(poll(&mut timer, &w), Poll::Ready(Ok(())));
        })
        .unwrap();
    assert!(rx.recv_timeout(WAIT).unwrap() >= registered.recv_timeout(WAIT).unwrap());
    release.send(()).unwrap();
}

#[test]
fn foreign_batch_compacts_gaps_in_order_and_reuses_all_slots() {
    struct Record(usize, Sender<usize>);
    impl Wake for Record {
        fn wake(self: Arc<Self>) {
            self.1.send(self.0).unwrap();
        }
    }
    let (tx, rx) = mpsc::channel();
    let wakers: Vec<_> = (0..5)
        .map(|i| Waker::from(Arc::new(Record(i, tx.clone()))))
        .collect();
    let mut batch = Batch::new();
    for _ in 0..2 {
        // The second zero is still in the four-target window. After
        // four other distinct targets, the last zero must wake again.
        for i in [0, 1, 1, 2, 3, 0, 4, 4, 0] {
            batch.push(Target::Foreign(wakers[i].clone()));
        }
        batch.flush();
        assert_eq!(rx.try_iter().collect::<Vec<_>>(), [0, 1, 2, 3, 4, 0]);
        assert_eq!(batch.len, 0);
        assert!(batch.items.iter().all(Option::is_none));
    }
}

#[test]
fn shared_targets_are_coalesced_only_in_one_batch() {
    struct Count(AtomicUsize);
    impl Wake for Count {
        fn wake(self: Arc<Self>) {
            self.0.fetch_add(1, Relaxed);
        }
    }
    let c = Arc::new(Count(AtomicUsize::new(0)));
    let mut batch = Batch::new();
    for _ in 0..BATCH {
        batch.push(Target::Foreign(Waker::from(c.clone())));
    }
    batch.flush();
    batch.push(Target::Foreign(Waker::from(c.clone())));
    batch.flush();
    assert_eq!(c.0.load(Relaxed), 2);
}

#[test]
fn cross_pool_handle_binds_to_the_requested_executor() {
    let owner = Executor::adaptive_with_timers(1).unwrap();
    let observer = Executor::adaptive_with_timers(1).unwrap();
    let handle = owner.timer_handle().unwrap();
    let (tx, rx) = mpsc::channel();
    let (ready, started) = mpsc::channel();
    observer
        .spawner()
        .spawn_detached(async move {
            let mut s = pin!(handle.sleep(LONG));
            std::future::poll_fn(|cx| {
                assert!(s.as_mut().poll(cx).is_pending());
                Poll::Ready(())
            })
            .await;
            ready.send(()).unwrap();
            tx.send(s.await).unwrap();
        })
        .unwrap();
    started.recv_timeout(WAIT).unwrap();
    drop(owner);
    assert_eq!(rx.recv_timeout(WAIT).unwrap(), Err(TimerError::Closed));
}

#[test]
fn completed_wait_cannot_complete_a_reset() {
    let pool = Executor::adaptive_with_timers(2).unwrap();
    let (w, rx) = alert();
    let mut s = pin!(pool.timer_handle().unwrap().sleep(Duration::from_millis(5)));
    assert!(poll(&mut s, &w).is_pending());
    rx.recv_timeout(WAIT).unwrap();
    s.as_mut().reset(Instant::now() + LONG);
    assert!(poll(&mut s, &w).is_pending());
    s.as_mut().reset(Instant::now());
    assert_eq!(poll(&mut s, &w), Poll::Ready(Ok(())));
}

#[test]
fn foreign_panic_does_not_discard_the_rest_of_a_batch() {
    struct Panics;
    impl Wake for Panics {
        fn wake(self: Arc<Self>) {
            panic!("test waker");
        }
    }
    let (w, rx) = alert();
    let mut batch = Batch::new();
    batch.push(Target::Foreign(Arc::new(Panics).into()));
    batch.push(Target::Foreign(w));
    batch.flush();
    rx.recv_timeout(WAIT).unwrap();
}

#[test]
fn mixed_deadlines_survive_promotion_and_cancellation() {
    let pool = Executor::adaptive_with_timers(4).unwrap();
    let (tx, rx) = mpsc::channel();
    let start = Instant::now();
    // Adjacent ticks share upper digits, then split during promotion.
    // Repeated resets unlink and reinsert alongside active deadlines.
    for id in 0..2048 {
        let tx = tx.clone();
        pool.spawner()
            .spawn_detached(async move {
                let mut timer = pin!(sleep(LONG));
                for _ in 0..3 {
                    std::future::poll_fn(|cx| {
                        assert!(timer.as_mut().poll(cx).is_pending());
                        Poll::Ready(())
                    })
                    .await;
                    timer.as_mut().reset(Instant::now() + LONG);
                }
                let deadline = start + Duration::from_millis(70 + id % 89);
                timer.as_mut().reset(deadline);
                timer.await.unwrap();
                assert!(Instant::now() >= deadline);
                tx.send(id).unwrap();
            })
            .unwrap();
    }
    drop(tx);
    let mut seen: Vec<_> = (0..2048).map(|_| rx.recv_timeout(WAIT).unwrap()).collect();
    seen.sort_unstable();
    assert!(seen.into_iter().eq(0..2048));
}

#[test]
fn reset_releases_the_waiter_and_reuses_the_same_storage() {
    let pool = Executor::adaptive_with_timers(1).unwrap();
    let (old, old_rx) = alert();
    let mut timer = pin!(pool.timer_handle().unwrap().sleep(LONG));
    assert!(poll(&mut timer, &old).is_pending());
    drop(old);
    let start = Instant::now() + LONG;
    timer.as_mut().reset(start);
    assert!(matches!(
        old_rx.try_recv(),
        Err(mpsc::TryRecvError::Disconnected)
    ));
    let address = std::ptr::from_ref(timer.as_ref().get_ref());
    for i in 1..=1000 {
        timer.as_mut().reset(start + Duration::from_secs(i));
        assert!(poll(&mut timer, Waker::noop()).is_pending());
        assert_eq!(std::ptr::from_ref(timer.as_ref().get_ref()), address);
    }
}

#[test]
fn reset_transfers_only_the_current_workers_wheel() {
    let first = Executor::adaptive_with_timers(1).unwrap();
    let second = Executor::adaptive_with_timers(1).unwrap();
    let other = second.timer_handle().unwrap();
    let (tx, rx) = mpsc::channel();
    first
        .spawner()
        .spawn_detached(async move {
            let mut timer = pin!(sleep(LONG));
            let (w, released) = alert();
            assert!(poll(&mut timer, &w).is_pending());
            drop(w);
            timer.as_mut().reset(Instant::now() + LONG);
            assert!(matches!(
                released.try_recv(),
                Err(mpsc::TryRecvError::Disconnected)
            ));
            // A different service can neither take nor replace the slot.
            let mut foreign = pin!(other.sleep(LONG));
            assert!(poll(&mut foreign, Waker::noop()).is_pending());
            foreign.as_mut().reset(Instant::now() + LONG);
            LOCAL.with(|slot| {
                let local = slot.get().unwrap();
                let spare = local.spare.take().unwrap();
                assert!(Arc::ptr_eq(&spare, local.wheel.get().unwrap()));
                local.spare.set(Some(spare));
            });
            assert!(poll(&mut timer, Waker::noop()).is_pending());
            LOCAL.with(|slot| assert!(slot.get().unwrap().spare.take().is_none()));
            tx.send(()).unwrap();
        })
        .unwrap();
    rx.recv_timeout(WAIT).unwrap();
}

#[test]
fn earlier_reset_wakes_only_the_current_waiter_on_shutdown() {
    let pool = Executor::adaptive_with_timers(1).unwrap();
    let (old, stale) = alert();
    let (new, ready) = alert();
    let mut timer = pin!(pool.timer_handle().unwrap().sleep(LONG + LONG));
    assert!(poll(&mut timer, &old).is_pending());
    timer.as_mut().reset(Instant::now() + LONG);
    assert!(poll(&mut timer, &new).is_pending());
    drop(pool);
    assert!(stale.try_recv().is_err());
    ready.recv_timeout(WAIT).unwrap();
    assert!(ready.try_recv().is_err());
    assert_eq!(
        poll(&mut timer, Waker::noop()),
        Poll::Ready(Err(TimerError::Closed))
    );
}

#[test]
fn unbound_reset_changes_service_when_polled_in_another_pool() {
    let first = Executor::adaptive_with_timers(1).unwrap();
    let second = Executor::adaptive_with_timers(1).unwrap();
    let (tx, rx) = mpsc::channel();
    first
        .spawner()
        .spawn_detached(async move {
            let mut s = Box::pin(sleep(LONG));
            assert!(poll(&mut s, Waker::noop()).is_pending());
            s.as_mut().reset(Instant::now() + LONG + LONG);
            tx.send(s).unwrap();
        })
        .unwrap();
    let mut s = rx.recv_timeout(WAIT).unwrap();
    let (tx, rx) = mpsc::channel();
    second
        .spawner()
        .spawn_detached(async move {
            let (w, ready) = alert();
            assert!(poll(&mut s, &w).is_pending());
            tx.send((s, ready)).unwrap();
        })
        .unwrap();
    let (mut s, ready) = rx.recv_timeout(WAIT).unwrap();
    drop(first);
    assert!(matches!(ready.try_recv(), Err(mpsc::TryRecvError::Empty)));
    drop(second);
    ready.recv_timeout(WAIT).unwrap();
    assert_eq!(
        poll(&mut s, Waker::noop()),
        Poll::Ready(Err(TimerError::Closed))
    );
}

#[test]
fn simultaneous_waits_share_a_deadline() {
    let pool = Executor::adaptive_with_timers(2).unwrap();
    let (tx, rx) = mpsc::channel();
    pool.spawner()
        .spawn_detached(async move {
            let start = Instant::now() + Duration::from_millis(20);
            let mut a = pin!(sleep_until(start));
            let mut b = pin!(sleep_until(start));
            std::future::poll_fn(|cx| {
                let x = a.as_mut().poll(cx);
                let y = b.as_mut().poll(cx);
                if let (Poll::Ready(x), Poll::Ready(y)) = (x, y) {
                    x.unwrap();
                    y.unwrap();
                    Poll::Ready(())
                } else {
                    Poll::Pending
                }
            })
            .await;
            assert!(Instant::now() >= start);
            for _ in 0..4 {
                let d = Instant::now() + Duration::from_micros(100);
                a.as_mut().reset(d);
                a.as_mut().await.unwrap();
                assert!(Instant::now() >= d);
            }
            tx.send(()).unwrap();
        })
        .unwrap();
    rx.recv_timeout(WAIT).unwrap();
}

#[test]
fn external_waits_replace_cancel_and_close() {
    let pool = Executor::adaptive_with_timers(1).unwrap();
    let handle = pool.timer_handle().unwrap();
    let (old, old_rx) = alert();
    let (new, new_rx) = alert();
    let mut timer = pin!(handle.sleep(LONG));
    assert!(
        timer
            .as_mut()
            .poll(&mut Context::from_waker(&old))
            .is_pending()
    );
    drop(old);
    assert!(
        timer
            .as_mut()
            .poll(&mut Context::from_waker(&new))
            .is_pending()
    );
    assert!(matches!(
        old_rx.try_recv(),
        Err(mpsc::TryRecvError::Disconnected)
    ));
    let (cancel, cancelled) = alert();
    let mut other = Box::pin(handle.sleep_until(Instant::now() + LONG));
    assert!(
        other
            .as_mut()
            .poll(&mut Context::from_waker(&cancel))
            .is_pending()
    );
    drop(cancel);
    thread::spawn(move || drop(other)).join().unwrap();
    assert!(matches!(
        cancelled.try_recv(),
        Err(mpsc::TryRecvError::Disconnected)
    ));
    drop(pool);
    new_rx.recv_timeout(WAIT).unwrap();
    let mut cx = Context::from_waker(&new);
    assert_eq!(
        timer.as_mut().poll(&mut cx),
        Poll::Ready(Err(TimerError::Closed))
    );
    timer.as_mut().reset(Instant::now() + LONG);
    assert_eq!(
        timer.as_mut().poll(&mut cx),
        Poll::Ready(Err(TimerError::Closed))
    );
}

#[test]
fn waits_check_overflow_and_service_availability() {
    let mut cx = Context::from_waker(Waker::noop());
    assert_eq!(
        pin!(sleep(Duration::MAX)).poll(&mut cx),
        Poll::Ready(Err(TimerError::OutOfRange))
    );
    assert_eq!(
        pin!(sleep(LONG)).poll(&mut cx),
        Poll::Ready(Err(TimerError::NoDriver))
    );
    assert_eq!(
        pin!(sleep(Duration::ZERO)).poll(&mut cx),
        Poll::Ready(Ok(()))
    );
}

#[test]
fn peer_drains_batches_while_owner_is_blocked() {
    let pool = Executor::adaptive_with_timers(2).unwrap();
    let (w, rx) = alert();
    let (release, blocked) = mpsc::channel();
    let (tx, registered) = mpsc::channel();
    let (done, finished) = mpsc::channel();
    pool.spawner()
        .spawn_detached(async move {
            let deadline = Instant::now() + Duration::from_millis(100);
            let mut timers: Vec<_> = (0..BATCH * 5 + 1)
                .map(|_| Box::pin(sleep_until(deadline)))
                .collect();
            for t in &mut timers {
                assert!(t.as_mut().poll(&mut Context::from_waker(&w)).is_pending());
            }
            tx.send(deadline).unwrap();
            blocked.recv_timeout(WAIT).unwrap();
            for mut t in timers {
                assert_eq!(
                    t.as_mut().poll(&mut Context::from_waker(&w)),
                    Poll::Ready(Ok(()))
                );
            }
            done.send(()).unwrap();
        })
        .unwrap();
    let deadline = registered.recv_timeout(WAIT).unwrap();
    for _ in 0..6 {
        assert!(rx.recv_timeout(WAIT).unwrap() >= deadline);
    }
    release.send(()).unwrap();
    finished.recv_timeout(WAIT).unwrap();
    assert!(rx.try_recv().is_err());
}

#[test]
fn explicit_binding_survives_unpolled_reset_expiry_and_reuse() {
    let pool = Executor::adaptive_with_timers(2).unwrap();
    let handle = pool.timer_handle().unwrap();
    let mut timer = Box::pin(handle.sleep(LONG));
    let (waker, wakes) = alert();
    let deadline = Instant::now() + Duration::from_millis(20);
    timer.as_mut().reset(deadline);
    if poll(&mut timer, &waker).is_pending() {
        assert!(wakes.recv_timeout(WAIT).unwrap() >= deadline);
    }
    assert_eq!(poll(&mut timer, &waker), Poll::Ready(Ok(())));
    timer.as_mut().reset(Instant::now() + LONG);
    let mut timer = thread::spawn(move || {
        assert!(poll(&mut timer, &waker).is_pending());
        timer
    })
    .join()
    .unwrap();
    drop(pool);
    wakes.recv_timeout(WAIT).unwrap();
    assert_eq!(
        poll(&mut timer, Waker::noop()),
        Poll::Ready(Err(TimerError::Closed))
    );
}

#[test]
fn one_batch_routes_consecutive_wakes_across_pools_and_foreign_callbacks() {
    let a = Executor::adaptive_with_timers(1).unwrap();
    let b = Executor::adaptive_with_timers(1).unwrap();
    let mut batch = Batch::new();
    let (done, results) = mpsc::channel();
    let (foreign, called) = alert();
    for (i, pool) in [&a, &a, &b, &b, &b, &a].into_iter().enumerate() {
        if i == 4 {
            batch.push(Target::Foreign(foreign.clone()));
        }
        let owner = Arc::downgrade(&pool.shared);
        let done = done.clone();
        let (tx, rx) = mpsc::channel();
        pool.spawner()
            .spawn_detached(async move {
                let mut first = true;
                std::future::poll_fn(|cx| {
                    if std::mem::take(&mut first) {
                        tx.send(Target::new(cx.waker())).unwrap();
                        Poll::Pending
                    } else {
                        Poll::Ready(())
                    }
                })
                .await;
                done.send(worker_id(&owner.upgrade().unwrap())).unwrap();
            })
            .unwrap();
        let target = rx.recv_timeout(WAIT).unwrap();
        assert!(matches!(target, Target::Native(_)));
        batch.push(target);
    }
    // Each single worker must have finished publishing its idle tasks
    // before the batch runs. No wall-clock deadline determines the order.
    for pool in [&a, &b] {
        let (tx, rx) = mpsc::channel();
        pool.spawner()
            .spawn_detached(async move { tx.send(()).unwrap() })
            .unwrap();
        rx.recv_timeout(WAIT).unwrap();
    }
    batch.flush();
    called.recv_timeout(WAIT).unwrap();
    for _ in 0..6 {
        assert_eq!(results.recv_timeout(WAIT).unwrap(), Some(0));
    }
}
