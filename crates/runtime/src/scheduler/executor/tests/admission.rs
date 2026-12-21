use super::*;

fn executor(turn: ShortTurn, reserve: bool) -> Executor {
    Executor::fair_short_with_admission(
        1,
        FairShortConfig {
            short_capacity: 1,
            short_allowance: Budget::Fixed(Duration::from_secs(60)),
            short_turn: turn,
            ..Default::default()
        },
        ShortAdmission {
            adaptive_turn: true,
            reserve,
        },
    )
    .unwrap()
}

#[test]
fn reservation_can_run_a_child_before_a_full_rank_drains() {
    for reserve in [false, true] {
        let pool = executor(ShortTurn::Polls(1), reserve);
        let s = pool.spawner();
        let (tx, rx) = mpsc::channel();
        pool.spawner()
            .spawn_detached(async move {
                let child = tx.clone();
                s.spawn_detached(async move { child.send(2).unwrap() })
                    .unwrap();
                yield_now().await;
                tx.send(1).unwrap();
            })
            .unwrap();
        assert_eq!(
            [recv(&rx), recv(&rx)],
            if reserve { [2, 1] } else { [1, 2] }
        );
    }
}

#[test]
fn explicit_poll_limit_survives_queue_pressure() {
    let pool = executor(ShortTurn::Polls(3), true);
    let s = pool.spawner();
    let (tx, rx) = mpsc::channel();
    pool.spawner()
        .spawn_detached(async move {
            for _ in 0..2 * REFILL {
                let child = tx.clone();
                s.spawn_detached(async move { child.send(0).unwrap() })
                    .unwrap();
            }
            for n in 1..=4 {
                tx.send(n).unwrap();
                yield_now().await;
            }
        })
        .unwrap();
    let mut events = (0..2 * REFILL + 4).map(|_| recv(&rx));
    assert_eq!(events.by_ref().take(4).collect::<Vec<_>>(), [1, 2, 3, 0]);
    assert_eq!(events.filter(|&n| n == 4).count(), 1);
}

#[test]
fn continuously_runnable_resident_and_deferred_jobs_all_progress() {
    let pool = executor(ShortTurn::Polls(1), true);
    let s = pool.spawner();
    let (tx, rx) = mpsc::channel();
    let count = 4 * REFILL;
    let stop = Arc::new(AtomicBool::new(false));
    let done = stop.clone();
    pool.spawner()
        .spawn_detached(async move {
            for id in 0..count {
                let child = tx.clone();
                s.spawn_detached(async move {
                    for _ in 0..4 {
                        yield_now().await;
                    }
                    child.send(id).unwrap();
                })
                .unwrap();
            }
            for _ in 0..4 {
                yield_now().await;
            }
            tx.send(count).unwrap();
            while !done.load(Relaxed) {
                yield_now().await;
            }
        })
        .unwrap();
    let mut seen = vec![false; count + 1];
    for _ in 0..=count {
        assert!(!std::mem::replace(&mut seen[recv(&rx)], true));
    }
    stop.store(true, Relaxed);
    wait_for_park(&pool);
}

#[test]
fn deferred_job_can_sleep_and_resume_after_the_rank_empties() {
    let pool = executor(ShortTurn::Polls(1), true);
    let s = pool.spawner();
    let (notify, wakers) = mpsc::channel();
    let (tx, rx) = mpsc::channel();
    pool.spawner()
        .spawn_detached(async move {
            s.spawn_detached(async move {
                yield_now().await;
                let mut first = true;
                poll_fn(move |cx| {
                    if std::mem::take(&mut first) {
                        notify.send(cx.waker().clone()).unwrap();
                        Poll::Pending
                    } else {
                        Poll::Ready(())
                    }
                })
                .await;
                tx.send(()).unwrap();
            })
            .unwrap();
            yield_now().await;
        })
        .unwrap();
    let waker = recv(&wakers);
    wait_for_park(&pool);
    waker.wake();
    recv(&rx);
    wait_for_park(&pool);
}
