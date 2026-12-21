use super::*;
use std::{pin::pin, task::Wake};

fn wheel() -> Arc<Wheel> {
    Arc::new(Wheel::new(
        Arc::new(Signal {
            pool: Weak::new(),
            origin: epoch(),
            offset: 0,
            thread: OnceLock::new(),
            closed: AtomicBool::new(false),
        }),
        0,
    ))
}

fn arm(timer: Pin<&mut Sleep>, wheel: &Arc<Wheel>, key: u64) {
    assert!(
        timer
            .register(
                wheel.clone(),
                0,
                key,
                Target::Foreign(Waker::noop().clone())
            )
            .is_pending()
    );
}

fn only_due(w: &Wheel, now: u64) -> usize {
    let due = w.scan(now);
    assert_eq!(due.iter().map(|mask| mask.count_ones()).sum::<u32>(), 1);
    let level = due.iter().position(|mask| *mask != 0).unwrap();
    level * 64 + due[level].trailing_zeros() as usize
}

fn flip(w: &Wheel) -> usize {
    only_due(w, u64::MAX - 1)
}

#[test]
fn unlink_during_drain_keeps_both_lists_consistent() {
    let w = wheel();
    let deadline = Instant::now() + Duration::from_secs(3600);
    let mut a = pin!(sleep_until(deadline));
    let mut b = pin!(sleep_until(deadline));
    let mut c = pin!(sleep_until(deadline));
    let mut d = pin!(sleep_until(deadline));
    arm(a.as_mut(), &w, 3_600_000);
    arm(b.as_mut(), &w, 3_600_000);
    arm(c.as_mut(), &w, 3_600_000);
    let i = flip(&w);
    arm(d.as_mut(), &w, 3_600_000);
    b.as_mut().reset(deadline);
    a.as_mut().reset(deadline);
    let mut targets = Batch::new();
    // The surviving timer is promoted, possibly into the same bucket.
    assert!(!w.claim(i, 1, &mut targets).0);
    assert!(targets.len == 0);
    assert_eq!(flip(&w), i);
    d.as_mut().reset(deadline);
    c.as_mut().reset(deadline);
    assert!(!w.claim(i, 1, &mut targets).0);
    assert!(targets.len == 0);
    assert!(
        w.lock()
            .slots
            .iter()
            .all(|b| b.lists.iter().all(|l| l.head.is_none() && l.tail.is_none()))
    );
}

#[test]
fn expiry_races_drop_and_reset_without_retaining_borrowed_nodes() {
    let w = wheel();
    for _ in 0..if cfg!(miri) { 2 } else { 100 } {
        let mut a = pin!(sleep(Duration::from_secs(3600)));
        let mut b = Box::pin(sleep(Duration::from_secs(3600)));
        arm(a.as_mut(), &w, 1);
        arm(b.as_mut(), &w, 1);
        let i = flip(&w);
        thread::scope(|s| {
            let peer = s.spawn(|| {
                let mut targets = Batch::new();
                w.claim(i, 1, &mut targets);
                for t in targets.drain() {
                    t.wake();
                }
            });
            drop(b);
            a.as_mut().reset(Instant::now());
            assert_eq!(
                a.as_mut().poll(&mut Context::from_waker(Waker::noop())),
                Poll::Ready(Ok(()))
            );
            peer.join().unwrap();
        });
    }
}

#[test]
fn closing_drains_active_and_sealed_nodes_before_storage_reuse() {
    let w = wheel();
    let mut a = pin!(sleep(Duration::from_secs(3600)));
    let mut b = pin!(sleep(Duration::from_secs(3600)));
    arm(a.as_mut(), &w, 1);
    let i = flip(&w);
    arm(b.as_mut(), &w, 1);
    w.signal.closed.store(true, SeqCst);
    w.close();
    let mut cx = Context::from_waker(Waker::noop());
    for mut t in [a.as_mut(), b.as_mut()] {
        assert_eq!(
            t.as_mut().poll(&mut cx),
            Poll::Ready(Err(TimerError::Closed))
        );
        t.as_mut().reset(Instant::now());
        assert_eq!(t.poll(&mut cx), Poll::Ready(Ok(())));
    }
    assert!(!w.claim(i, 1, &mut Batch::new()).0);
}

#[test]
fn owned_wake_can_destroy_the_pinned_timer_synchronously() {
    struct Destroy(Mutex<Option<Pin<Box<Sleep>>>>);
    impl Wake for Destroy {
        fn wake(self: Arc<Self>) {
            drop(self.0.lock().unwrap().take());
        }
    }
    let w = wheel();
    let mut timer = Box::pin(sleep(Duration::from_secs(3600)));
    let destroy = Arc::new(Destroy(Mutex::new(None)));
    let target = Target::Foreign(Waker::from(destroy.clone()));
    assert!(
        timer
            .as_mut()
            .register(w.clone(), 0, 1, target)
            .is_pending()
    );
    *destroy.0.lock().unwrap() = Some(timer);
    let i = flip(&w);
    let mut targets = Batch::new();
    assert!(!w.claim(i, 1, &mut targets).0);
    targets.drain().next().unwrap().wake();
    assert!(destroy.0.lock().unwrap().is_none());
}

#[test]
fn common_key_skips_promotion_and_a_new_earlier_key_lowers_the_hint() {
    let w = wheel();
    let mut a = pin!(sleep(Duration::from_secs(3600)));
    let mut b = pin!(sleep(Duration::from_secs(3600)));
    let mut c = pin!(sleep(Duration::from_secs(3600)));
    arm(a.as_mut(), &w, 4300);
    arm(b.as_mut(), &w, 4300);
    assert_eq!(w.next.load(SeqCst), 4300);
    arm(c.as_mut(), &w, 4200);
    assert_eq!(w.next.load(SeqCst), 4096);
    let first = only_due(&w, 4096);
    let mut targets = Batch::new();
    let (more, next) = w.claim(first, 4096, &mut targets);
    assert!(!more && targets.len == 0);
    assert_eq!(next, 4200);
    let earlier = only_due(&w, 4200);
    assert_eq!(w.next.load(SeqCst), 4300);
    assert!(!w.claim(earlier, 4200, &mut targets).0);
    assert_eq!(targets.len, 1);
    assert_eq!(c.entry.result(), Some(Ok(())));
    assert!(a.entry.result().is_none() && b.entry.result().is_none());
}

#[test]
fn stale_wake_cannot_complete_replacement_registration() {
    let w = wheel();
    let mut t = pin!(sleep(Duration::from_secs(3600)));
    arm(t.as_mut(), &w, 1);
    let mut targets = Batch::new();
    assert!(!w.claim(flip(&w), 1, &mut targets).0);
    t.as_mut().reset(Instant::now() + Duration::from_secs(3600));
    arm(t.as_mut(), &w, 3_600_000);
    targets.drain().next().unwrap().wake();
    assert!(
        t.as_mut()
            .poll(&mut Context::from_waker(Waker::noop()))
            .is_pending()
    );
    assert!(t.entry.result().is_none());
}

#[test]
fn expired_poll_unlinks_without_a_driver_visit() {
    let w = wheel();
    let mut t = pin!(sleep(Duration::ZERO));
    arm(t.as_mut(), &w, 1);
    let mut cx = Context::from_waker(Waker::noop());
    assert_eq!(t.as_mut().poll(&mut cx), Poll::Ready(Ok(())));
    assert!(
        w.lock()
            .slots
            .iter()
            .all(|b| b.lists.iter().all(|l| l.head.is_none()))
    );
}

#[test]
fn rounds_absolute_time_up_and_promotes_across_radix_boundaries() {
    let quantum = TICK_NS;
    let w = wheel();
    for ns in [
        0,
        1,
        quantum - 1,
        quantum,
        quantum + 1,
        3_600_000_000_000,
        u64::MAX,
    ] {
        let d = Duration::from_nanos(ns);
        let tick = w.signal.key(ns);
        assert_eq!(elapsed_ticks(d), ns / quantum);
        assert!(u128::from(tick) * u128::from(quantum) >= u128::from(ns));
        assert!(u128::from(tick) * u128::from(quantum) - u128::from(ns) < u128::from(quantum));
    }
    for shift in SHIFT {
        let boundary = 1u64 << shift;
        for start in [0, boundary - 1, boundary] {
            let mut now = start;
            let target = boundary + 13;
            let mut hops = 0;
            while now < target {
                let (i, tick) = position(now, target, 0);
                assert!(i < ROWS * 64 && tick > now && tick <= target);
                now = tick;
                hops += 1;
                assert!(hops <= ROWS);
            }
        }
    }
}

#[test]
fn close_before_link_rejects_publication() {
    let w = wheel();
    let mut timer = pin!(sleep(Duration::from_secs(3600)));
    w.signal.closed.store(true, SeqCst);
    w.close();
    assert_eq!(
        timer
            .as_mut()
            .register(w.clone(), 0, 1, Target::Foreign(Waker::noop().clone())),
        Poll::Ready(Err(TimerError::Closed))
    );
    assert!(timer.home.is_none());
    assert_eq!(w.next.load(SeqCst), NEVER);
}

#[test]
fn arrivals_during_drain_are_reannounced_and_can_be_cancelled() {
    let w = wheel();
    let mut first = pin!(sleep(Duration::from_secs(3600)));
    let mut second = pin!(sleep(Duration::from_secs(3600)));
    arm(first.as_mut(), &w, 10);
    let index = only_due(&w, 10);
    arm(second.as_mut(), &w, 10);
    assert_eq!(w.scan(10), [0; ROWS]);
    let mut targets = Batch::new();
    assert!(!w.claim(index, 10, &mut targets).0);
    assert_eq!(targets.len, 1);
    assert_eq!(w.next.load(SeqCst), 10);
    assert_eq!(only_due(&w, 10), index);
    second.as_mut().reset(Instant::now());
    assert!(!w.claim(index, 10, &mut targets).0);
    assert_eq!(targets.len, 1);
}

#[test]
fn packed_positions_preserve_high_ticks_and_both_lists() {
    let timer = sleep(Duration::ZERO);
    let entry = &timer.entry;
    let max = MAX_TICK;
    for key in [1, u32::MAX as u64, 1 << 32, max] {
        for list in 0..ROWS * 2 {
            let level = list / 2;
            let slot = level * 128 + ((key >> SHIFT[level]) as usize & 63) * 2 + list % 2;
            entry.set_position(key, slot);
            assert_eq!(entry.position(), (key, slot));
            assert_eq!(entry.result(), None);
        }
    }
}

#[test]
fn distant_deadline_survives_promotion_and_terminal_publication() {
    let w = wheel();
    let mut timer = pin!(sleep(Duration::from_secs(3600)));
    let key = MAX_TICK;
    let mut other = pin!(sleep(Duration::from_secs(3600)));
    arm(timer.as_mut(), &w, key);
    arm(other.as_mut(), &w, key - 1);
    let mut targets = Batch::new();
    while w.next.load(Acquire) < key {
        let now = w.next.load(Acquire);
        let index = only_due(&w, now);
        assert!(!w.claim(index, now, &mut targets).0);
        assert_eq!(timer.entry.result(), None);
    }
    assert_eq!(other.entry.result(), Some(Ok(())));
    assert_eq!(w.next.load(Acquire), key);
    let index = only_due(&w, key);
    assert!(!w.claim(index, key, &mut targets).0);
    assert_eq!(timer.entry.result(), Some(Ok(())));
    assert_eq!(targets.len, 2);
}

#[test]
fn suspended_task_keeps_its_timer_pinned_until_cross_thread_drop() {
    use crate::scheduler::executor::Work;

    let w = wheel();
    let home = w.clone();
    let mut work = Work::detached(async move {
        let mut timer = pin!(sleep(Duration::from_secs(3600)));
        arm(timer.as_mut(), &home, 1);
        timer.as_mut().await.unwrap();
    });
    let mut cx = Context::from_waker(Waker::noop());
    assert!(work.poll(&mut cx).is_pending());
    let index = only_due(&w, 1);
    assert!(work.poll(&mut cx).is_pending());
    thread::scope(|scope| {
        scope.spawn(move || drop(work));
        let mut targets = Batch::new();
        assert!(!w.claim(index, 1, &mut targets).0);
        targets.flush();
    });
    assert!(
        w.lock().slots[index]
            .lists
            .iter()
            .all(|list| list.head.is_none() && list.tail.is_none())
    );
}

#[test]
fn deadline_encoding_preserves_nanoseconds_and_rejects_overflow() {
    let origin = Instant::now();
    assert_eq!(encode(origin, None), NEVER);
    assert_eq!(
        sample(origin + Duration::from_secs(1), origin),
        Err(TimerError::ClockFault)
    );
    for ns in [
        0,
        1,
        49_999,
        50_000,
        50_001,
        999_999,
        1_000_001,
        3_600_000_000_000,
    ] {
        let d = origin + Duration::from_nanos(ns);
        let saved = encode(origin, Some(d));
        assert_eq!(saved, d.duration_since(origin).as_nanos() as u64);
        assert_eq!(sample(origin, d), Ok(saved));
    }
    assert_eq!(encode(origin + Duration::from_secs(1), Some(origin)), 0);
    if let Some(d) = origin.checked_add(Duration::from_secs(u64::MAX / 1_000_000_000 + 1)) {
        assert_eq!(encode(origin, Some(d)), NEVER);
    }
}

#[test]
fn mixed_targets_survive_promotion_replacement_and_cancellation() {
    use crate::scheduler::executor::task::with_test_waker;
    let w = wheel();
    let mut timer = pin!(sleep(Duration::from_secs(3600)));
    let mut peer = pin!(sleep(Duration::from_secs(3600)));
    let token = Arc::new(());
    with_test_waker(token.clone(), |cx| {
        let target = Target::new(cx.waker());
        assert!(matches!(target, Target::Native(_)));
        assert!(
            timer
                .as_mut()
                .register(w.clone(), 0, 4300, target)
                .is_pending()
        );
    });
    assert_eq!(Arc::strong_count(&token), 2);
    arm(peer.as_mut(), &w, 4200);
    let index = only_due(&w, 4096);
    let mut targets = Batch::new();
    assert!(!w.claim(index, 4096, &mut targets).0);
    assert_eq!(targets.len, 0);
    assert!(
        timer
            .as_mut()
            .poll(&mut Context::from_waker(Waker::noop()))
            .is_pending()
    );
    assert_eq!(Arc::strong_count(&token), 1);
    with_test_waker(token.clone(), |cx| {
        assert!(timer.as_mut().poll(cx).is_pending())
    });
    assert_eq!(Arc::strong_count(&token), 2);
    timer.as_mut().reset(Instant::now());
    assert_eq!(Arc::strong_count(&token), 1);
    with_test_waker(token.clone(), |cx| {
        assert!(peer.as_mut().poll(cx).is_pending());
    });
    assert!(!w.claim(only_due(&w, 4200), 4200, &mut targets).0);
    assert_eq!(peer.entry.result(), Some(Ok(())));
    assert_eq!(Arc::strong_count(&token), 2);
    drop(targets);
    assert_eq!(Arc::strong_count(&token), 1);
}

#[test]
fn explicit_binding_survives_promotion_and_terminal_publication() {
    // A dead explicit handle must remain Closed after reset. Falling
    // back to the local unbound path would instead return NoDriver.
    let w = wheel();
    let handle = TimerHandle { pool: Weak::new() };
    let mut t = pin!(handle.sleep(Duration::from_secs(3600)));
    let mut peer = pin!(sleep(Duration::from_secs(3600)));
    arm(t.as_mut(), &w, 4300);
    arm(peer.as_mut(), &w, 4200);
    let mut targets = Batch::new();
    for now in [4096, 4200, 4300] {
        assert!(!w.claim(only_due(&w, now), now, &mut targets).0);
    }
    assert_eq!(t.entry.result(), Some(Ok(())));
    t.as_mut().reset(Instant::now() + Duration::from_secs(3600));
    assert_eq!(
        t.as_mut().poll(&mut Context::from_waker(Waker::noop())),
        Poll::Ready(Err(TimerError::Closed))
    );
}

#[test]
fn a_dense_radix_boundary_does_not_seal_the_whole_window() {
    let w = wheel();
    let mut timers = Vec::new();
    for key in 4096..8192 {
        let mut t = Box::pin(sleep(Duration::from_secs(3600)));
        arm(t.as_mut(), &w, key);
        timers.push(t);
    }
    let index = only_due(&w, 4096);
    let mut targets = Batch::new();
    let mut batches = 0;
    loop {
        batches += 1;
        if !w.claim(index, 4096, &mut targets).0 {
            break;
        }
    }
    assert_eq!(targets.len, 1);
    assert_eq!(w.next.load(Acquire), 4097);
    assert_eq!(batches, 256_usize.div_ceil(BATCH));
}

#[test]
fn mixed_deadlines_in_distinct_buckets_keep_independent_hints() {
    let w = wheel();
    let mut a = pin!(sleep(Duration::from_secs(3600)));
    let mut b = pin!(sleep(Duration::from_secs(3600)));
    arm(a.as_mut(), &w, 5000);
    arm(b.as_mut(), &w, 4500);
    assert_eq!(w.next.load(Acquire), 4500);
    let mut batch = Batch::new();
    assert!(!w.claim(only_due(&w, 4500), 4500, &mut batch).0);
    assert_eq!(batch.len, 1);
    assert_eq!(w.next.load(Acquire), 5000);
    assert!(a.entry.result().is_none());
}

#[test]
fn every_visit_advances_across_overlapping_rings_and_wraps() {
    for advance in [0, 1, 127, 255] {
        for boundary in [
            64,
            4096,
            65536,
            1 << 18,
            1 << 24,
            1 << 30,
            1 << 36,
            1 << 42,
            MAX_TICK,
        ] {
            for phase in [0, 1, 63, 255, 4095] {
                let target = (boundary + phase).min(MAX_TICK);
                for distance in [
                    1, 63, 64, 65, 255, 256, 4095, 4096, 4097, 65535, 65536, 65537, target,
                ] {
                    let mut now = target.saturating_sub(distance);
                    let mut previous = u32::MAX;
                    while now < target {
                        let (index, visit) = position(now, target, advance);
                        let shift = SHIFT[index / 64];
                        assert!(shift < previous);
                        assert_eq!(index % 64, ((target >> shift) & 63) as usize);
                        assert!(now < visit && visit <= target);
                        previous = shift;
                        now = visit;
                    }
                }
            }
        }
    }
}

#[test]
fn early_promotion_relinks_before_firing_and_allows_cancellation() {
    let mut w = wheel();
    Arc::get_mut(&mut w).unwrap().advance = 255;
    let mut a = pin!(sleep(Duration::from_secs(3600)));
    let mut b = pin!(sleep(Duration::from_secs(3600)));
    arm(a.as_mut(), &w, 65536);
    arm(b.as_mut(), &w, 65537);
    let mut batch = Batch::new();
    for tick in [4096, 65536 - 255, 65536] {
        assert_eq!(w.next.load(Acquire), tick);
        assert!(!w.claim(only_due(&w, tick), tick, &mut batch).0);
        assert_eq!(batch.len, usize::from(tick == 65536));
    }
    assert_eq!(a.entry.result(), Some(Ok(())));
    assert!(b.entry.result().is_none());
    b.as_mut().reset(Instant::now());
    assert_eq!(w.scan(65537), [0; ROWS]);
    assert_eq!(w.next.load(Acquire), NEVER);
    assert_eq!(batch.len, 1);
}

#[test]
fn staggered_visits_match_absolute_keys_after_unlink_and_clock_jumps() {
    let mut w = wheel();
    Arc::get_mut(&mut w).unwrap().advance = 197;
    let mut pending = Vec::new();
    // Cover all four rows of the wide ring and both sides of each wrap.
    for base in [
        4096u64,
        16384,
        32768,
        49152,
        65536,
        1 << 18,
        1 << 42,
        1 << 48,
    ] {
        for delta in [-1_i64, 0, 1, 2, 63, 64, 255, 256, 257] {
            let key = base.checked_add_signed(delta).unwrap();
            let mut timer = Box::pin(sleep(Duration::from_secs(3600)));
            arm(timer.as_mut(), &w, key);
            pending.push((key, timer));
        }
    }
    // Drop a subset from inside the lists. A stale hint may remain.
    pending.retain(|(key, _)| !key.is_multiple_of(7));
    let mut tick = 0;
    let mut fired = 0usize;
    while w.next.load(Acquire) != NEVER {
        let next = w.next.load(Acquire);
        assert!(next > tick);
        tick = next + if fired.is_multiple_of(2) { 0 } else { 190 };
        let mut batch = Batch::new();
        for (row, mut mask) in w.scan(tick).into_iter().enumerate() {
            while mask != 0 {
                let index = row * 64 + mask.trailing_zeros() as usize;
                mask &= mask - 1;
                assert!(!w.claim(index, tick, &mut batch).0);
            }
        }
        fired += batch.len;
        for (key, timer) in &pending {
            assert_eq!(timer.entry.result(), (*key <= tick).then_some(Ok(())));
        }
    }
    assert_eq!(fired, pending.len());
}

#[test]
fn a_promoted_window_fits_in_the_leaf_ring() {
    for now in [0, 63, 127, 191, 255, 65535, MAX_TICK - 256] {
        for distance in 1..256 {
            let target = now + distance;
            assert_eq!(
                position(now, target, 255),
                ((target & 255) as usize, target)
            );
        }
        let (index, visit) = position(now, now + 256, 255);
        assert_eq!(SHIFT[index / 64], 6);
        assert!(visit > now && visit < now + 256);
    }
}

#[test]
fn last_claim_reannounces_a_row_scanned_during_drain() {
    let w = wheel();
    let mut first = pin!(sleep(Duration::from_secs(10)));
    let mut second = pin!(sleep(Duration::from_secs(10)));
    arm(first.as_mut(), &w, 7);
    let index = only_due(&w, 7);
    arm(second.as_mut(), &w, 7);
    assert_eq!(w.scan(7), [0; ROWS]);
    assert_eq!(w.next.load(Acquire), NEVER);
    let mut targets = Batch::new();
    assert!(!w.claim(index, 7, &mut targets).0);
    assert_eq!(w.next.load(Acquire), 7);
    assert_eq!(only_due(&w, 7), index);
    assert!(!w.claim(index, 7, &mut targets).0);
    assert_eq!(targets.len, 2);
    assert_eq!(w.scan(8), [0; ROWS]);
    assert_eq!(w.next.load(Acquire), NEVER);
}

#[test]
fn cancelled_minimum_cannot_hide_a_later_visit() {
    let w = wheel();
    let mut later = pin!(sleep(Duration::from_secs(10)));
    arm(later.as_mut(), &w, 19);
    {
        let mut first = pin!(sleep(Duration::from_secs(10)));
        arm(first.as_mut(), &w, 12);
    }
    assert_eq!(w.scan(12), [0; ROWS]);
    assert_eq!(w.next.load(Acquire), 19);
    assert_eq!(only_due(&w, 19), 19);
}

#[test]
fn competing_wheel_users_and_unwinding_preserve_exclusivity() {
    let lock = gate::Lock::new(0usize);
    let _ = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
        let _guard = lock.lock();
        panic!("release during unwind");
    }));
    let n = if cfg!(miri) { 4 } else { 10_000 };
    let start = std::sync::Barrier::new(8);
    thread::scope(|scope| {
        for _ in 0..8 {
            scope.spawn(|| {
                start.wait();
                for _ in 0..n {
                    *lock.lock() += 1;
                }
            });
        }
    });
    assert_eq!(*lock.lock(), 8 * n);
}

#[test]
fn the_first_terminal_transition_survives_a_delayed_poll() {
    for close_first in [true, false] {
        let w = wheel();
        // Use the synthetic tick to order the transitions. The real
        // deadline has elapsed by the time the owner observes either one.
        let mut timer = pin!(sleep(Duration::ZERO));
        arm(timer.as_mut(), &w, 1);
        let slot = flip(&w);
        let mut batch = Batch::new();
        if !close_first {
            assert!(!w.claim(slot, 1, &mut batch).0);
        }
        w.signal.closed.store(true, SeqCst);
        w.close();
        assert!(!w.claim(slot, 1, &mut batch).0);
        batch.flush();
        let expected = if close_first {
            Err(TimerError::Closed)
        } else {
            Ok(())
        };
        assert_eq!(
            timer.as_mut().poll(&mut Context::from_waker(Waker::noop())),
            Poll::Ready(expected)
        );
    }
}

#[test]
fn expiry_and_close_isolate_panicking_targets() {
    struct BadWake(Arc<AtomicU32>);
    impl Wake for BadWake {
        fn wake(self: Arc<Self>) {
            self.0.fetch_or(1, Relaxed);
            panic!("wake failed");
        }
    }
    struct BadDrop(Arc<AtomicU32>);
    impl Wake for BadDrop {
        fn wake(self: Arc<Self>) {
            drop(self);
        }
    }
    impl Drop for BadDrop {
        fn drop(&mut self) {
            self.0.fetch_or(2, Relaxed);
            panic!("drop failed");
        }
    }
    struct Count(AtomicU32);
    impl Wake for Count {
        fn wake(self: Arc<Self>) {
            self.0.fetch_add(1, Relaxed);
        }
    }
    for close in [true, false] {
        let w = wheel();
        let panics = Arc::new(AtomicU32::new(0));
        let count = Arc::new(Count(AtomicU32::new(0)));
        let mut timers = Vec::new();
        for waker in [
            Waker::from(Arc::new(BadWake(panics.clone()))),
            Waker::from(Arc::new(BadDrop(panics.clone()))),
            Waker::from(count.clone()),
        ] {
            let mut timer = Box::pin(sleep(Duration::ZERO));
            let target = Target::new(&waker);
            drop(waker);
            assert!(
                timer
                    .as_mut()
                    .register(w.clone(), 0, 1, target)
                    .is_pending()
            );
            timers.push(timer);
        }
        if close {
            w.signal.closed.store(true, SeqCst);
            w.close();
        } else {
            let mut batch = Batch::new();
            assert!(!w.claim(flip(&w), 1, &mut batch).0);
            batch.flush();
        }
        assert_eq!(panics.load(Relaxed), 3);
        assert_eq!(count.0.load(Relaxed), 1);
        for timer in &timers {
            let expected = if close {
                Err(TimerError::Closed)
            } else {
                Ok(())
            };
            assert_eq!(timer.entry.result(), Some(expected));
        }
    }
}

fn future_wheel() -> Arc<Wheel> {
    let mut w = wheel();
    let signal = Arc::get_mut(&mut Arc::get_mut(&mut w).unwrap().signal).unwrap();
    signal.origin = Instant::now() + Duration::from_secs(600);
    signal.offset = encode(epoch(), Some(signal.origin));
    w
}

#[test]
fn clock_before_wheel_origin_rejects_registration() {
    // Simulate a worker whose clock regressed after service creation.
    // A dedicated thread keeps the synthetic worker out of the test runner.
    thread::spawn(|| {
        let w = future_wheel();
        LOCAL.with(|slot| {
            assert!(
                slot.set(Local {
                    pool: Weak::new(),
                    worker: 0,
                    wheel: OnceCell::from(w.clone()),
                    spare: Cell::new(None),
                })
                .is_ok()
            );
        });
        let mut timer = pin!(sleep(Duration::from_secs(3600)));
        assert_eq!(
            timer.as_mut().poll(&mut Context::from_waker(Waker::noop())),
            Poll::Ready(Err(TimerError::ClockFault))
        );
        assert!(timer.home.is_none());
        assert_eq!(w.next.load(Acquire), NEVER);
    })
    .join()
    .unwrap();
}

#[test]
fn clock_before_wheel_origin_unlinks_a_pending_wait() {
    let w = future_wheel();
    let mut timer = pin!(sleep(Duration::from_secs(3600)));
    let key = w.signal.key(timer.deadline);
    arm(timer.as_mut(), &w, key);
    assert_eq!(
        timer.as_mut().poll(&mut Context::from_waker(Waker::noop())),
        Poll::Ready(Err(TimerError::ClockFault))
    );
    assert!(
        w.lock()
            .slots
            .iter()
            .flat_map(|slot| &slot.lists)
            .all(|list| list.head.is_none() && list.tail.is_none())
    );
}

#[test]
fn shutdown_coalesces_equal_targets_within_each_batch() {
    struct Count(AtomicU32);
    impl Wake for Count {
        fn wake(self: Arc<Self>) {
            self.0.fetch_add(1, Relaxed);
        }
    }
    let w = wheel();
    let count = Arc::new(Count(AtomicU32::new(0)));
    let waker = Waker::from(count.clone());
    let mut timers = Vec::new();
    for _ in 0..=BATCH {
        let mut timer = Box::pin(sleep(Duration::from_secs(3600)));
        assert!(
            timer
                .as_mut()
                .register(w.clone(), 0, 1, Target::new(&waker))
                .is_pending()
        );
        timers.push(timer);
    }
    w.signal.closed.store(true, SeqCst);
    w.close();
    assert_eq!(count.0.load(Relaxed), 2);
    assert!(
        timers
            .iter()
            .all(|t| t.entry.result() == Some(Err(TimerError::Closed)))
    );
}
