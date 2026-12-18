use super::producer::Permit;
use super::*;
use std::{
    thread,
    time::{Duration, Instant},
};

fn wait_for_claim(q: &GlobalQueue<usize>, end: usize) -> bool {
    let start = Instant::now();
    while q.cursors.claimed.load(Relaxed) != end {
        if start.elapsed() > Duration::from_secs(10) {
            return false;
        }
        thread::yield_now();
    }
    true
}

#[test]
fn worker_refill_waits_for_a_hole_before_exposing_the_suffix() {
    use crate::scheduler::{
        queue::{LocalQueue, Steal},
        worker::WorkerQueues,
    };

    // Exercise both a short claim and a full half of a transposed tile.
    for n in [4, 16] {
        let q = GlobalQueue::with_block_size(32).unwrap();
        q.push(0);
        q.push(1);
        let ticket = q.cursors.reserve(&mut Permit::new());
        for id in 3..n {
            q.push(id);
        }
        let (local, peer) = LocalQueue::new(16).unwrap();
        thread::scope(|s| {
            let mut worker = WorkerQueues::new(local, &q, &[], 0);
            let consumer = s.spawn(move || (worker.next_task(), worker));
            let waiting = wait_for_claim(&q, n) && !consumer.is_finished();
            let before = peer.steal();
            // SAFETY: this thread owns the unpublished third ticket. Always
            // unblock the consumer before making assertions in this scope.
            unsafe { q.publish_slow(ticket, 2) };
            let (first, mut worker) = consumer.join().unwrap();
            assert!(waiting);
            assert_eq!(before, Steal::Empty);
            assert_eq!(first, Steal::Success(0));
            assert_eq!(peer.steal(), Steal::Success(n - 1));
            for id in 1..n - 1 {
                assert_eq!(worker.next_task(), Steal::Success(id));
            }
            assert_eq!(worker.next_task(), Steal::Empty);
        });
    }
}

#[test]
fn worker_refill_claims_only_the_remaining_tickets_in_this_block() {
    use crate::scheduler::{
        queue::{LocalQueue, Steal},
        worker::WorkerQueues,
    };

    let q = GlobalQueue::with_block_size(5).unwrap();
    for id in 0..12 {
        q.push(id);
    }
    for id in 0..2 {
        assert_eq!(q.pop(), Some(id));
    }
    let (local, peer) = LocalQueue::new(16).unwrap();
    let mut worker = WorkerQueues::new(local, &q, &[], 0);
    assert_eq!(worker.next_task(), Steal::Success(2));
    assert_eq!(q.cursors.claimed.load(Relaxed), 5);
    assert_eq!(q.pop(), Some(5));
    assert_eq!(peer.steal(), Steal::Success(4));
    for id in [3, 6, 7, 8, 9, 10, 11] {
        assert_eq!(worker.next_task(), Steal::Success(id));
    }
    assert_eq!(worker.next_task(), Steal::Empty);
}

#[test]
fn only_empty_retries_consume_the_budget() {
    let q = GlobalQueue::with_block_size(2).unwrap();
    let mut dst = Vec::with_capacity(2);
    dst.push(7);
    assert_eq!(q.pop(), None);
    assert_eq!(q.pop_batch(&mut dst, 1), 0);
    let timeout = Duration::from_micros(100);
    let start = Instant::now();
    assert_eq!(q.pop_timeout(timeout), None);
    assert!(start.elapsed() >= timeout);
    let start = Instant::now();
    assert_eq!(q.pop_batch_timeout(&mut dst, 1, timeout), 0);
    assert!(start.elapsed() >= timeout);
    assert_eq!(dst, [7]);
    assert_eq!(q.pop_batch_timeout(&mut dst, 0, Duration::MAX), 0);
    q.push(8);
    assert_eq!(q.pop_batch_timeout(&mut dst, 2, Duration::MAX), 1);
    assert_eq!(dst, [7, 8]);
    assert_eq!(q.pop_batch_timeout(&mut dst, 1, Duration::MAX), 0);
    thread::scope(|s| {
        let t = s.spawn(|| q.pop_timeout(Duration::from_secs(10)));
        thread::yield_now();
        q.push(9);
        assert_eq!(t.join().unwrap(), Some(9));
    });
    assert_eq!(q.pop_timeout(Duration::ZERO), None);
}

#[test]
fn stale_reservations_neither_truncate_batches_nor_hide_empty() {
    let q = GlobalQueue::with_block_size(160).unwrap();
    let mut dst = Vec::with_capacity(128);
    for i in 0..137 {
        q.push(i);
    }
    assert_eq!(q.cursors.reserved_hint.load(Relaxed), 128);
    assert_eq!(q.pop_batch(&mut dst, 48), 48);
    // Model a delayed writer reporting a lower but valid bound.
    q.cursors.reserved_hint.store(64, Relaxed);
    assert_eq!(q.pop_batch(&mut dst, 80), 80);
    assert!(dst.iter().copied().eq(0..128));
    dst.clear();
    assert_eq!(q.pop_batch(&mut dst, usize::MAX), 9);
    assert!(dst.iter().copied().eq(128..137));
    assert_eq!(q.pop(), None);
}

#[test]
fn progress_during_a_short_batch_does_not_extend_ownership() {
    let q = GlobalQueue::with_block_size(8).unwrap();
    q.push(0);
    q.push(1);
    let mut dst = Vec::with_capacity(4);
    let count = q.take(4, Duration::ZERO, |item| {
        dst.push(item);
        if item == 0 {
            q.push(2);
        }
    });
    assert_eq!(count, 2);
    assert_eq!(dst, [0, 1]);
    assert_eq!(q.short_end.load(Relaxed), 2);
    // The producer stopped. A partial refill must still return.
    assert_eq!(q.pop_batch_timeout(&mut dst, 2, Duration::ZERO), 1);
    assert_eq!(dst, [0, 1, 2]);
    assert_eq!(q.pop(), None);
}

#[test]
fn a_full_reservation_hint_still_requires_every_publication() {
    let q = GlobalQueue::with_block_size(64).unwrap();
    let ticket = q.cursors.reserve(&mut Permit::new());
    for i in 1..64 {
        q.push(i);
    }
    assert_eq!(q.cursors.reserved_hint.load(Relaxed), 64);
    thread::scope(|s| {
        let t = s.spawn(|| {
            let mut dst = Vec::with_capacity(64);
            assert_eq!(q.pop_batch(&mut dst, 64), 64);
            dst
        });
        let waiting = wait_for_claim(&q, 64) && !t.is_finished();
        // SAFETY: only this producer owns the unpublished first ticket.
        unsafe { q.publish_slow(ticket, 0) };
        assert!(waiting);
        assert!(t.join().unwrap().into_iter().eq(0..64));
    });
    assert_eq!(q.pop(), None);
}

#[test]
fn scalar_prefix_covers_only_prior_complete_groups_and_resets_on_reuse() {
    let q = GlobalQueue::with_block_size(33).unwrap();
    let prefix = || {
        let raw = q.head.load(Acquire);
        // SAFETY: the sole reader cannot advance the head during this load.
        unsafe { (*raw).scalar_prefix.load(Acquire) }
    };
    for lap in 0..4 {
        for i in 0..33 {
            q.push(lap * 33 + i);
        }
        for i in 0..33 {
            assert_eq!(q.pop(), Some(lap * 33 + i));
            assert_eq!(prefix(), i / 16 * 16);
        }
    }

    // A multi-item range ends the contiguous singleton prefix.
    for i in 0..33 {
        q.push(i);
    }
    let mut dst = Vec::with_capacity(2);
    assert_eq!(q.pop_batch(&mut dst, 2), 2);
    for i in 2..33 {
        assert_eq!(q.pop(), Some(i));
    }
    assert_eq!(prefix(), 0);
}

#[test]
fn unfinished_group_after_a_complete_prefix_pins_the_old_block() {
    let q = GlobalQueue::with_block_size(33).unwrap();
    for i in 0..34 {
        q.push(i);
    }
    for i in 0..17 {
        assert_eq!(q.pop(), Some(i));
    }
    q.take(1, Duration::ZERO, |value| {
        assert_eq!(value, 17);
        for i in 18..33 {
            assert_eq!(q.pop(), Some(i));
        }
        let old = q.head.load(Acquire);
        // SAFETY: this unfinished owner pins the old header.
        assert_eq!(unsafe { (*old).scalar_prefix.load(Acquire) }, 16);
        assert_eq!(q.pop(), Some(33));
        assert_eq!(q.pool.len(), 0);
    });
    assert_eq!(q.pool.len(), 1);
}

#[test]
fn reused_runs_and_partial_teardown_drop_every_value_once() {
    use std::sync::Arc;
    let sentinel = Arc::new(());
    let q = GlobalQueue::with_block_size(257).unwrap();
    let mut dst = Vec::with_capacity(257);
    for _ in 0..4 {
        for _ in 0..257 {
            q.push(sentinel.clone());
        }
        assert_eq!(q.pop_batch(&mut dst, 257), 257);
        dst.clear();
        assert_eq!(Arc::strong_count(&sentinel), 1);
    }
    for _ in 0..519 {
        q.push(sentinel.clone());
    }
    assert_eq!(q.pop_batch(&mut dst, 130), 130);
    drop(q);
    assert_eq!(Arc::strong_count(&sentinel), 131);
    drop(dst);
    assert_eq!(Arc::strong_count(&sentinel), 1);
}

#[test]
fn zero_budget_owns_the_entire_batch_across_a_hole() {
    let q = GlobalQueue::with_block_size(4).unwrap();
    q.push(0);
    let ticket = q.cursors.reserve(&mut Permit::new());
    q.push(2);
    thread::scope(|s| {
        let t = s.spawn(|| {
            let mut dst = Vec::with_capacity(3);
            let n = q.pop_batch_timeout(&mut dst, 3, Duration::ZERO);
            (n, dst)
        });
        let claimed = wait_for_claim(&q, 3);
        let waiting = !t.is_finished();
        let empty = claimed && q.pop().is_none();
        q.push(3);
        let later = claimed.then(|| q.pop());
        let no_visitors = q.visitors.unused();
        // SAFETY: this thread owns the only unpublished reservation.
        unsafe { q.publish_slow(ticket, 1) };
        assert!(claimed && waiting && empty && no_visitors);
        assert_eq!(later, Some(Some(3)));
        assert_eq!(t.join().unwrap(), (3, vec![0, 1, 2]));
    });
}

#[test]
fn rollover_preserves_a_delayed_writers_backward_path() {
    let q = GlobalQueue::with_block_size(1).unwrap();
    let ticket = q.cursors.reserve(&mut Permit::new());
    for i in 1..6 {
        q.push(i);
    }
    thread::scope(|s| {
        let old = s.spawn(|| q.pop());
        let a = wait_for_claim(&q, 1);
        let new = s.spawn(|| q.pop_timeout(Duration::ZERO));
        let b = wait_for_claim(&q, 2);
        let pinned = q.head_end.load(Acquire) == 1 && !new.is_finished();
        // SAFETY: ticket zero remains ours, several blocks behind tail.
        unsafe { q.publish_slow(ticket, 0) };
        assert!(a && b && pinned);
        assert_eq!(old.join().unwrap(), Some(0));
        assert_eq!(new.join().unwrap(), Some(1));
    });
    for i in 2..6 {
        assert_eq!(q.pop(), Some(i));
    }
    assert_eq!(q.pop(), None);
}

#[test]
fn a_boundary_claim_waits_for_an_unlinked_successor() {
    let q = GlobalQueue::with_block_size(1).unwrap();
    q.push(0);
    assert_eq!(q.pop(), Some(0));
    assert_eq!(q.pop(), None);
    let ticket = q.cursors.reserve(&mut Permit::new());
    thread::scope(|s| {
        let t = s.spawn(|| q.pop_timeout(Duration::ZERO));
        let waiting = wait_for_claim(&q, 2) && !t.is_finished();
        // SAFETY: this reservation has no other publisher.
        unsafe { q.publish_slow(ticket, 1) };
        assert!(waiting);
        assert_eq!(t.join().unwrap(), Some(1));
    });
}

#[test]
fn aligned_batches_match_scalar_order_through_linear_remainders_and_reuse() {
    // In each block the first two claims cover a transposed tile and
    // the third covers a linear half tile. Exercise recycled generations.
    let q = GlobalQueue::with_block_size(48).unwrap();
    let mut dst = Vec::with_capacity(16);
    for base in (0..48 * 5).step_by(48) {
        for id in base..base + 48 {
            q.push(Box::new(id));
        }
        for start in (base..base + 48).step_by(16) {
            assert_eq!(q.pop_batch(&mut dst, 16), 16);
            assert!(dst.drain(..).map(|id| *id).eq(start..start + 16));
        }
        assert_eq!(q.pop(), None);
    }
}

#[test]
fn growth_reuse_and_spare_capacity_bound_each_claim() {
    let q = GlobalQueue::with_block_size(3).unwrap();
    let mut dst = Vec::with_capacity(4);
    let storage = dst.as_ptr();
    for round in 0..3 {
        let mut writer = q.producer();
        let base = round * 15;
        for id in base..base + 15 {
            writer.push(id);
        }
        dst.clear();
        dst.extend([0, 0]);
        assert_eq!(q.pop_batch(&mut dst, 8), 2);
        assert_eq!(dst, [0, 0, base, base + 1]);
        assert_eq!(q.pop_batch(&mut dst, 8), 0);
        dst.clear();
        assert_eq!(q.pop_batch(&mut dst, 8), 1);
        assert_eq!(dst, [base + 2]);
        for id in base + 3..base + 15 {
            assert_eq!(q.pop(), Some(id));
        }
        assert_eq!(dst.as_ptr(), storage);
        assert_eq!(q.pool.len(), 2);
        assert_eq!(q.pop(), None);
    }
}

#[test]
fn mixed_claims_preserve_writer_order_and_deliver_once() {
    use std::sync::{Barrier, atomic::AtomicUsize};
    let writers = if cfg!(miri) { 2 } else { 4 };
    let readers = writers;
    let items = if cfg!(miri) { 12 } else { 8192 };
    let queue = &GlobalQueue::with_block_size(7).unwrap();
    let gate = &Barrier::new(writers + readers);
    let remaining = &AtomicUsize::new(writers);
    let mut all = thread::scope(|scope| {
        for id in 0..writers {
            scope.spawn(move || {
                let mut writer = queue.producer();
                gate.wait();
                for seq in 0..items {
                    let item = Box::new((id, seq));
                    if id == 0 {
                        queue.push(item);
                    } else {
                        writer.push(item);
                    }
                }
                remaining.fetch_sub(1, AcqRel);
            });
        }
        let handles: Vec<_> = (0..readers)
            .map(|id| {
                scope.spawn(move || {
                    let mut last = vec![None; writers];
                    let mut out = Vec::new();
                    let mut dst = Vec::with_capacity(5);
                    gate.wait();
                    loop {
                        let done = remaining.load(Acquire) == 0;
                        if id == 0 {
                            dst.extend(queue.pop());
                        } else {
                            queue.pop_batch(&mut dst, 5);
                        }
                        if dst.is_empty() {
                            if done {
                                break;
                            }
                            thread::yield_now();
                        }
                        for item in dst.drain(..) {
                            let (writer, seq) = *item;
                            assert!(last[writer].is_none_or(|v| v < seq));
                            last[writer] = Some(seq);
                            out.push(writer * items + seq);
                        }
                    }
                    out
                })
            })
            .collect();
        handles
            .into_iter()
            .flat_map(|h| h.join().unwrap())
            .collect::<Vec<_>>()
    });
    all.sort_unstable();
    assert!(all.into_iter().eq(0..writers * items));
    assert_eq!(queue.pop(), None);
}

#[test]
fn final_ticket_cannot_wrap_or_be_reissued() {
    let q = GlobalQueue::<usize>::with_block_size(1).unwrap();
    // Exercise reservation arithmetic without constructing the preceding blocks.
    let mut permit = Permit::new();
    q.cursors.issued.store(LIMIT - 1, Relaxed);
    assert_eq!(q.cursors.reserve(&mut permit), LIMIT - 1);
    q.cursors.claimed.store(LIMIT, Relaxed);
    assert_eq!(q.try_push(7), Err(7));
    let denied = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| q.push(9)));
    assert!(denied.is_err());
    assert_eq!(q.cursors.issued.load(Relaxed), LIMIT);
    assert_eq!(q.pop(), None);
}

#[test]
fn drains_after_panicking_destructor() {
    use std::sync::atomic::AtomicUsize;

    struct Probe<'a>(&'a AtomicUsize, bool);
    impl Drop for Probe<'_> {
        fn drop(&mut self) {
            self.0.fetch_add(1, Relaxed);
            assert!(!self.1, "intentional panic");
        }
    }
    let count = AtomicUsize::new(0);
    let unwind = std::panic::catch_unwind(|| {
        let q = GlobalQueue::with_block_size(1).unwrap();
        for panic in [false, true, false] {
            q.push(Probe(&count, panic));
        }
        drop(q);
    });
    assert!(unwind.is_err());
    assert_eq!(count.load(Relaxed), 3);
}

#[test]
fn repeated_submissions_share_a_producer() {
    let q = GlobalQueue::new();
    let mut writer = q.producer();
    writer.push(1);
    writer.push(2);
    let mut tasks = Vec::with_capacity(16);
    assert_eq!(q.pop_batch(&mut tasks, 16), 2);
    assert_eq!(tasks, [1, 2]);
    assert_eq!(q.pop(), None);
}

#[cfg(feature = "experimental")]
#[test]
fn private_refill_respects_spare_capacity_order_and_block_end() {
    let q = GlobalQueue::with_block_size(3).unwrap();
    let mut dst = std::collections::VecDeque::with_capacity(2);
    for i in 0..7 {
        q.push(i);
    }
    dst.push_back(99);
    q.refill(&mut dst, 16);
    assert_eq!(dst, [99, 0]);
    q.refill(&mut dst, 16);
    assert_eq!(dst, [99, 0]);
    dst.clear();
    q.refill(&mut dst, 1);
    assert_eq!(dst.pop_front(), Some(1));
    q.refill(&mut dst, 16);
    assert_eq!(dst, [2]);
    for i in 3..7 {
        q.refill(&mut dst, 16);
        if i == 3 {
            assert_eq!(dst.pop_front(), Some(2));
        }
        assert_eq!(dst.pop_front(), Some(i));
    }
    q.refill(&mut dst, 16);
    assert!(dst.is_empty());
}
