use super::steal::Reservation;
use super::*;
use crate::scheduler::worker::WorkerQueues;
use std::{
    sync::{
        Barrier,
        atomic::{AtomicUsize, Ordering::SeqCst},
    },
    thread,
};

#[test]
fn exact_capacity_and_wrap() {
    for cap in [0, usize::MAX] {
        assert!(LocalQueue::<usize>::new(cap).is_err());
        assert!(GlobalQueue::<usize>::with_block_size(cap).is_err());
    }
    assert!(LocalQueue::<()>::new(LocalQueue::<()>::MAX_CAPACITY + 1).is_err());
    assert!(GlobalQueue::<u64>::with_block_size(isize::MAX as usize).is_err());
    for cap in [1, 2, 3, 7, 256, 1000] {
        if cfg!(miri) && cap > 7 {
            continue;
        }
        let (mut q, s) = LocalQueue::new(cap).unwrap();
        let g = GlobalQueue::with_block_size(cap).unwrap();
        assert_eq!((q.capacity(), g.block_size()), (cap, cap));
        for lap in 0..6 {
            for i in 0..cap {
                assert_eq!(q.spare_capacity(), cap - i);
                q.try_push(i).unwrap();
                g.push(i);
            }
            assert_eq!(q.spare_capacity(), 0);
            assert_eq!(q.try_push(cap), Err(Full(cap)));
            g.push(cap); // Global block size never limits admission.
            let mut expected = 0..cap;
            for i in 0..cap {
                if (i + lap) % 2 == 0 {
                    assert_eq!(q.pop(), expected.next_back());
                } else {
                    assert_eq!(s.steal(), Steal::Success(expected.next().unwrap()));
                }
                assert_eq!(g.pop(), Some(i));
            }
            assert_eq!(q.pop(), None);
            assert_eq!(g.pop(), Some(cap));
            assert_eq!(g.pop(), None);
            assert_eq!(s.steal(), Steal::Empty);
        }
    }
}

#[cfg(any(frun_queue_narrow, not(target_has_atomic = "64")))]
#[test]
fn largest_protected_cursor() {
    let cap = LocalQueue::<()>::MAX_CAPACITY;
    let (mut q, peer) = LocalQueue::new(cap).unwrap();
    for _ in 0..2 * cap {
        q.try_push(()).unwrap();
        assert_eq!(peer.steal(), Steal::Success(()));
    }
    assert_eq!(peer.steal(), Steal::Empty);
}

#[test]
fn wrapped_batch_and_destination_bounds() {
    for occupied in 0..=3 {
        let (mut src, peer) = LocalQueue::new(7).unwrap();
        let (mut dst, remote) = LocalQueue::new(3).unwrap();
        for i in 0..6 {
            src.try_push(i).unwrap();
            assert_eq!(peer.steal(), Steal::Success(i));
        }
        for _ in 0..2 {
            dst.try_push(0).unwrap();
            assert_eq!(remote.steal(), Steal::Success(0));
        }
        for i in 0..7 {
            src.try_push(i).unwrap();
        }
        for i in 0..occupied {
            dst.try_push(10 + i).unwrap();
        }
        assert_eq!(peer.steal_batch_and_pop(&mut src), Steal::Empty);
        assert_eq!(peer.steal_batch_and_pop(&mut dst), Steal::Success(0));
        // A batch may cross the owner's old cached limit.
        assert_eq!(dst.try_push(99), Err(Full(99)));
        for i in (10..10 + occupied).chain(1..4 - occupied).rev() {
            assert_eq!(dst.pop(), Some(i));
        }
        assert_eq!(dst.pop(), None);
        for i in (4 - occupied..7).rev() {
            assert_eq!(src.pop(), Some(i));
        }
        assert_eq!(src.pop(), None);
    }
}

#[test]
fn held_slots_cannot_be_overwritten() {
    let (mut q, peer) = LocalQueue::new(3).unwrap();
    q.try_push(1).unwrap();
    q.try_push(2).unwrap();
    let mut guard = Reservation::acquire(&peer.0).unwrap();
    assert!(guard.claim(1));
    assert_eq!(peer.steal(), Steal::Retry);
    assert_eq!(q.pop(), Some(2));
    assert_eq!(q.spare_capacity(), 2);
    q.try_push(3).unwrap();
    q.try_push(4).unwrap();
    assert_eq!(q.try_push(5), Err(Full(5)));
    // SAFETY: this test owns the successful claim on slot zero until drop.
    assert_eq!(unsafe { peer.0.slots[0].read() }, 1);
    assert_eq!(q.spare_capacity(), 0);
    drop(guard);
    assert_eq!(q.spare_capacity(), 1);
    q.try_push(5).unwrap();
    assert_eq!(q.pop(), Some(5));
    assert_eq!(q.pop(), Some(4));
    assert_eq!(q.pop(), Some(3));
}

#[test]
fn stale_reservation_cannot_claim_after_owner_pop() {
    for cap in [1, 2, 3] {
        let (mut q, peer) = LocalQueue::new(cap).unwrap();
        q.try_push(0).unwrap();
        let mut guard = Reservation::acquire(&peer.0).unwrap();
        assert_eq!(guard.ready(), Some(1));
        for i in 0..8 {
            assert_eq!(q.pop(), Some(i));
            q.try_push(i + 1).unwrap();
            assert_eq!(peer.steal(), Steal::Retry);
        }
        assert!(!guard.claim(1));
        drop(guard);
        assert_eq!(peer.steal(), Steal::Success(8));
    }
}

#[test]
fn last_slot_races_at_both_ends() {
    let rounds = if cfg!(miri) { 8 } else { 4096 };
    for cap in [1, 2, 7] {
        let (mut q, peer) = LocalQueue::new(cap).unwrap();
        let rendezvous = Barrier::new(2);
        let mut local = Vec::new();
        let remote = thread::scope(|scope| {
            let thief = scope.spawn(|| {
                let mut taken = Vec::new();
                for _ in 0..rounds {
                    rendezvous.wait();
                    if let Steal::Success(item) = peer.steal() {
                        taken.push(item);
                    }
                    rendezvous.wait();
                }
                taken
            });
            for id in 0..rounds {
                if id % 2 == 0 {
                    q.try_push(id).unwrap();
                } else {
                    q.try_push_front(id).unwrap();
                }
                rendezvous.wait();
                local.extend(q.pop());
                rendezvous.wait();
                assert_eq!(q.spare_capacity(), cap);
            }
            thief.join().unwrap()
        });
        local.extend(remote);
        local.sort_unstable();
        assert!(local.into_iter().eq(0..rounds));
    }
}

#[test]
fn owner_and_thieves_deliver_each_item_once() {
    let (mut src, peer) = LocalQueue::new(7).unwrap();
    let n = if cfg!(miri) { 24 } else { 100_000 };
    let start = Barrier::new(4);
    let finished = std::sync::atomic::AtomicBool::new(false);
    let mut ids = thread::scope(|s| {
        let mut jobs = vec![];
        for _ in 0..3 {
            let (start, finished, peer) = (&start, &finished, peer.clone());
            jobs.push(s.spawn(move || {
                let (mut dst, _) = LocalQueue::new(3).unwrap();
                let mut ids = vec![];
                start.wait();
                loop {
                    let last = finished.load(Acquire);
                    match peer.steal_batch_and_pop(&mut dst) {
                        Steal::Success(id) => {
                            ids.push(id);
                            while let Some(t) = dst.pop() {
                                ids.push(t)
                            }
                        }
                        Steal::Empty if last => break,
                        _ => thread::yield_now(),
                    }
                }
                ids
            }));
        }
        let mut ids = vec![];
        start.wait();
        for i in 0..n {
            while let Err(Full(t)) = if i % 5 == 0 {
                src.try_push_front(i)
            } else {
                src.try_push(i)
            } {
                assert_eq!(i, t);
                if let Some(id) = src.pop() {
                    ids.push(id)
                } else {
                    thread::yield_now()
                }
            }
            if i % 3 == 0 {
                ids.extend(src.pop());
            }
        }
        finished.store(true, Release);
        for j in jobs {
            ids.extend(j.join().unwrap())
        }
        ids
    });
    ids.sort_unstable();
    assert!(ids.into_iter().eq(0..n));
}

#[test]
fn keeps_non_sync_items_until_last_handle() {
    let (mut src, peer) = LocalQueue::new(3).unwrap();
    for i in 0..3 {
        src.try_push(Box::new(Cell::new(i))).unwrap();
    }
    let rejected = Box::new(Cell::new(42));
    let addr = std::ptr::from_ref(&*rejected);
    let Full(v) = src.try_push(rejected).unwrap_err();
    assert!(std::ptr::eq(addr, &*v));
    drop(src);
    thread::spawn(move || {
        let (mut dst, _) = LocalQueue::new(1).unwrap();
        let Steal::Success(t) = peer.steal_batch_and_pop(&mut dst) else {
            panic!()
        };
        assert_eq!(t.get(), 0);
        assert_eq!(dst.pop().unwrap().get(), 1);
    })
    .join()
    .unwrap();
}

#[test]
fn drop_continues_after_one_panic() {
    struct Count<'a>(&'a AtomicUsize, bool);
    impl Drop for Count<'_> {
        fn drop(&mut self) {
            self.0.fetch_add(1, SeqCst);
            assert!(!self.1, "intentional panic");
        }
    }
    let count = AtomicUsize::new(0);
    let unwind = std::panic::catch_unwind(|| {
        let (mut q, peer) = LocalQueue::new(3).unwrap();
        assert!(q.try_push(Count(&count, false)).is_ok());
        drop(q.pop());
        for panic in [false, true, false] {
            assert!(q.try_push(Count(&count, panic)).is_ok());
        }
        drop(q);
        assert_eq!(count.load(SeqCst), 1);
        drop(peer);
    });
    assert!(unwind.is_err());
    assert_eq!(count.load(SeqCst), 4);
}

#[test]
fn busy_worker_search_keeps_the_retry_signal_and_checks_other_peers() {
    // Replay the same search sequence with both peer orders so we exercise
    // a busy first victim regardless of the pseudo-random starting point.
    for busy in 0..2 {
        let g = GlobalQueue::with_block_size(1).unwrap();
        let (local, _) = LocalQueue::new(3).unwrap();
        let (mut other, peer) = LocalQueue::new(3).unwrap();
        let (mut third, ready) = LocalQueue::new(3).unwrap();
        other.try_push(1).unwrap();
        let mut peers = [peer, ready];
        peers.swap(0, busy);
        let guard = Reservation::acquire(&peers[busy].0).unwrap();
        let mut worker = WorkerQueues::new(local, &g, &peers, 0);
        assert_eq!(worker.next_task(), Steal::Retry);
        third.try_push(2).unwrap();
        assert_eq!(worker.next_task(), Steal::Success(2));
        drop(guard);
        assert_eq!(worker.next_task(), Steal::Success(1));
        assert_eq!(worker.next_task(), Steal::Empty);
    }
}

#[test]
fn mixed_operations_match_two_deques() {
    use std::collections::VecDeque;

    for (a, b) in [(1, 2), (2, 3), (5, 7), (16, 9), (31, 32)] {
        let (src, peer) = LocalQueue::new(a).unwrap();
        let (dst, remote) = LocalQueue::new(b).unwrap();
        let mut queues = [(src, peer, VecDeque::new()), (dst, remote, VecDeque::new())];
        let mut state = 0xa076_1d64_78bd_642f_u64;
        for id in 0..if cfg!(miri) { 100 } else { 50_000 } {
            state ^= state << 13;
            state ^= state >> 7;
            state ^= state << 17;
            if state & 1 != 0 {
                queues.swap(0, 1);
            }
            let [(src, peer, left), (dst, _, right)] = &mut queues;
            match (state >> 1) % 10 {
                0..=3 => {
                    if left.len() == src.capacity() {
                        assert_eq!(src.try_push(id), Err(Full(id)));
                    } else {
                        src.try_push(id).unwrap();
                        left.push_back(id);
                    }
                }
                8 | 9 => {
                    if left.len() == src.capacity() {
                        assert_eq!(src.try_push_front(id), Err(Full(id)));
                    } else {
                        src.try_push_front(id).unwrap();
                        left.push_front(id);
                    }
                }
                4 => assert_eq!(src.pop(), left.pop_back()),
                5 => assert_eq!(
                    peer.steal(),
                    left.pop_front().map_or(Steal::Empty, Steal::Success)
                ),
                _ => {
                    let count = left.len().div_ceil(2).min(1 + dst.capacity() - right.len());
                    let mut batch = left.drain(..count);
                    assert_eq!(
                        peer.steal_batch_and_pop(dst),
                        batch.next().map_or(Steal::Empty, Steal::Success)
                    );
                    right.extend(batch);
                }
            }
            assert_eq!(src.spare_capacity(), src.capacity() - left.len());
            assert_eq!(dst.spare_capacity(), dst.capacity() - right.len());
        }
        for (mut q, _, expected) in queues {
            assert!(std::iter::from_fn(|| q.pop()).eq(expected.into_iter().rev()));
        }
    }
}

#[test]
fn thief_paused_before_pinning_does_not_block_the_owner() {
    let (mut q, peer) = LocalQueue::new(3).unwrap();
    // Pause after winning admission but before inspecting either cursor.
    assert!(!peer.0.stealing.swap(true, Acquire));
    assert_eq!(peer.steal(), Steal::Retry);
    for id in 0..12 {
        q.try_push(id + 1).unwrap();
        q.try_push_front(id).unwrap();
        assert_eq!(q.pop(), Some(id + 1));
        assert_eq!(q.pop(), Some(id));
    }
    q.try_push(43).unwrap();
    q.try_push_front(42).unwrap();
    assert_eq!(peer.0.head.load(Relaxed), LAP | 2);
    assert_eq!(q.pop(), Some(43));
    peer.0.stealing.store(false, Release);
    assert_eq!(peer.steal(), Steal::Success(42));
    assert_eq!(peer.steal(), Steal::Empty);
}

#[test]
fn changed_head_during_pop_distinguishes_prefix_from_last_item() {
    for remaining in [0, 1] {
        let (mut q, peer) = LocalQueue::new(3).unwrap();
        q.try_push(0).unwrap();
        if remaining == 1 {
            q.try_push(1).unwrap();
        }
        // Pause pop after observing a nonempty deque. Let another thief
        // pin the new head after the first thief has completed its claim.
        let head = q.ring.head.load(Relaxed);
        let tail = q.ring.tail.load(Relaxed);
        assert_eq!(peer.steal(), Steal::Success(0));
        let mut pending = Reservation::acquire(&peer.0).unwrap();
        assert_eq!(pending.ready(), Some(remaining));
        assert_eq!(
            q.pop_at(head, tail, tail - 1),
            (remaining == 1).then_some(1)
        );
        assert_eq!(q.spare_capacity(), 3);
        assert_eq!(q.pop(), None);
        if remaining == 1 {
            assert!(!pending.claim(1));
        }
        q.try_push(2).unwrap();
        drop(pending);
        assert_eq!(peer.steal(), Steal::Success(2));
    }
}

#[test]
fn tentative_retraction_after_losing_the_last_item_is_empty() {
    for cap in [2, 3, 7] {
        let (mut q, peer) = LocalQueue::new(cap).unwrap();
        for i in 0..2 * cap {
            q.try_push(i).unwrap();
            let tail = q.ring.tail.load(Relaxed);
            assert_eq!(peer.steal(), Steal::Success(i));
            // Reproduce the interval between a stale nonempty check and
            // restoration. Cover both the slot-zero and lap transitions.
            q.ring.tail.store(retreat(tail, 1, cap), Release);
            assert_eq!(peer.steal(), Steal::Empty);
            q.ring.tail.store(tail, Release);
        }
    }
}

#[test]
fn held_wrapped_prefix_survives_owner_drain_and_refill() {
    let (mut q, peer) = LocalQueue::new(5).unwrap();
    for id in 0..4 {
        q.try_push(id).unwrap();
        assert_eq!(peer.steal(), Steal::Success(id));
    }
    for id in 4..9 {
        q.try_push(id).unwrap();
    }
    let mut guard = Reservation::acquire(&peer.0).unwrap();
    assert_eq!(guard.ready(), Some(5));
    assert!(guard.claim(3));
    assert_eq!(q.pop(), Some(8));
    assert_eq!(q.pop(), Some(7));
    assert_eq!(q.pop(), None);
    assert_eq!(q.spare_capacity(), 2);
    assert_eq!(q.try_push_front(9), Err(Full(9)));
    let global = GlobalQueue::with_block_size(5).unwrap();
    for id in 9..14 {
        global.push(id);
    }
    assert_eq!(q.refill_from::<16>(&global), Some(9));
    assert_eq!(global.pop(), Some(12));
    assert_eq!(q.try_push(14), Err(Full(14)));
    for (slot, id) in [(4, 4), (0, 5), (1, 6)] {
        // SAFETY: the successful prefix claim still protects these slots.
        assert_eq!(unsafe { peer.0.slots[slot].read() }, id);
    }
    drop(guard);
    assert_eq!(q.spare_capacity(), 3);
    q.try_push_front(9).unwrap();
    assert_eq!(peer.steal(), Steal::Success(9));
    assert_eq!(peer.steal(), Steal::Success(11));
    assert_eq!(q.pop(), Some(10));
}

#[test]
fn front_push_cancels_a_pending_claim_and_closes_the_tail_limit() {
    for cap in [1, 2, 5] {
        let (mut q, peer) = LocalQueue::new(cap).unwrap();
        let mut guard = Reservation::acquire(&peer.0).unwrap();
        for id in 0..cap {
            q.try_push_front(Box::new(Cell::new(id))).unwrap();
        }
        assert_eq!(q.spare_capacity(), 0);
        assert!(!guard.claim(1));
        drop(guard);
        let rejected = Box::new(Cell::new(cap));
        let addr = std::ptr::from_ref(&*rejected);
        let Full(value) = q.try_push_front(rejected).unwrap_err();
        let Full(value) = q.try_push(value).unwrap_err();
        assert!(std::ptr::eq(addr, &*value));
        for id in (0..cap).rev() {
            let Steal::Success(value) = peer.steal() else {
                panic!()
            };
            assert_eq!(value.get(), id);
        }
        assert_eq!(q.pop(), None);
    }
}

#[test]
fn old_head_matching_new_tail_does_not_prove_empty() {
    let (mut q, peer) = LocalQueue::new(2).unwrap();
    q.try_push(1).unwrap();
    let guard = Reservation::acquire(&peer.0).unwrap();
    q.try_push_front(2).unwrap();
    assert_eq!(q.pop(), Some(1));
    // The old head and current tail now coincide, but item 2 is ready.
    assert_eq!(guard.ready(), None);
    drop(guard);
    assert_eq!(peer.steal(), Steal::Success(2));
}

#[test]
fn small_destination_takes_the_oldest_half() {
    let (mut src, peer) = LocalQueue::new(3).unwrap();
    let (mut dst, _) = LocalQueue::new(1).unwrap();
    for id in 0..3 {
        src.try_push(id).unwrap();
    }
    assert_eq!(peer.steal_batch_and_pop(&mut dst), Steal::Success(0));
    assert_eq!(dst.pop(), Some(1));
    assert_eq!(src.pop(), Some(2));
}
