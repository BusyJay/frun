use super::*;

#[test]
fn global_batches_preserve_owner_order_across_short_blocks_and_refills() {
    for (cap, block) in [(1, 5), (3, 7), (7, 2), (15, 16), (23, 37)] {
        let global = GlobalQueue::with_block_size(block).unwrap();
        let (local, peer) = LocalQueue::new(cap).unwrap();
        let mut worker = WorkerQueues::new(local, &global, &[], 0);
        for id in 0..75 {
            global.push(Box::new(id));
        }
        for id in 0..75 {
            assert_eq!(worker.next_task(), Steal::Success(Box::new(id)));
        }
        assert_eq!(worker.next_task(), Steal::Empty);
        assert_eq!(peer.steal(), Steal::Empty);
    }
}

#[test]
fn full_refills_preserve_ticket_order_at_both_ring_ends() {
    // Two complete transposed tiles and a linear remainder. Offset
    // global claims by one to exercise the unaligned path as well.
    for (skip, offset) in [(0, 0), (0, 14), (1, 0), (1, 14)] {
        let global = GlobalQueue::with_block_size(65).unwrap();
        for id in 0..65 {
            global.push(Box::new(id));
        }
        for id in 0..skip {
            assert_eq!(global.pop(), Some(Box::new(id)));
        }
        let (mut local, peer) = LocalQueue::new(17).unwrap();
        for _ in 0..offset {
            local.try_push(Box::new(99)).unwrap();
            assert_eq!(peer.steal(), Steal::Success(Box::new(99)));
        }
        let mut worker = WorkerQueues::new(local, &global, &[], 0);
        for first in (skip..skip + 64).step_by(16) {
            assert_eq!(worker.next_task(), Steal::Success(Box::new(first)));
            assert_eq!(peer.steal(), Steal::Success(Box::new(first + 15)));
            for id in first + 1..first + 15 {
                assert_eq!(worker.next_task(), Steal::Success(Box::new(id)));
            }
            assert_eq!(peer.steal(), Steal::Empty);
        }
        if skip == 0 {
            assert_eq!(worker.next_task(), Steal::Success(Box::new(64)));
        }
        assert_eq!(worker.next_task(), Steal::Empty);
    }
}

#[test]
fn refills_racing_batch_steals_deliver_each_ticket_once() {
    use std::sync::atomic::{AtomicBool, Ordering};

    let n = if cfg!(miri) { 12 } else { 32_768 };
    let global = GlobalQueue::with_block_size(37).unwrap();
    for id in 0..n {
        global.push(id);
    }
    let (local, peer) = LocalQueue::new(17).unwrap();
    let mut worker = WorkerQueues::new(local, &global, &[], 0);
    let start = std::sync::Barrier::new(2);
    let done = AtomicBool::new(false);
    let mut seen = Vec::new();
    std::thread::scope(|scope| {
        let thief = scope.spawn(|| {
            let (mut dst, _) = LocalQueue::new(5).unwrap();
            let mut stolen = Vec::new();
            start.wait();
            loop {
                match peer.steal_batch_and_pop(&mut dst) {
                    Steal::Success(id) => {
                        stolen.push(id);
                        stolen.extend(std::iter::from_fn(|| dst.pop()));
                    }
                    Steal::Empty if done.load(Ordering::Acquire) => break,
                    _ => std::thread::yield_now(),
                }
            }
            stolen
        });
        start.wait();
        while let Steal::Success(id) = worker.next_task() {
            seen.push(id);
        }
        done.store(true, Ordering::Release);
        seen.extend(thief.join().unwrap());
    });
    seen.sort_unstable();
    assert!(seen.into_iter().eq(0..n));
}

#[test]
fn ordinary_miss_publishes_a_bounded_front_batch() {
    for cap in [1, 3, 16, 19] {
        let global = GlobalQueue::with_block_size(32).unwrap();
        for id in 0..32 {
            global.push(id);
        }
        let (local, peer) = LocalQueue::new(cap).unwrap();
        let mut worker = WorkerQueues::new(local, &global, &[], 0);
        assert_eq!(worker.next_task(), Steal::Success(0));
        let n = (cap + 1).min(REFILL);
        assert_eq!(global.pop(), Some(n));
        for id in (1..n).rev() {
            assert_eq!(peer.steal(), Steal::Success(id));
        }
        assert_eq!(peer.steal(), Steal::Empty);
    }
}

#[test]
fn new_wake_precedes_fifo_refill_and_thief_takes_the_far_end() {
    let global = GlobalQueue::with_block_size(5).unwrap();
    let (local, peer) = LocalQueue::new(5).unwrap();
    let mut worker = WorkerQueues::new(local, &global, &[], 0);
    for id in 0..5 {
        global.push(id);
    }
    assert_eq!(worker.next_task(), Steal::Success(0));
    worker.try_push(5).unwrap();
    assert_eq!(worker.next_task(), Steal::Success(5));
    assert_eq!(peer.steal(), Steal::Success(4));
    for id in 1..4 {
        assert_eq!(worker.next_task(), Steal::Success(id));
    }
    assert_eq!(worker.next_task(), Steal::Empty);
}

#[test]
fn yield_stays_local_behind_existing_work_and_ahead_of_global_work() {
    let global = GlobalQueue::with_block_size(1).unwrap();
    let (local, peer) = LocalQueue::new(3).unwrap();
    let mut worker = WorkerQueues::new(local, &global, &[], 0);
    global.push(9);
    worker.try_push(1).unwrap();
    worker.try_push_front(2).unwrap();
    worker.try_push_front(3).unwrap();
    assert_eq!(worker.try_push_front(4), Err(Full(4)));
    assert_eq!(peer.steal(), Steal::Success(3));
    assert_eq!(worker.next_task(), Steal::Success(1));
    assert_eq!(worker.next_task(), Steal::Success(2));
    assert_eq!(worker.next_task(), Steal::Success(9));
}

#[test]
fn continuous_local_wakes_defer_the_entire_global_batch() {
    let global = GlobalQueue::with_block_size(4).unwrap();
    let (local, peer) = LocalQueue::new(2).unwrap();
    let mut worker = WorkerQueues::new(local, &global, &[], 0);
    for id in 0..4 {
        global.push(id);
    }
    worker.try_push(4).unwrap();
    for id in 5..517 {
        worker.try_push(id).unwrap();
        assert_eq!(worker.try_push(-1), Err(Full(-1)));
        assert_eq!(worker.next_task(), Steal::Success(id));
    }
    assert_eq!(worker.next_task(), Steal::Success(4));
    assert_eq!(worker.next_task(), Steal::Success(0));
    assert_eq!(peer.steal(), Steal::Success(2));
    assert_eq!(worker.next_task(), Steal::Success(1));
    assert_eq!(global.pop(), Some(3));
    assert_eq!(worker.next_task(), Steal::Empty);
}

#[test]
fn steal_only_after_both_miss_and_publish_the_suffix() {
    let g = GlobalQueue::with_block_size(1).unwrap();
    let (q, me) = LocalQueue::new(3).unwrap();
    let (mut victim, other) = LocalQueue::new(5).unwrap();
    for i in 0..5 {
        victim.try_push(i).unwrap();
    }
    let peers = [me, other];
    let mut w = WorkerQueues::new(q, &g, &peers, usize::MAX);
    g.push(20);
    w.try_push(10).unwrap();
    for task in [10, 20, 0] {
        assert_eq!(w.next_task(), Steal::Success(task));
    }
    assert_eq!(victim.pop(), Some(4));
    assert_eq!(victim.pop(), Some(3));
    assert_eq!(w.next_task(), Steal::Success(2));
    assert_eq!(w.next_task(), Steal::Success(1));
    assert_eq!(w.next_task(), Steal::Empty);
}

#[test]
fn local_hit_precedes_global_submission() {
    let global = GlobalQueue::new();
    let (local, peer) = LocalQueue::new(2).unwrap();
    let peers = [peer];
    let mut worker = WorkerQueues::new(local, &global, &peers, 0);
    global.push(1);
    worker.try_push(2).unwrap();
    assert_eq!(worker.next_task(), Steal::Success(2));
    assert_eq!(worker.next_task(), Steal::Success(1));
}
