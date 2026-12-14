use super::steal::Reservation;
use super::{LocalQueue, Steal};
use loom::thread;

fn collect<T>(result: Steal<T>, out: &mut Vec<T>) {
    if let Steal::Success(v) = result {
        out.push(v);
    }
}

#[test]
fn wrap_during_steal() {
    for cap in [1, 3] {
        loom::model(move || {
            let (mut q, peer) = LocalQueue::new(cap).unwrap();
            for i in 0..cap {
                q.try_push(i).unwrap();
            }
            let job = thread::spawn(move || {
                let (mut dst, _) = LocalQueue::new(1).unwrap();
                let mut items = vec![];
                collect(peer.steal_batch_and_pop(&mut dst), &mut items);
                items.extend(dst.pop());
                items
            });
            let mut items = vec![];
            items.extend(q.pop());
            if let Err(e) = q.try_push(cap) {
                items.push(e.0)
            }
            items.extend(job.join().unwrap());
            while let Some(t) = q.pop() {
                items.push(t);
            }
            items.sort_unstable();
            assert!(items.into_iter().eq(0..=cap));
        });
    }
}

#[test]
fn last_item() {
    for cap in [1, 2] {
        loom::model(move || {
            let (mut q, a) = LocalQueue::new(cap).unwrap();
            let b = a.clone();
            q.try_push(7).unwrap();
            let x = thread::spawn(move || a.steal());
            let y = thread::spawn(move || b.steal());
            let mut items = vec![];
            items.extend(q.pop());
            collect(x.join().unwrap(), &mut items);
            collect(y.join().unwrap(), &mut items);
            assert_eq!(items, [7]);
        });
    }
}

#[test]
fn batch_published_to_another_thief() {
    loom::model(|| {
        let (mut src, a) = LocalQueue::new(3).unwrap();
        let (mut dst, b) = LocalQueue::new(1).unwrap();
        let job = thread::spawn(move || b.steal());
        for id in 0..3 {
            src.try_push(id).unwrap()
        }
        assert_eq!(a.steal_batch_and_pop(&mut dst), Steal::Success(0));
        let mut items = vec![];
        items.extend(dst.pop());
        collect(job.join().unwrap(), &mut items);
        assert_eq!(items, [1]);
        assert_eq!(src.pop(), Some(2));
    });
}

#[test]
fn repeated_cursor_during_steal() {
    loom::model(|| {
        let (mut q, peer) = LocalQueue::new(1).unwrap();
        q.try_push(0).unwrap();
        let job = thread::spawn(move || peer.steal());
        let mut seen = vec![];
        // Two complete laps can reproduce both original cursor values
        // between the thief's initial load and its reservation attempt.
        for id in 1..=2 {
            seen.extend(q.pop());
            if let Err(rejected) = q.try_push(id) {
                seen.push(rejected.0);
            }
        }
        collect(job.join().unwrap(), &mut seen);
        seen.extend(q.pop());
        seen.sort_unstable();
        assert_eq!(seen, [0, 1, 2]);
    });
}

#[test]
fn sampled_space_survives_a_concurrent_steal() {
    loom::model(|| {
        let (mut q, peer) = LocalQueue::new(3).unwrap();
        q.try_push(1).unwrap();
        q.try_push(2).unwrap();
        let thief = thread::spawn(move || peer.steal());
        let budget = q.spare_capacity();
        assert!((1..=2).contains(&budget));
        for i in 0..budget {
            q.try_push(i + 3).unwrap();
        }
        assert_eq!(thief.join().unwrap(), Steal::Success(1));
        for i in (2..3 + budget).rev() {
            assert_eq!(q.pop(), Some(i));
        }
        assert_eq!(q.pop(), None);
    });
}

#[test]
fn replacement_at_the_same_tail_during_a_steal() {
    loom::model(|| {
        let (mut q, peer) = LocalQueue::new(2).unwrap();
        q.try_push(0).unwrap();
        let job = thread::spawn(move || peer.steal());
        let mut seen = Vec::new();
        for id in 1..=2 {
            seen.extend(q.pop());
            q.try_push(id).unwrap();
        }
        collect(job.join().unwrap(), &mut seen);
        seen.extend(q.pop());
        assert_eq!(q.pop(), None);
        seen.sort_unstable();
        assert_eq!(seen, [0, 1, 2]);
    });
}

#[test]
fn front_push_races_fifo_claim_and_slot_reuse() {
    loom::model(|| {
        let (mut q, peer) = LocalQueue::new(2).unwrap();
        q.try_push(Box::new(1)).unwrap();
        let thief = thread::spawn(move || peer.steal());
        let mut seen = vec![];
        if let Err(rejected) = q.try_push_front(Box::new(2)) {
            seen.push(rejected.0);
        }
        if let Err(rejected) = q.try_push(Box::new(3)) {
            seen.push(rejected.0);
        }
        collect(thief.join().unwrap(), &mut seen);
        while let Some(item) = q.pop() {
            seen.push(item);
        }
        seen.sort_unstable();
        assert_eq!(seen.into_iter().map(|v| *v).collect::<Vec<_>>(), [1, 2, 3]);
    });
}

#[test]
fn front_and_steal_can_repeat_the_head() {
    loom::model(|| {
        let (mut q, peer) = LocalQueue::new(1).unwrap();
        let thief = thread::spawn(move || peer.steal());
        let mut seen = vec![];
        for id in 0..2 {
            if let Err(rejected) = q.try_push_front(id) {
                seen.push(rejected.0);
            }
            seen.extend(q.pop());
        }
        collect(thief.join().unwrap(), &mut seen);
        seen.sort_unstable();
        assert_eq!(seen, [0, 1]);
    });
}

#[test]
fn front_push_then_pop_never_looks_empty_to_a_thief() {
    loom::model(|| {
        let (mut q, peer) = LocalQueue::new(2).unwrap();
        q.try_push(1).unwrap();
        let thief = thread::spawn(move || peer.steal());
        let pushed = q.try_push_front(2).is_ok();
        let popped = q.pop();
        match thief.join().unwrap() {
            Steal::Success(1) => assert_eq!(popped, pushed.then_some(2)),
            Steal::Success(2) => assert_eq!(popped, Some(1)),
            Steal::Retry => {
                assert!(pushed);
                assert_eq!(popped, Some(1));
                assert_eq!(q.pop(), Some(2));
            }
            other => panic!("the deque never emptied before a successful steal: {other:?}"),
        }
        assert_eq!(q.pop(), None);
    });
}

#[test]
fn claimed_slot_must_be_released_before_front_reuse() {
    for cap in [1, 2] {
        loom::model(move || {
            let (mut q, peer) = LocalQueue::new(cap).unwrap();
            q.try_push(Box::new(1)).unwrap();
            if cap == 2 {
                q.try_push(Box::new(2)).unwrap();
            }
            let mut guard = Reservation::acquire(&peer.0).unwrap();
            assert_eq!(guard.ready(), Some(cap));
            assert!(guard.claim(1));
            let owner = thread::spawn(move || {
                assert_eq!(q.pop().as_deref().copied(), (cap == 2).then_some(2));
                // A front push uses exactly the slot the thief is reading.
                let rejected = q.try_push_front(Box::new(3)).err();
                (q, rejected)
            });
            // SAFETY: the successful claim owns the first slot until drop.
            assert_eq!(*unsafe { peer.0.slots[0].read() }, 1);
            drop(guard);
            let (mut q, rejected) = owner.join().unwrap();
            if let Some(item) = rejected {
                q.try_push_front(item.0).unwrap();
            }
            assert_eq!(peer.steal(), Steal::Success(Box::new(3)));
            assert_eq!(q.pop(), None);
        });
    }
}
