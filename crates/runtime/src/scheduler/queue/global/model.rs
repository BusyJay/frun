use super::producer::Permit;
use super::*;
use loom::{sync::Arc, thread};
use std::time::Duration;

#[test]
fn concurrent_claims_and_boundary_handoff() {
    loom::model(|| {
        let q = Arc::new(GlobalQueue::with_block_size(2).unwrap());
        for i in 0..3 {
            q.push(i);
        }
        let peer = q.clone();
        let t = thread::spawn(move || peer.pop().unwrap());
        let mut dst = Vec::with_capacity(2);
        q.pop_batch(&mut dst, 2);
        let single = t.join().unwrap();
        match single {
            0 => {
                assert_eq!(dst, [1]);
                assert_eq!(q.pop(), Some(2));
            }
            2 => assert_eq!(dst, [0, 1]),
            _ => unreachable!(),
        }
        assert_eq!(q.pop(), None);
    });
}

#[test]
fn paced_reader_can_lose_the_next_ticket_to_a_peer() {
    loom::model(|| {
        let q = Arc::new(GlobalQueue::with_block_size(4).unwrap());
        q.push(0);
        q.push(1);
        assert_eq!(
            q.take(3, Duration::ZERO, |i| {
                if i == 0 {
                    q.push(2);
                }
            }),
            2
        );
        let peer = q.clone();
        let t = thread::spawn(move || peer.pop());
        let mut dst = Vec::with_capacity(2);
        q.pop_batch(&mut dst, 2);
        dst.extend(t.join().unwrap());
        assert_eq!(dst, [2]);
        assert_eq!(q.pop(), None);
    });
}

#[test]
fn prefix_publication_races_the_last_move_and_rollover() {
    loom::model(|| {
        let q = Arc::new(GlobalQueue::with_block_size(3).unwrap());
        for i in 0..4 {
            q.push(i);
        }
        assert_eq!(q.pop(), Some(0));
        assert_eq!(q.pop(), Some(1));
        // The owner of slot two can publish a two-slot prefix and
        // pause before its final exchange. Retirement still needs it.
        let peer = q.clone();
        let t = thread::spawn(move || peer.pop().unwrap());
        let pair = [q.pop().unwrap(), t.join().unwrap()];
        assert!(pair == [2, 3] || pair == [3, 2]);
        assert_eq!(q.pop(), None);
    });
}

#[test]
fn delayed_writer_races_rollover() {
    loom::model(|| {
        let q = Arc::new(GlobalQueue::with_block_size(1).unwrap());
        let ticket = q.cursors.reserve(&mut Permit::new());
        q.push(1);
        q.push(2);
        // Freeze the first reader immediately after its successful
        // claim. Two polling readers can yield to each other forever
        // in Loom, even in a single-flag publication model.
        let old = q.head.load(Acquire);
        assert_eq!(
            q.cursors.claimed.compare_exchange(0, 1, Relaxed, Relaxed),
            Ok(0)
        );
        let reader = q.clone();
        let next = thread::spawn(move || reader.pop().unwrap());
        // SAFETY: the publisher owns ticket zero and must walk back
        // through block one while the reader can move the head there.
        unsafe { q.publish_slow(ticket, 0) };
        // SAFETY: the unreported claim pins old. Resume the reader
        // after publication, racing its completion with retirement.
        unsafe {
            assert!((*old).ready(0));
            assert_eq!(Slot::at(&(*old).slots, 0).read(), 0);
            q.finish_batch(old, 0, 1);
        }
        assert_eq!(next.join().unwrap(), 1);
        assert_eq!(q.pop(), Some(2));
        assert_eq!(q.pop(), None);
    });
}

#[test]
fn publication_can_follow_a_claim() {
    loom::model(|| {
        let q = Arc::new(GlobalQueue::with_block_size(1).unwrap());
        let ticket = q.cursors.reserve(&mut Permit::new());
        let peer = q.clone();
        // SAFETY: only this thread receives the unpublished ticket.
        let t = thread::spawn(move || unsafe { peer.publish_slow(ticket, 7) });
        assert_eq!(q.pop(), Some(7));
        t.join().unwrap();
    });
}

#[test]
fn refill_races_a_thief_without_losing_tasks() {
    use crate::scheduler::{
        queue::{LocalQueue, Steal},
        worker::WorkerQueues,
    };
    loom::model(|| {
        let global = GlobalQueue::with_block_size(3).unwrap();
        for id in 0..global.block_size() {
            global.push(id);
        }
        let (local, peer) = LocalQueue::new(2).unwrap();
        let mut worker = WorkerQueues::new(local, &global, &[], 0);
        let thief = thread::spawn(move || peer.steal());
        assert_eq!(worker.next_task(), Steal::Success(0));
        let stolen = thief.join().unwrap();
        assert_eq!(worker.next_task(), Steal::Success(1));
        match stolen {
            Steal::Success(2) => {}
            Steal::Empty => assert_eq!(worker.next_task(), Steal::Success(2)),
            other => panic!("unexpected result {other:?}"),
        }
        // Both ends must be reusable after draining the contested refill.
        worker.try_push(3).unwrap();
        worker.try_push_front(4).unwrap();
        assert_eq!(worker.next_task(), Steal::Success(3));
        assert_eq!(worker.next_task(), Steal::Success(4));
        assert_eq!(worker.next_task(), Steal::Empty);
    });
}

#[test]
fn registering_a_new_tail_visitor_races_retirement() {
    tail_registration_races_retirement(false);
}

#[test]
fn reusing_a_tail_visitor_races_retirement() {
    tail_registration_races_retirement(true);
}

fn tail_registration_races_retirement(reuse: bool) {
    loom::model(move || {
        let q = Arc::new(GlobalQueue::with_block_size(1).unwrap());
        q.push(0);
        assert_eq!(q.pop(), Some(0));

        // Keep the writer's slow path off the visitor's shard so only
        // the reuse case starts registration with an idle record.
        let index = visitors::shard() ^ 1;
        if reuse {
            drop(q.protect(&q.tail, index));
        }
        let (done, retired) = loom::sync::mpsc::channel();
        let peer = q.clone();
        let visitor = thread::spawn(move || {
            let visit = peer.protect(&peer.tail, index);
            // Only synchronize after validation. Keep the visit live
            // through the scan, including when it pinned the old tail.
            retired.recv().unwrap();
            if visit.ptr == peer.tail.load(SeqCst) {
                assert_eq!(peer.pool.len(), 1);
                assert_eq!(visit.block().base, 1);
            } else {
                assert_eq!(peer.pool.len(), 0);
                assert_eq!(visit.block().base, 0);
            }
            assert!(visit.block().ready(0));
        });
        q.push(1);
        assert_eq!(q.pop(), Some(1));
        done.send(()).unwrap();
        visitor.join().unwrap();
        assert_eq!(q.pool.len(), 1);
        assert_eq!(q.pop(), None);
    });
}

#[test]
fn clearing_a_tail_visit_races_the_retirement_scan() {
    loom::model(|| {
        let q = Arc::new(GlobalQueue::with_block_size(1).unwrap());
        q.push(0);
        let visit = q.protect(&q.tail, 0);
        q.push(1);
        assert_eq!(q.pop(), Some(0));
        let peer = q.clone();
        let t = thread::spawn(move || assert_eq!(peer.pop(), Some(1)));
        assert!(visit.block().ready(0));
        drop(visit);
        t.join().unwrap();
        assert_eq!(q.pool.len(), 1);
        assert_eq!(q.pop(), None);
    });
}
