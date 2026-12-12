use super::*;
use std::{
    sync::{
        Arc, Barrier,
        atomic::{
            AtomicUsize,
            Ordering::{Acquire, Relaxed, Release},
        },
    },
    task::Wake,
    thread,
};

#[derive(Default)]
struct Counter(AtomicUsize);
impl Wake for Counter {
    fn wake(self: Arc<Self>) {
        self.0.fetch_add(1, Relaxed);
    }
}
fn poll(w: Pin<&mut Wait<'_>>, cx: &Waker) -> Poll<()> {
    w.poll(&mut Context::from_waker(cx))
}

#[test]
fn no_permits_and_mismatch() {
    let word = pin!(WaitWord::new(5));
    let w = word.as_ref();
    assert!(!w.wake_one());
    w.wake_all();
    let f = w.wait(5);
    w.atomic().store(6, Release);
    assert!(poll(pin!(f), Waker::noop()).is_ready());
    w.wait_blocking(5);
    let mut f = pin!(w.wait(6));
    assert!(poll(f.as_mut(), Waker::noop()).is_pending());
    assert!(w.wake_one());
    assert!(!w.wake_one());
    assert!(poll(f.as_mut(), Waker::noop()).is_ready());
    assert_eq!(w.atomic().load(Acquire), 6);
}

#[test]
fn replaces_waker_and_unlinks_cancelled_nodes() {
    let word = pin!(WaitWord::new(0));
    let w = word.as_ref();
    let a = Arc::<Counter>::default();
    let b = Arc::<Counter>::default();
    let mut waits: Vec<_> = (0..7).map(|_| Box::pin(w.wait(0))).collect();
    for f in &mut waits {
        assert!(poll(f.as_mut(), &a.clone().into()).is_pending());
    }
    drop(waits.remove(0));
    drop(waits.remove(2));
    waits.pop();
    for f in &mut waits {
        assert!(poll(f.as_mut(), &b.clone().into()).is_pending());
    }
    assert_eq!(Arc::strong_count(&a), 1);
    assert!(w.wake_one());
    assert_eq!(b.0.load(Relaxed), 1);
    w.wake_all();
    assert_eq!(b.0.load(Relaxed), 4);
    assert!(
        waits
            .iter_mut()
            .all(|f| poll(f.as_mut(), Waker::noop()).is_ready())
    );
    assert!(!w.wake_one());
}

struct Callback<F: Fn() + Send + Sync>(F);
impl<F: Fn() + Send + Sync> Wake for Callback<F> {
    fn wake(self: Arc<Self>) {
        (self.0)()
    }
}

#[test]
fn broadcast_snapshot_survives_reentry_and_cancellation() {
    let owner = Arc::pin(WaitWord::new(0));
    let w = owner.as_ref();
    let (tx, rx) = std::sync::mpsc::channel();
    thread::scope(|s| {
        let (release, resume) = std::sync::mpsc::channel();
        let first = Waker::from(Arc::new(Callback({
            let owner = owner.clone();
            let resume = std::sync::Mutex::new(resume);
            move || {
                assert!(!owner.as_ref().wake_one());
                tx.send(()).unwrap();
                resume.lock().unwrap().recv().unwrap();
            }
        })));
        let mut f = pin!(w.wait(0));
        let mut g = Box::pin(w.wait(0));
        let mut h = pin!(w.wait(0));
        assert!(poll(f.as_mut(), &first).is_pending());
        assert!(poll(g.as_mut(), Waker::noop()).is_pending());
        assert!(poll(h.as_mut(), Waker::noop()).is_pending());
        let waking = s.spawn(|| w.wake_all());
        rx.recv().unwrap();
        drop(g);
        let mut later = pin!(w.wait(0));
        assert!(poll(later.as_mut(), Waker::noop()).is_pending());
        release.send(()).unwrap();
        waking.join().unwrap();
        assert!(poll(h.as_mut(), Waker::noop()).is_ready());
        assert!(poll(later.as_mut(), Waker::noop()).is_pending());
        assert!(w.wake_one());
    });
}

#[test]
#[cfg(panic = "unwind")]
fn panicking_waker_leaves_no_dangling_sentinel() {
    let word = pin!(WaitWord::new(0));
    let w = word.as_ref();
    let mut first = pin!(w.wait(0));
    let mut last = pin!(w.wait(0));
    let panic = Waker::from(Arc::new(Callback(|| panic!("test"))));
    assert!(poll(first.as_mut(), &panic).is_pending());
    assert!(poll(last.as_mut(), Waker::noop()).is_pending());
    assert!(std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| w.wake_all())).is_err());
    assert!(poll(last.as_mut(), Waker::noop()).is_ready());
    assert!(!w.wake_one());
}

#[test]
fn thread_and_future_share_one_queue() {
    let word = pin!(WaitWord::new(0));
    let w = word.as_ref();
    thread::scope(|s| {
        let t = s.spawn(|| w.wait_blocking(0));
        while w.lock().head.is_none() {
            thread::yield_now();
        }
        let mut f = pin!(w.wait(0));
        assert!(poll(f.as_mut(), Waker::noop()).is_pending());
        w.wake_all();
        t.join().unwrap();
        assert!(poll(f.as_mut(), Waker::noop()).is_ready());
        assert!(!w.wake_one());
    });
}

#[test]
fn registration_and_drop_race_with_notification() {
    let word = pin!(WaitWord::new(0));
    let w = word.as_ref();
    let rendezvous = Barrier::new(2);
    let rounds = if cfg!(miri) { 4 } else { 2000 };
    thread::scope(|s| {
        s.spawn(|| {
            for i in 0..rounds {
                rendezvous.wait();
                w.atomic().store(1, Release);
                if i % 2 == 0 {
                    w.wake_one();
                } else {
                    w.wake_all();
                }
                rendezvous.wait();
            }
        });
        for i in 0..rounds {
            w.atomic().store(0, Release);
            let mut f = pin!(w.wait(0));
            let mut cancelled = Box::pin(w.wait(0));
            rendezvous.wait();
            let pending = poll(f.as_mut(), Waker::noop()).is_pending();
            if i % 2 != 0 {
                let _ = poll(cancelled.as_mut(), Waker::noop());
            }
            drop(cancelled);
            rendezvous.wait();
            if pending {
                assert!(poll(f.as_mut(), Waker::noop()).is_ready());
            }
            assert!(!w.wake_one());
        }
    });
}

#[test]
fn concurrent_queue_access() {
    let word = pin!(WaitWord::new(0));
    let w = word.as_ref();
    let rounds = if cfg!(miri) { 3 } else { 5000 };
    thread::scope(|s| {
        for _ in 0..4 {
            s.spawn(|| {
                for _ in 0..rounds {
                    let mut f = pin!(w.wait(0));
                    assert!(poll(f.as_mut(), Waker::noop()).is_pending());
                    w.wake_all();
                }
            });
        }
    });
    assert!(!w.wake_one());
}

#[test]
fn wait_can_move_between_workers_while_pinned() {
    let word = pin!(WaitWord::new(7));
    let w = word.as_ref();
    let mut f = Box::pin(w.wait(7));
    assert!(poll(f.as_mut(), Waker::noop()).is_pending());
    thread::scope(|s| {
        s.spawn(move || {
            assert!(w.wake_one());
            assert!(poll(f.as_mut(), Waker::noop()).is_ready());
        })
        .join()
        .unwrap();
    });
}

#[test]
fn waker_drop_can_reenter_queue() {
    struct OnDrop(Pin<Arc<WaitWord>>);
    impl Wake for OnDrop {
        fn wake(self: Arc<Self>) {
            panic!("only the destructor should run")
        }
    }
    impl Drop for OnDrop {
        fn drop(&mut self) {
            self.0.as_ref().wake_one();
        }
    }
    let word = Arc::pin(WaitWord::new(0));
    let w = word.as_ref();
    let mut f = Box::pin(w.wait(0));
    let callback = || Waker::from(Arc::new(OnDrop(word.clone())));
    assert!(poll(f.as_mut(), &callback()).is_pending());
    // Replacing the last reference to the first waker wakes the same wait.
    assert!(poll(f.as_mut(), Waker::noop()).is_pending());
    assert!(poll(f.as_mut(), &callback()).is_ready());
    let mut cancelled = Box::pin(w.wait(0));
    assert!(poll(cancelled.as_mut(), &callback()).is_pending());
    drop(cancelled);
    assert!(!w.wake_one());
}

#[test]
fn repeated_blocking_handoff() {
    let word = pin!(WaitWord::new(0));
    let w = word.as_ref();
    let rounds = if cfg!(miri) { 4 } else { 1000 };
    thread::scope(|s| {
        s.spawn(|| {
            for _ in 0..rounds {
                while w.atomic().load(Acquire) == 0 {
                    w.wait_blocking(0)
                }
                w.atomic().store(0, Release);
                w.wake_one();
            }
        });
        for _ in 0..rounds {
            w.atomic().store(1, Release);
            w.wake_one();
            while w.atomic().load(Acquire) == 1 {
                w.wait_blocking(1)
            }
        }
    });
    assert!(!w.wake_one());
}
