//! Poll ownership and notification for an allocated task.
#[cfg(frun_loom)]
use loom::{cell::UnsafeCell, sync::atomic::AtomicU8};
use std::sync::atomic::Ordering::{AcqRel, Acquire, Relaxed};
#[cfg(not(frun_loom))]
use std::{cell::UnsafeCell, sync::atomic::AtomicU8};

const IDLE: u8 = 0;
const QUEUED: u8 = 1;
const RUNNING: u8 = 2;
const NOTIFIED: u8 = RUNNING | QUEUED;
// Both 4 and 5 are terminal. Late wakes can set the low bit.
const CLOSED: u8 = 4;

pub(super) enum Return<T> {
    Idle,
    Requeue,
    Cancelled(T),
}

pub(super) struct Slot<T, M> {
    state: AtomicU8,
    // Set by the first pending poll, before the token can move to a peer.
    #[cfg(not(frun_loom))]
    pub(super) lane: AtomicU8,
    // Only the exclusive poll/cancel owner or final destructor can
    // touch this flag. It fits beside state in the header padding.
    future_live: UnsafeCell<bool>,
    work: UnsafeCell<Option<T>>,
    resume: UnsafeCell<Option<M>>,
}

// SAFETY: only the running owner, a successful claim, or the closer of
// an idle/queued task may access work. The idle wake winner alone takes
// resume, before it can publish the unique ready packet. Close never
// touches resume. All transfers use acquire-release transitions. No
// references escape the cells. Only the token owner or final destructor
// can access future_live, including during unwinding.
unsafe impl<T: Send, M: Send> Sync for Slot<T, M> {}

// SAFETY: the caller must own this cell for the entire operation.
// Only move values here. Destruction happens outside the borrow.
unsafe fn replace<T>(cell: &UnsafeCell<Option<T>>, value: Option<T>) -> Option<T> {
    #[cfg(frun_loom)]
    return cell.with_mut(|p| unsafe { std::mem::replace(&mut *p, value) });
    #[cfg(not(frun_loom))]
    unsafe {
        std::mem::replace(&mut *cell.get(), value)
    }
}

impl<T, M> Slot<T, M> {
    pub(super) fn new() -> Self {
        Self {
            state: AtomicU8::new(RUNNING),
            #[cfg(not(frun_loom))]
            lane: AtomicU8::new(0),
            future_live: UnsafeCell::new(true),
            work: UnsafeCell::new(None),
            resume: UnsafeCell::new(None),
        }
    }

    #[cfg(all(test, not(frun_loom)))]
    pub(super) fn notified(&self) -> bool {
        self.state.load(Relaxed) == NOTIFIED
    }

    /// # Safety
    /// The caller must hold the exclusive future token or be destroying
    /// the allocation. Never call from a wake or a losing close.
    pub(super) unsafe fn take_live(&self) -> bool {
        // SAFETY: token handoffs use acquire/release. No other path
        // accesses the flag, even when a close races a running poll.
        #[cfg(frun_loom)]
        return self
            .future_live
            .with_mut(|p| unsafe { std::mem::take(&mut *p) });
        #[cfg(not(frun_loom))]
        unsafe {
            std::mem::take(&mut *self.future_live.get())
        }
    }

    pub(super) fn wake(&self) -> Option<M> {
        // Even a coalesced wake releases preceding writes to the next
        // poll. Only Idle -> Queued transfers publication responsibility.
        if self.state.fetch_or(QUEUED, AcqRel) != IDLE {
            return None;
        }
        // SAFETY: the acquire observed the idle publication. No other
        // wake can win until the returned packet is published and run.
        unsafe { replace(&self.resume, None) }
    }

    /// # Safety
    /// Only the owner of the unique published packet may attempt a
    /// claim. A wake must finish taking resume before handing it off.
    pub(super) unsafe fn claim(&self) -> Option<T> {
        self.state
            .compare_exchange(QUEUED, RUNNING, AcqRel, Acquire)
            .ok()?;
        // SAFETY: the CAS acquired work and excluded a competing close.
        unsafe { replace(&self.work, None) }
    }

    /// Inline the common notified branch into the polling loop.
    ///
    /// # Safety
    /// Called once by the initial or successful poll owner returning
    /// Pending. The metadata closure must not panic or call user code.
    #[inline(always)]
    pub(super) unsafe fn pending(
        &self,
        work: T,
        local_wake: bool,
        metadata: impl FnOnce() -> M,
    ) -> Return<T> {
        // SAFETY: a close during Running delegates cleanup to us.
        let old = unsafe { replace(&self.work, Some(work)) };
        debug_assert!(old.is_none());
        // A notification cannot be revoked while this task is running.
        // Avoid constructing idle metadata on the self-wake path.
        if local_wake {
            // The poll already requested another turn. Publish work in
            // one transition. An owned wake racing this CAS sets NOTIFIED
            // and is acquired below. Close delegates cleanup to us.
            if self
                .state
                .compare_exchange(RUNNING, QUEUED, AcqRel, Acquire)
                .is_ok()
            {
                return Return::Requeue;
            }
        } else if self.state.load(Relaxed) == RUNNING {
            // SAFETY: any prior idle wake moved out the metadata before
            // publishing our packet. We still own both cells.
            let old = unsafe { replace(&self.resume, Some(metadata())) };
            debug_assert!(old.is_none());
            if self
                .state
                .compare_exchange(RUNNING, IDLE, AcqRel, Acquire)
                .is_ok()
            {
                return Return::Idle;
            }
            // SAFETY: failed publication leaves the metadata private.
            drop(unsafe { replace(&self.resume, None) });
        }
        if self
            .state
            .compare_exchange(NOTIFIED, QUEUED, AcqRel, Acquire)
            .is_ok()
        {
            return Return::Requeue;
        }
        // SAFETY: only a terminal close can prevent both transitions.
        // It observed a running owner, so we must destroy the payload.
        Return::Cancelled(unsafe { replace(&self.work, None) }.unwrap())
    }

    /// # Safety
    /// Only the running owner may finish. It must never publish another
    /// Pending state. A racing close can only delegate cleanup to us and
    /// a racing wake can only set the low notification bit.
    pub(super) unsafe fn finish(&self) {
        self.state
            .store(CLOSED, std::sync::atomic::Ordering::Release);
    }

    pub(super) fn close(&self) -> Option<T> {
        match self.state.swap(CLOSED, AcqRel) {
            // SAFETY: no poll owner remains, late claims must fail and
            // even an in-flight wake touches only the other cell.
            IDLE | QUEUED => unsafe { replace(&self.work, None) },
            _ => None,
        }
    }
}

#[cfg(all(test, not(frun_loom)))]
#[test]
fn idle_wake_transfers_metadata_once_and_running_wakes_coalesce() {
    let slot = Slot::new();
    // SAFETY: this thread is the initial poll owner.
    let idle = unsafe { slot.pending(Box::new(17), false, || Box::new(42)) };
    assert!(matches!(idle, Return::Idle));

    std::thread::scope(|scope| {
        let packet = slot.wake().unwrap();
        assert!(slot.wake().is_none());
        let task = &slot;
        scope.spawn(move || {
            assert_eq!(*packet, 42);
            // SAFETY: the idle wake completed before handing off the packet.
            let work = unsafe { task.claim() }.unwrap();
            assert_eq!(*work, 17);
            assert!(task.wake().is_none());
            assert!(task.wake().is_none());
            assert!(task.notified());
            // SAFETY: this thread owns the claim. A notified poll must
            // requeue its work without constructing idle metadata.
            let result = unsafe { task.pending(work, false, || unreachable!()) };
            assert!(matches!(result, Return::Requeue));
        });
    });
    assert_eq!(*slot.close().unwrap(), 17);
    assert!(slot.close().is_none());
    assert!(slot.wake().is_none());
}

#[cfg(frun_loom)]
mod tests {
    use super::*;
    use loom::{sync::Arc, thread};

    #[test]
    fn terminal_owner_excludes_close_and_wake() {
        loom::model(|| {
            let slot = Arc::new(Slot::<(), ()>::new());
            let peer = slot.clone();
            let wake = thread::spawn(move || peer.wake());
            let peer = slot.clone();
            let close = thread::spawn(move || peer.close());
            // SAFETY: this initial owner never publishes Pending.
            unsafe { slot.finish() };
            assert_eq!(wake.join().unwrap(), None);
            assert_eq!(close.join().unwrap(), None);
            assert_eq!(slot.wake(), None);
        });
    }

    #[test]
    fn concurrent_wakes_coalesce_across_pending() {
        loom::model(|| {
            let slot = Arc::new(Slot::new());
            let notify = || {
                let task = slot.clone();
                thread::spawn(move || task.wake())
            };
            let a = notify();
            let b = notify();
            // SAFETY: this is the initial owner.
            let result = unsafe { slot.pending(17, false, || 42) };
            let publishers = [a.join().unwrap(), b.join().unwrap()];
            let idle = matches!(result, Return::Idle);
            assert_eq!(
                publishers.into_iter().flatten().collect::<Vec<_>>(),
                if idle { vec![42] } else { vec![] }
            );
            // SAFETY: the only publisher has finished, including metadata.
            assert_eq!(unsafe { slot.claim() }, Some(17));
            assert_eq!(slot.close(), None);
        });
    }

    #[test]
    fn close_during_publication_or_claim_has_one_cleanup() {
        for local in [false, true] {
            loom::model(move || {
                let slot = Arc::new(Slot::new());
                let task = slot.clone();
                let close = thread::spawn(move || {
                    let closed = task.close();
                    if closed.is_some() {
                        // SAFETY: close acquired the idle or queued driver.
                        assert!(unsafe { task.take_live() });
                    }
                    closed
                });
                let task = slot.clone();
                let wake = thread::spawn(move || task.wake());
                // SAFETY: this is the sole initial publisher.
                let result = unsafe {
                    slot.pending(17, local, || {
                        assert!(!local);
                        42
                    })
                };
                assert!(!local || !matches!(result, Return::Idle));
                let metadata = wake.join().unwrap();
                let payload = match result {
                    Return::Cancelled(value) => Some(value),
                    Return::Idle if metadata.is_none() => None,
                    // SAFETY: one valid packet and the waker has returned.
                    _ => unsafe { slot.claim() },
                };
                if payload.is_some() {
                    // SAFETY: we claimed the packet or retained the driver.
                    assert!(unsafe { slot.take_live() });
                }
                let cleaned = close.join().unwrap();
                // SAFETY: both peers have joined and no packet survives.
                assert!(!unsafe { slot.take_live() });
                assert_eq!(
                    [payload, cleaned].into_iter().flatten().collect::<Vec<_>>(),
                    [17]
                );
                assert_eq!(slot.wake(), None);
                assert_eq!(slot.close(), None);
            });
        }
    }

    #[test]
    fn local_requeue_acquires_a_racing_external_notification() {
        use loom::sync::atomic::AtomicUsize;
        loom::model(|| {
            let slot = Arc::new(Slot::<usize, ()>::new());
            let data = Arc::new(AtomicUsize::new(0));
            let task = slot.clone();
            let written = data.clone();
            let wake = thread::spawn(move || {
                written.store(1, Relaxed);
                task.wake()
            });
            // SAFETY: this thread owns the poll and retains its packet.
            let result = unsafe { slot.pending(1, true, || unreachable!()) };
            assert!(matches!(result, Return::Requeue));
            // SAFETY: no other thread can claim the packet.
            assert_eq!(unsafe { slot.claim() }, Some(1));
            let seen = data.load(Relaxed);
            // SAFETY: the claim above gave us the next poll.
            let next = unsafe { slot.pending(2, false, || ()) };
            // A later wake must either make us requeue or win idle.
            if wake.join().unwrap().is_none() && matches!(next, Return::Idle) {
                assert_eq!(seen, 1);
            }
            assert_eq!(slot.close(), Some(2));
        });
    }

    #[test]
    fn queued_notification_synchronizes_with_claim() {
        check_coalesced_wake(QUEUED);
    }

    #[test]
    fn repeated_wake_while_notified_synchronizes_with_next_poll() {
        check_coalesced_wake(NOTIFIED);
    }

    fn check_coalesced_wake(initial: u8) {
        use loom::sync::atomic::AtomicUsize;
        loom::model(move || {
            let slot = Arc::new(Slot::<usize, ()>::new());
            slot.wake();
            let requeue = || {
                // SAFETY: the initial poll owns the data and calls this once.
                assert!(matches!(
                    unsafe { slot.pending(1, false, || ()) },
                    Return::Requeue
                ));
            };
            if initial == QUEUED {
                requeue();
            }
            assert_eq!(slot.state.load(Relaxed), initial);
            let data = Arc::new(AtomicUsize::new(0));
            let task = slot.clone();
            let written = data.clone();
            let wake = thread::spawn(move || {
                written.store(1, Relaxed);
                task.wake()
            });
            if initial == NOTIFIED {
                requeue();
            }
            // SAFETY: we own the unique requeued entry.
            assert_eq!(unsafe { slot.claim() }, Some(1));
            // Read before joining. Only the notification protocol may
            // carry the writer's store to this poll.
            let seen = data.load(Relaxed);
            // If the wake ran after claim it must have left a notification.
            // SAFETY: this thread just claimed the poll.
            let returned = unsafe { slot.pending(2, false, || ()) };
            if wake.join().unwrap().is_none() && matches!(returned, Return::Idle) {
                assert_eq!(seen, 1);
            }
            assert_eq!(slot.close(), Some(2));
        });
    }
}
