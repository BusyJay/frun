//! Asymmetric single-reader result handoff. See RFC 0006.
#[cfg(frun_loom)]
use loom::{cell::UnsafeCell, sync::atomic::AtomicU8};
#[cfg(not(frun_loom))]
use std::{cell::UnsafeCell, sync::atomic::AtomicU8};
use std::{
    sync::atomic::Ordering::{AcqRel, Acquire, Relaxed, Release},
    task::{Poll, Waker},
};

const OPEN: u8 = 0;
const WAITING: u8 = 1;
const REGISTERING: u8 = 2;
const COMPLETING: u8 = 3;
// A terminal value both relinquishes the first owner and
// identifies it. Only the other owner can ever observe that release.
const READY: u8 = 4;
const DETACHED: u8 = 5;

pub(super) struct State(AtomicU8);

impl State {
    pub(super) fn new() -> Self {
        Self(AtomicU8::new(OPEN))
    }

    /// # Safety
    /// Called once at the end of each owner's lifetime. A driver must
    /// first prepare its result. The caller must never touch the pair
    /// again unless this returns true, granting unique destruction.
    pub(super) unsafe fn release(&self, driver: bool) -> bool {
        let terminal = if driver { READY } else { DETACHED };
        self.0.load(Acquire) >= READY || self.0.swap(terminal, AcqRel) >= READY
    }
}

enum Payload<T> {
    Empty,
    Waiting(Waker),
    Ready(Option<T>),
}

impl<T> Payload<T> {
    fn waiter(self) -> Option<Waker> {
        match self {
            Self::Waiting(w) => Some(w),
            _ => None,
        }
    }
}

pub(super) struct Slot<T> {
    data: UnsafeCell<Payload<T>>,
}

// SAFETY: REGISTERING and COMPLETING grant exclusive access. After
// READY only the unique reader can touch the payload. The reader and
// driver transfer owned values and never expose references to the cell.
unsafe impl<T: Send> Sync for Slot<T> {}

fn pause() {
    #[cfg(frun_loom)]
    loom::thread::yield_now();
    #[cfg(not(frun_loom))]
    std::hint::spin_loop();
}

impl<T> Slot<T> {
    pub fn new() -> Self {
        Self {
            data: UnsafeCell::new(Payload::Empty),
        }
    }

    // SAFETY: the caller must own the cell for this entire call.
    // Internal closures only move data. No user callbacks or drops.
    unsafe fn access<R>(&self, f: impl FnOnce(&mut Payload<T>) -> R) -> R {
        #[cfg(frun_loom)]
        return self.data.with_mut(|p| unsafe { f(&mut *p) });
        #[cfg(not(frun_loom))]
        unsafe {
            f(&mut *self.data.get())
        }
    }

    // Only OPEN and WAITING are claimable. A reader may discover
    // terminal publication before or during its registration attempt.
    fn claim(state: &State, owner: u8) -> bool {
        loop {
            let phase = state.0.load(Acquire);
            match phase {
                OPEN | WAITING => {
                    if state
                        .0
                        .compare_exchange(phase, owner, Acquire, Relaxed)
                        .is_ok()
                    {
                        return true;
                    }
                }
                READY | DETACHED => return false,
                _ => pause(),
            }
        }
    }

    /// # Safety
    /// Only the second owner to release may clear the slot. Neither
    /// owner may access its contents again. Wakers have no slot access.
    pub(super) unsafe fn clear(&self) {
        // SAFETY: the second release acquired the other owner's final
        // writes. Remove the value before running any user destructor.
        let value = unsafe { self.access(|p| std::mem::replace(p, Payload::Empty)) };
        drop(value);
    }

    /// # Safety
    /// Only the unique driver may prepare, at most once, with the
    /// state of this same allocation. Release the driver before waking.
    pub unsafe fn prepare(&self, state: &State, value: T) -> Option<Waker> {
        if !Self::claim(state, COMPLETING) {
            // The reader has already released. No waiter remains.
            return None;
        }
        // SAFETY: COMPLETING excludes the reader until READY is visible.
        let old = unsafe { self.access(|p| std::mem::replace(p, Payload::Ready(Some(value)))) };
        // Leave COMPLETING in place. The driver release publishes READY.
        // A concurrent detach can set DETACHED without touching data.
        old.waiter()
    }

    /// # Safety
    /// Requires the unique reader and the state of this allocation.
    pub unsafe fn poll(&self, state: &State, waker: &Waker) -> Poll<T> {
        if state.0.load(Acquire) != READY {
            let next = Payload::Waiting(waker.clone());
            if Self::claim(state, REGISTERING) {
                // SAFETY: REGISTERING excludes publication. Drop the
                // old waker only after giving up ownership.
                let old = unsafe { self.access(|p| std::mem::replace(p, next)) };
                state.0.store(WAITING, Release);
                drop(old);
                return Poll::Pending;
            }
        }
        // SAFETY: READY is terminal. The publication was acquired
        // by the initial load or by the load in claim.
        unsafe {
            self.access(|p| {
                let Payload::Ready(value) = p else {
                    unreachable!()
                };
                value.take().map_or(Poll::Pending, Poll::Ready)
            })
        }
    }

    /// # Safety
    /// Requires the unique reader and the state of this allocation.
    pub unsafe fn detach(&self, state: &State) -> Option<Waker> {
        if state.0.load(Relaxed) != WAITING
            || state
                .0
                .compare_exchange(WAITING, REGISTERING, Acquire, Relaxed)
                .is_err()
        {
            return None;
        }
        // SAFETY: REGISTERING acquired the waiter before publication.
        let old = unsafe { self.access(|p| std::mem::replace(p, Payload::Empty)) };
        state.0.store(OPEN, Release);
        old.waiter()
    }
}

#[cfg(frun_loom)]
mod tests {
    use super::*;
    use loom::{
        sync::{Arc, atomic::AtomicUsize},
        thread,
    };
    use std::{sync::Arc as StdArc, task::Wake};

    struct Count(AtomicUsize);
    impl Wake for Count {
        fn wake(self: StdArc<Self>) {
            self.0.fetch_add(1, Relaxed);
        }
    }

    fn race(registered: bool, detach: bool) {
        loom::model(move || {
            let slot = Arc::new(Slot::new());
            let state = Arc::new(State::new());
            let first = StdArc::new(Count(AtomicUsize::new(0)));
            let last = StdArc::new(Count(AtomicUsize::new(0)));
            if registered {
                // SAFETY: the model thread is the only reader throughout.
                assert!(unsafe { slot.poll(&state, &Waker::from(first.clone())) }.is_pending());
            }

            let driver = slot.clone();
            let publisher = state.clone();
            let worker = thread::spawn(move || {
                // SAFETY: exactly one publication on the worker.
                let wake = unsafe { driver.prepare(&publisher, 42) };
                // SAFETY: the only driver has finished writing.
                unsafe { publisher.release(true) };
                if let Some(waker) = wake {
                    waker.wake();
                }
            });
            if detach {
                // SAFETY: the reader stops polling before withdrawal.
                let retired = unsafe { slot.detach(&state) };
                // SAFETY: the unique reader has withdrawn its waiter.
                unsafe { state.release(false) };
                worker.join().unwrap();
                assert_eq!(first.0.load(Relaxed) + usize::from(retired.is_some()), 1);
                return;
            }

            // SAFETY: no other reader can poll or detach.
            let polled = unsafe { slot.poll(&state, &Waker::from(last.clone())) };
            worker.join().unwrap();
            if polled.is_pending() {
                assert_eq!(first.0.load(Relaxed), 0);
                assert_eq!(last.0.load(Relaxed), 1);
                // SAFETY: still the sole reader, after publication.
                assert_eq!(unsafe { slot.poll(&state, Waker::noop()) }, Poll::Ready(42));
            } else {
                assert_eq!(polled, Poll::Ready(42));
                assert_eq!(last.0.load(Relaxed), 0);
            }
            assert_eq!(StdArc::strong_count(&first), 1);
            assert_eq!(StdArc::strong_count(&last), 1);
        });
    }

    #[test]
    fn register_or_take() {
        race(false, false);
    }

    #[test]
    fn replace_or_take() {
        race(true, false);
    }

    #[test]
    fn withdraw_or_wake() {
        race(true, true);
    }
}
