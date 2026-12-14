//! One stack signal per blocking wait. A wake may race with entry into
//! the OS wait, and the stack storage must outlive the waking syscall.
use super::{Node, Target, WaitWord};
use std::{
    pin::{Pin, pin},
    ptr::NonNull,
    sync::atomic::{
        AtomicU32,
        Ordering::{Acquire, Relaxed, Release},
    },
};

const SPINNING: u32 = 0;
const PARKED: u32 = 1;
const WAKING: u32 = 2;
const DONE: u32 = 3;

pub(super) struct Signal {
    state: AtomicU32,
    #[cfg(not(target_os = "linux"))]
    thread: std::thread::Thread,
}

// Armed exactly while the stack signal can be reached by a notifier.
struct Registration<'a> {
    word: Pin<&'a WaitWord>,
    node: Pin<&'a Node>,
    signal: &'a Signal,
}
impl Drop for Registration<'_> {
    fn drop(&mut self) {
        if self.signal.state.load(Acquire) == DONE {
            return;
        }
        // Waking or unwinding before completion. If a notifier took our
        // pointer, wait for its last access before reclaiming the stack.
        let removed = self.word.lock().remove(&self.node);
        if removed.is_none() {
            while self.signal.state.load(Acquire) != DONE {
                std::hint::spin_loop()
            }
        }
    }
}

// The waking core reads the links and signals completion. Keep both
// together and separate from the blocking thread's active stack.
#[repr(C, align(64))]
struct Sleeper {
    node: Node,
    signal: Signal,
}

pub(super) fn wait(word: Pin<&WaitWord>, expected: u32) {
    let attempt = word.backoff.begin();
    let spin = attempt.should_spin();
    let sleeper = pin!(Sleeper {
        node: Node::new(),
        signal: Signal {
            state: AtomicU32::new(if spin { SPINNING } else { PARKED }),
            #[cfg(not(target_os = "linux"))]
            thread: std::thread::current(),
        }
    });
    let signal = &sleeper.signal;
    // SAFETY: Sleeper is pinned and never moves out its inline node.
    let node = unsafe { sleeper.as_ref().map_unchecked(|s| &s.node) };
    let mut q = word.lock();
    if word.value.load(Relaxed) != expected {
        return;
    }
    // SAFETY: node and signal are stable until registration drops. The
    // mutex publishes both to the notifier. No callback runs in this gap.
    unsafe { q.push(&node, Target::Thread(NonNull::from(signal))) }
    let _registration = Registration {
        word,
        node: node.as_ref(),
        signal,
    };
    drop(q);

    // Spin only after publishing the registration. Keep the private
    // signal independent of the value being observed by other waiters.
    if attempt.spin_until(|| signal.state.load(Acquire) == DONE) {
        return;
    }
    if !spin
        || signal
            .state
            .compare_exchange(SPINNING, PARKED, Relaxed, Relaxed)
            .is_ok()
    {
        while signal.state.load(Acquire) == PARKED {
            #[cfg(target_os = "linux")]
            super::futex::wait(&signal.state, PARKED);
            #[cfg(not(target_os = "linux"))]
            std::thread::park();
        }
    }
    // Registration::drop also waits out WAKING, including spurious wakes.
}

impl Signal {
    /// The caller must own the only notification of this registration.
    /// Its stack signal is valid until the release that publishes DONE.
    ///
    /// Do not take `&self` here. The waiter can reclaim the non-atomic
    /// thread handle immediately after DONE, before this function returns.
    pub(super) unsafe fn notify(ptr: NonNull<Self>) {
        // SAFETY: borrow just the atomic until the final release. The
        // waiter cannot leave while the state is SPINNING or PARKED.
        let state = unsafe { &(*ptr.as_ptr()).state };
        if state.load(Relaxed) == SPINNING
            && state
                .compare_exchange(SPINNING, DONE, Release, Relaxed)
                .is_ok()
        {
            return;
        }
        // Close the kernel-entry race before waking. Do not publish DONE
        // until both the OS and any borrow of the thread handle are done.
        state.store(WAKING, Release);
        #[cfg(target_os = "linux")]
        super::futex::wake(state);
        #[cfg(not(target_os = "linux"))]
        // SAFETY: WAKING keeps the handle live through unpark.
        unsafe {
            (*ptr.as_ptr()).thread.unpark()
        };
        state.store(DONE, Release);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn notification_before_park_closes_both_races() {
        for phase in [SPINNING, PARKED] {
            let signal = Signal {
                state: AtomicU32::new(phase),
                #[cfg(not(target_os = "linux"))]
                thread: std::thread::current(),
            };
            // SAFETY: sole notification of a live local signal.
            unsafe { Signal::notify(NonNull::from(&signal)) };
            assert_eq!(signal.state.load(Acquire), DONE);
            if phase == SPINNING {
                assert_eq!(
                    signal
                        .state
                        .compare_exchange(SPINNING, PARKED, Relaxed, Relaxed),
                    Err(DONE)
                );
            } else {
                #[cfg(target_os = "linux")]
                super::super::futex::wait(&signal.state, PARKED); // EAGAIN
                #[cfg(not(target_os = "linux"))]
                std::thread::park(); // consume the early token
            }
        }
    }
}
