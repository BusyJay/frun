//! Private to wheel operations. No holder can call user code, allocate,
//! suspend or wait for another wheel while holding this guard.
#[cfg(frun_loom)]
use loom::sync::{Mutex, atomic::AtomicBool};
#[cfg(not(frun_loom))]
use std::sync::{Mutex, atomic::AtomicBool};
use std::{
    cell::UnsafeCell,
    marker::PhantomData,
    ops::{Deref, DerefMut},
    sync::atomic::Ordering::{Acquire, Relaxed, Release},
};

pub(super) struct Lock<T> {
    held: AtomicBool,
    waiting: AtomicBool,
    queue: Mutex<()>,
    data: UnsafeCell<T>,
}

// SAFETY: only a successful false-to-true acquire grants access.
// The guard is exclusive and transfers T to the next owner by a
// release store. The waiting hint is not part of mutual exclusion.
unsafe impl<T: Send> Sync for Lock<T> {}

pub(super) struct Guard<'a, T>(&'a Lock<T>, PhantomData<*mut ()>);

impl<T> Lock<T> {
    pub(super) fn new(data: T) -> Self {
        // Some platforms allocate the native mutex on first use.
        // Initialize it at wheel creation, outside any registration.
        let queue = Mutex::new(());
        drop(queue.lock().unwrap());
        Self {
            held: AtomicBool::new(false),
            waiting: AtomicBool::new(false),
            queue,
            data: UnsafeCell::new(data),
        }
    }

    #[inline]
    pub(super) fn lock(&self) -> Guard<'_, T> {
        if self.waiting.load(Relaxed) || !self.try_acquire() {
            self.contended();
        }
        Guard(self, PhantomData)
    }

    #[inline]
    fn try_acquire(&self) -> bool {
        self.held
            .compare_exchange(false, true, Acquire, Relaxed)
            .is_ok()
    }

    #[cold]
    fn contended(&self) {
        // Only the front waiter retries. The rest may park on the
        // standard mutex. Discourage barging while the owner drains.
        let _turn = self.queue.lock().unwrap_or_else(|e| e.into_inner());
        self.waiting.store(true, Relaxed);
        #[cfg(not(frun_loom))]
        let mut backoff = frun_sync::RetryBackoff::default();
        while self.held.load(Relaxed) || !self.try_acquire() {
            #[cfg(frun_loom)]
            loom::thread::yield_now();
            #[cfg(not(frun_loom))]
            backoff.snooze();
        }
        self.waiting.store(false, Relaxed);
    }
}

impl<T> Deref for Guard<'_, T> {
    type Target = T;
    fn deref(&self) -> &T {
        // SAFETY: this borrow cannot outlive the exclusive guard.
        unsafe { &*self.0.data.get() }
    }
}

impl<T> DerefMut for Guard<'_, T> {
    fn deref_mut(&mut self) -> &mut T {
        // SAFETY: this unique guard borrow excludes all other access.
        unsafe { &mut *self.0.data.get() }
    }
}

impl<T> Drop for Guard<'_, T> {
    fn drop(&mut self) {
        self.0.held.store(false, Release);
    }
}

#[cfg(all(test, frun_loom))]
#[test]
fn gate_serializes_access_and_publishes_the_previous_write() {
    use loom::{cell::UnsafeCell as Tracked, sync::Arc, thread};

    loom::model(|| {
        let lock = Arc::new(Lock::new(Tracked::new(0usize)));
        let increment = |lock: &Lock<Tracked<usize>>| {
            let guard = lock.lock();
            guard.with_mut(|ptr| {
                // SAFETY: the guard is held across the whole access.
                // The tracked cell checks both exclusion and handoff.
                unsafe { *ptr += 1 };
            });
        };
        let peer = lock.clone();
        let other = thread::spawn(move || increment(&peer));
        increment(&lock);
        other.join().unwrap();
        // SAFETY: both writers have finished and the guard is held.
        lock.lock().with(|ptr| assert_eq!(unsafe { *ptr }, 2));
    });
}
