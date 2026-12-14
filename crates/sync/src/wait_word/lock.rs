//! The queue mutex must never depend on a WaitWord or an executor.

use std::cell::UnsafeCell;
use std::marker::{PhantomData, PhantomPinned};
use std::ops::{Deref, DerefMut};
use std::pin::Pin;

pub(super) struct Lock<T> {
    raw: os::Raw,
    value: UnsafeCell<T>,
    _pin: PhantomPinned,
}

// SAFETY: only a guard accesses the data. Ownership of the guard is
// exclusive and the native lock synchronizes transfers across threads.
unsafe impl<T: Send> Sync for Lock<T> {}

impl<T> Lock<T> {
    pub(super) const fn new(value: T) -> Self {
        Self {
            raw: os::Raw::new(),
            value: UnsafeCell::new(value),
            _pin: PhantomPinned,
        }
    }
    #[inline]
    pub(super) fn lock(self: Pin<&Self>) -> Guard<'_, T> {
        // SAFETY: raw is private, initialized only here and stays pinned
        // until the owning lock is dropped.
        let lock = self.get_ref();
        let guard = lock.raw.lock();
        Guard {
            lock,
            _guard: guard,
            _thread: PhantomData,
        }
    }
}

pub(super) struct Guard<'a, T> {
    lock: &'a Lock<T>,
    _guard: os::Guard<'a>,
    _thread: PhantomData<*mut ()>,
}

impl<T> Deref for Guard<'_, T> {
    type Target = T;
    fn deref(&self) -> &T {
        // SAFETY: this guard keeps all other threads out.
        unsafe { &*self.lock.value.get() }
    }
}
impl<T> DerefMut for Guard<'_, T> {
    fn deref_mut(&mut self) -> &mut T {
        // SAFETY: the unique borrow of the guard excludes other accesses.
        unsafe { &mut *self.lock.value.get() }
    }
}

#[cfg(target_os = "linux")]
mod os {
    use crate::wait_word::futex;
    use std::sync::atomic::{
        AtomicU32,
        Ordering::{Acquire, Relaxed, Release},
    };
    const FREE: u32 = 0;
    const HELD: u32 = 1;
    const CONTENDED: u32 = 2;
    pub(super) struct Raw(AtomicU32);
    pub(super) struct Guard<'a>(&'a AtomicU32);

    impl Raw {
        pub(super) const fn new() -> Self {
            Self(AtomicU32::new(FREE))
        }
        #[inline]
        pub(super) fn lock(&self) -> Guard<'_> {
            if self
                .0
                .compare_exchange(FREE, HELD, Acquire, Relaxed)
                .is_err()
            {
                self.contended()
            }
            Guard(&self.0)
        }
        #[cold]
        fn contended(&self) {
            // A woken thread must acquire as CONTENDED so its unlock
            // continues the wake chain even when newcomers barge in.
            while self.0.load(Relaxed) == CONTENDED || self.0.swap(CONTENDED, Acquire) != FREE {
                futex::wait(&self.0, CONTENDED);
            }
        }
    }
    impl Drop for Guard<'_> {
        #[inline]
        fn drop(&mut self) {
            if self.0.swap(FREE, Release) == CONTENDED {
                futex::wake(self.0)
            }
        }
    }
}

#[cfg(all(unix, not(target_os = "linux")))]
mod os {
    use std::{cell::UnsafeCell, mem::MaybeUninit, sync::Once};
    pub(super) struct Raw {
        init: Once,
        mutex: UnsafeCell<MaybeUninit<libc::pthread_mutex_t>>,
    }
    pub(super) struct Guard<'a>(&'a Raw);
    impl Raw {
        pub(super) const fn new() -> Self {
            Self {
                init: Once::new(),
                mutex: UnsafeCell::new(MaybeUninit::uninit()),
            }
        }
        fn ptr(&self) -> *mut libc::pthread_mutex_t {
            self.mutex.get().cast()
        }
        pub(super) fn lock(&self) -> Guard<'_> {
            self.init.call_once(|| {
                // SAFETY: the enclosing lock is pinned before first use.
                // Once supplies exclusive initialization and publication.
                let rc = unsafe { libc::pthread_mutex_init(self.ptr(), std::ptr::null()) };
                assert_eq!(rc, 0, "pthread_mutex_init failed");
            });
            // SAFETY: successful initialization and a live pinned owner.
            if unsafe { libc::pthread_mutex_lock(self.ptr()) } != 0 {
                std::process::abort()
            }
            Guard(self)
        }
    }
    impl Drop for Guard<'_> {
        fn drop(&mut self) {
            // SAFETY: the outer guard cannot migrate and owns the lock.
            if unsafe { libc::pthread_mutex_unlock(self.0.ptr()) } != 0 {
                std::process::abort()
            }
        }
    }
    impl Drop for Raw {
        fn drop(&mut self) {
            // SAFETY: no guards survive, and failed initialization poisons
            // the Once without marking it complete.
            if self.init.is_completed() && unsafe { libc::pthread_mutex_destroy(self.ptr()) } != 0 {
                std::process::abort()
            }
        }
    }
}

#[cfg(not(unix))]
mod os {
    pub(super) struct Raw(std::sync::Mutex<()>);
    pub(super) type Guard<'a> = std::sync::MutexGuard<'a, ()>;
    impl Raw {
        pub(super) const fn new() -> Self {
            Self(std::sync::Mutex::new(()))
        }
        pub(super) fn lock(&self) -> Guard<'_> {
            self.0.lock().unwrap_or_else(|e| e.into_inner())
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::{pin::pin, sync::Barrier, thread};

    #[test]
    fn contenders_publish_all_updates() {
        let data = pin!(Lock::new(0usize));
        let lock = data.as_ref();
        let rounds = if cfg!(miri) { 4 } else { 10_000 };
        let start = Barrier::new(5);
        thread::scope(|s| {
            let first = lock.lock();
            for _ in 0..4 {
                s.spawn(|| {
                    start.wait();
                    for _ in 0..rounds {
                        *lock.lock() += 1;
                    }
                });
            }
            start.wait();
            thread::yield_now();
            drop(first);
        });
        assert_eq!(*lock.lock(), rounds * 4);
    }
}
