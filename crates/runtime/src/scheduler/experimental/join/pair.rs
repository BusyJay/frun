//! One allocation with exactly two non-cloneable owners.
//! A live owner can be shared by reference but cannot be downgraded.
#[cfg(frun_loom)]
use super::join_slot::State;
#[cfg(not(frun_loom))]
use super::slot::State;
use std::{ops::Deref, ptr::NonNull};

struct Pair<T: ?Sized> {
    state: State,
    value: T,
}

// Keep the constructor and pointer private. Only split creates owners.
pub(super) struct Half<T: ?Sized, const DRIVER: bool = false>(NonNull<Pair<T>>);

// SAFETY: both owners expose shared access only. Either thread can
// become responsible for destroying the value after the other leaves.
unsafe impl<T: ?Sized + Send + Sync, const DRIVER: bool> Send for Half<T, DRIVER> {}
// SAFETY: shared borrows keep their owner alive and require a Sync value.
unsafe impl<T: ?Sized + Send + Sync, const DRIVER: bool> Sync for Half<T, DRIVER> {}

impl<T> Pair<T> {
    fn allocate(value: T) -> NonNull<Self> {
        let pair = Box::new(Self {
            state: State::new(),
            value,
        });
        NonNull::new(Box::into_raw(pair)).unwrap()
    }
}

#[cfg(not(frun_loom))]
use super::{Execute, Job, ResultAccess};

#[cfg(not(frun_loom))]
pub(super) fn split<F>(job: Job<F>) -> (Half<dyn ResultAccess<F::Output>>, Half<dyn Execute, true>)
where
    F: Future + Send + 'static,
    F::Output: Send + 'static,
{
    let ptr = Pair::allocate(job);
    // Coerce the same pointer to two views of the unsized tail. Both
    // carry the original Job's layout and destructor in their vtables.
    // No other pointer to the allocation escapes.
    (Half(ptr), Half(ptr))
}

impl<T: ?Sized, const DRIVER: bool> Half<T, DRIVER> {
    pub(super) fn state(&self) -> &State {
        // SAFETY: this owner keeps the allocation alive for the borrow.
        unsafe { &self.0.as_ref().state }
    }
}

impl<T: ?Sized, const DRIVER: bool> Deref for Half<T, DRIVER> {
    type Target = T;

    fn deref(&self) -> &T {
        // SAFETY: the returned borrow cannot outlive this owner.
        unsafe { &self.0.as_ref().value }
    }
}

impl<T: ?Sized, const DRIVER: bool> Drop for Half<T, DRIVER> {
    fn drop(&mut self) {
        // SAFETY: split creates one of each role. Each releases once,
        // with no subsequent use unless it acquires the other release.
        // The driver has finished preparing the payload before release.
        if unsafe { self.state().release(DRIVER) } {
            // SAFETY: the load or exchange acquired the peer's final
            // release, including all uses through that owner. Only this
            // owner reconstructs the box, with its original provenance,
            // dynamic layout and drop glue. No borrows survive either drop.
            let pair = unsafe { Box::from_raw(self.0.as_ptr()) };
            // Either owner may drop an unclaimed output, including
            // during another task's unwind. Contain its destructor.
            #[cfg(not(frun_loom))]
            super::isolate(|| drop(pair));
            // Loom destructors contain assertions that must propagate.
            #[cfg(frun_loom)]
            drop(pair);
        }
    }
}

#[cfg(frun_loom)]
#[test]
fn both_owners_finish_before_the_unique_destructor() {
    use loom::{
        sync::{
            Arc,
            atomic::{AtomicBool, AtomicUsize},
        },
        thread,
    };
    use std::sync::atomic::Ordering::Relaxed;

    trait Write: Send + Sync {
        fn mark(&self, id: usize);
    }

    struct Probe {
        written: [AtomicBool; 2],
        drops: Arc<AtomicUsize>,
    }

    impl Write for Probe {
        fn mark(&self, id: usize) {
            self.written[id].store(true, Relaxed);
        }
    }

    impl Drop for Probe {
        fn drop(&mut self) {
            for flag in &self.written {
                assert!(flag.load(Relaxed));
            }
            assert_eq!(self.drops.fetch_add(1, Relaxed), 0);
        }
    }

    loom::model(|| {
        let drops = Arc::new(AtomicUsize::new(0));
        let ptr = Pair::allocate(Probe {
            written: std::array::from_fn(|_| AtomicBool::new(false)),
            drops: drops.clone(),
        });
        let first = Half::<_, true>(ptr);
        let second: Half<dyn Write> = Half(ptr);
        let other = thread::spawn(move || {
            first.mark(0);
            drop(first);
        });
        second.mark(1);
        drop(second);
        other.join().unwrap();
        assert_eq!(drops.load(Relaxed), 1);
    });
}

#[cfg(frun_loom)]
#[test]
fn release_during_preparation_destroys_result_once() {
    use super::join_slot::Slot;
    use loom::{
        sync::{Arc, atomic::AtomicUsize},
        thread,
    };
    use std::sync::atomic::Ordering::Relaxed;

    struct Output(Arc<AtomicUsize>);
    impl Drop for Output {
        fn drop(&mut self) {
            assert_eq!(self.0.fetch_add(1, Relaxed), 0);
        }
    }

    loom::model(|| {
        let drops = Arc::new(AtomicUsize::new(0));
        let value = Output(drops.clone());
        let ptr = Pair::allocate(Slot::new());
        let reader = Half::<_, false>(ptr);
        let driver = Half::<_, true>(ptr);
        let worker = thread::spawn(move || {
            // SAFETY: the sole driver uses this pair's state and releases
            // immediately after preparing the non-panicking result.
            let wake = unsafe { driver.prepare(driver.state(), value) };
            drop(driver);
            assert!(wake.is_none());
        });
        // No waiter was registered. Drop can race either phase of completion.
        drop(reader);
        worker.join().unwrap();
        assert_eq!(drops.load(Relaxed), 1);
    });
}
