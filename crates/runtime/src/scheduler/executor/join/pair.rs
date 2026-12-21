//! Reader and driver release the payload independently of task references.
#[cfg(frun_loom)]
use super::join_slot::{Slot, State};
#[cfg(not(frun_loom))]
use super::slot::{Slot, State};

pub(super) struct Pair<T> {
    pub(super) state: State,
    pub(super) slot: Slot<T>,
}

impl<T> Pair<T> {
    pub(super) fn new() -> Self {
        Self {
            state: State::new(),
            slot: Slot::new(),
        }
    }

    /// # Safety
    /// Each logical owner must release exactly once after its last
    /// access. The driver must prepare its result before releasing.
    pub(super) unsafe fn release(&self, driver: bool) {
        // SAFETY: these are the only two logical owners. Only the one
        // observing the other release can ever touch the payload again.
        if unsafe { self.state.release(driver) } {
            // SAFETY: the peer's final access happens before this call.
            let clear = || unsafe { self.slot.clear() };
            #[cfg(not(frun_loom))]
            super::isolate(clear);
            #[cfg(frun_loom)]
            clear();
        }
    }
}

#[cfg(frun_loom)]
#[test]
fn release_during_preparation_destroys_result_once() {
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
        let reader = Arc::new(Pair::new());
        let driver = reader.clone();
        let stale = reader.clone();
        let worker = thread::spawn(move || {
            // SAFETY: the only driver releases after preparing the result.
            unsafe {
                assert!(driver.slot.prepare(&driver.state, value).is_none());
                driver.release(true);
            }
        });
        // SAFETY: the sole reader never registered a waker.
        unsafe { reader.release(false) };
        worker.join().unwrap();
        assert_eq!(drops.load(Relaxed), 1);
        drop(stale);
    });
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

    struct Probe {
        released: Arc<[AtomicBool; 2]>,
        drops: Arc<AtomicUsize>,
    }
    impl Drop for Probe {
        fn drop(&mut self) {
            assert!(self.released.iter().all(|flag| flag.load(Relaxed)));
            assert_eq!(self.drops.fetch_add(1, Relaxed), 0);
        }
    }

    loom::model(|| {
        let released = Arc::new([AtomicBool::new(false), AtomicBool::new(false)]);
        let drops = Arc::new(AtomicUsize::new(0));
        let pair = Arc::new(Pair::new());
        let probe = Probe {
            released: released.clone(),
            drops: drops.clone(),
        };
        // SAFETY: the driver prepares before racing the two releases.
        assert!(unsafe { pair.slot.prepare(&pair.state, probe) }.is_none());
        let driver = pair.clone();
        let flags = released.clone();
        let peer = thread::spawn(move || {
            flags[0].store(true, Relaxed);
            // SAFETY: this is the prepared driver's only release.
            unsafe { driver.release(true) };
        });
        released[1].store(true, Relaxed);
        // SAFETY: this reader never registered and makes no further access.
        unsafe { pair.release(false) };
        peer.join().unwrap();
        assert_eq!(drops.load(Relaxed), 1);
    });
}
