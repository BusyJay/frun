//! Share the registered pre-park search between adaptive workers (RFC 0007).
//! Only the idle path touches this word. It never grants queue ownership.
use crate::scheduler::queue::Steal;
#[cfg(frun_loom)]
use loom::sync::atomic::AtomicUsize;
#[cfg(not(frun_loom))]
use std::sync::atomic::AtomicUsize;
use std::sync::atomic::Ordering::{AcqRel, Acquire};

// Low half counts participants from entry through registration and election.
// The high half counts deferred checks. Saturation still covers every sleeper.
const UNIT: usize = 1 << (usize::BITS / 2);
const MASK: usize = UNIT - 1;

#[derive(Default)]
pub(super) struct Group(AtomicUsize);

impl Group {
    pub(super) fn supported(workers: usize) -> bool {
        (2..=MASK).contains(&workers)
    }

    // Called at most once per worker before publishing its idle bit.
    pub(super) fn enter(&self) {
        self.0.fetch_add(1, AcqRel);
    }

    // Registration precedes the release here. The last participant acquires
    // the registrations it will cover before checking the shared queues.
    fn elect(&self) -> Option<usize> {
        let old = self
            .0
            .try_update(AcqRel, Acquire, |word| {
                let active = word & MASK;
                debug_assert!(active != 0);
                Some(if active == 1 {
                    1
                } else {
                    word.checked_add(UNIT).unwrap_or(word) - 1
                })
            })
            .unwrap();
        (old & MASK == 1).then_some(old / UNIT)
    }

    // A registration after election invalidates a negative result. Take
    // those requests into the next scan, or release our slot atomically.
    fn empty(&self) -> Option<usize> {
        let old = self
            .0
            .try_update(AcqRel, Acquire, |word| {
                debug_assert!(word & MASK != 0);
                Some(if word < UNIT { word - 1 } else { word & MASK })
            })
            .unwrap();
        (old >= UNIT).then_some(old / UNIT)
    }

    // No empty proof. A new entrant can accept the pending checks through
    // its election. With no successor the caller wakes replacements instead.
    pub(super) fn leave(&self, owed: usize) -> usize {
        let old = self
            .0
            .try_update(AcqRel, Acquire, |word| {
                let active = word & MASK;
                debug_assert!(active != 0);
                Some(if active > 1 {
                    let pending = (word / UNIT).saturating_add(owed).min(MASK);
                    pending * UNIT + (active - 1)
                } else {
                    0
                })
            })
            .unwrap();
        if old & MASK == 1 {
            (old / UNIT).saturating_add(owed)
        } else {
            0
        }
    }

    // The caller has registered and ruled out private work. Remain
    // registered until a clean scan, delegation or explicit withdrawal.
    // The closures must never poll user code or wait for the pool to stop.
    pub(super) fn check<T>(
        &self,
        mut scan: impl FnMut() -> Steal<T>,
        withdraw: impl FnOnce(),
    ) -> (Steal<T>, usize) {
        let Some(mut owed) = self.elect() else {
            return (Steal::Empty, 0);
        };
        let mut retry = true;
        loop {
            match scan() {
                Steal::Empty => match self.empty() {
                    None => return (Steal::Empty, 0),
                    Some(late) => owed = late,
                },
                Steal::Retry if retry => retry = false,
                result => {
                    withdraw();
                    return (result, self.leave(owed));
                }
            }
        }
    }
}

#[cfg(all(test, not(frun_loom)))]
mod tests {
    use super::*;
    use std::cell::Cell;

    #[test]
    fn late_registration_overrides_an_empty_result() {
        let group = Group::default();
        group.enter();
        let mut calls = 0;
        let outcome = group.check(
            || {
                calls += 1;
                if calls == 1 {
                    group.enter();
                    assert_eq!(group.elect(), None);
                    Steal::Empty
                } else {
                    Steal::Success(42)
                }
            },
            || {},
        );
        assert_eq!(outcome, (Steal::Success(42), 1));
        assert_eq!(calls, 2);
        assert_eq!(group.0.load(Acquire), 0);
    }

    #[test]
    fn bounded_retry_keeps_registration_and_transfers_debt() {
        let group = Group::default();
        group.enter();
        group.enter();
        assert_eq!(group.elect(), None);
        let withdrawn = Cell::new(false);
        let mut calls = 0;
        let outcome = group.check(
            || {
                assert!(!withdrawn.get());
                calls += 1;
                if calls == 2 {
                    // A new searcher entered but has not elected yet.
                    group.enter();
                }
                Steal::<()>::Retry
            },
            || withdrawn.set(true),
        );
        assert_eq!(calls, 2);
        assert!(withdrawn.get());
        assert_eq!(outcome, (Steal::Retry, 0));
        assert_eq!(group.elect(), Some(1));
        assert_eq!(group.leave(1), 1);
        assert_eq!(group.0.load(Acquire), 0);
    }

    #[test]
    fn saturation_preserves_membership_and_covers_every_sleeper() {
        assert!(Group::supported(MASK));
        assert!(!Group::supported(MASK + 1));
        let group = Group(AtomicUsize::new(MASK * UNIT + 2));
        assert_eq!(group.elect(), None);
        assert_eq!(group.elect(), Some(MASK));
        assert_eq!(group.leave(MASK), MASK);
    }
}

#[cfg(all(test, frun_loom))]
mod model {
    use super::*;
    use crate::scheduler::parking::Parking;
    use loom::{
        sync::{
            Arc,
            atomic::{AtomicBool, Ordering::Relaxed},
        },
        thread,
    };

    #[test]
    fn a_scan_acquires_every_delegated_registration() {
        loom::model(|| {
            let group = Arc::new(Group::default());
            let posted = Arc::new(AtomicBool::new(false));
            let seen = Arc::new(AtomicBool::new(false));
            let mut threads = Vec::new();
            for id in 0..2 {
                let (g, posted, seen) = (group.clone(), posted.clone(), seen.clone());
                threads.push(thread::spawn(move || {
                    g.enter();
                    if id == 1 {
                        posted.store(true, Relaxed);
                    }
                    let result = g.check(
                        || {
                            if posted.load(Relaxed) {
                                seen.store(true, Relaxed);
                            }
                            Steal::<()>::Empty
                        },
                        || panic!("an empty scan stays registered"),
                    );
                    assert_eq!(result, (Steal::Empty, 0));
                }));
            }
            for t in threads {
                t.join().unwrap();
            }
            assert!(seen.load(Relaxed));
            assert_eq!(group.0.load(Acquire), 0);
        });
    }

    fn handoff(id: usize) {
        loom::model(move || {
            let group = Arc::new(Group::default());
            let parking = Arc::new(Parking::new(id + 1));
            assert!(Group::supported(id + 1));
            parking.attach(0);
            group.enter();
            parking.register(0);
            // The owner has accepted a check but will find work.
            assert_eq!(group.elect(), Some(0));
            let (g, p) = (group.clone(), parking.clone());
            let next = thread::spawn(move || {
                p.attach(id);
                g.enter();
                p.register(id);
                if g.elect().is_some() {
                    assert_eq!(g.empty(), None);
                } else {
                    p.sleep(id);
                }
                p.withdraw(id);
            });
            parking.withdraw(0);
            let wake = group.leave(0);
            if wake != 0 {
                parking.signal_many(wake);
            }
            next.join().unwrap();
            assert_eq!(parking.idle_count(), 0);
            assert_eq!(group.0.load(Acquire), 0);
        });
    }

    #[test]
    fn wake_or_transfer_before_poll() {
        handoff(1)
    }

    #[test]
    fn wake_across_parking_words() {
        handoff(usize::BITS as usize)
    }
}
