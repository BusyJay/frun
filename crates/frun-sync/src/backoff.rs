//! Adaptive spinning for short handoffs between threads.

use std::sync::atomic::{AtomicU8, Ordering::Relaxed};

const MISS_LIMIT: u8 = 3;
const SPIN_LIMIT: usize = 128;

/// Shared history for one wait queue. Concurrent updates can overwrite
/// each other because the counter only predicts whether spinning pays off.
pub(crate) struct Backoff {
    misses: AtomicU8,
}

/// Snapshot the policy before publishing how the waiter will be notified.
/// Other waiters can change the history while this attempt is in flight.
pub(crate) struct Attempt<'a> {
    history: &'a Backoff,
    misses: u8,
}

impl Backoff {
    pub(crate) const fn new() -> Self {
        Self {
            misses: AtomicU8::new(0),
        }
    }

    #[inline]
    pub(crate) fn begin(&self) -> Attempt<'_> {
        Attempt {
            history: self,
            misses: self.misses.load(Relaxed),
        }
    }
}

impl Attempt<'_> {
    #[inline]
    pub(crate) fn should_spin(&self) -> bool {
        self.misses < MISS_LIMIT
    }

    /// Check before each CPU hint to catch short handoffs. A false result
    /// leaves the caller responsible for closing the race with notification.
    #[inline]
    pub(crate) fn spin_until(self, mut ready: impl FnMut() -> bool) -> bool {
        if self.should_spin() {
            for _ in 0..SPIN_LIMIT {
                if ready() {
                    if self.misses != 0 {
                        self.history.misses.store(0, Relaxed);
                    }
                    return true;
                }
                std::hint::spin_loop();
            }
        }
        // Probe again on wraparound, even after long periods of slow waits.
        self.history
            .misses
            .store(self.misses.wrapping_add(1), Relaxed);
        false
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn bounded_spins_then_skip_until_next_probe() {
        let backoff = Backoff::new();
        for _ in 0..MISS_LIMIT {
            let mut checks = 0;
            assert!(!backoff.begin().spin_until(|| {
                checks += 1;
                false
            }));
            assert_eq!(checks, SPIN_LIMIT);
        }
        for _ in MISS_LIMIT..=u8::MAX {
            assert!(!backoff.begin().spin_until(|| panic!("unexpected spin")));
        }
        assert!(backoff.begin().should_spin());
    }

    #[test]
    fn in_flight_probe_keeps_its_decision_and_success_resets_history() {
        let backoff = Backoff::new();
        assert!(!backoff.begin().spin_until(|| false));
        let probe = backoff.begin();
        for _ in 1..MISS_LIMIT {
            assert!(!backoff.begin().spin_until(|| false));
        }
        let skipped = backoff.begin();
        assert!(!skipped.should_spin());
        assert!(probe.spin_until(|| true));
        assert_eq!(backoff.begin().misses, 0);
        assert!(!skipped.should_spin());
    }
}
