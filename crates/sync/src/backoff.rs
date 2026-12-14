//! Per-operation retries and adaptive spinning for registered waiters.

use std::sync::atomic::{AtomicU8, Ordering::Relaxed};

#[inline]
fn spin_hints(count: usize) {
    for _ in 0..count {
        std::hint::spin_loop();
    }
}

/// Local retry state for one contended operation. The caller must
/// recheck its condition and supply any required memory ordering.
#[derive(Default)]
pub struct RetryBackoff {
    step: u32,
}

impl RetryBackoff {
    const LAST_SPIN: u32 = 6;

    /// Saturate one step past the last batch so a later snooze yields.
    #[inline]
    fn next_batch(&mut self) -> usize {
        let step = self.step.min(Self::LAST_SPIN);
        self.step = step + 1;
        1 << step
    }

    /// Retry a contested update without yielding the thread.
    #[inline]
    pub fn spin(&mut self) {
        spin_hints(self.next_batch());
    }

    /// Wait for a peer to make progress. After the initial spin batches,
    /// yield on each call until the caller observes progress.
    #[inline]
    pub fn snooze(&mut self) {
        if self.step > Self::LAST_SPIN {
            std::thread::yield_now();
        } else {
            self.spin();
        }
    }
}

const MISS_LIMIT: u8 = 3;

/// Shared history for one wait queue. Concurrent updates can overwrite
/// each other because the counter only predicts whether spinning pays off.
pub(crate) struct Backoff<const MAX_BATCH: usize, const BUDGET: usize> {
    misses: AtomicU8,
}

/// Snapshot the policy before publishing how the waiter will be notified.
/// Other waiters can change the history while this attempt is in flight.
pub(crate) struct Attempt<'a, const MAX_BATCH: usize, const BUDGET: usize> {
    history: &'a Backoff<MAX_BATCH, BUDGET>,
    misses: u8,
}

impl<const MAX_BATCH: usize, const BUDGET: usize> Backoff<MAX_BATCH, BUDGET> {
    pub(crate) const fn new() -> Self {
        const { assert!(MAX_BATCH > 0 && BUDGET > 0) }
        Self {
            misses: AtomicU8::new(0),
        }
    }

    #[inline]
    pub(crate) fn begin(&self) -> Attempt<'_, MAX_BATCH, BUDGET> {
        Attempt {
            history: self,
            misses: self.misses.load(Relaxed),
        }
    }
}

impl<const MAX_BATCH: usize, const BUDGET: usize> Attempt<'_, MAX_BATCH, BUDGET> {
    #[inline]
    pub(crate) fn should_spin(&self) -> bool {
        self.misses < MISS_LIMIT
    }

    /// Check before each batch of CPU hints. A false result
    /// leaves the caller responsible for closing the race with notification.
    #[inline]
    pub(crate) fn spin_until(self, mut ready: impl FnMut() -> bool) -> bool {
        if self.should_spin() {
            let mut remaining = BUDGET;
            let mut batch = 1usize;
            while remaining > 0 {
                if ready() {
                    if self.misses != 0 {
                        self.history.misses.store(0, Relaxed);
                    }
                    return true;
                }
                let count = batch.min(remaining);
                spin_hints(count);
                remaining -= count;
                batch = batch.saturating_mul(2).min(MAX_BATCH);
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
    fn retry_batches_double_then_saturate() {
        let mut retry = RetryBackoff::default();
        for count in [1, 2, 4, 8, 16, 32, 64] {
            assert_eq!(retry.next_batch(), count);
        }
        for _ in 0..3 {
            assert_eq!(retry.next_batch(), 64);
            assert_eq!(retry.step, RetryBackoff::LAST_SPIN + 1);
        }
    }

    #[test]
    fn spin_and_snooze_share_only_the_current_retry_budget() {
        let mut retry = RetryBackoff::default();
        retry.spin();
        retry.snooze();
        assert_eq!(retry.next_batch(), 4);
        assert_eq!(RetryBackoff::default().next_batch(), 1);
    }

    #[test]
    fn bounded_spins_then_skip_until_next_probe() {
        let backoff = Backoff::<1, 128>::new();
        for _ in 0..MISS_LIMIT {
            let mut checks = 0;
            assert!(!backoff.begin().spin_until(|| {
                checks += 1;
                false
            }));
            assert_eq!(checks, 128);
        }
        for _ in MISS_LIMIT..=u8::MAX {
            assert!(!backoff.begin().spin_until(|| panic!("unexpected spin")));
        }
        assert!(backoff.begin().should_spin());
    }

    #[test]
    fn doubles_then_caps_batches_and_clips_the_last_one() {
        fn checks<const CAP: usize, const TOTAL: usize>() -> usize {
            let mut calls = 0;
            assert!(!Backoff::<CAP, TOTAL>::new().begin().spin_until(|| {
                calls += 1;
                false
            }));
            calls
        }
        assert_eq!(checks::<4, 11>(), 4); // 1, 2, 4, 4
        assert_eq!(checks::<4, 12>(), 5); // 1, 2, 4, 4, 1
        assert_eq!(checks::<2, 256>(), 129);
    }

    #[test]
    fn in_flight_probe_keeps_its_decision_and_success_resets_history() {
        let backoff = Backoff::<2, 256>::new();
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
