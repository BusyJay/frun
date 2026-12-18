//! Publish a sleeper before the final search. Clear its bit before
//! unparking it so a burst cannot keep notifying the same sleeper.
use crossbeam_utils::CachePadded;
use std::{
    sync::{
        OnceLock,
        atomic::{
            AtomicUsize,
            Ordering::{AcqRel, Acquire, Relaxed, SeqCst},
        },
    },
    thread::{self, Thread},
};

const BITS: usize = usize::BITS as usize;

pub(super) struct Parking {
    idle: Box<[CachePadded<AtomicUsize>]>,
    threads: Box<[OnceLock<Thread>]>,
}

impl Parking {
    pub fn new(n: usize) -> Self {
        Self {
            idle: (0..n.div_ceil(BITS))
                .map(|_| CachePadded::new(AtomicUsize::new(0)))
                .collect(),
            threads: (0..n).map(|_| OnceLock::new()).collect(),
        }
    }

    pub fn attach(&self, id: usize) {
        self.threads[id].set(thread::current()).unwrap();
    }

    pub fn register(&self, id: usize) {
        self.idle[id / BITS].fetch_or(1 << (id % BITS), SeqCst);
    }

    pub fn withdraw(&self, id: usize) {
        self.idle[id / BITS].fetch_and(!(1 << (id % BITS)), AcqRel);
    }

    pub fn has_idle(&self) -> bool {
        self.idle.iter().any(|w| w.load(Relaxed) != 0)
    }

    #[cfg(test)]
    pub fn idle_count(&self) -> usize {
        self.idle
            .iter()
            .map(|w| w.load(Acquire).count_ones() as usize)
            .sum()
    }

    pub fn sleep(&self, id: usize) {
        // No user code between this check and park. An unpark in
        // that gap leaves a token. Spurious returns trigger a new search.
        if self.idle[id / BITS].load(Acquire) & (1 << (id % BITS)) != 0 {
            thread::park();
        }
    }

    // Only for a successful global ticket. If the scan misses a worker,
    // either its bit has been cleared or our SeqCst reservation precedes
    // its SeqCst registration and final empty check. A worker that finds
    // an outstanding ticket waits for its publication before reading it.
    pub fn signal_after_ticket(&self) {
        if self.idle.iter().any(|word| word.load(SeqCst) != 0) {
            self.signal();
        }
    }

    pub fn signal(&self) -> bool {
        self.signal_many(1) != 0
    }

    // Each idle bit names one worker of this pool. A single successful
    // update reserves all selected bits before the first unpark. Do not
    // revisit this word even if a worker immediately registers again.
    pub fn signal_many(&self, count: usize) -> usize {
        let mut left = count;
        for (i, word) in self.idle.iter().enumerate() {
            if left == 0 {
                break;
            }
            // Without a ticket even zero needs a release RMW. A later
            // registration acquires this publication via its release
            // sequence. A retry must recompute the entire selection.
            let mut selected = 0;
            word.try_update(AcqRel, Relaxed, |idle| {
                let mut rest = idle;
                for _ in 0..left {
                    if rest == 0 {
                        break;
                    }
                    rest &= rest - 1;
                }
                selected = idle ^ rest;
                Some(rest)
            })
            .unwrap();
            while selected != 0 {
                self.wake(i, selected);
                selected &= selected - 1;
                left -= 1;
            }
        }
        count - left
    }

    fn wake(&self, i: usize, mask: usize) {
        let id = i * BITS + mask.trailing_zeros() as usize;
        self.threads[id].get().unwrap().unpark();
    }

    pub fn wake_all(&self) {
        for (i, word) in self.idle.iter().enumerate() {
            let mut mask = word.swap(0, AcqRel);
            while mask != 0 {
                self.wake(i, mask);
                mask &= mask - 1;
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn batch_respects_budget_and_skips_empty_words() {
        let parking = Parking::new(2 * BITS + 2);
        for id in [0, BITS - 1, 2 * BITS, 2 * BITS + 1] {
            parking.attach(id);
            parking.register(id);
        }
        assert_eq!(parking.signal_many(0), 0);
        assert_eq!(parking.idle_count(), 4);
        assert_eq!(parking.signal_many(3), 3);
        assert_eq!(parking.idle_count(), 1);
        assert_eq!(parking.idle[2].load(Acquire), 2);
        assert_eq!(parking.signal_many(usize::MAX), 1);
        assert_eq!(parking.signal_many(1), 0);
    }

    #[test]
    fn concurrent_batches_cannot_reserve_the_same_registration() {
        let parking = Parking::new(7);
        for id in 0..7 {
            parking.attach(id);
            parking.register(id);
        }
        thread::scope(|s| {
            let a = s.spawn(|| parking.signal_many(5));
            let b = parking.signal_many(5);
            assert_eq!(a.join().unwrap() + b, 7);
        });
        assert!(!parking.has_idle());
    }

    #[test]
    fn signals_reserve_distinct_workers_across_word_boundaries() {
        let parking = Parking::new(BITS + 2);
        for id in [0, BITS - 1, BITS, BITS + 1] {
            parking.attach(id);
            parking.register(id);
        }
        parking.signal();
        parking.signal();
        assert_eq!(parking.idle[0].load(Acquire), 0);
        assert_eq!(parking.idle_count(), 2);
        parking.signal();
        assert_eq!(parking.idle_count(), 1);
        parking.wake_all();
        assert!(!parking.has_idle());
    }
}
