//! Claim an entire range before inspecting payloads.
use super::*;
use frun_sync::RetryBackoff;
use std::time::{Duration, Instant};

// Repeated probes of the active tail contend with the writers' fetch-add.
const PACED_TICKETS: usize = 256;
const PACE_SPINS: usize = 40;
const BATCH_RETRY_SPINS: usize = 512;

#[inline]
fn pause(backoff: &mut RetryBackoff) {
    #[cfg(frun_loom)]
    {
        let _ = backoff;
        loom::thread::yield_now();
    }
    #[cfg(not(frun_loom))]
    backoff.snooze();
}

// Keep backoff out of the loop over already published slots.
#[cold]
fn wait_for_slot(ready: &Publication, generation: bool, backoff: &mut RetryBackoff) {
    loop {
        pause(backoff);
        if ready.load(Acquire) == generation {
            return;
        }
    }
}

impl<T> GlobalQueue<T> {
    /// Return None on empty. Wait for publication after winning a ticket.
    pub fn pop(&self) -> Option<T> {
        self.pop_timeout(Duration::ZERO)
    }

    /// Retry an empty queue for at most the supplied budget. A successful
    /// claim can still wait indefinitely for publication or a block link.
    pub fn pop_timeout(&self, timeout: Duration) -> Option<T> {
        let mut result = None;
        self.take(1, timeout, |value| result = Some(value));
        result
    }

    /// Append a range in ticket order without reallocating. Stop at the
    /// block boundary, the limit or the end of the Vec's spare capacity.
    /// Return the number appended, or zero if empty or out of space.
    pub fn pop_batch(&self, dst: &mut Vec<T>, limit: usize) -> usize {
        self.pop_batch_timeout(dst, limit, Duration::ZERO)
    }

    /// Wait only for the first reservation. Do not wait to fill a batch.
    /// A full destination or a zero limit returns zero immediately.
    pub fn pop_batch_timeout(&self, dst: &mut Vec<T>, limit: usize, timeout: Duration) -> usize {
        let limit = limit.min(dst.capacity() - dst.len());
        self.take(limit, timeout, |item| dst.push(item))
    }

    // A sole worker has no thieves. Keep the refill in ticket order
    // without publishing the suffix through the concurrent local deque.
    #[cfg(all(feature = "experimental", not(frun_loom)))]
    pub(in crate::scheduler) fn refill(
        &self,
        dst: &mut std::collections::VecDeque<T>,
        limit: usize,
    ) {
        // No allocation or user code can run in the claim callback.
        let limit = limit.min(dst.capacity() - dst.len());
        self.take(limit, Duration::ZERO, |item| dst.push_back(item));
    }

    // Only non-panicking sinks with sufficient capacity may take ownership.
    pub(super) fn take(&self, limit: usize, timeout: Duration, mut put: impl FnMut(T)) -> usize {
        self.take_indexed(limit, timeout, |item, _| put(item))
    }

    // The second argument counts items *after* this one in the actual
    // claim, including when a block boundary shortened the requested range.
    // The sink must accept every item without panicking.
    #[inline]
    pub(in crate::scheduler::queue) fn take_indexed(
        &self,
        limit: usize,
        timeout: Duration,
        mut put: impl FnMut(T, usize),
    ) -> usize {
        if limit == 0 {
            return 0;
        }
        let cursors = &self.cursors;
        let size = self.pool.size;
        let mut backoff = RetryBackoff::default();
        let mut empty_since = None;
        loop {
            let first = cursors.claimed.load(Relaxed);
            let bound = self.head_end.load(Acquire);
            // A later tail requires a reservation beyond this entire
            // block. Avoid reading the writers' hot counter on backlog.
            // A stale hint can only miss this shortcut. Neither path
            // implies publication or authorizes pointer access.
            let issued = if first < bound && cursors.tail_end.load(Relaxed) > bound {
                bound
            } else {
                // A past reservation can prove a full batch, never an
                // empty queue. Partial coverage needs a fresh snapshot.
                let hint = cursors.reserved_hint.load(Relaxed);
                if hint.saturating_sub(first) >= limit {
                    hint
                } else {
                    cursors.issued.load(TICKET_ORDER).min(LIMIT)
                }
            };
            if first >= issued {
                if timeout.is_zero() {
                    return 0;
                }
                let since = empty_since.get_or_insert_with(Instant::now);
                if since.elapsed() >= timeout {
                    return 0;
                }
                pause(&mut backoff);
                if since.elapsed() >= timeout {
                    return 0;
                }
                continue;
            }

            if first > bound {
                // A peer won the first claim in the next block. Its
                // pointer update must precede all further claims there.
                pause(&mut backoff);
                continue;
            }
            // After a short batch overlapped writers, spread a small
            // backoff across the next few batch claims at the live tail.
            // Keep this snapshot. No waiting for more items, and a CAS
            // loss still forces us to reload both position and pointer.
            if limit > 1 && issued < bound {
                let end = self.short_end.load(Relaxed);
                // Tickets never wrap. A later hint from a peer makes the
                // unsigned distance large, so this stale attempt skips it.
                if end != 0 && first.wrapping_sub(end) < PACED_TICKETS {
                    for _ in 0..PACE_SPINS {
                        std::hint::spin_loop();
                    }
                }
            }
            let old = self.head.load(Acquire);
            let room = if first == bound { size } else { bound - first };
            let n = limit.min(issued - first).min(room);
            if cursors
                .claimed
                .compare_exchange_weak(first, first + n, Relaxed, Relaxed)
                .is_err()
            {
                if limit > 1 && issued < bound {
                    for _ in 0..BATCH_RETRY_SPINS {
                        std::hint::spin_loop();
                    }
                } else {
                    backoff.spin();
                }
                continue;
            }

            // SAFETY: the bound excludes an older pointer. A newer head
            // would require a claim past bound, contradicting our CAS.
            // No sampled pointer is dereferenced by a failed claimant.
            let (raw, start) = if first == bound {
                (unsafe { self.cross(old, bound) }, 0)
            } else {
                (old, first - (bound - size))
            };
            // SAFETY: the owned, unreported range pins this block. A
            // rollover waits for every old publication before retirement.
            let block = unsafe { &*raw };
            let mut deliver = |slot: &Slot<T>, remaining| {
                if slot.ready.load(Acquire) != block.generation {
                    wait_for_slot(&slot.ready, block.generation, &mut backoff);
                }
                // SAFETY: both traversals visit exactly the n slots in the
                // claimed range once each, after acquiring publication.
                put(unsafe { slot.read() }, remaining);
            };
            if n == 16
                && let Some(slots) = Slot::half_tile(&block.slots, start)
            {
                slots
                    .enumerate()
                    .for_each(|(i, slot)| deliver(slot, 15 - i));
            } else {
                for i in start..start + n {
                    deliver(Slot::at(&block.slots, i), start + n - 1 - i);
                }
            }
            // SAFETY: all n values moved. Never cancel a claim on timeout.
            unsafe { self.finish_batch(raw, start, start + n) };
            // Only touch queue counters here. Exclude singletons, full
            // batches and ranges cut short by the block boundary.
            if n > 1 && n < limit && issued < bound && cursors.issued.load(Relaxed) > issued {
                self.short_end.store(issued, Relaxed);
            }
            return n;
        }
    }

    // SAFETY: the caller won the first nonempty claim past bound. No
    // other consumer can detach old or advance beyond its successor.
    #[cold]
    unsafe fn cross(&self, old: *mut Block<T>, bound: usize) -> *mut Block<T> {
        let mut backoff = RetryBackoff::default();
        // SAFETY: old is still the installed head. The issued ticket
        // ensures a publisher is responsible for installing this link.
        let next = loop {
            let next = unsafe { (*old).next.load(Acquire) };
            if !next.is_null() {
                break next;
            }
            pause(&mut backoff);
        };
        let _ = self.tail.compare_exchange(old, next, SeqCst, SeqCst);
        self.head.store(next, SeqCst);
        // SAFETY: both roots moved. The unpublished suffix may still
        // pin its chain of predecessors. No further transition is allowed
        // until all those writers have finished using the old links.
        unsafe { self.retire_reserved(old, || pause(&mut backoff)) };
        self.head_end.store(bound + self.pool.size, Release);
        next
    }
}
