//! Admission, prefix ownership and transfer to another deque.
use super::*;

// The only thief allowed to claim. Owner pops can cancel the decision,
// but only this guard can return the head to idle.
pub(super) struct Reservation<'a, T> {
    ring: &'a Ring<T>,
    // Keep the original pin until a claim succeeds, then its replacement.
    // Only a successful claim clears DECIDING in this private copy.
    state: Word,
}

impl<'a, T> Reservation<'a, T> {
    pub(super) fn acquire(src: &'a Ring<T>) -> Option<Self> {
        // The load avoids writing a busy flag. Only the exchange grants entry.
        if src.stealing.load(Relaxed) || src.stealing.swap(true, Acquire) {
            return None;
        }
        // The previous guard cleared the high half before releasing the
        // flag. The owner can change the low cursor but cannot install a
        // pin. Adding PIN therefore sets exactly those bits in one RMW.
        // Pin the current head before observing tail. Acquire also
        // observes earlier slot releases and front pushes.
        let state = src.head.fetch_add(PIN, SeqCst) | PIN;
        Some(Self { ring: src, state })
    }

    pub(super) fn ready(&self) -> Option<usize> {
        let head = self.state & LOW;
        let tail = observe_after_publish(&self.ring.tail);
        let cap = self.ring.slots.len();
        // The owner's tentative retraction can put tail one behind
        // head after a lost last-item race. Same-lap subtraction then
        // wraps, or the opposite-lap distance is 2*cap-1. Both exceed
        // capacity because one-slot pops never retract.
        let n = if (head ^ tail) & LAP == 0 {
            index(tail).wrapping_sub(index(head))
        } else {
            cap + index(tail) - index(head)
        };
        if n != 0 && n <= cap {
            // The claim CAS will validate this snapshot.
            return Some(n);
        }
        // A front push followed by a pop can leave tail at the old
        // head without ever emptying the deque. Acquire on tail above
        // carries the prior cancellation. Report contention in that case.
        (self.ring.head.load(Relaxed) == self.state).then_some(0)
    }

    pub(super) fn claim(&mut self, n: usize) -> bool {
        // Owner pops and front pushes clear DECIDING permanently for
        // this reservation, even if both cursor values later repeat.
        let next = ((n as Word + 1) << HALF) | advance(self.state & LOW, n, self.ring.slots.len());
        if self
            .ring
            .head
            .compare_exchange(self.state, next, Relaxed, Relaxed)
            .is_err()
        {
            return false;
        }
        self.state = next;
        true
    }
}

impl<T> Drop for Reservation<'_, T> {
    fn drop(&mut self) {
        if self.state & DECIDING == 0 {
            // A claimed prefix excludes front pushes and other thieves.
            // Owner pops cannot change this cursor, even at capacity one
            // where the claim occupies the entire queue. Publish reuse
            // only after the final read.
            self.ring.head.store(self.state & LOW, Release);
        } else {
            // A cancelled or empty pin can race a front push. Preserve
            // the current cursor and the owner's release sequence.
            self.ring.head.fetch_and(LOW, Release);
        }
        self.ring.stealing.store(false, Release);
    }
}

impl<T> Stealer<T> {
    /// A racy cursor comparison for speculative steals. Equal cursors
    /// can miss a concurrent push. Never use this to authorize parking,
    /// claim a slot or read its contents.
    #[cfg(all(feature = "experimental", not(frun_loom)))]
    #[inline]
    pub(in crate::scheduler) fn may_have_work(&self) -> bool {
        self.0.head.load(Relaxed) & LOW != self.0.tail.load(Relaxed)
    }

    /// Claim a single item without a destination ring.
    pub fn steal(&self) -> Steal<T> {
        self.take(None)
    }

    /// Return the oldest item and append the rest in FIFO order to `dst`.
    /// The destination owner then pops the newest appended item first.
    /// Take up to half the ready items (rounded up). A full destination
    /// still allows a direct steal. A self-steal is skipped.
    pub fn steal_batch_and_pop(&self, dst: &mut LocalQueue<T>) -> Steal<T> {
        if Arc::ptr_eq(&self.0, &dst.ring) {
            return Steal::Empty;
        }
        self.take(Some(dst))
    }

    fn take(&self, dst: Option<&mut LocalQueue<T>>) -> Steal<T> {
        let src = &self.0;
        let Some(mut reservation) = Reservation::acquire(src) else {
            return Steal::Retry;
        };
        let head = reservation.state & LOW;
        let cap = src.slots.len();
        let ready = match reservation.ready() {
            Some(0) => return Steal::Empty,
            Some(n) => n,
            None => return Steal::Retry,
        };
        // No producer other than this caller can change dst's tail.
        // Removing items from dst cannot reduce available space.
        let dest = dst.map(|owner| {
            let q = &owner.ring;
            let tail = q.tail.load(Relaxed);
            let start = oldest(q.head.load(Acquire), q.slots.len());
            owner.limit = start ^ LAP;
            let space = q.slots.len() - distance(start, tail, q.slots.len());
            (q, tail, space)
        });
        let n = dest.map_or(1, |(_, _, space)| ready.div_ceil(2).min(1 + space));
        if !reservation.claim(n) {
            return Steal::Retry;
        }
        // SAFETY: we acquired publication via head or tail and claimed this prefix.
        // Until reservation release the producer cannot overwrite any of its slots.
        // The remaining steps call no user code and allocate nothing.
        let first = unsafe { src.slots[index(head)].read() };
        if let Some((q, tail, _)) = dest
            && n > 1
        {
            let limit = q.slots.len();
            // Split only at a wrap of either ring. Up to three linear
            // runs replace two cursor calculations per moved item.
            let mut from = index(advance(head, 1, cap));
            let mut to = index(tail);
            let mut left = n - 1;
            while left != 0 {
                let count = left.min(cap - from).min(limit - to);
                let input = &src.slots[from..from + count];
                let output = &q.slots[to..to + count];
                for (read, write) in input.iter().zip(output) {
                    // SAFETY: each pair moves one claimed item to a
                    // distinct unpublished slot within the reserved space.
                    unsafe { write.write(read.read()) };
                }
                left -= count;
                from = if from + count == cap { 0 } else { from + count };
                to = if to + count == limit { 0 } else { to + count };
            }
            q.tail.store(advance(tail, n - 1, limit), Release);
        }
        Steal::Success(first)
    }
}
