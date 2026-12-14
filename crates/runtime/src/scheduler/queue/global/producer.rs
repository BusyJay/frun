//! Queue-wide ticket allocation and independent publication.
use super::visitors::shard;
use super::*;
use std::cell::RefCell;
// A permit covers at most one excess ticket across all queues. Sharing
// the count lets a thread reuse its permit across queues of any type.
pub(super) struct Permit;

// Registration is outside the Loom model. Only RMWs
// modify this counter. Reusing capacity acquires earlier releases,
// so their refunds happen before the new permit can issue a ticket.
static LIVE: std::sync::atomic::AtomicUsize = std::sync::atomic::AtomicUsize::new(0);

impl Permit {
    pub(super) fn new() -> Self {
        LIVE.try_update(Acquire, Relaxed, |n| {
            (n < isize::MAX as usize).then_some(n + 1)
        })
        .expect("too many live submission permits");
        Self
    }
}

impl Drop for Permit {
    fn drop(&mut self) {
        LIVE.fetch_sub(1, Release);
    }
}

thread_local! {
    static LOCAL: RefCell<Permit> = RefCell::new(Permit::new());
}

impl Cursors {
    pub(super) fn reserve(&self, _permit: &mut Permit) -> usize {
        // At most LIMIT issued tickets plus LIMIT transient excess
        // increments. A permit can have only one unrefunded excess.
        let ticket = self.issued.fetch_add(1, Relaxed);
        if ticket >= LIMIT {
            self.issued.fetch_sub(1, Relaxed);
            panic!("queue lifetime ticket limit reached");
        }
        ticket
    }
}

/// A reusable reservation permit. No block references survive a push.
pub struct Producer<'a, T>(&'a GlobalQueue<T>, Permit);

impl<T> Producer<'_, T> {
    /// Submit with the same lifetime ticket limit as [`GlobalQueue::push`].
    pub fn push(&mut self, item: T) {
        self.0.issue(&mut self.1, item);
    }
}

impl<T> GlobalQueue<T> {
    /// Reuse a reservation permit across pushes without retaining a block.
    pub fn producer(&self) -> Producer<'_, T> {
        Producer(self, Permit::new())
    }

    /// Submit one item, growing the queue as needed.
    ///
    /// # Panics
    /// Panics after `isize::MAX` successful submissions over the queue lifetime.
    pub fn push(&self, item: T) {
        let mut item = Some(item);
        let _ = LOCAL.try_with(|local| {
            if let Ok(mut permit) = local.try_borrow_mut() {
                self.issue(&mut permit, item.take().unwrap());
            }
        });
        if let Some(item) = item {
            self.producer().push(item);
        }
    }

    fn issue(&self, permit: &mut Permit, item: T) {
        let end = self.cursors.tail_end.load(Acquire);
        let raw = self.tail.load(Acquire);
        let ticket = self.cursors.reserve(permit);
        // SAFETY: this call owns the unique outstanding reservation.
        unsafe { self.publish(raw, end, ticket, item) };
        // Every reported end remains a lower bound because tickets never
        // wrap. A late writer may lower the hint without invalidating it.
        // This store does not certify readiness of any other position.
        if (ticket + 1).is_multiple_of(64) {
            self.cursors.reserved_hint.store(ticket + 1, Relaxed);
        }
    }

    // SAFETY: sample end then tail, both with Acquire, before reserving
    // ticket. Only the owner of the unpublished ticket can call this once.
    unsafe fn publish(&self, raw: *mut Block<T>, end: usize, ticket: usize, item: T) {
        if ticket < end {
            // Acquiring end rules out an older tail. A later tail would
            // require a reservation >= end before its installation, hence
            // before our fetch-add. The unpublished slot pins this block.
            let offset = ticket - (end - self.pool.size);
            unsafe { (*raw).publish(offset, item) };
        } else {
            // SAFETY: ownership of this ticket transfers to the slow path.
            unsafe { self.publish_slow(ticket, item) };
        }
    }

    // SAFETY: ticket is reserved and has not yet been published.
    #[cold]
    pub(super) unsafe fn publish_slow(&self, ticket: usize, item: T) {
        let index = shard();
        let size = self.pool.size;
        loop {
            let visit = self.protect(&self.tail, index);
            let base = visit.block().base;
            if ticket >= base + size {
                let next = self.successor(&visit);
                // Helpers may already have moved both roots. A stale
                // successor is never dereferenced on a failed CAS.
                let _ = self.tail.compare_exchange(visit.ptr, next, SeqCst, SeqCst);
                continue;
            }
            // A stale bound is safe. It can only cause more slow lookups.
            self.cursors.tail_end.store(base + size, Release);
            let mut raw = visit.ptr;
            drop(visit);
            // A hole pins this block and all successors. Readers can
            // move the head once but wait for publication before retiring
            // this block or advancing again. Follow links only to our ticket.
            let mut start = base;
            while ticket < start {
                // SAFETY: each predecessor down to the ticket is live.
                raw = unsafe { (*raw).prev.load(Relaxed) };
                start -= size;
            }
            // SAFETY: the correct live incarnation and unique slot.
            unsafe { (*raw).publish(ticket - start, item) };
            return;
        }
    }
}
