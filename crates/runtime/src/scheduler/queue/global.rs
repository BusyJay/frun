//! Shared queue with reservation-based batch claims (RFC 0004).
use super::CapacityError;
use crossbeam_utils::CachePadded;
#[cfg(frun_loom)]
use loom::{
    cell::UnsafeCell,
    sync::atomic::{AtomicPtr, AtomicU8, AtomicUsize, fence},
};
use std::{
    alloc::Layout,
    marker::PhantomData,
    mem::MaybeUninit,
    ptr,
    sync::atomic::Ordering::{AcqRel, Acquire, Relaxed, Release, SeqCst},
};
#[cfg(not(frun_loom))]
use std::{
    cell::UnsafeCell,
    sync::atomic::{AtomicPtr, AtomicU8, AtomicUsize, fence},
};

mod consumer;
#[cfg(all(test, frun_loom))]
mod model;
mod producer;
mod retirement;
mod storage;
#[cfg(all(test, not(frun_loom)))]
mod tests;
mod visitors;
use retirement::Publication;
use visitors::Visitors;

// Experimental parking can skip writing an empty idle word. Order
// the reservation and the final check that can report an empty queue
// with the idle scan and registration in experimental::parking.
pub(in crate::scheduler) const TICKET_ORDER: std::sync::atomic::Ordering =
    if cfg!(feature = "experimental") {
        SeqCst
    } else {
        Relaxed
    };

const LIMIT: usize = isize::MAX as usize;

struct Cursors {
    issued: CachePadded<AtomicUsize>,
    claimed: CachePadded<AtomicUsize>,
    tail_end: CachePadded<AtomicUsize>,
    reserved_hint: CachePadded<AtomicUsize>,
}

struct Slot<T> {
    ready: Publication,
    value: UnsafeCell<MaybeUninit<T>>,
}

// SAFETY: one ticket initializes a slot and only the winning range owner moves it
// after acquiring publication. A new block can reuse the slot only after
// the last reference to this incarnation has gone away.
unsafe impl<T: Send> Sync for Slot<T> {}

type Storage<T> = Box<[Slot<T>]>;

// Independent slots avoid a reservation/publication gap in the cache.
// Each non-null entry exclusively owns a Box of exactly size slots.
struct Pool<T> {
    entries: [AtomicPtr<Slot<T>>; 2],
    size: usize,
    owned: PhantomData<Storage<T>>,
}

// The low pointer bit tags a reclamation handoff in a visitor record.
#[repr(align(2))]
struct Block<T> {
    scalar_prefix: AtomicUsize,
    base: usize,
    prev: AtomicPtr<Block<T>>,
    // A forward link is installed once. Only use it to advance a root.
    next: AtomicPtr<Block<T>>,
    generation: bool,
    slots: Storage<T>,
}

/// Shared FIFO of ready task handles. Grows in blocks and retains at most
/// two unused slot arrays. Concurrent operations may finish out of order.
///
/// Once a consumer claims a range it waits for all its publishers. A
/// stopped producer can therefore delay even a zero-timeout call.
pub struct GlobalQueue<T> {
    head: CachePadded<AtomicPtr<Block<T>>>,
    tail: CachePadded<AtomicPtr<Block<T>>>,
    cursors: Cursors,
    visitors: Visitors<T>,
    pool: Pool<T>,

    // Only the first claimant past a block may install a new head bound.
    head_end: AtomicUsize,
    // End of a short range that overlapped new reservations. Advisory only.
    short_end: AtomicUsize,
}

impl<T> Default for GlobalQueue<T> {
    fn default() -> Self {
        Self::new()
    }
}

impl<T> GlobalQueue<T> {
    /// Advisory backlog for feedback and placement. Reservations can still be
    /// unpublished. Never use this observation to decide to park.
    #[cfg(all(feature = "experimental", not(frun_loom)))]
    pub(in crate::scheduler) fn backlog(&self) -> usize {
        let issued = self.cursors.issued.load(Relaxed).min(LIMIT);
        issued.saturating_sub(self.cursors.claimed.load(Relaxed))
    }

    /// Start with one block of 4,096 slots.
    ///
    /// # Panics
    /// Panics if the default block layout is too large for the target.
    /// For large values use [`Self::with_block_size`] with a smaller size.
    pub fn new() -> Self {
        Self::with_block_size(4096).expect("unsupported default block layout")
    }

    /// Set the allocation granularity. Reject zero and invalid array layouts.
    pub fn with_block_size(size: usize) -> Result<Self, CapacityError> {
        if size == 0 || size > LIMIT {
            return Err(CapacityError);
        }
        Layout::array::<Slot<T>>(size).map_err(|_| CapacityError)?;
        let pool = Pool::new(size);
        let block = Block::new(&pool, (0, ptr::null_mut()));
        Ok(Self {
            head: CachePadded::new(AtomicPtr::new(block)),
            tail: CachePadded::new(AtomicPtr::new(block)),
            cursors: Cursors {
                issued: CachePadded::new(AtomicUsize::new(0)),
                claimed: CachePadded::new(AtomicUsize::new(0)),
                tail_end: CachePadded::new(AtomicUsize::new(size)),
                reserved_hint: CachePadded::new(AtomicUsize::new(0)),
            },
            visitors: Visitors::new(),
            pool,
            head_end: AtomicUsize::new(size),
            short_end: AtomicUsize::new(0),
        })
    }

    /// Number of slots per block. The number of blocks grows on demand.
    pub fn block_size(&self) -> usize {
        self.pool.size
    }
}

impl<T> Drop for GlobalQueue<T> {
    fn drop(&mut self) {
        // A guard drains the remaining suffix if a payload destructor
        // unwinds. Never recurse down links.
        struct Drain<'a, T>(&'a GlobalQueue<T>);
        impl<T> Drop for Drain<'_, T> {
            fn drop(&mut self) {
                while self.0.pop().is_some() {}
                let last = self.0.head.load(Relaxed);
                // SAFETY: exclusive teardown, all values were moved out.
                // The one remaining active block has no successor.
                unsafe { drop(Box::from_raw(last)) };
            }
        }
        let _guard = Drain(self);
        while self.pop().is_some() {}
    }
}
