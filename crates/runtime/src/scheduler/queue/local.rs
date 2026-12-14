//! Bounded deque storage and operations exclusive to its owner.
mod cursor;
mod steal;

use super::{CapacityError, Full, GlobalQueue};
use crossbeam_utils::CachePadded;
use cursor::*;
use std::{
    alloc::Layout,
    cell::Cell,
    marker::PhantomData,
    mem::{self, MaybeUninit},
    sync::atomic::Ordering::{Acquire, Relaxed, Release, SeqCst},
};

#[cfg(frun_loom)]
use loom::{
    cell::UnsafeCell,
    sync::{Arc, atomic},
};
#[cfg(not(frun_loom))]
use std::{
    cell::UnsafeCell,
    sync::{Arc, atomic},
};

struct Slot<T>(UnsafeCell<MaybeUninit<T>>);
impl<T> Slot<T> {
    // SAFETY: the caller owns an unpublished, writable slot. No reader may
    // use it until a release operation publishes the initialized value.
    unsafe fn write(&self, item: T) {
        #[cfg(not(frun_loom))]
        unsafe {
            (*self.0.get()).write(item);
        }
        #[cfg(frun_loom)]
        self.0.with_mut(|ptr| unsafe {
            (*ptr).write(item);
        });
    }
    // SAFETY: the caller exclusively claimed this initialized slot and
    // prevents its reuse until the read finishes.
    unsafe fn read(&self) -> T {
        #[cfg(not(frun_loom))]
        unsafe {
            (*self.0.get()).assume_init_read()
        }
        #[cfg(frun_loom)]
        self.0.with(|ptr| unsafe { (*ptr).assume_init_read() })
    }
}

// Separate producer and consumer writes, including across adjacent rings.
struct Ring<T> {
    // Keep losing thieves off both cursors. The owner never polls this flag.
    stealing: CachePadded<atomic::AtomicBool>,
    head: CachePadded<AtomicWord>,
    tail: CachePadded<AtomicWord>,
    slots: Box<[Slot<T>]>,
}

// SAFETY: values cross threads by move. Only the owner initializes free
// slots. Readers must win a claim and thieves hold the slots until their
// last read. Both ends use release/acquire for publication and reclamation.
unsafe impl<T: Send> Sync for Ring<T> {}

impl<T> Drop for Ring<T> {
    fn drop(&mut self) {
        if !mem::needs_drop::<T>() {
            return;
        }
        // All owners and thieves are gone. Advance before each destructor
        // so the guard drains the remaining items if one of them panics.
        struct Drain<'a, T> {
            slots: &'a [Slot<T>],
            head: usize,
            left: usize,
        }
        impl<T> Drain<'_, T> {
            fn run(&mut self) {
                while self.left > 0 {
                    let slot = &self.slots[self.head];
                    self.head = if self.head + 1 == self.slots.len() {
                        0
                    } else {
                        self.head + 1
                    };
                    self.left -= 1;
                    // SAFETY: exclusive teardown visits each ready slot once.
                    drop(unsafe { slot.read() });
                }
            }
        }
        impl<T> Drop for Drain<'_, T> {
            fn drop(&mut self) {
                self.run()
            }
        }
        let head = self.head.load(Relaxed) & LOW;
        Drain {
            slots: &self.slots,
            head: index(head),
            left: distance(head, self.tail.load(Relaxed), self.slots.len()),
        }
        .run();
    }
}

/// Single owner of a fixed-size deque. Push and pop at the newest end.
/// Peers steal the oldest items. Continuous pushes can starve old work.
pub struct LocalQueue<T> {
    ring: Arc<Ring<T>>,
    // Exclusive end of the slots already known to be writable. Consumers
    // can only extend this range. A front push must shrink it explicitly.
    limit: Word,
    _owner: PhantomData<Cell<()>>,
}

/// Cloneable remote consumer. Keeps the ring alive after the owner exits.
pub struct Stealer<T>(Arc<Ring<T>>);

impl<T> Clone for Stealer<T> {
    fn clone(&self) -> Self {
        Self(self.0.clone())
    }
}

/// A failed claim due to contention is distinct from observing an empty ring.
#[must_use]
#[derive(Debug, PartialEq, Eq)]
pub enum Steal<T> {
    /// The oldest item in the claim.
    Success(T),
    /// No ready items were observed, or the destination was the source.
    Empty,
    /// Another consumer interfered. Check for work again before sleeping.
    Retry,
}

impl<T> LocalQueue<T> {
    /// Largest supported capacity for the cursor width on this target.
    pub const MAX_CAPACITY: usize = (LAP - 1) as usize;

    /// Allocate a ring with the requested capacity, without rounding.
    pub fn new(capacity: usize) -> Result<(Self, Stealer<T>), CapacityError> {
        if capacity == 0 || capacity > Self::MAX_CAPACITY {
            return Err(CapacityError);
        }
        Layout::array::<Slot<T>>(capacity).map_err(|_| CapacityError)?;
        let slots = (0..capacity)
            .map(|_| Slot(UnsafeCell::new(MaybeUninit::uninit())))
            .collect();
        let ring = Arc::new(Ring {
            stealing: CachePadded::new(atomic::AtomicBool::new(false)),
            head: CachePadded::new(AtomicWord::new(0)),
            tail: CachePadded::new(AtomicWord::new(0)),
            slots,
        });
        let peer = Stealer(ring.clone());
        Ok((
            Self {
                ring,
                limit: LAP,
                _owner: PhantomData,
            },
            peer,
        ))
    }

    /// The fixed number of slots in the ring.
    pub fn capacity(&self) -> usize {
        self.ring.slots.len()
    }

    /// Lower bound on consecutive ordinary pushes at the owner's end.
    /// Slots held by a thief count as occupied until release. Other
    /// threads can free space but cannot consume this owner's budget.
    pub fn spare_capacity(&self) -> usize {
        let tail = self.ring.tail.load(Relaxed);
        let head = oldest(self.ring.head.load(Acquire), self.capacity());
        self.capacity() - distance(head, tail, self.capacity())
    }

    /// Return the item if the next slot is occupied or held by a thief.
    pub fn try_push(&mut self, item: T) -> Result<(), Full<T>> {
        let ring = &self.ring;
        let tail = ring.tail.load(Relaxed);
        if tail == self.limit {
            self.limit = oldest(ring.head.load(Acquire), self.capacity()) ^ LAP;
            if tail == self.limit {
                return Err(Full(item));
            }
        }
        // SAFETY: this is the only producer. A concurrent steal can only
        // increase available space. Acquire pairs with reservation release.
        unsafe { ring.slots[index(tail)].write(item) }
        ring.tail.store(advance(tail, 1, self.capacity()), Release);
        Ok(())
    }

    /// Put a task at the steal end, behind all existing work for the owner.
    /// The next thief takes it first. If the ring is full or a thief still
    /// holds the preceding slot, return the original item even if there is
    /// room at the ordinary push end.
    pub fn try_push_front(&mut self, mut item: T) -> Result<(), Full<T>> {
        let ring = &self.ring;
        let tail = ring.tail.load(Relaxed);
        let mut head = ring.head.load(Acquire);
        // With no pin and no ready item, both ends coincide. There is
        // nothing for a concurrent thief to claim until we publish tail.
        if head == tail {
            self.limit = head ^ LAP;
            return self.try_push(item);
        }
        loop {
            let cursor = head & LOW;
            // A nonempty protected prefix always covers the preceding
            // slot. Its exact starting position is irrelevant here.
            let held = (head & !DECIDING) >> HALF;
            if held > 1 || cursor ^ LAP == tail {
                return Err(Full(item));
            }
            let prev = if index(cursor) == 0 {
                (cursor ^ LAP) | (self.capacity() as Word - 1)
            } else {
                cursor - 1
            };
            let slot = &ring.slots[index(prev)];
            // SAFETY: no protected prefix and the ring has room. Until
            // publication only thieves can move the head, and their claims
            // are confined to the old interval from cursor to tail.
            unsafe { slot.write(item) };
            // Preserve a pin but cancel any decision made at the old
            // cursor. A new thief acquires publication when it pins head.
            let next = (head & !(LOW | DECIDING)) | prev;
            match ring.head.compare_exchange(head, next, Release, Acquire) {
                Ok(_) => {
                    self.limit = prev ^ LAP;
                    return Ok(());
                }
                Err(actual) => {
                    // SAFETY: the CAS published nothing. The slot is still
                    // private, even if a thief just completed a whole batch.
                    item = unsafe { slot.read() };
                    head = actual;
                }
            }
        }
    }

    // Called only after a local miss. Deliver the first ticket directly,
    // then publish the effect of successive front pushes in one store.
    pub(in crate::scheduler) fn refill_from<const LIMIT: usize>(
        &mut self,
        global: &GlobalQueue<T>,
    ) -> Option<T> {
        let ring = &self.ring;
        let cap = self.capacity();
        let tail = ring.tail.load(Relaxed);
        let head = ring.head.load(Acquire);
        debug_assert_eq!(head & LOW, tail);
        // A thief can still hold the slots immediately before head.
        // Use the free interval starting at tail, even for front insertion.
        let start = oldest(head, cap);
        let space = cap - distance(start, tail, cap);
        // Most refills fit without wrapping. Select that window once.
        // A shorter claim writes only its first n - 1 slots.
        let base = index(tail);
        let window = ring.slots.get(base..base + LIMIT.saturating_sub(1));
        let mut first = None;
        let n = global.take_indexed(
            LIMIT.min(space + 1),
            std::time::Duration::ZERO,
            |item, remaining| {
                if first.is_none() {
                    first = Some(item);
                } else {
                    // At most one wrap since n - 1 <= space <= cap.
                    let slot = if let Some(slots) = window {
                        &slots[remaining]
                    } else {
                        let i = base + remaining;
                        &ring.slots[if i < cap { i } else { i - cap }]
                    };
                    // SAFETY: remaining counts down from n-2 to zero. The
                    // owner exclusively writes these distinct free slots.
                    // Thieves cannot see the suffix until the release below.
                    unsafe { slot.write(item) };
                }
            },
        );
        if n > 1 {
            // A single advance can cross the previous cached push limit.
            self.limit = start ^ LAP;
            ring.tail.store(advance(tail, n - 1, cap), Release);
        }
        first
    }

    /// Remove the newest ready item. An in-flight steal can take a
    /// disjoint prefix but cannot delay this operation until it finishes.
    #[inline]
    pub fn pop(&mut self) -> Option<T> {
        let ring = &self.ring;
        let tail = ring.tail.load(Relaxed);
        let head = ring.head.load(Relaxed);
        if head & LOW == tail {
            return None;
        }
        // A one-slot queue always takes the wrap path.
        if index(tail) == 0 {
            return self.pop_wrapped(head, tail);
        }
        self.pop_at(head, tail, tail - 1)
    }

    // Keep wrap arithmetic and single-slot arbitration out of the
    // common push/pop loop, even when pop is called through an adapter.
    #[inline(never)]
    fn pop_wrapped(&mut self, head: Word, tail: Word) -> Option<T> {
        if self.capacity() == 1 {
            self.pop_single(head, tail)
        } else {
            self.pop_at(head, tail, retreat(tail, 1, self.capacity()))
        }
    }

    // Both callers observed a nonempty interval. Only this owner can
    // change tail, and next is its predecessor in a multi-slot ring.
    // The second head load below accounts for intervening claims.
    #[inline]
    fn pop_at(&mut self, head: Word, tail: Word, next: Word) -> Option<T> {
        let ring = &self.ring;
        debug_assert_ne!(head & LOW, tail);
        debug_assert!(self.capacity() > 1);
        debug_assert_eq!(next, retreat(tail, 1, self.capacity()));
        // The thief pins head then samples tail, also with SeqCst.
        // If it saw an older tail, its pin precedes this head load in
        // SC order. We must then see the decision or a later update.
        // Otherwise it cannot use the old tail to claim this slot.
        ring.tail.store(next, SeqCst);
        let current = observe_after_publish(&ring.head);
        if current & DECIDING != 0 {
            if self.lost_pop(current, tail) {
                return None;
            }
        } else if current & LOW == tail {
            ring.tail.store(tail, Release);
            return None;
        }
        // SAFETY: the item was not claimed, and any decision that could
        // still claim it was cancelled. Only this owner can reuse it.
        Some(unsafe { ring.slots[index(next)].read() })
    }

    #[inline(never)]
    fn lost_pop(&self, actual: Word, tail: Word) -> bool {
        // Once head reaches the old tail there is nothing left to claim
        // until the owner publishes more work. Otherwise cancel the
        // current decision and check again at that RMW. A tentative
        // retraction past the head is empty in Reservation::ready.
        if actual & LOW == tail || self.ring.head.fetch_and(!DECIDING, Release) & LOW == tail {
            self.ring.tail.store(tail, Release);
            return true;
        }
        false
    }

    // A backward step in a one-slot ring aliases a full ring. Move the
    // head instead, preserving any pin and cancelling its decision.
    fn pop_single(&mut self, mut head: Word, tail: Word) -> Option<T> {
        let ring = &self.ring;
        while head & LOW != tail {
            let next = (head & !(LOW | DECIDING)) | tail;
            match ring
                .head
                .compare_exchange_weak(head, next, Release, Relaxed)
            {
                Ok(_) => {
                    // SAFETY: only the winner can move the only value.
                    return Some(unsafe { ring.slots[0].read() });
                }
                Err(actual) => head = actual,
            }
        }
        None
    }
}

#[cfg(all(test, frun_loom))]
mod model;
#[cfg(all(test, not(frun_loom)))]
mod tests;
