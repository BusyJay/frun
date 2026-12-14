//! Packed head state and two-lap ring arithmetic.
use super::{SeqCst, atomic};

#[cfg(all(not(frun_queue_narrow), target_has_atomic = "64"))]
pub(super) type Word = u64;
#[cfg(all(not(frun_queue_narrow), target_has_atomic = "64"))]
pub(super) type AtomicWord = atomic::AtomicU64;
#[cfg(any(frun_queue_narrow, not(target_has_atomic = "64")))]
pub(super) type Word = u32;
#[cfg(any(frun_queue_narrow, not(target_has_atomic = "64")))]
pub(super) type AtomicWord = atomic::AtomicU32;

// A cursor contains a physical slot and a lap bit. Equal cursors mean
// empty, opposite laps at the same slot mean full. Wrap at the actual
// capacity. This also works with a single slot.
pub(super) const HALF: u32 = Word::BITS / 2;
pub(super) const LOW: Word = (1 << HALF) - 1;
pub(super) const LAP: Word = 1 << (HALF - 1);

pub(super) fn index(cursor: Word) -> usize {
    (cursor & (LAP - 1)) as usize
}

pub(super) fn advance(cursor: Word, n: usize, cap: usize) -> Word {
    let end = index(cursor) + n;
    if end >= cap {
        ((cursor ^ LAP) & LAP) | (end - cap) as Word
    } else {
        cursor + n as Word
    }
}

// Start and end are at most one capacity apart.
pub(super) fn distance(start: Word, end: Word, cap: usize) -> usize {
    if (start ^ end) & LAP == 0 {
        index(end) - index(start)
    } else {
        cap + index(end) - index(start)
    }
}

pub(super) fn retreat(cursor: Word, n: usize, cap: usize) -> Word {
    if index(cursor) >= n {
        cursor - n as Word
    } else {
        ((cursor ^ LAP) & LAP) | (cap + index(cursor) - n) as Word
    }
}

// The low half is the next steal cursor. The high half is zero (idle),
// 1 | LAP (deciding), 1 (cancelled), or 1 + length of the claimed prefix.
// Even the largest half-batch leaves the decision bit free.
pub(super) const DECIDING: Word = LAP << HALF;
pub(super) const PIN: Word = (1 << HALF) | DECIDING;

// Both callers publish one cursor with SeqCst immediately before
// observing the other. See RFC 0004 for the two possible orders.
#[inline]
pub(super) fn observe_after_publish(cursor: &AtomicWord) -> Word {
    // Loom 0.7 models SeqCst accesses as AcqRel. Model the missing
    // store-to-load ordering with its supported SC fence (loom#180).
    #[cfg(frun_loom)]
    atomic::fence(SeqCst);
    cursor.load(SeqCst)
}

pub(super) fn oldest(head: Word, cap: usize) -> Word {
    // An idle head is already the overwrite bound.
    if head <= LOW {
        return head;
    }
    let held = (head & !DECIDING) >> HALF;
    if held <= 1 {
        head & LOW
    } else {
        retreat(head & LOW, held as usize - 1, cap)
    }
}
