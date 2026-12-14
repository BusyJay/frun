//! SegQueue-style destruction handoff between whole batches (RFC 0004).
use super::*;
use std::sync::atomic::Ordering;

const GENERATION: u8 = 1;
const DESTROY: u8 = 0xfe;
const SHIFT: usize = 1;
const MAX_RUN: usize = (DESTROY >> SHIFT) as usize - 1;

// Bound the work charged to one scalar move. Use small groups to
// exercise prefix advancement with the small blocks in the model.
const GROUP: usize = if cfg!(frun_loom) { 2 } else { 16 };

// Bit zero is the original publication generation. Bits 1..7 hold
// zero for a publication, a completed length (1..126), or DESTROY.
pub(super) struct Publication(AtomicU8);

impl Publication {
    pub(super) fn new(generation: bool) -> Self {
        Self(AtomicU8::new(generation as u8))
    }

    // Let downstream consumers fold the ordering into each slot load.
    #[inline]
    pub(super) fn load(&self, order: Ordering) -> bool {
        self.0.load(order) & GENERATION != 0
    }

    pub(super) fn store(&self, generation: bool, order: Ordering) {
        // Clear any marker from the previous use of this array.
        self.0.store(generation as u8, order);
    }
}

impl<T> GlobalQueue<T> {
    // SAFETY: this is the last access by the unique owner of [first, end).
    // It has acquired all publications and moved all values in that range.
    pub(super) unsafe fn finish_batch(&self, raw: *mut Block<T>, first: usize, end: usize) {
        // SAFETY: retirement cannot cross our unfinished range.
        let block = unsafe { &*raw };
        let generation = block.generation as u8;
        let len = end - first;
        // Only the owner starting at this boundary can advance to it.
        // Its own unfinished marker pins the allocation throughout.
        if len == 1
            && first != 0
            && first.is_multiple_of(GROUP)
            && block.scalar_prefix.load(Acquire) == first - GROUP
        {
            // Starting at a known batch boundary, each current-generation
            // singleton proves the next boundary. Independent loads avoid
            // a serial chain of dependent offsets. A miss just leaves
            // more work for retirement. Never skip our own marker.
            let single = (1 << SHIFT) | generation;
            let mut complete = true;
            for i in first - GROUP..first {
                complete &= Slot::at(&block.slots, i).ready.0.load(Acquire) == single;
            }
            if complete {
                block.scalar_prefix.store(first, Ordering::Release);
            }
        }
        if len > MAX_RUN {
            // Prepare continuation lengths before publishing the first.
            // No other owner or retirement scan can write these slots.
            // Preserve publication for the retiring reader.
            for i in (first + MAX_RUN..end).step_by(MAX_RUN) {
                let n = (end - i).min(MAX_RUN) as u8;
                Slot::at(&block.slots, i)
                    .ready
                    .0
                    .store((n << SHIFT) | generation, Ordering::Release);
            }
        }
        let marker = &Slot::at(&block.slots, first).ready.0;
        let read = ((len.min(MAX_RUN) as u8) << SHIFT) | generation;
        if marker.swap(read, AcqRel) == (generation | DESTROY) {
            // SAFETY: the prior scanner transferred its unique duty to
            // this owner. The exchange acquires the earlier moves.
            unsafe { self.retire_batches(raw, end) };
        }
        // Even the block header may already have been recycled here.
    }

    // SAFETY: caller is the sole boundary claimant. It owns the
    // detached block and excludes further head changes until return.
    pub(super) unsafe fn retire_reserved(&self, raw: *mut Block<T>, mut pause: impl FnMut()) {
        // SAFETY: the retirement duty keeps the old allocation alive.
        let block = unsafe { &*raw };
        // The release chain covers all moves in [0, first). A stale
        // prefix is also a valid starting boundary for the marker walk.
        let mut first = block.scalar_prefix.load(Acquire);
        while first < self.pool.size {
            let state = Slot::at(&block.slots, first).ready.0.load(Acquire);
            // Check generation before interpreting a recycled marker.
            // No DESTROY request has been sent for this incarnation yet.
            if state & GENERATION != block.generation as u8 || state >> SHIFT == 0 {
                // This batch may have been claimed before a writer even
                // located its block. Wait for the remaining publications
                // before unlinking any successor or requesting DESTROY.
                for i in first..self.pool.size {
                    while !block.ready(i) {
                        pause();
                    }
                }
                break;
            }
            first += (state >> SHIFT) as usize;
        }
        // SAFETY: acquired completions cover [0, first). All remaining
        // markers are initialized and first is a batch boundary.
        unsafe { self.retire_batches(raw, first) };
    }

    // SAFETY: only the head winner may start after an acquired prefix.
    // An owner that acquired DESTROY resumes at its own exclusive end.
    unsafe fn retire_batches(&self, raw: *mut Block<T>, mut first: usize) {
        // Pair with registration before the terminal visitor scan.
        fence(SeqCst);
        // SAFETY: the unique retirement duty keeps the block allocated.
        let block = unsafe { &*raw };
        let published = block.generation as u8;
        while first < self.pool.size {
            let marker = &Slot::at(&block.slots, first).ready.0;
            let mut state = marker.load(Acquire);
            if state == published {
                match marker.compare_exchange(published, published | DESTROY, AcqRel, Acquire) {
                    // The mover may free the block immediately.
                    Ok(_) => return,
                    Err(read) => state = read,
                }
            }
            // Claims partition a detached block. A strong CAS can only
            // lose to this batch's exchange. Acquire covers every move.
            debug_assert_eq!(state & GENERATION, published);
            debug_assert_ne!(state, published | DESTROY);
            let end = first + (state >> SHIFT) as usize;
            debug_assert!(first < end && end <= self.pool.size);
            first = end;
        }
        // SAFETY: every range is complete. Protected writers may remain.
        unsafe { self.finish_retirement(raw) };
    }
}
