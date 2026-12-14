//! Slow-path writer protection and terminal reclamation.
use super::*;

const SHARDS: usize = if cfg!(frun_loom) { 2 } else { 32 };

thread_local! {
    // A hint only. Collisions, nested calls and teardown are all allowed.
    static SHARD: usize = {
        static NEXT: std::sync::atomic::AtomicUsize = std::sync::atomic::AtomicUsize::new(0);
        NEXT.fetch_add(1, Relaxed) % SHARDS
    };
}

pub(super) fn shard() -> usize {
    SHARD.try_with(|n| *n).unwrap_or(0)
}

// Permanent for this queue. Only the pointer field changes after insertion.
// Null is idle, a plain address protects an operation, and a low bit hands
// the unique reclamation duty to the caller clearing this record.
struct Record<T> {
    active: CachePadded<AtomicPtr<Block<T>>>,
    next: AtomicPtr<Record<T>>,
}

pub(super) struct Visitors<T>([AtomicPtr<Record<T>>; SHARDS]);

impl<T> Visitors<T> {
    pub(super) fn new() -> Self {
        Self(std::array::from_fn(|_| AtomicPtr::new(ptr::null_mut())))
    }

    #[cfg(all(test, not(frun_loom)))]
    pub(super) fn unused(&self) -> bool {
        self.0.iter().all(|r| r.load(Relaxed).is_null())
    }

    fn register(&self, index: usize, candidate: *mut Block<T>) -> &Record<T> {
        let root = &self.0[index];
        loop {
            let first = root.load(SeqCst);
            let mut current = first;
            while !current.is_null() {
                // SAFETY: records live until exclusive queue destruction.
                let entry = unsafe { &*current };
                if entry.active.load(Relaxed).is_null()
                    && entry
                        .active
                        .compare_exchange(ptr::null_mut(), candidate, SeqCst, Relaxed)
                        .is_ok()
                {
                    return entry;
                }
                current = entry.next.load(Relaxed);
            }
            let new = Box::into_raw(Box::new(Record {
                active: CachePadded::new(AtomicPtr::new(candidate)),
                next: AtomicPtr::new(first),
            }));
            if root.compare_exchange(first, new, SeqCst, Relaxed).is_ok() {
                // SAFETY: publication transferred the box to this queue.
                return unsafe { &*new };
            }
            // SAFETY: this candidate was never visible.
            unsafe { drop(Box::from_raw(new)) };
        }
    }
}

impl<T> Drop for Visitors<T> {
    fn drop(&mut self) {
        for root in &mut self.0 {
            let mut current = root.load(Relaxed);
            while !current.is_null() {
                // SAFETY: all visits are scoped to a borrow of this queue.
                let entry = unsafe { Box::from_raw(current) };
                debug_assert!(entry.active.load(Relaxed).is_null());
                current = entry.next.load(Relaxed);
            }
        }
    }
}

pub(super) struct Visit<'a, T> {
    queue: &'a GlobalQueue<T>,
    index: usize,
    record: &'a Record<T>,
    pub(super) ptr: *mut Block<T>,
}

impl<T> Visit<'_, T> {
    pub(super) fn block(&self) -> &Block<T> {
        // SAFETY: only a successful revalidation constructs an accessible
        // visit. The record remains published for the returned borrow.
        unsafe { &*self.ptr }
    }
}

impl<T> Drop for Visit<'_, T> {
    fn drop(&mut self) {
        let old = self.record.active.swap(ptr::null_mut(), SeqCst);
        if old.addr() & 1 != 0 {
            // SAFETY: a tagged record received the only duty to finish
            // this scan. Use the reclaimer's pointer and provenance.
            unsafe {
                self.queue.scan(
                    old.map_addr(|a| a & !1),
                    self.index,
                    self.record.next.load(Relaxed),
                );
            }
        }
    }
}

impl<T> GlobalQueue<T> {
    pub(super) fn protect(&self, root: &AtomicPtr<Block<T>>, index: usize) -> Visit<'_, T> {
        loop {
            let candidate = root.load(Relaxed);
            let record = self.visitors.register(index, candidate);
            // Pair registration with the terminal scan.
            fence(SeqCst);
            // The SC order is registration, validation, removal, scan.
            // If the scan missed registration, validation observes a later
            // root. Always dereference the confirmed pointer, even on ABA.
            let confirmed = root.load(SeqCst);
            let visit = Visit {
                queue: self,
                index,
                record,
                ptr: confirmed,
            };
            if confirmed == candidate {
                return visit;
            }
            drop(visit);
        }
    }

    // SAFETY: the caller has the sole right to dispose of an unlinked
    // candidate or a detached, completed block with no outstanding visits.
    unsafe fn recycle(&self, raw: *mut Block<T>) {
        let block = unsafe { Box::from_raw(raw) };
        self.pool.push(block.slots);
    }

    // SAFETY: only the unique owner of a fully moved, detached block
    // can start a scan after the last completed range.
    // Its sole owner either recycles or hands the duty to one record.
    // New registrations cannot validate this removed incarnation. A
    // previously validated visit must clear its record before we pass it.
    pub(super) unsafe fn finish_retirement(&self, raw: *mut Block<T>) {
        // SAFETY: all ranges have finished and this is the sole scan.
        unsafe { self.scan(raw, 0, self.visitors.0[0].load(SeqCst)) }
    }

    // SAFETY: only the unique scanner or the visitor taking over may resume.
    unsafe fn scan(&self, raw: *mut Block<T>, mut index: usize, mut cursor: *mut Record<T>) {
        let tagged = raw.map_addr(|a| a | 1);
        loop {
            while !cursor.is_null() {
                // SAFETY: the list is immutable for the queue lifetime.
                let entry = unsafe { &*cursor };
                if entry.active.load(SeqCst) == raw
                    && entry
                        .active
                        .compare_exchange(raw, tagged, SeqCst, SeqCst)
                        .is_ok()
                {
                    return;
                }
                cursor = entry.next.load(Relaxed);
            }
            index += 1;
            if index == SHARDS {
                // SAFETY: both roots moved, all ranges finished, and every
                // possible prior visitor has discharged its protection.
                unsafe { self.recycle(raw) };
                return;
            }
            cursor = self.visitors.0[index].load(SeqCst);
        }
    }

    pub(super) fn successor(&self, visit: &Visit<'_, T>) -> *mut Block<T> {
        let block = visit.block();
        let next = block.next.load(Acquire);
        if !next.is_null() {
            return next;
        }
        let new = Block::new(&self.pool, (block.base + self.pool.size, visit.ptr));
        match block
            .next
            .compare_exchange(ptr::null_mut(), new, AcqRel, Acquire)
        {
            Ok(_) => new,
            Err(winner) => {
                // SAFETY: the losing candidate was never published.
                unsafe { self.recycle(new) };
                winner
            }
        }
    }
}
