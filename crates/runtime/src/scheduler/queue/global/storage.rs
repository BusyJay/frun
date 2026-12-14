//! Reusable payload arrays and immutable block identities.
use super::*;

impl<T> Pool<T> {
    pub(super) fn new(size: usize) -> Self {
        Self {
            entries: std::array::from_fn(|_| AtomicPtr::new(ptr::null_mut())),
            size,
            owned: PhantomData,
        }
    }

    fn allocate(&self) -> Storage<T> {
        self.pop().unwrap_or_else(|| {
            (0..self.size)
                .map(|_| Slot {
                    ready: Publication::new(false),
                    value: UnsafeCell::new(MaybeUninit::uninit()),
                })
                .collect()
        })
    }

    fn pop(&self) -> Option<Storage<T>> {
        for entry in &self.entries {
            let raw = entry.swap(ptr::null_mut(), Acquire);
            if !raw.is_null() {
                // SAFETY: the swap removed the unique pointer published by
                // push. Every allocation in this pool has the same length.
                return Some(unsafe {
                    Box::from_raw(ptr::slice_from_raw_parts_mut(raw, self.size))
                });
            }
        }
        None
    }

    pub(super) fn push(&self, slots: Storage<T>) {
        assert_eq!(slots.len(), self.size);
        let raw = Box::into_raw(slots);
        for entry in &self.entries {
            if entry
                .compare_exchange(ptr::null_mut(), raw.cast(), Release, Relaxed)
                .is_ok()
            {
                return;
            }
        }
        // SAFETY: neither CAS transferred ownership. Free the excess array.
        unsafe { drop(Box::from_raw(raw)) }
    }

    #[cfg(test)]
    pub(super) fn len(&self) -> usize {
        self.entries
            .iter()
            .filter(|p| !p.load(Relaxed).is_null())
            .count()
    }
}

impl<T> Drop for Pool<T> {
    fn drop(&mut self) {
        while self.pop().is_some() {}
    }
}

impl<T> Slot<T> {
    // SAFETY: only the ticket owner can write, once per generation.
    unsafe fn write(&self, item: T, generation: bool) {
        #[cfg(not(frun_loom))]
        unsafe {
            (*self.value.get()).write(item);
        }
        #[cfg(frun_loom)]
        self.value.with_mut(|ptr| unsafe {
            (*ptr).write(item);
        });
        self.ready.store(generation, Release);
    }

    // SAFETY: the range owner acquired publication and moves this value once.
    pub(super) unsafe fn read(&self) -> T {
        #[cfg(not(frun_loom))]
        unsafe {
            (*self.value.get()).assume_init_read()
        }
        #[cfg(frun_loom)]
        self.value.with(|p| unsafe { (*p).assume_init_read() })
    }

    // In a complete transposed tile each aligned group of 16 tickets
    // occupies two consecutive lanes of all eight rows. Check the tile
    // once and keep the same ticket order as sixteen calls to at().
    pub(super) fn half_tile(slots: &[Self], start: usize) -> Option<impl Iterator<Item = &Self>> {
        if !start.is_multiple_of(16) || start >= (slots.len() & !31) {
            return None;
        }
        let base = start & !31;
        let tile = &slots[base..base + 32];
        let lane = (start & 16) >> 3;
        Some((0..16).map(move |i| &tile[lane + (i & 7) * 4 + (i >> 3)]))
    }

    pub(super) fn at(slots: &[Self], i: usize) -> &Self {
        // Transpose complete 4x8 tiles. Eight consecutive u64 writers
        // start 64 bytes apart. An incomplete final tile stays linear.
        let index = if i < (slots.len() & !31) {
            (i & !31) | ((i & 7) << 2) | ((i & 24) >> 3)
        } else {
            i
        };
        &slots[index]
    }
}

impl<T> Block<T> {
    pub(super) fn new(pool: &Pool<T>, origin: (usize, *mut Self)) -> *mut Self {
        let slots = pool.allocate();
        let generation = !slots[0].ready.load(Relaxed);
        Box::into_raw(Box::new(Self {
            scalar_prefix: AtomicUsize::new(0),
            base: origin.0,
            prev: AtomicPtr::new(origin.1),
            next: AtomicPtr::new(ptr::null_mut()),
            generation,
            slots,
        }))
    }

    pub(super) fn ready(&self, i: usize) -> bool {
        Slot::at(&self.slots, i).ready.load(Acquire) == self.generation
    }

    // SAFETY: the caller holds this block's unique in-bounds write ticket.
    pub(super) unsafe fn publish(&self, i: usize, item: T) {
        let slot = Slot::at(&self.slots, i);
        // SAFETY: this is the unique writer for the current generation.
        unsafe { slot.write(item, self.generation) };
    }
}
