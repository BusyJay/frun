//! Ready task selection for one worker. Parking and wake admission stay
//! with the scheduler, outside the queue operations.
use super::queue::{Full, GlobalQueue, LocalQueue, Steal, Stealer};

pub(super) const REFILL: usize = 16;

/// One local owner with borrowed access to an injector and steal handles.
/// A successful selection transfers exactly one task to the caller.
/// On a local miss, claim up to 16 global tasks. Return the first
/// and insert the rest at the steal end in ticket order. The owner
/// then pops the suffix in ticket order and peers see its last item
/// first. Batches stolen from peers retain their original deque order.
pub(super) struct WorkerQueues<'a, T> {
    local: LocalQueue<T>,
    global: &'a GlobalQueue<T>,
    peers: &'a [Stealer<T>],
    seed: usize,
}

impl<'a, T> WorkerQueues<'a, T> {
    /// The slice can include this worker's own stealer. Use distinct
    /// worker indices to vary the starting points of peer searches.
    pub(super) fn new(
        local: LocalQueue<T>,
        global: &'a GlobalQueue<T>,
        peers: &'a [Stealer<T>],
        worker_index: usize,
    ) -> Self {
        Self {
            local,
            global,
            peers,
            seed: worker_index.wrapping_add(13).max(1),
        }
    }

    /// Submit locally. The caller still owns a rejected task and must
    /// retain it if its wake has already been accepted.
    pub(super) fn try_push(&mut self, task: T) -> Result<(), Full<T>> {
        self.local.try_push(task)
    }

    /// Place a yielding task behind other local work, first for thieves.
    /// As with [`LocalQueue::try_push_front`], retain any rejected task.
    pub(super) fn try_push_front(&mut self, task: T) -> Result<(), Full<T>> {
        self.local.try_push_front(task)
    }

    /// Pop locally first. Only an empty local deque triggers a global
    /// refill. Search peers only when both queues miss. Sustained local
    /// work can defer global submissions indefinitely.
    ///
    /// Retry signals contention. Neither miss permits parking without
    /// the scheduler's final work check and notification protocol.
    #[inline]
    pub(super) fn next_task(&mut self) -> Steal<T> {
        match self
            .local
            .pop()
            .or_else(|| self.local.refill_from::<REFILL>(self.global))
        {
            Some(task) => Steal::Success(task),
            None => search_peers(&mut self.local, self.peers, &mut self.seed, |_| true),
        }
    }
}

// Keep the peer scan out of the common local hit and refill paths.
#[inline(never)]
pub(super) fn search_peers<T>(
    local: &mut LocalQueue<T>,
    peers: &[Stealer<T>],
    seed: &mut usize,
    consider: impl Fn(&Stealer<T>) -> bool,
) -> Steal<T> {
    if peers.is_empty() {
        return Steal::Empty;
    }
    let mut x = *seed;
    x ^= x << 13;
    x ^= x >> 7;
    x ^= x << 17;
    *seed = x;
    let (before, after) = peers.split_at(x % peers.len());
    let mut miss = Steal::Empty;
    for peer in after.iter().chain(before) {
        if !consider(peer) {
            continue;
        }
        match peer.steal_batch_and_pop(local) {
            Steal::Empty => {}
            Steal::Retry => miss = Steal::Retry,
            success => return success,
        }
    }
    miss
}

#[cfg(all(feature = "experimental", not(frun_loom)))]
impl<T> WorkerQueues<'_, T> {
    // The owner has already missed on its local queue. A miss on one
    // injector leaves the deque empty for the next refill attempt.
    pub(super) fn refill_or_steal<'a>(
        &mut self,
        mut sources: impl Iterator<Item = &'a GlobalQueue<T>>,
        consider: impl Fn(&Stealer<T>) -> bool,
    ) -> Steal<T>
    where
        T: 'a,
    {
        match sources.find_map(|q| self.local.refill_from::<REFILL>(q)) {
            Some(item) => Steal::Success(item),
            None => search_peers(&mut self.local, self.peers, &mut self.seed, consider),
        }
    }

    pub(super) fn pop_local(&mut self) -> Option<T> {
        self.local.pop()
    }

    // A thief may still have a claimed prefix pinned for reading.
    pub(super) fn public_slots(&self) -> usize {
        self.local.capacity() - self.local.spare_capacity()
    }
}

#[cfg(all(test, not(frun_loom)))]
mod tests;
