//! Move completed runnable handles to a bounded batch until registry
//! removal. Each handle stays valid even if shutdown takes its chain.
use super::{Shared, Task};

const LIMIT: usize = 512;
const WARMUP: usize = 128;
#[cfg(all(target_os = "linux", target_env = "gnu"))]
const RELEASE_BATCH: usize = 128;

#[derive(Default)]
pub(super) struct Retired {
    batches: Vec<Vec<Task>>,
    count: usize,
    streak: usize,
    removed: Vec<Task>,
}

impl Retired {
    pub(super) fn push(&mut self, pool: &Shared, task: Task) {
        if pool.timers.get().is_none() || task.allocation_size() > 1024 {
            pool.retire(&task);
            return;
        }
        // Free sparse completions as they arrive. Draining their roots in
        // groups just before parking can stall unrelated timer deliveries.
        if self.streak < WARMUP {
            self.streak += 1;
            pool.retire(&task);
            return;
        }
        if self.batches.is_empty() {
            self.batches.resize_with(pool.live.lanes(), Vec::new);
        }
        let lane = task.lane();
        self.batches[lane].push(task);
        self.count += 1;
        if self.count == LIMIT {
            self.drain(pool);
        }
    }

    // A full batch keeps the worker hot. Only a search miss or exit
    // ends the run, even when there is no partial batch left to drain.
    pub(super) fn flush(&mut self, pool: &Shared) {
        self.streak = 0;
        self.drain(pool);
    }

    fn drain(&mut self, pool: &Shared) {
        if self.count == 0 {
            return;
        }
        for (i, batch) in self.batches.iter_mut().enumerate() {
            if !batch.is_empty() {
                pool.live.remove(i, batch, &mut self.removed);
            }
        }
        self.count = 0;
        self.drop_roots(pool);
    }

    fn drop_roots(&mut self, _pool: &Shared) {
        #[cfg(all(target_os = "linux", target_env = "gnu"))]
        if self.removed.len() >= RELEASE_BATCH
            && let Some(gate) = _pool.timers.get().and_then(|s| s.release.as_ref())
        {
            self.release(gate);
            return;
        }
        self.removed.clear();
    }

    #[cfg(all(target_os = "linux", target_env = "gnu"))]
    fn release(&mut self, gate: &std::sync::Mutex<()>) {
        // Many workers freeing into one glibc arena can spend
        // most of the burst contending inside free. Limit concurrency only
        // for large batches. No shard lock is held here.
        self.removed.retain(Task::detached);
        if self.removed.len() < RELEASE_BATCH {
            self.removed.clear();
            return;
        }
        // Only terminal, detached roots remain. Their futures have been
        // destroyed in place and there is no join result to drop. The lock
        // is for throughput only and protects no state.
        let _guard = gate.lock().unwrap_or_else(|e| e.into_inner());
        self.removed.clear();
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::scheduler::executor::{Executor, task::Work};
    use std::future::ready;

    #[test]
    fn sparse_retirement_stays_immediate_until_a_sustained_burst() {
        let pool = Executor::adaptive_with_timers(1).unwrap();
        let shared = &pool.shared;
        let mut retired = Retired::default();
        let add = |batch: &mut Retired| {
            let task = Work::detached(ready(())).completed_for_retirement_test();
            assert!(shared.register(&task));
            batch.push(shared, task);
        };
        for _ in 0..2 {
            for _ in 0..WARMUP {
                add(&mut retired);
            }
            assert_eq!(shared.live.len(), 0);
            retired.flush(shared);
        }
        for _ in 0..WARMUP + LIMIT {
            add(&mut retired);
        }
        assert_eq!(shared.live.len(), 0);
        add(&mut retired);
        assert_eq!(shared.live.len(), 1);
        retired.flush(shared);
        assert_eq!(shared.live.len(), 0);
        add(&mut retired);
        assert_eq!(shared.live.len(), 0);
    }

    #[cfg(all(target_os = "linux", target_env = "gnu"))]
    #[test]
    fn only_a_large_detached_batch_needs_the_release_lock() {
        use crate::scheduler::executor::join;
        use std::{sync::mpsc, time::Duration};
        let pool = Executor::adaptive_with_timers(1).unwrap();
        let shared = &pool.shared;
        let service = shared.timers.get().unwrap();
        if cfg!(any(
            feature = "custom-allocator",
            target_feature = "crt-static",
            miri
        )) {
            assert!(service.release.is_none());
        }
        let mut retired = Retired::default();
        let mut add = |work: Work| {
            let task = work.completed_for_retirement_test();
            assert!(shared.register(&task));
            retired.push(shared, task);
        };
        for _ in 0..WARMUP + RELEASE_BATCH - 1 {
            add(Work::detached(ready(())));
        }
        let (join, work) = join::wrap(ready(()));
        add(work);
        drop(join);
        // The join root must not bring the detached count up to the
        // threshold. Release the guard even if the check times out.
        std::thread::scope(|scope| {
            let guard = service.release.as_ref().map(|gate| gate.lock().unwrap());
            let (tx, rx) = mpsc::channel();
            let batch = &mut retired;
            scope.spawn(move || {
                batch.flush(shared);
                tx.send(()).unwrap();
            });
            let result = rx.recv_timeout(Duration::from_secs(5));
            drop(guard);
            result.unwrap();
        });
        assert!(retired.removed.is_empty());
        for _ in 0..WARMUP + LIMIT {
            let task = Work::detached(ready(())).completed_for_retirement_test();
            assert!(shared.register(&task));
            retired.push(shared, task);
        }
        assert_eq!(retired.count, 0);
        assert!(retired.removed.is_empty());
        assert!(shared.live.len() == 0);
    }
}
