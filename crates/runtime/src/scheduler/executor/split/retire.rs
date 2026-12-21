//! Move completed runnable handles to a bounded batch until registry
//! removal. Each handle stays valid even if shutdown takes its chain.
use super::{Shared, Task};

const LIMIT: usize = 512;
#[cfg(all(target_os = "linux", target_env = "gnu"))]
const RELEASE_BATCH: usize = 128;

#[derive(Default)]
pub(super) struct Retired {
    batches: Vec<Vec<Task>>,
    count: usize,
    removed: Vec<Task>,
}

impl Retired {
    pub(super) fn push(&mut self, pool: &Shared, task: Task) {
        if pool.timers.get().is_none() || task.allocation_size() > 1024 {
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
            self.flush(pool);
        }
    }

    pub(super) fn flush(&mut self, pool: &Shared) {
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

#[cfg(all(test, target_os = "linux", target_env = "gnu"))]
mod tests {
    use super::*;
    use crate::scheduler::executor::{Executor, join, task::Work};
    use std::{future::ready, sync::mpsc, time::Duration};

    #[test]
    fn only_a_large_detached_batch_needs_the_release_lock() {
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
        for _ in 0..RELEASE_BATCH - 1 {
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
        for _ in 0..LIMIT {
            let task = Work::detached(ready(())).completed_for_retirement_test();
            assert!(shared.register(&task));
            retired.push(shared, task);
        }
        assert_eq!(retired.count, 0);
        assert!(retired.removed.is_empty());
        assert!(shared.live.len() == 0);
    }
}
