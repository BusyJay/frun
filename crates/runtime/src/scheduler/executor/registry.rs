//! A shard holds a common-type chain inline and a directory for other
//! concrete types. Each chain owns one raw Arc strong count per node.
use super::{CachePadded, Mutex, Shared, Task, task::Restore};
use std::{any::TypeId, cell::UnsafeCell, collections::HashMap, ptr};

pub(super) const LANES: usize = 32;
type Node = *const Link;

#[derive(Default)]
pub(super) struct Link(UnsafeCell<Links>);

#[derive(Default)]
struct Links {
    prev: Node,
    next: Node,
}

// SAFETY: membership is established once by the first poll owner.
// During membership only the lane guard grants access to the links.
// After close detaches the chain, only the closer can touch them.
unsafe impl Send for Link {}
unsafe impl Sync for Link {}

struct Chain {
    head: Node,
    restore: Restore,
}

// SAFETY: the raw pointers are owned projections of Send + Sync tasks.
// A chain may move between threads under the mutex, never concurrently.
unsafe impl Send for Chain {}

impl Chain {
    fn new(restore: Restore) -> Self {
        Self {
            head: ptr::null(),
            restore,
        }
    }

    /// # Safety
    /// This must be a newly rooted link of this chain's allocation type.
    unsafe fn insert(&mut self, node: Node) {
        // SAFETY: the caller uses the TypeId of the same task that
        // produced node. Neither the new root nor the old head can die
        // until this lane detaches them.
        unsafe {
            if !self.head.is_null() {
                (*(*self.head).0.get()).prev = node;
            }
            (*(*node).0.get()).next = self.head;
        }
        self.head = node;
    }

    fn unlink(&mut self, task: &Task) -> Task {
        // SAFETY: the terminal packet names a unique member of this
        // chain. Shutdown and late retirement are serialized by the
        // lane lock. The predecessor and successor are distinct nodes.
        let links = unsafe { &mut *task.link().0.get() };
        let node = if links.prev.is_null() {
            self.head
        } else {
            // SAFETY: the predecessor's owned raw link is intact.
            unsafe { (*(*links.prev).0.get()).next }
        };
        assert!(ptr::eq(node, task.link()));
        // SAFETY: preserve the provenance of the original projected
        // pointer, including when removing an interior node. Never use
        // the borrowed field pointer for container recovery.
        unsafe {
            if links.prev.is_null() {
                self.head = links.next;
            } else {
                (*(*links.prev).0.get()).next = links.next;
            }
            if !links.next.is_null() {
                (*(*links.next).0.get()).prev = links.prev;
            }
            *links = Links::default();
            (self.restore)(node)
        }
    }
}

impl Drop for Chain {
    fn drop(&mut self) {
        // Shutdown takes whole chains before invoking any user code.
        while !self.head.is_null() {
            let node = self.head;
            // SAFETY: the private chain owns all remaining roots. No
            // late retiree can access a link after the lane was closed.
            let task = unsafe {
                let links = &mut *(*node).0.get();
                self.head = links.next;
                *links = Links::default();
                (self.restore)(node)
            };
            task.close();
        }
    }
}

#[derive(Default)]
struct Directory {
    first: Option<(TypeId, Chain)>,
    rest: HashMap<TypeId, Chain>,
    #[cfg(test)]
    len: usize,
}

impl Directory {
    fn insert(&mut self, task: &Task) {
        let id = task.kind();
        let (node, restore) = task.root();
        let (kind, first) = self.first.get_or_insert_with(|| (id, Chain::new(restore)));
        let chain = if *kind == id {
            first
        } else {
            self.rest.entry(id).or_insert_with(|| Chain::new(restore))
        };
        // SAFETY: both the TypeId and the raw root came from task. Only
        // the first pending poll can register this allocation.
        unsafe { chain.insert(node) };
        #[cfg(test)]
        {
            self.len += 1;
        }
    }

    fn unlink(&mut self, task: &Task) -> Task {
        let id = task.kind();
        let (kind, first) = self.first.as_mut().unwrap();
        let chain = if *kind == id {
            first
        } else {
            self.rest.get_mut(&id).unwrap()
        };
        #[cfg(test)]
        {
            self.len -= 1;
        }
        chain.unlink(task)
    }
}

/// Register once, before the first pending transition. Every claimant
/// observes the original lane, including after a steal. Only a terminal
/// driver can request removal. Closing takes the directory under that
/// same lock, so a late batch can release its handles without following
/// links from a detached chain.
pub(super) struct Registry(Box<[CachePadded<Mutex<Option<Directory>>>]>);

impl Registry {
    pub(super) fn new(workers: usize) -> Self {
        Self(
            (0..workers.min(LANES))
                .map(|_| CachePadded::new(Mutex::new(Some(Directory::default()))))
                .collect(),
        )
    }

    pub(super) fn lanes(&self) -> usize {
        self.0.len()
    }

    pub(super) fn register(&self, pool: &Shared, task: &Task) -> bool {
        let i = task.place(pool);
        let mut lane = self.0[i].lock().unwrap();
        let Some(dir) = lane.as_mut() else {
            return false;
        };
        if pool.stopped() {
            return false;
        }
        dir.insert(task);
        true
    }

    pub(super) fn retire(&self, task: &Task) {
        let root = self.0[task.lane()]
            .lock()
            .unwrap()
            .as_mut()
            .map(|dir| dir.unlink(task));
        drop(root);
    }

    pub(super) fn remove(&self, i: usize, batch: &mut Vec<Task>, out: &mut Vec<Task>) {
        {
            let mut lane = self.0[i].lock().unwrap();
            if let Some(dir) = lane.as_mut() {
                out.extend(batch.iter().map(|task| dir.unlink(task)));
            }
        }
        batch.clear();
    }

    pub(super) fn close(&self) {
        for lane in &self.0 {
            let chains = lane.lock().unwrap().take();
            drop(chains);
        }
    }

    #[cfg(test)]
    pub(super) fn len(&self) -> usize {
        self.0
            .iter()
            .map(|l| l.lock().unwrap().as_ref().map_or(0, |d| d.len))
            .sum()
    }
}

#[test]
fn raw_roots_survive_mixed_chain_removals() {
    #[repr(align(1024))]
    struct Aligned([u8; 9]);
    async fn aligned(value: Aligned) {
        std::hint::black_box(value.0);
    }

    let mut dir = Directory::default();
    let tasks: Vec<_> = (0..24)
        .map(|i| match i % 3 {
            0 => Task::registry_probe(aligned(Aligned([i; 9]))),
            1 => Task::registry_probe(std::future::pending()),
            _ => Task::registry_probe(std::future::ready(())),
        })
        .collect();
    for task in &tasks {
        dir.insert(task);
        assert_eq!(task.registry_count(), 2);
    }
    assert_eq!(dir.rest.len(), 2);
    for i in [6, 13, 2, 21, 11, 0, 22, 16, 17, 23] {
        let task = &tasks[i];
        let root = dir.unlink(task);
        assert_eq!(root.key(), task.key());
        drop(root);
        assert_eq!(task.registry_count(), 1);
    }
    drop(dir);
    for task in &tasks {
        assert_eq!(task.registry_count(), 1);
    }
}

#[test]
fn raw_roots_close_against_outstanding_removals() {
    // The two sides never share list access outside the lock. Shutdown
    // walks the detached chain while late removers still own task handles.
    let lane = Mutex::new(Some(Directory::default()));
    let tasks: Vec<_> = (0..12)
        .map(|_| Task::registry_probe(std::future::pending()))
        .collect();
    for task in &tasks {
        lane.lock().unwrap().as_mut().unwrap().insert(task);
    }
    std::thread::scope(|scope| {
        scope.spawn(|| {
            for task in tasks.iter().step_by(2) {
                let root = lane.lock().unwrap().as_mut().map(|dir| dir.unlink(task));
                drop(root);
                std::thread::yield_now();
            }
        });
        scope.spawn(|| {
            let closed = lane.lock().unwrap().take();
            drop(closed);
        });
    });
    for task in &tasks {
        assert_eq!(task.registry_count(), 1);
    }
}
