//! Conditional waits shared by threads and futures.
#[cfg(target_os = "linux")]
mod futex;
mod lock;
mod park;

use crate::backoff::Backoff;
use lock::{Guard, Lock};
use std::{
    cell::{Cell, UnsafeCell},
    marker::PhantomPinned,
    pin::{Pin, pin},
    ptr::NonNull,
    sync::atomic::{AtomicU32, Ordering::Relaxed},
    task::{Context, Poll, Waker},
};

// Tune only the measured target. The cost of a spin hint varies by CPU.
#[cfg(all(target_os = "linux", target_arch = "x86_64"))]
type WaitBackoff = Backoff<2, 256>;
#[cfg(not(all(target_os = "linux", target_arch = "x86_64")))]
type WaitBackoff = Backoff<1, 128>;

/// A process-local atomic word with a shared queue for async and blocking waits.
///
/// Pin the word once, on the stack with [`pin!`] or in a shared owner with
/// [`Arc::pin`](std::sync::Arc::pin). This keeps its native queue mutex in place.
/// Notifications are hints. Always check your condition in a loop, and use
/// explicit atomic ordering to publish data.
///
/// ```
/// use frun_sync::WaitWord;
/// use std::{pin::pin, sync::atomic::Ordering::{Acquire, Release}, thread};
///
/// let pinned = pin!(WaitWord::new(0));
/// let word = pinned.as_ref();
/// thread::scope(|s| {
///     s.spawn(|| {
///         while word.atomic().load(Acquire) == 0 {
///             word.wait_blocking(0);
///         }
///     });
///     word.atomic().store(1, Release);
///     word.wake_all();
/// });
/// ```
pub struct WaitWord {
    value: AtomicU32,
    backoff: WaitBackoff,
    queue: Lock<Queue>,
}

impl WaitWord {
    /// Creates an empty queue with the given initial value.
    pub const fn new(value: u32) -> Self {
        Self {
            value: AtomicU32::new(value),
            backoff: WaitBackoff::new(),
            queue: Lock::new(Queue {
                head: None,
                tail: None,
            }),
        }
    }

    /// Changing the value does not wake waiters. Notify after publishing a change.
    pub fn atomic(&self) -> &AtomicU32 {
        &self.value
    }

    fn lock(self: Pin<&Self>) -> Guard<'_, Queue> {
        // SAFETY: queue is structurally pinned, private and never moved out.
        unsafe { self.map_unchecked(|w| &w.queue) }.lock()
    }

    /// Waits if the value still equals `expected` when polled.
    ///
    /// Dropping the future removes its registration. A notification already
    /// assigned to it may be consumed. No permits are retained.
    pub fn wait(self: Pin<&Self>, expected: u32) -> Wait<'_> {
        Wait {
            word: self,
            expected,
            node: Node::new(),
            registered: Cell::new(false),
        }
    }

    /// Blocks this thread if the word still equals `expected`.
    /// Use [Self::wait] on executor workers. On non-Linux targets this
    /// may consume a token from [std::thread::park].
    pub fn wait_blocking(self: Pin<&Self>, expected: u32) {
        if self.value.load(Relaxed) == expected {
            park::wait(self, expected);
        }
    }

    /// Selects one registered waiter. Returns whether one was found.
    pub fn wake_one(self: Pin<&Self>) -> bool {
        let target = self.lock().pop();
        if let Some(target) = target {
            target.wake();
            true
        } else {
            false
        }
    }

    /// Wakes a snapshot of the queue. Waiters added by callbacks belong to
    /// the next notification. Cancellation may remove a waiter before dispatch.
    pub fn wake_all(self: Pin<&Self>) {
        let sentinel = pin!(Node::new());
        let mut queue = self.lock();
        if queue.head == queue.tail {
            let only = queue.pop();
            drop(queue);
            if let Some(target) = only {
                target.wake()
            }
            return;
        }
        // SAFETY: Drain unlinks every remaining node before the sentinel
        // goes out of scope, even if a waker panics.
        unsafe { queue.detach(sentinel.as_ref()) };
        // The sentinel stays pinned until Drain has finished, including
        // during unwinding. No callbacks run with the queue mutex held.
        let drain = Drain {
            word: self,
            sentinel: sentinel.as_ref(),
        };
        drop(queue);
        drain.run();
        std::mem::forget(drain); // Ring is empty. Skip another lock acquisition.
    }
}

/// Future returned by [WaitWord::wait]. Each wait has its own pinned node.
#[must_use = "a wait does nothing until polled"]
pub struct Wait<'a> {
    word: Pin<&'a WaitWord>,
    node: Node,
    expected: u32,
    registered: Cell<bool>,
}

impl Wait<'_> {
    fn register(self: Pin<&mut Self>, target: Target) -> Poll<()> {
        let this = self.as_ref().get_ref();
        let mut q = this.word.lock();
        if this.registered.get() {
            if q.linked(&this.node) {
                let old = q.replace(&this.node, target);
                drop(q);
                drop(old);
                return Poll::Pending;
            }
            this.registered.set(false);
            drop(q);
            return Poll::Ready(());
        }
        if this.word.value.load(Relaxed) != this.expected {
            drop(q);
            return Poll::Ready(());
        }
        this.registered.set(true);
        // SAFETY: the pinned future borrows this word until its destructor
        // unlinks the node. No fallible work follows insertion.
        unsafe { q.push(&this.node, target) };
        Poll::Pending
    }
}
impl Future for Wait<'_> {
    type Output = ();
    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<()> {
        if !self.registered.get() && self.word.value.load(Relaxed) != self.expected {
            return Poll::Ready(());
        }
        self.register(Target::Async(cx.waker().clone()))
    }
}
impl Drop for Wait<'_> {
    fn drop(&mut self) {
        if self.registered.get() {
            let target = self.word.lock().remove(&self.node);
            drop(target);
        }
    }
}

enum Target {
    Thread(NonNull<park::Signal>),
    Async(Waker),
}
impl Target {
    fn wake(self) {
        match self {
            // SAFETY: only selection transfers a signal to wake(). The
            // stack registration waits for notify's final release store.
            Self::Thread(p) => unsafe { park::Signal::notify(p) },
            Self::Async(w) => w.wake(),
        }
    }
}

// A queue is a linear list. Detached batches form rings around a pinned
// sentinel. In either list removal writes the two neighbors, using head
// or tail only when a neighbor is absent. Both lists share the same lock.
type Link = Option<NonNull<Entry>>;
struct Queue {
    head: Link,
    tail: Link,
}
struct Entry {
    prev: Link,
    next: Link,
    target: Option<Target>,
}
struct Node {
    entry: UnsafeCell<Entry>,
    _pin: PhantomPinned,
}
impl Node {
    const fn new() -> Self {
        Self {
            entry: UnsafeCell::new(Entry {
                prev: None,
                next: None,
                target: None,
            }),
            _pin: PhantomPinned,
        }
    }
    fn ptr(&self) -> NonNull<Entry> {
        NonNull::new(self.entry.get()).unwrap()
    }
}
// SAFETY: all list access is serialized by the owning word's lock.
// Nodes move only before linking, wakers are Send, and thread signals stay live
// until the selecting thread finishes notification.
unsafe impl Send for Queue {}
unsafe impl Send for Node {}

impl Queue {
    // SAFETY invariant for this private module: all operations on a node
    // use the same word's guard, including accesses to a detached ring.
    // A live target is the membership flag. No entry reference escapes.
    unsafe fn push(&mut self, node: &Node, target: Target) {
        let p = node.ptr();
        // SAFETY: caller pins the unlinked node until removal. The tail,
        // if present, is a distinct live node under this guard.
        unsafe {
            *p.as_ptr() = Entry {
                prev: self.tail,
                next: None,
                target: Some(target),
            };
            if let Some(mut tail) = self.tail {
                tail.as_mut().next = Some(p)
            } else {
                self.head = Some(p)
            }
        }
        self.tail = Some(p);
    }
    fn linked(&self, node: &Node) -> bool {
        // SAFETY: this guard protects node's membership.
        unsafe { node.ptr().as_ref().target.is_some() }
    }
    fn replace(&mut self, node: &Node, target: Target) -> Option<Target> {
        // SAFETY: only the queue guard may change an installed target.
        unsafe { node.ptr().as_mut().target.replace(target) }
    }
    fn pop(&mut self) -> Option<Target> {
        let head = self.head?;
        // SAFETY: head is a real waiter protected by this guard.
        unsafe { self.unlink(head) }
    }
    fn remove(&mut self, node: &Node) -> Option<Target> {
        // SAFETY: the node belongs to this word and remains alive in Drop.
        unsafe { self.unlink(node.ptr()) }
    }
    unsafe fn unlink(&mut self, mut p: NonNull<Entry>) -> Option<Target> {
        // SAFETY: p is live under this guard. Both neighbors of a linked
        // node remain pinned, and neither is p. They can be the same
        // sentinel, so the two mutable accesses must not overlap.
        unsafe {
            let entry = p.as_mut();
            let target = entry.target.take()?;
            let prev = entry.prev.take();
            let next = entry.next.take();
            if let Some(mut prev) = prev {
                prev.as_mut().next = next
            } else {
                self.head = next
            }
            if let Some(mut next) = next {
                next.as_mut().prev = prev
            } else {
                self.tail = prev
            }
            Some(target)
        }
    }
    unsafe fn detach(&mut self, sentinel: Pin<&Node>) {
        let mut head = self.head.take().unwrap();
        let mut tail = self.tail.take().unwrap();
        let mut root = sentinel.ptr();
        // SAFETY: head and tail are live under this guard. The caller
        // drains the detached ring before the pinned sentinel goes away.
        unsafe {
            root.as_mut().next = Some(head);
            root.as_mut().prev = Some(tail);
            head.as_mut().prev = Some(root);
            tail.as_mut().next = Some(root);
        }
    }
}

struct Drain<'a> {
    word: Pin<&'a WaitWord>,
    sentinel: Pin<&'a Node>,
}
impl Drain<'_> {
    fn next(&self) -> Option<Target> {
        let mut q = self.word.lock();
        let root = self.sentinel.ptr();
        // SAFETY: sentinel remains live through Drop. Each non-sentinel
        // successor is still linked and protected by this same mutex.
        unsafe {
            let head = root.as_ref().next?;
            if head == root { None } else { q.unlink(head) }
        }
    }
    fn run(&self) {
        while let Some(target) = self.next() {
            target.wake()
        }
    }
}

impl Drop for Drain<'_> {
    fn drop(&mut self) {
        // A waker panicked. No waiter may retain a link into our stack.
        self.run();
    }
}

#[cfg(test)]
mod tests;
