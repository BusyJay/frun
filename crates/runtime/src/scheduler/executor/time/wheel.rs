//! Intrusive registrations for pinned futures (RFC 0007).
//!
//! A link is published only after pinning and binding a home wheel.
//! Both lists of every bucket are protected by the same wheel mutex.
//! Only the future changes home, always while unlinked. A pending
//! registration must be unlinked under that mutex before reclamation.
//! A claim exports owned targets, never node pointers or references.
mod gate;

use super::*;
use std::{
    cell::{Cell, UnsafeCell},
    marker::PhantomPinned,
    ptr::NonNull,
    sync::atomic::{AtomicU32, Ordering::Release},
};

#[cfg(all(target_has_atomic = "64", not(frun_queue_narrow)))]
use std::sync::atomic::AtomicU64;

// Preserve the same total order on targets lacking native 64-bit RMWs.
// All accesses on the fallback path take the corresponding hint lock.
#[cfg(any(not(target_has_atomic = "64"), frun_queue_narrow))]
mod narrow {
    use std::sync::{Mutex, atomic::Ordering};
    pub(crate) struct Hint(Mutex<u64>);
    impl Hint {
        pub(crate) fn new(v: u64) -> Self {
            Self(Mutex::new(v))
        }
        pub(crate) fn load(&self, _: Ordering) -> u64 {
            *self.0.lock().unwrap()
        }
        pub(crate) fn store(&self, v: u64, _: Ordering) {
            *self.0.lock().unwrap() = v;
        }
    }
}
#[cfg(any(not(target_has_atomic = "64"), frun_queue_narrow))]
use narrow::Hint as AtomicU64;

// Rows hold 64 buckets each. The leaf and 256-tick rings each use
// four rows. An entire 256-tick window can land directly in the leaf
// when its start is reached. Unlink recovers the row from the list tag.
const SHIFT: [u32; 16] = [0, 0, 0, 0, 6, 8, 8, 8, 8, 12, 18, 24, 30, 36, 42, 48];
const ROWS: usize = SHIFT.len();
const _: () = assert!(MAX_TICK >> SHIFT[ROWS - 1] < 64);

fn position(now: u64, target: u64, advance: u8) -> (usize, u64) {
    debug_assert!(target > now && target <= MAX_TICK);
    // Choose the finest ring that can represent the digit distance.
    // Each tuple gives its first row, slot mask and promotion advance.
    // The previous ring must have rejected the target. This puts the
    // next boundary at least 193 ticks ahead at row 4, 3841 at row 5
    // and 61441 at row 9. Even the earliest mixed visit stays in the
    // future and leaves the whole bucket inside the finer ring.
    let phase = u64::from(advance);
    for (row, mask, early) in [
        (0, 255, 0),
        (4, 63, phase / 4),
        (5, 255, phase),
        (9, 63, 65_536 - 4096),
        (10, 63, 0),
        (11, 63, 0),
        (12, 63, 0),
        (13, 63, 0),
        (14, 63, 0),
        (15, 63, 0),
    ] {
        let shift = SHIFT[row];
        let digit = target >> shift;
        if digit - (now >> shift) <= mask {
            let visit = (digit << shift) - early;
            debug_assert!(now < visit && visit <= target);
            return (row * 64 + (digit & mask) as usize, visit);
        }
    }
    unreachable!("the last ring covers MAX_TICK")
}

type Link = Option<NonNull<Entry>>;
// A bucket's six-bit digit is already in the tick. Preserve only
// the row and physical list across a flip. The flags above them
// survive promotion. A terminal transition preserves the binding.
const KEY_HIGH_BITS: u32 = 20;
const LIST_BITS: u32 = 5;
const BOUND: u32 = 1 << (KEY_HIGH_BITS + LIST_BITS);
const FIRED: u32 = 1 << 31;
const CLOSED: u32 = FIRED | 1;
const _: () = {
    assert!(MAX_TICK < 1 << (32 + KEY_HIGH_BITS));
    assert!(ROWS * 2 <= 1 << LIST_BITS);
};

// Keep the atomic part 32 bits even on targets without 64-bit atomics.
// Only the wheel lock permits access to low. A poll or Drop outside
// the lock reads only high. A terminal release is the wheel's last
// access, after unlink and target extraction. Only the acquiring owner
// can reclaim the entry or start another generation.
struct Entry {
    node: UnsafeCell<Node>,
    low: Cell<u32>,
    high: AtomicU32,
}

impl Entry {
    fn set_position(&self, key: u64, slot: usize) {
        let row = slot / 128;
        debug_assert_eq!((slot / 2) % 64, (key >> SHIFT[row]) as usize & 63);
        let list = (row * 2 + slot % 2) as u32;
        let flags = self.high.load(Relaxed) & !(BOUND - 1);
        self.low.set(key as u32);
        self.high.store(
            flags | (list << KEY_HIGH_BITS) | (key >> 32) as u32,
            Relaxed,
        );
    }

    fn position(&self) -> (u64, usize) {
        let high = self.high.load(Relaxed);
        debug_assert!(high < FIRED);
        let key = (u64::from(high & ((1 << KEY_HIGH_BITS) - 1)) << 32) | u64::from(self.low.get());
        let list = ((high & (BOUND - 1)) >> KEY_HIGH_BITS) as usize;
        let row = list / 2;
        let digit = (key >> SHIFT[row]) as usize & 63;
        (key, row * 128 + digit * 2 + list % 2)
    }

    fn finish(&self, status: u32) {
        self.high
            .store(status | (self.high.load(Relaxed) & BOUND), Release);
    }

    fn result(&self) -> Option<Result> {
        match self.high.load(Acquire) & !BOUND {
            FIRED => Some(Ok(())),
            CLOSED => Some(Err(TimerError::Closed)),
            _ => None,
        }
    }
}

#[derive(Default)]
struct List {
    head: Link,
    tail: Link,
}

// A row hint is a lower bound on its next active visit. Cancellation
// may leave it early. Only a scan under the wheel lock can raise it.
struct Buckets {
    slots: Box<[Bucket]>,
    earliest: [u64; ROWS],
}

struct Bucket {
    lists: [List; 2],
    active: usize,
    draining: bool,
    first: u64,
}

// SAFETY: moving a bucket transfers only the list heads. A populated
// bucket lives behind its home wheel mutex. Every linked node is pinned,
// contains a Send target and is unlinked under that mutex before drop.
unsafe impl Send for Bucket {}

struct Node {
    prev: Link,
    next: Link,
    target: Stored,
}

// Before binding the two wake payloads are vacant. Keep a weak
// handle there until the first successful pending poll.
enum Stored {
    Idle(Option<TimerHandle>),
    Native(super::super::Task),
    Foreign(Waker),
}

impl Stored {
    fn idle(handle: Option<TimerHandle>) -> Self {
        Self::Idle(handle)
    }

    fn request(&self) -> Option<&TimerHandle> {
        let Self::Idle(handle) = self else {
            unreachable!()
        };
        handle.as_ref()
    }

    fn replace(&mut self, target: Option<Target>) -> Option<Target> {
        let next = match target {
            Some(Target::Native(task)) => Self::Native(task),
            Some(Target::Foreign(waker)) => Self::Foreign(waker),
            None => Self::Idle(None),
        };
        match std::mem::replace(self, next) {
            Self::Idle(_) => None,
            Self::Native(task) => Some(Target::Native(task)),
            Self::Foreign(waker) => Some(Target::Foreign(waker)),
        }
    }
}

impl Node {
    // SAFETY: self belongs to the pinned entry at ptr and is unlinked.
    // The caller holds its home lock until all links are consistent.
    unsafe fn link(
        &mut self,
        ptr: NonNull<Entry>,
        buckets: &mut Buckets,
        now: u64,
        key: u64,
        advance: u8,
    ) -> u64 {
        let (index, visit) = position(now, key, advance);
        let bucket = &mut buckets.slots[index];
        // SAFETY: ptr names this pinned entry. The wheel lock protects
        // the position, which remains valid across an active-list flip.
        unsafe { ptr.as_ref() }.set_position(key, index * 2 + bucket.active);
        let list = &mut bucket.lists[bucket.active];
        self.prev = list.tail;
        self.next = None;
        if let Some(tail) = list.tail {
            // SAFETY: the previous tail is linked and distinct from self.
            unsafe { (*tail.as_ref().node.get()).next = Some(ptr) };
        } else {
            list.head = Some(ptr);
        }
        list.tail = Some(ptr);
        // A common deadline needs no intermediate promotion. A different
        // key lowers the hint to a promotion visit or the earlier deadline.
        // A cancellation can leave a conservative early visit.
        bucket.first = if self.prev.is_none() || bucket.first == key {
            key
        } else {
            bucket.first.min(visit)
        };
        let hint = &mut buckets.earliest[index / 64];
        *hint = (*hint).min(bucket.first);
        bucket.first
    }

    // Module invariant: only the locked home lists can own these links.
    // Every caller holds that lock and has checked membership.
    fn unlink(&mut self, buckets: &mut Buckets, slot: usize) {
        let bucket = &mut buckets.slots[slot / 2];
        let list = &mut bucket.lists[slot % 2];
        // SAFETY: neighbors cannot be dropped or relinked under us.
        // Neither can be self. No other node borrow spans this call.
        if let Some(prev) = self.prev {
            unsafe { (*prev.as_ref().node.get()).next = self.next };
        } else {
            list.head = self.next;
        }
        if let Some(next) = self.next {
            unsafe { (*next.as_ref().node.get()).prev = self.prev };
        } else {
            list.tail = self.prev;
        }
        self.prev = None;
        self.next = None;
        if list.head.is_none() && bucket.active == slot % 2 {
            bucket.first = NEVER;
        }
    }
}

pub(super) struct Wheel {
    signal: Arc<Signal>,
    advance: u8,
    pub(super) queued: AtomicBool,
    pub(super) next: AtomicU64,
    buckets: gate::Lock<Buckets>,
}

// One 64-bit mask per physical row, including the longest supported horizon.
type Due = [u64; ROWS];

impl Wheel {
    pub(super) fn new(signal: Arc<Signal>, advance: u8) -> Self {
        let slots = ROWS * 64;
        let wheel = Self {
            signal,
            advance,
            queued: AtomicBool::new(false),
            next: AtomicU64::new(NEVER),
            buckets: gate::Lock::new(Buckets {
                earliest: [NEVER; ROWS],
                slots: (0..slots)
                    .map(|_| Bucket {
                        lists: Default::default(),
                        active: 0,
                        draining: false,
                        first: NEVER,
                    })
                    .collect(),
            }),
        };
        #[cfg(any(not(target_has_atomic = "64"), frun_queue_narrow))]
        let _ = wheel.next.load(Relaxed);
        wheel
    }

    fn lock(&self) -> gate::Guard<'_, Buckets> {
        // Destruction must unlink even when unwinding. No user code
        // runs in a critical section.
        self.buckets.lock()
    }

    // All writes to next are serialized by the bucket lock. The
    // driver only reads the hint. Signal outside the lock.
    fn lower(&self, first: u64) -> bool {
        if first < self.next.load(Relaxed) {
            self.next.store(first, SeqCst);
            true
        } else {
            false
        }
    }

    fn scan(&self, now: u64) -> Due {
        let mut due = [0; ROWS];
        let mut buckets = self.lock();
        let mut next = NEVER;
        for (row, mask) in due.iter_mut().enumerate() {
            let mut first = buckets.earliest[row];
            if first <= now {
                first = NEVER;
                let start = row * 64;
                for (i, bucket) in buckets.slots[start..start + 64].iter_mut().enumerate() {
                    if bucket.draining {
                        // The last claim will reannounce the active list.
                        continue;
                    }
                    if bucket.first <= now {
                        bucket.draining = true;
                        bucket.active ^= 1;
                        bucket.first = NEVER;
                        *mask |= 1 << i;
                    } else {
                        first = first.min(bucket.first);
                    }
                }
                buckets.earliest[row] = first;
            }
            next = next.min(first);
        }
        self.next.store(next, SeqCst);
        self.queued.store(false, SeqCst);
        drop(buckets);
        // The driver may have skipped this wheel while it was queued.
        if next != NEVER {
            self.signal.interrupt();
        }
        due
    }

    // Claim one batch from a sealed list. Promotions, including those
    // that wrap back to the same bucket, join its current active list.
    fn claim(&self, index: usize, now: u64, targets: &mut Batch<Target>) -> (bool, u64) {
        let mut buckets = self.lock();
        // Close may have already passed a promotion destination.
        if self.signal.closed.load(SeqCst) {
            return (false, NEVER);
        }
        let old = buckets.slots[index].active ^ 1;
        let mut next = NEVER;
        for _ in 0..BATCH {
            let Some(ptr) = buckets.slots[index].lists[old].head else {
                break;
            };
            // SAFETY: this list owns a link to a live pinned UnsafeCell.
            // Until the release below its owner must lock to finish
            // Drop. The borrow ends before another node is claimed.
            let entry = unsafe { ptr.as_ref() };
            // SAFETY: the wheel mutex excludes other node accesses.
            let node = unsafe { &mut *entry.node.get() };
            let (key, slot) = entry.position();
            node.unlink(&mut buckets, slot);
            if key > now {
                // SAFETY: still pinned and under the same home lock.
                next = next.min(unsafe { node.link(ptr, &mut buckets, now, key, self.advance) });
            } else if let Some(target) = node.target.replace(None) {
                targets.push(target);
                entry.finish(FIRED);
            }
        }
        let bucket = &mut buckets.slots[index];
        let more = bucket.lists[old].head.is_some();
        if !more {
            bucket.draining = false;
            // A scan can skip the active list while its predecessor
            // drains. Restore its row hint before publishing wheel.next.
            let first = bucket.first;
            let hint = &mut buckets.earliest[index / 64];
            *hint = (*hint).min(first);
            next = next.min(first);
        }
        let earlier = self.lower(next);
        drop(buckets);
        if earlier {
            self.signal.interrupt();
        }
        (more, next)
    }

    fn deliver(&self, index: usize) -> bool {
        let mut targets = Batch::new();
        let (more, _) = self.claim(index, self.signal.tick(), &mut targets);
        targets.flush();
        more
    }

    pub(super) async fn visit(self: Arc<Self>, tick: u64) {
        let due = self.scan(tick.max(self.signal.tick()));
        let mut budget = 0;
        for (row, mut mask) in due.into_iter().enumerate() {
            while mask != 0 {
                let index = row * 64 + mask.trailing_zeros() as usize;
                mask &= mask - 1;
                loop {
                    let more = self.deliver(index);
                    budget += 1;
                    if budget == 4 {
                        super::super::yield_now().await;
                        budget = 0;
                    }
                    if !more {
                        break;
                    }
                }
            }
        }
    }

    pub(super) fn close(&self) {
        let mut targets = Batch::new();
        let mut slot = 0;
        loop {
            let mut buckets = self.lock();
            while slot < buckets.slots.len() * 2 && targets.len < BATCH {
                let Some(ptr) = buckets.slots[slot / 2].lists[slot % 2].head else {
                    slot += 1;
                    continue;
                };
                // SAFETY: both active and draining lists use this lock.
                // Shutdown excludes new registrations under the same lock.
                let entry = unsafe { ptr.as_ref() };
                // SAFETY: the wheel mutex excludes other node accesses.
                let node = unsafe { &mut *entry.node.get() };
                node.unlink(&mut buckets, entry.position().1);
                if let Some(target) = node.target.replace(None) {
                    targets.push(target);
                }
                entry.finish(CLOSED);
            }
            drop(buckets);
            if targets.len == 0 {
                break;
            }
            targets.flush();
        }
    }
}

// Preserve nanosecond precision independently of the selected pool.
// A deadline before the epoch may be delayed to the epoch, never
// moved earlier. NEVER is the out-of-range sentinel.
pub(super) fn encode(origin: Instant, deadline: Option<Instant>) -> u64 {
    deadline
        .and_then(|d| u64::try_from(d.saturating_duration_since(origin).as_nanos()).ok())
        .unwrap_or(NEVER)
}

fn sample(origin: Instant, now: Instant) -> std::result::Result<u64, TimerError> {
    let elapsed = now
        .checked_duration_since(origin)
        .ok_or(TimerError::ClockFault)?;
    u64::try_from(elapsed.as_nanos()).map_err(|_| TimerError::OutOfRange)
}

fn now_ns() -> std::result::Result<u64, TimerError> {
    sample(epoch(), Instant::now())
}

/// A timer whose registration lives in the future itself.
///
/// Pin before polling or resetting. Dropping a pending timer unlinks it
/// synchronously. Ordinary `sleep(duration).await` needs no explicit pin.
/// Use `pin!` to reset the same timer without allocating a box.
///
/// ```
/// use frun_runtime::time::{Instant, TimerError, sleep};
/// use std::{pin::pin, time::Duration};
/// async fn twice() -> Result<(), TimerError> {
///     let delay = Duration::from_millis(1);
///     let mut timer = pin!(sleep(delay));
///     timer.as_mut().await?;
///     timer.as_mut().reset(Instant::now() + delay);
///     timer.as_mut().await
/// }
/// ```
#[must_use = "a sleep must be polled to register a timer"]
pub struct Sleep {
    deadline: u64,
    home: Option<Arc<Wheel>>,
    entry: Entry,
    _pin: PhantomPinned,
}

// SAFETY: the future may change threads. After publication it cannot
// change address, and all node accesses require its home mutex. The
// links point only at other pinned nodes under the same mutex.
unsafe impl Send for Sleep {}

/// Start the interval now. Bind on the first pending poll. The timer
/// stores its registration inline and allocates no separate storage.
pub fn sleep(duration: Duration) -> Sleep {
    Sleep::new(after(duration), None)
}

/// Await an absolute deadline. The wheel rounds up to a 50 µs boundary.
/// Scheduling and dispatch can add further delay.
pub fn sleep_until(deadline: Instant) -> Sleep {
    Sleep::new(Some(deadline), None)
}

impl TimerHandle {
    /// Bind an inline timer to this pool from any thread.
    pub fn sleep(&self, duration: Duration) -> Sleep {
        Sleep::new(after(duration), Some(self.clone()))
    }

    /// Bind an inline absolute deadline to this pool from any thread.
    pub fn sleep_until(&self, deadline: Instant) -> Sleep {
        Sleep::new(Some(deadline), Some(self.clone()))
    }
}

impl Sleep {
    fn new(deadline: Option<Instant>, handle: Option<TimerHandle>) -> Self {
        Self {
            deadline: encode(epoch(), deadline),
            home: None,
            entry: Entry {
                low: Cell::new(0),
                high: AtomicU32::new(if handle.is_some() { BOUND } else { 0 }),
                node: UnsafeCell::new(Node {
                    prev: None,
                    next: None,
                    target: Stored::idle(handle),
                }),
            },
            _pin: PhantomPinned,
        }
    }

    /// Unlink any pending registration. The next poll registers the
    /// new deadline, retaining an explicit TimerHandle if provided.
    pub fn reset(self: Pin<&mut Self>, deadline: Instant) {
        self.detach();
        // SAFETY: no surviving link, and no pinned field is moved.
        let this = unsafe { self.get_unchecked_mut() };
        if let Some(home) = this.home.take() {
            let bound = *this.entry.high.get_mut() & BOUND;
            let handle = (bound != 0).then(|| TimerHandle {
                pool: home.signal.pool.clone(),
            });
            this.entry.node.get_mut().target = Stored::idle(handle);
            *this.entry.high.get_mut() = bound;
            // A subsequent registration on this worker can take the
            // reference instead of dropping and reacquiring it. The
            // existing local wheel already lives until thread exit.
            let _ = LOCAL.try_with(|slot| {
                if let Some(local) = slot.get()
                    && local.wheel.get().is_some_and(|w| Arc::ptr_eq(w, &home))
                {
                    local.spare.set(Some(home));
                }
            });
        }
        this.deadline = encode(epoch(), Some(deadline));
    }

    fn detach(&self) {
        if let Some(home) = &self.home
            && self.entry.result().is_none()
        {
            let mut buckets = home.lock();
            // SAFETY: only the home wheel can access this node and we
            // hold its lock. A target exists exactly while linked.
            let node = unsafe { &mut *self.entry.node.get() };
            if let Some(old) = node.target.replace(None) {
                node.unlink(&mut buckets, self.entry.position().1);
                drop(buckets);
                isolate(|| drop(old));
            }
        }
    }

    fn wheel(&self) -> std::result::Result<Arc<Wheel>, TimerError> {
        // SAFETY: this is exclusively the first-poll path. No wheel
        // has a link to this entry before registration.
        assert!(self.home.is_none());
        let request = unsafe { &*self.entry.node.get() }.target.request();
        if let Some(home) = local(request) {
            return Ok(home);
        }
        let handle = request.ok_or(TimerError::NoDriver)?;
        let pool = handle.pool.upgrade().ok_or(TimerError::Closed)?;
        let service = pool.timers.get().ok_or(TimerError::Closed)?;
        let i = service.external.fetch_add(1, Relaxed) % service.wheels.len();
        Ok(service.wheels[i].clone())
    }
}

impl Drop for Sleep {
    fn drop(&mut self) {
        // Do not move any pinned fields before detach has completed.
        self.detach();
    }
}

impl Future for Sleep {
    type Output = Result;

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Result> {
        let deadline = self.deadline;
        if deadline == NEVER {
            return Poll::Ready(Err(TimerError::OutOfRange));
        }
        if let Some(home) = &self.home {
            if let Some(result) = self.entry.result() {
                return Poll::Ready(if result.is_ok() && now_ns()? < deadline {
                    Err(TimerError::ClockFault)
                } else {
                    result
                });
            }
            // Cloning a waker can run user code. Recheck under the lock.
            // Even a faulty clock must retire a pending registration before
            // returning an error. No stale target can survive Ready.
            let sampled = now_ns().and_then(|now| {
                (now >= home.signal.offset)
                    .then_some(now)
                    .ok_or(TimerError::ClockFault)
            });
            let replacement = sampled
                .is_ok_and(|now| now < deadline)
                .then(|| Target::new(cx.waker()));
            let mut buckets = home.lock();
            // SAFETY: home is stable and all concurrent access uses this lock.
            let node = unsafe { &mut *self.entry.node.get() };
            let (poll, old) = if let Some(result) = self.entry.result() {
                (Poll::Ready(result), replacement)
            } else if let Some(new) = replacement {
                (Poll::Pending, node.target.replace(Some(new)))
            } else {
                node.unlink(&mut buckets, self.entry.position().1);
                let target = node.target.replace(None);
                self.entry.finish(FIRED);
                (Poll::Ready(Ok(())), target)
            };
            drop(buckets);
            isolate(|| drop(old));
            if poll == Poll::Ready(Ok(())) {
                sampled?;
                if now_ns()? < deadline {
                    return Poll::Ready(Err(TimerError::ClockFault));
                }
            }
            return poll;
        }
        let sampled = now_ns()?;
        if sampled >= deadline {
            return Poll::Ready(Ok(()));
        }
        let wheel = self.wheel()?;
        // The process epoch can precede this service by an arbitrary
        // interval. A valid epoch sample can still predate the wheel.
        let elapsed = sampled
            .checked_sub(wheel.signal.offset)
            .ok_or(TimerError::ClockFault)?;
        let key = wheel.signal.key(deadline);
        let now = elapsed / TICK_NS;
        let target = Target::new(cx.waker());
        self.register(wheel, now, key, target)
    }
}

impl Sleep {
    fn register(
        self: Pin<&mut Self>,
        wheel: Arc<Wheel>,
        now: u64,
        key: u64,
        target: Target,
    ) -> Poll<Result> {
        assert!(self.home.is_none() && key > now);
        // SAFETY: this is the exclusive first poll after construction
        // or unlink. Only the unpinned home field is assigned. Publish
        // a pointer derived from the pinned UnsafeCell, never from a
        // temporary mutable reference to its contents.
        let this = unsafe { self.get_unchecked_mut() };
        let home = this.home.insert(wheel);
        let mut buckets = home.lock();
        if home.signal.closed.load(SeqCst) {
            drop(buckets);
            this.home = None;
            isolate(|| drop(target));
            return Poll::Ready(Err(TimerError::Closed));
        }
        let ptr = NonNull::from(&this.entry);
        // SAFETY: pinned, unlinked, exclusively accessed under the home
        // lock. Drop now has everything it needs to undo publication.
        let first = unsafe {
            let node = &mut *this.entry.node.get();
            let old = node.target.replace(Some(target));
            debug_assert!(old.is_none());
            node.link(ptr, &mut buckets, now, key, home.advance)
        };
        let earlier = home.lower(first);
        drop(buckets);
        if earlier {
            home.signal.interrupt();
        }
        Poll::Pending
    }
}

#[cfg(test)]
mod tests;
