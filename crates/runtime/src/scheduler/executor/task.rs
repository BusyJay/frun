mod notification;
use super::{
    Shared,
    clock::Clock,
    rank::{Entry, Service},
};
use notification::{Return, Slot};
use std::{
    cell::{Cell, UnsafeCell},
    future::Future,
    panic::{AssertUnwindSafe, catch_unwind},
    pin::Pin,
    sync::{
        Arc, Weak,
        atomic::{AtomicBool, Ordering::Relaxed},
    },
    task::{Context, Poll, RawWaker, RawWakerVTable, Wake, Waker},
};

// Only the driver may complete this sink. A join reader may access
// its separate synchronized result slot concurrently.
pub(super) trait Sink<T>: Send + Sync + 'static {
    /// # Safety
    /// Call once, on the unique terminal path of this allocation.
    unsafe fn finish(&self, value: Option<T>);
}

struct Detached;
impl Sink<()> for Detached {
    unsafe fn finish(&self, _: Option<()>) {}
}

// A concrete Wake implementation preserves the standard Arc waker
// vtable. Erasure changes only the view, never the allocation.
pub(super) struct Allocation<F, S> {
    header: Header,
    future: UnsafeCell<std::mem::MaybeUninit<F>>,
    sink: S,
}

// SAFETY: no shared API exposes the future. Task::run and close use
// Slot's exclusive token to serialize poll and destruction. The sink
// protects its own concurrent reader. Either thread may drop F.
unsafe impl<F: Send, S: Sync> Sync for Allocation<F, S> {}

impl<F, S> Allocation<F, S> {
    fn new(future: F, sink: S) -> Arc<Self> {
        Arc::new(Self {
            header: Header {
                state: Slot::new(),
                link: Default::default(),
            },
            future: UnsafeCell::new(std::mem::MaybeUninit::new(future)),
            sink,
        })
    }

    // SAFETY: only the unique driver or final allocation destructor may
    // retire the future. Never poll again after calling this method.
    unsafe fn retire_future(&self) {
        // SAFETY: clear the live bit before entering user Drop. If Drop
        // unwinds, cancellation and final destruction both see it cleared.
        if unsafe { self.header.state.take_live() } {
            // SAFETY: initialized exactly once at construction. The flag
            // transfer above grants exclusive destruction in place.
            unsafe { (*self.future.get()).assume_init_drop() };
        }
    }

    pub(super) fn sink(&self) -> &S {
        &self.sink
    }
}

impl<F, S> Drop for Allocation<F, S> {
    fn drop(&mut self) {
        // SAFETY: final destruction excludes every poll and cancellation.
        unsafe { self.retire_future() };
    }
}

// The only source of registry links is this concrete Arc conversion.
// Erasure for normal execution, wakers and joins remains unchanged.
type Node = *const super::registry::Link;
pub(super) type Restore = unsafe fn(Node) -> Task;

impl<F, S> Allocation<F, S>
where
    F: Future + Send + 'static,
    S: Sink<F::Output>,
{
    unsafe fn from_link(node: Node) -> Task {
        // SAFETY: a chain only contains members with the same TypeId as
        // Self. Projection and recovery use the same concrete layout,
        // including over-alignment and compiler field reordering.
        let raw = unsafe {
            node.byte_sub(std::mem::offset_of!(Self, header.link))
                .cast::<Self>()
        };
        // SAFETY: either unlink or shutdown took this node, never both.
        Task(unsafe { Arc::<Self>::from_raw(raw) })
    }
}

impl Task {
    pub(super) fn kind(&self) -> std::any::TypeId {
        std::any::Any::type_id(self.0.as_ref())
    }

    pub(super) fn root(&self) -> (Node, Restore) {
        self.0.clone().into_root()
    }
}

#[cfg(test)]
impl Task {
    pub(super) fn registry_probe(value: impl Future<Output = ()> + Send + 'static) -> Self {
        Self(Allocation::new(value, Detached))
    }

    pub(super) fn registry_count(&self) -> usize {
        Arc::strong_count(&self.0)
    }
}

impl Task {
    pub(super) fn lane(&self) -> usize {
        self.0.header().state.lane.load(Relaxed) as usize
    }

    pub(super) fn place(&self, pool: &Shared) -> usize {
        // The first poll owner publishes this immutable index before
        // handing off the poll token. A steal never changes membership.
        let id = super::time::worker_id(pool).unwrap_or(0) % super::registry::LANES;
        self.0.header().state.lane.store(id as u8, Relaxed);
        id
    }
}

trait Erased: Send + Sync + std::any::Any {
    fn into_root(self: Arc<Self>) -> (Node, Restore);
    #[cfg(all(target_os = "linux", target_env = "gnu"))]
    fn detached(&self) -> bool;
    fn header(&self) -> &Header;
    fn waker(self: Arc<Self>) -> RawWaker;
    /// # Safety
    /// Only the initial owner or a successful claimant may poll. Ready
    /// retires the future and publishes the result before returning.
    unsafe fn poll(&self, cx: &mut Context<'_>) -> Poll<()>;
    /// # Safety
    /// Only the unique unfinished driver may cancel, exactly once.
    unsafe fn cancel(&self);
}

impl<F, S> Erased for Allocation<F, S>
where
    F: Future + Send + 'static,
    S: Sink<F::Output>,
{
    #[cfg(all(target_os = "linux", target_env = "gnu"))]
    fn detached(&self) -> bool {
        std::any::TypeId::of::<S>() == std::any::TypeId::of::<Detached>()
    }

    fn into_root(self: Arc<Self>) -> (Node, Restore) {
        let raw = Arc::into_raw(self);
        // SAFETY: project the raw Arc without narrowing provenance to a
        // reference to a field. Only the matched recovery function may
        // reverse the projection and consume this reference.
        let node = unsafe { &raw const (*raw).header.link };
        (node, Self::from_link)
    }

    fn header(&self) -> &Header {
        &self.header
    }

    fn waker(self: Arc<Self>) -> RawWaker {
        RawWaker::from(self)
    }

    unsafe fn poll(&self, cx: &mut Context<'_>) -> Poll<()> {
        // SAFETY: the initial owner or claimant has the unique poll
        // token. No cancellation can destroy F during this borrow, the
        // Arc keeps F pinned, and a terminal driver cannot be claimed.
        let future = unsafe { Pin::new_unchecked((*self.future.get()).assume_init_mut()) };
        let value = std::task::ready!(future.poll(cx));
        if let Err(payload) = catch_unwind(AssertUnwindSafe(|| {
            // SAFETY: Ready consumes the unique driver and ends polling.
            unsafe { self.retire_future() }
        })) {
            isolate(|| drop(value));
            std::panic::resume_unwind(payload);
        }
        // SAFETY: sole completion. Sink implementations contain user
        // destructor and waiter panics after committing the result.
        unsafe { self.sink.finish(Some(value)) };
        Poll::Ready(())
    }

    unsafe fn cancel(&self) {
        isolate(|| {
            // SAFETY: cancellation owns the future token, even on poll
            // unwind. A failed destructor has cleared the live bit.
            unsafe { self.retire_future() };
        });
        // SAFETY: no successful publication preceded cancellation.
        unsafe { self.sink.finish(None) };
    }
}

// The initial driver is unique even if a Join already exists. Dropping
// rejected or unpolled work must cancel it regardless of the Arc count.
pub(super) struct Work(Option<Task>);

impl Work {
    pub(super) fn detached(future: impl Future<Output = ()> + Send + 'static) -> Self {
        Self::new(Allocation::new(future, Detached))
    }

    // Only this constructor creates a driver alongside a result view.
    // The reader cannot manufacture a second driver from its reference.
    pub(super) fn joined<F, S>(future: F, sink: S) -> (Arc<Allocation<F, S>>, Self)
    where
        F: Future + Send + 'static,
        S: Sink<F::Output>,
    {
        let allocation = Allocation::new(future, sink);
        (allocation.clone(), Self::new(allocation))
    }

    fn new(task: Arc<dyn Erased>) -> Self {
        Self(Some(Task(task)))
    }

    #[cfg(test)]
    pub(super) fn poll(&mut self, cx: &mut Context<'_>) -> Poll<()> {
        // Cancel on unwind so even a caught destructor panic cannot
        // allow a second test poll after the live bit was cleared.
        let mut owner = Work(self.0.take());
        // SAFETY: this guard drives the sole unpublished owner directly.
        let result = unsafe { owner.0.as_ref().unwrap().0.poll(cx) };
        if result.is_ready() {
            owner.0.take();
        } else {
            self.0 = owner.0.take();
        }
        result
    }
}

impl Drop for Work {
    fn drop(&mut self) {
        if let Some(task) = self.0.take() {
            task.close();
            // SAFETY: submission never transferred this driver.
            unsafe { task.0.cancel() };
        }
    }
}

pub(super) type Ready = Entry<Runnable>;

// Owned by exactly one running, ready or idle task. Never rebase these
// fields with virtual time when moving between workers.
#[derive(Default, Clone, Copy)]
pub(super) struct Account {
    pub lifetime: u64,
    // Starts at zero on entry into Long. Never used for Short classification.
    pub long_service: u64,
}

// A new future cannot have exposed a waker yet. Its unique driver
// moves with the packet, including during a transfer between workers.
pub(super) enum Runnable {
    New(Work),
    Resume(Task, Account),
}

impl Runnable {
    pub fn new(work: Work) -> Self {
        Self::New(work)
    }
}

pub(super) enum Outcome {
    // A terminal poll of a registered task. The worker must remove its root.
    Retire,
    Inactive,
    Requeue,
    ResumedIdle,
}

// Idle tasks never carry Fresh packets. Relative deadlines preserve
// large virtual times with short remaining requests. Never truncate
// explicit slices, long residency or extreme signed service keys.
type Metadata = (Weak<Shared>, bool, Account);
enum Resume {
    Compact {
        short: bool,
        pool: Weak<Shared>,
        lifetime: u64,
        base: i64,
        remaining: u32,
        slice: u32,
        long_service: u32,
    },
    Wide(Box<Entry<Metadata>>),
}

impl From<Entry<Metadata>> for Resume {
    fn from(item: Entry<Metadata>) -> Self {
        let Service { v, d, slice } = item.time;
        let (pool, short, account) = item.value;
        if let Ok(base) = i64::try_from(v)
            && let Ok(slice) = u32::try_from(slice)
            && let Some(delta) = d.checked_sub(v)
            && let Ok(remaining) = u32::try_from(delta)
            && let Ok(long_service) = u32::try_from(account.long_service)
        {
            Self::Compact {
                short,
                pool,
                lifetime: account.lifetime,
                base,
                remaining,
                slice,
                long_service,
            }
        } else {
            Self::Wide(Box::new(Entry {
                time: item.time,
                value: (pool, short, account),
            }))
        }
    }
}

impl Resume {
    fn unpack(self) -> Entry<Metadata> {
        match self {
            Self::Compact {
                short,
                pool,
                lifetime,
                base,
                remaining,
                slice,
                long_service,
            } => {
                let v = i128::from(base);
                Entry {
                    value: (
                        pool,
                        short,
                        Account {
                            lifetime,
                            long_service: long_service.into(),
                        },
                    ),
                    time: Service {
                        v,
                        d: v + i128::from(remaining),
                        slice: slice.into(),
                    },
                }
            }
            Self::Wide(item) => *item,
        }
    }
}

// The slot transfers only the right to access the pinned future. A
// refcounted driver inside its own notification state would form a cycle.
struct Header {
    link: super::registry::Link,
    state: Slot<(), Resume>,
}

#[derive(Clone)]
pub(super) struct Task(Arc<dyn Erased>);

struct PollWake<'a> {
    task: &'a Task,
    notified: AtomicBool,
}

impl<'a> PollWake<'a> {
    fn new(task: &'a Task) -> Self {
        Self {
            task,
            notified: AtomicBool::new(false),
        }
    }

    #[inline(always)]
    fn poll_catching(
        &self,
        poll: impl FnOnce(&mut Context<'_>) -> Poll<()>,
    ) -> (std::thread::Result<Poll<()>>, bool) {
        self.poll(|cx| {
            CURRENT.with(|current| {
                let old = current.replace(Current {
                    task: self.task,
                    waker: cx.waker(),
                    notified: false,
                });
                // Catch inside the borrow of the stack waker. Restore
                // the enclosing poll before either borrow can end.
                let result = catch_unwind(AssertUnwindSafe(|| poll(cx)));
                (result, current.replace(old).notified)
            })
        })
    }

    #[inline(always)]
    fn poll<R>(&self, poll: impl FnOnce(&mut Context<'_>) -> R) -> R {
        unsafe fn clone(data: *const ()) -> RawWaker {
            // SAFETY: poll lends this Sync object only while both source
            // references are valid. No reference escapes in the clone.
            let wake = unsafe { &*data.cast::<PollWake<'_>>() };
            let task = wake.task;
            // A timer can retain a typed reference for batched activation.
            // No pointer extracted from an opaque waker is dereferenced.
            let _ = CAPTURE.try_with(|slot| {
                if let Some(old) = slot.take() {
                    slot.set(Some(Some(task.clone())));
                    drop(old);
                }
            });
            task.0.clone().waker()
        }

        unsafe fn wake(data: *const ()) {
            // SAFETY: same lifetime as clone. The owner consumes the flag
            // exclusively after all borrowed callbacks have returned.
            let wake = unsafe { &*data.cast::<PollWake<'_>>() };
            wake.notified.store(true, Relaxed);
        }

        static TABLE: RawWakerVTable = RawWakerVTable::new(clone, wake, wake, |_| {});
        // SAFETY: only &Waker is exposed for this call, including unwind.
        // Its drop owns nothing. Clones have the Arc-backed Wake vtable
        // and cannot access this stack frame once the call returns.
        let waker = unsafe { Waker::new(std::ptr::from_ref(self).cast(), &TABLE) };
        poll(&mut Context::from_waker(&waker))
    }
}

#[derive(Clone, Copy)]
struct Current {
    task: *const Task,
    // Identity of the live Waker object, never its opaque data.
    waker: *const Waker,
    notified: bool,
}

thread_local! {
    static CAPTURE: Cell<Option<Option<Task>>> = const { Cell::new(None) };

    // A test future can prescribe the charge for its current poll.
    #[cfg(test)]
    pub(super) static POLL_SERVICE_NS: Cell<Option<i128>> = const { Cell::new(None) };

    static CURRENT: Cell<Current> = const { Cell::new(Current {
        task: std::ptr::null(),
        waker: std::ptr::null(),
        notified: false,
    }) };
}

#[inline]
fn with_current<R>(f: impl FnOnce(&Task, *const Waker, &Cell<Current>) -> R) -> Option<R> {
    CURRENT
        .try_with(|slot| {
            let active = slot.get();
            // SAFETY: only poll_catching installs a non-null task. Its
            // shared borrow spans this thread's entire poll, including
            // unwinding. Nested polls restore the live outer pair. The
            // callback cannot return a borrow of the task.
            let task = unsafe { active.task.as_ref() }?;
            Some(f(task, active.waker, slot))
        })
        .ok()
        .flatten()
}

// A wrapper can clone a native waker but return a different target.
// Confirm the final identity and restore the scope on unwind or reentry.
#[inline(always)]
pub(super) fn timer_target(source: &Waker) -> Result<Task, Waker> {
    // Only the actual borrowed waker bypasses clone verification.
    if let Some(Some(task)) =
        with_current(|task, waker, _| std::ptr::eq(waker, source).then(|| task.clone()))
    {
        return Ok(task);
    }
    struct Restore<'a>(&'a Cell<Option<Option<Task>>>);
    impl Drop for Restore<'_> {
        fn drop(&mut self) {
            self.0.set(None);
        }
    }
    CAPTURE
        .try_with(|slot| {
            if let Some(active) = slot.take() {
                slot.set(Some(active));
                return Err(source.clone());
            }
            slot.set(Some(None));
            let _restore = Restore(slot);
            let owned = source.clone();
            if let Some(Some(task)) = slot.take()
                && owned.will_wake(&task.waker())
            {
                return Ok(task);
            }
            Err(owned)
        })
        .unwrap_or_else(|_| Err(source.clone()))
}

impl Task {
    pub(super) fn link(&self) -> &super::registry::Link {
        &self.0.header().link
    }

    #[cfg(all(target_os = "linux", target_env = "gnu"))]
    pub(super) fn detached(&self) -> bool {
        self.0.detached()
    }

    pub(super) fn allocation_size(&self) -> usize {
        std::mem::size_of_val(&*self.0)
    }

    pub(super) fn key(&self) -> usize {
        Arc::as_ptr(&self.0).addr()
    }

    pub(super) fn waker(&self) -> Waker {
        // SAFETY: Erased::waker always returns the standard library's
        // RawWaker from an owned Arc implementing Wake.
        unsafe { Waker::from_raw(self.0.clone().waker()) }
    }

    pub fn close(&self) {
        if self.0.header().state.close().is_some() {
            // SAFETY: close acquired the idle or queued poll token.
            // A running owner cancels itself after observing CLOSED.
            unsafe { self.0.cancel() };
        }
    }

    pub(super) fn timer_ready(self) -> Option<(Weak<Shared>, bool, Ready)> {
        let (owner, time, short, account) = self.0.header().take_resume()?;
        Some((
            owner,
            short,
            Entry {
                value: Runnable::Resume(self, account),
                time,
            },
        ))
    }

    // Keep the caller's accounting closure and the hot self-wake path
    // in the same dispatch loop.
    #[inline(always)]
    pub fn run(
        item: &mut Ready,
        pool: &Arc<Shared>,
        clock: &mut Clock,
        finish: impl FnOnce(&mut Service, &mut Account, Option<Poll<()>>) -> (bool, i128),
    ) -> Outcome {
        // Remove the initial cancellation guard before polling. In
        // particular, unwinding in accounting after a successful poll
        // must never cancel an already published join result.
        let initial;
        let (task, mut account, resumed) = match &mut item.value {
            Runnable::New(work) => {
                initial = Some(work.0.take().unwrap());
                (initial.as_ref().unwrap(), Account::default(), false)
            }
            Runnable::Resume(task, account) => {
                // SAFETY: only the wake winner or previous poll owner
                // can publish this packet. A steal transfers ownership.
                if unsafe { task.0.header().state.claim() }.is_none() {
                    return Outcome::Inactive;
                }
                initial = None;
                (&*task, *account, true)
            }
        };
        let wake = PollWake::new(task);
        let ((result, local), elapsed) = clock.measure(|| {
            wake.poll_catching(|cx| {
                // SAFETY: the initial driver or winning claim owns the only
                // poll token. Close cannot access the future until publication.
                unsafe { task.0.poll(cx) }
            })
        });
        #[cfg(test)]
        let elapsed = POLL_SERVICE_NS.take().unwrap_or(elapsed);
        let notified = wake.notified.into_inner() || local;
        // Charge elapsed occupancy even on completion and unwind.
        item.time.charge(elapsed.max(1));
        let (short, mean) = finish(&mut item.time, &mut account, result.as_ref().ok().copied());
        let pending = matches!(result, Ok(Poll::Pending));
        if let Some(task) = initial {
            if !pending {
                // SAFETY: this first poll will never publish a packet.
                unsafe { task.0.header().state.finish() };
                if result.is_err() {
                    // SAFETY: unwinding left the initial driver unfinished.
                    unsafe { task.0.cancel() };
                    discard(result);
                }
                return Outcome::Inactive;
            }
            item.value = Runnable::Resume(task, account);
        }
        let Runnable::Resume(task, saved) = &mut item.value else {
            unreachable!()
        };
        *saved = account;
        if pending && !pool.stopped() && (resumed || pool.register(task)) {
            // Registration roots an idle task even without a saved waker.
            // SAFETY: this is the only owner after the first poll or claim.
            // The closure packs scheduler data and creates a weak
            // reference. A failed idle transition must keep item.time
            // in the original worker's coordinate system.
            let returned = unsafe {
                task.0.header().state.pending((), notified, || {
                    let mut time = item.time;
                    time.shift(-mean);
                    Resume::from(Entry {
                        time,
                        value: (Arc::downgrade(pool), short, account),
                    })
                })
            };
            return match returned {
                Return::Requeue => Outcome::Requeue,
                Return::Idle if resumed => Outcome::ResumedIdle,
                Return::Idle => Outcome::Inactive,
                Return::Cancelled(()) => {
                    // SAFETY: close delegated the unfinished driver to us.
                    unsafe { task.0.cancel() };
                    Outcome::Inactive
                }
            };
        }
        // SAFETY: we own the sole running token and will never republish.
        unsafe { task.0.header().state.finish() };
        if !matches!(result, Ok(Poll::Ready(()))) {
            // SAFETY: still the running owner, after panic or shutdown.
            unsafe { task.0.cancel() };
        }
        discard(result);
        if resumed {
            Outcome::Retire
        } else {
            Outcome::Inactive
        }
    }
}

fn discard<T>(value: T) {
    isolate(|| drop(value));
}

pub(super) fn isolate(f: impl FnOnce()) {
    // A panicking user destructor must not take down the worker.
    if let Err(payload) = catch_unwind(AssertUnwindSafe(f)) {
        // Drop ordinary payloads. Only abandon a second payload if the
        // first one's destructor itself panics, to bound recursion.
        if let Err(second) = catch_unwind(AssertUnwindSafe(|| drop(payload))) {
            std::mem::forget(second);
        }
    }
}

impl Header {
    fn activate(&self) -> Option<(Arc<Shared>, Service, bool, Account)> {
        let (owner, time, short, account) = self.take_resume()?;
        Some((owner.upgrade()?, time, short, account))
    }

    fn take_resume(&self) -> Option<(Weak<Shared>, Service, bool, Account)> {
        // Only the current poll owner may defer an owned wake. Another
        // thread or target still needs the atomic release in Slot::wake.
        if with_current(|task, _, slot| {
            if !std::ptr::eq(task.0.header(), self) {
                return false;
            }
            slot.set(Current {
                notified: true,
                ..slot.get()
            });
            true
        })
        .unwrap_or(false)
        {
            return None;
        }
        let resume = self.state.wake()?.unpack();
        let (owner, short, account) = resume.value;
        Some((owner, resume.time, short, account))
    }
}

impl<F, S> Wake for Allocation<F, S>
where
    F: Future + Send + 'static,
    S: Sink<F::Output>,
{
    fn wake(self: Arc<Self>) {
        if let Some((pool, time, short, account)) = self.header.activate() {
            super::split::resume(
                &pool,
                short,
                Entry {
                    value: Runnable::Resume(Task(self), account),
                    time,
                },
            );
        }
    }

    fn wake_by_ref(self: &Arc<Self>) {
        if let Some((pool, time, short, account)) = self.header.activate() {
            super::split::resume(
                &pool,
                short,
                Entry {
                    value: Runnable::Resume(Task(self.clone()), account),
                    time,
                },
            );
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::thread;

    fn new_task() -> Task {
        Task(Allocation::new(std::future::pending::<()>(), Detached))
    }

    #[test]
    fn suspended_metadata_round_trips_without_loss() {
        const LIMIT: i128 = u32::MAX as i128;
        for (v, d, slice, long, wide) in [
            (0, 0, 0, 0, false),
            (-100, -10, 1000, 0, false),
            (i64::MIN as i128, i64::MIN as i128 + 1, 0, 1, false),
            (
                i64::MAX as i128,
                i64::MAX as i128 + LIMIT,
                LIMIT,
                LIMIT,
                false,
            ),
            (i64::MAX as i128 + 1, i64::MAX as i128 + 2, 1, 0, true),
            (0, LIMIT + 1, 1, 0, true),
            (0, 0, LIMIT + 1, 0, true),
            (0, 0, 0, LIMIT + 1, true),
            (1, 0, 0, 0, true),
            (-1, i128::MAX, i128::MAX, 0, true),
            (1, i128::MIN, 0, 0, true),
        ] {
            for short in [true, false] {
                let account = Account {
                    lifetime: u64::MAX,
                    long_service: long as u64,
                };
                let packed = Resume::from(Entry {
                    time: Service { v, d, slice },
                    value: (Weak::new(), short, account),
                });
                assert_eq!(matches!(packed, Resume::Wide(_)), wide);
                let Entry {
                    time,
                    value: (_, class, restored),
                } = packed.unpack();
                assert_eq!((time.v, time.d, time.slice), (v, d, slice));
                assert_eq!(class, short);
                assert_eq!(restored.lifetime, account.lifetime);
                assert_eq!(restored.long_service, account.long_service);
            }
        }
    }

    #[test]
    fn unused_waker_needs_no_extra_reference() {
        let job = new_task();
        assert!(PollWake::new(&job).poll(|_| Poll::Ready(())).is_ready());
        assert_eq!(Arc::strong_count(&job.0), 1);
    }

    #[test]
    fn terminal_self_wakes_do_not_leak_to_another_poll() {
        let job = new_task();
        let wake = PollWake::new(&job);
        assert!(
            wake.poll(|cx: &mut Context<'_>| {
                for _ in 0..32 {
                    cx.waker().wake_by_ref();
                }
                Poll::Ready(())
            })
            .is_ready()
        );
        assert!(wake.notified.into_inner());
        let next = new_task();
        let wake = PollWake::new(&next);
        assert!(wake.poll(|_| Poll::<()>::Pending).is_pending());
        assert!(!wake.notified.into_inner());
    }

    #[test]
    fn resumed_borrowed_and_owned_signals_request_one_turn_on_the_same_task() {
        let task = new_task();
        let expected = task.clone();
        let other = new_task();
        let distinct = other.waker();
        let work = move |cx: &mut Context<'_>| {
            let owned = cx.waker().clone();
            // will_wake may give false negatives across codegen units.
            // Check the clone actually retained this specific task.
            assert_eq!(Arc::strong_count(&expected.0), 3);
            assert!(!owned.will_wake(&distinct));
            let borrowed = cx.waker();
            thread::scope(|s| {
                s.spawn(|| borrowed.wake_by_ref());
                s.spawn(move || owned.wake());
                borrowed.wake_by_ref();
            });
            Poll::Pending
        };
        let wake = PollWake::new(&task);
        let (result, local_owned) = wake.poll_catching(work);
        assert!(result.unwrap().is_pending());
        assert!(!local_owned);
        assert!(!other.0.header().state.notified());
        assert!(task.0.header().state.notified());
        let local = wake.notified.into_inner();
        assert!(local);
        // SAFETY: this thread owns the poll and keeps the requeue private.
        let result = unsafe { task.0.header().state.pending((), local, || unreachable!()) };
        assert!(matches!(result, Return::Requeue));
        // SAFETY: this is the only claim of the unpublished packet.
        unsafe { task.0.header().state.claim() }.unwrap();
        assert!(!task.0.header().state.notified());
    }

    #[test]
    fn timer_target_tracks_the_exact_waker_across_nested_polls() {
        let outer = new_task();
        let inner = new_task();
        let foreign = inner.waker();
        let (result, notified) = PollWake::new(&outer).poll_catching(|cx| {
            let original = cx.waker();
            assert_eq!(timer_target(original).unwrap().key(), outer.key());
            // will_wake may return false even for a clone. Check
            // delivery to the other task instead of vtable identity.
            let Err(owned) = timer_target(&foreign) else {
                panic!("captured an unrelated owned waker")
            };
            owned.wake();
            assert!(inner.0.header().state.notified());
            assert!(timer_target(Waker::noop()).is_err());
            let check_outer = || {
                // Verification can conservatively keep an owned Waker.
                // Both representations must own exactly one outer ref.
                let target = timer_target(original);
                assert_eq!(Arc::strong_count(&outer.0), 2);
                drop(target);
            };
            let (nested, _) = PollWake::new(&inner).poll_catching(|cx| {
                assert_eq!(timer_target(cx.waker()).unwrap().key(), inner.key());
                check_outer();
                Poll::Ready(())
            });
            assert!(nested.unwrap().is_ready());
            let (panicked, _) =
                PollWake::new(&inner).poll_catching(|_| panic!("restore the outer timer target"));
            assert!(panicked.is_err());
            assert_eq!(timer_target(original).unwrap().key(), outer.key());
            thread::scope(|s| {
                s.spawn(|| {
                    assert!(CURRENT.get().task.is_null());
                    check_outer();
                });
            });
            Poll::Ready(())
        });
        assert!(result.unwrap().is_ready());
        assert!(!notified);
        assert!(CURRENT.get().task.is_null());
        assert_eq!(Arc::strong_count(&outer.0), 1);
        assert_eq!(Arc::strong_count(&inner.0), 2);
    }

    #[test]
    fn owned_signal_is_local_only_for_the_current_target_and_poll() {
        let task = new_task();
        let other = new_task();
        let foreign = other.waker();
        let owned = task.waker();
        let saved = owned.clone();
        let work = move |cx: &mut Context<'_>| {
            for _ in 0..8 {
                saved.wake_by_ref();
            }
            #[expect(clippy::waker_clone_wake, reason = "exercise the consuming owned path")]
            cx.waker().clone().wake();
            foreign.wake_by_ref();
            Poll::Pending
        };
        let wake = PollWake::new(&task);
        let (result, local) = wake.poll_catching(work);
        assert!(result.unwrap().is_pending());
        assert!(local);
        assert!(!wake.notified.into_inner());
        assert!(!task.0.header().state.notified());
        assert!(other.0.header().state.notified());
        // SAFETY: this thread owns the poll and keeps the packet private.
        let returned = unsafe { task.0.header().state.pending((), local, || unreachable!()) };
        assert!(matches!(returned, Return::Requeue));
        // SAFETY: no other thread has access to the packet.
        unsafe { task.0.header().state.claim() }.unwrap();
        owned.wake();
        assert!(task.0.header().state.notified());
    }

    #[test]
    fn panicking_resumed_poll_restores_the_owned_wake_target() {
        let task = new_task();
        let work = |cx: &mut Context<'_>| {
            #[expect(clippy::waker_clone_wake, reason = "exercise the consuming owned path")]
            cx.waker().clone().wake();
            panic!("resume");
        };
        let (result, local) = PollWake::new(&task).poll_catching(work);
        assert!(result.is_err());
        assert!(local);
        assert!(!task.0.header().state.notified());
        assert!(CURRENT.get().task.is_null());
        assert!(CURRENT.get().waker.is_null());
        assert!(!CURRENT.get().notified);
    }

    #[test]
    fn joined_completions_share_one_turn_and_detached_results_send_no_signal() {
        use super::super::join;
        let task = new_task();
        let work = |cx: &mut Context<'_>| {
            let mut producer = Context::from_waker(Waker::noop());
            for _ in 0..8 {
                let (mut join, mut child) = join::wrap(async { 42 });
                assert!(Pin::new(&mut join).poll(cx).is_pending());
                assert!(child.poll(&mut producer).is_ready());
                assert_eq!(Pin::new(&mut join).poll(cx), Poll::Ready(Ok(42)));
            }
            Poll::Pending
        };
        let (result, local) = PollWake::new(&task).poll_catching(work);
        assert!(result.unwrap().is_pending());
        assert!(local);
        assert!(!task.0.header().state.notified());
        // SAFETY: the only poll owner retains the unpublished packet.
        let returned = unsafe { task.0.header().state.pending((), local, || unreachable!()) };
        assert!(matches!(returned, Return::Requeue));
        // SAFETY: only this thread can claim this packet.
        unsafe { task.0.header().state.claim() }.unwrap();
        let detached = |cx: &mut Context<'_>| {
            let (mut join, mut child) = join::wrap(async { 42 });
            assert!(Pin::new(&mut join).poll(cx).is_pending());
            drop(join);
            assert!(child.poll(cx).is_ready());
            Poll::Ready(())
        };
        let wake = PollWake::new(&task);
        let (result, local) = wake.poll_catching(detached);
        assert!(result.unwrap().is_ready());
        assert!(!local);
        assert!(!wake.notified.into_inner());
        assert!(!task.0.header().state.notified());
    }

    #[test]
    fn a_retained_waker_cannot_notify_a_later_task() {
        let job = new_task();
        let mut saved = None;
        let wake = PollWake::new(&job);
        assert!(
            wake.poll(|cx: &mut Context<'_>| {
                let owned = cx.waker().clone();
                thread::spawn(move || owned.wake()).join().unwrap();
                saved = Some(cx.waker().clone());
                Poll::Ready(())
            })
            .is_ready()
        );
        job.close();
        let next = new_task();
        saved.unwrap().wake();
        assert!(!next.0.header().state.notified());
    }

    #[test]
    fn scoped_wake_and_clone_converge_on_one_owned_task() {
        let (tx, rx) = std::sync::mpsc::channel();
        let job = new_task();
        let wake = PollWake::new(&job);
        assert!(
            wake.poll(|cx: &mut Context<'_>| {
                let waker = cx.waker();
                thread::scope(|s| {
                    s.spawn(|| waker.wake_by_ref());
                    s.spawn(|| tx.send(waker.clone()).unwrap());
                });
                Poll::<()>::Pending
            })
            .is_pending()
        );
        let notified = wake.notified.into_inner();
        let owned = rx.recv().unwrap();
        assert!(notified);
        let slot = &job.0.header().state;
        assert!(!slot.notified());
        assert_eq!(Arc::strong_count(&job.0), 2);
        // SAFETY: the scoped first poll has returned to this owner.
        let result = unsafe { slot.pending((), notified, || unreachable!()) };
        assert!(matches!(result, Return::Requeue));
        // SAFETY: the requeue above was never published to any queue.
        unsafe { slot.claim() }.unwrap();
        assert!(!slot.notified());
        thread::spawn(move || owned.wake()).join().unwrap();
        assert!(slot.notified());
        assert_eq!(Arc::strong_count(&job.0), 1);
    }

    #[test]
    fn idle_metadata_and_work_have_separate_owners_during_close() {
        use std::cell::Cell;
        let slot = Arc::new(Slot::new());
        // SAFETY: this thread is the only initial poll owner.
        let result = unsafe { slot.pending(Cell::new(17), false, || Cell::new(42)) };
        assert!(matches!(result, Return::Idle));
        let closer = slot.clone();
        let other = thread::spawn(move || closer.close().unwrap().get());
        if let Some(resume) = slot.wake() {
            assert_eq!(resume.get(), 42);
        }
        assert_eq!(other.join().unwrap(), 17);
        assert!(slot.wake().is_none());
        assert!(slot.close().is_none());
    }

    #[test]
    fn wake_or_close_during_pending_metadata_creation() {
        for cancel in [false, true] {
            let slot = Slot::new();
            // SAFETY: we own the poll. The closure models other threads
            // acting between the relaxed check and the idle transition.
            let returned = unsafe {
                slot.pending(17, false, || {
                    assert!(slot.wake().is_none());
                    if cancel {
                        assert!(slot.close().is_none());
                    }
                    42
                })
            };
            if cancel {
                assert!(matches!(returned, Return::Cancelled(17)));
                assert!(slot.close().is_none());
            } else {
                assert!(matches!(returned, Return::Requeue));
                assert_eq!(slot.close(), Some(17));
            }
        }
    }

    #[test]
    fn unwind_cannot_leave_a_borrowed_waker_in_a_future() {
        let (tx, rx) = std::sync::mpsc::channel();
        let job = new_task();
        assert!(
            PollWake::new(&job)
                .poll_catching(|cx: &mut Context<'_>| {
                    tx.send(cx.waker().clone()).unwrap();
                    panic!("first poll");
                })
                .0
                .is_err()
        );
        let weak = Arc::downgrade(&job.0);
        job.close();
        drop(job);
        rx.recv().unwrap().wake();
        assert!(weak.upgrade().is_none());
    }
}

#[cfg(test)]
mod lifetime_tests {
    use super::*;
    use std::{cell::Cell, marker::PhantomPinned, sync::atomic::AtomicUsize, thread};

    struct Dropped(Arc<AtomicUsize>);
    impl Drop for Dropped {
        fn drop(&mut self) {
            self.0.fetch_add(1, Relaxed);
        }
    }

    #[repr(align(256))]
    struct Pinned {
        address: Cell<usize>,
        _pin: PhantomPinned,
        _drop: Dropped,
    }

    impl Future for Pinned {
        type Output = ();
        fn poll(self: Pin<&mut Self>, _: &mut Context<'_>) -> Poll<()> {
            let address = std::ptr::from_ref(self.as_ref().get_ref()).addr();
            assert_eq!(address % 256, 0);
            match self.address.replace(address) {
                0 => Poll::Pending,
                old => {
                    assert_eq!(old, address);
                    Poll::Ready(())
                }
            }
        }
    }

    impl Drop for Pinned {
        fn drop(&mut self) {
            assert_eq!(std::ptr::from_ref(self).addr(), self.address.get());
        }
    }

    #[test]
    fn detached_storage_stays_pinned_and_stale_wakers_keep_only_storage() {
        for cancel in [true, false] {
            let drops = Arc::new(AtomicUsize::new(0));
            let mut work = Work::detached(Pinned {
                address: Cell::new(0),
                _pin: PhantomPinned,
                _drop: Dropped(drops.clone()),
            });
            let task = work.0.as_ref().unwrap();
            let allocation = Arc::downgrade(&task.0);
            let stale = task.waker();
            assert!(work.poll(&mut Context::from_waker(&stale)).is_pending());
            thread::spawn(move || {
                if !cancel {
                    assert!(
                        work.poll(&mut Context::from_waker(Waker::noop()))
                            .is_ready()
                    );
                }
                drop(work);
            })
            .join()
            .unwrap();
            assert_eq!(drops.load(Relaxed), 1);
            assert!(allocation.upgrade().is_some());
            stale.wake();
            assert!(allocation.upgrade().is_none());
        }
    }

    #[test]
    fn allocation_layout() {
        use crate::time::{Sleep, sleep_until};
        use std::{future::poll_fn, pin::pin, time::Instant};
        let deadline = Instant::now();
        let group = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let i = std::hint::black_box(1usize);
        let f = async move {
            let mut t = pin!(sleep_until(deadline));
            let mut first = true;
            poll_fn(|cx| {
                let p = t.as_mut().poll(cx);
                if std::mem::take(&mut first) {
                    group.fetch_add(1, Relaxed);
                }
                p
            })
            .await
            .unwrap();
            std::hint::black_box((group, deadline, i));
        };
        fn measure<F: Future<Output = ()> + Send + 'static>(f: F) {
            // A target-specific budget for this benchmark shape, not an ABI.
            #[cfg(all(target_os = "linux", target_arch = "x86_64"))]
            {
                assert!(size_of::<Sleep>() <= 64);
                assert!(size_of::<Header>() <= 64);
                assert!(size_of::<Allocation<F, Detached>>() <= 200);
            }
            println!(
                "Sleep={} Resume={} Header={} Future={} Option={} Allocation={}",
                size_of::<Sleep>(),
                size_of::<Resume>(),
                size_of::<Header>(),
                size_of_val(&f),
                size_of::<Option<F>>(),
                size_of::<Allocation<F, Detached>>(),
            );
        }
        measure(f)
    }

    #[test]
    fn last_owner_retires_an_undriven_allocation_once() {
        let drops = Arc::new(AtomicUsize::new(0));
        let captured = Dropped(drops.clone());
        let allocation = Allocation::new(async move { drop(captured) }, Detached);
        let stale = Waker::from(allocation.clone());
        drop(allocation);
        assert_eq!(drops.load(Relaxed), 0);
        drop(stale);
        assert_eq!(drops.load(Relaxed), 1);
    }

    #[test]
    fn unclaimed_join_output_drops_even_with_a_retained_task_waker() {
        let drops = Arc::new(AtomicUsize::new(0));
        let output = Dropped(drops.clone());
        let (join, mut work) = super::super::join::wrap(async move { output });
        let stale = work.0.as_ref().unwrap().waker();
        assert!(work.poll(&mut Context::from_waker(&stale)).is_ready());
        assert_eq!(drops.load(Relaxed), 0);
        drop(join);
        assert_eq!(drops.load(Relaxed), 1);
        stale.wake();
        assert_eq!(drops.load(Relaxed), 1);
    }
}

#[cfg(test)]
pub(super) fn with_test_waker(token: Arc<()>, run: impl FnOnce(&mut Context<'_>)) {
    let task = Task(Allocation::new(async move { drop(token) }, Detached));
    PollWake::new(&task).poll(|cx| run(cx));
}

#[cfg(all(test, target_os = "linux", target_env = "gnu"))]
impl Work {
    pub(super) fn completed_for_retirement_test(mut self) -> Task {
        let task = self.0.as_ref().unwrap().clone();
        assert!(
            self.poll(&mut Context::from_waker(Waker::noop()))
                .is_ready()
        );
        task
    }
}
