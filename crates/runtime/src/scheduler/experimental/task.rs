mod notification;
use super::{
    Shared,
    clock::Clock,
    rank::{Entry, Service},
};
use notification::{Return, Slot};
use std::{
    cell::Cell,
    future::Future,
    panic::{AssertUnwindSafe, catch_unwind},
    pin::Pin,
    sync::{
        Arc, OnceLock, Weak,
        atomic::{AtomicBool, Ordering::Relaxed},
    },
    task::{Context, Poll, RawWaker, RawWakerVTable, Wake, Waker},
};

pub(super) enum Work {
    Detached(Pin<Box<dyn Future<Output = ()> + Send>>),
    Joined(super::join::Driver),
}

impl Work {
    pub(super) fn poll(&mut self, cx: &mut Context<'_>) -> Poll<()> {
        match self {
            Self::Detached(f) => f.as_mut().poll(cx),
            Self::Joined(driver) => driver.poll(cx),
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

// A new future cannot have exposed a waker yet. The ready entry alone
// keeps it alive, including during a transfer between workers.
pub(super) enum Runnable {
    New(Option<Work>),
    Resume(Arc<Task>, Account),
}

impl Runnable {
    pub fn new(work: Work) -> Self {
        Self::New(Some(work))
    }
}

impl Drop for Runnable {
    fn drop(&mut self) {
        if let Self::New(work) = self {
            discard(work.take());
        }
    }
}

pub(super) enum Outcome {
    Inactive,
    Requeue,
    ResumedIdle,
}

struct Resume {
    time: Service,
    short: bool,
    account: Account,
    owner: Weak<Shared>,
}

pub(super) struct Task {
    state: Slot<Work, Resume>,
}

// Only a clone or a Pending return needs a shared task on the first poll.
// An exported waker always owns an Arc.
#[derive(Default)]
pub(super) struct FirstPoll {
    task: OnceLock<Arc<Task>>,
    used: AtomicBool,
}

impl FirstPoll {
    fn new_task() -> Arc<Task> {
        Arc::new(Task { state: Slot::new() })
    }

    fn task(&self) -> &Arc<Task> {
        self.used.store(true, Relaxed);
        self.task.get_or_init(Self::new_task)
    }

    fn pending(&mut self) -> Arc<Task> {
        *self.used.get_mut() = false;
        self.task.take().unwrap_or_else(Self::new_task)
    }

    fn recycle(&mut self) {
        // Exclusive access resumes only after every scoped callback has
        // returned. Without callbacks the cached task is still private
        // and unchanged. A retained owned clone never borrows this slot.
        if !std::mem::take(self.used.get_mut()) {
            return;
        }
        let Some(task) = self.task.get_mut() else {
            return;
        };
        if let Some(unique) = Arc::get_mut(task) {
            unique.state = Slot::new();
        } else {
            task.close();
            self.task.take();
        }
    }
}

// The borrowed waker is unique to this running poll. References
// can cross scoped threads. A clone always switches to the owned task.
struct PollWake<'a> {
    first: &'a FirstPoll,
    resumed: Option<&'a Arc<Task>>,
    notified: AtomicBool,
}

impl<'a> PollWake<'a> {
    fn new(first: &'a FirstPoll, resumed: Option<&'a Arc<Task>>) -> Self {
        Self {
            first,
            resumed,
            notified: AtomicBool::new(false),
        }
    }

    #[inline(always)]
    fn poll_catching(&self, work: &mut Work) -> (std::thread::Result<Poll<()>>, bool) {
        let mut poll = || catch_unwind(AssertUnwindSafe(|| self.poll(work)));
        let Some(task) = self.resumed else {
            return (poll(), false);
        };
        CURRENT.with(|current| {
            let old = current.replace((Arc::as_ptr(task), false));
            // Catch user unwinding inside the scope, so both exits restore
            // the previous target before dropping any returned payload.
            let result = poll();
            (result, current.replace(old).1)
        })
    }

    #[inline(always)]
    fn poll(&self, work: &mut Work) -> Poll<()> {
        unsafe fn clone(data: *const ()) -> RawWaker {
            // SAFETY: poll lends this Sync object only while both source
            // references are valid. No reference escapes in the clone.
            let wake = unsafe { &*data.cast::<PollWake<'_>>() };
            let task = wake.resumed.unwrap_or_else(|| wake.first.task());
            RawWaker::from(task.clone())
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
        work.poll(&mut Context::from_waker(&waker))
    }
}

thread_local! {
    // A test future can prescribe the charge for its current poll.
    #[cfg(test)]
    pub(super) static POLL_SERVICE_NS: Cell<Option<i128>> = const { Cell::new(None) };

    // An identity token only. The running packet keeps this Arc alive.
    // Never dereference the pointer or publish it to another thread.
    static CURRENT: Cell<(*const Task, bool)> =
        const { Cell::new((std::ptr::null(), false)) };
}

impl Task {
    pub fn close(&self) {
        discard(self.state.close());
    }

    fn activate(&self) -> Option<(Arc<Shared>, Service, bool, Account)> {
        // Only the current poll owner may defer an owned wake. Another
        // thread or target still needs the atomic release in Slot::wake.
        let ptr = std::ptr::from_ref(self);
        if CURRENT
            .try_with(|current| {
                if current.get().0 == ptr {
                    current.set((ptr, true));
                    return true;
                }
                false
            })
            .unwrap_or(false)
        {
            return None;
        }
        let resume = self.state.wake()?;
        Some((
            resume.owner.upgrade()?,
            resume.time,
            resume.short,
            resume.account,
        ))
    }

    // Keep the caller's accounting closure and the hot self-wake path
    // in the same dispatch loop.
    #[inline(always)]
    pub fn run(
        item: &mut Ready,
        pool: &Arc<Shared>,
        first: &mut FirstPoll,
        clock: &mut Clock,
        finish: impl FnOnce(&mut Service, &mut Account, Option<Poll<()>>) -> (bool, i128),
    ) -> Outcome {
        let (mut work, target, mut account) = match &mut item.value {
            Runnable::New(work) => (work.take().unwrap(), None, Account::default()),
            Runnable::Resume(task, account) => {
                // SAFETY: only an idle wake winner or a poll owner can
                // create this packet. Both finish cell access before
                // publication. Stealing transfers the unique runnable.
                let Some(work) = (unsafe { task.state.claim() }) else {
                    return Outcome::Inactive;
                };
                (work, Some(&*task), *account)
            }
        };
        let resumed = target.is_some();
        let wake = PollWake::new(first, target);
        let ((result, local), elapsed) = clock.measure(|| wake.poll_catching(&mut work));
        #[cfg(test)]
        let elapsed = POLL_SERVICE_NS.take().unwrap_or(elapsed);
        let notified = wake.notified.into_inner() || local;
        // Charge elapsed occupancy even on completion and unwind.
        item.time.charge(elapsed.max(1));
        let (short, mean) = finish(&mut item.time, &mut account, result.as_ref().ok().copied());
        let pending = matches!(result, Ok(Poll::Pending));
        if !resumed {
            if !pending {
                discard(work);
                discard(result);
                first.recycle();
                return Outcome::Inactive;
            }
            item.value = Runnable::Resume(first.pending(), account);
        }
        let Runnable::Resume(task, saved) = &mut item.value else {
            unreachable!()
        };
        *saved = account;
        if pending && !pool.stopped() && (resumed || pool.register(task)) {
            // Registration roots an idle task even without a saved waker.
            // SAFETY: this is the only owner after the first poll or claim.
            // The closure only copies scheduler data and creates a weak
            // reference. A failed idle transition must keep item.time
            // in the original worker's coordinate system.
            let returned = unsafe {
                task.state.pending(work, notified, || {
                    let mut time = item.time;
                    time.shift(-mean);
                    Resume {
                        time,
                        short,
                        account,
                        owner: Arc::downgrade(pool),
                    }
                })
            };
            return match returned {
                Return::Requeue => Outcome::Requeue,
                Return::Idle if resumed => Outcome::ResumedIdle,
                Return::Idle => Outcome::Inactive,
                Return::Cancelled(payload) => {
                    discard(payload);
                    Outcome::Inactive
                }
            };
        }
        task.close();
        if resumed {
            pool.retire(task);
        }
        discard(work);
        discard(result);
        Outcome::Inactive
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

impl Wake for Task {
    fn wake(self: Arc<Self>) {
        if let Some((pool, time, short, account)) = self.activate() {
            // Transfer the consumed waker's reference to the queue.
            super::split::resume(
                &pool,
                short,
                Entry {
                    value: Runnable::Resume(self, account),
                    time,
                },
            );
        }
    }
    fn wake_by_ref(self: &Arc<Self>) {
        if let Some((pool, time, short, account)) = self.activate() {
            super::split::resume(
                &pool,
                short,
                Entry {
                    value: Runnable::Resume(self.clone(), account),
                    time,
                },
            );
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::{future::poll_fn, thread};

    #[test]
    fn first_poll_needs_no_task_for_an_unused_waker() {
        let first = FirstPoll::default();
        let mut work = Work::Detached(Box::pin(async {}));
        assert!(PollWake::new(&first, None).poll(&mut work).is_ready());
        assert!(first.task.get().is_none());
    }

    #[test]
    fn terminal_self_wakes_need_no_task_and_do_not_leak_to_another_poll() {
        let mut first = FirstPoll::default();
        let mut work = Work::Detached(Box::pin(poll_fn(|cx| {
            for _ in 0..32 {
                cx.waker().wake_by_ref();
            }
            Poll::Ready(())
        })));
        let wake = PollWake::new(&first, None);
        assert!(wake.poll(&mut work).is_ready());
        assert!(wake.notified.into_inner());
        first.recycle();
        assert!(first.task.get().is_none());
        let mut next = Work::Detached(Box::pin(std::future::pending()));
        let wake = PollWake::new(&first, None);
        assert!(wake.poll(&mut next).is_pending());
        assert!(!wake.notified.into_inner());
    }

    #[test]
    fn resumed_borrowed_and_owned_signals_request_one_turn_on_the_same_task() {
        let first = FirstPoll::default();
        let task = FirstPoll::new_task();
        let expected = task.clone();
        let other = FirstPoll::new_task();
        let distinct = Waker::from(other.clone());
        let mut work = Work::Detached(Box::pin(poll_fn(move |cx| {
            let owned = cx.waker().clone();
            // will_wake may give false negatives across codegen units.
            // Check the clone actually retained this specific task.
            assert_eq!(Arc::strong_count(&expected), 3);
            assert!(!owned.will_wake(&distinct));
            let borrowed = cx.waker();
            thread::scope(|s| {
                s.spawn(|| borrowed.wake_by_ref());
                s.spawn(move || owned.wake());
                borrowed.wake_by_ref();
            });
            Poll::Pending
        })));
        let wake = PollWake::new(&first, Some(&task));
        let (result, local_owned) = wake.poll_catching(&mut work);
        assert!(result.unwrap().is_pending());
        assert!(!local_owned);
        assert!(first.task.get().is_none());
        assert!(!other.state.notified());
        assert!(task.state.notified());
        let local = wake.notified.into_inner();
        assert!(local);
        // SAFETY: this thread owns the poll and keeps the requeue private.
        let result = unsafe { task.state.pending(work, local, || unreachable!()) };
        assert!(matches!(result, Return::Requeue));
        // SAFETY: this is the only claim of the unpublished packet.
        let work = unsafe { task.state.claim() }.unwrap();
        assert!(!task.state.notified());
        drop(work);
    }

    #[test]
    fn owned_signal_is_local_only_for_the_current_target_and_poll() {
        let first = FirstPoll::default();
        let task = FirstPoll::new_task();
        let other = FirstPoll::new_task();
        let foreign = Waker::from(other.clone());
        let owned = Waker::from(task.clone());
        let saved = owned.clone();
        let mut work = Work::Detached(Box::pin(poll_fn(move |cx| {
            for _ in 0..8 {
                saved.wake_by_ref();
            }
            #[expect(clippy::waker_clone_wake, reason = "exercise the consuming owned path")]
            cx.waker().clone().wake();
            foreign.wake_by_ref();
            Poll::Pending
        })));
        let wake = PollWake::new(&first, Some(&task));
        let (result, local) = wake.poll_catching(&mut work);
        assert!(result.unwrap().is_pending());
        assert!(local);
        assert!(!wake.notified.into_inner());
        assert!(!task.state.notified());
        assert!(other.state.notified());
        // SAFETY: this thread owns the poll and keeps the packet private.
        let returned = unsafe { task.state.pending(work, local, || unreachable!()) };
        assert!(matches!(returned, Return::Requeue));
        // SAFETY: no other thread has access to the packet.
        let _work = unsafe { task.state.claim() }.unwrap();
        owned.wake();
        assert!(task.state.notified());
    }

    #[test]
    fn panicking_resumed_poll_restores_the_owned_wake_target() {
        let first = FirstPoll::default();
        let task = FirstPoll::new_task();
        let mut work = Work::Detached(Box::pin(poll_fn(|cx| {
            #[expect(clippy::waker_clone_wake, reason = "exercise the consuming owned path")]
            cx.waker().clone().wake();
            panic!("resume");
        })));
        let (result, local) = PollWake::new(&first, Some(&task)).poll_catching(&mut work);
        assert!(result.is_err());
        assert!(local);
        assert!(!task.state.notified());
        assert_eq!(CURRENT.get(), (std::ptr::null(), false));
    }

    #[test]
    fn joined_completions_share_one_turn_and_detached_results_send_no_signal() {
        use super::super::join;
        let first = FirstPoll::default();
        let task = FirstPoll::new_task();
        let mut work = Work::Detached(Box::pin(poll_fn(|cx| {
            let mut producer = Context::from_waker(Waker::noop());
            for _ in 0..8 {
                let (mut join, mut child) = join::wrap(async { 42 });
                assert!(Pin::new(&mut join).poll(cx).is_pending());
                assert!(child.poll(&mut producer).is_ready());
                assert_eq!(Pin::new(&mut join).poll(cx), Poll::Ready(Ok(42)));
            }
            Poll::Pending
        })));
        let (result, local) = PollWake::new(&first, Some(&task)).poll_catching(&mut work);
        assert!(result.unwrap().is_pending());
        assert!(local);
        assert!(!task.state.notified());
        // SAFETY: the only poll owner retains the unpublished packet.
        let returned = unsafe { task.state.pending(work, local, || unreachable!()) };
        assert!(matches!(returned, Return::Requeue));
        // SAFETY: only this thread can claim this packet.
        let _work = unsafe { task.state.claim() }.unwrap();
        let mut detached = Work::Detached(Box::pin(poll_fn(|cx| {
            let (mut join, mut child) = join::wrap(async { 42 });
            assert!(Pin::new(&mut join).poll(cx).is_pending());
            drop(join);
            assert!(child.poll(cx).is_ready());
            Poll::Ready(())
        })));
        let wake = PollWake::new(&first, Some(&task));
        let (result, local) = wake.poll_catching(&mut detached);
        assert!(result.unwrap().is_ready());
        assert!(!local);
        assert!(!wake.notified.into_inner());
        assert!(!task.state.notified());
    }

    #[test]
    fn transient_waker_can_reuse_state_but_a_retained_clone_cannot() {
        let mut first = FirstPoll::default();
        let mut work = Work::Detached(Box::pin(poll_fn(|cx| {
            let owned = cx.waker().clone();
            thread::spawn(move || owned.wake()).join().unwrap();
            Poll::Ready(())
        })));
        assert!(PollWake::new(&first, None).poll(&mut work).is_ready());
        let ptr = Arc::as_ptr(first.task.get().unwrap());
        first.recycle();
        let task = first.task.get().unwrap();
        assert_eq!(Arc::as_ptr(task), ptr);
        assert!(!task.state.notified());

        let (tx, rx) = std::sync::mpsc::channel();
        let mut work = Work::Detached(Box::pin(poll_fn(move |cx| {
            tx.send(cx.waker().clone()).unwrap();
            Poll::Ready(())
        })));
        assert!(PollWake::new(&first, None).poll(&mut work).is_ready());
        first.recycle();
        assert!(first.task.get().is_none());
        let next = first.pending();
        rx.recv().unwrap().wake();
        assert!(!next.state.notified());
    }

    #[test]
    fn scoped_wake_and_clone_converge_on_one_owned_task() {
        let (tx, rx) = std::sync::mpsc::channel();
        let mut work = Work::Detached(Box::pin(poll_fn(move |cx| {
            let waker = cx.waker();
            thread::scope(|s| {
                s.spawn(|| waker.wake_by_ref());
                s.spawn(|| tx.send(waker.clone()).unwrap());
            });
            Poll::Pending
        })));
        let (task, owned, notified) = {
            let first = FirstPoll::default();
            let wake = PollWake::new(&first, None);
            assert!(wake.poll(&mut work).is_pending());
            let notified = wake.notified.into_inner();
            (
                first.task.into_inner().unwrap(),
                rx.recv().unwrap(),
                notified,
            )
        };
        assert!(notified);
        assert!(!task.state.notified());
        assert_eq!(Arc::strong_count(&task), 2);
        // SAFETY: the scoped first poll has returned to this owner.
        let result = unsafe { task.state.pending(work, notified, || unreachable!()) };
        assert!(matches!(result, Return::Requeue));
        // SAFETY: the requeue above was never published to any queue.
        let _payload = unsafe { task.state.claim() }.unwrap();
        assert!(!task.state.notified());
        thread::spawn(move || owned.wake()).join().unwrap();
        assert!(task.state.notified());
        assert_eq!(Arc::strong_count(&task), 1);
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
        let mut work = Work::Detached(Box::pin(poll_fn(move |cx| {
            tx.send(cx.waker().clone()).unwrap();
            panic!("first poll");
        })));
        let first = FirstPoll::default();
        assert!(
            catch_unwind(AssertUnwindSafe(
                || PollWake::new(&first, None).poll(&mut work)
            ))
            .is_err()
        );
        let task = first.task.into_inner().unwrap();
        let weak = Arc::downgrade(&task);
        task.close();
        drop(task);
        rx.recv().unwrap().wake();
        assert!(weak.upgrade().is_none());
    }
}
