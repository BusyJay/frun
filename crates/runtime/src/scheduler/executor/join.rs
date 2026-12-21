//! The reader and the scheduler share the task allocation. Only the
//! two result owners can access the payload, even if wakers outlive both.
mod pair;
mod slot;

use super::task::{Allocation, Sink, Work, isolate};
use pair::Pair;
#[cfg(test)]
use slot::State;
use std::{
    future::Future,
    pin::Pin,
    sync::Arc,
    task::{Context, Poll},
};

/// The task panicked or its executor stopped before delivering the result.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct JoinError;

type ResultSlot<T> = Pair<Result<T, JoinError>>;

trait ResultAccess<T>: Send + Sync {
    fn result(&self) -> &ResultSlot<T>;
}

impl<F: Future + Send> ResultAccess<F::Output> for Allocation<F, ResultSlot<F::Output>>
where
    F::Output: Send,
{
    fn result(&self) -> &ResultSlot<F::Output> {
        self.sink()
    }
}

/// Await a submitted task. Dropping the join handle detaches the task.
#[must_use = "dropping the handle detaches the task"]
pub struct Join<T>(Arc<dyn ResultAccess<T>>);

impl<T> Future for Join<T> {
    type Output = Result<T, JoinError>;
    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        let pair = self.0.result();
        // SAFETY: the only reader is non-cloneable and exclusively borrowed.
        unsafe { pair.slot.poll(&pair.state, cx.waker()) }
    }
}

impl<T> Drop for Join<T> {
    fn drop(&mut self) {
        let pair = self.0.result();
        // SAFETY: Drop has exclusive access to the only reader.
        let abandoned = unsafe { pair.slot.detach(&pair.state) };
        // SAFETY: this is the last reader access, even if a waiter panics.
        unsafe { pair.release(false) };
        isolate(|| drop(abandoned));
    }
}

impl<T: Send + 'static> Sink<T> for ResultSlot<T> {
    unsafe fn finish(&self, value: Option<T>) {
        // An already detached reader can cause prepare to drop the
        // output. Even a panicking destructor must release the driver.
        let mut waiter = None;
        isolate(|| {
            // SAFETY: the unique terminal driver owns this sink.
            waiter = unsafe { self.slot.prepare(&self.state, value.ok_or(JoinError)) };
        });
        // SAFETY: no more driver access after result preparation.
        unsafe { self.release(true) };
        if let Some(waiter) = waiter {
            isolate(|| waiter.wake());
        }
    }
}

pub(super) fn wrap<F>(future: F) -> (Join<F::Output>, Work)
where
    F: Future + Send + 'static,
    F::Output: Send + 'static,
{
    let (reader, work) = Work::joined(future, ResultSlot::new());
    (Join(reader), work)
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::{
        cell::Cell,
        marker::PhantomPinned,
        panic::{AssertUnwindSafe, catch_unwind},
        sync::{
            Arc,
            atomic::{AtomicUsize, Ordering::Relaxed},
        },
        task::{Wake, Waker},
        thread,
    };

    struct CheckPin {
        addr: Cell<usize>,
        drops: Arc<AtomicUsize>,
        _pin: PhantomPinned,
    }

    impl Future for CheckPin {
        type Output = u32;
        fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<u32> {
            let address = std::ptr::from_ref(self.as_ref().get_ref()).addr();
            match self.addr.replace(address) {
                0 => {
                    cx.waker().wake_by_ref();
                    Poll::Pending
                }
                first => {
                    assert_eq!(address, first);
                    Poll::Ready(42)
                }
            }
        }
    }

    impl Drop for CheckPin {
        fn drop(&mut self) {
            assert_eq!(self.addr.get(), std::ptr::from_ref(self).addr());
            self.drops.fetch_add(1, Relaxed);
        }
    }

    #[test]
    fn either_view_can_free_an_overaligned_job_with_a_non_sync_output() {
        #[repr(align(256))]
        struct Output(Cell<usize>, Arc<AtomicUsize>);
        impl Drop for Output {
            fn drop(&mut self) {
                assert_eq!(std::ptr::from_ref(self).addr() % 256, 0);
                self.1.fetch_add(self.0.get(), Relaxed);
            }
        }

        for detach in [true, false] {
            let drops = Arc::new(AtomicUsize::new(0));
            let output = Output(Cell::new(1), drops.clone());
            let (join, mut work) = wrap(async move { output });
            let mut handle = Some(join);
            if detach {
                drop(handle.take());
            }
            thread::spawn(move || {
                assert!(
                    work.poll(&mut Context::from_waker(Waker::noop()))
                        .is_ready()
                );
            })
            .join()
            .unwrap();
            assert_eq!(drops.load(Relaxed), usize::from(detach));
            drop(handle);
            assert_eq!(drops.load(Relaxed), 1);
        }
    }

    #[test]
    fn only_the_latest_waiter_is_woken_and_the_output_moves_out_once() {
        struct Count(AtomicUsize);
        impl Wake for Count {
            fn wake(self: Arc<Self>) {
                self.0.fetch_add(1, Relaxed);
            }
        }

        let (mut join, mut work) = wrap(async { String::from("done") });
        let first = Arc::new(Count(AtomicUsize::new(0)));
        let last = Arc::new(Count(AtomicUsize::new(0)));
        for counter in [&first, &last] {
            let waker = Waker::from(counter.clone());
            let mut cx = Context::from_waker(&waker);
            assert!(Pin::new(&mut join).poll(&mut cx).is_pending());
        }
        assert_eq!(Arc::strong_count(&first), 1);
        let mut cx = Context::from_waker(Waker::noop());
        assert!(work.poll(&mut cx).is_ready());
        assert_eq!(first.0.load(Relaxed), 0);
        assert_eq!(last.0.load(Relaxed), 1);
        assert_eq!(Arc::strong_count(&last), 1);
        assert_eq!(
            Pin::new(&mut join).poll(&mut cx),
            Poll::Ready(Ok(String::from("done")))
        );
    }

    fn panic_on_clone() -> Waker {
        use std::task::RawWakerVTable;
        static VTABLE: RawWakerVTable =
            RawWakerVTable::new(|_| panic!("waker clone failed"), |_| {}, |_| {}, |_| {});
        // SAFETY: the callbacks own no resources and ignore the data pointer
        // on all threads. The clone callback always unwinds.
        unsafe { Waker::new(std::ptr::null(), &VTABLE) }
    }

    #[test]
    fn ready_poll_does_not_clone_the_waker() {
        let waker = panic_on_clone();
        let (mut join, mut work) = wrap(async { 42 });
        assert!(
            work.poll(&mut Context::from_waker(Waker::noop()))
                .is_ready()
        );
        let mut cx = Context::from_waker(&waker);
        assert_eq!(Pin::new(&mut join).poll(&mut cx), Poll::Ready(Ok(42)));
        assert!(Pin::new(&mut join).poll(&mut cx).is_pending());
    }

    #[test]
    fn waiter_replacement_survives_panicking_clone_and_drop() {
        struct Waiter {
            wakes: Arc<AtomicUsize>,
            panic_on_drop: bool,
        }
        impl Wake for Waiter {
            fn wake(self: Arc<Self>) {
                self.wakes.fetch_add(1, Relaxed);
            }
        }
        impl Drop for Waiter {
            fn drop(&mut self) {
                assert!(!self.panic_on_drop, "waker drop failed");
            }
        }

        let (mut join, mut work) = wrap(async { 42 });
        let mut poll = |waker: &Waker| Pin::new(&mut join).poll(&mut Context::from_waker(waker));
        // Leave the slot holding the last reference to the first waiter.
        let first = Arc::new(AtomicUsize::new(0));
        let last = Arc::new(AtomicUsize::new(0));
        let waiter = |wakes: &Arc<AtomicUsize>, panic_on_drop| {
            Waker::from(Arc::new(Waiter {
                wakes: wakes.clone(),
                panic_on_drop,
            }))
        };
        assert!(poll(&waiter(&first, true)).is_pending());
        // A failed clone must leave the old waiter installed. Replacing
        // it must release the slot before its destructor can unwind.
        assert!(catch_unwind(AssertUnwindSafe(|| poll(&panic_on_clone()))).is_err());
        assert!(catch_unwind(AssertUnwindSafe(|| poll(&waiter(&last, false)))).is_err());

        assert!(
            work.poll(&mut Context::from_waker(Waker::noop()))
                .is_ready()
        );
        assert_eq!(first.load(Relaxed), 0);
        assert_eq!(last.load(Relaxed), 1);
        assert_eq!(poll(Waker::noop()), Poll::Ready(Ok(42)));
    }

    #[test]
    fn detach_releases_the_waiter_before_work_finishes() {
        struct Unexpected;
        impl Wake for Unexpected {
            fn wake(self: Arc<Self>) {
                panic!("unexpected wake");
            }
        }
        let waiter = Arc::new(Unexpected);
        let (mut join, mut work) = wrap(async { 42 });
        let waker = Waker::from(waiter.clone());
        assert!(
            Pin::new(&mut join)
                .poll(&mut Context::from_waker(&waker))
                .is_pending()
        );
        drop(waker);
        assert_eq!(Arc::strong_count(&waiter), 2);
        drop(join);
        assert_eq!(Arc::strong_count(&waiter), 1);
        assert!(
            work.poll(&mut Context::from_waker(Waker::noop()))
                .is_ready()
        );
    }

    #[test]
    fn result_is_available_while_wake_is_blocked() {
        use std::sync::mpsc::{SyncSender, sync_channel};

        struct Pause(SyncSender<()>);
        impl Wake for Pause {
            fn wake(self: Arc<Self>) {
                self.0.send(()).unwrap();
                self.0.send(()).unwrap();
            }
        }

        let (tx, rx) = sync_channel(0);
        let waker = Waker::from(Arc::new(Pause(tx)));
        let (mut join, mut work) = wrap(async { 42 });
        let mut cx = Context::from_waker(&waker);
        assert!(Pin::new(&mut join).poll(&mut cx).is_pending());
        let worker = thread::spawn(move || {
            assert!(
                work.poll(&mut Context::from_waker(Waker::noop()))
                    .is_ready()
            );
        });
        rx.recv().unwrap();
        // The second rendezvous prevents wake from returning until after poll.
        assert_eq!(Pin::new(&mut join).poll(&mut cx), Poll::Ready(Ok(42)));
        rx.recv().unwrap();
        worker.join().unwrap();
    }

    #[test]
    fn result_view_can_register_while_non_sync_future_is_running() {
        let (inside, entered) = std::sync::mpsc::channel();
        let (release, wait) = std::sync::mpsc::channel();
        let (mut join, mut work) = wrap(async move {
            inside.send(()).unwrap();
            wait.recv().unwrap()
        });
        let worker = thread::spawn(move || {
            assert!(
                work.poll(&mut Context::from_waker(Waker::noop()))
                    .is_ready()
            );
        });
        entered.recv().unwrap();
        let mut cx = Context::from_waker(Waker::noop());
        assert!(Pin::new(&mut join).poll(&mut cx).is_pending());
        release.send(42).unwrap();
        worker.join().unwrap();
        assert_eq!(Pin::new(&mut join).poll(&mut cx), Poll::Ready(Ok(42)));
    }

    fn check_ready_future_drop_panic<T: Send + Unpin + 'static>(output: T) {
        struct Bad<T>(Arc<AtomicUsize>, Option<T>);
        impl<T: Unpin> Future for Bad<T> {
            type Output = T;
            fn poll(mut self: Pin<&mut Self>, _: &mut Context<'_>) -> Poll<T> {
                Poll::Ready(self.1.take().unwrap())
            }
        }
        impl<T> Drop for Bad<T> {
            fn drop(&mut self) {
                self.0.fetch_add(1, Relaxed);
                panic!("future drop failed");
            }
        }
        let drops = Arc::new(AtomicUsize::new(0));
        let (mut join, mut work) = wrap(Bad(drops.clone(), Some(output)));
        let mut cx = Context::from_waker(Waker::noop());
        let panic = catch_unwind(AssertUnwindSafe(|| work.poll(&mut cx))).unwrap_err();
        assert_eq!(panic.downcast_ref::<&str>(), Some(&"future drop failed"));
        drop(work);
        assert!(matches!(
            Pin::new(&mut join).poll(&mut cx),
            Poll::Ready(Err(JoinError))
        ));
        drop(join);
        assert_eq!(drops.load(Relaxed), 1);
    }

    #[test]
    fn panic_dropping_ready_future_cancels_without_double_drop() {
        check_ready_future_drop_panic(());
    }

    #[test]
    fn panic_dropping_ready_future_survives_panicking_output() {
        let drops = Arc::new(AtomicUsize::new(0));
        check_ready_future_drop_panic(BadOutput(drops.clone()));
        assert_eq!(drops.load(Relaxed), 1);
    }

    #[test]
    fn pinned_future_stays_put_across_worker_transfer_and_cancellation() {
        for cancel in [true, false] {
            let drops = Arc::new(AtomicUsize::new(0));
            let (mut join, mut work) = wrap(CheckPin {
                addr: Cell::new(0),
                drops: drops.clone(),
                _pin: PhantomPinned,
            });
            let mut cx = Context::from_waker(Waker::noop());
            assert!(work.poll(&mut cx).is_pending());
            assert!(Pin::new(&mut join).poll(&mut cx).is_pending());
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
            let expected = if cancel { Err(JoinError) } else { Ok(42) };
            assert_eq!(Pin::new(&mut join).poll(&mut cx), Poll::Ready(expected));
        }
    }

    #[test]
    fn panic_and_unpolled_drop_resolve_retained_handle() {
        for poll in [true, false] {
            let (mut join, mut work) = wrap(async { panic!("poll failed") });
            let mut cx = Context::from_waker(Waker::noop());
            if poll {
                assert!(catch_unwind(AssertUnwindSafe(|| work.poll(&mut cx))).is_err());
            }
            drop(work);
            assert_eq!(
                Pin::new(&mut join).poll(&mut cx),
                Poll::Ready(Err(JoinError))
            );
        }
    }

    #[test]
    fn cancellation_resolves_join_even_if_destroying_the_future_panics() {
        struct Bad;
        impl Drop for Bad {
            fn drop(&mut self) {
                panic!("drop failed");
            }
        }
        let bad = Bad;
        let (mut join, work) = wrap(async move { drop(bad) });
        drop(work);
        let mut cx = Context::from_waker(Waker::noop());
        assert_eq!(
            Pin::new(&mut join).poll(&mut cx),
            Poll::Ready(Err(JoinError))
        );
    }

    #[test]
    fn detach_during_poll_releases_the_waiter_and_drops_the_result_once() {
        use std::sync::mpsc::sync_channel;
        struct Output(Arc<AtomicUsize>);
        impl Drop for Output {
            fn drop(&mut self) {
                self.0.fetch_add(1, Relaxed);
            }
        }
        struct Count(AtomicUsize);
        impl Wake for Count {
            fn wake(self: Arc<Self>) {
                self.0.fetch_add(1, Relaxed);
            }
        }

        assert_eq!(std::mem::size_of::<State>(), 1);
        let (entered, started) = sync_channel(0);
        let (resume, wait) = sync_channel(0);
        let drops = Arc::new(AtomicUsize::new(0));
        let value = Output(drops.clone());
        let (mut join, mut work) = wrap(async move {
            entered.send(()).unwrap();
            wait.recv().unwrap();
            value
        });
        let count = Arc::new(Count(AtomicUsize::new(0)));
        let waker = Waker::from(count.clone());
        assert!(
            Pin::new(&mut join)
                .poll(&mut Context::from_waker(&waker))
                .is_pending()
        );
        let worker = thread::spawn(move || {
            assert!(
                work.poll(&mut Context::from_waker(Waker::noop()))
                    .is_ready()
            );
        });
        started.recv().unwrap();
        drop(join);
        assert_eq!(Arc::strong_count(&count), 2);
        resume.send(()).unwrap();
        worker.join().unwrap();
        assert_eq!(count.0.load(Relaxed), 0);
        assert_eq!(drops.load(Relaxed), 1);
    }

    #[test]
    fn racing_join_drop_destroys_output_once() {
        struct Output(Arc<AtomicUsize>);
        impl Drop for Output {
            fn drop(&mut self) {
                self.0.fetch_add(1, Relaxed);
            }
        }
        let drops = Arc::new(AtomicUsize::new(0));
        let value = Output(drops.clone());
        let (join, mut work) = wrap(async move { value });
        let other = thread::spawn(move || drop(join));
        assert!(
            work.poll(&mut Context::from_waker(Waker::noop()))
                .is_ready()
        );
        other.join().unwrap();
        assert_eq!(drops.load(Relaxed), 1);
    }

    struct BadOutput(Arc<AtomicUsize>);
    impl Drop for BadOutput {
        fn drop(&mut self) {
            self.0.fetch_add(1, Relaxed);
            panic!("unclaimed output dropped");
        }
    }

    fn drop_unclaimed_output(parent_panics: bool) -> Result<i32, JoinError> {
        let drops = Arc::new(AtomicUsize::new(0));
        let output = BadOutput(drops.clone());
        let (child, mut child_work) = wrap(async move { output });
        let mut cx = Context::from_waker(Waker::noop());
        assert!(child_work.poll(&mut cx).is_ready());
        assert_eq!(drops.load(Relaxed), 0);

        let (mut parent, mut work) = wrap(async move {
            let _child = child;
            assert!(!parent_panics, "parent panicked");
            42
        });
        // Model the worker catching a poll panic and cancelling the job.
        let polled = catch_unwind(AssertUnwindSafe(|| work.poll(&mut cx)));
        drop(work);
        assert_eq!(polled.is_err(), parent_panics);
        assert_eq!(drops.load(Relaxed), 1);
        match Pin::new(&mut parent).poll(&mut cx) {
            Poll::Ready(result) => result,
            Poll::Pending => panic!("parent join was not resolved"),
        }
    }

    #[test]
    fn unclaimed_output_panic_preserves_parent_result() {
        assert_eq!(drop_unclaimed_output(false), Ok(42));
    }

    #[test]
    fn unclaimed_output_panic_during_parent_unwind_is_contained() {
        assert_eq!(drop_unclaimed_output(true), Err(JoinError));
    }

    #[test]
    fn waiter_panic_cannot_cancel_an_already_published_result() {
        struct Bad;
        impl Wake for Bad {
            fn wake(self: Arc<Self>) {
                panic!("wake failed")
            }
        }
        let (mut join, mut work) = wrap(async { 42 });
        let waker = Waker::from(Arc::new(Bad));
        let mut cx = Context::from_waker(&waker);
        assert!(Pin::new(&mut join).poll(&mut cx).is_pending());
        assert!(work.poll(&mut cx).is_ready());
        drop(work);
        assert_eq!(Pin::new(&mut join).poll(&mut cx), Poll::Ready(Ok(42)));
    }
}
