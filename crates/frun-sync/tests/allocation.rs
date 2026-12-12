//! Count calls through Rust's global allocator on the measured threads.
//! Native pthread/parking internals and arbitrary executor callbacks are
//! outside this counter. Do not combine this with an allocating test waker.
#![cfg(not(miri))]
use frun_sync::WaitWord;
use std::{
    alloc::{GlobalAlloc, Layout, System},
    cell::Cell,
    pin::pin,
    sync::{
        Barrier,
        atomic::Ordering::{Acquire, Release},
    },
    task::{Context, Waker},
    thread,
};

thread_local! {
    static ALLOCATIONS: Cell<Option<usize>> = const { Cell::new(None) };
}
#[global_allocator]
static ALLOCATOR: Counter = Counter;
struct Counter;

// SAFETY: forward each request unchanged. Const TLS and Cell updates
// require no allocation. Ignore accesses after TLS destruction.
unsafe impl GlobalAlloc for Counter {
    unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
        let _ = ALLOCATIONS.try_with(|n| {
            if let Some(v) = n.get() {
                n.set(Some(v + 1))
            }
        });
        unsafe { System.alloc(layout) }
    }
    unsafe fn dealloc(&self, ptr: *mut u8, layout: Layout) {
        unsafe { System.dealloc(ptr, layout) }
    }
}
fn count(f: impl FnOnce()) -> usize {
    ALLOCATIONS.set(Some(0));
    f();
    ALLOCATIONS.replace(None).unwrap()
}

#[test]
fn inline_storage_including_first_contention() {
    assert!(count(|| drop(std::hint::black_box(Box::new(42)))) > 0);
    let ready = Barrier::new(2);
    let word = pin!(WaitWord::new(0));
    let w = word.as_ref();
    thread::scope(|s| {
        let worker = s.spawn(|| {
            let _ = thread::current();
            ready.wait();
            count(|| {
                for _ in 0..500 {
                    while w.atomic().load(Acquire) == 0 {
                        w.wait_blocking(0)
                    }
                    w.atomic().store(0, Release);
                    w.wake_one();
                }
            })
        });
        let _ = thread::current();
        ready.wait();
        let caller = count(|| {
            for _ in 0..500 {
                w.atomic().store(1, Release);
                w.wake_one();
                while w.atomic().load(Acquire) == 1 {
                    w.wait_blocking(1)
                }
            }
        });
        assert_eq!(worker.join().unwrap(), 0);
        assert_eq!(caller, 0);
    });
    assert_eq!(
        count(|| {
            let word = pin!(WaitWord::new(0));
            let w = word.as_ref();
            let mut cx = Context::from_waker(Waker::noop());
            for _ in 0..100 {
                let mut a = pin!(w.wait(0));
                let mut b = pin!(w.wait(0));
                assert!(a.as_mut().poll(&mut cx).is_pending());
                assert!(a.as_mut().poll(&mut cx).is_pending());
                assert!(b.as_mut().poll(&mut cx).is_pending());
                w.wake_all();
                assert!(a.as_mut().poll(&mut cx).is_ready());
                let mut cancelled = pin!(w.wait(0));
                assert!(cancelled.as_mut().poll(&mut cx).is_pending());
            }
        }),
        0
    );
}
