mod notification;
use std::{
    future::Future,
    panic::{AssertUnwindSafe, catch_unwind},
    pin::Pin,
    task::{Context, Poll},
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
