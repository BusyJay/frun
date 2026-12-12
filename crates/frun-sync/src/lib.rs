//! Synchronization primitives for futures and blocking threads.
//!
//! [`WaitWord`] lets both kinds of waiters share a queue without requiring
//! a particular executor.

mod backoff;
mod wait_word;

pub use wait_word::{Wait, WaitWord};
