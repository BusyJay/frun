//! Synchronization primitives for futures and blocking threads.
//!
//! [`WaitWord`] lets both kinds of waiters share a queue without requiring
//! a particular executor.

mod backoff;
mod wait_word;

// Shared with frun-runtime across the crate boundary.
#[doc(hidden)]
pub use backoff::RetryBackoff;
pub use wait_word::{Wait, WaitWord};
