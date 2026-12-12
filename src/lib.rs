//! frun is a Rust async runtime under development.
//!
//! Its design centers on standard futures and work stealing across workers.
//! The synchronization primitives are also available independently in
//! [`frun_sync`].
//!
//! ```
//! use frun::{Wait, WaitWord};
//! use std::pin::Pin;
//!
//! fn wait_for_change(word: Pin<&WaitWord>, expected: u32) -> Wait<'_> {
//!     word.wait(expected)
//! }
//! ```

pub use frun_sync::{Wait, WaitWord};
