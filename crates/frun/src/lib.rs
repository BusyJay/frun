//! An async runtime built on standard futures.
//!
//! ```
//! use frun::{Executor, time::sleep};
//! use std::{sync::mpsc, time::Duration};
//!
//! let pool = Executor::adaptive_with_timers(2).unwrap();
//! let (tx, rx) = mpsc::channel();
//! pool.spawner().spawn_detached(async move {
//!     sleep(Duration::from_millis(1)).await.unwrap();
//!     tx.send(()).unwrap();
//! }).unwrap();
//! rx.recv().unwrap();
//! ```
//!
//! Synchronization primitives also work with other executors. Use the
//! `frun-sync` package directly for a runtime-independent dependency.
//!
//! ```
//! use frun::sync::{Wait, WaitWord};
//! use std::pin::Pin;
//!
//! fn wait_for_change(word: Pin<&WaitWord>, expected: u32) -> Wait<'_> {
//!     word.wait(expected)
//! }
//! ```

pub use frun_runtime as runtime;
#[cfg(not(frun_loom))]
pub use frun_runtime::*;
pub use frun_sync as sync;

pub use sync::{Wait, WaitWord};

#[cfg(test)]
mod tests {
    #[test]
    fn wait_types_are_identical_across_import_paths() {
        let word = std::pin::pin!(frun_sync::WaitWord::new(0));
        let word: std::pin::Pin<&crate::WaitWord> = word.as_ref();
        let word: std::pin::Pin<&crate::sync::WaitWord> = word;
        let wait: crate::Wait<'_> = word.wait(0);
        let wait: crate::sync::Wait<'_> = wait;
        let _: frun_sync::Wait<'_> = wait;
    }
}
