//! Runtime implementation for frun.
//!
//! Ready queues and worker selection are internal to the scheduler.

#[cfg_attr(
    not(test),
    expect(
        dead_code,
        reason = "Some queue operations are only used by benchmarks and tests"
    )
)]
mod scheduler;

#[cfg(not(frun_loom))]
pub use scheduler::executor::*;
