//! Runtime implementation for frun.
//!
//! Ready queues and worker selection are internal to the scheduler.

#[cfg_attr(
    not(test),
    expect(
        dead_code,
        reason = "Some queue operations are only used in experiments"
    )
)]
mod scheduler;

#[cfg(all(feature = "experimental", not(frun_loom)))]
pub use scheduler::experimental;
