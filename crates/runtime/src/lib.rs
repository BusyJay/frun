//! Runtime implementation for frun.
//!
//! Ready queues and worker selection are internal to the scheduler.

#[cfg_attr(
    not(test),
    expect(
        dead_code,
        reason = "The executor has yet to call the private scheduler"
    )
)]
mod scheduler;
