//! Worker selection policy and private ready storage.

mod queue;
mod worker;

#[cfg(all(feature = "experimental", not(frun_loom)))]
#[cfg_attr(
    test,
    allow(
        dead_code,
        reason = "Worker integration follows in the executor series"
    )
)]
mod experimental;

// Exercise the worker handoff without starting the native executor.
#[cfg(all(test, feature = "experimental", frun_loom))]
#[path = "scheduler/experimental/parking.rs"]
mod parking;
