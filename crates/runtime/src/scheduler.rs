//! Worker selection policy and private ready storage.

mod queue;
mod worker;

#[cfg(all(feature = "experimental", not(frun_loom)))]
pub mod experimental;

// Exercise the worker handoff without starting the native executor.
#[cfg(all(test, feature = "experimental", frun_loom))]
#[path = "scheduler/experimental/parking.rs"]
mod parking;

// Model the joined allocation without starting the native executor.
#[cfg(all(test, feature = "experimental", frun_loom))]
#[path = "scheduler/experimental/join/pair.rs"]
mod pair;

#[cfg(all(test, feature = "experimental", frun_loom))]
#[path = "scheduler/experimental/join/slot.rs"]
mod join_slot;

#[cfg(all(test, feature = "experimental", frun_loom))]
#[path = "scheduler/experimental/task/notification.rs"]
mod notification;
