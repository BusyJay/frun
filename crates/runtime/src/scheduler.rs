//! Worker selection policy and private ready storage.

mod queue;
mod worker;

#[cfg(not(frun_loom))]
pub mod executor;

// Exercise the worker handoff without starting the native executor.
#[cfg(all(test, frun_loom))]
#[path = "scheduler/executor/parking.rs"]
mod parking;

#[cfg(all(test, frun_loom))]
#[path = "scheduler/executor/split/search.rs"]
mod search;

// Model the joined allocation without starting the native executor.
#[cfg(all(test, frun_loom))]
#[path = "scheduler/executor/join/pair.rs"]
mod pair;

#[cfg(all(test, frun_loom))]
#[path = "scheduler/executor/join/slot.rs"]
mod join_slot;

#[cfg(all(test, frun_loom))]
#[path = "scheduler/executor/task/notification.rs"]
mod notification;

#[cfg(all(test, frun_loom))]
#[path = "scheduler/executor/time/wheel/gate.rs"]
mod wheel_gate;
