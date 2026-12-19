//! Ready storage for the scheduler. Only local pushes can return [`Full`].

mod global;
mod local;

pub(super) use global::GlobalQueue;
#[cfg(feature = "experimental")]
pub(super) use global::TICKET_ORDER;
pub(super) use local::{LocalQueue, Steal, Stealer};

use std::fmt;

/// Zero capacity, an unsupported index range, or an invalid allocation layout.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) struct CapacityError;

impl fmt::Display for CapacityError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("unsupported queue capacity")
    }
}
impl std::error::Error for CapacityError {}

/// A failed push returns ownership of the original value.
#[derive(Debug, PartialEq, Eq)]
pub(super) struct Full<T>(pub(super) T);
