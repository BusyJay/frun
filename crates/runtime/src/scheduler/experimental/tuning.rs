use std::time::Duration;

/// A fixed duration or an adaptive value with inclusive limits.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Budget {
    Fixed(Duration),
    Auto {
        initial: Duration,
        min: Duration,
        max: Duration,
    },
}

impl Budget {
    pub(super) fn bounds(self) -> (Duration, Duration, Duration) {
        match self {
            Self::Fixed(x) => (x, x, x),
            Self::Auto { initial, min, max } => (min, initial, max),
        }
    }
}
