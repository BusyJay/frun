use std::{io, time::Duration};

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

    pub(super) fn lag_bounds(self) -> io::Result<(u64, u64, u64)> {
        let (min, initial, max) = self.bounds();
        if !(min..=max).contains(&initial) {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "lag limit must satisfy min <= initial <= max",
            ));
        }
        let nanos = |value: Duration| {
            u64::try_from(value.as_nanos()).map_err(|_| {
                io::Error::new(
                    io::ErrorKind::InvalidInput,
                    "lag limit exceeds u64 nanoseconds",
                )
            })
        };
        Ok((nanos(min)?, nanos(initial)?, nanos(max)?))
    }
}
