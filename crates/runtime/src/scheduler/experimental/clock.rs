//! Time one poll on its owning worker. Only the elapsed nanoseconds
//! enter scheduling state. Nothing here orders task or queue accesses.
use std::time::Instant;

#[cfg(all(target_os = "linux", target_arch = "x86_64", not(miri)))]
mod tsc;
#[cfg(all(target_os = "linux", target_arch = "x86_64", not(miri)))]
use tsc::Counter;
#[cfg(all(target_arch = "aarch64", frun_el0, not(miri)))]
mod arm;
#[cfg(all(target_arch = "aarch64", frun_el0, not(miri)))]
use arm::Counter;

pub(super) struct Clock {
    #[cfg(all(
        any(
            all(target_os = "linux", target_arch = "x86_64"),
            all(target_arch = "aarch64", frun_el0)
        ),
        not(miri)
    ))]
    counter: Option<Counter>,
}

impl Clock {
    pub fn new() -> Self {
        Self {
            #[cfg(all(
                any(
                    all(target_os = "linux", target_arch = "x86_64"),
                    all(target_arch = "aarch64", frun_el0)
                ),
                not(miri)
            ))]
            counter: Counter::new(),
        }
    }

    #[inline]
    pub fn measure<T>(&mut self, poll: impl FnOnce() -> T) -> (T, i128) {
        #[cfg(all(
            any(
                all(target_os = "linux", target_arch = "x86_64"),
                all(target_arch = "aarch64", frun_el0)
            ),
            not(miri)
        ))]
        if let Some(counter) = &mut self.counter {
            let (value, ns, valid) = counter.measure(poll);
            if !valid {
                self.counter = None;
            }
            return (value, ns);
        }

        let start = Instant::now();
        let value = poll();
        (value, start.elapsed().as_nanos() as i128)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn portable_clock_runs_the_poll_once() {
        let mut clock = Clock {
            #[cfg(all(
                any(
                    all(target_os = "linux", target_arch = "x86_64"),
                    all(target_arch = "aarch64", frun_el0)
                ),
                not(miri)
            ))]
            counter: None,
        };
        let mut count = 0;
        let (value, ns) = clock.measure(|| {
            count += 1;
            42
        });
        assert_eq!((value, count), (42, 1));
        assert!(ns >= 0);
    }
}
