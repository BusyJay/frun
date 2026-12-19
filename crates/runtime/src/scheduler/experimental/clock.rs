//! Time one poll on its owning worker. Only the elapsed nanoseconds
//! enter scheduling state. Nothing here orders task or queue accesses.
use std::time::Instant;

#[cfg(all(target_arch = "aarch64", frun_el0, not(miri)))]
mod arm;
#[cfg(all(target_os = "linux", target_arch = "x86_64", not(miri)))]
mod tsc;

cfg_select! {
    all(target_os = "linux", target_arch = "x86_64", not(miri)) => {
        use tsc::Counter;
    }
    all(target_arch = "aarch64", frun_el0, not(miri)) => {
        use arm::Counter;
    }
    _ => {
        // The portable clock has no counter and needs no storage.
        enum Counter {}

        impl Counter {
            fn new() -> Option<Self> {
                None
            }

            fn measure<T>(&mut self, _: impl FnOnce() -> T) -> (T, i128, bool) {
                match *self {}
            }
        }
    }
}

pub(super) struct Clock {
    counter: Option<Counter>,
}

impl Clock {
    pub fn new() -> Self {
        Self {
            counter: Counter::new(),
        }
    }

    #[inline]
    pub fn measure<T>(&mut self, poll: impl FnOnce() -> T) -> (T, i128) {
        measure(&mut self.counter, poll, |counter, poll| {
            counter.measure(poll)
        })
    }
}

#[inline]
fn measure<C, T, P: FnOnce() -> T>(
    counter: &mut Option<C>,
    poll: P,
    read: impl FnOnce(&mut C, P) -> (T, i128, bool),
) -> (T, i128) {
    if let Some(active) = counter {
        let (value, ns, valid) = read(active, poll);
        if !valid {
            *counter = None;
        }
        return (value, ns);
    }

    let start = Instant::now();
    let value = poll();
    (value, start.elapsed().as_nanos() as i128)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn invalid_counter_disables_future_reads_without_repolling() {
        let mut counter = Some(());
        let mut polls = 0;
        let mut poll = || {
            polls += 1;
            polls
        };
        let first = measure(&mut counter, &mut poll, |_, poll| (poll(), 17, false));
        assert_eq!(first, (1, 17));
        assert!(counter.is_none());

        for expected in 2..=3 {
            let start = Instant::now();
            let (value, ns) = measure(&mut counter, &mut poll, |_, _| panic!("counter reused"));
            assert_eq!(value, expected);
            assert!((0..=start.elapsed().as_nanos() as i128).contains(&ns));
        }
        assert_eq!(polls, 3);
    }

    #[test]
    fn portable_clock_runs_the_poll_once() {
        let mut clock = Clock { counter: None };
        let mut count = 0;
        let (value, ns) = clock.measure(|| {
            count += 1;
            42
        });
        assert_eq!((value, count), (42, 1));
        assert!(ns >= 0);
    }
}
