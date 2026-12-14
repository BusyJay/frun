//! One monotonic origin for the submitter and all native workers.
//! Keep timestamps in counter units until the timed run has finished.
use std::{hint::black_box, time::Instant};

#[cfg(target_os = "macos")]
#[allow(
    deprecated,
    reason = "libc declares the stable Mach clock ABI but recommends a separate crate"
)]
mod platform {
    #[derive(Clone, Copy)]
    pub struct Clock {
        origin: u64,
        numer: u32,
        denom: u32,
    }

    fn now() -> u64 {
        // SAFETY: this system-wide counter takes no arguments or pointers.
        unsafe { libc::mach_absolute_time() }
    }

    impl Clock {
        pub const NAME: &'static str = "mach_absolute_time";

        pub fn new() -> Self {
            let mut scale = libc::mach_timebase_info { numer: 0, denom: 0 };
            // SAFETY: scale is writable, aligned and valid for the call.
            assert_eq!(unsafe { libc::mach_timebase_info(&mut scale) }, 0);
            assert!(scale.numer > 0 && scale.denom > 0);
            Self {
                origin: now(),
                numer: scale.numer,
                denom: scale.denom,
            }
        }

        #[inline]
        pub fn read(self) -> u64 {
            now() - self.origin
        }

        #[inline]
        pub fn ns(self, ticks: u64) -> u64 {
            // The product fits in 96 bits. Only arrival pacing and reporting
            // need the conversion. A run would need centuries to overflow ns.
            (u128::from(ticks) * u128::from(self.numer) / u128::from(self.denom)) as u64
        }
    }
}

#[cfg(not(target_os = "macos"))]
mod platform {
    use std::time::Instant;

    #[derive(Clone, Copy)]
    pub struct Clock(Instant);

    impl Clock {
        pub const NAME: &'static str = "Instant";

        pub fn new() -> Self {
            Self(Instant::now())
        }
        #[inline]
        pub fn read(self) -> u64 {
            self.0.elapsed().as_nanos() as u64
        }
        #[inline]
        pub fn ns(self, ticks: u64) -> u64 {
            ticks
        }
    }
}

pub use platform::Clock;

pub fn probe() {
    fn measure(name: &str, read: impl Fn() -> u64, ns: impl Fn(u64) -> u64) {
        const N: usize = 1_000_000;
        let mut times = [0; 9];
        for t in &mut times {
            let start = Instant::now();
            for _ in 0..N {
                black_box(read());
            }
            *t = start.elapsed().as_nanos();
        }
        times.sort_unstable();
        let mut prev = read();
        let mut delta = u64::MAX;
        let mut ties = 0;
        for _ in 0..N {
            let now = read();
            assert!(now >= prev);
            if now == prev {
                ties += 1;
            } else {
                delta = delta.min(ns(now) - ns(prev));
            }
            prev = now;
        }
        assert!(ties < N);
        println!(
            "{name},{:.3},{delta},{ties},{N}",
            times[4] as f64 / N as f64
        );
    }
    println!("clock,median_ns_per_read,min_positive_delta_ns,equal_reads,samples");
    #[cfg(target_os = "macos")]
    {
        let origin = Instant::now();
        measure("Instant", || origin.elapsed().as_nanos() as u64, |t| t);
    }
    let clock = Clock::new();
    measure(Clock::NAME, || clock.read(), |t| clock.ns(t));
}
