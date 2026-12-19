//! A relaxed service estimate for x86-64 Linux. The kernel's choice of
//! clocksource is an additional guard against unsynchronized counters.
use std::{
    arch::x86_64::{__cpuid, _rdtsc},
    sync::{
        OnceLock,
        atomic::{AtomicU64, Ordering, compiler_fence},
    },
    time::Instant,
};

// Just a numeric estimate, no associated data to synchronize. Workers
// read it only at startup and during calibration. Zero means unknown.
static RATE: AtomicU64 = AtomicU64::new(0);

fn cached_scale() -> Option<Scale> {
    let rate = RATE.load(Ordering::Relaxed);
    (rate != 0).then_some(Scale(rate))
}

fn supported(
    cpuid_mode: libc::c_long,
    cache: &OnceLock<bool>,
    probe: impl FnOnce() -> bool,
) -> bool {
    // CPUID permission is per thread. Never cache a denied or failed
    // query as a property of the host, or bypass it on a cache hit.
    cpuid_mode == 1 && *cache.get_or_init(probe)
}

fn available() -> bool {
    let mut mode = 0i32;
    // SAFETY: PR_GET_TSC writes an int to this live, aligned slot.
    // Check the worker's own access mode before executing RDTSC.
    let rc = unsafe { libc::prctl(libc::PR_GET_TSC, &mut mode, 0usize, 0usize, 0usize) };
    if rc != 0 || mode != libc::PR_TSC_ENABLE {
        return false;
    }
    // Linux x86 UAPI <asm/prctl.h>. CPUID can fault even with TSC
    // enabled. ARCH_GET_CPUID returns the mode directly.
    const ARCH_GET_CPUID: libc::c_int = 0x1011;
    // SAFETY: this read-only arch_prctl operation ignores its address.
    let cpuid_mode = unsafe { libc::syscall(libc::SYS_arch_prctl, ARCH_GET_CPUID, 0usize) };
    static SUPPORTED: OnceLock<bool> = OnceLock::new();
    supported(cpuid_mode, &SUPPORTED, || {
        __cpuid(1).edx & (1 << 4) != 0
            && __cpuid(0x8000_0000).eax >= 0x8000_0007
            && __cpuid(0x8000_0007).edx & (1 << 8) != 0
            && std::fs::read_to_string(
                "/sys/devices/system/clocksource/clocksource0/current_clocksource",
            )
            .is_ok_and(|s| s.trim() == "tsc")
    })
}

#[inline]
fn ticks() -> u64 {
    // SAFETY: only Counter calls this after available() checked support
    // and user access. Keep the poll between the two compiler barriers.
    // CPU reordering is intentional. No hardware fence is needed.
    compiler_fence(Ordering::SeqCst);
    let value = unsafe { _rdtsc() };
    compiler_fence(Ordering::SeqCst);
    value
}

// Q32 nanoseconds per tick. Even a full u64 delta fits in the product.
#[derive(Clone, Copy)]
struct Scale(u64);

impl Scale {
    fn estimate(ns: u128, ticks: u64) -> Option<Self> {
        let rate = u64::try_from(ns.checked_mul(1 << 32)?.checked_div(u128::from(ticks))?).ok()?;
        (rate != 0).then_some(Self(rate))
    }

    #[inline]
    fn ns(self, delta: u64) -> i128 {
        ((u128::from(delta) * u128::from(self.0)) >> 32) as i128
    }
}

struct Sample {
    time: Instant,
    ticks: u64,
}

impl Sample {
    fn validate(&self, next: &Self, scale: Scale, ns: i128) -> (i128, bool) {
        let wall = next.time.duration_since(self.time).as_nanos() as i128;
        let measured = scale.ns(next.ticks.saturating_sub(self.ticks));
        let tolerance = 20_000.max(wall / 500);
        if next.ticks >= self.ticks
            && (measured - wall).abs() <= tolerance
            && ns <= wall + tolerance
        {
            (ns, true)
        } else {
            // Keep real long polls. A failed check only supplies an upper
            // bound for the current poll. Subsequent polls use Instant.
            (ns.min(wall), false)
        }
    }

    fn read() -> Option<Self> {
        let start = Instant::now();
        let ticks = ticks();
        let bracket = start.elapsed();
        // Reject a preemption in the middle of a clock comparison.
        (bracket.as_nanos() <= 500).then(|| Self {
            time: start + bracket / 2,
            ticks,
        })
    }
}

pub(super) struct Counter {
    anchor: Sample,
    scale: Option<Scale>,
    candidate: Option<Scale>,
    remaining: u16,
}

impl Counter {
    pub(super) fn new() -> Option<Self> {
        if !available() {
            return None;
        }
        Some(Self {
            anchor: Sample::read()?,
            scale: cached_scale(),
            candidate: None,
            remaining: 128,
        })
    }

    #[inline]
    pub(super) fn measure<T>(&mut self, poll: impl FnOnce() -> T) -> (T, i128, bool) {
        let Some(scale) = self.scale else {
            let start = Instant::now();
            let value = poll();
            let ns = start.elapsed().as_nanos() as i128;
            self.remaining -= 1;
            if self.remaining == 0 {
                self.calibrate();
            }
            return (value, ns, true);
        };
        let start = ticks();
        let value = poll();
        let end = ticks();
        let ns = scale.ns(end.saturating_sub(start));
        self.remaining -= 1;
        if end < start {
            return (value, 0, false);
        }
        if self.remaining == 0 || ns >= 1_000_000 {
            let (charge, valid) = self.check(scale, ns);
            return (value, charge, valid);
        }
        (value, ns, true)
    }

    #[cold]
    fn calibrate(&mut self) {
        self.remaining = 128;
        if let Some(scale) = cached_scale() {
            self.scale = Some(scale);
            return;
        }
        let Some(next) = Sample::read() else { return };
        let ns = next.time.duration_since(self.anchor.time).as_nanos();
        if ns < 500_000 {
            return;
        }
        let delta = next.ticks.saturating_sub(self.anchor.ticks);
        self.anchor = next;
        let estimate = Scale::estimate(ns, delta);
        // Two consecutive windows must agree within one part in 1000.
        if let (Some(prev), Some(scale)) = (self.candidate, estimate)
            && prev.0.abs_diff(scale.0) <= scale.0 / 1000
        {
            RATE.store(scale.0, Ordering::Relaxed);
            self.scale = Some(scale);
        }
        self.candidate = estimate;
    }

    #[cold]
    fn check(&mut self, scale: Scale, ns: i128) -> (i128, bool) {
        self.remaining = 4096;
        let Some(next) = Sample::read() else {
            // A noisy sample is inconclusive. Bound this charge by the
            // whole wall interval and retry at the next poll.
            self.remaining = 1;
            return (ns.min(self.anchor.time.elapsed().as_nanos() as i128), true);
        };
        let result = self.anchor.validate(&next, scale, ns);
        self.anchor = next;
        if !result.1 {
            let _ = RATE.compare_exchange(scale.0, 0, Ordering::Relaxed, Ordering::Relaxed);
        }
        result
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::time::Duration;

    #[test]
    fn cpuid_permission_is_checked_before_probing_or_using_cached_support() {
        let cache = OnceLock::new();
        for mode in [0, -1] {
            assert!(!supported(mode, &cache, || panic!("CPUID unavailable")));
        }
        assert!(cache.get().is_none());
        assert!(supported(1, &cache, || true));
        for mode in [0, -1] {
            assert!(!supported(mode, &cache, || panic!("unexpected probe")));
        }
        assert!(supported(1, &cache, || panic!("expected cached support")));
    }

    #[test]
    fn converts_deltas_without_truncating_the_product() {
        let scale = Scale::estimate(500_000, 1_000_000).unwrap();
        assert_eq!(scale.ns(3), 1);
        assert_eq!(scale.ns(u64::MAX), i128::from(u64::MAX / 2));
        assert!(Scale::estimate(1, 0).is_none());
        assert!(Scale::estimate(0, 1).is_none());
        assert!(Scale::estimate(u128::MAX, 1).is_none());
    }

    #[test]
    fn keeps_real_long_polls_and_rejects_counter_jumps() {
        let anchor = Sample {
            time: Instant::now(),
            ticks: 500,
        };
        let scale = Scale(1 << 31);
        let mut next = Sample {
            time: anchor.time + Duration::from_millis(50),
            ticks: anchor.ticks + 100_000_000,
        };
        let check = |next: &Sample, ns| anchor.validate(next, scale, ns);
        assert_eq!(check(&next, 49_990_000), (49_990_000, true));
        assert_eq!(check(&next, 90_000_000), (50_000_000, false));
        next.ticks += 1_000_000;
        assert_eq!(check(&next, 70), (70, false));
        next.time = anchor.time + Duration::from_nanos(80);
        next.ticks = 400;
        assert_eq!(check(&next, 1), (1, false));
    }

    #[test]
    #[ignore = "requires a qualified Linux TSC and an unloaded host"]
    fn native_calibration_and_long_poll() {
        let mut counter = Counter::new().expect("TSC unavailable");
        for _ in 0..8 {
            if counter.scale.is_some() {
                break;
            }
            std::thread::sleep(Duration::from_millis(2));
            for _ in 0..128 {
                counter.measure(|| ());
            }
        }
        let rate = counter.scale.expect("calibration failed");
        eprintln!("Q32 ns per tick = {}", rate.0);
        for delay in [100, 10_000] {
            let start = Instant::now();
            let ((), ns, valid) =
                counter.measure(|| std::thread::sleep(Duration::from_micros(delay)));
            let wall = start.elapsed().as_nanos() as i128;
            eprintln!("wall = {wall} ns, charge = {ns} ns");
            assert!(valid && (wall - ns).abs() < 20_000.max(wall / 500));
        }
    }
}
