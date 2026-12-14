//! Ordered time-stamp counter reads for x86-64 Linux and Windows.
use std::{
    arch::x86_64::{__cpuid, __rdtscp, _mm_lfence},
    sync::mpsc,
    thread,
    time::{Duration, Instant},
};

#[derive(Clone, Copy, Debug)]
pub(crate) struct Rate(u64);

fn supported() -> Result<(), &'static str> {
    const EXT: u32 = 0x8000_0000;
    let max = __cpuid(EXT).eax;
    if __cpuid(1).edx & (1 << 4) == 0 || max < EXT + 1 || __cpuid(EXT + 1).edx & (1 << 27) == 0 {
        return Err("missing TSC or RDTSCP");
    }
    if max < EXT + 7 || __cpuid(EXT + 7).edx & (1 << 8) == 0 {
        return Err("CPU does not advertise invariant TSC");
    }
    #[cfg(target_os = "linux")]
    {
        let mut mode = 0i32;
        // SAFETY: PR_GET_TSC writes one int through this valid pointer.
        // Native workers inherit the submitter's TSC access mode.
        let rc = unsafe { libc::prctl(libc::PR_GET_TSC, &mut mode, 0usize, 0usize, 0usize) };
        if rc != 0 || mode != libc::PR_TSC_ENABLE {
            return Err("user-mode TSC access unavailable");
        }
    }
    Ok(())
}

#[inline]
fn read() -> u64 {
    let mut aux = 0;
    // SAFETY: qualification checks RDTSCP before the first read. SSE2
    // (LFENCE) is part of x86-64. The writable AUX slot lives through
    // the call. RDTSCP waits for earlier instructions and loads. LFENCE
    // keeps later work behind the read. Queue synchronization orders
    // publication separately, so these timestamps need no store drain.
    unsafe {
        let ticks = __rdtscp(&mut aux);
        _mm_lfence();
        ticks
    }
}

// Bracket the OS timestamp to reduce bias from interrupts during a read.
fn stamp() -> Option<(Instant, u64)> {
    let a = read();
    let time = Instant::now();
    let b = read();
    Some((time, a + b.checked_sub(a)? / 2))
}

fn measure_hz() -> Option<u64> {
    let (start, a) = stamp()?;
    thread::sleep(Duration::from_millis(10));
    let (end, b) = stamp()?;
    let ns = end.checked_duration_since(start)?.as_nanos();
    let hz = (u128::from(b.checked_sub(a)?) * 1_000_000_000).checked_div(ns)?;
    u64::try_from(hz).ok().filter(|&n| n > 0)
}

// Invariance alone says nothing about offsets. Exercise both directions
// of a causal handoff before any timed replay. This samples the CPUs the
// OS chooses, so replay also checks the order of every actual handoff.
fn ordered_handoffs() -> bool {
    let (request, requests) = mpsc::sync_channel::<()>(0);
    let (reply, replies) = mpsc::sync_channel(0);
    let Ok(helper) = thread::Builder::new().spawn(move || {
        while requests.recv().is_ok() {
            if reply.send(read()).is_err() {
                break;
            }
        }
    }) else {
        return false;
    };
    let ordered = (0..32).all(|_| {
        let before = read();
        request.send(()).is_ok()
            && replies
                .recv()
                .is_ok_and(|other| (before..=read()).contains(&other))
    });
    drop(request);
    helper.join().is_ok() && ordered
}

fn stable_hz(mut samples: [u64; 5]) -> Option<u64> {
    samples.sort_unstable();
    let median = samples[2];
    // Tolerate one interrupted calibration window.
    let matches = samples
        .iter()
        .filter(|&&hz| hz.abs_diff(median) <= median / 1000)
        .count();
    (median > 0 && matches >= 4).then_some(median)
}

pub(super) fn check() {
    let hz = 2_500_000_000;
    assert_eq!(stable_hz([hz, hz, hz, hz, 1]), Some(hz));
    assert_eq!(stable_hz([hz, hz, hz, hz / 2, hz / 2]), None);
    assert_eq!(stable_hz([0; 5]), None);
    assert_eq!(Rate(hz).ns(5), 2);
    assert_eq!(Rate(hz).ns(60 * hz), 60_000_000_000);
}

impl Rate {
    pub(super) fn qualify() -> Result<Self, &'static str> {
        supported()?;
        let mut samples = [0; 5];
        for hz in &mut samples {
            *hz = measure_hz().ok_or("invalid calibration interval")?;
        }
        let median = stable_hz(samples).ok_or("unstable TSC frequency")?;
        if !ordered_handoffs() {
            return Err("TSC cross-thread ordering check failed");
        }
        Ok(Self(median))
    }

    #[inline]
    pub(super) fn now(self) -> u64 {
        read()
    }

    #[inline]
    pub(super) fn ns(self, ticks: u64) -> u64 {
        // Multiply before dividing. The product fits in 94 bits.
        (u128::from(ticks) * 1_000_000_000 / u128::from(self.0)) as u64
    }
}
