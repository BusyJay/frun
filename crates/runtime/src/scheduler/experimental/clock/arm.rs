//! Optional service estimate on hosts known to allow both EL0 reads.
//! The build flag is an explicit prerequisite. A trap cannot be handled
//! by the normal invalid-rate or reversal fallback.
use std::arch::asm;

pub(super) struct Counter(u64);

impl Counter {
    pub fn new() -> Option<Self> {
        let hz: u64;
        // SAFETY: frun_el0 requires host access to the virtual timer.
        // This instruction modifies only its output register.
        unsafe {
            asm!("mrs {}, cntfrq_el0", out(reg) hz, options(nostack,preserves_flags));
        }
        Self::from_hz(hz)
    }

    fn from_hz(hz: u64) -> Option<Self> {
        let scale = ((1_000_000_000u128 << 32) + u128::from(hz / 2)).checked_div(hz.into())?;
        (scale > 0).then_some(Self(scale as u64))
    }

    #[inline]
    fn read() -> u64 {
        let value: u64;
        // SAFETY: same access requirement as new. Only the output
        // register changes. Instruction overlap is acceptable for service
        // accounting. These samples never synchronize queue operations.
        unsafe {
            asm!("mrs {}, cntvct_el0",out(reg) value,options(nostack,preserves_flags));
        }
        value
    }

    #[inline]
    fn nanos(&self, delta: u64) -> i128 {
        // Q32 scale <= 10^9 * 2^32, so a u64 delta and rounding fit.
        ((u128::from(delta) * u128::from(self.0) + (1 << 31)) >> 32) as i128
    }

    #[inline]
    pub fn measure<T>(&self, poll: impl FnOnce() -> T) -> (T, i128, bool) {
        let start = Self::read();
        let value = poll();
        match Self::read().checked_sub(start) {
            Some(delta) => (value, self.nanos(delta), true),
            None => (value, 1, false),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn conversions_and_single_poll() {
        assert!(Counter::from_hz(0).is_none());
        assert_eq!(Counter::from_hz(24_000_000).unwrap().nanos(24), 1000);
        assert_eq!(
            Counter::from_hz(1_000_000_000).unwrap().nanos(u64::MAX),
            u64::MAX as i128
        );
        let mut called = 0;
        let (value, ns, _) = Counter::new().unwrap().measure(|| {
            called += 1;
            42
        });
        assert_eq!((called, value), (1, 42));
        assert!(ns >= 0);
    }
}
