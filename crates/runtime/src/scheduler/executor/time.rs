//! Worker timer wheels for the adaptive executor (RFC 0007).
//!
//! ```
//! use frun_runtime::{Executor, time::sleep};
//! use std::{sync::mpsc, time::Duration};
//! let pool = Executor::adaptive_with_timers(2).unwrap();
//! let (tx, rx) = mpsc::channel();
//! pool.spawner().spawn_detached(async move {
//!     tx.send(sleep(Duration::from_millis(2)).await).unwrap();
//! }).unwrap();
//! rx.recv().unwrap().unwrap();
//! ```
#[cfg(all(target_os = "linux", target_env = "gnu"))]
mod allocator;
mod wheel;
use super::{Executor, Shared, Spawner, task::isolate};
pub use std::time::Instant;
use std::{
    cell::OnceCell,
    future::Future,
    io,
    pin::Pin,
    sync::{
        Arc, Mutex, OnceLock, Weak,
        atomic::{
            AtomicBool,
            Ordering::{Acquire, Relaxed, SeqCst},
        },
    },
    task::{Context, Poll, Waker},
    thread::{self, JoinHandle, Thread},
    time::Duration,
};
use wheel::Wheel;
pub use wheel::{Sleep, sleep, sleep_until};

// One 50 µs tick for the driver and every wheel. The service parks
// until the next occupied slot and does not wake on every tick.
const TICK_NS: u64 = 50_000;
const MAX_TICK: u64 = u64::MAX.div_ceil(TICK_NS);

fn elapsed_ticks(duration: Duration) -> u64 {
    (duration.as_nanos() / u128::from(TICK_NS)) as u64
}

fn configure_driver() {
    #[cfg(all(target_os = "linux", target_arch = "x86_64", not(miri)))]
    {
        // SAFETY: PR_SET_TIMERSLACK takes an unsigned long in ns.
        // The remaining scalar arguments are zero. This only changes
        // the calling clock thread. Refusal leaves normal park timing.
        unsafe {
            let zero: libc::c_ulong = 0;
            libc::prctl(
                libc::PR_SET_TIMERSLACK,
                1 as libc::c_ulong,
                zero,
                zero,
                zero,
            );
        }
    }
}

const NEVER: u64 = u64::MAX;
const BATCH: usize = 128;

type Result = std::result::Result<(), TimerError>;

/// Failure to register or finish a sleep.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TimerError {
    /// No timer-enabled worker or handle was available.
    NoDriver,
    /// The bound executor was shut down.
    Closed,
    /// The deadline was outside the supported range. The internal
    /// nanosecond span is about 584 years from the first timer epoch.
    OutOfRange,
    /// The clock regressed before a timer origin or an observed deadline.
    ClockFault,
}

impl std::fmt::Display for TimerError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "timer error: {self:?}")
    }
}
impl std::error::Error for TimerError {}

struct Local {
    pool: Weak<Shared>,
    worker: usize,
    wheel: OnceCell<Arc<Wheel>>,
    // A reset can transfer a second reference to this same wheel.
    // It cannot retain a task, a waiter or another worker's wheel.
    spare: std::cell::Cell<Option<Arc<Wheel>>>,
}

thread_local! {
    static LOCAL: OnceCell<Local> = const { OnceCell::new() };
}

pub(super) fn attach(pool: &Arc<Shared>, worker: usize) {
    LOCAL.with(|cell| {
        let _ = cell.set(Local {
            pool: Arc::downgrade(pool),
            worker,
            wheel: OnceCell::new(),
            spare: std::cell::Cell::new(None),
        });
    });
}

struct Signal {
    pool: Weak<Shared>,
    origin: Instant,
    offset: u64,
    thread: OnceLock<Thread>,
    closed: AtomicBool,
}

impl Signal {
    fn tick(&self) -> u64 {
        elapsed_ticks(self.origin.elapsed())
    }

    fn key(&self, deadline: u64) -> u64 {
        deadline.saturating_sub(self.offset).div_ceil(TICK_NS)
    }

    fn interrupt(&self) {
        if let Some(driver) = self.thread.get() {
            driver.unpark();
        }
    }
}

pub(super) fn worker_id(pool: &Shared) -> Option<usize> {
    LOCAL
        .try_with(|cell| {
            let l = cell.get()?;
            std::ptr::eq(l.pool.as_ptr(), pool).then_some(l.worker)
        })
        .ok()
        .flatten()
}

pub(super) struct Service {
    #[cfg(all(target_os = "linux", target_env = "gnu"))]
    pub(super) release: Option<Mutex<()>>,
    pub(super) lanes: Vec<super::CachePadded<super::split::TimerLane>>,
    wheels: Arc<[Arc<Wheel>]>,
    external: std::sync::atomic::AtomicUsize,
    signal: Arc<Signal>,
    driver: Mutex<Option<JoinHandle<()>>>,
}

impl Executor {
    /// Start one clock driver and one wheel per worker. The driver
    /// rounds deadlines up to 50 µs boundaries. Dispatch and scheduling
    /// can add unbounded delay. Linux x86-64 requests minimum timer
    /// slack only on the clock thread.
    pub fn adaptive_with_timers(workers: usize) -> io::Result<Self> {
        let pool = Self::adaptive(workers)?;
        let epoch = epoch();
        let origin = Instant::now();
        let signal = Arc::new(Signal {
            pool: Arc::downgrade(&pool.shared),
            origin,
            offset: wheel::encode(epoch, Some(origin)),
            thread: OnceLock::new(),
            closed: AtomicBool::new(false),
        });
        let wheels: Arc<[_]> = (0..workers)
            .map(|id| {
                // Stagger promotion across one 256-tick bucket. The actual
                // deadlines and driver clock stay identical on every wheel.
                let advance = (id as u64 * 256 / workers as u64) as u8;
                Arc::new(Wheel::new(signal.clone(), advance))
            })
            .collect();
        let driver = {
            let signal = signal.clone();
            let wheels = wheels.clone();
            let spawner = pool.spawner();
            thread::Builder::new()
                .name("frun-clock".into())
                .spawn(move || {
                    configure_driver();
                    drive(&signal, &wheels, &spawner);
                })?
        };
        signal.thread.set(driver.thread().clone()).unwrap();
        let service = Service {
            #[cfg(all(target_os = "linux", target_env = "gnu"))]
            release: allocator::uses_glibc().then(|| Mutex::new(())),
            external: std::sync::atomic::AtomicUsize::new(0),
            lanes: (0..workers)
                .map(|_| super::CachePadded::new(super::split::TimerLane::default()))
                .collect(),
            wheels,
            signal,
            driver: Mutex::new(Some(driver)),
        };
        assert!(pool.shared.timers.set(service).is_ok());
        Ok(pool)
    }

    /// Obtain a non-owning handle for callers outside this pool.
    pub fn timer_handle(&self) -> Option<TimerHandle> {
        self.shared.timers.get()?;
        Some(TimerHandle {
            pool: Arc::downgrade(&self.shared),
        })
    }
}

impl Service {
    pub(super) fn close(&self) {
        self.signal.closed.store(true, SeqCst);
        self.signal.interrupt();
        if let Some(driver) = self.driver.lock().unwrap().take() {
            let _ = driver.join();
        }
        for wheel in self.wheels.iter() {
            wheel.close();
        }
    }
}

fn drive(signal: &Signal, wheels: &[Arc<Wheel>], spawner: &Spawner) {
    while !signal.closed.load(SeqCst) {
        let now = signal.tick();
        let mut next = NEVER;
        for wheel in wheels {
            let visit = wheel.next.load(Acquire);
            if visit <= now {
                if !wheel.queued.swap(true, SeqCst) {
                    let wheel = wheel.clone();
                    if spawner
                        .spawn_detached(async move { wheel.visit(now).await })
                        .is_err()
                    {
                        return;
                    }
                }
            } else {
                next = next.min(visit);
            }
        }
        // A producer lowering a hint or a finishing visit with due work
        // leaves a sticky token, even between this scan and park.
        if signal.closed.load(SeqCst) {
            break;
        }
        if next == NEVER {
            thread::park();
        } else {
            let left = Duration::from_nanos(next.saturating_mul(TICK_NS))
                .saturating_sub(signal.origin.elapsed());
            if !left.is_zero() {
                thread::park_timeout(left);
            }
        }
    }
}

/// A cloneable timer service reference that does not extend the pool lifetime.
#[derive(Clone)]
pub struct TimerHandle {
    pool: Weak<Shared>,
}

// All sleeps share nanosecond coordinates. Keep each driver's tick
// phase local to its own start by subtracting Signal::offset.
fn epoch() -> Instant {
    static EPOCH: OnceLock<Instant> = OnceLock::new();
    *EPOCH.get_or_init(Instant::now)
}

fn after(duration: Duration) -> Option<Instant> {
    let start = Instant::now();
    let deadline = start.checked_add(duration)?;
    if deadline.checked_duration_since(start)? >= duration {
        Some(deadline)
    } else {
        // A platform with coarse Instants must never shorten an interval.
        let rounded = deadline.checked_add(Duration::from_nanos(1_000))?;
        (rounded.checked_duration_since(start)? >= duration).then_some(rounded)
    }
}

enum Target {
    Native(super::Task),
    Foreign(Waker),
}

impl Target {
    fn new(waker: &Waker) -> Self {
        match super::task::timer_target(waker) {
            Ok(task) => Self::Native(task),
            Err(waker) => Self::Foreign(waker),
        }
    }

    #[cfg(test)]
    fn wake(self) {
        match self {
            Self::Native(task) => task.waker().wake(),
            Self::Foreign(waker) => waker.wake(),
        }
    }

    fn same(&self, other: &Self) -> bool {
        match (self, other) {
            (Self::Native(a), Self::Native(b)) => a.key() == b.key(),
            (Self::Foreign(a), Self::Foreign(b)) => a.will_wake(b),
            _ => false,
        }
    }
}

fn local(handle: Option<&TimerHandle>) -> Option<Arc<Wheel>> {
    LOCAL
        .try_with(|slot| {
            let local = slot.get()?;
            if handle.is_some_and(|h| !Weak::ptr_eq(&h.pool, &local.pool)) {
                return None;
            }
            if local.wheel.get().is_none() {
                let pool = local.pool.upgrade()?;
                let wheel = pool.timers.get()?.wheels[local.worker].clone();
                let _ = local.wheel.set(wheel);
            }
            local.spare.take().or_else(|| local.wheel.get().cloned())
        })
        .ok()
        .flatten()
}

// A claim never exceeds BATCH. The caller drains the buffer before
// claiming again. Keep this scratch space out of the suspended future.
struct Batch<T> {
    items: [Option<T>; BATCH],
    len: usize,
}

impl<T> Batch<T> {
    fn new() -> Self {
        Self {
            items: [const { None }; BATCH],
            len: 0,
        }
    }

    fn push(&mut self, item: T) {
        self.items[self.len] = Some(item);
        self.len += 1;
    }

    fn drain(&mut self) -> impl Iterator<Item = T> {
        let len = std::mem::take(&mut self.len);
        self.items[..len].iter_mut().filter_map(Option::take)
    }
}

impl Batch<Target> {
    // All transitions precede the first wake. Deduplicate only within
    // this sealed batch, after releasing the wheel lock.
    fn flush(&mut self) {
        let mut unique = 0;
        for i in 0..self.len {
            let target = self.items[i].as_ref().unwrap();
            if self.items[..unique]
                .iter()
                .rev()
                .take(4)
                .flatten()
                .any(|w| w.same(target))
            {
                let duplicate = self.items[i].take();
                isolate(|| drop(duplicate));
            } else {
                // A duplicate leaves a gap. Distinct runs stay in place.
                if i != unique {
                    self.items.swap(i, unique);
                }
                unique += 1;
            }
        }
        self.len = unique;
        let mut ready = Batch::new();
        let mut destination: Option<Arc<Shared>> = None;
        for target in self.drain() {
            match target {
                Target::Native(task) => {
                    let Some((owner, short, item)) = task.timer_ready() else {
                        continue;
                    };
                    // Both handles preserve allocation identity. A matching
                    // strong owner already keeps this destination alive.
                    if !destination
                        .as_ref()
                        .is_some_and(|pool| Arc::as_ptr(pool) == owner.as_ptr())
                    {
                        let Some(pool) = owner.upgrade() else {
                            continue;
                        };
                        if let Some(previous) = destination.replace(pool) {
                            super::split::resume_timers(&previous, ready.drain());
                        }
                    }
                    ready.push((short, item));
                }
                Target::Foreign(waker) => {
                    if let Some(pool) = destination.take() {
                        super::split::resume_timers(&pool, ready.drain());
                    }
                    isolate(|| waker.wake());
                }
            }
        }
        if let Some(pool) = destination {
            super::split::resume_timers(&pool, ready.drain());
        }
    }
}

#[cfg(test)]
mod tests;
