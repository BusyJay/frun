# frun

frun is a Rust async runtime in early development. The executor API is
still under design. You can already use `WaitWord` to coordinate async
tasks and blocking threads across executors.

```sh
cargo add frun --git https://github.com/BusyJay/frun
```

## Executor

The executor is available by default. When updating from the preview,
remove the `experimental` feature and import from `frun` or `frun_runtime`.
The runtime's `experimental-trace` feature is now `trace`.

Start a work-stealing pool with
[`Executor::adaptive`](rfcs/0006-three-class-executor.md). It runs standard
Rust futures. A new job gets a Fresh turn, then competes in Short until
it consumes its current allowance. Long jobs rotate more frequently as
their queue grows.

```rust
use frun::{Executor, yield_now};

let pool = Executor::adaptive(4).unwrap();
let (tx, rx) = std::sync::mpsc::channel();
let tasks = pool.spawner();
let answer = tasks.spawn(async {
    yield_now().await;
    42
}).unwrap();
tasks.spawn_detached(async move {
    tx.send(answer.await.unwrap()).unwrap();
}).unwrap();
assert_eq!(rx.recv().unwrap(), 42);
```

Keep the executor alive until the work is done. Dropping a join handle
detaches its task. Use `spawn_detached` when no result is needed to skip
the result slot. [Task storage](rfcs/0007-worker-timers.md) holds
the future and scheduler state together. Release stale wakers promptly
because they retain this storage even after the future is destroyed.
A poll runs to completion, so split long CPU work
into chunks and yield between them. Blocking a worker reduces the pool's
capacity.

### Timers

The [timer-enabled constructor](rfcs/0007-worker-timers.md) starts a clock
thread. Workers register and expire sleeps in per-worker timer wheels.

```rust
use frun::{Executor, time::sleep};
use std::time::Duration;

let pool = Executor::adaptive_with_timers(4).unwrap();
let (tx, rx) = std::sync::mpsc::channel();
pool.spawner().spawn_detached(async move {
    tx.send(sleep(Duration::from_millis(30)).await).unwrap();
}).unwrap();
rx.recv().unwrap().unwrap();
```

An interval starts at construction. The wheel rounds the absolute
deadline up to a 50 µs boundary. Rounding adds less than 50 µs.
Dispatch and scheduling can add more delay, with no upper bound.
Use `sleep_until` for an absolute `std::time::Instant`.
Dropping the future cancels the wait. For a future polled outside this
pool, use `pool.timer_handle().unwrap().sleep(duration)`. The handle
retains no executor ownership.

`Sleep` stores its registration inline. Construction, registration, reset
and cancellation need no per-timer allocation. The executor and custom
wakers may allocate separately. Dropping a pending timer synchronously
unlinks it. Ordinary `.await` handles pinning automatically.

For repeated waits, pin the timer once. Reset releases the previous
waiter and the next poll registers the new deadline. If a collection
needs movable handles, use `Box::pin` at the call site.

```rust
use frun::time::{Instant, TimerError, sleep};
use std::{pin::pin, time::Duration};

async fn two_delays(delay: Duration) -> Result<(), TimerError> {
    let mut timer = pin!(sleep(delay));
    timer.as_mut().await?;
    let next = Instant::now().checked_add(delay).ok_or(TimerError::OutOfRange)?;
    timer.as_mut().reset(next);
    timer.as_mut().await
}
```

Internally, deadlines use nanoseconds from a process-local monotonic
origin. Deadlines beyond that span (about 584 years) return
`TimerError::OutOfRange`. See the [benchmark guide](crates/runtime/benches/timers.md)
for registration, cancellation, memory and delivery measurements.

On dynamic GNU/Linux, the runtime can serialize large batches of
detached task releases when both `malloc` and `free` resolve to glibc.
If a private Rust global allocator leaves those symbols unchanged,
enable `custom-allocator` on `frun` or `frun-runtime` to disable this
optimization. The feature does not install an allocator.

## Waiting for a change

A producer sets the flag before waking waiters. Each waiter checks the
flag in a loop because a wakeup alone does not guarantee readiness.

```rust
use frun::WaitWord;
use std::pin::Pin;
use std::sync::atomic::Ordering::{Acquire, Release};

async fn wait_ready(flag: Pin<&WaitWord>) {
    while flag.atomic().load(Acquire) == 0 {
        flag.wait(0).await;
    }
}

fn publish(flag: Pin<&WaitWord>) {
    flag.atomic().store(1, Release);
    flag.wake_all();
}
```

Create the shared flag with `let flag = std::sync::Arc::pin(WaitWord::new(0));`.
Pass `flag.as_ref()` to either function. On a blocking thread, replace
`flag.wait(0).await` in the loop with `flag.wait_blocking(0)`.

For synchronization alone, use [`frun-sync`](crates/sync).

[Contributing](CONTRIBUTING.md) · [Apache 2.0 license](LICENSE)
