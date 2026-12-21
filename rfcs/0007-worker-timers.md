# Add worker timers to the adaptive executor

- Feature Name: `worker_timers`
- Start Date: 2026-12-20
- RFC PR: [#16](https://github.com/BusyJay/frun/pull/16)
- Tracking Issue: Not opened

## Summary

Let an adaptive executor opt into monotonic deadlines. Each worker has
a timer wheel. One clock thread schedules visits, and any worker can
run a visit. A pinned sleep owns its registration and can cancel or
replace it without a separate timer allocation.

## Motivation

An RPC often finishes before its timeout. A periodic task can reset the
same deadline thousands of times. A burst of requests can put a million
independent tasks to sleep until the same instant. We need cheap removal
for the first two cases and parallel wake delivery for the third.
Waiting for a deadline must leave the worker free to run other tasks.

## Guide-level explanation

Use `Executor::adaptive_with_timers(n)` to create a pool with a clock.
It returns an I/O error on startup failure. The ordinary
`Executor::adaptive(n)` starts no clock and returns `None` from
`timer_handle()`. Both constructors require a positive worker count.

The executor and `time` module are available from `frun` and
`frun_runtime` in default builds. Remove the `experimental` feature
and namespace when migrating. The optional instrumentation feature
on `frun-runtime` becomes `trace`.

```rust
use frun::time::{Instant, TimerError, sleep};
use std::{pin::pin, time::Duration};

async fn wait_twice(delay: Duration) -> Result<(), TimerError> {
    let mut wait = pin!(sleep(delay));
    wait.as_mut().await?;
    let next = Instant::now().checked_add(delay).ok_or(TimerError::OutOfRange)?;
    wait.as_mut().reset(next);
    wait.as_mut().await
}
```

A duration starts at construction. Use `sleep_until` with an absolute
`std::time::Instant`. A plain await handles pinning. Reuse a pinned
`Sleep` with `reset`, or drop it to cancel. The next poll after a reset
registers the replacement. A wake already claimed by a worker can still
arrive. It cannot complete a new wait early.

An unbound sleep chooses a wheel on its first pending poll. To use the
pool from another executor, call `sleep` or `sleep_until` on its
cloneable `TimerHandle`. A handle holds a weak reference. An explicit
binding survives reset. An implicit one can change after reset.
Stealing a suspended task leaves its registration in place.

## Reference-level explanation

### Time and failure

Store checked nanoseconds relative to a process-local monotonic epoch.
Reserve the largest unsigned 64-bit value for an unrepresentable
deadline. Translate to the clock thread's origin before rounding the
deadline up to a 50 µs tick. Round elapsed time down. Promotion may
run early, but expiry requires a due key. Check the original deadline
before reporting success. A poll can complete an elapsed wait directly,
even before binding. Dispatch and scheduling delay have no upper bound.

For a registered wait, the first terminal transition under the home
lock decides the result until reset. If shutdown unlinks it first,
poll returns `Closed` even after the deadline passes. If expiry wins,
later shutdown cannot revoke it. A successful poll still checks the
clock. An elapsed, unregistered wait needs no live service.

| Error | Condition |
| --- | --- |
| `OutOfRange` | The interval or deadline cannot be represented within the roughly 584-year span. |
| `NoDriver` | A future deadline needs a service and no worker or handle provides one. |
| `Closed` | The selected pool has shut down or closes a pending registration. |
| `ClockFault` | A clock sample contradicts an established origin or expiry. |

### Publication and progress

Prefer the current worker's wheel when the pool matches. Distribute
external registrations round-robin. A wheel has 16 rows of 64 buckets.
The finest ring spans 256 ticks (12.8 ms). Equal deadlines can wait
until expiry. Stagger promotion of mixed buckets across workers to
spread the cost of moving entries to finer rings.

A conservative minimum lets a scan skip a row. Cancelling the earliest
entry can cause a redundant visit. Lowering a wheel's minimum interrupts
the clock thread with a persistent unpark token. The clock parks until
the earliest advertised visit and requests minimum timer slack on Linux
x86-64. Only one scan per wheel can be queued at a time. A scan seals
each due list, flips incoming registrations to the other list, updates
the minimum and clears the queued bit. The last claim on a sealed list
must advertise any work that arrived on its replacement during the drain.

One bucket can accept a new registration while a worker drains its old
list. The letters below identify physical lists. The scan changes only
which list receives new entries.

```text
                         List A                 List B
Before scan              [a]--[b]  active       empty
Scan seals A             [a]--[b]  draining     empty   active
Claim a, register c           [b]  draining     [c]     active
Claim b                  empty                 [c]     active
                                                |
                              last claim restores c's visit hint
```

Between the last two rows, cancelling `b` unlinks it from A while
cancelling `c` unlinks it from B. If cancellation empties A, the
draining worker's next claim still checks B and restores its hint
even though the claim took no entries.

### Pinning and cancellation

A sleep is `!Unpin`. Link its inline entry only after pinning and
installing a strong reference to its home wheel. A list tag identifies
the physical list even during a flip. Only the home lock permits
traversal or mutation of a linked node. Acquire and release on the
ownership bit protect the lists. A mutex queues contenders so only the
front waiter retries. A guard cannot cross threads or suspension points.

Expiry and shutdown unlink the entry and take its owned wake target.
A terminal release store is the wheel's last access to that generation.
Before reusing or reclaiming storage, reset and drop must observe that
store with acquire ordering or take the home lock and detach the entry.
A claim exports only owned targets. Clone, invoke and destroy user
wakers outside the lock. A worker may retain one spare reference to its
own wheel across resets. It retains no registration through that cache.

The following race shows why a wake can outlive a reset. Time runs down.

```text
Worker claiming the old wait          Owner of the pinned sleep
----------------------------          --------------------------
lock the home wheel
unlink and take the old waker
publish Fired (release)  -----------> reset observes Fired (acquire)
unlock                                install the new deadline
                                      poll and link the new wait
wake the old target      -----------> poll again, check the new deadline
```

The worker owns the old wake target at the first arrow. Only the owner
can reuse the entry. If reset unlinks first, the worker has no old
entry left to claim.

Shutdown publishes closure, interrupts and joins the clock thread,
then drains both lists in each bucket. Registration and promotion
recheck closure under the lock. A pending external waiter is woken
to observe closure. Shutdown also cancels suspended pool tasks.

### Delivery and task lifetime

Claim up to 128 entries at once and yield after four batches. Within
one completed batch compare each target with the last four retained
targets to coalesce redundant wakes. All corresponding state changes
precede delivery. An exact match with the borrowed waker in the active
poll can take an owned task reference directly. Restore that identity
on nesting and unwind. For other wakers, verify any captured clone
with `will_wake` and fall back to the owned waker on uncertainty.

On both expiry and shutdown, isolate each user wake and each discarded
waker's destructor from unwinding into the delivery loop. Continue with
the remaining targets even if one panics. This also applies to dropping
duplicates during coalescing. The guarantee assumes unwinding panics.

Group native resumptions by destination. A foreign callback ends the
run. Short continuations can use bounded, stealable queues at their
normal rank. Probe shared and peer queues during sustained local work.
Long work and overflow retain their usual routing. Workers with no
private work may share the last registered search before parking.
A late registration requires another scan. A worker that leaves without
proving emptiness must transfer outstanding checks or wake replacements.

The future, notification state and optional join result share an
allocation. Only the poll token owner may drive or destroy the future.
A stale waker can retain storage after completion. The future is dropped
in place and the last logical result owner clears any unclaimed output.
At first suspension the worker selects a registry shard. Each typed
chain owns one strong count per node. Only its matching recovery
function may reconstruct that count. Unlink and shutdown take disjoint
sets of nodes under the shard lock, then release them outside it.

Timer workers batch removal of up to 512 small terminal tasks and
flush before parking or exit. On dynamic GNU/Linux, serialize releases
of at least 128 detached roots when both heap symbols resolve to glibc.
Joined results and user destructors stay outside this mutex. The
`custom-allocator` feature disables the policy for private Rust heaps.

### Validation

Exercise cancellation during a drain, resets racing expiry, replacement
wakers, cross-pool waits, shutdown and the last claim's handoff. Model
the lock, poll token and parking protocol with Loom. Check pinned links,
waker lifetimes and result ownership under Miri. Measure registration,
reset, cancellation, aligned and distributed deadlines, and immediate
tasks with the clock disabled. Report early completions separately.
Check both orders of close and expiry with a delayed poll. Inject a
panicking wake and a panicking waker destructor ahead of live targets
and verify the other notifications survive expiry and shutdown.

## Drawbacks

The driver adds a thread and fixed wheel storage. A busy pool can delay
a visit. Fine ticks increase work under sustained load. Sharing task
storage adds cost for jobs that finish on their first poll and lets a
stale waker retain space for a large future. Shared-waker fanout and
large release batches can also increase tail latency.

## Rationale and alternatives

A single heap serializes registration and cancellation. Strictly private
wheels delay progress when an owner blocks. Separate registration tickets
make the future movable but cost storage and another lifetime protocol.
The inline representation trades that convenience for synchronous unlink.
A coarser tick reduces service frequency at the expense of deadline accuracy.

## Prior art

[RFC 0006](0006-three-class-executor.md) defines the adaptive scheduler,
the poll ownership protocol and the registered search before parking.
Timer visits run as ordinary work under that policy.

## Unresolved questions

Review the cost to immediately ready jobs, shared-waker delivery and
allocator-sensitive tail latency before accepting the corresponding
optimizations. Batch sizes and wheel geometry are tuning choices.

## Future possibilities

Timeout combinators, periodic streams and a controllable test clock
can build on the same deadline contract.
