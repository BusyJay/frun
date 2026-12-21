# Schedule cooperative futures in three service classes

- Feature Name: `three_class_executor`
- Start Date: 2026-12-19
- RFC PR: [#7](https://github.com/BusyJay/frun/pull/7)
- Tracking Issue: Not opened

## Summary

Expose a work-stealing executor for standard Rust futures.
`Executor::adaptive(workers)` selects one policy that favors first polls,
keeps short continuations responsive and bounds the time spent on a
single long continuation before considering its peers.

## Motivation

A burst of new work may contain many jobs that finish immediately.
Queueing them behind every runnable continuation increases response
time. Giving every wake a separate dispatch, however, wastes time on
tiny repeated yields. Once a job has received service, it can trade
some latency for fewer switches. Measure service in poll time so a
task that sleeps for a second can still be cheap to run.

## Guide-level explanation

`Executor::adaptive(workers)` takes a
positive `usize` and returns `io::Result<Executor>`. The constructor
rejects zero with `io::ErrorKind::InvalidInput` before starting workers.
Keep the pool alive while using its cloneable, non-owning spawner.
Call `spawn` for a joinable job, `spawn_detached` for a job without
a result or `spawn_long` to bypass initial classification.
Foreground and background hints can place a
child at either end of the worker's deque. They fall back to ordinary
submission off-pool or when the local queue cannot accept the job.

A future may await a join or voluntarily call `yield_now().await`.
A yield requests another opportunity to run. It does not promise that
a peer runs first. A poll cannot be preempted. Dropping a join leaves
the job running. A panic or cancellation resolves a retained join with
`JoinError`. Dropping the pool closes admission, wakes sleepers and
cancels unfinished work. A non-worker thread joins the workers.
A worker from any frun pool skips joining because workers
can drop each other's pools in a cycle. The [README example](../README.md)
shows how to submit and observe work.

A spawner may outlive its pool. All spawn methods consume the future.
If the spawner cannot acquire a live submitter or observes a closed
pool, it drops the future without polling it and returns `Err(Closed)`.
A submission that passes the open check can return `Ok` even if
shutdown races with publication. Shutdown may cancel accepted work
before its first poll. A retained join then resolves to `Err(JoinError)`.

## Reference-level explanation

### Admission and service

Ordinary jobs begin in the global Fresh injector. A worker normally
pops from the owner end of its local deque. On a miss it claims up to
16 packets from the injector, takes the first and makes the suffix
stealable. If the refill fails it can steal from peers.

Service debt selects a class. Within Fresh, a chain of foreground
children can keep the owner end busy indefinitely. To break that
chain, each worker counts successful Fresh dispatches, including
overflow recovery. It probes before the normal search as follows.

- Every eighth dispatch, try to take one packet from the injector.
- On the 15th dispatch in each group of 16, try to steal one packet
  from the opposite end of the local deque if a foreground push
  succeeded since the most recent local miss or opposite-end check.

On a miss, resume the normal search. With continued Fresh dispatches,
even a single worker gives both sources regular opportunities to run.
These intervals bound the spacing of probes during a foreground chain.
Competing claims, new background pushes and unbounded poll durations
preclude a per-task latency guarantee.

Fresh gets one turn. A self-wake can continue the turn within the
limits below. An actual suspension ends it. Every remaining job
resumes in Short or Long. [RFC 0007](0007-worker-timers.md)
allocates the task and future together. A first poll that finishes
skips the live registry.

The following are initial settings of the adaptive constructor.
They guide scheduling without guaranteeing a latency bound.

| Class | Policy |
| --- | --- |
| Fresh | At the first yield, estimate depth from the local queue and this worker's share of the global queue. At depth zero or one allow up to 1.25 ms. Otherwise cap the turn by a 180 µs window divided by depth, with a 1 µs floor. |
| Short | Use a live allowance for cumulative poll service and a separate turn limit starting at 500 µs. Revisit both under pressure. Exchange the running continuation when the rank is full and a replacement is available. |
| Long | Maintain an independent rank and check for rotation at service boundaries. Permit up to 16 consecutive polls within the remaining time budget. Long stays Long after suspension. |

On the first Fresh self-wake, compute the Fresh budget before testing
turn exhaustion. Count the first poll against that budget. The 500 µs
Short limit applies only to Short turns. At low depth, a 501 µs first
poll can therefore leave 749 µs for further Fresh polls, provided the
task remains below its cumulative allowance.

Charge each poll at least one nanosecond including the final poll.
Use elapsed time around the poll, excluding waiting and scheduling.
A checked Linux x86-64 counter can accelerate measurement. Portable
timing uses Instant. An AArch64 virtual counter requires explicit
`frun_el0` opt-in on hosts supporting userspace counter access.

### Class selection and service shares

Each worker starts with two signed service debts at zero. The outer
debt prefers Fresh and Short as a group when nonpositive and Long
otherwise. Within the group, the inner debt prefers Fresh when
nonpositive and Short otherwise. Try the other side on a miss.

The two decisions form a tree. Read it once per dispatch to find
the preferred class before applying the search shortcuts below.

```text
                    outer debt
                  /            \
              <= 0              > 0
               /                  \
          inner debt              Long
          /        \
      <= 0          > 0
       /              \
    Fresh             Short
```

For example, with positive outer debt and negative inner debt, Long
is preferred. If Long misses, Fresh is the first choice in the group.

At turn end let `t` be the total charged poll time. Apply each balance
independently using its preference at dispatch. Only charge a side
when it was preferred, so using spare capacity earns no future debt.

| Class served | Outer update if preferred | Inner update if preferred |
| --- | --- | --- |
| Fresh | Add `t` | Add `fresh_cost * t` |
| Short | Add `t` | Subtract `short_cost * t` |
| Long | Subtract `long_cost * t` | None |

An empty Long search lets the worker try the group first for up to
seven more successful group dispatches. A Long dispatch clears this
deferral. With an empty Short rank, FIFO and overflow, a worker may
try Fresh before probing Short peers unless its Fresh dispatch count
is a multiple of eight. Ignore empty-queue hints every 64 searches
and on the final search before parking. Search order never changes
how debt is charged.

Use these worker-local estimates at each sample and first yield.
Count only waiting jobs. Exclude the running job and other workers'
local queues. Count an outstanding Short offer once until the owner
reconciles it, even if another worker has already claimed it.

```text
F = local_fresh + ceil(global_fresh / workers)
S = queued_short_residents + outstanding_short_offer
    + ceil(global_short / workers)
```

Start with costs `(fresh_cost, short_cost, long_cost) = (1, 1, 4)`.
Close a sample at the first turn boundary with at least 2 ms of
worker service. Let `N` count Fresh turns in this sample and estimate
arrivals as `A = max(0, N + F - previous_F)`, with `previous_F` initially
zero. Save `F` as `previous_F` and clear the sample counters after
each update. Use the following costs for subsequent turns until the
next sample. Keep both debts when costs change. Parking clears the
sample, resets `previous_F` to zero and restores the initial costs.

- Set Fresh and Short costs to `(1, 2)` if `F > 0` or if `N > 0` and
  `5 * fresh_service * A >= 2 * total_service * N` in this sample.
  Otherwise use `(2, 1)` if `S > 0` and `(1, 1)` if Short is also empty.
- Set Long cost to nine if either depth is at least eight. Use two
  if both depths are zero and the global Long FIFO has waiting work.
  Otherwise use four.

### Short allowance

The learned Short allowance starts at 5 ms. Calibrate it after at
least 256 completed tasks. Target the 95th percentile of cumulative
poll service per completed task plus 25% headroom. Decay history
with a one-second half-life. Limit ordinary adjustments to 25% of
the current allowance. If the recent and historical 95th percentiles
differ by a factor of four or more with at least 256 new completions,
discard history and recalibrate without the step limit. Bound the
allowance to 8 µs through 5 ms.
Service milestones from jobs still running guard against premature
reductions. Stealing and sleeping preserve cumulative service.

After each pending Fresh or Short poll, compare cumulative service
with the live allowance. Use the configured minimum (8 µs by default),
the service charged for that poll and the two global queue depths.
For positive depth, compute the allowance in integer nanoseconds.

```text
floor = max(minimum, 1.25 ms - min(last_poll, 250 µs))
depth = ceil((global_fresh + global_short) / workers)
allowance = min(learned, max(floor, 20 ms / depth))
```

At zero depth, use the learned allowance directly. The floor limits
only the pressure adjustment, so a lower learned allowance still
wins. If `cumulative_service >= allowance`, end the turn and move the
pending task to Long with fresh virtual keys.

### Short turn budget

If Fresh used at least one eighth of a sample's service and `S >= 8`
at sample end, cap subsequent Short turns at `max(12 µs, 1 ms / S)`
using the sampled depth. Clear the cap otherwise. At dispatch, start
with the smaller of 500 µs and any sampled cap. Call this limit `C`.

If the first poll consumes `C`, end the turn. Otherwise, on the
first immediate self-wake, measure `F` and `S` again. Use integer
division in nanoseconds, rounding down unless marked otherwise.

```text
scaled = C / (1 + floor(S / 8))
budget = max(1 ns, scaled)
if F == 0:
    budget = max(budget, min(80 µs, C))
```

Keep this budget for the whole turn, including the first poll.
Stop when charged service reaches it or the lifetime allowance
requires demotion, whichever comes first.

### Rank selection and exchange

Each worker admits up to eight Short and four Long continuations.
Each rank has its own virtual clock `V`. Advance it by charged poll
service divided by the resident count. Count the running task and
at most one outstanding stealable offer in both the divisor and the
capacity. Account for the offer's origin on return.

Give a new task virtual runtime `v = 0` and deadline `d = v + q`,
where the request `q` defaults to 8 µs. Add each poll's service to
`v`. When `v >= d`, renew once at `d = v + q`. Otherwise keep the
outstanding deadline. A Fresh task entering Short starts with zero
relative runtime and retains `d - v`. Demotion to Long starts a
new request with relative keys `v = 0` and `d = q`.

At dispatch, a resident is eligible if its virtual runtime `v <= V`.
If none is eligible in a nonempty rank, advance `V` to the smallest
resident `v` before selecting the earliest eligible virtual deadline.
Break deadline ties by smaller `v`, then rank order. For suspension
or transfer out of a rank, subtract its `V` from both keys. On import,
clamp relative runtime to ±250 µs and add the destination `V`.
Reconstruct the deadline using the preserved difference `d - v`.
Even a direct dispatch into an empty rank applies this rule and sets
`V = max(V, v)` after import. Exporting an offer never advances `V`.

Short checks for exchange after every turn. Each worker accumulates
poll service across all its Long tasks. At the end of each Long turn,
charge the entire turn, including any final poll. When the total
reaches or exceeds the current period, reset it to zero and allow one
exchange attempt. Discard any overshoot even if no exchange takes
place. Parking also clears the counter. A migrating task carries its
lifetime service while the rotation counter stays with the worker.

For either class, exchange only if the just-polled task remains
runnable in that class, the rank is full and the worker successfully
claims a replacement from the waiting FIFO. Admit the replacement
before appending the just-polled task to the FIFO. Other residents
keep their places. If the rank has space or the claim fails, retain
the runnable locally. Completion or suspension leaves a vacancy for
normal admission and never displaces a peer.

### Long pressure and turn budget

Start with an 8 ms period, zero smoothed depth and a sample due.
If the countdown was zero at dispatch, sample at the end of that
Long turn before charging it. Only a sample resets the countdown
to 1 ms. Subtract each Long turn's service from the countdown,
saturating at zero. Keep accumulated rotation service across changes
in period.

Each Fresh or Short turn on this worker marks the next three Long
samples as competing. Further foreground turns refresh that count.
Track nonoverlapping windows of 32 individual Long poll charges.
Use the latest complete window until the next one closes. Mark it
variable if the largest charge is at least twice the smallest.
Before the first complete window, treat costs as uniform.

At each sample, count only the global Long waiting FIFO. Use integer
division in nanoseconds and round down unless marked otherwise.

```text
waiting = ceil(global_long / workers)
depth = waiting + floor(max(previous_depth - waiting, 0) / 2)
divisor = 1 + ceil(depth / 4)
if competing and not variable:
    divisor = 1 + 8 * depth
period = max(16 µs, 8 ms / divisor)
```

Resolve rotation before the next dispatch. If accumulated Long service
reaches or exceeds the period, end the current turn immediately,
reset the counter and check for exchange once as described above.
Do not grant another poll on the expired period. A new dispatch
therefore starts with `accumulated < period`.

At dispatch, snapshot the rotation budget using saturating subtraction,
`remaining = period.saturating_sub(accumulated)`. A zero remainder
requires the rotation check before polling. With positive remaining
service, run the first poll. A zero sample countdown permits only
that poll, then the worker samples pressure at turn end.

For a self-wake with a positive countdown, apply the following limits
to the entire turn. Use the values at dispatch and include the first
poll in both `turn_service` and `polls` before deciding to repoll.

```text
time_limit = min(period / 4, 125 µs, remaining, countdown)
cost = clamp(estimate, ceil(first_poll / 2), first_poll + first_poll / 4)
poll_limit = clamp(ceil(time_limit / cost), 1, 16)
repoll = turn_service < time_limit and polls < poll_limit
```

For example, if 10 µs remain and the first poll costs 10 µs or more,
the turn ends after that poll even if the task wakes itself. A poll
can overshoot the time limit. With no estimate, use the first poll's
charge as the cost. Initialize the estimate with the first Long
turn's mean poll cost. After each subsequent Long turn, use seven
eighths of the old estimate and one eighth of the new mean. Parking
resets the estimate, pressure samples, poll window and period.

### Observing the controller

`Executor::tuning()` reports the learned Short allowance before the
per-poll pressure cap. Distinguish per-task Long residency from
worker-local rotation with `LongScheduling`. Exchange pools return
one snapshot per worker, in worker index order. Report the current
Long period and smoothed FIFO depth, the Fresh and Short waiting
estimates and the turn budgets implied by that sample. A Long turn
with a sample due allows only one poll. A later first yield may see
different queues, and poll cost further limits Long repolls.

Publish at worker service sample boundaries and on Long pressure
updates. Reset to idle estimates when parking. Each worker reports
independently. The observations need not describe a single instant.

### Ownership and notification

Require `F: Future + Send + 'static` for every submission and
`F::Output: Send + 'static` for joinable jobs. Pin the future before
its first poll and keep it at the same address through suspension,
worker migration, stealing and cancellation until it is dropped in
place. Queue transfers move only a handle to the pinned storage.

Exactly one queue packet or running worker owns poll access to a
runnable task. Polling and destruction of the future are mutually
exclusive. A suspended task is rooted in a sharded registry until
retirement or shutdown. An idle wake takes resume metadata before
publishing the unique ready packet. A claim acquires the poll token.
Closing a running task delegates its cleanup to the owner. Closing
idle or queued work excludes subsequent claims.

A borrowed waker may be used on scoped threads during one poll.
Borrowed callbacks set a shared flag. A clone owns an Arc to the task
and never borrows the stack. During a poll a thread-local
identity token also recognizes owned self-wakes on that worker. The
packet keeps the address live. Restore the token even on unwind.
A pending owner can requeue once. Completion discards local signals.
External wakes retain release ordering even when already notified.

Each join allocation has one driver and one reader. One AtomicU8
tracks the payload and both owners. OPEN and WAITING permit a claim.
REGISTERING and COMPLETING protect the shared payload. Never invoke
user callbacks or destructors while holding either state. Clone the
incoming waker before claiming the slot. Move a displaced waker out
of the slot and release the claim before invoking or dropping it.

For an attached reader, the driver prepares the result and publishes
READY on release before invoking the waiter. The reader can release
into DETACHED even during completion without touching the payload.
If the driver observes DETACHED, it can discard the output without
publishing READY. The second logical owner to release clears the slot
after acquiring the peer's final access. The Arc allocation may outlive
both owners through a retained waker. Direct detached work has no join
state or completion waiter.

Workers register a bit before their final full search. A global
reservation, idle scan, registration and final empty check use
sequential consistency. Other publications retain a release update
even for empty idle words. Reserve distinct sleepers by clearing
their bits before unparking. Shutdown wakes all. An exhausted queue
ticket space returns the packet for overflow handling.

### Validation

Run `cargo test -p frun-runtime` and
`cargo bench -p frun-runtime --bench executor`.
The [fixed-work benchmark](../crates/runtime/benches/executor.rs) reports
submission and completion time from the same start. Check each case
independently. Detached cases end when all stores are observed. Joined
cases read each handle. The yield and self-wake cases count the initial
poll and the final poll in the total per job.

Cover the following invariants with focused tests.

- Verify that `Executor::adaptive(0)` returns an error of kind
  `io::ErrorKind::InvalidInput` and a one-worker pool can run a job.
- Race submission with shutdown. Verify that rejected work is never
  polled and is dropped once. Check cancellation before the first poll
  and during suspension. A panic or cancellation must resolve a
  retained join with `Err(JoinError)` exactly once. Check that a worker
  can execute another job after a task panics. Drop two and three pools
  cyclically from active polls and verify that every drop returns.
- Record the address of a `!Unpin` future at its first poll. Check it
  on subsequent polls and in `Drop` after handoff to another worker,
  including cancellation while suspended.
- On one worker, queue a background child and a global submission
  alongside a recursive chain of foreground children. Verify that
  both run at their probe opportunities while the chain continues.
- With no Fresh backlog and a 5 ms allowance, check that self-wakes
  just below, at and just above 500 µs continue the Fresh turn. End
  the turn at 1.25 ms. Separately check demotion at equality with
  the live allowance under queue pressure.
- Accumulate a Long period across multiple residents. At expiry,
  check successful replacement, a partial rank, a failed claim,
  completion and suspension. In every case the next period starts
  at zero. Only a successful exchange sends the running task back
  to the FIFO. Check that service at or above the period leaves
  zero remaining time and permits no immediate repoll.
- Check Short scaling across groups of eight, including a sampled cap
  below 80 µs. Import debt into an empty rank and a rank with no
  eligible resident. Check immediate dispatch and the clock jump.
  Test Long sampling at the 32nd poll, the twofold cost threshold
  and the end of the third competing sample.
- With all classes runnable and fixed costs of `(1, 1, 4)`, check that
  service approaches 40% Fresh, 40% Short and 20% Long. Repeat with
  `(1, 2, 9)` for 60%, 30% and 10%. Check that fallback work leaves
  the corresponding debt unchanged. Verify deadline renewal at
  equality and preservation of the remaining request on transfer.

Run Loom with
`RUSTFLAGS="--cfg frun_loom" cargo test -p frun-runtime --release --lib`.
Model waiter replacement and detachment racing with completion, both
orders of last-owner release, and concurrent wakes racing with a
pending poll. Check that the payload is destroyed once, a displaced
waker cannot receive a later notification and coalesced wakes of a
pending task leave one runnable packet. Race publication with idle
registration and the final empty check, both with and without a global
queue ticket. A lone worker must find the work or receive a wake
before it can stay parked.

Run the corresponding focused tests under
`cargo +nightly miri test -p frun-runtime --lib`
with multiple seeds, strict provenance and Tree Borrows. Exercise
the actual pinned storage, erased join owners, waker replacement,
coalescing and parking handoffs. Use native stress tests for repeated
publication and shutdown while workers enter and leave sleep.

Test the portable clock on every platform. On Linux x86-64, exercise
counter qualification, conversion and rejection of discontinuities.
On AArch64, test `--cfg frun_el0` only where both userspace counter
reads are permitted. Check conversion and invalid rates. For each
counter, verify that a failed measurement falls back to `Instant`
for subsequent polls without repeating the measured poll.

Evaluate scheduling policy separately from fixed-work throughput.
Run the [adaptive replay](../crates/runtime/benches/adaptive/README.md)
with `cargo bench -p frun-runtime --features trace --bench adaptive`.
Following [RFC 0001](0001-project-direction.md) and
[RFC 0005](0005-scheduler-evaluation.md), replay the same open-loop
arrivals on the live executor across repeated release runs. Use a
common observation interval for all classes, including drain. Record
the revision, hardware, toolchain, build flags, worker count, workload,
offered and accepted counts, completions, CPU use and memory use.

| Workload | Measurements |
| --- | --- |
| Inject Fresh bursts during sustained Long service, both evenly distributed and concentrated on one worker. | Report p50 and p99 from intended arrival to first poll, including submission delay. Compare with the same bursts on an idle pool. |
| Keep all three classes runnable with more Long tasks than rank slots. | Report each class's share of total charged poll time and longest gap without service while runnable. Also report the longest ready-to-poll delay for an individual Long task, including time in the FIFO. |
| Abruptly change the Short service-time distribution at a fixed arrival rate. | Measure time for the learned allowance to settle after the change. State the target range and required time in range before the run. Report the fraction of tasks entering Short that demote to Long in each phase. |
| Wake suspended tasks from another thread with workers idle and under load. | Report p50 and p99 from the first wake in each coalesced group to the next poll, and resumed tasks per second. |

## Drawbacks

One blocking poll can delay all work on its worker. Local depth and
service estimates can lag. Favoring foreground response can increase
background gaps. A preempted join participant can delay the peer in a
short critical section. The compact join layout increased the cost of
immediately dropping a newly allocated handle in the measured burst.
Use direct detached submission when a result is unnecessary.

## Rationale and alternatives

The executor retains policy controls for focused tests.
A uniform FIFO delays cheap arrivals. Replacing a different resident
can repeatedly displace work before it receives service. Reserving a
fixed Short allowance on admission prevents existing jobs from reacting
to changing pressure. Suppressing notifications across polls risks
losing a wake. None of these is required by the adaptive constructor.

## Prior art

[RFC 0004](0004-work-stealing-queues.md) defines queue ownership and
[RFC 0005](0005-scheduler-evaluation.md) describes scheduler evaluation.
This design extends those mechanisms to live futures and task wakeups.

## Unresolved questions

How should foreground latency and maximum background gaps be traded
under sustained mixed load? Does the smaller join allocation affect
remote frees similarly on other allocators and processors?

## Future possibilities

Evaluate scheduler settings on additional machines before stabilizing
the API. Reactor integration and blocking pools remain separate work.
