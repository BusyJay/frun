# Schedule cooperative futures in three service classes

- Feature Name: `three_class_executor`
- Start Date: 2026-12-19
- RFC PR: [#7](https://github.com/BusyJay/frun/pull/7)
- Tracking Issue: Not opened

## Summary

Expose an opt-in work-stealing executor for standard Rust futures.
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

Enable `experimental` on `frun`. Keep the pool alive while using its
cloneable, non-owning spawner. Call `spawn` for a joinable job,
`spawn_detached` for a job without a result or `spawn_long` to bypass
initial classification. Foreground and background hints can place a
child at either end of the worker's deque. They fall back to ordinary
submission off-pool or when the local queue cannot accept the job.

A future may await a join or voluntarily call `yield_now().await`.
A yield requests another opportunity to run. It does not promise that
a peer runs first. A poll cannot be preempted. Dropping a join leaves
the job running. A panic or cancellation resolves a retained join with
`JoinError`. Dropping the pool closes admission, wakes sleepers and
cancels unfinished work. Dropping it on a worker avoids joining the
worker or blocking on a sibling. The [README example](../README.md)
shows how to submit and observe work.

## Reference-level explanation

### Admission and service

Ordinary jobs begin in the Fresh injector. A worker claims up to 16
packets, takes the first and makes the suffix stealable. After a miss
it can steal from peers. Fresh gets one turn. A self-wake can continue
the turn within the limits below. An actual suspension ends it. Every
remaining job resumes in Short or Long. A first poll that finishes can
avoid allocating a shared task unless its waker was cloned.

The following are initial settings of the adaptive constructor.
They guide scheduling without guaranteeing a latency bound.

| Class | Policy |
| --- | --- |
| Fresh | At the first yield, estimate depth from the local queue and this worker's share of the global queue. At depth zero or one allow up to 1.25 ms. Otherwise cap the turn by a 180 µs window divided by depth, with a 1 µs floor. |
| Short | Use a live allowance for cumulative poll service and a separate turn limit starting at 500 µs. Revisit both under pressure. Exchange the running continuation when the rank is full and a replacement is available. |
| Long | Maintain an independent rank and rotate the running continuation at service boundaries. Permit up to 16 consecutive polls within the remaining time budget. Long stays Long after suspension. |

Charge each poll at least one nanosecond including the final poll.
Use elapsed time around the poll, excluding waiting and scheduling.
A checked Linux x86-64 counter can accelerate measurement. Portable
timing uses Instant. An AArch64 virtual counter requires explicit
`frun_el0` opt-in on hosts supporting userspace counter access.

### Feedback and rotation

Each worker selects between Short plus Fresh and Long by service debt.
A second balance selects Fresh or Short. Charge the preferred side when
it runs and serve the other when it is the only available work. Sample
every 2 ms of worker service. Under pressure Fresh can receive twice
Short's share. Heavy pending demand increases the cost charged to Long
from four to nine. A quiet foreground can lower it to two.

Short starts at 5 ms. Use the 95th percentile of completed lifetimes
plus 25% headroom after 256 observations. Bound the learned allowance
to 8 µs through 5 ms. Service milestones from jobs still running
guard against premature reductions. Recheck the current estimate
after each Short or Fresh poll. Stealing and sleeping preserve the
task's cumulative service. The pressure cap divides 20 ms by the
combined Fresh and Short backlog per worker, subject to a floor derived
from the last poll and the configured minimum. A lower learned grant
still applies. Service beyond the live allowance moves a pending task
to Long with fresh virtual keys.

At the first Short yield, scale the turn by queue depth. When Fresh
is empty a floor of up to 80 µs amortizes dispatch. A worker that spent
at least an eighth of its previous sample on Fresh with eight or more
waiting continuations also caps the next Short turns to 1 ms divided
by Short depth, with a 12 µs floor.

Each worker admits up to eight Short and four Long continuations.
Within a class use equal-weight earliest eligible virtual deadline
first. Virtual time advances by service per resident. The default
request is 8 µs. Transfer relative credit or debt with a 250 µs bound.
Keep at most one stealable offer per rank and account for its origin
on return. When an exchange is due, claim a replacement first, then
send the just-polled runnable to the waiting FIFO. A peer already
admitted to the rank keeps its place. Short checks every turn.

Sample Long pressure every millisecond of Long service. Depth increases
apply immediately and decreases decay halfway. Divide the 8 ms rotation
cap by one plus the number of groups of four waiting per worker.
For three samples after foreground service, use one plus eight times
the depth unless the 32-poll window detects substantial variability.
The rotation period has a 16 µs floor. Bound a Long turn by a quarter
period, 125 µs, the remaining period and the next sample. Estimate its
poll count from the first poll and a worker-local smoothed Long cost.
Stop at either bound. These limits can overshoot by one poll.

### Ownership and notification

Exactly one queue packet or running worker owns poll access. A new
future lives in its packet. A suspended task is rooted in a sharded
registry until retirement or shutdown. An idle wake takes resume
metadata before publishing the unique ready packet. A claim acquires
the work cell. Closing a running task delegates its cleanup to the
owner. Closing idle or queued work excludes subsequent claims.

A borrowed waker may be used on scoped threads during one poll.
Borrowed callbacks set a shared flag. A clone owns an Arc to the task
and never borrows the stack. During a resumed poll a thread-local
identity token also recognizes owned self-wakes on that worker. The
packet keeps the address live. Restore the token even on unwind.
A pending owner can requeue once. Completion discards local signals.
External wakes retain release ordering even when already notified.

Each join allocation has one driver and one reader. One AtomicU8
tracks the payload and both owners. OPEN and WAITING permit a claim.
REGISTERING and COMPLETING protect the shared payload. Prepare the
result, release the driver into READY and then invoke the waiter.
A reader may release into DETACHED during completion without touching
the payload. Only the last owner, after acquiring the other's release,
may reconstruct the original Box. Both views preserve the pinned job's
layout and drop glue. Move user data out before callbacks. Direct
detached work has no join state or completion waiter.

Workers register a bit before their final full search. A global
reservation, idle scan, registration and final empty check use
sequential consistency. Other publications retain a release update
even for empty idle words. Reserve distinct sleepers by clearing
their bits before unparking. Shutdown wakes all. An exhausted queue
ticket space returns the packet for overflow handling.

### Validation

Run `cargo test -p frun-runtime --features experimental` and
`cargo bench -p frun-runtime --features experimental --bench executor`.
The [fixed-work benchmark](../crates/runtime/benches/executor.rs) reports
submission and completion time from the same start. Check each case
independently. Detached cases end when all stores are observed. Joined
cases read each handle. The yield and self-wake cases count the initial
poll and the final poll in the total per job.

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
