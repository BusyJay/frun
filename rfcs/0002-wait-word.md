# WaitWord for Threads and Futures

- Feature Name: `wait_word`
- Start Date: 2026-12-12
- RFC PR: Not opened
- Tracking Issue: Not opened

## Summary

Introduce `WaitWord`, a process-local 32-bit atomic value with a dedicated
inline queue shared by threads and futures. Each wait supplies its own
intrusive list node. A futex-based mutex on Linux or a pthread mutex on
other Unix targets protects the queue. frun manages the queue and its
waiters without heap allocation, even on first contention. Platform
primitives and executor callbacks may allocate internally.

## Motivation

A thread and a future may wait for the same state change. A single queue
lets the producer notify either kind of waiter without knowing which kind
is present. Keeping the queue and its nodes in existing storage avoids a
global address lookup, a pool dependency, and a separate allocation
for the first waiter.

## Guide-level explanation

Import `frun::sync::{Wait, WaitWord}`. Libraries that only need
synchronization can depend on `frun-sync` directly and import
`frun_sync::{Wait, WaitWord}`.

Consider a one-shot readiness flag shared by an async task and an
external thread. Both wait on the same `WaitWord`, initially zero. The
producer publishes the result by setting the word to one and waking all
registered waiters. The following sketches show the three participants.
Each holds a `Pin<&WaitWord>` obtained from the same pinned owner.

```rust,ignore
// Async consumer
while ready.atomic().load(Acquire) == 0 {
    ready.wait(0).await;
}

// Blocking consumer on a separate thread
while ready.atomic().load(Acquire) == 0 {
    ready.wait_blocking(0);
}

// Producer
ready.atomic().store(1, Release);
ready.wake_all();
```

The blocking call provides a node in its stack frame. The asynchronous
operation embeds a node in its future, so two pending operations in one
task can register independently. Callers do not supply raw pointers.
Notification tells a waiter to recheck the condition. A higher-level
primitive may define a stronger resource handoff protocol.

## Reference-level explanation

### Word and notification semantics

Each `WaitWord` owns an `AtomicU32` and one queue. `WaitWord::new` is a
const constructor. Pin the word before waiting or notifying, using
`pin!` for stack storage or `Arc::pin` for shared ownership. The native
mutex can then initialize in place on first use. Both forms of wait
take an expected value. A blocking caller checks it when entering the
wait. An async caller checks it when polled. A mismatch lets the caller
proceed without joining the queue. Before linking a node, recheck the
value under the queue mutex to close the race with notification.

`wake_one` returns whether it selected a waiter of either kind.
`wake_all` selects all waiters registered at the time of selection.
Notifications leave the word unchanged and do not accumulate permits.
Updating the word alone does not notify existing waiters. A caller
publishing data must use appropriate atomic ordering, as in the release
store and acquire loads above.

Waits may return spuriously. Always recheck the predicate. A value that
changes and returns to the expected value before registration can go
undetected. Use a higher-level protocol when every transition matters.

### Storage and allocation

Use an intrusive doubly linked list. The object owns the queue endpoints
and synchronization for queue access. Each waiter owns its previous and
next links, registration state, and wake target. A known node can be
removed in constant time, including when a pending future is dropped.

frun's `WaitWord` code must use existing storage throughout construction,
registration, re-polling, removal, notification and teardown. This covers
the inline lock storage, the first waiter and any wake batching. Queue
operations must never require a pool, a boxed node or a growable list of
wake targets.

This guarantee covers only storage managed by frun's `WaitWord` code.
An inline `pthread_mutex_t` may still refer to resources allocated by
the pthread implementation. Thread parking routines and `Waker`
callbacks may also allocate internally.

### Queue protection

Each queue has its own inline native mutex. Its state is separate from
the user-visible word. Acquiring it must work without an executor or
another `WaitWord`, including during cancellation in `Drop`.

- **Linux** (`target_os = "linux"`). Use a private futex-based mutex
  with a dedicated, aligned 32-bit atomic lock state. Successful locking
  requires acquire ordering. Keep uncontended operations in user space.
  On contention, wait with
  `FUTEX_WAIT_PRIVATE` and retry acquisition after a wake, a value
  mismatch or an interruption. Unlock with release ordering and use
  `FUTEX_WAKE_PRIVATE` when sleepers may need to make progress. A wake
  alone does not grant ownership.
- **Other Unix targets** (`all(unix, not(target_os = "linux"))`). Use
  an inline, process-private `pthread_mutex_t`. Initialize it once at
  its final address before sharing it. Keep that address stable until
  destruction, including while the queue is empty. Pinning the waiter
  alone cannot ensure this. A failed initialization must leave no usable
  mutex. Destroy a successfully initialized mutex only once, unlocked
  and after all users have finished.

Keep both backends behind the same internal interface. Other targets
use a standard library thread mutex as a fallback. The Linux queue
mutex goes directly to the contended path after a failed fast acquisition.

Hold the mutex only for the final condition check and updates to the
queue and waiter state. Release it before sleeping on the condition,
returning from poll, invoking callbacks or scheduling work. A worker
can block acquiring this internal mutex, so progress inside the critical
section must never depend on running another task.

### Registration, wakeup and cancellation

The blocking path samples a per-word backoff hint before registration.
That decision sets the initial signal state and stays fixed for this wait.
After registration, a spinning waiter checks its private signal before
each batch of processor hints (`std::hint::spin_loop`). Start with one
hint and double the batch up to a fixed cap. Stop when the total budget
is spent. On Linux x86-64, cap batches at two hints and the total at
256. Other targets keep one hint per check and a budget of 128 until
measured. Neither path yields the OS thread. Three misses suppress
spinning until the byte counter wraps. A successful probe
resets the counter. Concurrent attempts may overwrite each other's hints.
Only the signal and queue protocol determine when a waiter can return.

This tuning is independent of the queue mutex. A sleeper waits on its
private futex on Linux and uses the thread park token elsewhere. The
notifier publishes completion only after its last access to the signal,
including any wake syscall. The waiter observes completion with acquire
ordering before reusing its stack.

For broadcast, detach the current list into a ring with a pinned stack
sentinel under the same lock. Cancellation can still unlink a node from
the ring. Drain the remaining nodes even if a waker unwinds, before the
sentinel leaves scope. New registrations join the original queue.

A broadcast takes a snapshot under the queue lock. Here C registers
after the snapshot, while B cancels before the drain selects it.

```text
                         Live queue      Detached broadcast
Before wake_all          [A]--[B]        -
Detach under lock        empty           [S]--[A]--[B]--(S)
Register C               [C]             [S]--[A]--[B]--(S)
Cancel B                 [C]             [S]--[A]-------(S)
Select A                 [C]             [S]------------(S)
```

Both ends marked S are the same pinned sentinel. The notifier can now
wake A outside the lock. C remains eligible for a later notification.

- Serialize the final condition check and insertion with waiter selection.
  If the value still differs when registration races with a notification,
  the waiter must see the mismatch or be eligible for selection. Preserve
  a wake that arrives after registration but before the thread sleeps or
  the future returns `Pending`.
- Link a future's node only after it is pinned. Keep its address stable
  through removal. Update the stored waker on subsequent polls to target
  the latest context. Never block a worker waiting for the condition.
- Serialize selection and cancellation so only one removes the node.
  Before its storage can be reused, all access through queue pointers
  must have ended. This includes stack unwinding and cancellation after
  selection. A handoff primitive must also account for a selected waiter
  that drops before taking the resource.
- For asynchronous notification, take ownership of the waker and unlink
  the node under queue protection. Release that protection before calling
  the waker. Clone and drop wakers outside the critical section as well.
  A wake can immediately cause the future to be polled or destroyed.
- A thread may return as soon as it observes a signal. A backend using a
  stack-resident signal must prove the notifier has finished accessing it
  before the stack frame goes away. Unlinking alone is insufficient.

An implementation proposal must document pointer validity, aliasing,
pinning, memory ordering, and cleanup on every exit path. Queue protection
must work independently of the synchronization primitives built on it.

### Validation

Verify that frun's queue and waiter management code makes no heap
allocations during construction, first use, first contention, repeated
use or teardown. Use pre-existing threads and allocation-free test
wakers. Report observed platform and executor allocations separately
where attribution is possible. Record any limits of the measurement.

Force contention on the queue mutex itself as well as on the resource
being awaited. Exercise blocking, asynchronous and mixed waits. Test
mismatches, early wakes and both wake operations with empty and mixed
queues. Include waker replacement, reentrant wakeup, simultaneous waits
in one task, and cancellation racing with notification. Model the
registration and removal races and run pointer-manipulation tests under
Miri.

Measure object and future sizes, throughput, CPU use and p50/p99 wake
latency under sparse contention, a single hot queue and many independent
queues. Follow the repeatability requirements in [RFC 0001](0001-project-direction.md).

Test the native paths on Linux and at least one other Unix target.
Exercise interrupted futex waits and unlocks racing with sleep. For
pthread mutexes, verify in-place initialization, failure cleanup and
destruction.

## Drawbacks

Every object pays for queue storage even when uncontended. A preempted
mutex holder can delay workers accessing that queue. Pending futures grow
with each embedded node. Intrusive links require a safety argument that
covers concurrent removal and destruction. On pthread targets, the
native mutex also constrains the size and mobility of its owner.

## Rationale and alternatives

A global parking lot reduces per-object storage but shares buckets across
unrelated objects. Lazy queue allocation and pooled nodes introduce a
potential allocation on a cold path. A singly linked list saves one link
per waiter but may require a scan to cancel a known waiter.

A pure spin lock keeps consuming CPU when the holder is descheduled.
A native thread mutex allows the OS to suspend contenders and keeps
queue protection available during synchronous cancellation in `Drop`.

Linux futexes allow a four-byte lock state and control over the spin
policy. In the short queue benchmark on `swallow` (x86-64, glibc 2.44),
`pthread_mutex_t` occupied 40 bytes. Throughput varied with contention
and CPU placement. The compact layout motivates the Linux choice.
On other Unix targets, pthreads provide a common interface without
maintaining a separate lock algorithm for each kernel.

## Prior art

- [Crossbeam Backoff](https://docs.rs/crossbeam-utils/latest/crossbeam_utils/struct.Backoff.html)
  uses processor hints in increasing batches for contended retries. A
  private signal favors frequent checks, so WaitWord keeps batches
  small and adapts the decision to spin across waits.
- [Linux futexes](https://man7.org/linux/man-pages/man2/futex.2.html)
  provide the compare-and-block operation for the Linux queue mutex.
- [POSIX mutex initialization and destruction](https://man7.org/linux/man-pages/man3/pthread_mutex_destroy.3p.html)
  describe the lifetime rules for the other Unix backend.
- [bRPC Butex](https://github.com/apache/brpc/blob/master/src/bthread/butex.cpp)
  keeps a dedicated queue for pthreads and bthreads. It pools the Butex
  itself. Here the owning object provides that storage inline.
- [bRPC FastPthreadMutex](https://github.com/apache/brpc/blob/master/src/bthread/mutex.cpp#L1014-L1086)
  protects the Butex queue. Its fast backend uses atomic acquisition
  and a private futex for contended thread waits.
- [WebKit ParkingLot](https://webkit.org/blog/6161/locking-in-webkit/)
  illustrates how to serialize validation and registration using shared
  address-keyed queues.
- [Rust pinning](https://doc.rust-lang.org/std/pin/index.html#an-intrusive-doubly-linked-list)
  describes the lifetime and destruction guarantees for intrusive nodes.

## Unresolved questions

- Should waiter selection order become a public fairness guarantee?
- How should the blocking spin budget adapt to oversubscribed hosts?

## Future possibilities

Mutexes, semaphores and condition variables can build on this queue.
Moving waiters between queues would require a separate cancellation and
lifetime protocol.
