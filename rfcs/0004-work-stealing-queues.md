# Ready queues for work stealing

- Feature Name: `work_stealing_queues`
- Start Date: 2026-12-12
- RFC PR: [#3](https://github.com/BusyJay/frun/pull/3)
- Tracking Issue: Not opened

## Summary

Use one bounded deque per worker and one shared, growable FIFO for
injection. A worker pops locally, refills from the global queue on a
miss, then tries peers. The queues transfer ownership of ready handles.
The scheduler chooses where to enqueue a handle and when to park a
worker. The executor needs exclusive poll permission from task state
before it can run a selected task.

## Motivation

A worker often wakes a task that can run on the same thread. Running
recent work first keeps that path short and leaves older work available
to peers. An external producer needs somewhere to send work even when
all local deques are full. A worker coming off an empty deque should be
able to share the cost of one global claim across several tasks.

These requirements meet at a transfer. A worker must know how much
storage it can write, who owns each task during the move, and which end
becomes visible to a thief. The same rules must work for a one-slot
destination, a paused producer and a thief still reading a previous batch.

## Guide-level explanation

As defined in [RFC 0003](0003-workspace-architecture.md), the
[queue module](../crates/runtime/src/scheduler/queue.rs) is private to
the scheduler in `frun-runtime`. The operations below are internal.
Give each worker a `LocalQueue<T>`, share its cloneable `Stealer<T>`
with peers and borrow the same `GlobalQueue<T>` from every
`WorkerQueues<'_, T>`.
The peer slice may include the worker's own stealer.

| Operation | Effect |
| --- | --- |
| `try_push(x)` | Put x at the owner's end. The next local pop gets x if it remains available. |
| `try_push_front(x)` | Put x at the steal end. The owner reaches it after existing work. |
| `pop()` on the deque | Take the newest available item or return `None`. |
| `steal()` | Take one item from the steal end. |
| `steal_batch_and_pop(dst)` | Return the first item from the steal end and append the rest to dst. |
| `push(x)` on the global queue | Reserve a FIFO position and publish x, growing storage as needed. |

Both local pushes return `Err(Full(x))` with the original item on
rejection. A scheduler that has accepted a wake must retain that item.
It can submit it globally. A front push may fail even with space at
the owner's end. A yielding task can be stolen immediately.

### Selection and order

[`next_task`](../crates/runtime/src/scheduler/worker.rs) returns exactly one
item on success. The following example assumes no intervening operations.

| Source | Claim | Return now | Remaining deque, steal end first | Subsequent owner pops |
| --- | --- | --- | --- | --- |
| Ordinary local pushes A, B, C, D | D | D | A B C | C B A |
| Global refill | A B C D | A | D C B | B C D |
| Peer with A through H, oldest first | A B C D | A | B C D | D C B |

In the last row the victim retains E through H. The destination starts
empty for both transfers. A later local wake goes ahead of the suffix
for the owner. A front push goes ahead of it for thieves.

```rust
use crate::scheduler::{
    queue::{GlobalQueue, LocalQueue, Steal},
    worker::WorkerQueues,
};

let global = GlobalQueue::new();
let (local, peer) = LocalQueue::new(4).unwrap();
let mut worker = WorkerQueues::new(local, &global, &[], 0);
for task in ['A', 'B', 'C', 'D'] {
    global.push(task);
}
assert_eq!(worker.next_task(), Steal::Success('A'));
assert_eq!(peer.steal(), Steal::Success('D'));
worker.try_push('W').unwrap();
worker.try_push_front('Y').unwrap();
for task in ['W', 'B', 'C', 'Y'] {
    assert_eq!(worker.next_task(), Steal::Success(task));
}
assert_eq!(worker.next_task(), Steal::Empty);
```

After both local and global misses the worker starts at a pseudorandom
offset and scans the peer slice once, wrapping at the end. A self-steal
counts as empty. The first success wins. If no peer supplied a task,
any contention produces `Steal::Retry`. Otherwise the result is
`Steal::Empty`. Retry calls for another check. Empty describes the
observations made during the scan. Either result can race new work.
Parking requires a separate notification protocol and final work check.

### Direct global consumption

`GlobalQueue::new()` allocates an initial block of 4,096 slots.
`with_block_size(n)` sets the allocation unit. `producer()` borrows
the queue and keeps a permit for repeated pushes.

| Call | Empty observation | Successful claim |
| --- | --- | --- |
| `pop()` | `None` | One item |
| `pop_batch(&mut dst, limit)` | 0 | Append one range in ticket order and return its length |
| `pop_timeout(duration)` | Retry until the empty budget expires | Same as `pop` |
| `pop_batch_timeout(&mut dst, limit, duration)` | Same retry rule | Same as `pop_batch` |

A batch fits in the remaining capacity of the caller's Vec and one
block. Zero limit or zero space returns zero immediately. The queue
never waits to fill a short batch. The budget starts at the first
empty observation and is checked on empty retries. Zero duration
allows an immediate claim. Contention, block transitions and waiting
for a claimed publication can exceed the budget indefinitely.

FIFO describes reservation and claim order. Two overlapping producers
can publish in reverse order. A second consumer may finish before the
first. An empty observation means there were no unclaimed reservations
in that snapshot. Other consumers can still hold work.

## Reference-level explanation

### Ownership during transfer

Values cross threads by move. Sharing a queue across threads requires
`T: Send`. A payload can contain thread-exclusive state such as a
`Cell`. Only the writer of a free slot initializes its
`UnsafeCell<MaybeUninit<T>>`. Only a successful claimant moves the
initialized value out, after observing publication. A slot remains
protected through the final read. Cursor movement alone cannot authorize
reuse.

Let S be the destination's ordinary push budget after subtracting ready
and still-protected slots. Only the owner can consume this budget.
Concurrent thieves can extend it. The direct return needs no slot.

- On a local miss, request `min(16, S + 1)` global tickets. The actual
  count N also respects the issued range and block boundary. Keep the
  first value. For every subsequent value write at the offset equal to
  the number of tickets still to come, from N − 2 down to zero, relative
  to the old local tail. The indices wrap at most once. This gives the
  order of successive front pushes even if a thief holds the previous
  slot. The owner refreshes its overwrite bound and publishes all N − 1
  values with one release store to the tail. The local miss is essential
  because this placement assumes an empty ready interval.
- A batch steal from R ready items claims `min(ceil(R / 2), S + 1)`.
  The transfer also accepts a nonempty or full destination. Keep
  the first value and move the suffix in source order, splitting runs
  wherever either ring wraps. Publish with one release store and release
  the source reservation after all reads. A scalar steal claims one.
- If S is zero either path can still return a single item. No partial
  suffix is visible. The transfer paths use preallocated destinations
  and invoke no user code between a claim and its completion.

### Local storage and publication

The [owner](../crates/runtime/src/scheduler/queue/local.rs) is unique and requires
mutable access for operations that move values. Its `Arc` and the
stealers' clones keep the ring alive. A stealer can drain remaining work
after the owner exits. The last handle drains the ready interval. The
drain guard advances before invoking each destructor so a single panic
leaves the remaining items for cleanup.

[Cursor arithmetic](../crates/runtime/src/scheduler/queue/local/cursor.rs) uses a
64-bit word where available and a 32-bit word otherwise. Each cursor
has a physical index and a lap bit. Wrap at the requested capacity.
Equal cursors mean empty. Opposite laps at the same index mean full.
The maximum capacity is 2³¹ − 1 or 2¹⁵ − 1 respectively. Zero, larger
capacities and invalid array layouts return `CapacityError`.

The owner alone writes the tail. The low half of the head is the next
steal cursor. The high half records the admitted thief's state. The
two cursors and the admission flag each have separate cache padding.

| High half | Meaning | Oldest protected cursor |
| --- | --- | --- |
| 0 | Idle | Head |
| 1 with the decision bit set | Thief sampling the interval | Head |
| 1 | Cancelled decision, thief still admitted | Head |
| 1 + N, decision bit clear | Thief owns N slots | Head minus N |

The owner caches the oldest protected cursor with the lap bit flipped
as its exclusive write limit. At the limit it acquires the head before
reusing slots. `spare_capacity()` computes a lower bound from the same
protected interval. A successful ordinary push writes the slot and
release-stores the advanced tail.

With one spare destination slot, a thief takes two items from a full
six-slot ring. It returns A directly and writes B to the destination.
The owner can see the new head before the thief finishes reading.

```text
Slot index               0    1    2    3    4    5
Before claim            [A]  [B]  [C]  [D]  [E]  [F]
While thief reads       [A]  [B]  [C]  [D]  [E]  [F]
                         ^         ^
                         held      head
After thief releases    [ ]  [ ]  [C]  [D]  [E]  [F]
                         ^         ^
                         tail      head
```

The tail wraps to index 0. While the two slots are held, the owner
cannot overwrite either one. After observing the release, it can
write to 0 and 1 without disturbing the ready interval.

On an idle empty deque, a front push uses the ordinary path. Otherwise
the owner acquires the head, rejects a full ring or a held prefix,
and initializes the preceding slot privately. Thieves can only take
from the old interval. A release compare-and-exchange (CAS) moves the
head back, preserves any pin, clears the decision bit and publishes
the value. Success shrinks the cached write limit. On failure the
owner moves the unpublished value back out and retries with the new head.

### Resolving a local pop against theft

[Thieves](../crates/runtime/src/scheduler/queue/local/steal.rs) compete for one
admission flag. An unsuccessful contender returns Retry without touching
the cursors. The winner pins the current head with a sequentially
consistent (SC) fetch-add before sampling the tail. It must CAS the
exact deciding state to an advanced cursor with a held count before
reading any slot. The pin observes front publication and the tail load
observes ordinary pushes and batch publication.

For capacity greater than one an owner that observes work retracts the
tail by one before checking the head again. The two SC pairs prevent
the owner and thief from both overlooking the competing operation.

| Owner | Admitted thief |
| --- | --- |
| S. Store the retracted tail | P. Pin the head |
| L. Load the head | T. Load the tail |

If T observes a tail write older than S in modification order, the SC
order places P before T before S before L. L sees the pin or a later
head change. Conversely, if L misses P, T must observe S or a later
tail write. This argument compares writes even when cursor values repeat.

- If a decision could still cover the owner's slot, the owner cancels
  it by clearing the decision bit with a release read-modify-write.
  The returned head accounts for a thief that won the claim first.
  Cancellation persists across laps until that thief clears its pin.
- If the head reached the old tail, the thief took the last item.
  The owner restores the old tail and returns empty. Otherwise the owner
  can move the retracted value. A tentative tail one step behind the
  head gives an invalid distance greater than capacity. For capacity
  one this would alias a full deque, so the owner instead advances the
  head by CAS, preserving the pin and cancelling any decision.
- A thief observing zero or an invalid distance rechecks its pin.
  A front push followed by an owner pop can make the new tail equal the
  old head without an empty interval. A changed pin yields Retry.
- After a successful claim no other thief can enter, front pushes reject
  the held prefix and the owner cannot move that head. A release store
  of the advanced cursor frees the slots after the last read. An
  unsuccessful thief clears the high half with a release read-modify-write
  to preserve concurrent front pushes. Both paths release admission last.

### Global reservation and publication

The [global queue](../crates/runtime/src/scheduler/queue/global.rs) owns a linked
sequence of fixed-size blocks. Each block covers consecutive tickets
starting at its immutable base. The head and tail point to blocks.
`head_end` bounds the installed consumer block. `tail_end` is a
potentially stale producer hint. Separate padded counters track the
exclusive ends of reservations (`issued`) and claims (`claimed`).

1. A [producer](../crates/runtime/src/scheduler/queue/global/producer.rs) acquires
   the tail bound and then the pointer before reserving a ticket with
   a relaxed fetch-add. If the ticket is below the sampled bound, the
   pointer names its block. The bound rules out an older pointer.
   Installing a newer tail would have required a reservation beyond
   that block before this fetch-add. The unpublished ticket now prevents
   reclamation. A failed range check discards the sampled pointer.
2. The slow path announces and revalidates a tail pointer in a visitor
   record. It links a successor by CAS and helps move the tail as needed.
   Concurrent helpers recycle unpublished losing candidates. If the tail
   is already ahead, the writer follows predecessor links back to its
   ticket. Its outstanding publication protects this path during rollover.
3. The sole writer initializes the payload and release-stores the block's
   generation to the slot. Writers can complete independently. No block
   reference survives a call to `Producer::push`.

Ticket numbers never wrap. After `isize::MAX` successful pushes over
one queue's lifetime, a further reservation refunds the excess increment
and panics. Consumers clamp the sampled count to that limit. Each live
submission permit covers at most one unrefunded increment. The process
limits live permits to `isize::MAX`, keeping even the transient sum in
range. `push` normally borrows a thread-local permit and falls back to
a temporary producer if that permit is unavailable. The lifetime limit
matters especially on 32-bit targets. Invalid block sizes and allocation
layouts return `CapacityError`. Allocation failure follows the allocator's
policy.

### Global claims and block transitions

A [consumer](../crates/runtime/src/scheduler/queue/global/consumer.rs) samples
`claimed`, acquires `head_end`, determines the reserved extent and
acquires the head pointer. It claims a nonempty range with one relaxed
CAS on `claimed`. A loser discards the pointer and retries. A winner
can dereference it because the acquired bound excludes an older head
and installing a later head would have required a conflicting claim.
The unfinished range pins the storage.

Each claim uses a fresh `RetryBackoff` from `frun-sync`. Ordinary CAS
retries double the number of spin hints from 1 to 64 and stay at 64.
Waiting on a publisher, a block transition or a timed empty queue uses
the same counter and yields the thread after the 64-hint step. The
transition owner starts a separate counter for linking and retirement.
The queue always rechecks its own atomics. No notification or shared
wait history is required. The adaptive history in [RFC 0002](0002-wait-word.md)
remains specific to waiting on a registered signal.

| First unclaimed ticket relative to the bound | Action when work exists |
| --- | --- |
| Below | Limit the claim to the current block. |
| Equal | Claim up to one successor block and take responsibility for the transition. |
| Above | Wait for the transition owner to publish the new bound, then resample. |

The transition owner waits for the successor link, helps move the tail
and installs the new head. Before release-storing the new bound it
ensures all old publications are visible and starts retirement of the
detached block. This prevents a second transition from severing a slow
writer's backward path. Readers of the old block may still be moving
payloads when the new bound becomes visible.

For each ticket the claimant acquires the publication byte, waiting for
the matching generation before moving the value. Every owned range must
finish. Internal sinks must have sufficient capacity and cannot panic,
allocate or call user code during the transfer.

[Slot addressing](../crates/runtime/src/scheduler/queue/global/storage.rs) transposes
each complete 32-slot tile. Logical offset i maps to
`4 × (i mod 8) + floor(i / 8)` within its tile. This spreads adjacent
writers across rows. Incomplete final tiles use linear addressing.
An aligned 16-ticket range within a complete tile traverses two lanes
in logical order with the same per-slot publication checks.

A later tail proves all positions in an earlier block were reserved.
A relaxed hint updated every 64 tickets can also establish enough
reservations for a full request. Neither hint certifies publication.
When a short multi-item claim overlaps further reservations, batch
readers briefly pace attempts near the active tail for the next 256
positions. Pacing preserves the sampled extent. Losing a CAS always
requires a fresh snapshot. A failed batch CAS at the active tail uses
a fixed delay of 512 spin hints in place of exponential retry.

### Retirement and reuse

Recycling a block requires three facts. Both roots have advanced, every
claimed value has been moved, and no validated visitor can still use
the header. Exactly one participant owns the duty to finish retirement.

1. [Completion markers](../crates/runtime/src/scheduler/queue/global/retirement.rs)
   preserve the publication generation in bit zero. The upper seven
   bits encode zero for publication, 1 through 126 for a completed run
   or 127 for a destruction request. The range owner writes continuation
   lengths first for long ranges, then exchanges the first marker with
   acquire-release ordering after the final move. That exchange can
   immediately allow another thread to reclaim the block.
2. Starting at a known boundary, the retiring reader acquires lengths
   and skips completed runs. A cached prefix can skip groups of 16
   completed singletons. At the first unfinished range the reader
   checks outstanding publications through the end of the block before
   requesting destruction. The scan CAS either observes completion or
   passes the duty to that range's owner. An owner acquiring the request
   resumes at its exclusive end. A successful handoff ends the previous
   scanner's access.
3. The final scanner checks [visitor records](../crates/runtime/src/scheduler/queue/global/visitors.rs).
   A slow writer registers a candidate, fences and reloads the root.
   Only a matching, freshly loaded pointer may be dereferenced, including
   when an address repeats. SC registration, validation, removal and
   scanning ensure a validated visit is seen or has already cleared.
   The scanner tags a matching record using the aligned pointer's low
   bit and stops. Clearing the tagged record resumes the scan at the
   next record using the reclaimer's pointer. Records live until queue
   destruction.
4. With no visitors left, free the header and return the array to a
   per-queue cache with two entries. Free any excess. A fresh header
   flips the generation relative to the array's previous publication
   bits. Complete retirement ensures all slots agree on that bit.
   An unlinked losing candidate has never changed any of them. New
   publications clear stale length and destruction bits.
5. Exclusive queue destruction drains iteratively. A guard continues
   after a single panicking payload destructor and frees the last block.
   The cache and visitor lists then release their own allocations.

### Validation

The [local tests](../crates/runtime/src/scheduler/queue/local/tests.rs) compare mixed
operations with reference deques and hold reservations across wraps.
The [global tests](../crates/runtime/src/scheduler/queue/global/tests.rs) exercise
publication holes, boundaries, long runs, reuse, ticket exhaustion and
destructor unwind. [Worker tests](../crates/runtime/src/scheduler/worker/tests.rs)
check strict priority, both suffix orders and exact delivery under theft.

Run the [workspace checks](../CONTRIBUTING.md#workspace-checks), including the
narrow cursor configuration and Miri. The [local](../crates/runtime/src/scheduler/queue/local/model.rs)
and [global](../crates/runtime/src/scheduler/queue/global/model.rs) Loom models cover
small interleavings. Loom 0.7 models the SC cursor pairs with additional
SC fences. It uses smaller groups and fewer visitor shards, and leaves
permit registration outside the model. Native stress tests exercise the
actual atomic operations.

Use the [queue benchmarks](../CONTRIBUTING.md#comparing-queue-changes) to
compare owner operations, global claims, worker refills and peer steals
on the same hardware. They measure queue throughput with word-sized
tasks. End-to-end wake latency also depends on scheduling and execution.

## Drawbacks

Continuous local arrivals can starve older local tasks and global
submissions. A paused thief can delay other thieves and slot reuse.
Bursts can increase global memory consumption without a fixed bound.
A stopped producer can strand a claimant, and a delayed transition
owner can stall subsequent consumers. There is no unconditional
lock-free progress or execution latency guarantee.

## Rationale and alternatives

A bounded local array permits an exact write budget and avoids resizing
during theft. Shared block growth accommodates bursts without a second
overflow path. Reserving a range before reading its payloads gives the
consumer sole ownership and makes the cost of stalled publication
explicit. Direct placement of a global suffix preserves owner order
with one publication. Appending a peer suffix retains the victim's
relative order between the two ends.

## Prior art

Crossbeam's [deque](https://github.com/crossbeam-rs/crossbeam/blob/58a39b3e30e02871ac32a0f66969a9af8b2cf8d4/crossbeam-deque/src/deque.rs)
separates the owner and stealer handles. Its [SegQueue](https://github.com/crossbeam-rs/crossbeam/blob/2920c984290229ab4e0ca0452ef09e48a82063f3/crossbeam-queue/src/seg_queue.rs)
provides the precedent for passing reclamation to an unfinished reader.
Tokio's [local queue](https://github.com/tokio-rs/tokio/blob/33148bdf2273618f39f051b86594318b86b8965d/tokio/src/runtime/scheduler/multi_thread/queue.rs#L28-L71)
also accounts for slots held by in-flight steals.

## Unresolved questions

The queue contracts are specified here. The scheduler still needs to
define admission, wake coalescing, fairness, shutdown and parking.

## Future possibilities

Use end-to-end workload traces to evaluate fairness and refill size.
Extending the lifetime ticket range on narrow targets would require
a separate proof that rollover cannot make stale observations valid.
