# Measuring frun timers

Run each case in a fresh release process on an idle host. Keep the
compiler, worker count, allocator, registration lead and CPU affinity
fixed. Alternate build order across pairs. Compare process medians
and report the range of each tail percentile. A run with an early
completion or insufficient registration lead fails.

## Delivery

```sh
cargo bench -p frun-runtime --bench timers -- tasks 8 1000000 1600
cargo bench -p frun-runtime --bench timers -- spread 8 1000000 1600
cargo bench -p frun-runtime --bench timers -- fanout 8 1000000 1600
cargo bench -p frun-runtime --bench timers -- burst 8 1000000 1600
cargo bench -p frun-runtime --bench timers -- cancel 8 1000000
cargo bench -p frun-runtime --bench timers -- latency 8 1000
cargo bench -p frun-runtime --bench timers -- external 8 1000
```

Arguments give the case, workers, timer count and optional lead in
milliseconds. The lead starts before submission and overlaps registration.
Increase it for both builds if either fails to arm in time. RSS is in KiB
after registration on Linux. A zero indicates an unavailable sample.

| Case | Endpoint |
| --- | --- |
| tasks | One task per timer, common deadline to resumption after await |
| spread | One task per timer, individual deadlines distributed over one second |
| fanout | Up to 128 children per task, common deadline to each child's ready poll |
| burst | Common deadline to the last independent waker callback |
| cancel | Parallel drop of groups of one-hour timers, including dispatch |
| latency | Delay beyond each successive 1 ms deadline inside the pool |
| external | Delay beyond each 1 ms deadline on a thread using a timer handle |

For task and serial waits, q500, q990, q999 and q1000 give the nearest-rank
median, p99, p99.9 and maximum delay in nanoseconds. A callback and a
resumed task observe different points in delivery.

## Storage and cancellation

```sh
cargo bench -p frun-runtime --bench timer_reuse -- register 1000000
cargo bench -p frun-runtime --bench timer_reuse -- postpone 1000000
cargo bench -p frun-runtime --bench timer_reuse -- shorten 1000000
cargo bench -p frun-runtime --bench timer_reuse -- cancel 1000000
cargo bench -p frun-runtime --bench timer_reuse -- lifecycle 1000000
cargo bench -p frun-runtime --bench timer_reuse -- extend 1000000
cargo bench -p frun-runtime --bench timer_reuse -- periodic 1000
cargo bench -p frun-runtime --bench task_alloc
cargo bench -p frun-runtime --bench executor
```

The single-worker reuse benchmark counts allocations on the polling
thread. Register times first polls of preboxed sleeps. Postpone and
shorten move each pending deadline by one second and poll again.
Cancel includes freeing the boxes. Lifecycle constructs, polls, resets,
polls and drops a stack-pinned sleep. Extend repeatedly moves one
deadline by a nanosecond. Periodic waits for successive 1 ms deadlines.

Use task_alloc to count submission and first waker clone allocations.
Use executor to measure immediate jobs and self-waking tasks with
timers disabled. Check submission and completion separately.
