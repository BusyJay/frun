# Adaptive executor replay

Run from the workspace root on an otherwise idle host. Keep the output
of every repetition with the build command and the source revision.
The second command runs the short CI workload and checks latency,
competition windows, service charges, gaps and settling on known inputs.

```sh
cargo +stable bench -p frun-runtime --features experimental-trace --bench adaptive
cargo +stable bench -p frun-runtime --features experimental-trace --bench adaptive -- --test
```

The driver runs three repetitions in release mode on fresh
`Executor::adaptive` pools. Intended arrivals are relative to a common
monotonic epoch. Set `FRUN_REVISION` for builds from source archives.
A delayed producer catches up without shifting the
remaining schedule. Failed submissions, missing reports and unexpected
poll counts fail the run. Counts cover measured jobs. Background load
in the burst and wake cases is separate and drains before teardown.

The optional `experimental-trace` feature enables poll markers on split
workers. The worker reports the class and service charge it actually
used. Marking a poll costs a clock read and a sender clone. Sending
the result takes place outside the charge. Leave this feature off for
[fixed-work throughput](../executor.rs) comparisons.

## Workloads

- **Burst** submits 32 Fresh jobs every 2 ms for 100 bursts, first on
  one worker, then on a shared two-worker pool. Run both sizes idle
  and with eight yielding Long jobs per worker, each burning 20 µs per
  poll. All background jobs must start before the first burst. One
  worker concentrates all work. The two-worker case allows stealing
  without imposing affinity or guaranteeing an even split.
- **Wake** suspends 1,024 tasks on two workers. Wait for every Pending
  transition to finish. A foreign thread issues a pair of wakes to a
  new task every 100 µs. Measure from just before the first wake to
  the next poll, counting one resumption per pair. The second wake may
  race completion. Use the same idle and Long-loaded controls as above.
- **Mixed** starts 16 Long jobs on two workers with eight total Long
  slots. Each job runs 600 polls of 20 µs. Add 32 Fresh jobs every
  millisecond for 60 bursts, each running 16 polls of 12 µs. All jobs
  self-wake until completion. Report shares both through the last
  completion and during intervals when all three classes are runnable.
- **Step** submits a job every 500 µs to one worker for two phases of
  2,400 jobs each. A helper wakes each job after its first suspension.
  Jobs then self-wake for two 10 µs polls in phase zero and twenty in
  phase one. Sample the learned allowance every 20 arrivals. The
  predeclared settling criterion is 240–400 µs for 200 ms of consecutive
  in-range observations. Report time from the intended phase boundary
  to the start of the first qualifying interval, or `unsettled`. The
  smoke run is too short for calibration. Count demotions by arrival
  cohort, dividing jobs observed in both Short and Long by jobs observed
  in Short. A job going directly from Fresh to Long counts in neither.

## Interpretation

Burst rows report independent nearest-rank `_p50_ns` and `_p99_ns`
percentiles for three delays measured on each request.

| Field prefix | Interval |
| --- | --- |
| `arrival_to_poll` | Intended arrival through first poll, including producer delay |
| `arrival_to_submit` | Intended arrival until the producer calls `spawn_detached`, including sleep overshoot and earlier submissions in the burst |
| `submit_to_poll` | Entry to `spawn_detached` through first poll, including executor admission and queueing |

Timestamp submission immediately before the call because a worker can
poll the job before the call returns. The two components add up for
each request. Their percentiles can come from different requests.
Wake rows retain `p50_ns` and `p99_ns`. The rate is completed jobs divided
by time from the scheduled start through the last measured poll entry.
It includes scheduled gaps.

In mixed rows, `charged_ns` and `share` cover both workers through drain.
The result depends on the workload mix and how long each class remains
active. Use `contended_share` to evaluate the controller while all three
classes have work. A class is runnable if at least one job is queued
or running anywhere in the pool. `contended_elapsed_ns` sums the wall
time of all such intervals, counting overlapping workers only once.

For a poll spanning a boundary, multiply its actual charge by the
fraction of its traced duration inside these intervals. Round once per
poll to the nearest nanosecond. A zero-duration trace contributes only
to the full-run total. Divide each class's `contended_charged_ns` by
the sum of these charges across classes. With no measurable service
under contention, `contended_share` is `unavailable`.

The wait and gap metrics cover the full run. `max_gap_ns` is the longest interval
with work ready in the class and no worker servicing it. A sweep merges
overlapping polls and groups identical timestamps. `max_ready_to_poll_ns`
is the longest individual wait, including FIFO time. Readiness starts
just before submission or at the previous poll's committed return.
The wait is attributed to the class of the next poll. Trace timestamps
bracket the marked part of a poll through scheduler accounting.

On Linux and macOS, `cpu_us` includes user and system time for the
whole case, including fixture setup, producers and analysis.
`process_peak_rss_bytes` is the process high-water mark through that
case. On other platforms collect CPU and memory externally. Record
any custom profiles and CPU placement alongside the printed metadata.
