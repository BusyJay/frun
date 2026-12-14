# Scheduler evaluation

Run from the workspace root with stable Rust. The optional comparison
script needs Python 3.9+ and only the standard library.

```sh
cargo +stable test -p frun-runtime --bench scheduling -- --test
cargo +stable bench -p frun-runtime --bench scheduling -- --clock-check
cargo +stable bench -p frun-runtime --bench scheduling -- --case overload --repeat 5 > overload.csv
python3 crates/runtime/benches/scheduling/compare.py overload.csv
python3 crates/runtime/benches/scheduling/compare.py overload.csv --require-slo --max-reject-pct 1
```

The benchmark writes CSV to stdout and configuration to stderr. Keep
the original rows. The comparison script accepts one invocation per
file. It groups by workload and engine, checks matching configurations
and repeats, and reports the min, median and max of run-level response
p99. By default any rejection excludes a policy. The optional SLO check
applies to every class and run. Within the eligible set a policy dominates
another when it has no higher median p99 or worst rejection percentage
and no lower median goodput in every class, with at least one strict
improvement. Ties stay on the frontier. This simple rule has no noise
threshold. Inspect spread, CPU, queue growth and service gaps before
drawing conclusions. No production defaults follow from these examples.

## Workloads and controls

| Flag | Default | Meaning |
| --- | --- | --- |
| `--case` | mixed | One case from the table below or all |
| `--engine` | both | sim, native or both |
| `--clock` | auto | Native timebase, auto, system or tsc |
| `--policy` | all | One of the six policies below or all |
| `--workers` | 4 | Worker count, excluding the native submitter |
| `--duration-ms` | 100 | Open-loop arrival window |
| `--load` | 75 | Nominal percent of total worker capacity, may exceed 100 |
| `--bulk-pct` | 50 | Bulk fraction of offered service in mixed cases |
| `--short-us` | 25 | One short request's work |
| `--bulk-us` | 2000 | One bulk request's work before fork and join |
| `--slice-us` | 100 | Maximum cooperative bulk step |
| `--parts` | 16 | Children of a parallel query |
| `--limit` | 0 | Maximum concurrent requests per class, zero disables rejection |
| `--share` | 25 | Bulk service target in percent, also the lag reference |
| `--short-slo-us`, `--bulk-slo-us` | 500, 20000 | Inclusive response deadlines |
| `--repeat` | 1 | Replays per policy, rotating policy order |
| `--rounds` | calibrated | Fixed integer compute iterations per nominal µs on native workers |

Generate arrivals before execution. Accumulate a separate service budget
per class each millisecond. Spread whole arrivals evenly within the tick
and carry residual credit forward. The final partial request is omitted.
Ties put short submissions first. Keep the window long enough to generate
all requested classes. Traces exceeding two million steps are rejected.
The harness stores every step and sorts transition events after execution.
Use smaller traces when memory is constrained.

| Case | Behavior |
| --- | --- |
| mixed | Single-step short requests and sliced serial bulk queries |
| fragmented | Mixed traffic with parallel bulk queries and a final join |
| burst | Mixed arrivals coalesced into 10 ms batches |
| overload | Mixed traffic at 200% in the middle third, configured load otherwise |
| blocking, noncoop | One indivisible bulk step, sleeping or computing respectively |
| external, spawn | Short work submitted continuously or all at time zero |
| idle | One short request every 10 ms, irrespective of load |
| selfwake | Serial bulk continuations on the normal enqueue path |
| pingpong | Serial handoffs through the injector with a peer notification on native workers. The receiver can run on the same worker |
| fanout, fanin | Bulk forks, respectively without or with a final join step |
| steal | One fork at time zero. Local policies concentrate the children on one owner up to its capacity |

A fork and an explicit join each cost one nominal µs. Parallel cases
retain their fork even with `--parts 1`. Divide bulk work
evenly among children, rounding up to whole nanoseconds. Admission counts
the entire query once and releases its slot after all children and any
join. Rejected requests never enter a queue. The arrival window sets
the batch size for spawn. Steal ignores load and duration.

## Policies and execution

- `fifo` uses one shared FIFO and requeues at each poll boundary.
- `local` uses the current WorkerQueues local-first selection, global
  refill and peer stealing. A full local queue spills to its injector.
- `short-first` uses separate global FIFOs with strict short preference.
- `turns` alternates the two global FIFOs when both have work.
- `weighted` uses two global FIFOs. Each worker starts with a zero
  balance and prefers bulk when the balance is positive. For a preferred
  poll of duration t and a bulk fraction f, add f × t for short work or
  subtract (1 − f) × t for bulk. A fallback poll leaves the balance
  unchanged so unused capacity can be borrowed without accumulating debt.
- `local-weighted` applies that balance to two independent WorkerQueues.
  This isolates the effect of locality.

The two engines share queues, selection, admission and task transitions.
The simulator processes completions in worker order, submissions and
then dispatches at each timestamp. The native engine uses OS threads,
a separate submitter and a list of idle workers. Workers register before
their last work check. Publishers notify registered sleepers, with a 1 ms
retry for missed work or contention. The engine executes a fixed number
of integer operations for CPU work.
It calibrates once per case from five samples unless given `--rounds`.
Use the same recorded rounds, machine, stable toolchain, release flags,
workload and worker count for comparisons between revisions. Record
`git rev-parse HEAD`, `rustc +stable -Vv`, CPU model and limits. Repeat on
an idle machine and inspect both the baseline and the changed revision.

Steps represent synthetic polls. No public executor, Future allocation,
real Waker, I/O driver or production parking algorithm is measured.
The virtual clock assigns no cost to scheduling. Native occupancy includes
OS descheduling. Blocking steps consume a worker even in simulation.
Use the separate queue benchmarks to study raw transfer costs.

## Native timing

Run `--clock-check` on the benchmark machine. It reports the median cost
per read across nine batches of one million reads, including loop overhead.
A separate pass counts equal readings and reports the smallest observed
positive difference in nanoseconds. This is a sampling diagnostic. Read
cost, clock granularity and measurement accuracy are distinct.

The submitter starts the shared clock after all workers have registered
as idle. The first submission wakes a worker through the normal idle list.
Even in a solo replay, the engine waits for the last request to finish or
be rejected before waking all remaining sleepers for shutdown. This keeps
pool startup and shutdown broadcasts out of the slowdown baseline.

On x86-64 Linux
and Windows, `auto` prefers invariant TSC. `--clock tsc` requires it
and fails on unsupported hosts. `--clock system` skips TSC detection.
The simulator always uses virtual time.

Before replay, check CPUID for TSC, RDTSCP and invariant rate, and
check user access on Linux. Calibrate once against Instant using five
10 ms sleeps. At least four rates must be within 0.1% of their median.
Check 32 round trips with another thread. Auto falls back to the system
clock if any check fails. The ordered read uses RDTSCP followed by LFENCE.
The counter measures elapsed time, not CPU cycles consumed by the task.

Startup samples cannot prove synchronization on every CPU. After a
replay, check raw ticks before rounding to nanoseconds. Reject backwards
handoffs, overlapping polls on one worker and any join marked ready before
the last child finished. Check the submission end against its adjacent
clock reads and the replay endpoint used for the drift check. Submission
cannot end before any initial ready timestamp or the last scheduled
arrival, even when that arrival was rejected. Workers may finish or
publish continuations after submission ends.

Also reject elapsed time outside the reference bracket by more than
0.2% plus 5 µs. Rerun with `--clock system` if validation fails. Never
switch the timebase inside a run. The clock check includes Instant for
comparison when a different timebase is selected.

On macOS the hot
path reads [Mach absolute time](https://developer.apple.com/library/archive/qa/qa1398/_index.html).
Both Mach and TSC keep the worker balance in native ticks. Only arrival
pacing, validation and reporting need conversion. The portable system
clock uses [Instant](https://doc.rust-lang.org/std/time/struct.Instant.html).

Admission precedes the first ready timestamp. Consecutive observations
may have the same value, even across a self-wake. The CSV identifies
the `clock` and counts `zero_polls` per class. These polls add no measured
service. If ties are frequent, increase the work per step before drawing
conclusions about timing or time-weighted scheduling.

## Reading the CSV

One row covers one class in one run. Time columns use µs. Counts and
latencies refer to logical requests except for poll and wait metrics.

- `offered = rejected + admitted`. Every admitted request must complete
  with the expected poll count and cost. `on_time` counts completions
  within the class deadline. `qps`, `goodput` and `work_us_per_s` divide
  completions, on-time completions and nominal work by the same elapsed
  time including drain. Nominal work includes sleeps in blocking cases.
- `wait_*` measures step readiness to execution, including requeues.
  `response_*` measures intended arrival to final completion, including
  late submission. Percentiles use nearest rank. Small samples can make
  p99.9 equal the maximum. `slowdown_*` divides response by the median
  of three FIFO solo replays of that query shape on the same engine.
- `service_us` sums observed poll occupancy. `peak_active` counts
  outstanding admitted queries and `peak_ready` counts waiting steps.
  These are backlog indicators, not memory measurements.
- `peak_class_lag_us` integrates ideal minus actual bulk service over
  occupied worker time and reports the maximum absolute cumulative gap.
  Clamp the target to runnable parallelism in each interval. For example,
  when a single serial short task and a single serial bulk task both
  run continuously on two cores, neither can use the other's core and
  the gap is zero. This measures class service, not individual fairness.
- `elapsed_us` covers the arrival window, last submission and last
  completion. Spawn and steal start draining immediately. `drain_us`
  is excess time beyond the window. `surge_clear_us` measures time from
  the end of the surge until all earlier admitted requests finish.
  Later arrivals can still be waiting.
- Lag, elapsed, drain, surge clearance, park attempts and process CPU
  are run-wide values repeated on each class row. CPU is available on
  Linux and macOS and includes the submitter and worker shutdown. Avoid
  summing these columns across classes. Simulation has zero compute
  rounds and an empty CPU column.

CI uses `--test` for clock ordering, simulation, metric and worker
correctness checks. This mode skips clock calibration, performance
measurements and CSV output. To run the full matrix locally, use
`--case all --workers 2 --duration-ms 12` with the scheduling benchmark.
