# Comparing scheduler policies on identical workloads

- Feature Name: `scheduler_evaluation`
- Start Date: 2026-12-14
- RFC PR: [#5](https://github.com/BusyJay/frun/pull/5)
- Tracking Issue: Not opened

## Summary

Add a benchmark-only open-loop replay harness in frun-runtime. Use a
virtual clock for repeatable policy comparisons and native threads for
queue and dispatch measurements. Share input, policy decisions, workload
transitions and reporting. Leave the runtime and its public API unchanged.

## Motivation

A scheduler can improve aggregate throughput by starving costly requests,
or report better latency by admitting less work. A closed-loop producer
can hide overload by slowing down along with the consumer. We need to
measure these effects before choosing a scheduling policy for frun.

## Guide-level explanation

Run `cargo +stable bench -p frun-runtime --bench scheduling`. Compare rows
only within one engine, machine and workload configuration. Retain repeated
runs. First check completion counts, rejection rate, latency objectives
and service gaps. Among acceptable policies, maximize on-time completions
and useful work per second. Compare short tail latency against bulk
completion and CPU cost. Keep trade-offs visible when neither policy
dominates. Never combine the objectives into an arbitrary score.

The [harness guide](../crates/runtime/benches/scheduling/README.md)
defines the workloads, reference policies, CSV fields and comparison
rules. The policies serve as controls for the harness. Accepting this
RFC leaves the runtime scheduling decision open.

## Reference-level explanation

- Generate immutable logical requests with intended arrival times, costs,
  classes and poll boundaries before starting. Replay arrivals independently
  of completion. Give every request a stable ID. A parallel query completes
  once, after all required children and any join. Rejection applies only
  to a new request. Drain admitted requests even after arrivals stop.
- Model synthetic ready, run, yield and completion transitions. Compare
  queue placement separately from service preferences. Charge actual
  elapsed occupancy on native workers and prescribed cost in simulation.
  A non-cooperative step occupies one worker throughout. Avoid any change
  to the ownership and synchronization contracts of
  [RFC 0004](0004-work-stealing-queues.md).
- Include submission delay in request latency. Distinguish it from the
  ready-to-run delay of each dispatch. Measure slowdown relative to solo
  replay, on-time completion with per-class deadlines, percentiles,
  maximum gaps, class service imbalance, peak outstanding work and drain
  time. Report both offered and accepted counts. Use the same observation
  interval for competing classes, including any drain.

  For a request that yields once and immediately becomes ready again,
  the second dispatch adds another wait to the same request.

  ```text
  Intended      First       Poll 1    Yield      Poll 2   Done
  arrival       ready       starts    / ready    starts
     |------------|-----------|---------|----------|--------|
     | submission |  wait 1   | service |  wait 2  | service|
     |<----------------- request latency ------------------>|
  ```

  This example publishes immediately at admission. Each ready-to-run
  sample covers just one wait. Starting at the first ready timestamp
  would hide late submission.

- Simulated workers complete simultaneous events in a stable order.
  Start the shared monotonic epoch after all native workers register
  as idle. Exclude pool startup from solo and loaded replays. Use cheap
  counter reads around each step and defer conversion to nanoseconds
  until after the run. Preserve equal timestamps. Report clock read
  cost and observed granularity separately. A counter must be comparable
  across workers and CPU migrations. On x86-64 Linux and Windows,
  prefer ordered TSC reads when support, rate stability and cross-thread
  ordering checks pass. Calibrate once against the OS clock before
  starting workers. Fall back to the system clock on failed qualification.
  Keep the selected timebase for the entire comparison, reject invalid
  timing samples and allow either backend to be requested explicitly.
  Timestamp admission after acquiring capacity. Wake registered idle
  workers on publication and release waiting threads if startup fails.
  Native workers own their sample buffers. Collect and validate results
  outside the timed run. Check raw timestamps for submission order,
  per-worker ordering and child completion before join readiness. Use
  the same replay endpoint for drift and ordering checks. Bound fixture
  size and reject invalid settings. Terminate idle workers after all
  requests resolve. No new runtime synchronization primitives or unsafe
  queue operations are required.
- CI runs each benchmark with `--test` to verify that it builds and
  executes. Run clock probes and performance comparisons manually on
  a fixed host. Record hardware, toolchain, revision, complete arguments
  and repeated release measurements.

## Drawbacks

Synthetic steps cannot measure the future executor's task allocation,
wake coalescing or parking implementation. Instrumentation perturbs
short tasks. A virtual clock omits contention and OS scheduling. A
slowdown reference depends on the chosen solo workload and hardware.

## Rationale and alternatives

Queue microbenchmarks isolate transfer cost but have no arrival process
or completion objective. Ad hoc models with separate workload generators
make policy comparisons hard to audit. Sharing a replay contract lets
us replace the executor when one is available.

## Prior art

[RFC 0001](0001-project-direction.md) calls for repeatable measurements
of throughput and wake latency under both steady and bursty load. The
[queue suite](../crates/runtime/benches/queues.rs) exercises private
scheduler code without exposing benchmark APIs.

## Unresolved questions

Business deadlines and acceptable rejection rates depend on deployment.
Command-line values are experimental inputs. Cross-runtime comparisons
need agreement on equivalent task boundaries and admission semantics.

## Future possibilities

Replay anonymized production traces, add executor adapters, and collect
platform-specific hardware counters separately from portable timing.
