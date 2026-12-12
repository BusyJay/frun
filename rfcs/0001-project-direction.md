# Project Direction and Goals

- Feature Name: `project_direction`
- Start Date: 2026-12-12
- RFC PR: Not opened
- Tracking Issue: Not opened

## Summary

frun aims to deliver the best performance possible within Rust's safety
and correctness requirements. It will run ordinary Rust futures on a
multi-threaded executor with work stealing.

## Motivation

Consider a server where one worker wakes a burst of independent requests.
If that worker must poll every request itself, ready tasks can wait while
other workers sit idle. Work stealing lets idle workers help drain that
backlog. The cost of coordinating workers also matters when work is already
balanced or each poll does very little.

## Guide-level explanation

Applications use Rust's standard `async`/`.await` syntax. Runtime-independent
libraries can participate through `Future` and `Waker`.

A task can start on one worker, return `Pending`, and become ready later.
An idle worker can steal that ready task and perform the next poll if the
task can safely run on another thread. This applies to previously polled
tasks as well as newly submitted work.

## Reference-level explanation

Future scheduler proposals must explain how they meet these requirements.

- Give at most one worker permission to poll a task at any time. Preserve
  pinning across handoffs and enforce thread-safety bounds on shared work.
- Account for wakes that race with polling or worker sleep. Multiple wakes
  may be coalesced while preserving the synchronization required by
  `Waker`. A stale wake must never revive a completed task.
- Allow idle workers to steal eligible ready work from busy workers.
  Specify how workers find work and how new work reaches sleeping workers.
- Keep the default build on stable Rust. Isolate target-specific code and
  validate its safety assumptions on the targets it supports.

Evaluate scheduling choices under balanced load, bursts concentrated on
one worker, and cross-thread wakeups. Measure throughput, time from wake
to poll at the median and p99, CPU use, and memory consumption. Record
hardware, toolchain, build settings, workload, and repeated runs. These
measurements will guide decisions about queue policy and worker coordination.

## Drawbacks

Stealing adds coordination overhead and can reduce cache locality. Races
between wakeups, task handoffs, and worker sleep increase the number of
execution orders that tests must cover.

## Rationale and alternatives

A shared ready queue provides a simple benchmark baseline but can concentrate
contention. Permanently assigning each task to a worker favors locality but
leaves a busy worker responsible for its entire backlog. Work stealing allows
a scheduler to keep work local while giving idle workers a way to help.

## Prior art

The Rust [Future](https://doc.rust-lang.org/std/future/trait.Future.html)
and [Waker](https://doc.rust-lang.org/std/task/struct.Waker.html) contracts
define the polling and notification semantics. The
[Tokio scheduler](https://docs.rs/tokio/latest/tokio/runtime/index.html#multi-threaded-runtime-behavior-at-the-time-of-writing)
illustrates how local queues and work stealing can coexist in a Rust runtime.

[smol](https://docs.rs/smol/latest/smol/) re-exports its executor from
[`async-executor`](https://github.com/smol-rs/async-executor/blob/e67211be0e495863ceef4fc11f3d95b731a3a8e6/src/lib.rs#L1000-L1051).
Each runner looks for work in its local queue, then the global queue, then
other runners' queues. It also periodically pulls tasks from the global
queue even when local work remains. This gives frun a policy to benchmark
when a steady stream of local work competes with newly submitted tasks.

## Unresolved questions

The following decisions belong in focused follow-up proposals.

- Which workloads, targets, and reference executors form the initial benchmark suite?
- How should task ownership, notification, completion, and cancellation interact?
- What queue organization, stealing policy, and idle-worker protocol should we use?

## Future possibilities

Separate RFCs can address timers, asynchronous I/O, and synchronization
primitives as their requirements become clear.
