# Workspace architecture and runtime boundaries

- Feature Name: `workspace_architecture`
- Start Date: 2026-12-14
- RFC PR: [#4](https://github.com/BusyJay/frun/pull/4)
- Tracking Issue: Not opened

## Summary

Use a virtual Cargo workspace with all packages under `crates/`.
Applications depend on `frun`. The `frun-runtime` package owns execution,
scheduling and private ready queues. The `frun-sync` package provides
synchronization primitives that work independently of the runtime.

## Motivation

[RFC 0001](0001-project-direction.md) requires work stealing, exclusive
polling and correct notification even when a worker is going to sleep.
It leaves the division of responsibilities open. A queue can transfer
a ready handle safely while the task is still being polled elsewhere.
The scheduler needs to know where to send that handle. The executor
needs to know when polling is safe.

[RFC 0002](0002-wait-word.md) gives synchronization primitives a separate
use case. A library can use a wait word with its own executor or with
blocking threads. It should be able to do so without building frun's
scheduler. Applications using the whole runtime should have one place
to find those same types.

## Guide-level explanation

Group public operations by purpose under `frun`. A user of both the
runtime and synchronization primitives can depend on a single package.
A library that only needs synchronization can depend on `frun-sync`.

```rust
use frun::sync::{Wait, WaitWord};
```

Group related types with common names in submodules. For example, a future
channel API could place its constructor, sender and receiver together
under `frun::sync::mpsc`.

Use `frun::runtime` for runtime lifecycle operations and `frun::task` for
public task operations as those APIs arrive. Keep worker state, queue
handles, task representation and scheduling policy private. This RFC
reserves the organization of those APIs and leaves their signatures
to the features that introduce them.

## Reference-level explanation

### Workspace layout

The root manifest contains shared workspace settings. Supporting Cargo
packages use the `frun-` prefix and short directory names.

| Directory | Cargo package | Rust crate | Role |
| --- | --- | --- | --- |
| `crates/frun` | `frun` | `frun` | Public entry point and re-exports |
| `crates/runtime` | `frun-runtime` | `frun_runtime` | Runtime, task state, executor and scheduler |
| `crates/sync` | `frun-sync` | `frun_sync` | Runtime-independent synchronization |

```toml
[workspace]
members = ["crates/*"]
resolver = "3"

[workspace.dependencies]
frun-runtime = { path = "crates/runtime" }
frun-sync = { path = "crates/sync" }
```

Keep version, edition, license, repository and publication settings in
`[workspace.package]`. Members inherit shared dependencies with
`workspace = true` when they use them. With no root package, running
Cargo from the root selects all members by default.

The entry point depends on the implementation packages it exposes.
The runtime may depend on synchronization primitives. Neither supporting
package imports `frun`, and `frun-sync` never depends on `frun-runtime`.
A synchronization primitive can register a standard `Waker` without
knowing which executor supplied it. Keep platform-specific code and
dependencies in the package that uses them.

### Runtime ownership

Organize the implementation inside `crates/runtime/src`. Add modules as
their implementations land. The paths below describe ownership.

| Module | Responsibility |
| --- | --- |
| Runtime lifecycle | Own worker lifetime, shared resources, admission and shutdown. |
| `task` | Own the pinned future, notifications, exclusive poll permission, terminal state and result. |
| `executor` | Drive the worker loop, construct a task context, invoke `Future::poll` and report its outcome. |
| `scheduler` | Route ready work, select candidates, coordinate idle workers and decide when to steal or refill. |
| `scheduler::queue` | Store and transfer ready handles, publish initialized slots and reclaim storage. |

The scheduler chooses the source and requested batch size. Its private
queue module enforces ownership and writable capacity for each transfer.
For example, if a bounded push rejects a ready handle, the scheduler
still owns that handle and must account for the accepted wake. The
executor obtains work through the scheduler and never reads queue cursors.
Moving a handle between workers must preserve the pinned future's address.

### A wake during a poll

1. A waker notifies task state while one worker is polling the future.
   Task state records that another poll may be due. Coalescing repeated
   notifications must preserve the wake.
2. The executor reports the poll result. On `Pending`, task state
   reconciles the notification with the release of poll permission.
   If a poll is owed, the scheduler must receive an opportunity to run
   the task. On `Ready`, completion prevents a stale wake from reviving it.
3. The scheduler routes ready work and coordinates sleeping workers. A
   queue miss alone cannot authorize sleep. Publication racing the final
   work check must leave work visible to a worker or cause a wake.
4. A worker may steal the handle. The executor must obtain exclusive
   poll permission through task state before calling the future again.

These are obligations on future implementations. Specific state machines,
memory orderings and idle protocols require their own safety arguments.

### Validation

Build each package independently. Check workspace membership with
`cargo metadata` and dependency direction with `cargo tree`. Run the
scheduler's queue tests, concurrency models and Miri checks through
`frun-runtime`.

## Drawbacks

A separate entry point adds a manifest and requires keeping re-exports
and documentation in sync. Other runtimes cannot directly reuse private
scheduler queues.

## Rationale and alternatives

Keeping a root package saves one directory but gives the entry point
a different layout from every other member. A virtual workspace keeps
the root focused on shared configuration. A single implementation crate
would couple users of synchronization primitives to runtime dependencies.
An independent queue package would require a cross-crate interface for
operations used only by the scheduler. Private modules let the scheduler
and its queues evolve together.

## Prior art

Cargo's [virtual workspaces](https://doc.rust-lang.org/cargo/reference/workspaces.html#virtual-workspace)
support a shared manifest with all packages in separate directories.
Rust's [sync module](https://doc.rust-lang.org/std/sync/) groups
primitives directly and gives [channels](https://doc.rust-lang.org/std/sync/mpsc/)
a dedicated namespace.

## Unresolved questions

The package boundaries are defined here. Follow-up RFCs should specify
queue algorithms, task state transitions, cancellation, worker parking
and the public runtime API. This organizational change makes no
performance claims and introduces no unsafe operations.

## Future possibilities

A procedural macro package could live in `crates/macros` as
`frun-macros` when needed. Timers and I/O can use the same task
notification path. Their ownership and dependencies remain open.
