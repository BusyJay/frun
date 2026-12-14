# frun

frun is a Rust async runtime in early development. It aims to run standard
`async`/`.await` code on a multi-threaded work-stealing scheduler.

Safety and correctness are required. Among designs that meet those requirements,
performance comes first. We evaluate throughput, tail latency, and resource use
with repeatable benchmarks.

## Workspace

The root is a virtual Cargo workspace. Applications depend on
[`frun`](crates/frun), which exposes `frun::sync` and `frun::runtime`.
The public runtime operations are still under design.

- [`frun-sync`](crates/sync) provides synchronization primitives for
  futures and blocking threads without a runtime dependency.
- [`frun-runtime`](crates/runtime) is home to the scheduler and executor.

## Waiting for a change

```rust
use frun::sync::WaitWord;
use std::{pin::Pin, sync::atomic::Ordering::{Acquire, Release}};

async fn wait_ready(word: Pin<&WaitWord>) {
    while word.atomic().load(Acquire) == 0 {
        word.wait(0).await;
    }
}

fn publish(word: Pin<&WaitWord>) {
    word.atomic().store(1, Release);
    word.wake_all();
}
```

Use `std::pin::pin!(WaitWord::new(0))` for local storage or
`Arc::pin(WaitWord::new(0))` for shared ownership. Call `.as_ref()` on
either handle to obtain a pinned reference. A blocking thread can use
`word.wait_blocking(0)` in the same loop. Notifications carry no permits.
Dropping a wait removes its registration and can consume a wake already
assigned to it.

## Development

See the [design proposals](rfcs/) and [contribution guidelines](AGENTS.md).

Use the latest stable Rust toolchain. All packages are default members
when running Cargo from the workspace root.

Keep `Cargo.lock` local so each clean CI checkout tests the latest
compatible dependencies. In an existing checkout, run
`cargo +stable update` before testing to refresh the local resolution.

```sh
cargo +stable build
cargo +stable test
cargo +stable test -p frun-sync
RUSTFLAGS="--cfg frun_loom" cargo +stable test -p frun-runtime --release --lib
RUSTFLAGS="--cfg frun_queue_narrow" cargo +stable test -p frun-runtime --lib
```

Exercise the library tests under Miri with different thread interleavings.

```sh
cargo +nightly miri test -p frun-sync --lib
MIRIFLAGS="-Zmiri-tree-borrows -Zmiri-strict-provenance -Zmiri-many-seeds=0..8" \
    cargo +nightly miri test --workspace --lib
```

The separate allocation test counts calls through Rust's global allocator.
Platform internals and third-party wakers can allocate independently.

## Benchmarks

```sh
cargo +stable bench -p frun-sync --bench wait_word
cargo +stable bench -p frun-sync --bench handoff
cargo +stable bench -p frun-runtime --bench queues
```

The Criterion suite measures fast paths, async registration and
cancellation, broadcast, blocking round trips, and shared versus
independent queues. Use `-- --save-baseline before` and then
`-- --baseline before` on the same host and toolchain.

The handoff suite prints CSV. It measures from a successful `wake_one`
attempt until the producer observes the receiver's acknowledgement.
P50 and p99 exclude unsuccessful attempts and the requested 50 µs sleep
in the sparse case. Throughput includes retries and sleep. Process CPU
time includes the producer's polling and is reported on Linux and macOS.
The shared case uses one producer and four consumers. The independent
case uses four pairs on separate words.

### Comparing scheduler policies

Replay the same open-loop arrivals with a virtual clock and native workers.
The [scheduling harness](crates/runtime/benches/scheduling/README.md)
uses synthetic tasks and the private runtime queues. It reports per-class
latency, slowdown, goodput, service lag and overload recovery.

```sh
cargo +stable bench -p frun-runtime --bench scheduling -- --case overload --repeat 5 |
  python3 crates/runtime/benches/scheduling/compare.py -
```

### Comparing queue changes

Run the first command on the base revision and the second after the
change. Keep the machine, Rust version, dependency resolution, build
flags and Cargo target directory the same.

```sh
cargo +stable bench -p frun-runtime --bench queues -- --save-baseline before
cargo +stable bench -p frun-runtime --bench queues -- --baseline before
```

Criterion reports time per iteration and throughput in tasks per second.
The serial cases measure a push and pop or a burst of 16 tasks through
the worker. Each concurrent iteration transfers 65,536 tasks. For example,
`4p4c` means four producers and four consumers. The steal cases use one
owner and one or four thieves. Timing includes retries and excludes
thread creation. Each run checks the concurrent task count and checksum.

Repeat the comparison on an idle machine. Look for a consistent change
in the affected cases and check the others for regressions. To exercise
each queue case once locally, use `-- --test` in place of the baseline
arguments.

## License

frun is licensed under the [Apache License 2.0](LICENSE).
