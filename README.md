# frun

frun is a Rust async runtime in early development. It aims to run standard
`async`/`.await` code on a multi-threaded work-stealing scheduler.

Safety and correctness are required. Among designs that meet those requirements,
performance comes first. We evaluate throughput, tail latency, and resource use
with repeatable benchmarks.

## Workspace

- [`frun`](src/lib.rs) is the root package for the runtime. The scheduler
  and runtime API are still open for design.
- [`frun-sync`](crates/frun-sync) provides synchronization primitives for
  futures and blocking threads. It has no dependency on the runtime.

Use `frun_sync::{Wait, WaitWord}` with a direct dependency on `frun-sync`.
The root package re-exports the same types as `frun::{Wait, WaitWord}`.

## Waiting for a change

```rust
use frun_sync::WaitWord;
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

## Design

- [Project direction](rfcs/0001-project-direction.md)
- [WaitWord for threads and futures](rfcs/0002-wait-word.md)
- [Contribution guidelines](AGENTS.md)
- [RFC template](rfcs/0000-template.md)

## Development

Use the latest stable Rust toolchain. Both packages are default members
when running Cargo from the workspace root.

```sh
cargo +stable build
cargo +stable test
cargo +stable test -p frun-sync
```

Exercise the intrusive queue and stack handoff under Miri with different
thread interleavings.

```sh
cargo +nightly miri test -p frun-sync --lib
MIRIFLAGS="-Zmiri-tree-borrows -Zmiri-strict-provenance -Zmiri-many-seeds=0..8" \
    cargo +nightly miri test -p frun-sync --lib
```

The separate allocation test counts calls through Rust's global allocator.
Platform internals and third-party wakers can allocate independently.

## Benchmarks

```sh
cargo +stable bench -p frun-sync --bench wait_word
cargo +stable bench -p frun-sync --bench handoff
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

## License

frun is licensed under the [Apache License 2.0](LICENSE).
