# Contributing to frun

See the [project guidelines](AGENTS.md) and [design proposals](rfcs/).
Run commands from the workspace root. Keep `Cargo.lock` local and use
`cargo +stable update` to check the latest compatible dependencies.

## Workspace checks

```sh
cargo +stable fmt --all --check
cargo +stable clippy --workspace --all-targets -- -D warnings
cargo +stable test --workspace
cargo +stable test --workspace --release
cargo +stable test -p frun-runtime --bench scheduling -- --test
```

Check queue interleavings with Loom, exercise narrow cursors, and run
library tests with multiple Miri seeds.

```sh
RUSTFLAGS="--cfg frun_loom" cargo +stable test -p frun-runtime --release --lib
RUSTFLAGS="--cfg frun_queue_narrow" cargo +stable test -p frun-runtime --lib
MIRIFLAGS="-Zmiri-tree-borrows -Zmiri-strict-provenance -Zmiri-many-seeds=0..8" \
    cargo +nightly miri test --workspace --lib
```

The allocation test counts calls through Rust's global allocator.
Platform code and third-party wakers can allocate independently.

## Benchmarks

Run benchmarks manually on an idle machine. Keep the hardware, toolchain,
dependencies, build flags and target directory fixed across revisions.
Repeat each comparison and record the commands and results in the PR.

- `cargo +stable bench -p frun-sync --bench wait_word` measures wait,
  wake and cancellation costs with Criterion.
- `cargo +stable bench -p frun-sync --bench handoff` reports wake-to-acknowledgement
  latency and throughput as CSV. Latency excludes unsuccessful wakeups
  and the sparse case's requested sleep. Throughput includes retries.
- The [scheduler evaluation guide](crates/runtime/benches/scheduling/README.md)
  covers workloads, clock selection and policy comparisons.

### Comparing queue changes

Save a Criterion baseline on the base revision, then compare on the
changed revision.

```sh
cargo +stable bench -p frun-runtime --bench queues -- --save-baseline before
cargo +stable bench -p frun-runtime --bench queues -- --baseline before
```

Each concurrent iteration transfers 65,536 tasks. For example, `4p4c`
uses four producers and four consumers. Timing includes retries and
excludes thread creation. Each run verifies the task count and checksum.
