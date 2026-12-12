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

## Design

- [Project direction](rfcs/0001-project-direction.md)
- [Contribution guidelines](AGENTS.md)
- [RFC template](rfcs/0000-template.md)

## Development

Use the latest stable Rust toolchain.

```sh
cargo +stable build
cargo +stable test
```

## License

frun is licensed under the [Apache License 2.0](LICENSE).
