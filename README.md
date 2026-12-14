# frun

frun is a Rust async runtime in early development. The executor API is
still under design. You can already use `WaitWord` to coordinate async
tasks and blocking threads across executors.

```sh
cargo add frun --git https://github.com/BusyJay/frun
```

## Waiting for a change

A producer sets the flag before waking waiters. Each waiter checks the
flag in a loop because a wakeup alone does not guarantee readiness.

```rust
use frun::WaitWord;
use std::pin::Pin;
use std::sync::atomic::Ordering::{Acquire, Release};

async fn wait_ready(flag: Pin<&WaitWord>) {
    while flag.atomic().load(Acquire) == 0 {
        flag.wait(0).await;
    }
}

fn publish(flag: Pin<&WaitWord>) {
    flag.atomic().store(1, Release);
    flag.wake_all();
}
```

Create the shared flag with `let flag = std::sync::Arc::pin(WaitWord::new(0));`.
Pass `flag.as_ref()` to either function. On a blocking thread, replace
`flag.wait(0).await` in the loop with `flag.wait_blocking(0)`.

For synchronization alone, use [`frun-sync`](crates/sync).

[Contributing](CONTRIBUTING.md) · [Apache 2.0 license](LICENSE)
