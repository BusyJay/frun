//! Fixed-work checks for the adaptive executor. Each row includes submission.
//! Run with cargo bench -p frun-runtime --features experimental --bench executor.
use frun_runtime::experimental::{Executor, yield_now};
use std::{
    future::{Future, poll_fn},
    hint::black_box,
    pin::Pin,
    sync::atomic::{
        AtomicUsize,
        Ordering::{Acquire, Release},
    },
    task::{Context, Poll, Waker},
    thread,
    time::{Duration, Instant},
};

const TASKS: usize = 400_000;
static DONE: [AtomicUsize; TASKS] = [const { AtomicUsize::new(0) }; TASKS];

#[derive(Clone, Copy)]
enum Case {
    Detached,
    DropJoin,
    Collect,
    Register,
    Yield,
    Wake,
    Backlog,
    Long,
}

impl Case {
    fn run(self, jobs: usize, polls: usize) {
        let pool = Executor::adaptive(4).unwrap();
        let handle = pool.spawner();
        let mut joins = Vec::with_capacity(jobs);
        let mut cx = Context::from_waker(Waker::noop());
        let mut sum = 0;
        for slot in &DONE[..jobs] {
            slot.store(0, Release);
        }
        let start = Instant::now();
        for (id, slot) in DONE[..jobs].iter().enumerate() {
            let value = id as u64 + 1;
            let mut join = match self {
                Self::Detached | Self::DropJoin => {
                    let task = async move { slot.store(id + 1, Release) };
                    if matches!(self, Self::Detached) {
                        handle.spawn_detached(task).unwrap();
                    } else {
                        drop(handle.spawn(task).unwrap());
                    }
                    continue;
                }
                Self::Collect | Self::Register => handle.spawn(async move { value }),
                Self::Wake => {
                    let mut left = polls;
                    handle.spawn(poll_fn(move |cx| {
                        left -= 1;
                        if left == 0 {
                            Poll::Ready(value)
                        } else {
                            cx.waker().wake_by_ref();
                            Poll::Pending
                        }
                    }))
                }
                Self::Yield | Self::Backlog | Self::Long => {
                    let task = async move {
                        let mut x = value;
                        for turn in 0..polls {
                            if turn > 0 {
                                yield_now().await;
                            }
                            if !matches!(self, Self::Yield) {
                                for _ in 0..14_310 {
                                    x = x.rotate_left(13).wrapping_mul(0x9e3779b97f4a7c15);
                                }
                            }
                        }
                        black_box(x);
                        value
                    };
                    if matches!(self, Self::Long) {
                        handle.spawn_long(task)
                    } else {
                        handle.spawn(task)
                    }
                }
            }
            .unwrap();
            if matches!(self, Self::Register)
                && let Poll::Ready(result) = Pin::new(&mut join).poll(&mut cx)
            {
                sum += result.unwrap();
            } else {
                joins.push(join);
            }
        }
        let submitted = start.elapsed();
        let wait = || {
            assert!(
                start.elapsed() < Duration::from_secs(60),
                "executor stalled"
            );
            thread::yield_now();
        };
        if matches!(self, Self::Detached | Self::DropJoin) {
            for (id, slot) in DONE[..jobs].iter().enumerate() {
                while slot.load(Acquire) == 0 {
                    wait();
                }
                let value = slot.load(Acquire);
                assert_eq!(value, id + 1);
                sum += value as u64;
            }
        }
        for mut join in joins {
            loop {
                if let Poll::Ready(result) = Pin::new(&mut join).poll(&mut cx) {
                    sum += result.unwrap();
                    break;
                }
                wait();
            }
        }
        let finished = start.elapsed();
        let n = jobs as u64;
        assert_eq!(sum, n * (n + 1) / 2);
        let name = match self {
            Self::Detached => "detached",
            Self::DropJoin => "drop_join",
            Self::Collect => "collect",
            Self::Register => "register",
            Self::Yield => "yield",
            Self::Wake => "wake",
            Self::Backlog => "backlog",
            Self::Long => "long",
        };
        println!(
            "{name},{jobs},{polls},{},{},{sum}",
            submitted.as_nanos(),
            finished.as_nanos()
        );
    }
}

fn main() {
    let smoke = std::env::args().any(|arg| arg == "--test");
    println!("case,jobs,polls_per_job,submitted_ns,finished_ns,checksum");
    for (case, jobs, polls) in [
        (Case::Detached, TASKS, 1),
        (Case::DropJoin, TASKS, 1),
        (Case::Collect, TASKS, 1),
        (Case::Register, TASKS, 1),
        (Case::Yield, 256, 8192),
        (Case::Wake, 256, 8192),
        (Case::Backlog, 1024, 200),
        (Case::Long, 1024, 200),
    ] {
        if smoke {
            case.run(32, polls.min(4));
        } else {
            case.run(jobs, polls);
        }
    }
}
