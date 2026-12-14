//! Open-loop scheduler evaluation. See README.md for the measurement contract.
mod clock;
mod engine;
mod metrics;
mod workload;

use std::{env, process::ExitCode};
use workload::{BULK, CASES, MS, SHORT, Task, US};

#[path = "../../src/scheduler"]
mod scheduler {
    #[allow(dead_code, unused_imports)]
    mod queue;
    #[allow(dead_code, unused_imports)]
    mod worker;

    use super::Task;
    use queue::{GlobalQueue, LocalQueue, Steal, Stealer};
    use worker::WorkerQueues;

    pub struct Network {
        global: [GlobalQueue<Task>; 2],
        peers: [Vec<Stealer<Task>>; 2],
    }

    pub struct Owner([LocalQueue<Task>; 2]);
    pub struct Worker<'a>([WorkerQueues<'a, Task>; 2]);

    impl Network {
        pub fn new(count: usize) -> (Self, Vec<Owner>) {
            let mut peers = [vec![], vec![]];
            let owners = (0..count)
                .map(|_| {
                    Owner(std::array::from_fn(|lane| {
                        let (local, peer) = LocalQueue::new(128).unwrap();
                        peers[lane].push(peer);
                        local
                    }))
                })
                .collect();
            (
                Self {
                    global: std::array::from_fn(|_| GlobalQueue::new()),
                    peers,
                },
                owners,
            )
        }

        pub fn worker(&self, owner: Owner, index: usize) -> Worker<'_> {
            let mut queues = owner.0.into_iter();
            Worker(std::array::from_fn(|lane| {
                WorkerQueues::new(
                    queues.next().unwrap(),
                    &self.global[lane],
                    &self.peers[lane],
                    index,
                )
            }))
        }

        pub fn push(&self, lane: usize, task: Task) {
            self.global[lane].push(task);
        }

        pub fn enqueue(&self, owner: &mut Worker<'_>, lane: usize, task: Task) {
            if let Err(queue::Full(task)) = owner.0[lane].try_push(task) {
                self.push(lane, task);
            }
        }

        pub fn pop(&self, owner: &mut Worker<'_>, lane: usize, local: bool) -> Option<Task> {
            if !local {
                return self.global[lane].pop();
            }
            match owner.0[lane].next_task() {
                Steal::Success(t) => Some(t),
                Steal::Retry | Steal::Empty => None,
            }
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Policy {
    Fifo,
    Local,
    ShortFirst,
    Turns,
    Weighted,
    LocalWeighted,
}

impl Policy {
    const ALL: [Self; 6] = [
        Self::Fifo,
        Self::Local,
        Self::ShortFirst,
        Self::Turns,
        Self::Weighted,
        Self::LocalWeighted,
    ];

    fn name(self) -> &'static str {
        match self {
            Self::Fifo => "fifo",
            Self::Local => "local",
            Self::ShortFirst => "short-first",
            Self::Turns => "turns",
            Self::Weighted => "weighted",
            Self::LocalWeighted => "local-weighted",
        }
    }

    fn local(self) -> bool {
        matches!(self, Self::Local | Self::LocalWeighted)
    }

    fn lane(self, class: usize) -> usize {
        if matches!(self, Self::Fifo | Self::Local) {
            0
        } else {
            class
        }
    }
}

#[derive(Debug)]
struct Config {
    clock: clock::Source,
    workers: usize,
    duration_ms: u64,
    load: u64,
    bulk_pct: u64,
    share: u64,
    short_us: u64,
    bulk_us: u64,
    slice_us: u64,
    parts: usize,
    limit: usize,
    rounds: u64,
    slo: [u64; 2],
    repeat: usize,
    case: String,
    policy: String,
    engine: String,
    smoke: bool,
}

impl Default for Config {
    fn default() -> Self {
        Self {
            clock: clock::Source::default(),
            workers: 4,
            duration_ms: 100,
            load: 75,
            bulk_pct: 50,
            share: 25,
            short_us: 25,
            bulk_us: 2000,
            slice_us: 100,
            parts: 16,
            limit: 0,
            rounds: 0,
            slo: [500 * US, 20 * MS],
            repeat: 1,
            case: "mixed".into(),
            policy: "all".into(),
            engine: "both".into(),
            smoke: false,
        }
    }
}

fn parse() -> Result<Config, String> {
    let mut c = Config::default();
    let mut clock_mode = String::from("auto");
    let mut probe = false;
    let mut args = env::args().skip(1).filter(|arg| arg != "--bench");
    while let Some(flag) = args.next() {
        match flag.as_str() {
            "--test" => {
                c.smoke = true;
                continue;
            }
            "--clock-check" => {
                probe = true;
                continue;
            }
            "--help" | "-h" => {
                println!("{}", include_str!("README.md"));
                std::process::exit(0);
            }
            _ => {}
        }
        let value = args
            .next()
            .ok_or_else(|| format!("missing value for {flag}"))?;
        let number = |min, max| {
            value
                .parse::<u64>()
                .ok()
                .filter(|n| (min..=max).contains(n))
                .ok_or_else(|| format!("{flag} must be an integer in {min}..={max}"))
        };
        match flag.as_str() {
            "--clock" if matches!(value.as_str(), "auto" | "system" | "tsc") => clock_mode = value,
            "--case" if value == "all" || CASES.contains(&value.as_str()) => c.case = value,
            "--policy" if value == "all" || Policy::ALL.iter().any(|p| p.name() == value) => {
                c.policy = value
            }
            "--engine" if matches!(value.as_str(), "sim" | "native" | "both") => c.engine = value,
            "--workers" => c.workers = number(1, 256)? as usize,
            "--duration-ms" => c.duration_ms = number(1, 60_000)?,
            "--load" => c.load = number(1, 1000)?,
            "--bulk-pct" => c.bulk_pct = number(0, 100)?,
            "--share" => c.share = number(1, 99)?,
            "--short-us" => c.short_us = number(1, 1_000_000)?,
            "--bulk-us" => c.bulk_us = number(1, 10_000_000)?,
            "--slice-us" => c.slice_us = number(1, 10_000_000)?,
            "--parts" => c.parts = number(1, 10_000)? as usize,
            "--rounds" => c.rounds = number(1, 1_000_000)?,
            "--limit" => c.limit = number(0, 2_000_000)? as usize,
            "--short-slo-us" => c.slo[SHORT] = number(1, 1_000_000_000)? * US,
            "--bulk-slo-us" => c.slo[BULK] = number(1, 1_000_000_000)? * US,
            "--repeat" => c.repeat = number(1, 1000)? as usize,
            _ => {
                return Err(format!(
                    "unknown option or value: {flag} {value} (see --help)"
                ));
            }
        }
    }
    if c.smoke {
        // Exercise each workload once with enough arrivals for both classes.
        c = Config {
            smoke: true,
            workers: 2,
            duration_ms: 12,
            rounds: 64,
            case: "all".into(),
            ..Config::default()
        };
    }
    if probe || c.engine != "sim" {
        c.clock = clock::Source::select(&clock_mode)?;
    }
    if probe && !c.smoke {
        clock::probe(c.clock);
        std::process::exit(0);
    }
    Ok(c)
}

fn run(c: Config) -> Result<(), String> {
    if !c.smoke {
        eprintln!("{}-{} {c:?}", env::consts::OS, env::consts::ARCH);
        println!("{}", metrics::HEADER);
    }
    let mut policies: Vec<_> = Policy::ALL
        .into_iter()
        .filter(|p| c.policy == "all" || c.policy == p.name())
        .collect();
    for &case in CASES {
        if c.case != "all" && c.case != case {
            continue;
        }
        let trace = workload::trace(&c, case)?;
        let horizon = if matches!(case, "spawn" | "steal") {
            0
        } else {
            c.duration_ms * MS
        };
        for engine in ["sim", "native"] {
            if c.engine != "both" && c.engine != engine {
                continue;
            }
            let replay = engine::Replay::new(&c, engine == "native");
            let solo = replay.solo(&trace)?;
            for run in 1..=c.repeat {
                for &policy in &policies {
                    let data = replay.execute(&trace, policy, horizon)?;
                    let label = format!("{case},{engine},{},{run}", policy.name());
                    metrics::report(&c, &trace, &solo, data, horizon, &label);
                }
                policies.rotate_left(1);
            }
            if c.smoke {
                println!(
                    "scheduling/{case}/{engine}: {} policies passed",
                    policies.len()
                );
            }
        }
    }
    Ok(())
}

fn main() -> ExitCode {
    // Cargo appends --bench even for package-wide filters and list
    // requests. Only a leading positional argument is a filter.
    let mut bench = false;
    for (index, arg) in env::args_os().skip(1).enumerate() {
        if arg == "--list" || (index == 0 && !arg.to_string_lossy().starts_with('-')) {
            return ExitCode::SUCCESS;
        }
        bench |= arg == "--bench";
    }
    if !bench {
        return ExitCode::SUCCESS;
    }
    match parse().and_then(run) {
        Ok(()) => ExitCode::SUCCESS,
        Err(msg) => {
            eprintln!("{msg}");
            ExitCode::FAILURE
        }
    }
}
