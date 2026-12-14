use super::Config;

pub const US: u64 = 1_000;
pub const MS: u64 = 1_000_000;
pub const SHORT: usize = 0;
pub const BULK: usize = 1;

pub const CASES: &[&str] = &[
    "mixed",
    "external",
    "burst",
    "overload",
    "blocking",
    "noncoop",
    "idle",
    "spawn",
    "selfwake",
    "pingpong",
    "fanout",
    "fanin",
    "steal",
    "fragmented",
];

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub struct Job {
    pub class: usize,
    pub work: u64,
    pub slice: u64,
    pub parts: usize,
    pub fork: bool,
    pub join: bool,
    pub sleep: bool,
    pub pingpong: bool,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Arrival {
    pub at: u64,
    pub job: Job,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Step {
    Fork,
    Part(u64),
    Join,
}

#[derive(Clone, Copy, Debug)]
pub struct Task {
    pub id: usize,
    pub ready: u64,
    pub step: Step,
}

impl Job {
    pub fn first(self) -> Step {
        if self.fork {
            Step::Fork
        } else {
            Step::Part(self.work)
        }
    }

    pub fn cost(self, step: Step) -> u64 {
        match step {
            Step::Part(left) => self.slice.min(left),
            Step::Fork | Step::Join => US,
        }
    }

    pub fn polls(self) -> u64 {
        self.parts as u64 * self.work.div_ceil(self.slice)
            + u64::from(self.fork)
            + u64::from(self.join)
    }

    pub fn total(self) -> u64 {
        self.parts as u64 * self.work + US * (u64::from(self.fork) + u64::from(self.join))
    }
}

// Budget the two streams independently. Preserve fractional work across
// millisecond boundaries, including the transition out of an overload.
pub fn trace(c: &Config, case: &str) -> Result<Vec<Arrival>, String> {
    let short = Job {
        class: SHORT,
        work: c.short_us * US,
        slice: c.short_us * US,
        parts: 1,
        fork: false,
        join: false,
        sleep: false,
        pingpong: false,
    };
    let mut bulk = Job {
        class: BULK,
        work: c.bulk_us * US,
        slice: c.slice_us * US,
        ..short
    };
    let mut mix = c.bulk_pct;
    match case {
        "external" | "idle" | "spawn" => mix = 0,
        "blocking" | "noncoop" => {
            bulk.slice = bulk.work;
            bulk.sleep = case == "blocking";
        }
        "selfwake" | "pingpong" => {
            mix = 100;
            bulk.pingpong = case == "pingpong";
        }
        "fanout" | "fanin" | "steal" | "fragmented" => {
            if case != "fragmented" {
                mix = 100;
            }
            bulk.fork = true;
            bulk.parts = c.parts;
            bulk.join = matches!(case, "fanin" | "fragmented");
            bulk.work = bulk.work.div_ceil(c.parts as u64);
            if case == "steal" {
                if bulk.polls() > 2_000_000 {
                    return Err("steal exceeds 2,000,000 polls".into());
                }
                return Ok(vec![Arrival { at: 0, job: bulk }]);
            }
        }
        "mixed" | "burst" | "overload" => {}
        _ => return Err(format!("unknown workload {case}")),
    }
    let mut requests = Vec::new();
    let mut polls = 0;
    for (job, fraction) in [(short, 100 - mix), (bulk, mix)] {
        if fraction == 0 {
            continue;
        }
        let mut credit = 0_u64;
        let mut emitted = 0;
        for tick in 0..c.duration_ms {
            let load = match case {
                "overload" if tick >= c.duration_ms / 3 && tick < 2 * c.duration_ms / 3 => 200,
                "idle" => 0,
                _ => c.load,
            };
            credit += MS * c.workers as u64 * load * fraction;
            let cost = job.total() * 10_000;
            let count = if case == "idle" {
                u64::from(tick % 10 == 0)
            } else {
                let n = credit / cost;
                credit %= cost;
                n
            };
            if count * job.polls() + polls > 2_000_000 {
                return Err("trace exceeds 2,000,000 polls, reduce duration or load".into());
            }
            polls += count * job.polls();
            for i in 0..count {
                let at = match case {
                    "spawn" => 0,
                    "burst" => tick / 10 * 10 * MS,
                    _ => tick * MS + i * MS / count,
                };
                requests.push(Arrival { at, job });
                emitted += 1;
            }
        }
        if emitted == 0 {
            return Err(format!(
                "{case}: no arrivals for class {}, increase duration or reduce cost",
                job.class
            ));
        }
    }
    requests.sort_by_key(|a| a.at);
    Ok(requests)
}
