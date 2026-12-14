use super::{
    BULK, Config, MS, US,
    engine::Data,
    workload::{Arrival, Job},
};
use std::collections::HashMap;

pub const HEADER: &str = concat!(
    "case,engine,policy,run,workers,duration_ms,load_pct,bulk_pct,share_pct,limit,",
    "class,slo_us,work_us,slice_us,parts,offered,admitted,rejected,completed,on_time,",
    "qps,goodput,work_us_per_s,polls,service_us,solo_us,",
    "wait_p50_us,wait_p99_us,wait_p999_us,wait_max_us,",
    "response_p50_us,response_p99_us,response_p999_us,response_max_us,",
    "slowdown_p50,slowdown_p99,peak_active,peak_class_lag_us,",
    "elapsed_us,drain_us,surge_clear_us,parks,cpu_us,peak_ready,rounds_per_us,clock,zero_polls"
);

#[derive(Default)]
struct Query {
    rejected: bool,
    polls: u64,
    done: u64,
    ready: Option<u64>,
    work: u64,
}

#[derive(Default)]
struct Class {
    offered: usize,
    rejected: usize,
    on_time: usize,
    waits: Vec<u64>,
    responses: Vec<u64>,
    service: u64,
    peak: i64,
    peak_ready: i64,
    zero_polls: usize,
}

impl Class {
    fn record_poll(&mut self, ready: u64, start: u64, end: u64) {
        assert!(ready <= start && start <= end);
        self.zero_polls += usize::from(end == start);
        self.waits.push(start - ready);
        self.service += end - start;
    }
}

// Pairs count admitted queries, occupied workers and waiting steps.
// Integrate between decision points, even inside long simultaneous polls.
fn sweep(events: &mut [(u64, usize, i64)], share: u64, classes: &mut [Class; 2]) -> u64 {
    events.sort_unstable();
    let mut counts = [0_i64; 6];
    let (mut lag, mut peak) = (0_i128, 0_i128);
    let mut last = 0;
    for &(at, index, delta) in events.iter() {
        if at > last {
            // The ideal allocation cannot give a serial task two cores.
            // Only waiting steps can use capacity shifted between classes.
            let desired = share as i64 * (counts[2] + counts[3]);
            let rate = (desired - 100 * counts[3]).clamp(
                -100 * counts[3].min(counts[4]),
                100 * counts[2].min(counts[5]),
            );
            lag += i128::from(at - last) * i128::from(rate);
            peak = peak.max(lag.abs());
        }
        counts[index] += delta;
        if index < 2 {
            classes[index].peak = classes[index].peak.max(counts[index]);
        } else if index >= 4 {
            let class = &mut classes[index - 4];
            class.peak_ready = class.peak_ready.max(counts[index]);
        }
        last = at;
    }
    assert_eq!(counts, [0; 6]);
    (peak / 100) as u64
}

fn percentile(sorted: &[u64], permille: usize) -> u64 {
    sorted[(sorted.len() * permille).div_ceil(1000) - 1]
}

fn us(t: u64) -> f64 {
    t as f64 / US as f64
}

fn distribution(sorted: &[u64]) -> String {
    [500, 990, 999, 1000]
        .map(|p| format!("{:.3}", us(percentile(sorted, p))))
        .join(",")
}

pub fn report(
    c: &Config,
    trace: &[Arrival],
    solo: &HashMap<Job, u64>,
    data: Data,
    horizon: u64,
    label: &str,
) {
    let mut jobs = [None; 2];
    let mut classes = [Class::default(), Class::default()];
    let mut queries: Vec<_> = trace.iter().map(|_| Query::default()).collect();
    let mut events = Vec::new();
    for id in data.rejected {
        assert!(!queries[id].rejected);
        queries[id].rejected = true;
    }
    for s in data.samples {
        let id = s.task.id;
        let job = trace[id].job;
        let q = &mut queries[id];
        assert!(trace[id].at <= s.task.ready);
        q.polls += 1;
        q.work += job.cost(s.task.step);
        q.ready = Some(q.ready.map_or(s.task.ready, |r| r.min(s.task.ready)));
        q.done = q.done.max(s.end);
        classes[job.class].record_poll(s.task.ready, s.start, s.end);
        events.push((s.start, 2 + job.class, 1));
        events.push((s.end, 2 + job.class, -1));
        if s.task.ready < s.start {
            events.push((s.task.ready, 4 + job.class, 1));
            events.push((s.start, 4 + job.class, -1));
        }
    }
    let mut elapsed = horizon.max(data.last_submission);
    let surge_end = 2 * c.duration_ms / 3 * MS;
    let mut clear = 0;
    for (a, q) in trace.iter().zip(queries) {
        let i = a.job.class;
        assert_eq!(*jobs[i].get_or_insert(a.job), a.job);
        let stats = &mut classes[i];
        stats.offered += 1;
        if q.rejected {
            assert_eq!(q.polls, 0);
            stats.rejected += 1;
            continue;
        }
        assert_eq!(q.polls, a.job.polls());
        assert_eq!(q.work, a.job.total());
        events.push((q.ready.unwrap(), i, 1));
        events.push((q.done, i, -1));
        let response = q.done - a.at;
        stats.on_time += usize::from(response <= c.slo[i]);
        stats.responses.push(response);
        elapsed = elapsed.max(q.done);
        if a.at < surge_end {
            clear = clear.max(q.done.saturating_sub(surge_end));
        }
    }
    let lag = sweep(&mut events, c.share, &mut classes);
    let sec = elapsed as f64 / 1e9;
    let cpu = data
        .cpu
        .map_or(String::new(), |ns| format!("{:.3}", us(ns)));
    let surge = if label.starts_with("overload,") {
        format!("{:.3}", us(clear))
    } else {
        String::new()
    };
    for (i, mut stats) in classes.into_iter().enumerate() {
        let Some(job) = jobs[i] else { continue };
        let baseline = solo[&job];
        let name = if i == BULK { "bulk" } else { "short" };
        let completed = stats.responses.len();
        assert_eq!(stats.offered, stats.rejected + completed);
        assert!(c.limit == 0 || stats.peak <= c.limit as i64);
        stats.waits.sort_unstable();
        stats.responses.sort_unstable();
        let rate = completed as f64 / sec;
        let goodput = stats.on_time as f64 / sec;
        let slowdown = |p| percentile(&stats.responses, p) as f64 / baseline as f64;
        println!(
            concat!(
                "{},{},{},{},{},{},{},{},{:.3},{:.3},{:.3},{},{},{},{},{},{},",
                "{:.3},{:.3},{:.3},{},{:.3},{:.3},{},{},{:.4},{:.4},{},{:.3},",
                "{:.3},{:.3},{},{},{},{},{},{},{}"
            ),
            label,
            c.workers,
            c.duration_ms,
            c.load,
            c.bulk_pct,
            c.share,
            c.limit,
            name,
            us(c.slo[i]),
            us(job.total()),
            us(job.slice),
            job.parts,
            stats.offered,
            stats.offered - stats.rejected,
            stats.rejected,
            completed,
            stats.on_time,
            rate,
            goodput,
            rate * us(job.total()),
            stats.waits.len(),
            us(stats.service),
            us(baseline),
            distribution(&stats.waits),
            distribution(&stats.responses),
            slowdown(500),
            slowdown(990),
            stats.peak,
            us(lag),
            us(elapsed),
            us(elapsed.saturating_sub(horizon)),
            surge,
            data.parks,
            cpu,
            stats.peak_ready,
            data.rounds,
            if data.rounds == 0 {
                "virtual"
            } else {
                super::clock::Clock::NAME
            },
            stats.zero_polls
        );
    }
}

pub fn check() {
    // An immediate self-wake can start again on the same counter tick.
    let mut stats = Class::default();
    stats.record_poll(10, 12, 12);
    stats.record_poll(12, 12, 17);
    assert_eq!(stats.waits, [2, 0]);
    assert_eq!((stats.zero_polls, stats.service), (1, 5));
    assert_eq!(
        distribution(&[1000, 2000, 3000, 4000]),
        "2.000,4.000,4.000,4.000"
    );
    // Both classes active. Short runs for 3 us and bulk for 1 us.
    // The final lag is zero but the maximum is 0.75 us.
    let mut events = [
        (0, 0, 1),
        (0, 1, 1),
        (0, 2, 1),
        (0, 5, 1),
        (3000, 5, -1),
        (3000, 4, 1),
        (4000, 4, -1),
        (3000, 2, -1),
        (3000, 3, 1),
        (4000, 3, -1),
        (4000, 0, -1),
        (4000, 1, -1),
    ];
    assert_eq!(sweep(&mut events, 25, &mut Default::default()), 750);
    let mut parallel = [(0, 2, 1), (0, 3, 1), (4000, 2, -1), (4000, 3, -1)];
    assert_eq!(sweep(&mut parallel, 25, &mut Default::default()), 0);
}
