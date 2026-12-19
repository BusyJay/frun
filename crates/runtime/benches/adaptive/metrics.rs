use super::*;

pub fn metadata(smoke: bool) {
    let command = |name: &str, args: &[&str]| {
        std::process::Command::new(name)
            .args(args)
            .output()
            .ok()
            .filter(|x| x.status.success())
            .map(|x| String::from_utf8_lossy(&x.stdout).trim().to_owned())
            .unwrap_or_else(|| String::from("unknown"))
    };
    let cpu = match std::env::consts::OS {
        "macos" => command("sysctl", &["-n", "machdep.cpu.brand_string"]),
        "linux" => std::fs::read_to_string("/proc/cpuinfo")
            .unwrap_or_default()
            .lines()
            .find_map(|s| s.strip_prefix("model name")?.split_once(':').map(|x| x.1))
            .unwrap_or("unknown")
            .trim()
            .to_owned(),
        _ => std::env::var("PROCESSOR_IDENTIFIER").unwrap_or_default(),
    };
    println!(
        "revision={} os={} arch={} cpu={cpu:?} rustc={:?} rustflags={:?} debug_assertions={} smoke={smoke}",
        std::env::var("FRUN_REVISION")
            .unwrap_or_else(|_| command("git", &["describe", "--always", "--dirty"])),
        std::env::consts::OS,
        std::env::consts::ARCH,
        command("rustc", &["-V"]),
        std::env::var("RUSTFLAGS").unwrap_or_default(),
        cfg!(debug_assertions)
    );
}

#[cfg(any(target_os = "linux", target_os = "macos"))]
fn usage() -> (i128, i128) {
    let mut r = std::mem::MaybeUninit::zeroed();
    // SAFETY: getrusage initializes this correctly sized, aligned output
    // on success. Read it only after checking the return code.
    let r = unsafe {
        assert_eq!(libc::getrusage(libc::RUSAGE_SELF, r.as_mut_ptr()), 0);
        r.assume_init()
    };
    let us = |t: libc::timeval| i128::from(t.tv_sec) * 1_000_000 + i128::from(t.tv_usec);
    let bytes = if cfg!(target_os = "macos") { 1 } else { 1024 };
    (
        us(r.ru_utime) + us(r.ru_stime),
        i128::from(r.ru_maxrss) * bytes,
    )
}

pub fn measure(run: impl FnOnce()) {
    #[cfg(any(target_os = "linux", target_os = "macos"))]
    let before = usage();
    run();
    #[cfg(any(target_os = "linux", target_os = "macos"))]
    {
        let (cpu, rss) = usage();
        println!("cpu_us={} process_peak_rss_bytes={rss}", cpu - before.0);
    }
}

pub fn burst_delays(
    (arrival, submit, poll): (Instant, Instant, Instant),
) -> (Instant, [Duration; 3]) {
    assert!(arrival <= submit && submit <= poll);
    (poll, [poll - arrival, submit - arrival, poll - submit])
}

fn percentiles(times: &mut [Duration]) -> (u128, u128) {
    times.sort_unstable();
    let p = |q: usize| times[(times.len() * q).div_ceil(100) - 1].as_nanos();
    (p(50), p(99))
}

pub fn latency<const N: usize>(
    name: &str,
    workers: usize,
    loaded: bool,
    epoch: Instant,
    metrics: [&str; N],
    samples: impl ExactSizeIterator<Item = (Instant, [Duration; N])>,
) {
    let n = samples.len();
    let mut last = epoch;
    let mut times = metrics.map(|_| Vec::with_capacity(n));
    for (at, delays) in samples {
        last = last.max(at);
        for (column, delay) in times.iter_mut().zip(delays) {
            column.push(delay);
        }
    }
    print!("{name} workers={workers} loaded={loaded} offered={n} accepted={n} completed={n}");
    for (metric, mut column) in metrics.into_iter().zip(times) {
        let (p50, p99) = percentiles(&mut column);
        let sep = if metric.is_empty() { "" } else { "_" };
        print!(" {metric}{sep}p50_ns={p50} {metric}{sep}p99_ns={p99}");
    }
    println!(" per_sec={:.1}", n as f64 / (last - epoch).as_secs_f64());
}

#[derive(Default)]
struct Service {
    charged: u128,
    max_wait: Duration,
    edges: Vec<(Instant, i64, i64)>,
}

impl Service {
    fn record(&mut self, ready: Instant, poll: &Sample) {
        assert!(ready <= poll.start && poll.start <= poll.end);
        self.max_wait = self.max_wait.max(poll.start - ready);
        self.charged += u128::from(poll.service_ns);
        self.edges
            .extend([(ready, 1, 0), (poll.start, -1, 1), (poll.end, 0, -1)]);
    }

    // Merge overlapping worker intervals. A gap ends when service begins
    // anywhere or the class has no runnable job. Group equal timestamps.
    fn gap(&mut self) -> Duration {
        self.edges.sort_unstable_by_key(|e| e.0);
        let (mut queued, mut running) = (0, 0);
        let mut gap = Duration::ZERO;
        let mut start = None;
        for group in self.edges.chunk_by(|a, b| a.0 == b.0) {
            let at = group[0].0;
            for &(_, q, r) in group {
                queued += q;
                running += r;
            }
            if queued > 0 && running == 0 {
                start.get_or_insert(at);
            } else if let Some(first) = start.take() {
                gap = gap.max(at - first);
            }
        }
        assert_eq!((queued, running), (0, 0));
        gap
    }
}

// A class is runnable while any job is waiting or running. Starting a
// poll transfers one job between those states without changing the sum.
fn competition(classes: &[Service; 3]) -> Vec<(Instant, Instant)> {
    let mut edges = Vec::new();
    for (i, class) in classes.iter().enumerate() {
        for &(at, queued, running) in &class.edges {
            let delta = queued + running;
            if delta != 0 {
                edges.push((at, i, delta));
            }
        }
    }
    edges.sort_unstable_by_key(|e| e.0);
    let mut runnable = [0; 3];
    let mut windows = Vec::new();
    let mut start = None;
    for group in edges.chunk_by(|a, b| a.0 == b.0) {
        let at = group[0].0;
        for &(_, i, delta) in group {
            runnable[i] += delta;
        }
        if runnable.iter().all(|&n| n > 0) {
            start.get_or_insert(at);
        } else if let Some(first) = start.take() {
            windows.push((first, at));
        }
    }
    assert_eq!(runnable, [0; 3]);
    windows
}

fn contended_charge(poll: &Sample, windows: &[(Instant, Instant)]) -> u128 {
    let span = (poll.end - poll.start).as_nanos();
    if span == 0 {
        return 0;
    }
    let first = windows.partition_point(|&(_, end)| end <= poll.start);
    let mut overlap = 0;
    for &(start, end) in &windows[first..] {
        if start >= poll.end {
            break;
        }
        overlap += (end.min(poll.end) - start.max(poll.start)).as_nanos();
    }
    // Prorate the scheduler's charge over the traced interval. Round
    // only once even when this poll crosses several disjoint windows.
    (u128::from(poll.service_ns) * overlap + span / 2) / span
}

pub fn shares(epoch: Instant, mut ready: Vec<Instant>, mut events: Vec<Sample>) {
    let mut classes: [Service; 3] = Default::default();
    events.sort_by_key(|p| p.start);
    let mut last = epoch;
    for poll in &events {
        let i = poll.id;
        classes[poll.class as usize].record(ready[i], poll);
        ready[i] = poll.end;
        last = last.max(poll.end);
    }
    let windows = competition(&classes);
    let contended_ns: u128 = windows.iter().map(|&(a, b)| (b - a).as_nanos()).sum();
    let mut contended = [0; 3];
    for poll in &events {
        contended[poll.class as usize] += contended_charge(poll, &windows);
    }
    let contended_total: u128 = contended.iter().sum();
    let jobs = ready.len();
    println!(
        "mixed workers=2 offered={jobs} accepted={jobs} completed={jobs} elapsed_ns={} contended_elapsed_ns={contended_ns}",
        (last - epoch).as_nanos()
    );
    let total: u128 = classes.iter().map(|s| s.charged).sum();
    for ((name, mut s), charge) in ["fresh", "short", "long"]
        .into_iter()
        .zip(classes)
        .zip(contended)
    {
        let gap = s.gap();
        assert!(charge <= s.charged);
        let share = if contended_total == 0 {
            "unavailable".to_owned()
        } else {
            format!("{:.6}", charge as f64 / contended_total as f64)
        };
        println!(
            "class={name} charged_ns={} share={:.6} contended_charged_ns={charge} contended_share={share} max_gap_ns={} max_ready_to_poll_ns={}",
            s.charged,
            s.charged as f64 / total as f64,
            gap.as_nanos(),
            s.max_wait.as_nanos()
        );
    }
}

fn settled_after(change: Instant, estimates: Vec<(Instant, Duration)>) -> Option<u128> {
    let mut since = None;
    for (at, value) in estimates {
        if at < change {
            continue;
        }
        if (Duration::from_micros(240)..=Duration::from_micros(400)).contains(&value) {
            let start = *since.get_or_insert(at);
            if at - start >= Duration::from_millis(200) {
                return Some((start - change).as_millis());
            }
        } else {
            since = None;
        }
    }
    None
}

pub fn settling(change: Instant, estimates: Vec<(Instant, Duration)>) {
    let settled = settled_after(change, estimates);
    println!(
        "step target_us=240..400 hold_ms=200 settle_ms={}",
        settled.map_or_else(|| "unsettled".to_owned(), |n| n.to_string())
    );
}

// Check the reducers on deterministic input in the CI smoke run.
pub fn check() {
    let base = Instant::now();
    let at = |ms| base + Duration::from_millis(ms);
    let (_, delays) = burst_delays((at(0), at(306), at(311)));
    assert_eq!(delays, [311, 306, 5].map(Duration::from_millis));
    let mut values: Vec<_> = (1..=100).rev().map(Duration::from_nanos).collect();
    assert_eq!(percentiles(&mut values), (50, 99));

    // Long runs throughout. Short is ready at 1 and runs only at 9.
    // Consecutive Fresh jobs meet at 3, then the class is absent from 5 to 7.
    let poll = |class, start, end| Sample {
        id: 0,
        class,
        start: at(start),
        end: at(end),
        service_ns: (end - start) * 800_000,
    };
    let long = poll(Class::Long, 0, 10);
    let short = poll(Class::Short, 9, 10);
    let mut classes: [Service; 3] = Default::default();
    classes[Class::Long as usize].record(at(0), &long);
    classes[Class::Short as usize].record(at(1), &short);
    assert!(competition(&classes).is_empty());
    for (ready, start, end) in [(0, 2, 3), (3, 3, 5), (7, 8, 9)] {
        classes[Class::Fresh as usize].record(at(ready), &poll(Class::Fresh, start, end));
    }
    let windows = competition(&classes);
    assert_eq!(windows, [(at(1), at(5)), (at(7), at(9))]);
    assert_eq!(contended_charge(&long, &windows), 4_800_000);
    assert_eq!(contended_charge(&short, &windows), 0);
    assert_eq!(
        contended_charge(&poll(Class::Fresh, 2, 3), &windows),
        800_000
    );

    let mut s = Service::default();
    for (ready, start, end) in [(0, 1, 8), (1, 2, 4), (4, 11, 12), (20, 21, 22)] {
        s.record(
            at(ready),
            &Sample {
                id: 0,
                class: Class::Long,
                start: at(start),
                end: at(end),
                service_ns: (end - start) * 1_000_000,
            },
        );
    }
    // The wait from 4 to 11 overlaps work until 8. The idle period
    // from 12 to 20 has no waiting work and contributes no gap.
    assert_eq!(s.max_wait, Duration::from_millis(7));
    assert_eq!(s.gap(), Duration::from_millis(3));
    let inside = Duration::from_micros(300);
    let samples = vec![
        (at(0), inside),
        (at(150), Duration::ZERO),
        (at(200), inside),
        (at(400), inside),
    ];
    assert_eq!(settled_after(base, samples), Some(200));
}
