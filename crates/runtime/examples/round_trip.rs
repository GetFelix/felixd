//! What running a workload in a worker process costs against running it in
//! this one (#379), measured in pairs on the same machine:
//!
//! - compiling each example workload;
//! - stepping the counter with payloads of 64 B, 4 KiB, 64 KiB and 1 MiB;
//! - a snapshot and a restore of about 3, 18 and 258 MiB of state;
//! - the resident memory of a worker that holds one counter instance.
//!
//! `cargo run --release -p felixd-runtime --example round_trip` prints one
//! line per measurement: in process, in a worker, and the ratio. The worker
//! is this program again, `round_trip serve-worker`, in the worker's
//! sandbox on Linux.

#[path = "support/engine.rs"]
#[allow(dead_code, reason = "the determinism example uses the rest")]
mod engine;

use std::process::ExitCode;
use std::time::{Duration, Instant};

use engine::{Engine, Instance, Remote, input};
use felixd_runtime::{Limits, Runtime};

/// The example workloads whose compile time is measured.
const COMPILED: [&str; 4] = ["counter", "window", "numeric", "faulty"];

/// Payload sizes stepped, and how many steps of each.
const PAYLOADS: [(usize, u64); 4] = [
    (64, 20_000),
    (4 << 10, 20_000),
    (64 << 10, 2_000),
    (1 << 20, 200),
];

/// Snapshot sizes, as the faulty workload's `wide:<n>` chunks of 3 MiB.
const WIDE: [u64; 3] = [1, 6, 86];

/// Each timing is the best of this many runs, to leave out a busy moment.
const RUNS: usize = 3;

fn main() -> ExitCode {
    let args: Vec<String> = std::env::args().skip(1).collect();
    let result = match args.as_slice() {
        [] => measure(),
        [command] if command == "serve-worker" => {
            felixd_runtime::worker::serve_stdin().map_err(|e| format!("{e:#}"))
        }
        _ => Err("usage: round_trip".to_owned()),
    };
    match result {
        Ok(()) => ExitCode::SUCCESS,
        Err(e) => {
            eprintln!("round_trip: {e}");
            ExitCode::FAILURE
        }
    }
}

fn local() -> Result<Engine, String> {
    let runtime = Runtime::new().map_err(|e| format!("start the runtime: {e}"))?;
    Ok(Engine::Local(runtime, Vec::new()))
}

fn worker() -> Result<Engine, String> {
    Ok(Engine::Worker(Remote::start()?))
}

/// Limits big enough for the largest snapshot here.
fn limits() -> Limits {
    Limits {
        fuel_per_call: 10_000_000_000,
        max_memory_bytes: 1 << 30,
        snapshot_fuel: 100_000_000_000,
    }
}

/// The best of [`RUNS`] timings of `run`.
fn best(mut run: impl FnMut() -> Result<Duration, String>) -> Result<Duration, String> {
    let mut best = Duration::MAX;
    for _ in 0..RUNS {
        best = best.min(run()?);
    }
    Ok(best)
}

fn line(what: &str, local: Duration, worker: Duration, unit: &str, per: f64) {
    let (l, w) = (local.as_secs_f64() / per, worker.as_secs_f64() / per);
    println!(
        "{what:<34} in process {:>10.1} {unit}   worker {:>10.1} {unit}   worker/in process {:>5.2}",
        l * 1e6,
        w * 1e6,
        w / l
    );
}

fn measure() -> Result<(), String> {
    println!(
        "round_trip under wasmtime {} on {}, best of {RUNS}",
        felixd_runtime::WASMTIME_VERSION,
        std::env::consts::ARCH
    );
    for name in COMPILED {
        let bytes = felixd_testkit::workload(name);
        let time = |make: fn() -> Result<Engine, String>| {
            best(|| {
                let mut engine = make()?;
                let started = Instant::now();
                engine.compile(name, &bytes)?;
                Ok(started.elapsed())
            })
        };
        line(
            &format!("compile {name}"),
            time(local)?,
            time(worker)?,
            "µs",
            1.0,
        );
    }
    let counter = felixd_testkit::workload("counter");
    for (size, steps) in PAYLOADS {
        let payload = vec![b'7'; size];
        let time = |make: fn() -> Result<Engine, String>| {
            let mut engine = make()?;
            engine.compile("counter", &counter)?;
            best(|| {
                let mut wl = engine.fresh("counter", limits())?;
                let started = Instant::now();
                for offset in 0..steps {
                    engine
                        .step(&mut wl, input(offset, &payload))?
                        .map_err(|e| format!("step: {e}"))?;
                }
                Ok(started.elapsed())
            })
        };
        line(
            &format!("step counter, {} payload", bytes(size)),
            time(local)?,
            time(worker)?,
            "µs/step",
            steps as f64,
        );
    }
    let faulty = felixd_testkit::workload("faulty");
    for wide in WIDE {
        let mut timings = Vec::new();
        for make in [local as fn() -> Result<Engine, String>, worker] {
            let mut engine = make()?;
            engine.compile("faulty", &faulty)?;
            let mut wl = engine.fresh("faulty", limits())?;
            let fill = format!("wide:{wide}");
            engine
                .step(&mut wl, input(0, fill.as_bytes()))?
                .map_err(|e| format!("step: {e}"))?;
            let mut chunks = Vec::new();
            let snapshot = best(|| {
                let started = Instant::now();
                chunks = engine
                    .snapshot(&mut wl)?
                    .map_err(|e| format!("snapshot: {e}"))?;
                Ok(started.elapsed())
            })?;
            let restore = best(|| {
                let mut fresh = engine.fresh("faulty", limits())?;
                let started = Instant::now();
                engine
                    .restore(&mut fresh, &chunks)?
                    .map_err(|e| format!("restore: {e}"))?;
                Ok(started.elapsed())
            })?;
            let size: usize = chunks.iter().map(Vec::len).sum();
            timings.push((snapshot, restore, size));
        }
        let size = bytes(timings[0].2);
        line(
            &format!("snapshot {size}"),
            timings[0].0,
            timings[1].0,
            "µs",
            1.0,
        );
        line(
            &format!("restore {size}"),
            timings[0].1,
            timings[1].1,
            "µs",
            1.0,
        );
    }
    idle_memory(&counter)
}

/// The resident memory of a worker that holds one counter instance, from
/// its `/proc` status.
fn idle_memory(counter: &[u8]) -> Result<(), String> {
    let mut engine = worker()?;
    engine.compile("counter", counter)?;
    let mut wl: Instance = engine.fresh("counter", Limits::default())?;
    engine
        .step(&mut wl, input(0, b"1"))?
        .map_err(|e| format!("step: {e}"))?;
    let Engine::Worker(remote) = &engine else {
        unreachable!("a worker engine")
    };
    match remote.resident_bytes() {
        Some(rss) => println!("idle worker with one counter: {} resident", bytes(rss)),
        None => println!("idle worker with one counter: resident memory unknown here"),
    }
    Ok(())
}

fn bytes(n: usize) -> String {
    match n {
        n if n >= 1 << 20 => format!("{} MiB", n >> 20),
        n if n >= 1 << 10 => format!("{} KiB", n >> 10),
        n => format!("{n} B"),
    }
}
