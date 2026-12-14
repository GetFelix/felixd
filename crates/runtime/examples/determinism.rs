//! Replays a fixed set of inputs through the example workloads and prints a
//! digest of every output, snapshot and failure, one line each (#62).
//!
//! CI runs it on x86_64 and on aarch64 with the same components and compares
//! the two files: the instruction set comes out of the determinism ABI only
//! once they match (design.md, Determinism). The lines name nothing about the
//! host, so a byte for byte comparison is the check.
//!
//! ```text
//! cargo run -p felixd-runtime --example determinism -- components DIR
//! cargo run -p felixd-runtime --example determinism -- digest DIR > digest.txt
//! ```
//!
//! `components` builds the workloads into `DIR`, once, so both hosts run the
//! same bytes. `digest` replays them. Each workload starts on a fresh
//! instance, takes a snapshot every [`SNAPSHOT_EVERY`] inputs and carries on
//! from a fresh instance restored from it, as a node does after a snapshot
//! point. A second pass under small limits finds the input where fuel and
//! memory run out. Stack depth is left out: how deep a guest gets before it
//! overflows depends on the instruction set by design, which is why the
//! identifier still names it.

use std::fmt::Write as _;
use std::path::{Path, PathBuf};
use std::process::ExitCode;

use felixd_core::snapshot::sha256;
use felixd_runtime::{Compiled, Input, Limits, Runtime, Workload, WorkloadError};

/// The workloads replayed, in the order the digest lists them.
const WORKLOADS: [&str; 4] = ["counter", "window", "numeric", "faulty"];
/// How many inputs apart the snapshots are.
const SNAPSHOT_EVERY: u64 = 64;

fn main() -> ExitCode {
    let args: Vec<String> = std::env::args().skip(1).collect();
    let result = match args.as_slice() {
        [command, dir] if command == "components" => components(Path::new(dir)),
        [command, dir] if command == "digest" => digest(Path::new(dir)),
        _ => Err("usage: determinism components DIR | determinism digest DIR".to_string()),
    };
    match result {
        Ok(()) => ExitCode::SUCCESS,
        Err(e) => {
            eprintln!("determinism: {e}");
            ExitCode::FAILURE
        }
    }
}

fn path(dir: &Path, name: &str) -> PathBuf {
    dir.join(format!("{name}.wasm"))
}

fn components(dir: &Path) -> Result<(), String> {
    std::fs::create_dir_all(dir).map_err(|e| format!("create {}: {e}", dir.display()))?;
    for name in WORKLOADS {
        let to = path(dir, name);
        std::fs::write(&to, felixd_testkit::workload(name))
            .map_err(|e| format!("write {}: {e}", to.display()))?;
    }
    Ok(())
}

fn hex(bytes: &[u8]) -> String {
    bytes.iter().fold(String::new(), |mut s, b| {
        let _ = write!(s, "{b:02x}");
        s
    })
}

/// The digest of a snapshot's chunks, each with its length so that chunk
/// boundaries count.
fn chunks_digest(chunks: &[Vec<u8>]) -> String {
    let mut all = Vec::new();
    for chunk in chunks {
        all.extend((chunk.len() as u64).to_be_bytes());
        all.extend(chunk);
    }
    hex(&sha256(&all))
}

struct Digest {
    lines: Vec<String>,
}

impl Digest {
    fn line(&mut self, line: String) {
        println!("{line}");
        self.lines.push(line);
    }
}

fn input(offset: u64, payload: &[u8]) -> Input<'_> {
    Input {
        stream: "in",
        incarnation: 0,
        offset,
        timestamp_micros: offset * 1000,
        key: None,
        payload,
        publisher: None,
        response: None,
    }
}

/// Runs `inputs` through `compiled` under `limits`, snapshotting every
/// [`SNAPSHOT_EVERY`] inputs and carrying on from a restored instance. Stops
/// at the first failure.
fn replay(
    (runtime, out): (&Runtime, &mut Digest),
    compiled: &Compiled,
    name: &str,
    limits: Limits,
    inputs: &[Vec<u8>],
) -> Result<(), String> {
    let fresh = || {
        runtime
            .instantiate(compiled, limits)
            .map_err(|e| format!("instantiate {name}: {e}"))
    };
    let mut wl: Workload = fresh()?;
    for (offset, payload) in (0..).zip(inputs) {
        match wl.step(input(offset, payload)) {
            Ok(stepped) => {
                let digest = hex(&sha256(format!("{stepped:?}").as_bytes()));
                out.line(format!("{name} {offset} step {digest}"));
            }
            Err(WorkloadError::Failed(failure)) => {
                out.line(format!("{name} {offset} failed {:?}", failure.kind));
                return Ok(());
            }
            Err(e) => return Err(format!("{name} at {offset}: {e}")),
        }
        if (offset + 1) % SNAPSHOT_EVERY == 0 {
            let chunks = wl
                .snapshot()
                .map_err(|e| format!("snapshot {name} at {offset}: {e}"))?;
            out.line(format!(
                "{name} {offset} snapshot {}",
                chunks_digest(&chunks)
            ));
            wl = fresh()?;
            let refs: Vec<&[u8]> = chunks.iter().map(Vec::as_slice).collect();
            wl.restore(&refs)
                .map_err(|e| format!("restore {name} at {offset}: {e}"))?;
            let again = wl
                .snapshot()
                .map_err(|e| format!("snapshot {name} after restore at {offset}: {e}"))?;
            if again != chunks {
                return Err(format!(
                    "{name} at {offset}: a restored instance snapshots differently"
                ));
            }
        }
    }
    let inspect = wl.inspect().map_err(|e| format!("inspect {name}: {e}"))?;
    out.line(format!(
        "{name} inspect {}",
        hex(&sha256(inspect.as_bytes()))
    ));
    Ok(())
}

/// A small deterministic generator, so the inputs are the same everywhere
/// without a file to carry.
struct Lcg(u64);

impl Lcg {
    fn next(&mut self) -> u32 {
        self.0 = self
            .0
            .wrapping_mul(6_364_136_223_846_793_005)
            .wrapping_add(1_442_695_040_888_963_407);
        (self.0 >> 32) as u32
    }
}

/// Bit patterns that floating point code gets wrong when it is going to:
/// signed zeros, infinities, NaNs of either sign with and without a payload,
/// signalling NaNs, subnormals and the extremes.
const SPECIAL: [u32; 14] = [
    0x0000_0000,
    0x8000_0000,
    0x7f80_0000,
    0xff80_0000,
    0x7fc0_0000,
    0xffc0_0000,
    0x7f80_0001,
    0xffbf_ffff,
    0x7fc1_2345,
    0x0000_0001,
    0x807f_ffff,
    0x7f7f_ffff,
    0x3f80_0000,
    0xbf80_0000,
];

fn float(rng: &mut Lcg) -> f32 {
    match rng.next() % 4 {
        0 => f32::from_bits(SPECIAL[rng.next() as usize % SPECIAL.len()]),
        // Any bits at all, so NaN payloads of every kind.
        1 => f32::from_bits(rng.next()),
        _ => (rng.next() % 2001) as f32 / 1000.0 - 1.0,
    }
}

fn numeric_inputs() -> Vec<Vec<u8>> {
    let mut rng = Lcg(62);
    (0..2_000)
        .map(|i| match i % 50 {
            // A loop, to spend fuel the same way on every host.
            7 => [vec![1], (rng.next() % 5_000).to_le_bytes().to_vec()].concat(),
            // A page of memory now and then.
            23 => [vec![2], 1u32.to_le_bytes().to_vec()].concat(),
            // An input it rejects.
            41 => vec![9, 9],
            _ => {
                let mut payload = vec![0];
                for _ in 0..9 {
                    payload.extend(float(&mut rng).to_le_bytes());
                }
                payload
            }
        })
        .collect()
}

fn window_inputs() -> Vec<Vec<u8>> {
    let mut inputs: Vec<Vec<u8>> = (0..500u64)
        .map(|i| {
            let mut r = (i * 1_300).to_le_bytes().to_vec();
            r.extend(((i as i64 * 37) % 101 - 50).to_le_bytes());
            r
        })
        .collect();
    inputs.push(vec![1, 2, 3]);
    inputs
}

fn digest(dir: &Path) -> Result<(), String> {
    eprintln!(
        "determinism: replaying under wasmtime {} on {}",
        felixd_runtime::WASMTIME_VERSION,
        std::env::consts::ARCH
    );
    let runtime = Runtime::new().map_err(|e| format!("start the runtime: {e}"))?;
    let mut out = Digest { lines: Vec::new() };
    let mut compiled = Vec::new();
    for name in WORKLOADS {
        let from = path(dir, name);
        let bytes = std::fs::read(&from).map_err(|e| format!("read {}: {e}", from.display()))?;
        out.line(format!("{name} module {}", hex(&sha256(&bytes))));
        let c = runtime
            .compile(&bytes)
            .map_err(|e| format!("compile {name}: {e}"))?;
        compiled.push(c);
    }
    let [counter, window, numeric, faulty] = compiled.as_slice() else {
        unreachable!("one compiled component per workload");
    };
    let defaults = Limits::default();
    let counter_inputs: Vec<Vec<u8>> = (0..300u32).map(|i| i.to_le_bytes().to_vec()).collect();
    replay(
        (&runtime, &mut out),
        counter,
        "counter",
        defaults,
        &counter_inputs,
    )?;
    replay(
        (&runtime, &mut out),
        window,
        "window",
        defaults,
        &window_inputs(),
    )?;
    replay(
        (&runtime, &mut out),
        numeric,
        "numeric",
        defaults,
        &numeric_inputs(),
    )?;

    // Where fuel runs out: loops of a growing length under a small allowance.
    let fuel = Limits {
        fuel_per_call: 2_000_000,
        ..defaults
    };
    let loops: Vec<Vec<u8>> = (1..200u32)
        .map(|i| [vec![1], (i * 1_000).to_le_bytes().to_vec()].concat())
        .collect();
    replay((&runtime, &mut out), numeric, "numeric-fuel", fuel, &loops)?;
    // Where memory runs out: a page at a time under a small cap.
    let memory = Limits {
        max_memory_bytes: 4 << 20,
        ..defaults
    };
    let pages: Vec<Vec<u8>> = (0..200)
        .map(|_| [vec![2], 1u32.to_le_bytes().to_vec()].concat())
        .collect();
    replay(
        (&runtime, &mut out),
        numeric,
        "numeric-memory",
        memory,
        &pages,
    )?;
    // Traps that depend only on the inputs, each on a fresh instance.
    for case in ["trap", "poison", "spin", "grow"] {
        let name = format!("faulty-{case}");
        let inputs = [b"hello".to_vec(), case.as_bytes().to_vec()];
        replay((&runtime, &mut out), faulty, &name, defaults, &inputs)?;
    }

    let total = hex(&sha256(out.lines.join("\n").as_bytes()));
    out.line(format!("total {total}"));
    Ok(())
}
