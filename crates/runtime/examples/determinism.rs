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
//! cargo run -p felixd-runtime --example determinism -- digest-worker DIR > worker.txt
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
//!
//! `digest-worker` does the same through a worker (#379), served on a thread
//! and sent the frames an agent sends, with every answer checked as an agent
//! checks it. Its lines must match `digest`'s on the same host.

use std::fmt::Write as _;
use std::io::{Read, Write as _};
use std::os::unix::net::UnixStream;
use std::path::{Path, PathBuf};
use std::process::ExitCode;

use felixd_core::snapshot::sha256;
use felixd_core::spec::{Effects, RunsUnder};
use felixd_core::worker::{self, Answer, Call, HEADER_BYTES, Header, InFlight, StepCheck};
use felixd_runtime::{Compiled, Input, Limits, Runtime, Stepped, Workload, WorkloadError};

/// The workloads replayed, in the order the digest lists them.
const WORKLOADS: [&str; 4] = ["counter", "window", "numeric", "faulty"];
/// How many inputs apart the snapshots are.
const SNAPSHOT_EVERY: u64 = 64;

fn main() -> ExitCode {
    let args: Vec<String> = std::env::args().skip(1).collect();
    let result = match args.as_slice() {
        [command, dir] if command == "components" => components(Path::new(dir)),
        [command, dir] if command == "digest" => digest(Path::new(dir), false),
        [command, dir] if command == "digest-worker" => digest(Path::new(dir), true),
        // The worker `digest-worker` starts: this program again, serving its
        // stdin in the worker's sandbox, as `felixd worker` does.
        [command] if command == "serve-worker" => {
            felixd_runtime::worker::serve_stdin().map_err(|e| format!("{e:#}"))
        }
        _ => Err(
            "usage: determinism components DIR | determinism digest DIR | determinism digest-worker DIR"
                .to_string(),
        ),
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

/// Where the workloads run: in this process, or in a worker on a thread.
enum Engine {
    Local(Runtime, Vec<(String, Compiled)>),
    Worker(Remote),
}

/// An instance, in this process or a worker.
enum Instance {
    Local(Box<Workload>),
    Worker(u64),
}

impl Engine {
    fn compile(&mut self, name: &str, bytes: &[u8]) -> Result<(), String> {
        match self {
            Engine::Local(runtime, compiled) => {
                let c = runtime
                    .compile(bytes)
                    .map_err(|e| format!("compile {name}: {e}"))?;
                compiled.push((name.to_owned(), c));
            }
            Engine::Worker(remote) => {
                let module = felixd_core::module::hash(bytes);
                remote.modules.push((name.to_owned(), module.clone()));
                match remote.call(Call::Compile {
                    module,
                    bytes: bytes.to_vec(),
                })? {
                    Answer::Compiled { .. } => {}
                    other => return Err(format!("compile {name}: {other:?}")),
                }
            }
        }
        Ok(())
    }

    fn fresh(&mut self, module: &str, limits: Limits) -> Result<Instance, String> {
        match self {
            Engine::Local(runtime, compiled) => {
                let (_, c) = compiled
                    .iter()
                    .find(|(n, _)| n == module)
                    .expect("compiled");
                runtime
                    .instantiate(c, limits)
                    .map(|w| Instance::Local(Box::new(w)))
                    .map_err(|e| format!("instantiate {module}: {e}"))
            }
            Engine::Worker(remote) => {
                let (_, key) = remote
                    .modules
                    .iter()
                    .find(|(n, _)| n == module)
                    .expect("compiled")
                    .clone();
                remote.next_instance += 1;
                let id = remote.next_instance;
                remote.limits = limits;
                match remote.call(Call::Instantiate {
                    instance: id,
                    module: key,
                    under: RunsUnder {
                        limits,
                        effects: Effects::default(),
                    },
                })? {
                    Answer::Instantiated => Ok(Instance::Worker(id)),
                    other => Err(format!("instantiate {module}: {other:?}")),
                }
            }
        }
    }

    fn step(
        &mut self,
        wl: &mut Instance,
        input: Input<'_>,
    ) -> Result<Result<Stepped, WorkloadError>, String> {
        match (self, wl) {
            (Engine::Local(..), Instance::Local(w)) => Ok(w.step(input)),
            (Engine::Worker(remote), Instance::Worker(id)) => {
                let under = RunsUnder {
                    limits: remote.limits,
                    effects: Effects::default(),
                };
                let answer = remote.call(Call::Step {
                    instance: *id,
                    input: worker::Input {
                        stream: input.stream.to_owned(),
                        incarnation: input.incarnation,
                        offset: input.offset,
                        timestamp_micros: input.timestamp_micros,
                        key: input.key.map(<[u8]>::to_vec),
                        payload: input.payload.to_vec(),
                        publisher: input.publisher.map(str::to_owned),
                        response: input.response.cloned(),
                    },
                })?;
                match answer {
                    Answer::Stepped(step) => {
                        worker::check_stepped(
                            &step,
                            StepCheck {
                                under: &under,
                                outstanding: 0,
                                answers_outstanding: false,
                            },
                        )
                        .map_err(|e| e.to_string())?;
                        Ok(Ok(step.stepped))
                    }
                    Answer::Failed(error) => Ok(Err(error)),
                    other => Err(format!("a step answered {other:?}")),
                }
            }
            _ => unreachable!("an instance of another engine"),
        }
    }

    fn snapshot(
        &mut self,
        wl: &mut Instance,
    ) -> Result<Result<Vec<Vec<u8>>, WorkloadError>, String> {
        match (self, wl) {
            (Engine::Local(..), Instance::Local(w)) => Ok(w.snapshot()),
            (Engine::Worker(remote), Instance::Worker(id)) => {
                match remote.call(Call::Snapshot { instance: *id })? {
                    Answer::Done => {}
                    Answer::Failed(error) => return Ok(Err(error)),
                    other => return Err(format!("a snapshot answered {other:?}")),
                }
                let mut pull = worker::SnapshotPull::new();
                let mut chunks = Vec::new();
                loop {
                    let answer = remote.call(Call::NextChunk { instance: *id })?;
                    if pull.next(&answer).map_err(|e| e.to_string())?.is_none() {
                        return Ok(Ok(chunks));
                    }
                    if let Answer::Chunk(chunk) = answer {
                        chunks.push(chunk);
                    }
                }
            }
            _ => unreachable!("an instance of another engine"),
        }
    }

    fn restore(
        &mut self,
        wl: &mut Instance,
        chunks: &[Vec<u8>],
    ) -> Result<Result<(), WorkloadError>, String> {
        match (self, wl) {
            (Engine::Local(..), Instance::Local(w)) => {
                let refs: Vec<&[u8]> = chunks.iter().map(Vec::as_slice).collect();
                Ok(w.restore(&refs))
            }
            (Engine::Worker(remote), Instance::Worker(id)) => {
                let call = remote.next_call;
                remote.next_call += 1;
                remote.send(
                    call,
                    &Call::Restore {
                        instance: *id,
                        chunks: chunks.len() as u32,
                    },
                )?;
                for chunk in chunks {
                    remote.send(call, &Call::RestoreChunk(chunk.clone()))?;
                }
                match remote.answer(call, worker::Kind::Restore)? {
                    Answer::Done => Ok(Ok(())),
                    Answer::Failed(error) => Ok(Err(error)),
                    other => Err(format!("a restore answered {other:?}")),
                }
            }
            _ => unreachable!("an instance of another engine"),
        }
    }

    fn inspect(&mut self, wl: &mut Instance) -> Result<Result<String, WorkloadError>, String> {
        match (self, wl) {
            (Engine::Local(..), Instance::Local(w)) => Ok(w.inspect()),
            (Engine::Worker(remote), Instance::Worker(id)) => {
                match remote.call(Call::Inspect { instance: *id })? {
                    Answer::Inspected(text) => Ok(Ok(text)),
                    Answer::Failed(error) => Ok(Err(error)),
                    other => Err(format!("an inspect answered {other:?}")),
                }
            }
            _ => unreachable!("an instance of another engine"),
        }
    }
}

/// A worker process, this program run as `serve-worker`, in the worker's
/// sandbox on Linux, driven as an agent drives one: each answer's header is
/// admitted against the call before its body is read, and the body is
/// checked against the call. A system call the sandbox does not allow kills
/// the worker, and the digest fails.
struct Remote {
    channel: UnixStream,
    _worker: Worker,
    next_call: u64,
    next_instance: u64,
    modules: Vec<(String, String)>,
    limits: Limits,
}

/// The worker process, killed when the remote is dropped.
struct Worker(std::process::Child);

impl Drop for Worker {
    fn drop(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}

impl Remote {
    fn start() -> Result<Remote, String> {
        let (ours, theirs) = UnixStream::pair().map_err(|e| e.to_string())?;
        let exe = std::env::current_exe().map_err(|e| e.to_string())?;
        let child = std::process::Command::new(exe)
            .arg("serve-worker")
            .env_clear()
            .stdin(std::os::fd::OwnedFd::from(theirs))
            .spawn()
            .map_err(|e| format!("starting the worker: {e}"))?;
        let mut remote = Remote {
            channel: ours,
            _worker: Worker(child),
            next_call: 0,
            next_instance: 0,
            modules: Vec::new(),
            limits: Limits::default(),
        };
        let build = felixd_runtime::worker::build_id();
        let ready = remote.call(Call::Hello {
            abi: felixd_runtime::abi(),
            build: build.clone(),
            threads: 1,
        })?;
        let sandbox = worker::check_ready(&ready, &felixd_runtime::abi(), &build)
            .map_err(|e| e.to_string())?;
        if cfg!(target_os = "linux") && !(sandbox.no_new_privs && sandbox.seccomp) {
            return Err(format!("the worker's sandbox is missing: {sandbox:?}"));
        }
        Ok(remote)
    }

    fn send(&mut self, call: u64, frame: &Call) -> Result<(), String> {
        let bytes = worker::encode_call(call, frame).map_err(|e| e.to_string())?;
        self.channel.write_all(&bytes).map_err(|e| e.to_string())
    }

    fn answer(&mut self, call: u64, kind: worker::Kind) -> Result<Answer, String> {
        let mut in_flight = InFlight::new();
        in_flight.sent(call, kind);
        let mut head = [0; HEADER_BYTES];
        self.channel
            .read_exact(&mut head)
            .map_err(|e| e.to_string())?;
        let header = Header::read(&head).map_err(|e| e.to_string())?;
        let kind = in_flight.admit(&header).map_err(|e| e.to_string())?;
        let mut body = vec![0; header.body];
        self.channel
            .read_exact(&mut body)
            .map_err(|e| e.to_string())?;
        let answer = worker::decode_answer(&header, body).map_err(|e| e.to_string())?;
        worker::check_answer(kind, &answer).map_err(|e| e.to_string())?;
        Ok(answer)
    }

    fn call(&mut self, frame: Call) -> Result<Answer, String> {
        let call = self.next_call;
        self.next_call += 1;
        self.send(call, &frame)?;
        self.answer(call, frame.kind())
    }
}

/// Runs `inputs` through `module` under `limits`, snapshotting every
/// [`SNAPSHOT_EVERY`] inputs and carrying on from a restored instance. Stops
/// at the first failure.
fn replay(
    (engine, out): (&mut Engine, &mut Digest),
    module: &str,
    name: &str,
    limits: Limits,
    inputs: &[Vec<u8>],
) -> Result<(), String> {
    let mut wl = engine.fresh(module, limits)?;
    for (offset, payload) in (0..).zip(inputs) {
        match engine.step(&mut wl, input(offset, payload))? {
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
            let chunks = engine
                .snapshot(&mut wl)?
                .map_err(|e| format!("snapshot {name} at {offset}: {e}"))?;
            out.line(format!(
                "{name} {offset} snapshot {}",
                chunks_digest(&chunks)
            ));
            wl = engine.fresh(module, limits)?;
            engine
                .restore(&mut wl, &chunks)?
                .map_err(|e| format!("restore {name} at {offset}: {e}"))?;
            let again = engine
                .snapshot(&mut wl)?
                .map_err(|e| format!("snapshot {name} after restore at {offset}: {e}"))?;
            if again != chunks {
                return Err(format!(
                    "{name} at {offset}: a restored instance snapshots differently"
                ));
            }
        }
    }
    let inspect = engine
        .inspect(&mut wl)?
        .map_err(|e| format!("inspect {name}: {e}"))?;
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

fn digest(dir: &Path, in_worker: bool) -> Result<(), String> {
    eprintln!(
        "determinism: replaying under wasmtime {} on {}{}",
        felixd_runtime::WASMTIME_VERSION,
        std::env::consts::ARCH,
        if in_worker { ", in a worker" } else { "" }
    );
    let mut engine = if in_worker {
        Engine::Worker(Remote::start()?)
    } else {
        Engine::Local(
            Runtime::new().map_err(|e| format!("start the runtime: {e}"))?,
            Vec::new(),
        )
    };
    let mut out = Digest { lines: Vec::new() };
    for name in WORKLOADS {
        let from = path(dir, name);
        let bytes = std::fs::read(&from).map_err(|e| format!("read {}: {e}", from.display()))?;
        out.line(format!("{name} module {}", hex(&sha256(&bytes))));
        engine.compile(name, &bytes)?;
    }
    let e = &mut engine;
    let defaults = Limits::default();
    let counter_inputs: Vec<Vec<u8>> = (0..300u32).map(|i| i.to_le_bytes().to_vec()).collect();
    replay(
        (e, &mut out),
        "counter",
        "counter",
        defaults,
        &counter_inputs,
    )?;
    replay(
        (e, &mut out),
        "window",
        "window",
        defaults,
        &window_inputs(),
    )?;
    replay(
        (e, &mut out),
        "numeric",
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
    replay((e, &mut out), "numeric", "numeric-fuel", fuel, &loops)?;
    // Where memory runs out: a page at a time under a small cap.
    let memory = Limits {
        max_memory_bytes: 4 << 20,
        ..defaults
    };
    let pages: Vec<Vec<u8>> = (0..200)
        .map(|_| [vec![2], 1u32.to_le_bytes().to_vec()].concat())
        .collect();
    replay((e, &mut out), "numeric", "numeric-memory", memory, &pages)?;
    // Traps that depend only on the inputs, each on a fresh instance.
    for case in ["trap", "poison", "spin", "grow"] {
        let name = format!("faulty-{case}");
        let inputs = [b"hello".to_vec(), case.as_bytes().to_vec()];
        replay((e, &mut out), "faulty", &name, defaults, &inputs)?;
    }

    let total = hex(&sha256(out.lines.join("\n").as_bytes()));
    out.line(format!("total {total}"));
    Ok(())
}
