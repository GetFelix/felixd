//! What the examples share: an engine that runs workloads in this process
//! or in a worker process, this program run again as `serve-worker`, driven
//! over the frames an agent sends (#379). An example that includes it must
//! answer `serve-worker` by calling `felixd_runtime::worker::serve_stdin`.

use std::io::{Read, Write as _};
use std::os::unix::net::UnixStream;

use felixd_core::spec::{Effects, RunsUnder};
use felixd_core::worker::{self, Answer, Call, HEADER_BYTES, Header, InFlight, StepCheck};
use felixd_runtime::{Compiled, Input, Limits, Runtime, Stepped, Workload, WorkloadError};

pub(crate) fn input(offset: u64, payload: &[u8]) -> Input<'_> {
    Input {
        stream: "in",
        incarnation: 0,
        offset,
        step_offset: offset,
        timestamp_micros: offset * 1000,
        key: None,
        payload,
        publisher: None,
        response: None,
        asker: None,
    }
}

/// Where the workloads run: in this process, or in a worker process.
pub(crate) enum Engine {
    Local(Runtime, Vec<(String, Compiled)>),
    Worker(Remote),
}

/// An instance, in this process or a worker.
pub(crate) enum Instance {
    Local(Box<Workload>),
    Worker(u64),
}

impl Engine {
    pub(crate) fn compile(&mut self, name: &str, bytes: &[u8]) -> Result<(), String> {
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

    pub(crate) fn fresh(&mut self, module: &str, limits: Limits) -> Result<Instance, String> {
        match self {
            Engine::Local(runtime, compiled) => {
                let (_, c) = compiled
                    .iter()
                    .find(|(n, _)| n == module)
                    .expect("compiled");
                runtime
                    .instantiate(c, limits, &Default::default())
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
                    given: Default::default(),
                })? {
                    Answer::Instantiated => Ok(Instance::Worker(id)),
                    other => Err(format!("instantiate {module}: {other:?}")),
                }
            }
        }
    }

    pub(crate) fn step(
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
                        step_offset: input.step_offset,
                        timestamp_micros: input.timestamp_micros,
                        key: input.key.map(<[u8]>::to_vec),
                        payload: input.payload.to_vec(),
                        publisher: input.publisher.map(str::to_owned),
                        response: input.response.cloned(),
                        asker: None,
                    },
                })?;
                match answer {
                    Answer::Stepped(step) => {
                        worker::check_stepped(
                            &step,
                            StepCheck {
                                names: &Default::default(),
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

    pub(crate) fn snapshot(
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

    pub(crate) fn restore(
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

    pub(crate) fn inspect(
        &mut self,
        wl: &mut Instance,
    ) -> Result<Result<String, WorkloadError>, String> {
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
pub(crate) struct Remote {
    channel: UnixStream,
    worker: Worker,
    next_call: u64,
    next_instance: u64,
    modules: Vec<(String, String)>,
    limits: Limits,
}

/// The worker process, killed when the remote is dropped.
pub(crate) struct Worker(std::process::Child);

impl Drop for Worker {
    fn drop(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}

impl Remote {
    /// The worker's resident memory, from its `/proc` status, where there
    /// is one.
    pub(crate) fn resident_bytes(&self) -> Option<usize> {
        let status =
            std::fs::read_to_string(format!("/proc/{}/status", self.worker.0.id())).ok()?;
        let kib: usize = status
            .lines()
            .find_map(|l| l.strip_prefix("VmRSS:"))?
            .trim()
            .strip_suffix("kB")?
            .trim()
            .parse()
            .ok()?;
        Some(kib << 10)
    }

    pub(crate) fn start() -> Result<Remote, String> {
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
            worker: Worker(child),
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
