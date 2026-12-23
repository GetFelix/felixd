//! A worker process (#379): what `felixd worker` runs. It runs Wasm for the agent that
//! started it and holds nothing else, no token, no key and no connection to
//! Felix. Its one channel to the agent is its stdin, a connected Unix
//! socket; the frames are [`felixd_core::worker`]'s. It exits when the agent
//! closes the channel.
//!
//! One thread reads frames. Each call runs on one of the threads the agent
//! asked for in `hello`, so calls on different instances run at once; the
//! agent never sends two calls on one instance together. Compiled modules are
//! kept per worker. On Linux the process sandboxes itself before it reads a
//! frame ([`sandbox`]).

use std::collections::{HashMap, VecDeque};
use std::io::{Read, Write};
use std::os::fd::AsFd;
use std::os::unix::net::UnixStream;
use std::sync::mpsc;
use std::sync::{Arc, Mutex, PoisonError};
use std::thread;

use crate::{Compiled, Input, Runtime, Workload};
use anyhow::{Context, Result, bail};
use felixd_core::MAX_WRITE_BYTES;
use felixd_core::worker::{
    self, Answer, Call, FrameError, HEADER_BYTES, Header, MAX_TEXT_BYTES, Sandbox, StepAnswer,
};
use felixd_core::workload::{Failure, FailureKind, WorkloadError};

#[cfg(target_os = "linux")]
pub mod sandbox;

/// The stack each call thread gets: the size the agent gives the threads it
/// runs workloads on, so a deep recursion overflows at the same depth in a
/// worker as in process.
pub const THREAD_STACK: usize = 8 * 1024 * 1024;

/// What this build calls itself in `hello` and `ready`. The agent starts its
/// own binary, so the two match unless the binary was replaced in between.
pub fn build_id() -> String {
    format!("felixd-{}", env!("CARGO_PKG_VERSION"))
}

/// Serves the agent on stdin until it closes it, in the sandbox on Linux.
/// The engine is made first, so whatever it opens at start is open before
/// the sandbox closes the door.
pub fn serve_stdin() -> Result<()> {
    let fd = std::io::stdin()
        .as_fd()
        .try_clone_to_owned()
        .context("taking the channel on stdin")?;
    let channel = UnixStream::from(fd);
    let reader = channel.try_clone().context("cloning the channel")?;
    let runtime = Runtime::new().map_err(|e| anyhow::anyhow!("{e}"))?;
    #[cfg(target_os = "linux")]
    let applied = sandbox::apply();
    #[cfg(not(target_os = "linux"))]
    let applied = Sandbox::default();
    serve_with((reader, channel), runtime, applied)
}

/// Serves the agent on `channel` until it closes it, unsandboxed, as a test
/// does on a thread.
pub fn serve(channel: UnixStream) -> Result<()> {
    let reader = channel.try_clone().context("cloning the channel")?;
    let runtime = Runtime::new().map_err(|e| anyhow::anyhow!("{e}"))?;
    serve_with((reader, channel), runtime, Sandbox::default())
}

/// Serves the agent on a channel, as the ends to read and write, with
/// `runtime`, saying in `ready` that the process is in `applied`.
fn serve_with(
    (mut reader, writer): (UnixStream, UnixStream),
    runtime: Runtime,
    applied: Sandbox,
) -> Result<()> {
    let writer = Arc::new(Mutex::new(writer));
    let Some((call, frame)) = read_call(&mut reader)? else {
        return Ok(());
    };
    let Call::Hello { threads, .. } = frame else {
        bail!("the first frame is a {:?}, not a hello", frame.kind());
    };
    send(
        &writer,
        call,
        &Answer::Ready {
            abi: crate::abi(),
            build: build_id(),
            sandbox: applied,
        },
    )?;
    let state = Arc::new(State {
        runtime,
        compiled: Mutex::new(HashMap::new()),
        instances: Mutex::new(HashMap::new()),
    });
    let (jobs, queue) = mpsc::channel::<Job>();
    let queue = Arc::new(Mutex::new(queue));
    let mut pool = Vec::new();
    for n in 0..threads.max(1) {
        let queue = queue.clone();
        let state = state.clone();
        let writer = writer.clone();
        pool.push(
            thread::Builder::new()
                .name(format!("worker-call-{n}"))
                .stack_size(THREAD_STACK)
                .spawn(move || {
                    loop {
                        let job = queue.lock().unwrap_or_else(PoisonError::into_inner).recv();
                        let Ok(Job { call, frame }) = job else {
                            return;
                        };
                        let answer = state.answer(frame);
                        if send(&writer, call, &answer).is_err() {
                            return;
                        }
                    }
                })
                .context("starting a call thread")?,
        );
    }
    // A restore's chunks follow it under its call, and run as one job.
    let mut restoring: Option<(u64, u64, u32, Vec<Vec<u8>>)> = None;
    while let Some((call, frame)) = read_call(&mut reader)? {
        let frame = match (frame, restoring.take()) {
            (Call::RestoreChunk(chunk), Some((at, instance, count, mut chunks))) if at == call => {
                chunks.push(chunk);
                if chunks.len() < count as usize {
                    restoring = Some((at, instance, count, chunks));
                    continue;
                }
                Restore { instance, chunks }.into()
            }
            (Call::RestoreChunk(_), _) => {
                bail!("a restore chunk under call {call} follows no restore")
            }
            (_, Some((at, ..))) => bail!("call {at}'s restore ended before its last chunk"),
            (
                Call::Restore {
                    instance,
                    chunks: 0,
                },
                None,
            ) => Restore {
                instance,
                chunks: Vec::new(),
            }
            .into(),
            (Call::Restore { instance, chunks }, None) => {
                restoring = Some((call, instance, chunks, Vec::new()));
                continue;
            }
            (Call::Hello { .. }, None) => bail!("a second hello"),
            (frame, None) => Work::Call(frame),
        };
        if jobs.send(Job { call, frame }).is_err() {
            break;
        }
    }
    drop(jobs);
    for thread in pool {
        let _ = thread.join();
    }
    Ok(())
}

struct Job {
    call: u64,
    frame: Work,
}

/// A call as a call thread runs it.
enum Work {
    Call(Call),
    Restore(Restore),
}

struct Restore {
    instance: u64,
    chunks: Vec<Vec<u8>>,
}

impl From<Restore> for Work {
    fn from(restore: Restore) -> Work {
        Work::Restore(restore)
    }
}

struct State {
    runtime: Runtime,
    compiled: Mutex<HashMap<String, Compiled>>,
    instances: Mutex<HashMap<u64, Arc<Mutex<Slot>>>>,
}

/// An instance, and the chunks of a snapshot it has taken and the agent has
/// not pulled yet.
struct Slot {
    workload: Workload,
    chunks: VecDeque<Vec<u8>>,
}

impl State {
    fn answer(&self, work: Work) -> Answer {
        match work {
            Work::Restore(Restore { instance, chunks }) => self.on(instance, |slot| {
                let chunks: Vec<&[u8]> = chunks.iter().map(Vec::as_slice).collect();
                match slot.workload.restore(&chunks) {
                    Ok(()) => Answer::Done,
                    Err(error) => failed(error),
                }
            }),
            Work::Call(call) => self.call(call),
        }
    }

    fn call(&self, call: Call) -> Answer {
        match call {
            Call::Compile { module, bytes } => match self.runtime.compile(&bytes) {
                Ok(compiled) => {
                    let contract = compiled.contract().to_owned();
                    lock(&self.compiled).insert(module, compiled);
                    Answer::Compiled { contract }
                }
                Err(error) => Answer::NotLoaded(clip_load(error)),
            },
            Call::Instantiate {
                instance,
                module,
                under,
            } => {
                let Some(compiled) = lock(&self.compiled).get(&module).cloned() else {
                    return Answer::NotLoaded(felixd_core::workload::LoadError::Instantiate(
                        format!("module {module} was not compiled in this worker"),
                    ));
                };
                match self.runtime.instantiate(&compiled, under.limits) {
                    Ok(mut workload) => {
                        workload.set_effects(under.effects);
                        let slot = Slot {
                            workload,
                            chunks: VecDeque::new(),
                        };
                        lock(&self.instances).insert(instance, Arc::new(Mutex::new(slot)));
                        Answer::Instantiated
                    }
                    Err(error) => Answer::NotLoaded(clip_load(error)),
                }
            }
            Call::RunUnder { instance, under } => self.on(instance, |slot| {
                slot.workload.run_under(&under);
                Answer::Done
            }),
            Call::SetOutstanding { instance, count } => self.on(instance, |slot| {
                slot.workload.set_outstanding(count);
                Answer::Done
            }),
            Call::Step { instance, input } => self.on(instance, |slot| {
                let stepped = slot.workload.step(Input {
                    stream: &input.stream,
                    incarnation: input.incarnation,
                    offset: input.offset,
                    timestamp_micros: input.timestamp_micros,
                    key: input.key.as_deref(),
                    payload: &input.payload,
                    publisher: input.publisher.as_deref(),
                    response: input.response.as_ref(),
                });
                match stepped {
                    Ok(stepped) => {
                        let bytes = worker::record_bytes(&stepped);
                        if bytes > MAX_WRITE_BYTES as u64 {
                            return Answer::TooMuchOutput {
                                bytes,
                                step_fuel: slot.workload.step_fuel(),
                                outstanding: slot.workload.outstanding(),
                            };
                        }
                        Answer::Stepped(StepAnswer {
                            stepped,
                            step_fuel: slot.workload.step_fuel(),
                            outstanding: slot.workload.outstanding(),
                        })
                    }
                    Err(error) => failed(error),
                }
            }),
            Call::Snapshot { instance } => self.on(instance, |slot| {
                match slot.workload.snapshot() {
                    Ok(chunks) => {
                        slot.chunks = chunks.into();
                        Answer::Done
                    }
                    Err(error) => failed(error),
                }
            }),
            Call::NextChunk { instance } => self.on(instance, |slot| match slot.chunks.pop_front() {
                Some(chunk) => Answer::Chunk(chunk),
                None => Answer::ChunksDone,
            }),
            Call::Inspect { instance } => self.on(instance, |slot| match slot.workload.inspect() {
                Ok(text) if text.len() <= MAX_TEXT_BYTES => Answer::Inspected(text),
                Ok(text) => Answer::Failed(WorkloadError::Failed(Failure {
                    kind: FailureKind::Contract,
                    message: format!(
                        "inspect returned {} bytes, more than the {MAX_TEXT_BYTES} a worker can send",
                        text.len()
                    ),
                })),
                Err(error) => failed(error),
            }),
            Call::Drop { instance } => {
                lock(&self.instances).remove(&instance);
                Answer::Done
            }
            Call::Hello { .. } | Call::Restore { .. } | Call::RestoreChunk(_) => {
                unreachable!("the reader handles these")
            }
        }
    }

    /// Runs `f` on instance `instance`. An instance the agent never made is
    /// the agent's bug; the answer it gets says so as a contract failure,
    /// which it treats as a lost call.
    fn on(&self, instance: u64, f: impl FnOnce(&mut Slot) -> Answer) -> Answer {
        let Some(slot) = lock(&self.instances).get(&instance).cloned() else {
            return Answer::Failed(WorkloadError::Failed(Failure {
                kind: FailureKind::Host,
                message: format!("instance {instance} is not in this worker"),
            }));
        };
        let mut slot = lock(&slot);
        f(&mut slot)
    }
}

fn lock<T>(mutex: &Mutex<T>) -> std::sync::MutexGuard<'_, T> {
    mutex.lock().unwrap_or_else(PoisonError::into_inner)
}

/// A failure as an answer, its message cut to what a frame carries.
fn failed(error: WorkloadError) -> Answer {
    Answer::Failed(match error {
        WorkloadError::Failed(Failure { kind, message }) => WorkloadError::Failed(Failure {
            kind,
            message: clip(message),
        }),
        other => other,
    })
}

fn clip_load(error: felixd_core::workload::LoadError) -> felixd_core::workload::LoadError {
    use felixd_core::workload::LoadError;
    match error {
        LoadError::Invalid(m) => LoadError::Invalid(clip(m)),
        LoadError::Instantiate(m) => LoadError::Instantiate(clip(m)),
        other => other,
    }
}

/// Cuts `text` to [`MAX_TEXT_BYTES`] at a character boundary.
fn clip(mut text: String) -> String {
    if text.len() > MAX_TEXT_BYTES {
        let mut end = MAX_TEXT_BYTES;
        while !text.is_char_boundary(end) {
            end -= 1;
        }
        text.truncate(end);
    }
    text
}

/// The next frame from the agent, or `None` at the end of the channel.
fn read_call(reader: &mut UnixStream) -> Result<Option<(u64, Call)>> {
    let mut head = [0; HEADER_BYTES];
    match reader.read_exact(&mut head) {
        Ok(()) => {}
        Err(e) if e.kind() == std::io::ErrorKind::UnexpectedEof => return Ok(None),
        Err(e) => return Err(e).context("reading a frame"),
    }
    let header = Header::read(&head)?;
    if !header.kind.is_call() {
        return Err(FrameError::WrongWay(header.kind).into());
    }
    let mut body = vec![0; header.body];
    reader
        .read_exact(&mut body)
        .context("reading a frame's body")?;
    Ok(Some((header.call, worker::decode_call(&header, body)?)))
}

fn send(writer: &Mutex<UnixStream>, call: u64, answer: &Answer) -> Result<()> {
    let frame = worker::encode_answer(call, answer)?;
    lock(writer).write_all(&frame).context("writing an answer")
}

#[cfg(test)]
mod tests;
