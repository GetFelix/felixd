//! A worker process (#379): what `felixd worker` runs. It runs Wasm for the agent that
//! started it and holds nothing else, no token, no key and no connection to
//! Felix. Its one channel to the agent is its stdin, a connected Unix
//! socket; the frames are [`felixd_core::worker`]'s. It exits when the agent
//! closes the channel.
//!
//! One thread reads frames. Each call runs on one of the threads the agent
//! asked for in `hello`, so calls on different instances run at once. Calls
//! on one instance run one after another in the order they came, so a drop
//! sent behind a call the agent stopped waiting for runs after it. Compiled
//! modules are kept per worker. On Linux the process sandboxes itself before
//! it reads a frame ([`sandbox`]).

use std::collections::{HashMap, VecDeque};
use std::io::{Read, Write};
use std::net::Shutdown;
use std::os::fd::AsFd;
use std::os::unix::net::UnixStream;
use std::panic::AssertUnwindSafe;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::mpsc;
use std::sync::{Arc, Mutex, PoisonError};
use std::thread;
use std::time::Duration;

use crate::{Compiled, Input, Runtime, Workload};
use anyhow::{Context, Result, bail};
use felixd_core::MAX_WRITE_BYTES;
use felixd_core::worker::{
    self, Answer, Call, FrameError, HEADER_BYTES, Header, MAX_TEXT_BYTES, Sandbox, StepAnswer,
};
use felixd_core::workload::{Failure, FailureKind, LoadError, WorkloadError};

#[cfg(target_os = "linux")]
pub mod sandbox;

/// The stack each call thread gets: the size the agent gives the threads it
/// runs workloads on, so a deep recursion overflows at the same depth in a
/// worker as in process.
pub const THREAD_STACK: usize = 8 * 1024 * 1024;

/// Wall-clock ceiling for compiling a single untrusted guest module (#381).
/// A compile that exceeds this ends the worker so a pathological module
/// cannot hold a compile slot or worker process indefinitely.
pub const COMPILE_DEADLINE: Duration = crate::runtime::DEFAULT_COMPILE_TIMEOUT;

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
    let timed_out = Arc::new(AtomicBool::new(false));
    let result = serve_with(
        (reader, channel),
        runtime,
        applied,
        COMPILE_DEADLINE,
        timed_out.clone(),
        default_compile,
    );
    // If a compile thread timed out and is still inside Cranelift, exit the
    // worker process directly so the OS reclaims its memory and CPU at once.
    if timed_out.load(Ordering::SeqCst) {
        std::process::exit(1);
    }
    result
}

/// Serves the agent on `channel` until it closes it, unsandboxed, as a test
/// does on a thread.
pub fn serve(channel: UnixStream) -> Result<()> {
    serve_with_compile_deadline(channel, COMPILE_DEADLINE)
}

/// As [`serve`], with an explicit wall-clock ceiling for `Call::Compile`.
pub fn serve_with_compile_deadline(channel: UnixStream, compile_deadline: Duration) -> Result<()> {
    let reader = channel.try_clone().context("cloning the channel")?;
    let runtime = Runtime::new().map_err(|e| anyhow::anyhow!("{e}"))?;
    serve_with(
        (reader, channel),
        runtime,
        Sandbox::default(),
        compile_deadline,
        Arc::new(AtomicBool::new(false)),
        default_compile,
    )
}

type CompileFn = fn(&Runtime, &[u8]) -> Result<Compiled, LoadError>;

fn default_compile(runtime: &Runtime, bytes: &[u8]) -> Result<Compiled, LoadError> {
    runtime.compile_unbounded(bytes)
}

/// Serves the agent on a channel, as the ends to read and write, with
/// `runtime`, saying in `ready` that the process is in `applied`.
fn serve_with(
    (mut reader, writer): (UnixStream, UnixStream),
    runtime: Runtime,
    applied: Sandbox,
    compile_deadline: Duration,
    compile_timed_out: Arc<AtomicBool>,
    compile_fn: CompileFn,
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
        compile_deadline,
        compile_timed_out,
        compile_fn,
        compiled: Mutex::new(HashMap::new()),
        instances: Mutex::new(HashMap::new()),
    });
    let (jobs, queue) = mpsc::channel::<Job>();
    let queue = Arc::new(Mutex::new(queue));
    let order = Arc::new(Order::default());
    let mut pool = Vec::new();
    for n in 0..threads.max(1) {
        let queue = queue.clone();
        let state = state.clone();
        let writer = writer.clone();
        let order = order.clone();
        pool.push(
            thread::Builder::new()
                .name(format!("worker-call-{n}"))
                .stack_size(THREAD_STACK)
                .spawn(move || {
                    loop {
                        let job = queue.lock().unwrap_or_else(PoisonError::into_inner).recv();
                        let Ok(mut job) = job else {
                            return;
                        };
                        // The calls queued behind this one on its instance
                        // run here after it, in the order they came.
                        loop {
                            let instance = job.frame.instance();
                            let Job { call, frame } = job;
                            // A call it cannot answer would leave the agent
                            // waiting, so the channel ends instead, which
                            // loses every call in flight there.
                            let answer =
                                std::panic::catch_unwind(AssertUnwindSafe(|| state.answer(frame)));
                            let fatal = match answer {
                                Ok(Ok(answer)) => match send(&writer, call, &answer) {
                                    Ok(()) => None,
                                    // The agent's end is closed, as when it
                                    // is done, so nothing waits for this.
                                    Err(error) if closed(&error) => return,
                                    Err(error) => Some(format!("{error:#}")),
                                },
                                Ok(Err(broken)) => Some(broken),
                                Err(_) => Some(format!("call {call} panicked")),
                            };
                            if let Some(fatal) = fatal {
                                eprintln!("felixd worker: {fatal}; ending the channel");
                                let _ = lock(&writer).shutdown(Shutdown::Both);
                                return;
                            }
                            match instance.and_then(|i| order.next(i)) {
                                Some(next) => job = next,
                                None => break,
                            }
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
        let job = Job { call, frame };
        // A call on an instance with a call running waits for it, so the
        // calls on one instance run in the order the agent sent them: a
        // drop never runs before the step it follows.
        let job = match job.frame.instance() {
            Some(instance) => order.start(instance, job),
            None => Some(job),
        };
        if let Some(job) = job
            && jobs.send(job).is_err()
        {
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

/// The calls waiting on each instance that has one running, in the order
/// they came.
#[derive(Default)]
struct Order {
    waiting: Mutex<HashMap<u64, VecDeque<Job>>>,
}

impl Order {
    /// `job`, on `instance`, to run now, or `None` when it waits behind the
    /// call running there.
    fn start(&self, instance: u64, job: Job) -> Option<Job> {
        let mut waiting = lock(&self.waiting);
        match waiting.get_mut(&instance) {
            Some(queue) => {
                queue.push_back(job);
                None
            }
            None => {
                waiting.insert(instance, VecDeque::new());
                Some(job)
            }
        }
    }

    /// The next call on `instance` once its running one has answered, or
    /// `None` when none waits and it has none running.
    fn next(&self, instance: u64) -> Option<Job> {
        let mut waiting = lock(&self.waiting);
        let next = waiting.get_mut(&instance)?.pop_front();
        if next.is_none() {
            waiting.remove(&instance);
        }
        next
    }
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

impl Work {
    /// The instance the call is on, if any.
    fn instance(&self) -> Option<u64> {
        match self {
            Work::Restore(restore) => Some(restore.instance),
            Work::Call(call) => match call {
                Call::Instantiate { instance, .. }
                | Call::RunUnder { instance, .. }
                | Call::SetOutstanding { instance, .. }
                | Call::Step { instance, .. }
                | Call::Snapshot { instance }
                | Call::NextChunk { instance }
                | Call::Inspect { instance }
                | Call::Drop { instance } => Some(*instance),
                Call::Hello { .. }
                | Call::Compile { .. }
                | Call::Restore { .. }
                | Call::RestoreChunk(_) => None,
            },
        }
    }
}

impl From<Restore> for Work {
    fn from(restore: Restore) -> Work {
        Work::Restore(restore)
    }
}

struct State {
    runtime: Runtime,
    compile_deadline: Duration,
    compile_timed_out: Arc<AtomicBool>,
    compile_fn: CompileFn,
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
    /// The answer to `work`, or why the agent broke the protocol with it.
    fn answer(&self, work: Work) -> Result<Answer, String> {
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

    fn call(&self, call: Call) -> Result<Answer, String> {
        Ok(match call {
            Call::Compile { module, bytes } => match self.compile_bounded(&module, bytes)? {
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
                given,
            } => {
                let Some(compiled) = lock(&self.compiled).get(&module).cloned() else {
                    return Ok(Answer::NotLoaded(felixd_core::workload::LoadError::Instantiate(
                        format!("module {module} was not compiled in this worker"),
                    )));
                };
                match self.runtime.instantiate(&compiled, under.limits, &given) {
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
            })?,
            Call::SetOutstanding { instance, count } => self.on(instance, |slot| {
                slot.workload.set_outstanding(count);
                Answer::Done
            })?,
            Call::Step { instance, input } => self.on(instance, |slot| {
                let stepped = slot.workload.step(Input {
                    stream: &input.stream,
                    incarnation: input.incarnation,
                    offset: input.offset,
                    step_offset: input.step_offset,
                    timestamp_micros: input.timestamp_micros,
                    key: input.key.as_deref(),
                    payload: &input.payload,
                    publisher: input.publisher.as_deref(),
                    response: input.response.as_ref(),
                    asker: input.asker.as_deref(),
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
            })?,
            Call::Snapshot { instance } => self.on(instance, |slot| {
                match slot.workload.snapshot() {
                    Ok(chunks) => {
                        slot.chunks = chunks.into();
                        Answer::Done
                    }
                    Err(error) => failed(error),
                }
            })?,
            Call::NextChunk { instance } => self.on(instance, |slot| match slot.chunks.pop_front() {
                Some(chunk) => Answer::Chunk(chunk),
                None => Answer::ChunksDone,
            })?,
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
            })?,
            Call::Drop { instance } => {
                lock(&self.instances).remove(&instance);
                Answer::Done
            }
            Call::Hello { .. } | Call::Restore { .. } | Call::RestoreChunk(_) => {
                unreachable!("the reader handles these")
            }
        })
    }

    /// Compiles `bytes` on a bounded thread, ending the worker channel if
    /// compilation exceeds [`Self::compile_deadline`] (#381).
    fn compile_bounded(
        &self,
        module: &str,
        bytes: Vec<u8>,
    ) -> Result<Result<Compiled, LoadError>, String> {
        let runtime = self.runtime.clone();
        let compile_fn = self.compile_fn;
        let (tx, rx) = mpsc::sync_channel(1);
        thread::Builder::new()
            .name("worker-compile".to_owned())
            .stack_size(THREAD_STACK)
            .spawn(move || {
                let result =
                    std::panic::catch_unwind(AssertUnwindSafe(|| compile_fn(&runtime, &bytes)));
                let _ = tx.send(result);
            })
            .map_err(|e| format!("starting compile thread: {e}"))?;
        match rx.recv_timeout(self.compile_deadline) {
            Ok(Ok(compiled)) => Ok(compiled),
            Ok(Err(_)) => Err(format!("compile of {module} panicked")),
            Err(mpsc::RecvTimeoutError::Timeout) => {
                self.compile_timed_out.store(true, Ordering::SeqCst);
                Err(format!(
                    "compile of {module} exceeded {} ms",
                    self.compile_deadline.as_millis()
                ))
            }
            Err(mpsc::RecvTimeoutError::Disconnected) => Err(format!(
                "compile thread for {module} ended without answering"
            )),
        }
    }

    /// Runs `f` on instance `instance`. An instance the agent never made, or
    /// has dropped, is the agent's bug: the protocol is broken, and the
    /// worker ends its channel, which the agent counts as a lost call.
    fn on(&self, instance: u64, f: impl FnOnce(&mut Slot) -> Answer) -> Result<Answer, String> {
        let Some(slot) = lock(&self.instances).get(&instance).cloned() else {
            return Err(format!(
                "a call on instance {instance}, which is not in this worker"
            ));
        };
        let mut slot = lock(&slot);
        Ok(f(&mut slot))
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
        LoadError::Settings(m) => LoadError::Settings(clip(m)),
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

/// Whether `error` is from a channel whose other end is closed.
fn closed(error: &anyhow::Error) -> bool {
    use std::io::ErrorKind::{BrokenPipe, ConnectionReset};
    error
        .downcast_ref::<std::io::Error>()
        .is_some_and(|e| matches!(e.kind(), BrokenPipe | ConnectionReset))
}

#[cfg(test)]
mod tests;
