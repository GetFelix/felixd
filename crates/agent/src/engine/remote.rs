//! The agent's end of a worker process (#379): it starts `felixd worker`,
//! sends calls and checks every answer before it hands one on. The worker is
//! untrusted from its first frame, so an answer that breaks the protocol, a
//! call that misses its deadline, or a channel that ends, loses every call in
//! flight on it ([`CallLost`]) and kills the process.

use std::collections::HashMap;
use std::os::fd::OwnedFd;
use std::os::unix::net::UnixStream as StdUnixStream;
use std::path::Path;
use std::process::Stdio;
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, PoisonError};
use std::time::Duration;

use anyhow::{Context, Result};
use bytes::Bytes;
use felixd_core::worker::{
    self, Answer, Call, HEADER_BYTES, Header, InFlight, Kind, Sandbox, SnapshotPull,
};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::UnixStream;
use tokio::net::unix::{OwnedReadHalf, OwnedWriteHalf};
use tokio::process::{Child, Command};
use tokio::sync::{mpsc, oneshot};
use tokio::time::Instant;

use super::{CallLost, Injected, Lost};

/// The least time a call is given, however little fuel it may spend.
pub(crate) const MIN_DEADLINE: Duration = Duration::from_secs(5);

/// The time a compile is given: a compile spends no fuel (#381).
pub(crate) const COMPILE_DEADLINE: Duration = felixd_runtime::worker::COMPILE_DEADLINE;

/// The time a new worker is given to say it is ready.
const READY_DEADLINE: Duration = Duration::from_secs(30);

/// The bound on time per unit of fuel a node assumes when none is set: 5 s
/// for the default 50,000,000 fuel of a call, with the margin of four.
pub(crate) const DEFAULT_NS_PER_FUEL: u64 = 25;

/// How many calls can wait for the writer at once, each with all its frames.
const QUEUED_CALLS: usize = 16;

/// A running worker process.
pub(crate) struct Worker {
    /// Whole calls, every frame of each encoded, for [`write_calls`]. A call
    /// goes in at once or not at all, so a caller dropped partway through
    /// never leaves part of a frame, or part of a restore, on the channel.
    writer: mpsc::Sender<Vec<Vec<u8>>>,
    shared: Arc<Shared>,
    next_call: AtomicU64,
    next_instance: AtomicU64,
    /// The bound on nanoseconds per unit of fuel its deadlines assume.
    ns_per_fuel: u64,
    /// Wall-clock deadline for compiling a single module in this worker.
    compile_deadline: Duration,
    /// Its call threads, which calls in flight share.
    threads: u16,
    /// Instances that asked for one call at a time ([`Worker::alone`]).
    solo: AtomicUsize,
    /// Held across a call while any instance runs alone.
    one: tokio::sync::Mutex<()>,
    /// What the worker said it applied of its sandbox.
    sandbox: Sandbox,
}

/// What a pool keeps of a worker it no longer holds: whether it failed, and
/// after how long.
pub(crate) struct Watch {
    shared: Arc<Shared>,
}

impl Watch {
    /// How long the worker had run when it was lost, if it was lost other
    /// than by being stopped.
    pub(crate) fn failed_after(&self) -> Option<Duration> {
        self.shared.lock().failed_after
    }

    /// Whether the worker was lost other than by being stopped less than
    /// `within` ago.
    pub(crate) fn failed_within(&self, within: Duration) -> bool {
        let state = self.shared.lock();
        state.failed_after.is_some() && state.lost_at.is_some_and(|at| at.elapsed() < within)
    }
}

#[derive(Default)]
struct Shared {
    state: Mutex<Waiting>,
}

#[derive(Default)]
struct Waiting {
    in_flight: InFlight,
    waiters: HashMap<u64, Waiter>,
    /// Why the worker can take no more calls, once it cannot.
    lost: Option<String>,
    /// When it was lost.
    lost_at: Option<Instant>,
    /// The process until the worker is lost, when it is killed and handed
    /// to tokio to reap. `None` for a worker a test serves on a thread.
    child: Option<Child>,
    /// How long the worker had run when it was lost, unless it was stopped.
    failed_after: Option<Duration>,
    started: Option<Instant>,
}

/// A call in flight: where its answer goes, the instance it is on, and the
/// deadline it was given for itself, which calls sent after it wait out.
struct Waiter {
    answer: oneshot::Sender<std::result::Result<Answer, CallLost>>,
    instance: Option<u64>,
    own: Duration,
}

/// Kills `child` and leaves it to tokio, which reaps it once it has exited,
/// so a lost or stopped worker leaves no zombie behind a pool that keeps
/// its [`Watch`].
fn end(child: Option<Child>) {
    if let Some(mut child) = child {
        let _ = child.start_kill();
    }
}

impl Shared {
    fn lock(&self) -> std::sync::MutexGuard<'_, Waiting> {
        self.state.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// Ends every call in flight and kills the process. The call `blamed`
    /// names, if it is in flight, ends as it says; the rest as
    /// [`Lost::Ended`]. `others` counts calls in flight that are not waiting
    /// any more, such as the one whose answer broke the protocol. Returns
    /// whether exactly one call was in flight, so the loss is that call's.
    fn lose(&self, blamed: Option<(u64, Lost)>, others: usize, message: String) -> bool {
        self.lose_as(Lost::Ended, blamed, others, message)
    }

    /// As [`Shared::lose`], counting the loss under `cause` for
    /// `felixd_worker_restarts_total`.
    fn lose_as(
        &self,
        cause: Lost,
        blamed: Option<(u64, Lost)>,
        others: usize,
        message: String,
    ) -> bool {
        let mut state = self.lock();
        if state.lost.is_some() {
            return false;
        }
        crate::metrics::worker_lost(cause);
        let calls = state.waiters.len() + others;
        let alone = calls == 1;
        tracing::warn!(%message, calls, kinds = ?state.in_flight, "a worker process was lost");
        for (call, waiter) in state.waiters.drain() {
            let why = match blamed {
                Some((blamed, why)) if blamed == call => why,
                _ => Lost::Ended,
            };
            let _ = waiter.answer.send(Err(CallLost {
                why,
                message: message.clone(),
                alone,
            }));
        }
        state.lost = Some(message);
        state.lost_at = Some(Instant::now());
        state.in_flight = InFlight::new();
        state.failed_after = state.started.map(|started| started.elapsed());
        end(state.child.take());
        alone
    }

    /// Ends the worker because nothing holds it any more.
    fn stop(&self) {
        let mut state = self.lock();
        if state.lost.is_none() {
            state.lost = Some("the worker was stopped".to_owned());
            state.lost_at = Some(Instant::now());
            state.waiters.clear();
            end(state.child.take());
        }
    }

    /// What a call gets once the worker is lost.
    fn lost(&self) -> CallLost {
        CallLost::ended(
            self.lock()
                .lost
                .clone()
                .unwrap_or_else(|| "the worker ended the call".to_owned()),
        )
    }
}

impl Worker {
    /// Starts `exe worker` with `threads` call threads, and checks that it is
    /// this build. Its channel is its stdin; its environment is empty, so it
    /// learns no broker address or token file; its stdout goes nowhere and
    /// its stderr, its log, is the agent's.
    pub(crate) async fn start(
        exe: &Path,
        threads: u16,
        ns_per_fuel: u64,
        compile_deadline: Duration,
    ) -> Result<Arc<Worker>> {
        let (ours, theirs) = StdUnixStream::pair().context("making the worker's channel")?;
        let mut child = Command::new(exe);
        child
            .arg("worker")
            .env_clear()
            .stdin(Stdio::from(OwnedFd::from(theirs)))
            .stdout(Stdio::null())
            .stderr(Stdio::inherit())
            .kill_on_drop(true);
        let child = child
            .spawn()
            .with_context(|| format!("starting {} worker", exe.display()))?;
        Worker::connect_with_compile_deadline(
            ours,
            Some(child),
            threads,
            ns_per_fuel,
            compile_deadline,
        )
        .await
    }

    /// Says hello on `channel`, checks the worker's ready, and starts
    /// reading its answers.
    #[cfg(test)]
    pub(crate) async fn connect(
        channel: StdUnixStream,
        child: Option<Child>,
        threads: u16,
        ns_per_fuel: u64,
    ) -> Result<Arc<Worker>> {
        Worker::connect_with_compile_deadline(
            channel,
            child,
            threads,
            ns_per_fuel,
            COMPILE_DEADLINE,
        )
        .await
    }

    /// As [`Worker::connect`], with an explicit wall-clock deadline for
    /// `Call::Compile` (#381).
    pub(crate) async fn connect_with_compile_deadline(
        channel: StdUnixStream,
        child: Option<Child>,
        threads: u16,
        ns_per_fuel: u64,
        compile_deadline: Duration,
    ) -> Result<Arc<Worker>> {
        channel.set_nonblocking(true)?;
        let (mut read, mut write) = UnixStream::from_std(channel)?.into_split();
        let hello = Call::Hello {
            abi: felixd_runtime::abi(),
            build: crate::worker::build_id(),
            threads,
        };
        write
            .write_all(&worker::encode_call(0, &hello)?)
            .await
            .context("saying hello to the worker")?;
        let mut in_flight = InFlight::new();
        in_flight.sent(0, Kind::Hello);
        let mut admit = |header: &Header| in_flight.admit(header);
        let ready = tokio::time::timeout(READY_DEADLINE, read_answer(&mut read, &mut admit))
            .await
            .context("the worker did not say it was ready")?
            .map_err(|e| e.error)
            .context("waiting for the worker's ready")?;
        let sandbox =
            worker::check_ready(&ready, &felixd_runtime::abi(), &crate::worker::build_id())?;
        tracing::debug!(?sandbox, threads, "a worker process is ready");
        let shared = Arc::new(Shared::default());
        {
            let mut state = shared.lock();
            state.child = child;
            state.started = Some(Instant::now());
        }
        tokio::spawn(read_answers(read, shared.clone()));
        let (writer, calls) = mpsc::channel(QUEUED_CALLS);
        tokio::spawn(write_calls(write, calls, shared.clone()));
        let running = RUNNING.fetch_add(1, Ordering::Relaxed) + 1;
        crate::metrics::workers(running as usize);
        Ok(Arc::new(Worker {
            writer,
            shared,
            next_call: AtomicU64::new(1),
            next_instance: AtomicU64::new(1),
            ns_per_fuel,
            compile_deadline,
            threads,
            solo: AtomicUsize::new(0),
            one: tokio::sync::Mutex::new(()),
            sandbox,
        }))
    }

    /// What the worker said it applied of its sandbox.
    pub(crate) fn sandbox(&self) -> Sandbox {
        self.sandbox
    }

    /// Whether the worker can take no more calls.
    pub(crate) fn is_lost(&self) -> bool {
        self.shared.lock().lost.is_some()
    }

    /// A handle that outlives the worker, to tell later whether it failed.
    pub(crate) fn watch(&self) -> Watch {
        Watch {
            shared: self.shared.clone(),
        }
    }

    /// A handle for a new instance.
    pub(crate) fn instance_id(&self) -> u64 {
        self.next_instance.fetch_add(1, Ordering::Relaxed)
    }

    /// The deadline of a call that may spend `fuel`: four times what the
    /// fuel takes at the node's bound on time per unit of fuel, and at least
    /// [`MIN_DEADLINE`]. Fuel already bounds how much a call computes, so
    /// this is there for a worker that stopped answering, not a slow step.
    /// A call also waits out the calls ahead of it ([`Worker::waits`]).
    pub(crate) fn deadline(&self, fuel: u64) -> Duration {
        let nanos = fuel.saturating_mul(self.ns_per_fuel).saturating_mul(4);
        Duration::from_nanos(nanos).max(MIN_DEADLINE)
    }

    /// Sends `call`, which may spend `fuel`, and waits for its answer,
    /// already checked against the call's kind.
    pub(crate) async fn call(&self, call: Call, fuel: u64) -> Result<Answer> {
        self.send(vec![call], self.deadline(fuel), None).await
    }

    /// Sends `call`, which may spend `fuel`, and returns once it is queued
    /// whole, for a caller that must know the worker has the call before it
    /// waits, such as for an instance to drop if it is not waited for.
    pub(crate) async fn sent_call(&self, call: Call, fuel: u64) -> Result<Pending> {
        self.sent(vec![call], self.deadline(fuel), None).await
    }

    /// Sends a compile and waits for its answer, bounded by `compile_deadline`.
    pub(crate) async fn compile(&self, call: Call) -> Result<Answer> {
        self.send(vec![call], self.compile_deadline, None).await
    }

    /// Sends `call` as [`Worker::call`] does, and does `fault` to the
    /// process once the call is in flight, before it is written.
    pub(crate) async fn call_injected(
        &self,
        call: Call,
        fuel: u64,
        fault: Option<Injected>,
    ) -> Result<Answer> {
        self.send(vec![call], self.deadline(fuel), fault).await
    }

    /// Restores `chunks` into `instance`: the restore and its chunks go out
    /// as one run of frames under one call, which may spend `fuel`.
    pub(crate) async fn restore(
        &self,
        instance: u64,
        chunks: Vec<Bytes>,
        fuel: u64,
    ) -> Result<Answer> {
        let count = u32::try_from(chunks.len()).context("too many chunks to restore")?;
        let mut frames = vec![Call::Restore {
            instance,
            chunks: count,
        }];
        frames.extend(chunks.into_iter().map(|c| Call::RestoreChunk(c.to_vec())));
        self.send(frames, self.deadline(fuel), None).await
    }

    /// Writes `frames` under one call, the first of which is the call, and
    /// waits up to `deadline` for its answer. A call past its deadline kills
    /// the worker.
    async fn send(
        &self,
        frames: Vec<Call>,
        deadline: Duration,
        fault: Option<Injected>,
    ) -> Result<Answer> {
        let _one = if self.solo.load(Ordering::SeqCst) > 0 {
            Some(self.one.lock().await)
        } else {
            None
        };
        let pending = self.sent(frames, deadline, fault).await?;
        self.answer(pending).await
    }

    /// Queues `frames` under one call, the first of which is the call, and
    /// returns what its answer will come on. The only wait is for room in
    /// the queue, before anything is recorded or sent, so a caller dropped
    /// there sends nothing, and one dropped later has sent the whole call.
    async fn sent(
        &self,
        frames: Vec<Call>,
        deadline: Duration,
        fault: Option<Injected>,
    ) -> Result<Pending> {
        let id = self.next_call.fetch_add(1, Ordering::Relaxed);
        let kind = frames[0].kind();
        let instance = frames[0].instance();
        let encoded = frames
            .iter()
            .map(|frame| worker::encode_call(id, frame))
            .collect::<std::result::Result<Vec<_>, _>>()?;
        let room = self
            .writer
            .reserve()
            .await
            .map_err(|_| anyhow::Error::from(self.shared.lost()))?;
        let (tx, rx) = oneshot::channel();
        let deadline = {
            let mut state = self.shared.lock();
            if let Some(lost) = &state.lost {
                return Err(CallLost::ended(lost.clone()).into());
            }
            let waits = self.waits(&state, instance, deadline);
            state.in_flight.sent(id, kind);
            state.waiters.insert(
                id,
                Waiter {
                    answer: tx,
                    instance,
                    own: deadline,
                },
            );
            waits
        };
        // Before the call is written, so the worker cannot answer it first.
        if let Some(fault) = fault {
            self.inject(fault);
        }
        room.send(encoded);
        Ok(Pending {
            id,
            kind,
            deadline,
            rx,
        })
    }

    /// How long a call on `instance` with the deadline `own` may wait for its
    /// answer, given the calls in flight: a busy worker is not one that
    /// stopped answering. The calls on its instance run before it, so it
    /// waits out their deadlines whole; the rest share the call threads with
    /// it, so it waits out their deadlines over the threads. A drop behind a
    /// long snapshot on its instance, or a step behind a neighbour's on a
    /// worker with one thread, is not taken for a hang.
    fn waits(&self, state: &Waiting, instance: Option<u64>, own: Duration) -> Duration {
        let (same, others) = state.waiters.values().fold(
            (Duration::ZERO, Duration::ZERO),
            |(same, others), waiter| {
                if instance.is_some() && waiter.instance == instance {
                    (same.saturating_add(waiter.own), others)
                } else {
                    (same, others.saturating_add(waiter.own))
                }
            },
        );
        own.saturating_add(same)
            .saturating_add(others / u32::from(self.threads.max(1)))
    }

    /// The answer to a call [`Worker::sent_call`] queued, waited for up to
    /// its deadline. A call past it kills the worker.
    pub(crate) async fn answer(&self, pending: Pending) -> Result<Answer> {
        let Pending {
            id,
            kind,
            deadline,
            rx,
        } = pending;
        match tokio::time::timeout(deadline, rx).await {
            Ok(Ok(answer)) => Ok(answer?),
            Ok(Err(_)) => Err(self.shared.lost().into()),
            Err(_) => {
                let message = format!(
                    "the worker did not answer a {kind:?} within its {deadline:?} deadline"
                );
                let alone =
                    self.shared
                        .lose_as(Lost::Hung, Some((id, Lost::Hung)), 0, message.clone());
                Err(CallLost {
                    why: Lost::Hung,
                    message,
                    alone,
                }
                .into())
            }
        }
    }

    /// Does an injected fault to the process: kills it, or stops it so that
    /// it hangs. A worker on a thread has no process to do it to.
    fn inject(&self, fault: Injected) {
        let state = self.shared.lock();
        let Some(pid) = state.child.as_ref().and_then(Child::id) else {
            return;
        };
        let signal = match fault {
            Injected::Crash => "-KILL",
            Injected::Hang => "-STOP",
            Injected::Garbage => return,
        };
        tracing::warn!(?fault, pid, "injected worker fault");
        let _ = std::process::Command::new("kill")
            .args([signal, &pid.to_string()])
            .status();
    }

    /// Runs every call of the worker one at a time until the returned guard
    /// is dropped, so a loss while it is held is the one call's. A holder
    /// whose step was lost with others in flight takes this until it is past
    /// that step again.
    pub(crate) fn alone(self: &Arc<Self>) -> Alone {
        self.solo.fetch_add(1, Ordering::SeqCst);
        Alone {
            worker: self.clone(),
        }
    }

    /// Drops `instance` in the worker without waiting, for a handle being
    /// dropped. A worker already lost has nothing to drop.
    pub(crate) fn forget(self: &Arc<Self>, instance: u64) {
        if self.is_lost() {
            return;
        }
        let Ok(handle) = tokio::runtime::Handle::try_current() else {
            return;
        };
        let worker = self.clone();
        handle.spawn(async move {
            let _ = worker.call(Call::Drop { instance }, 0).await;
        });
    }

    /// Pulls the next chunk of the snapshot `instance` took.
    pub(crate) async fn next_chunk(
        &self,
        instance: u64,
        pull: &mut SnapshotPull,
    ) -> Result<Option<Bytes>> {
        let answer = self.call(Call::NextChunk { instance }, 0).await?;
        let index = pull.next(&answer).map_err(|e| self.broke(e))?;
        Ok(match (index, answer) {
            (Some(_), Answer::Chunk(chunk)) => Some(Bytes::from(chunk)),
            _ => None,
        })
    }

    /// Ends the worker over an answer that breaks the protocol, and returns
    /// the error the call it answered gets: [`Lost::Broke`]. Every other
    /// call in flight ends as [`Lost::Ended`].
    pub(crate) fn broke(&self, why: impl std::fmt::Display) -> anyhow::Error {
        let message = format!("the worker broke the protocol: {why}");
        self.shared.lose_as(Lost::Broke, None, 1, message.clone());
        CallLost {
            why: Lost::Broke,
            message,
            alone: false,
        }
        .into()
    }
}

/// While held, every call of its worker runs one at a time.
pub(crate) struct Alone {
    worker: Arc<Worker>,
}

impl Drop for Alone {
    fn drop(&mut self) {
        self.worker.solo.fetch_sub(1, Ordering::SeqCst);
    }
}

/// A call queued whole, and what its answer will come on.
pub(crate) struct Pending {
    id: u64,
    kind: Kind,
    deadline: Duration,
    rx: oneshot::Receiver<std::result::Result<Answer, CallLost>>,
}

/// Writes each call's frames whole, in the order they were queued, until
/// the worker is dropped or a write fails, which loses every call in
/// flight.
async fn write_calls(
    mut write: OwnedWriteHalf,
    mut calls: mpsc::Receiver<Vec<Vec<u8>>>,
    shared: Arc<Shared>,
) {
    while let Some(frames) = calls.recv().await {
        for frame in frames {
            if let Err(error) = write.write_all(&frame).await {
                shared.lose(None, 0, format!("writing to the worker: {error}"));
                return;
            }
            crate::metrics::worker_bytes(crate::metrics::Direction::Sent, frame.len());
        }
    }
}

/// The worker processes this node runs, for `felixd_workers`.
static RUNNING: AtomicU64 = AtomicU64::new(0);

impl Drop for Worker {
    fn drop(&mut self) {
        self.shared.stop();
        let running = RUNNING.fetch_sub(1, Ordering::Relaxed) - 1;
        crate::metrics::workers(running as usize);
    }
}

/// Why an answer could not be read.
struct Unread {
    error: anyhow::Error,
    /// `Some` when the channel was readable but the frame broke the
    /// protocol, with the call it answers once its header was read.
    broke: Option<Option<u64>>,
}

/// Reads one answer, checking its header with `admit` before the body is
/// read and the body against the call it answers.
async fn read_answer(
    read: &mut OwnedReadHalf,
    admit: &mut impl FnMut(&Header) -> std::result::Result<Kind, worker::FrameError>,
) -> std::result::Result<Answer, Unread> {
    let ended = |error: std::io::Error, what: &str| Unread {
        error: anyhow::Error::new(error).context(what.to_owned()),
        broke: None,
    };
    let mut head = [0; HEADER_BYTES];
    read.read_exact(&mut head)
        .await
        .map_err(|e| ended(e, "the worker's channel ended"))?;
    let header = Header::read(&head).map_err(|e| Unread {
        error: e.into(),
        broke: Some(None),
    })?;
    let broke = |error: anyhow::Error| Unread {
        error,
        broke: Some(Some(header.call)),
    };
    let call = admit(&header).map_err(|e| broke(e.into()))?;
    let mut body = vec![0; header.body];
    read.read_exact(&mut body)
        .await
        .map_err(|e| ended(e, "the worker's channel ended in a frame"))?;
    crate::metrics::worker_bytes(
        crate::metrics::Direction::Received,
        HEADER_BYTES + header.body,
    );
    let answer = worker::decode_answer(&header, body).map_err(|e| broke(e.into()))?;
    worker::check_answer(call, &answer).map_err(|e| broke(e.into()))?;
    Ok(answer)
}

/// Hands each answer to the call that waits for it, until the channel ends
/// or an answer breaks the protocol, which loses every call in flight: the
/// call whose answer it was as [`Lost::Broke`], the rest as [`Lost::Ended`].
async fn read_answers(mut read: OwnedReadHalf, shared: Arc<Shared>) {
    loop {
        let mut call = 0;
        let answer = read_answer(&mut read, &mut |header| {
            call = header.call;
            shared.lock().in_flight.admit(header)
        })
        .await;
        match answer {
            Ok(answer) => {
                if let Some(waiter) = shared.lock().waiters.remove(&call) {
                    let _ = waiter.answer.send(Ok(answer));
                }
            }
            Err(Unread { error, broke }) => {
                match broke {
                    Some(named) => {
                        // The call the frame names, or else the one call in
                        // flight, whose answer it was.
                        let call = {
                            let state = shared.lock();
                            let mut waiting = state.waiters.keys();
                            named
                                .filter(|call| state.waiters.contains_key(call))
                                .or_else(|| {
                                    waiting.next().copied().filter(|_| waiting.next().is_none())
                                })
                        };
                        shared.lose_as(
                            Lost::Broke,
                            call.map(|call| (call, Lost::Broke)),
                            0,
                            format!("the worker broke the protocol: {error:#}"),
                        )
                    }
                    None => shared.lose(None, 0, format!("{error:#}")),
                };
                return;
            }
        }
    }
}
