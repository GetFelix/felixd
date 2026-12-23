//! The agent's end of a worker process (#379): it starts `felixd worker`,
//! sends calls and checks every answer before it hands one on. The worker is
//! untrusted from its first frame, so an answer that breaks the protocol, or
//! a channel that ends, loses every call in flight on it ([`CallLost`]).

use std::collections::HashMap;
use std::os::fd::OwnedFd;
use std::os::unix::net::UnixStream as StdUnixStream;
use std::path::Path;
use std::process::Stdio;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, PoisonError};

use anyhow::{Context, Result};
use bytes::Bytes;
use felixd_core::worker::{self, Answer, Call, HEADER_BYTES, Header, InFlight, Kind, SnapshotPull};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::UnixStream;
use tokio::net::unix::{OwnedReadHalf, OwnedWriteHalf};
use tokio::process::{Child, Command};
use tokio::sync::{mpsc, oneshot};

use super::CallLost;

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
    /// Killed when the worker is dropped. `None` for a worker a test serves
    /// on a thread.
    _child: Option<Child>,
}

#[derive(Default)]
struct Shared {
    state: Mutex<Waiting>,
}

#[derive(Default)]
struct Waiting {
    in_flight: InFlight,
    waiters: HashMap<u64, oneshot::Sender<Answer>>,
    /// Why the worker can take no more calls, once it cannot.
    lost: Option<String>,
}

impl Shared {
    fn lock(&self) -> std::sync::MutexGuard<'_, Waiting> {
        self.state.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// Ends every call in flight: their waiters are dropped, so each gets
    /// [`CallLost`] with `reason`.
    fn lose(&self, reason: String) {
        let mut state = self.lock();
        state.lost.get_or_insert(reason);
        state.waiters.clear();
        state.in_flight = InFlight::new();
    }

    fn lost(&self) -> CallLost {
        CallLost(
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
    pub(crate) async fn start(exe: &Path, threads: u16) -> Result<Arc<Worker>> {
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
        Worker::connect(ours, Some(child), threads).await
    }

    /// Says hello on `channel`, checks the worker's ready, and starts
    /// reading its answers.
    pub(crate) async fn connect(
        channel: StdUnixStream,
        child: Option<Child>,
        threads: u16,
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
        let ready = read_answer(&mut read, &mut |header| in_flight.admit(header))
            .await
            .context("waiting for the worker's ready")?;
        let sandbox =
            worker::check_ready(&ready, &felixd_runtime::abi(), &crate::worker::build_id())?;
        tracing::info!(?sandbox, threads, "a worker process is ready");
        let shared = Arc::new(Shared::default());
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
            _child: child,
        }))
    }

    /// Whether the worker can take no more calls.
    pub(crate) fn is_lost(&self) -> bool {
        self.shared.lock().lost.is_some()
    }

    /// A handle for a new instance.
    pub(crate) fn instance_id(&self) -> u64 {
        self.next_instance.fetch_add(1, Ordering::Relaxed)
    }

    /// Sends `call` and waits for its answer, already checked against the
    /// call's kind.
    pub(crate) async fn call(&self, call: Call) -> Result<Answer> {
        let answer = self.sent(vec![call]).await?;
        self.answer(answer).await
    }

    /// Sends `call` and returns once it is queued whole, with what its
    /// answer will come on, for a caller that must know the worker has the
    /// call before it waits, such as for an instance to drop if it is not
    /// waited for.
    pub(crate) async fn sent_call(&self, call: Call) -> Result<oneshot::Receiver<Answer>> {
        self.sent(vec![call]).await
    }

    /// The answer `rx` brings, or the error every call on a lost worker
    /// gets.
    pub(crate) async fn answer(&self, rx: oneshot::Receiver<Answer>) -> Result<Answer> {
        rx.await.map_err(|_| self.shared.lost().into())
    }

    /// Restores `chunks` into `instance`: the restore and its chunks go out
    /// as one run of frames under one call.
    pub(crate) async fn restore(&self, instance: u64, chunks: Vec<Bytes>) -> Result<Answer> {
        let count = u32::try_from(chunks.len()).context("too many chunks to restore")?;
        let mut frames = vec![Call::Restore {
            instance,
            chunks: count,
        }];
        frames.extend(chunks.into_iter().map(|c| Call::RestoreChunk(c.to_vec())));
        let answer = self.sent(frames).await?;
        self.answer(answer).await
    }

    /// Queues `frames` under one call, the first of which is the call, and
    /// returns what its answer will come on. The only wait is for room in
    /// the queue, before anything is recorded or sent, so a caller dropped
    /// there sends nothing, and one dropped later has sent the whole call.
    async fn sent(&self, frames: Vec<Call>) -> Result<oneshot::Receiver<Answer>> {
        let id = self.next_call.fetch_add(1, Ordering::Relaxed);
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
        {
            let mut state = self.shared.lock();
            if let Some(lost) = &state.lost {
                return Err(CallLost(lost.clone()).into());
            }
            state.in_flight.sent(id, frames[0].kind());
            state.waiters.insert(id, tx);
        }
        room.send(encoded);
        Ok(rx)
    }

    /// Drops `instance` in the worker without waiting, for a handle being
    /// dropped. A worker already lost has nothing to drop.
    pub(crate) fn forget(self: &Arc<Self>, instance: u64) {
        let Ok(handle) = tokio::runtime::Handle::try_current() else {
            return;
        };
        let worker = self.clone();
        handle.spawn(async move {
            let _ = worker.call(Call::Drop { instance }).await;
        });
    }

    /// Pulls the next chunk of the snapshot `instance` took.
    pub(crate) async fn next_chunk(
        &self,
        instance: u64,
        pull: &mut SnapshotPull,
    ) -> Result<Option<Bytes>> {
        let answer = self.call(Call::NextChunk { instance }).await?;
        let index = pull.next(&answer).map_err(|e| self.broke(e))?;
        Ok(match (index, answer) {
            (Some(_), Answer::Chunk(chunk)) => Some(Bytes::from(chunk)),
            _ => None,
        })
    }

    /// Ends the worker over an answer that breaks the protocol, and returns
    /// the error every call on it now gets.
    pub(crate) fn broke(&self, why: impl std::fmt::Display) -> anyhow::Error {
        self.shared
            .lose(format!("the worker broke the protocol: {why}"));
        self.shared.lost().into()
    }
}

/// The worker processes this node runs, for `felixd_workers`.
static RUNNING: AtomicU64 = AtomicU64::new(0);

impl Drop for Worker {
    fn drop(&mut self) {
        self.shared.lose("the worker was stopped".to_owned());
        let running = RUNNING.fetch_sub(1, Ordering::Relaxed) - 1;
        crate::metrics::workers(running as usize);
    }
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
                shared.lose(format!("writing to the worker: {error}"));
                return;
            }
        }
    }
}

/// Reads one answer, checking its header with `admit` before the body is
/// read and the body against the call it answers.
async fn read_answer(
    read: &mut OwnedReadHalf,
    admit: &mut impl FnMut(&Header) -> std::result::Result<Kind, worker::FrameError>,
) -> Result<Answer> {
    let mut head = [0; HEADER_BYTES];
    read.read_exact(&mut head)
        .await
        .context("the worker's channel ended")?;
    let header = Header::read(&head)?;
    let call = admit(&header)?;
    let mut body = vec![0; header.body];
    read.read_exact(&mut body)
        .await
        .context("the worker's channel ended in a frame")?;
    let answer = worker::decode_answer(&header, body)?;
    worker::check_answer(call, &answer)?;
    Ok(answer)
}

/// Hands each answer to the call that waits for it, until the channel ends
/// or an answer breaks the protocol, which loses every call in flight.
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
                    let _ = waiter.send(answer);
                }
            }
            Err(error) => {
                tracing::warn!(%error, "a worker process was lost");
                shared.lose(format!("{error:#}"));
                return;
            }
        }
    }
}
