//! The one seam through which this crate runs a workload: a holder's steps, an
//! upgrade, `felixd check` and `felixd replay` all call an [`Engine`] and its
//! [`Instance`]s. They run wasmtime in this process, or in a worker process
//! that holds no credentials (#379).
//!
//! A call returns two results. The outer error says the call did not run to
//! its end, which says nothing about the workload ([`CallLost`]). The inner
//! one is the workload's or the module's own failure, the same on every node
//! unless [`felixd_runtime::FailureKind`] says otherwise.

use std::collections::VecDeque;
use std::fmt;
use std::path::Path;
use std::sync::Arc;

use anyhow::Result;
use bytes::Bytes;
use felixd_core::worker::{Answer, Call, Key, SnapshotPull, StepAnswer, StepCheck};
use felixd_runtime::{LoadError, RunsUnder, Runtime, Stepped, Workload, WorkloadError};
use tokio::sync::Semaphore;

use crate::faults;
use crate::input::StepInput;

mod pool;
mod remote;

pub(crate) use pool::{Pool, Start};
pub(crate) use remote::Worker;

/// Compiles modules and makes instances of them. Clones share the limits on
/// blocking work, or the worker process.
#[derive(Clone)]
pub(crate) struct Engine {
    backend: Backend,
}

#[derive(Clone)]
enum Backend {
    /// Wasm runs in this process.
    Local {
        runtime: Runtime,
        /// `None` runs everything on the caller's thread.
        permits: Option<Arc<Permits>>,
    },
    /// Wasm runs in worker processes that hold no credentials, one per key
    /// (#379).
    Pool(Arc<Pool>),
}

/// One compile and one call per core at a time.
struct Permits {
    compiles: Semaphore,
    calls: Semaphore,
}

/// A compiled module: in this process, or in the worker that compiled it.
#[derive(Clone)]
pub(crate) enum Compiled {
    Local(felixd_runtime::Compiled),
    Worker {
        worker: Arc<Worker>,
        /// The module's key, its sha256 in hex.
        module: String,
        contract: String,
    },
}

impl Compiled {
    /// The workload contract version the module implements.
    pub(crate) fn contract(&self) -> &str {
        match self {
            Compiled::Local(compiled) => compiled.contract(),
            Compiled::Worker { contract, .. } => contract,
        }
    }
}

/// A step's records would take `bytes`, more than one write to Felix holds.
/// The holder fails the workload, as it does when a step run in this process
/// produces as much.
#[derive(Debug)]
pub(crate) struct TooMuchOutput {
    pub(crate) bytes: u64,
}

impl fmt::Display for TooMuchOutput {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "a step produced {} bytes of output", self.bytes)
    }
}

impl std::error::Error for TooMuchOutput {}

fn cores() -> usize {
    std::thread::available_parallelism().map_or(1, |n| n.get())
}

impl Engine {
    /// A node's engine. It compiles and calls on blocking threads, since the
    /// runtime's own threads also renew leases.
    pub(crate) fn new() -> Result<Engine> {
        let permits = Permits {
            compiles: Semaphore::new(cores()),
            calls: Semaphore::new(cores()),
        };
        Ok(Engine {
            backend: Backend::Local {
                runtime: Runtime::new().map_err(|e| anyhow::anyhow!("{e}"))?,
                permits: Some(Arc::new(permits)),
            },
        })
    }

    /// The engine of a command that steps one workload at a time and holds no
    /// lease. It runs on the caller's thread, because handing each input to
    /// another thread doubles the time of a replay of cheap steps. A panic in
    /// the host unwinds into the caller.
    pub(crate) fn inline() -> Result<Engine> {
        Ok(Engine {
            backend: Backend::Local {
                runtime: Runtime::new().map_err(|e| anyhow::anyhow!("{e}"))?,
                permits: None,
            },
        })
    }

    /// An engine whose Wasm runs in worker processes, `exe worker`, one per
    /// key, each with a call thread per core.
    pub(crate) fn pooled(exe: &Path) -> Engine {
        let threads = u16::try_from(cores()).unwrap_or(u16::MAX);
        Engine {
            backend: Backend::Pool(Pool::new(Start::Exe(exe.to_owned()), threads, cores())),
        }
    }

    /// Whether modules are compiled per key, in each key's worker, so a
    /// node keeps no compiled modules of its own.
    pub(crate) fn per_key(&self) -> bool {
        matches!(self.backend, Backend::Pool(_))
    }

    /// An engine whose workers `start` starts.
    #[cfg(test)]
    pub(crate) fn pooled_by(start: Start) -> Engine {
        Engine {
            backend: Backend::Pool(Pool::new(start, 2, 2)),
        }
    }

    /// The worker processes running now.
    #[cfg(test)]
    pub(crate) fn workers(&self) -> usize {
        match &self.backend {
            Backend::Local { .. } => 0,
            Backend::Pool(pool) => pool.workers(),
        }
    }

    /// `bytes` compiled for a workload of key `key`: in the key's worker for
    /// a pool, and as [`Engine::compile`] does otherwise.
    pub(crate) async fn compile_for(
        &self,
        key: &Key,
        bytes: Bytes,
    ) -> Result<Result<Compiled, LoadError>> {
        match &self.backend {
            Backend::Pool(pool) => pool.compile(key, bytes).await,
            Backend::Local { .. } => self.compile(bytes).await,
        }
    }

    pub(crate) async fn compile(&self, bytes: Bytes) -> Result<Result<Compiled, LoadError>> {
        match &self.backend {
            Backend::Local {
                runtime,
                permits: None,
            } => Ok(runtime.compile(&bytes).map(Compiled::Local)),
            Backend::Local {
                runtime,
                permits: Some(permits),
            } => {
                let _permit = permits.compiles.acquire().await?;
                let runtime = runtime.clone();
                Ok(tokio::task::spawn_blocking(move || {
                    faults::during_compile();
                    runtime.compile(&bytes)
                })
                .await
                .map_err(|e| CallLost(e.to_string()))?
                .map(Compiled::Local))
            }
            Backend::Pool(_) => anyhow::bail!("a pool compiles a module for a key"),
        }
    }

    /// An instance of `compiled` in its initial state, whose calls run under
    /// `under`.
    pub(crate) async fn instantiate(
        &self,
        compiled: &Compiled,
        under: RunsUnder,
    ) -> Result<Result<Instance, LoadError>> {
        match (&self.backend, compiled) {
            (Backend::Local { runtime, permits }, Compiled::Local(compiled)) => Ok(runtime
                .instantiate(compiled, under.limits)
                .map(|mut workload| {
                    workload.set_effects(under.effects);
                    Instance {
                        inner: Inner::Local {
                            permits: permits.clone(),
                            workload: Some(workload),
                        },
                    }
                })),
            (Backend::Pool(_), Compiled::Worker { worker, module, .. }) => {
                let id = worker.instance_id();
                let answer = worker
                    .sent_call(Call::Instantiate {
                        instance: id,
                        module: module.clone(),
                        under: under.clone(),
                    })
                    .await?;
                // The worker has the call: if this is dropped before the
                // answer, the instance it may make is dropped there too.
                let remote = Remote {
                    worker: worker.clone(),
                    id,
                    under,
                    outstanding: 0,
                    step_fuel: 0,
                };
                let answer = worker.answer(answer).await?;
                Ok(match answer {
                    Answer::Instantiated => Ok(Instance {
                        inner: Inner::Worker(remote),
                    }),
                    // Nothing was made; the drop `remote` sends finds no
                    // instance and changes nothing.
                    Answer::NotLoaded(error) => Err(error),
                    other => {
                        return Err(
                            worker.broke(format!("{:?} answers an instantiate", other.kind()))
                        );
                    }
                })
            }
            _ => anyhow::bail!("a module compiled by another engine"),
        }
    }

    /// Compiles `bytes` and instantiates it, for a caller that keeps no
    /// compiled modules.
    pub(crate) async fn load(&self, bytes: Bytes, under: RunsUnder) -> Result<Instance> {
        let compiled = self
            .compile(bytes)
            .await?
            .map_err(|e| anyhow::anyhow!("{e}"))?;
        self.instantiate(&compiled, under)
            .await?
            .map_err(|e| anyhow::anyhow!("{e}"))
    }
}

/// A running workload. Calls take `&mut self`, so they never overlap. If the
/// future of a call on a blocking thread is dropped, the call still runs to
/// its end there, which then drops the workload, and every later call here is
/// an error.
pub(crate) struct Instance {
    inner: Inner,
}

// One per held workload, so the size of the larger variant is no concern.
#[expect(clippy::large_enum_variant)]
enum Inner {
    Local {
        permits: Option<Arc<Permits>>,
        workload: Option<Workload>,
    },
    Worker(Remote),
}

/// An instance in a worker process. The agent keeps what it checks the
/// worker's answers against: what the instance runs under, and the
/// outstanding count, from the steps it has seen.
struct Remote {
    worker: Arc<Worker>,
    id: u64,
    under: RunsUnder,
    outstanding: u64,
    step_fuel: u64,
}

impl Drop for Remote {
    fn drop(&mut self) {
        self.worker.forget(self.id);
    }
}

impl Remote {
    /// One step, checked as the runtime checks a guest's.
    async fn step(&mut self, input: &StepInput) -> Result<Result<Stepped, WorkloadError>> {
        let check = StepCheck {
            under: &self.under,
            outstanding: self.outstanding,
            answers_outstanding: input.answers_outstanding(),
        };
        let answer = self
            .worker
            .call(Call::Step {
                instance: self.id,
                input: input.to_frame(),
            })
            .await?;
        match answer {
            Answer::Stepped(step) => {
                let outstanding = felixd_core::worker::check_stepped(&step, check)
                    .map_err(|e| self.worker.broke(e))?;
                let StepAnswer {
                    stepped, step_fuel, ..
                } = step;
                self.outstanding = outstanding;
                self.step_fuel = step_fuel;
                Ok(Ok(stepped))
            }
            Answer::TooMuchOutput {
                bytes,
                step_fuel,
                outstanding,
            } => {
                if step_fuel > self.under.limits.fuel_per_call {
                    return Err(self.worker.broke("a step spent more fuel than its call's"));
                }
                // The worker's count: the outputs that would show it are
                // not sent. Only a rebuild carries on after such a step.
                self.outstanding = outstanding;
                self.step_fuel = step_fuel;
                Err(TooMuchOutput { bytes }.into())
            }
            Answer::Failed(error) => Ok(Err(error)),
            other => Err(self
                .worker
                .broke(format!("{:?} answers a step", other.kind()))),
        }
    }

    async fn done(&self, call: Call) -> Result<Result<(), WorkloadError>> {
        let kind = call.kind();
        match self.worker.call(call).await? {
            Answer::Done => Ok(Ok(())),
            Answer::Failed(error) => Ok(Err(error)),
            other => Err(self
                .worker
                .broke(format!("{:?} answers a {kind:?}", other.kind()))),
        }
    }

    async fn restore(
        &mut self,
        chunks: Vec<Bytes>,
        outstanding: u64,
    ) -> Result<Result<(), WorkloadError>> {
        let answer = self.worker.restore(self.id, chunks).await?;
        match answer {
            Answer::Done => {}
            Answer::Failed(error) => return Ok(Err(error)),
            other => {
                return Err(self
                    .worker
                    .broke(format!("{:?} answers a restore", other.kind())));
            }
        }
        self.set_outstanding(outstanding).await?;
        Ok(Ok(()))
    }

    async fn set_outstanding(&mut self, count: u64) -> Result<()> {
        self.done(Call::SetOutstanding {
            instance: self.id,
            count,
        })
        .await?
        .map_err(|e| self.worker.broke(e))?;
        self.outstanding = count;
        Ok(())
    }

    async fn inspect(&self) -> Result<Result<String, WorkloadError>> {
        match self
            .worker
            .call(Call::Inspect { instance: self.id })
            .await?
        {
            Answer::Inspected(text) => Ok(Ok(text)),
            Answer::Failed(error) => Ok(Err(error)),
            other => Err(self
                .worker
                .broke(format!("{:?} answers an inspect", other.kind()))),
        }
    }
}

impl Instance {
    /// Handles one input, as [`Workload::step`]. From a worker, a step whose
    /// records would not fit in one write is [`TooMuchOutput`].
    pub(crate) async fn step(
        &mut self,
        input: StepInput,
    ) -> Result<Result<Stepped, WorkloadError>> {
        if let Inner::Worker(remote) = &mut self.inner {
            return remote.step(&input).await;
        }
        self.call(move |w| w.step(input.as_input())).await
    }

    /// Steps `inputs`, each with its offset, in one call and drops their
    /// outputs. It stops at the first that fails, named by its offset.
    pub(crate) async fn step_all(
        &mut self,
        inputs: Vec<(u64, StepInput)>,
    ) -> Result<Result<(), (u64, WorkloadError)>> {
        if let Inner::Worker(remote) = &mut self.inner {
            for (at, input) in &inputs {
                match remote.step(input).await {
                    Ok(Ok(_)) => {}
                    Ok(Err(error)) => return Ok(Err((*at, error))),
                    Err(error) if error.is::<TooMuchOutput>() => {}
                    Err(error) => return Err(error),
                }
            }
            return Ok(Ok(()));
        }
        self.call(move |w| {
            for (at, input) in &inputs {
                w.step(input.as_input()).map_err(|e| (*at, e))?;
            }
            Ok(())
        })
        .await
    }

    /// The state's chunks, as [`Workload::snapshot`], to be taken one at a
    /// time.
    pub(crate) async fn snapshot(&mut self) -> Result<Result<Chunks, WorkloadError>> {
        if let Inner::Worker(remote) = &mut self.inner {
            return Ok(remote
                .done(Call::Snapshot {
                    instance: remote.id,
                })
                .await?
                .map(|()| Chunks {
                    source: Source::Worker {
                        worker: remote.worker.clone(),
                        instance: remote.id,
                        pull: SnapshotPull::new(),
                    },
                }));
        }
        self.call(|w| {
            Ok(Chunks::from(
                w.snapshot()?
                    .into_iter()
                    .map(Bytes::from)
                    .collect::<Vec<_>>(),
            ))
        })
        .await
    }

    /// Restores a snapshot into this instance, which must be fresh, and
    /// carries on its count of outstanding effect requests.
    pub(crate) async fn restore(
        &mut self,
        chunks: Vec<Bytes>,
        outstanding: u64,
    ) -> Result<Result<(), WorkloadError>> {
        if let Inner::Worker(remote) = &mut self.inner {
            return remote.restore(chunks, outstanding).await;
        }
        self.call(move |w| {
            let chunks: Vec<&[u8]> = chunks.iter().map(|c| c.as_ref()).collect();
            w.restore(&chunks)?;
            w.set_outstanding(outstanding);
            Ok(())
        })
        .await
    }

    /// [`Instance::restore`] and [`Instance::inspect`] in one call, so an
    /// instance made only to render a state is not kept waiting for a turn
    /// with the state in memory.
    pub(crate) async fn restore_and_inspect(
        &mut self,
        chunks: Vec<Bytes>,
    ) -> Result<Result<String, WorkloadError>> {
        if let Inner::Worker(remote) = &mut self.inner {
            if let Err(error) = remote.restore(chunks, 0).await? {
                return Ok(Err(error));
            }
            return remote.inspect().await;
        }
        self.call(move |w| {
            let chunks: Vec<&[u8]> = chunks.iter().map(|c| c.as_ref()).collect();
            w.restore(&chunks)?;
            w.inspect()
        })
        .await
    }

    /// The state as JSON.
    pub(crate) async fn inspect(&mut self) -> Result<Result<String, WorkloadError>> {
        if let Inner::Worker(remote) = &self.inner {
            return remote.inspect().await;
        }
        self.call(Workload::inspect).await
    }

    /// Runs later calls under `under`.
    pub(crate) async fn run_under(&mut self, under: RunsUnder) -> Result<()> {
        match &mut self.inner {
            Inner::Local { workload, .. } => {
                workload
                    .as_mut()
                    .ok_or_else(CallLost::earlier)?
                    .run_under(&under);
            }
            Inner::Worker(remote) => {
                remote
                    .done(Call::RunUnder {
                        instance: remote.id,
                        under: under.clone(),
                    })
                    .await?
                    .map_err(|e| remote.worker.broke(e))?;
                remote.under = under;
            }
        }
        Ok(())
    }

    /// What calls run under now.
    pub(crate) fn runs_under(&self) -> Result<RunsUnder> {
        match &self.inner {
            Inner::Local { workload, .. } => {
                let workload = workload.as_ref().ok_or_else(CallLost::earlier)?;
                Ok(RunsUnder {
                    limits: workload.limits(),
                    effects: workload.effects().clone(),
                })
            }
            Inner::Worker(remote) => Ok(remote.under.clone()),
        }
    }

    /// The effect requests asked for, not held and not yet answered.
    pub(crate) fn outstanding(&self) -> u64 {
        match &self.inner {
            Inner::Local { workload, .. } => workload.as_ref().map_or(0, Workload::outstanding),
            Inner::Worker(remote) => remote.outstanding,
        }
    }

    /// The fuel the last step that returned spent.
    pub(crate) fn step_fuel(&self) -> u64 {
        match &self.inner {
            Inner::Local { workload, .. } => workload.as_ref().map_or(0, Workload::step_fuel),
            Inner::Worker(remote) => remote.step_fuel,
        }
    }

    async fn call<T: Send + 'static>(
        &mut self,
        call: impl FnOnce(&mut Workload) -> T + Send + 'static,
    ) -> Result<T> {
        let Inner::Local { permits, workload } = &mut self.inner else {
            unreachable!("only a local instance calls the runtime here");
        };
        match permits {
            Some(permits) => blocking(&permits.calls, workload, call).await,
            None => {
                let workload = workload.as_mut().ok_or_else(CallLost::earlier)?;
                Ok(call(workload))
            }
        }
    }
}

/// A snapshot's chunks, taken one at a time, so a caller that writes them
/// need not hold them all. Run in this process the snapshot is already
/// whole in memory; from a worker process each chunk is pulled when it is
/// asked for, and no more than [`felixd_core::snapshot::MAX_CHUNKS`].
pub(crate) struct Chunks {
    source: Source,
}

enum Source {
    Local(VecDeque<Bytes>),
    Worker {
        worker: Arc<Worker>,
        instance: u64,
        pull: SnapshotPull,
    },
}

impl Default for Chunks {
    fn default() -> Chunks {
        Chunks::from(Vec::new())
    }
}

impl Chunks {
    /// The next chunk, or `None` after the last.
    pub(crate) async fn next(&mut self) -> Result<Option<Bytes>> {
        match &mut self.source {
            Source::Local(chunks) => Ok(chunks.pop_front()),
            Source::Worker {
                worker,
                instance,
                pull,
            } => worker.next_chunk(*instance, pull).await,
        }
    }

    /// Every chunk left, for a caller that needs the whole state at once.
    pub(crate) async fn all(mut self) -> Result<Vec<Bytes>> {
        let mut all = Vec::new();
        while let Some(chunk) = self.next().await? {
            all.push(chunk);
        }
        Ok(all)
    }
}

impl From<Vec<Bytes>> for Chunks {
    fn from(chunks: Vec<Bytes>) -> Chunks {
        Chunks {
            source: Source::Local(chunks.into()),
        }
    }
}

/// A call that did not run to its end, such as one that panicked on a
/// blocking thread, or a call on an instance an earlier one lost. A caller
/// that takes a failure as the workload's own tells them apart by it.
#[derive(Debug)]
pub(crate) struct CallLost(pub(crate) String);

impl CallLost {
    fn earlier() -> CallLost {
        CallLost("the workload was lost by an earlier call".to_owned())
    }
}

impl fmt::Display for CallLost {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}

impl std::error::Error for CallLost {}

/// Runs `call` on the value in `slot` on a blocking thread, taking one of
/// `permits`. A step can run for as long as its fuel allows, and run inline it
/// would hold a runtime worker that other workloads' lease renewals need.
/// The slot is empty only if an earlier call panicked or was cancelled.
async fn blocking<W, T>(
    permits: &Semaphore,
    slot: &mut Option<W>,
    call: impl FnOnce(&mut W) -> T + Send + 'static,
) -> Result<T>
where
    W: Send + 'static,
    T: Send + 'static,
{
    let _permit = permits.acquire().await?;
    let mut value = slot.take().ok_or_else(CallLost::earlier)?;
    let (value, out) = tokio::task::spawn_blocking(move || {
        let out = call(&mut value);
        (value, out)
    })
    .await
    .map_err(|e| CallLost(e.to_string()))?;
    *slot = Some(value);
    Ok(out)
}

#[cfg(test)]
mod tests;
