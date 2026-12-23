//! The one seam through which this crate runs a workload: a holder's steps, an
//! upgrade, `felixd check` and `felixd replay` all call an [`Engine`] and its
//! [`Instance`]s. Today they run wasmtime in this process.
//!
//! A call returns two results. The outer error says the call did not run to
//! its end, which says nothing about the workload ([`CallLost`]). The inner
//! one is the workload's or the module's own failure, the same on every node
//! unless [`felixd_runtime::FailureKind`] says otherwise.

use std::collections::VecDeque;
use std::fmt;
use std::sync::Arc;

use anyhow::Result;
use bytes::Bytes;
use felixd_runtime::{Compiled, LoadError, RunsUnder, Runtime, Stepped, Workload, WorkloadError};
use tokio::sync::Semaphore;

use crate::faults;
use crate::input::StepInput;

/// Compiles modules and makes instances of them. Clones share the limits on
/// blocking work.
#[derive(Clone)]
pub(crate) struct Engine {
    runtime: Runtime,
    /// `None` runs everything on the caller's thread.
    permits: Option<Arc<Permits>>,
}

/// One compile and one call per core at a time.
struct Permits {
    compiles: Semaphore,
    calls: Semaphore,
}

impl Engine {
    /// A node's engine. It compiles and calls on blocking threads, since the
    /// runtime's own threads also renew leases.
    pub(crate) fn new() -> Result<Engine> {
        let cores = std::thread::available_parallelism().map_or(1, |n| n.get());
        let permits = Permits {
            compiles: Semaphore::new(cores),
            calls: Semaphore::new(cores),
        };
        Ok(Engine {
            permits: Some(Arc::new(permits)),
            ..Engine::inline()?
        })
    }

    /// The engine of a command that steps one workload at a time and holds no
    /// lease. It runs on the caller's thread, because handing each input to
    /// another thread doubles the time of a replay of cheap steps. A panic in
    /// the host unwinds into the caller.
    pub(crate) fn inline() -> Result<Engine> {
        Ok(Engine {
            runtime: Runtime::new().map_err(|e| anyhow::anyhow!("{e}"))?,
            permits: None,
        })
    }

    pub(crate) async fn compile(&self, bytes: Bytes) -> Result<Result<Compiled, LoadError>> {
        let Some(permits) = &self.permits else {
            return Ok(self.runtime.compile(&bytes));
        };
        let _permit = permits.compiles.acquire().await?;
        let runtime = self.runtime.clone();
        Ok(tokio::task::spawn_blocking(move || {
            faults::during_compile();
            runtime.compile(&bytes)
        })
        .await
        .map_err(|e| CallLost(e.to_string()))?)
    }

    /// An instance of `compiled` in its initial state, whose calls run under
    /// `under`.
    pub(crate) async fn instantiate(
        &self,
        compiled: &Compiled,
        under: RunsUnder,
    ) -> Result<Result<Instance, LoadError>> {
        Ok(self
            .runtime
            .instantiate(compiled, under.limits)
            .map(|mut workload| {
                workload.set_effects(under.effects);
                Instance {
                    permits: self.permits.clone(),
                    workload: Some(workload),
                }
            }))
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
    permits: Option<Arc<Permits>>,
    workload: Option<Workload>,
}

impl Instance {
    /// Handles one input, as [`Workload::step`].
    pub(crate) async fn step(
        &mut self,
        input: StepInput,
    ) -> Result<Result<Stepped, WorkloadError>> {
        self.call(move |w| w.step(input.as_input())).await
    }

    /// Steps `inputs`, each with its offset, in one call and drops their
    /// outputs. It stops at the first that fails, named by its offset.
    pub(crate) async fn step_all(
        &mut self,
        inputs: Vec<(u64, StepInput)>,
    ) -> Result<Result<(), (u64, WorkloadError)>> {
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
        self.call(move |w| {
            let chunks: Vec<&[u8]> = chunks.iter().map(|c| c.as_ref()).collect();
            w.restore(&chunks)?;
            w.inspect()
        })
        .await
    }

    /// The state as JSON.
    pub(crate) async fn inspect(&mut self) -> Result<Result<String, WorkloadError>> {
        self.call(Workload::inspect).await
    }

    /// Runs later calls under `under`.
    pub(crate) async fn run_under(&mut self, under: RunsUnder) -> Result<()> {
        self.workload
            .as_mut()
            .ok_or_else(CallLost::earlier)?
            .run_under(&under);
        Ok(())
    }

    /// What calls run under now.
    pub(crate) fn runs_under(&self) -> Result<RunsUnder> {
        let workload = self.workload.as_ref().ok_or_else(CallLost::earlier)?;
        Ok(RunsUnder {
            limits: workload.limits(),
            effects: workload.effects().clone(),
        })
    }

    /// The effect requests asked for, not held and not yet answered.
    pub(crate) fn outstanding(&self) -> u64 {
        self.workload.as_ref().map_or(0, Workload::outstanding)
    }

    /// The fuel the last step that returned spent.
    pub(crate) fn step_fuel(&self) -> u64 {
        self.workload.as_ref().map_or(0, Workload::step_fuel)
    }

    async fn call<T: Send + 'static>(
        &mut self,
        call: impl FnOnce(&mut Workload) -> T + Send + 'static,
    ) -> Result<T> {
        match &self.permits {
            Some(permits) => blocking(&permits.calls, &mut self.workload, call).await,
            None => {
                let workload = self.workload.as_mut().ok_or_else(CallLost::earlier)?;
                Ok(call(workload))
            }
        }
    }
}

/// A snapshot's chunks, taken one at a time, so a caller that writes them
/// need not hold them all. Run in this process the snapshot is already
/// whole in memory; from a worker process each chunk will be pulled when it
/// is asked for (#379).
#[derive(Debug, Default)]
pub(crate) struct Chunks {
    chunks: VecDeque<Bytes>,
}

impl Chunks {
    /// The next chunk, or `None` after the last.
    pub(crate) async fn next(&mut self) -> Result<Option<Bytes>> {
        Ok(self.chunks.pop_front())
    }

    /// Every chunk left, for a caller that needs the whole state at once.
    pub(crate) async fn all(mut self) -> Result<Vec<Bytes>> {
        let mut all = Vec::with_capacity(self.chunks.len());
        while let Some(chunk) = self.next().await? {
            all.push(chunk);
        }
        Ok(all)
    }
}

impl From<Vec<Bytes>> for Chunks {
    fn from(chunks: Vec<Bytes>) -> Chunks {
        Chunks {
            chunks: chunks.into(),
        }
    }
}

/// A call that did not run to its end, such as one that panicked on a
/// blocking thread, or a call on an instance an earlier one lost. A caller
/// that takes a failure as the workload's own tells them apart by it.
#[derive(Debug)]
pub(crate) struct CallLost(String);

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
