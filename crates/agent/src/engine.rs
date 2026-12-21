//! The one seam through which this crate runs a workload: a holder's steps, an
//! upgrade, `felixd check` and `felixd replay` all call an [`Engine`] and its
//! [`Instance`]s. Today they run wasmtime in this process.
//!
//! A call returns two results. The outer error says the call did not run to
//! its end, which says nothing about the workload ([`call_lost`]). The inner
//! one is the workload's or the module's own failure, the same on every node
//! unless [`felixd_runtime::FailureKind`] says otherwise.

use std::sync::Arc;

use anyhow::{Context, Result};
use bytes::Bytes;
use felixd_runtime::{Compiled, LoadError, RunsUnder, Runtime, Stepped, Workload, WorkloadError};
use tokio::sync::Semaphore;
use tokio::task::JoinError;

use crate::faults;
use crate::input::StepInput;

/// Compiles modules and makes instances of them. Clones share the limits on
/// blocking work: at most one compile and one call per core at a time.
#[derive(Clone)]
pub(crate) struct Engine {
    runtime: Runtime,
    compiles: Arc<Semaphore>,
    calls: Arc<Semaphore>,
}

impl Engine {
    pub(crate) fn new() -> Result<Engine> {
        let runtime = Runtime::new().map_err(|e| anyhow::anyhow!("{e}"))?;
        let cores = std::thread::available_parallelism().map_or(1, |n| n.get());
        Ok(Engine {
            runtime,
            compiles: Arc::new(Semaphore::new(cores)),
            calls: Arc::new(Semaphore::new(cores)),
        })
    }

    pub(crate) async fn compile(&self, bytes: Bytes) -> Result<Result<Compiled, LoadError>> {
        let _permit = self.compiles.acquire().await?;
        let runtime = self.runtime.clone();
        Ok(tokio::task::spawn_blocking(move || {
            faults::during_compile();
            runtime.compile(&bytes)
        })
        .await?)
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
                    calls: self.calls.clone(),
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

/// A running workload. Calls take `&mut self`, so they never overlap. If a
/// call's future is dropped, the call still runs to its end on its thread,
/// which then drops the workload, and every later call here is an error.
pub(crate) struct Instance {
    calls: Arc<Semaphore>,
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

    /// The state's chunks, as [`Workload::snapshot`].
    pub(crate) async fn snapshot(&mut self) -> Result<Result<Vec<Bytes>, WorkloadError>> {
        self.call(|w| Ok(w.snapshot()?.into_iter().map(Bytes::from).collect()))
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

    /// The state as JSON.
    pub(crate) async fn inspect(&mut self) -> Result<Result<String, WorkloadError>> {
        self.call(Workload::inspect).await
    }

    /// Runs later calls under `under`.
    pub(crate) async fn run_under(&mut self, under: RunsUnder) -> Result<()> {
        self.workload.as_mut().context(LOST)?.run_under(&under);
        Ok(())
    }

    /// What calls run under now.
    pub(crate) fn runs_under(&self) -> Result<RunsUnder> {
        let workload = self.workload.as_ref().context(LOST)?;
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
        blocking(&self.calls, &mut self.workload, call).await
    }
}

const LOST: &str = "the workload was lost by an earlier call";

/// Whether `error` is a call that did not run to its end, such as a panic in
/// the host, so a caller that takes a failure as the workload's own can tell
/// them apart.
pub(crate) fn call_lost(error: &anyhow::Error) -> bool {
    error.is::<JoinError>()
}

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
    let mut value = slot.take().context(LOST)?;
    let (value, out) = tokio::task::spawn_blocking(move || {
        let out = call(&mut value);
        (value, out)
    })
    .await?;
    *slot = Some(value);
    Ok(out)
}

#[cfg(test)]
mod tests;
