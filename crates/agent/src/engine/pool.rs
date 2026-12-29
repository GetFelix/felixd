//! A node's worker processes, one per key (#379): two workloads share a
//! worker only when their [`Key`]s are equal, so a module that escapes into
//! its worker reaches only copies of itself. A worker is started when its
//! key's module is first compiled, compiles that one module once, and lives
//! while a compiled module or an instance in it is held: the pool keeps only
//! a weak reference, so a key nothing uses any more has no process. A worker
//! that was lost is replaced at the key's next compile, after a wait that
//! doubles from 100 ms to 10 s while its workers keep being lost young.

use std::collections::HashMap;
use std::path::PathBuf;
use std::sync::{Arc, Mutex, PoisonError, Weak};
use std::time::Duration;

use anyhow::Result;
use bytes::Bytes;
use felixd_core::worker::{Answer, Call, Key};
use felixd_runtime::LoadError;
use tokio::sync::Semaphore;

use super::remote::Watch;
use super::{Compiled, Worker};

/// How a pool starts a worker.
pub(crate) enum Start {
    /// `exe worker`, a process of its own.
    Exe(PathBuf),
    /// On a thread of this process, over a socket pair, for tests.
    #[cfg(test)]
    Thread,
    /// Custom thread-backed worker starter, for testing hung compiles.
    #[cfg(test)]
    Custom(Box<dyn Fn(std::os::unix::net::UnixStream) + Send + Sync>),
}

impl Start {
    async fn worker(
        &self,
        threads: u16,
        ns_per_fuel: u64,
        compile_deadline: Duration,
    ) -> Result<Arc<Worker>> {
        match self {
            Start::Exe(exe) => Worker::start(exe, threads, ns_per_fuel, compile_deadline).await,
            #[cfg(test)]
            Start::Thread => {
                let (ours, theirs) = std::os::unix::net::UnixStream::pair()?;
                std::thread::spawn(move || {
                    crate::worker::serve_with_compile_deadline(theirs, compile_deadline)
                });
                Worker::connect_with_compile_deadline(
                    ours,
                    None,
                    threads,
                    ns_per_fuel,
                    compile_deadline,
                )
                .await
            }
            #[cfg(test)]
            Start::Custom(serve) => {
                let (ours, theirs) = std::os::unix::net::UnixStream::pair()?;
                serve(theirs);
                Worker::connect_with_compile_deadline(
                    ours,
                    None,
                    threads,
                    ns_per_fuel,
                    compile_deadline,
                )
                .await
            }
        }
    }
}

/// The first wait before a lost worker is replaced.
const FIRST_RESTART: Duration = Duration::from_millis(100);

/// The longest wait before a lost worker is replaced. A worker that ran this
/// long before it was lost starts the waits over.
const LAST_RESTART: Duration = Duration::from_secs(10);

/// How long a pool keeps the slot of a key whose worker failed and that
/// nothing holds, so a key that comes back soon still waits before its next
/// worker. After this a key that moved away from the node leaves nothing.
const KEEP_FAILED: Duration = LAST_RESTART.saturating_mul(3);

/// How long to wait before replacing the `losses`th worker lost in a row.
fn restart_wait(losses: u32) -> Duration {
    FIRST_RESTART
        .saturating_mul(1 << losses.saturating_sub(1).min(16))
        .min(LAST_RESTART)
}

pub(crate) struct Pool {
    start: Start,
    threads: u16,
    ns_per_fuel: u64,
    compile_deadline: Duration,
    /// Whether a worker must say it applied its whole sandbox
    /// (`--workers required`).
    required: bool,
    slots: Mutex<HashMap<Key, Arc<Slot>>>,
    /// Compiles on the node at once, one per core. A key compiles one
    /// module, once, so one owner's many modules wait their turn like
    /// anyone's.
    compiles: Semaphore,
}

/// One key's worker, once started and its module compiled there.
#[derive(Default)]
struct Slot {
    worker: tokio::sync::Mutex<Started>,
}

#[derive(Default)]
struct Started {
    /// The worker and the contract its module implements.
    worker: Option<(Weak<Worker>, String)>,
    /// The last worker started, to tell whether it failed.
    last: Option<Watch>,
    /// Workers of the key lost in a row, each before it had run
    /// [`LAST_RESTART`].
    losses: u32,
}

impl Pool {
    pub(crate) fn new(
        start: Start,
        threads: u16,
        cores: usize,
        (ns_per_fuel, required): (u64, bool),
    ) -> Arc<Pool> {
        Self::with_compile_deadline(
            start,
            threads,
            cores,
            (ns_per_fuel, required),
            super::remote::COMPILE_DEADLINE,
        )
    }

    pub(crate) fn with_compile_deadline(
        start: Start,
        threads: u16,
        cores: usize,
        (ns_per_fuel, required): (u64, bool),
        compile_deadline: Duration,
    ) -> Arc<Pool> {
        Arc::new(Pool {
            start,
            threads,
            ns_per_fuel,
            compile_deadline,
            required,
            slots: Mutex::new(HashMap::new()),
            compiles: Semaphore::new(cores),
        })
    }

    /// `key`'s slot. Slots whose worker has gone are dropped on the way.
    fn slot(&self, key: &Key) -> Arc<Slot> {
        let mut slots = self.slots.lock().unwrap_or_else(PoisonError::into_inner);
        slots.retain(|k, slot| k == key || Arc::strong_count(slot) > 1 || live(slot));
        slots.entry(key.clone()).or_default().clone()
    }

    /// Starts a worker, refused when the pool requires the whole sandbox
    /// and the worker lacks part of it.
    pub(crate) async fn worker(&self) -> Result<Arc<Worker>> {
        let worker = self
            .start
            .worker(self.threads, self.ns_per_fuel, self.compile_deadline)
            .await?;
        let missing = worker.sandbox().missing();
        if self.required && !missing.is_empty() {
            anyhow::bail!(
                "the worker did not apply {} of its sandbox, which --workers required needs",
                missing.join(", ")
            );
        }
        Ok(worker)
    }

    /// The workers running now, one per key.
    #[cfg(test)]
    pub(crate) fn workers(&self) -> usize {
        let slots = self.slots.lock().unwrap_or_else(PoisonError::into_inner);
        slots
            .values()
            .filter(|slot| {
                slot.worker.try_lock().map_or(true, |started| {
                    started
                        .worker
                        .as_ref()
                        .is_some_and(|(worker, _)| worker.strong_count() > 0)
                })
            })
            .count()
    }

    /// `bytes`, the module `key` names, compiled in the key's worker. The
    /// first compile for a key starts its worker; a worker that has gone or
    /// was lost is replaced. A module that does not load leaves no worker.
    pub(crate) async fn compile(
        &self,
        key: &Key,
        bytes: Bytes,
    ) -> Result<Result<Compiled, LoadError>> {
        let slot = self.slot(key);
        let mut started = slot.worker.lock().await;
        if let Some((worker, contract)) = &started.worker
            && let Some(worker) = worker.upgrade()
            && !worker.is_lost()
        {
            return Ok(Ok(compiled(key, worker, contract.clone())));
        }
        started.worker = None;
        if let Some(lived) = started.last.take().and_then(|last| last.failed_after()) {
            started.losses = if lived >= LAST_RESTART {
                1
            } else {
                started.losses + 1
            };
            let wait = restart_wait(started.losses);
            tracing::info!(?wait, losses = started.losses, "replacing a lost worker");
            tokio::time::sleep(wait).await;
        }
        let _permit = self.compiles.acquire().await?;
        let worker = self.worker().await?;
        started.last = Some(worker.watch());
        let answer = worker
            .compile(Call::Compile {
                module: key.module.clone(),
                bytes: bytes.to_vec(),
            })
            .await?;
        match answer {
            Answer::Compiled { contract } => {
                started.worker = Some((Arc::downgrade(&worker), contract.clone()));
                Ok(Ok(compiled(key, worker, contract)))
            }
            Answer::NotLoaded(error) => Ok(Err(error)),
            other => Err(worker.broke(format!("{:?} answers a compile", other.kind()))),
        }
    }
}

/// Whether `slot`'s worker is still held somewhere, or failed less than
/// [`KEEP_FAILED`] ago, so the wait before the next one is kept. A slot
/// being started counts as live.
fn live(slot: &Slot) -> bool {
    match slot.worker.try_lock() {
        Ok(started) => {
            started
                .worker
                .as_ref()
                .is_some_and(|(worker, _)| worker.strong_count() > 0)
                || started
                    .last
                    .as_ref()
                    .is_some_and(|last| last.failed_within(KEEP_FAILED))
        }
        Err(_) => true,
    }
}

fn compiled(key: &Key, worker: Arc<Worker>, contract: String) -> Compiled {
    Compiled::Worker {
        worker,
        module: key.module.clone(),
        contract,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// The wait before a lost worker is replaced doubles from 100 ms and
    /// stops at 10 s.
    #[test]
    fn restarts_back_off_to_ten_seconds() {
        let waits: Vec<_> = (1..=9).map(restart_wait).collect();
        let ms = |ms| Duration::from_millis(ms);
        assert_eq!(
            waits,
            [
                ms(100),
                ms(200),
                ms(400),
                ms(800),
                ms(1600),
                ms(3200),
                ms(6400),
                ms(10_000),
                ms(10_000)
            ]
        );
        assert_eq!(restart_wait(u32::MAX), LAST_RESTART);
    }
}
