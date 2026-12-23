//! A node's worker processes, one per key (#379): two workloads share a
//! worker only when their [`Key`]s are equal, so a module that escapes into
//! its worker reaches only copies of itself. A worker is started when its
//! key's module is first compiled, compiles that one module once, and lives
//! while a compiled module or an instance in it is held: the pool keeps only
//! a weak reference, so a key nothing uses any more has no process.

use std::collections::HashMap;
use std::path::PathBuf;
use std::sync::{Arc, Mutex, PoisonError, Weak};

use anyhow::Result;
use bytes::Bytes;
use felixd_core::worker::{Answer, Call, Key};
use felixd_runtime::LoadError;
use tokio::sync::Semaphore;

use super::{Compiled, Worker};

/// How a pool starts a worker.
pub(crate) enum Start {
    /// `exe worker`, a process of its own.
    Exe(PathBuf),
    /// On a thread of this process, over a socket pair, for tests.
    #[cfg(test)]
    Thread,
}

impl Start {
    async fn worker(&self, threads: u16) -> Result<Arc<Worker>> {
        match self {
            Start::Exe(exe) => Worker::start(exe, threads).await,
            #[cfg(test)]
            Start::Thread => {
                let (ours, theirs) = std::os::unix::net::UnixStream::pair()?;
                std::thread::spawn(move || crate::worker::serve(theirs));
                Worker::connect(ours, None, threads).await
            }
        }
    }
}

pub(crate) struct Pool {
    start: Start,
    threads: u16,
    slots: Mutex<HashMap<Key, Arc<Slot>>>,
    /// Compiles on the node at once, one per core. A key compiles one
    /// module, once, so one owner's many modules wait their turn like
    /// anyone's.
    compiles: Semaphore,
}

/// One key's worker, once started and its module compiled there.
#[derive(Default)]
struct Slot {
    worker: tokio::sync::Mutex<Option<(Weak<Worker>, String)>>,
}

impl Pool {
    pub(crate) fn new(start: Start, threads: u16, cores: usize) -> Arc<Pool> {
        Arc::new(Pool {
            start,
            threads,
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

    /// The workers running now, one per key.
    #[cfg(test)]
    pub(crate) fn workers(&self) -> usize {
        let slots = self.slots.lock().unwrap_or_else(PoisonError::into_inner);
        slots.values().filter(|slot| live(slot)).count()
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
        if let Some((worker, contract)) = &*started
            && let Some(worker) = worker.upgrade()
            && !worker.is_lost()
        {
            return Ok(Ok(compiled(key, worker, contract.clone())));
        }
        *started = None;
        let _permit = self.compiles.acquire().await?;
        let worker = self.start.worker(self.threads).await?;
        let answer = worker
            .call(Call::Compile {
                module: key.module.clone(),
                bytes: bytes.to_vec(),
            })
            .await?;
        match answer {
            Answer::Compiled { contract } => {
                *started = Some((Arc::downgrade(&worker), contract.clone()));
                Ok(Ok(compiled(key, worker, contract)))
            }
            Answer::NotLoaded(error) => Ok(Err(error)),
            other => Err(worker.broke(format!("{:?} answers a compile", other.kind()))),
        }
    }
}

/// Whether `slot`'s worker is still held somewhere. A slot being started
/// counts as live.
fn live(slot: &Slot) -> bool {
    match slot.worker.try_lock() {
        Ok(started) => started
            .as_ref()
            .is_some_and(|(worker, _)| worker.strong_count() > 0),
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
