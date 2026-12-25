//! The `modules` cache: storing a module, whole or in chunks, and reading it
//! back. Every reader of module bytes comes through [`fetch`], so a chunked
//! module is joined and checked in one place. The layout is described in
//! [`felixd_core::module`].

use anyhow::{Result, bail};
use bytes::Bytes;
use felixd_core::module::{self, CHUNK_BYTES, Corrupt, Head, Manifest};
use felixd_core::names;
use felixd_core::spec::WorkloadSpec;
use tokio::task::JoinSet;

use crate::felix::{Felix, Lookup};
use felixd_core::keyed::Secret;

/// How many chunks are in flight at once.
const PARALLEL: usize = 4;

/// What [`fetch`] found under a module's key.
#[derive(Debug)]
pub enum Fetched {
    /// The module, checked against its key.
    Found(Bytes),
    /// The module, or one of its chunks, is not in the cache. This names it
    /// and the cache it was looked for in.
    Missing(String),
    /// What is stored does not make up the module.
    Corrupt(Corrupt),
}

/// A module as [`put`] stored it.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Stored {
    /// The module's key: its sha256.
    pub key: String,
    /// Whether its chunks went to the `chunks` cache under keyed addresses
    /// (#77), which only a node at [`module::KEYED_READS`] reads.
    pub keyed: bool,
}

/// Stores `module` in the `modules` cache and returns its key. A module too
/// large to store whole is cut into chunks, which go to the `chunks` cache
/// under their keyed addresses when the namespace has a chunk secret
/// (`felixd init` makes one), and to `modules` under `<key>/<n>` when it has
/// none. Chunks go first and the manifest last, so a key never names a chunk
/// that was not written. Putting the same module again rewrites the same
/// bytes, which repairs a chunk that was lost. A put that fails part way
/// leaves chunks no manifest names, which `felixd gc --modules` deletes.
pub async fn put(felix: &Felix, module: &[u8]) -> Result<Stored> {
    let secret = secret_for(felix, module).await?;
    put_with(felix, module, secret.as_ref()).await
}

/// The secret [`put`] stores `module`'s chunks under: the namespace's chunk
/// secret for a module too large to store whole, if there is one. A caller
/// that needs to know before it puts whether the module will be keyed reads
/// this, then puts with [`put_with`].
///
/// `None` too for a module that a spec below [`module::KEYED_READS`] names. A
/// module has one manifest, whoever put it, so a keyed one would take the
/// place of the one that spec's nodes read, and an older build among them
/// would fail the workload on it.
pub async fn secret_for(felix: &Felix, module: &[u8]) -> Result<Option<Secret>> {
    if module.len() <= module::MAX_WHOLE_BYTES {
        return Ok(None);
    }
    let Some(secret) = chunk_secret(felix).await? else {
        return Ok(None);
    };
    let hash = module::hash(module);
    let workloads = felix.entries(names::WORKLOADS).await?;
    let read_as_before = workloads.iter().any(|(_, value)| {
        WorkloadSpec::decode(value).is_ok_and(|spec| {
            spec.reads < module::KEYED_READS
                && (spec.module == hash || spec.upgrades.iter().any(|u| u.module == hash))
        })
    });
    Ok((!read_as_before).then_some(secret))
}

/// As [`put`], with the chunks under `secret`'s addresses in `chunks`, or
/// in `modules` without one.
pub async fn put_with(felix: &Felix, module: &[u8], secret: Option<&Secret>) -> Result<Stored> {
    if let Some(why) = module::size_problem(module.len() as u64, module::MAX_MODULE_BYTES) {
        bail!(why);
    }
    let key = module::hash(module);
    let secret = secret.filter(|_| module.len() > module::MAX_WHOLE_BYTES);
    let (parts, cache) = match secret {
        Some(secret) => (module::split_keyed(module, secret), names::CHUNKS),
        None => (module::split(module), names::MODULES),
    };
    // A small value that is not WebAssembly would be stored but never read.
    module::read_head(&key, &parts.head)?;
    let mut writes = JoinSet::new();
    let mut chunks = parts.chunks.iter();
    loop {
        while writes.len() < PARALLEL
            && let Some((chunk_key, chunk)) = chunks.next()
        {
            let felix = felix.clone();
            let (chunk_key, chunk) = (chunk_key.clone(), Bytes::copy_from_slice(chunk));
            writes.spawn(async move { felix.cache_put(cache, &chunk_key, chunk).await });
        }
        match writes.join_next().await {
            Some(done) => done??,
            None => break,
        }
    }
    felix
        .cache_put(names::MODULES, &key, Bytes::copy_from_slice(&parts.head))
        .await?;
    Ok(Stored {
        key,
        keyed: secret.is_some(),
    })
}

/// The namespace's chunk secret, `None` where `felixd init` has not made one
/// or this caller may not read it: its chunks then go to `modules` as
/// before.
pub async fn chunk_secret(felix: &Felix) -> Result<Option<Secret>> {
    let stored = match felix
        .cache_lookup(names::SECRETS, names::CHUNK_SECRET)
        .await
    {
        Ok(Lookup::Value(Some(stored))) => stored,
        Ok(_) => return Ok(None),
        Err(error) if crate::felix::forbidden(&error) => return Ok(None),
        Err(error) => return Err(error),
    };
    match Secret::from_stored(&stored) {
        Some(secret) => Ok(Some(secret)),
        None => bail!(
            "{} in {} is {} bytes, not a chunk secret",
            names::CHUNK_SECRET,
            names::SECRETS,
            stored.len()
        ),
    }
}

/// Reads module `key`. The error is a failed read of the cache; a module that
/// is absent or wrong is a [`Fetched`] outcome.
pub async fn fetch(felix: &Felix, key: &str) -> Result<Fetched> {
    let Some(value) = felix.cache_get(names::MODULES, key).await? else {
        return Ok(Fetched::Missing(format!(
            "module {key}, in {}",
            names::MODULES
        )));
    };
    let manifest = match module::read_head(key, &value) {
        Ok(Head::Whole) => return Ok(Fetched::Found(value)),
        Ok(Head::Chunked(manifest)) => manifest,
        Err(corrupt) => return Ok(Fetched::Corrupt(corrupt)),
    };
    let joined = match fetch_chunks(felix, key, &manifest).await? {
        Ok(joined) => joined,
        Err(other) => return Ok(other),
    };
    match module::verify(key, &joined) {
        Ok(()) => Ok(Fetched::Found(joined.into())),
        Err(corrupt) => Ok(Fetched::Corrupt(corrupt)),
    }
}

/// The chunks of module `key`, checked one by one and joined. A few are read
/// at a time; each lands at its own offset, so the order is the manifest's.
/// The inner error is the first missing or wrong chunk to come back.
async fn fetch_chunks(
    felix: &Felix,
    key: &str,
    manifest: &Manifest,
) -> Result<std::result::Result<Vec<u8>, Fetched>> {
    let mut joined = vec![0u8; manifest.bytes() as usize];
    let mut reads = JoinSet::new();
    let mut next = 0;
    loop {
        while reads.len() < PARALLEL && next < manifest.len() {
            let felix = felix.clone();
            let n = next;
            let (cache, chunk_key) = manifest.chunk_at(key, n);
            reads.spawn(async move {
                let chunk = felix.cache_get(cache, &chunk_key).await;
                (n, chunk)
            });
            next += 1;
        }
        let Some(done) = reads.join_next().await else {
            return Ok(Ok(joined));
        };
        let (n, chunk) = done?;
        let Some(chunk) = chunk? else {
            let (cache, _) = manifest.chunk_at(key, n);
            return Ok(Err(Fetched::Missing(format!(
                "chunk {n} of module {key}, in {cache}"
            ))));
        };
        if let Err(corrupt) = manifest.check_chunk(key, n, &chunk) {
            return Ok(Err(Fetched::Corrupt(corrupt)));
        }
        let at = n * CHUNK_BYTES;
        joined[at..at + chunk.len()].copy_from_slice(&chunk);
    }
}
