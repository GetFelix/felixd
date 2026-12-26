//! Taking a seed from a workload's state, and starting a copy from one
//! (#480, [`felixd_core::seed`]).

use anyhow::{Context, Result, anyhow, bail};
use felix_client::ConditionalWrite;
use felixd_core::module::{self, ModuleInfo};
use felixd_core::names;
use felixd_core::response::{self, Outcome, Response};
use felixd_core::seed::Seed;
use felixd_core::spec::WorkloadSpec;
use felixd_runtime::WorkloadError;

use crate::engine::Instance;
use crate::felix::Felix;
use crate::runner::poison;
use crate::snapshots::{self, ReadError, Snapshot};

/// Restores `spec`'s seed into `workload`, a fresh instance of `module`,
/// when the spec starts from one. Every start from the initial state goes
/// through it, so a holder, `check` and `replay` begin alike. A module other
/// than the seed's, as a trial's, restores it only where it declares it reads
/// the seed module's layout ([`module::can_restore`]), as with a snapshot,
/// and is refused in words otherwise: from its own initial state it would
/// be compared with a copy that began elsewhere. `bytes` are `module`'s when
/// it may not be in the store. The inner error is the workload's own, that
/// it can't restore it.
pub(crate) async fn restore(
    felix: &Felix,
    spec: &WorkloadSpec,
    (module, bytes): (&str, Option<&[u8]>),
    workload: &mut Instance,
) -> Result<Result<(), WorkloadError>> {
    let Some(seed) = &spec.start_from else {
        return Ok(Ok(()));
    };
    if seed.module != module {
        let info = |what: String, bytes: &[u8]| {
            ModuleInfo::of(bytes).map_err(|e| anyhow!("{what} can't be read: {e}"))
        };
        let recorded = crate::check::module_bytes(felix, &seed.module).await?;
        let recorded = info(format!("the seed's module {}", seed.module), &recorded)?;
        let candidate = match bytes {
            Some(bytes) => info(format!("module {module}"), bytes)?,
            None => info(
                format!("module {module}"),
                &crate::check::module_bytes(felix, module).await?,
            )?,
        };
        if let Err(why) = module::can_restore(&recorded, &candidate) {
            // The same on every node, however often it is tried.
            return Err(poison(format!(
                "the workload starts from {}@{}, a state module {module} can't read: {why}",
                seed.workload, seed.at
            )));
        }
    }
    let chunks = chunks(felix, seed).await?;
    workload
        .restore(chunks, seed.outstanding.len() as u64, seed.alarm())
        .await
}

/// The seed's chunks, each checked against its sha256.
async fn chunks(felix: &Felix, seed: &Seed) -> Result<Vec<bytes::Bytes>> {
    let snapshot = Snapshot::Chunked(seed.manifest());
    let place = format!("the seed from {}@{}", seed.workload, seed.at);
    snapshots::chunks(felix, &place, &snapshot)
        .await
        .map_err(|error| match error {
            ReadError::Felix(error) => error.context(format!("reading {place}")),
            ReadError::Bad(why) | ReadError::Newer(why) => {
                anyhow!("{why}").context(format!("{place} in {}", names::CHUNKS))
            }
        })
        .context("the workload starts from another's state")
}

/// Answers `unknown`, on the response stream of `id`, a new workload, each
/// request its seed carries as outstanding: the copy never performs the
/// source's requests, so whether they were done is unknown to it, as it is
/// of a request whose executor was lost. They are written once, at epoch 0,
/// before the spec: no holder writes at epoch 0, so a later holder's
/// executor reads them as answered and the trim knows `.out` never held
/// them ([`response::floor`]). A submit run again, or a projector after one
/// that died, finds them there.
///
/// `Ok(Some(why))` when they can't be written for good: the stream already
/// holds another's, so `id` isn't new. An error is Felix's, to try again.
pub(crate) async fn answer(felix: &Felix, id: &str, seed: &Seed) -> Result<Option<String>> {
    if seed.outstanding.is_empty() {
        return Ok(None);
    }
    let stream = names::response_stream(id);
    let records: Vec<Vec<u8>> = seed
        .requests()
        .map(|request| {
            response::encode(
                SEEDED,
                &Response {
                    request,
                    outcome: Outcome::Unknown,
                },
            )
        })
        .collect();
    loop {
        let tail = felix.tail(&stream).await?;
        let held = felix
            .read_range(&stream, felix.oldest_held(&stream).await?, tail)
            .await?;
        if held
            .iter()
            .any(|r| r.payload.as_ref() == records[0].as_slice())
        {
            return Ok(None);
        }
        if let Some(record) = held.first() {
            return Ok(Some(format!(
                "{stream} already holds {stream}:{}, so it isn't a new workload's to start from a \
                 seed",
                record.offset
            )));
        }
        match felix.publish_if(&stream, records.clone(), tail).await? {
            ConditionalWrite::Written { .. } => return Ok(None),
            // Read again: what landed past the tail decides.
            ConditionalWrite::Refused { .. } => {}
        }
    }
}

/// The epoch the answers to a seed's requests are written at, which no
/// holder takes.
pub(crate) const SEEDED: u64 = 0;
