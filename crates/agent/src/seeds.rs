//! Taking a seed from a workload's state, and starting a copy from one
//! (#480, [`felixd_core::seed`]).

use anyhow::{Context, Result, anyhow};
use felixd_core::names;
use felixd_core::seed::Seed;
use felixd_core::spec::WorkloadSpec;
use felixd_runtime::WorkloadError;

use crate::engine::Instance;
use crate::felix::Felix;
use crate::snapshots::{self, ReadError, Snapshot};

/// Restores `spec`'s seed into `workload`, a fresh instance of the module
/// that took it, when the spec starts from one. Every start from the
/// initial state goes through it, so a holder, `check` and `replay` begin
/// alike. The inner error is the workload's own, that it can't restore it.
pub(crate) async fn restore(
    felix: &Felix,
    spec: &WorkloadSpec,
    module: &str,
    workload: &mut Instance,
) -> Result<Result<(), WorkloadError>> {
    let Some(seed) = &spec.start_from else {
        return Ok(Ok(()));
    };
    // A module other than the seed's, as a trial's, starts from its own
    // initial state: it can't read another module's state.
    if seed.module != module {
        return Ok(Ok(()));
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
