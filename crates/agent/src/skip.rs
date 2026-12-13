//! Skipping a failed workload's poison input (#98): `felixd run --skip N`
//! records step `N` in the spec as passed over, so the workload runs on past
//! it, after copying the input to the workload's dead-letter stream
//! ([`felixd_core::dead`]).
//!
//! A skip is for a workload that has failed under its current spec, so no
//! holder is stepping it and none can step past `N` while the new spec is
//! written. `N` must come after everything the workload has run, by its
//! outputs and its latest snapshot, since every node, `check` and `replay`
//! pass over the step from the start of history. Skips already in the spec
//! are kept by every later one: they are history.

use std::collections::BTreeSet;

use anyhow::{Context, Result, bail};
use felixd_core::dead::{self, DeadLetter};
use felixd_core::merge;
use felixd_core::names;
use felixd_core::spec::WorkloadSpec;

use crate::felix::Felix;
use crate::ps;
use crate::runner::last_output;
use crate::snapshots;

/// The steps a new spec for workload `id` skips: every one `previous`, the
/// spec it replaces, skips, and `asked`. Returns them with the dead letters
/// of the ones `asked` adds, which must be [`bury`]'d before the spec is
/// written.
pub(crate) async fn skips_for(
    felix: &Felix,
    id: &str,
    previous: Option<&WorkloadSpec>,
    asked: &BTreeSet<u64>,
) -> Result<(BTreeSet<u64>, Vec<DeadLetter>)> {
    let mut skips = previous.map(|p| p.skips.clone()).unwrap_or_default();
    let added: Vec<u64> = asked.difference(&skips).copied().collect();
    if added.is_empty() {
        return Ok((skips, Vec::new()));
    }
    let Some(previous) = previous else {
        bail!("workload {id} does not exist, so it has no input to skip");
    };
    if ps::recorded_failure(felix, id, previous).await?.is_none() {
        bail!(
            "workload {id} has not failed under its current spec; --skip passes over the input \
             a failed workload stopped at"
        );
    }
    if let Some(stepped) = stepped_to(felix, id, &previous.output).await?
        && let Some(&at) = added.iter().find(|&&at| at <= stepped)
    {
        bail!("input {stepped} has already run, so input {at} cannot be skipped");
    }
    let mut letters = Vec::with_capacity(added.len());
    for &at in &added {
        letters.push(dead_letter(felix, id, previous, at).await?);
    }
    skips.extend(added);
    Ok((skips, letters))
}

/// The last step workload `id` has run, as far as its output stream `output`
/// and its latest snapshot show.
pub(crate) async fn stepped_to(felix: &Felix, id: &str, output: &str) -> Result<Option<u64>> {
    let stepped = last_output(felix, output, felix.tail(output).await?)
        .await?
        .map(|(_, last)| last.header.input_offset);
    let snapshots = names::snapshot_stream(id);
    let snap_tail = felix.tail(&snapshots).await?;
    let snapshot = snapshots::latest(felix, &snapshots, snap_tail)
        .await
        .map_err(snapshots::ReadError::into_anyhow)?
        .snapshot
        .map(|s| s.taken().header.input_offset);
    Ok(stepped.max(snapshot))
}

/// The input step `at` of workload `id` reads under `spec`: its input's
/// record at `at`, or for a merged workload the record the merge log's
/// entry at `at` names.
async fn dead_letter(felix: &Felix, id: &str, spec: &WorkloadSpec, at: u64) -> Result<DeadLetter> {
    let sources = spec.sources();
    let (source, source_offset) = if spec.merged() {
        let log = names::merge_stream(id);
        let record = record_at(felix, &log, at).await?;
        match merge::decode(&record) {
            Ok(merge::Record::Entry { entry, .. }) => {
                let source = sources
                    .get(usize::from(entry.input))
                    .with_context(|| format!("{log}:{at} names input {}", entry.input))?;
                (source.clone(), entry.offset)
            }
            Ok(_) => bail!("{log}:{at} is a claim, not a step"),
            Err(error) => bail!("{log}:{at} is not a merge record: {error}"),
        }
    } else {
        (sources[0].clone(), at)
    };
    let payload = record_at(felix, &source, source_offset).await?;
    Ok(DeadLetter {
        step: at,
        source,
        source_offset,
        payload,
    })
}

async fn record_at(felix: &Felix, stream: &str, at: u64) -> Result<Vec<u8>> {
    let records = felix.read_range(stream, at, at + 1).await?;
    let record = records
        .into_iter()
        .find(|r| r.offset == at)
        .with_context(|| format!("{stream} holds no record at {at} to skip"))?;
    Ok(record.payload.to_vec())
}

/// Appends each of `letters` to workload `id`'s dead-letter stream, except
/// those for a step it already holds, so running the same skip again after
/// a failure adds nothing.
pub(crate) async fn bury(felix: &Felix, id: &str, letters: &[DeadLetter]) -> Result<()> {
    if letters.is_empty() {
        return Ok(());
    }
    let stream = names::dead_letter_stream(id);
    let tail = felix.tail(&stream).await?;
    let mut buried = BTreeSet::new();
    let mut next = 0;
    while next < tail {
        let (page, after) = felix.read_page(&stream, next, tail).await?;
        for record in page {
            if let Ok(letter) = dead::decode(&record.payload) {
                buried.insert(letter.step);
            }
        }
        next = after;
    }
    for letter in letters.iter().filter(|l| !buried.contains(&l.step)) {
        let record = dead::encode(letter)
            .map_err(|e| anyhow::anyhow!("the dead letter for step {}: {e}", letter.step))?;
        felix.publish(&stream, record).await?;
    }
    Ok(())
}
