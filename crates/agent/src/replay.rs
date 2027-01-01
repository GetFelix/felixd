//! `felixd replay`: rebuilds a workload's state as of an input offset or a
//! time, from the nearest snapshot and the inputs after it, or compares the
//! outputs a replay produces with the ones on the stream. Writes nothing.
//! Another module may replay the recorded inputs, from the recorded module's
//! snapshot when it declares it can read it.

use std::collections::BTreeSet;
use std::ops::Range;

use anyhow::{Context, Result, anyhow, bail};
use bytes::Bytes;
use felixd_core::check::Produced;
use felixd_core::guest_names::GuestNames;
use felixd_core::guest_settings::{Change, GuestSettings};
use felixd_core::module::{self, ModuleInfo, SectionError, Unreadable};
use felixd_core::names;
use felixd_core::output;
use felixd_core::replay::{self, Divergence, Initial, Recorded, Start};
use felixd_core::response::Response;
use felixd_core::schedule::{
    self,
    placements::{self, Moved, Placements},
};
use felixd_core::seed::{Seed, SeedAlarm, SeedChunk};
use felixd_core::snapshot::SnapshotHeader;
use felixd_core::spec::{Limits, RunsUnder, WorkloadSpec};
use felixd_core::whatif::{Decisions, Tracker, WhatIf};
use felixd_core::worker::Key;

use crate::as_of;
use crate::check::{judged, module_bytes, read_held};
use crate::engine::{Engine, Instance};
use crate::faults;
use crate::felix::{Felix, Lookup, Trimmed};
use crate::input::{self, Feed};
use crate::settings::Settings;
use crate::snapshots::{self, Snapshot};
use crate::specs;
use crate::upgrade::{Instead, Upgrades};

/// Where a replay stops.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Target {
    /// The state after the input at this offset.
    Offset(u64),
    /// The state after every input appended before this time, in
    /// microseconds since the Unix epoch. For a workload with several
    /// inputs, after every merge entry appended to the merge log before it.
    Time(u64),
}

/// What a replay runs over the recorded inputs in place of what the workload
/// ran. By default nothing: it runs the modules, settings and names the workload did.
#[derive(Clone, Copy, Debug, Default)]
pub struct Trial<'a> {
    /// The hash of a module in the `modules` cache or the path of a component
    /// file, run over every input under the settings recorded for each.
    pub module: Option<&'a str>,
    /// The settings, all of them, for every input ([`settings_after`]).
    pub settings: Option<&'a GuestSettings>,
    /// The names, all of them, for every input (#454).
    pub names: Option<&'a GuestNames>,
}

/// The settings workload `id` ends on after `change`, for a [`Trial`].
pub async fn settings_after(
    settings: &Settings,
    id: &str,
    change: &Change,
) -> Result<GuestSettings> {
    let (_, spec) = open(settings, id).await?;
    Ok(spec.settings_at(u64::MAX).changed(change)?)
}

/// The state a replay rebuilt and how it got there.
#[derive(Debug)]
pub struct Replayed {
    /// Inputs below this offset are in the state.
    pub end: u64,
    /// Where the state began: a snapshot or the initial state.
    pub start: Start,
    /// How many inputs it ran after the snapshot.
    pub steps: u64,
    /// What the workload's `inspect` returned.
    pub state: String,
    /// The inputs it ran that ran under another determinism ABI than this
    /// build's, each with that ABI ([`WorkloadSpec::other_abis`]).
    pub other_abis: Vec<(Range<u64>, String)>,
}

/// What a diff compared, and the first divergence it found.
#[derive(Debug)]
pub struct Diffed {
    /// Outputs of inputs in `from..end` were compared.
    pub from: u64,
    pub end: u64,
    /// Where the state began: a snapshot or the initial state.
    pub start: Start,
    /// How many outputs matched.
    pub matched: u64,
    pub divergence: Option<Divergence>,
    /// With `all`, every divergence after the first.
    pub more: Vec<Divergence>,
    /// The inputs it ran that ran under another determinism ABI than this
    /// build's, each with that ABI ([`WorkloadSpec::other_abis`]).
    pub other_abis: Vec<(Range<u64>, String)>,
}

/// What to say of inputs `range`, which ran under determinism ABI `abi`
/// and were replayed under this build's (#62): runtimes are not kept per
/// ABI yet, so the replay is not the exact one their owner ran.
pub fn other_abi_note(range: &Range<u64>, abi: &str) -> String {
    format!(
        "inputs {} below {} ran under determinism ABI {abi}; replayed under this build's {}, \
         not as they ran",
        range.start,
        range.end,
        faults::abi()
    )
}

#[cfg(test)]
mod tests;

/// Rebuilds workload `id` as of `to` on a fresh instance under the limits in
/// its spec. With a `trial`, that runs instead. Another module starts from
/// the recorded module's nearest snapshot when it declares it can read it,
/// and from the initial state when it does not. With `from_start` no
/// snapshot is restored.
///
/// It reads the input and snapshot streams' tails, which Felix only reports to
/// a conditional write, so it needs publish grants on them although it writes
/// nothing (Felix #1621).
pub async fn replay(
    settings: &Settings,
    id: &str,
    to: Target,
    trial: Trial<'_>,
    from_start: bool,
) -> Result<Replayed> {
    let (felix, spec) = open(settings, id).await?;
    let mut feed = Feed::new(&felix, id, &spec);
    let input_tail = felix.tail(feed.stream()).await?;
    let end = end_of(&felix, feed.stream(), Some(to), input_tail).await?;
    let (mut workload, start, kept, mut upgrades) =
        start(&felix, id, &spec, trial, end, from_start).await?;
    let mut steps = 0;
    let other_abis = spec.other_abis(replay::first_input(start.snapshot()), end, &faults::abi());
    run_inputs(
        &mut feed,
        (&mut workload, &mut upgrades),
        &spec.skips,
        &[],
        replay::first_input(start.snapshot()),
        end,
        |_, _| {
            steps += 1;
            None::<()>
        },
    )
    .await
    .map_err(|e| older_than_snapshots(e, &start, &kept, end.saturating_sub(1), 0))?;
    let state = workload.inspect().await?.context("inspect")?;
    Ok(Replayed {
        end,
        start,
        steps,
        state,
        other_abis,
    })
}

/// Takes a seed of workload `id`: its state after its step `at`, rebuilt as
/// [`replay`] rebuilds it, with the chunks put in cache `chunks` under the
/// namespace's keyed addresses (#480). A copy whose spec names it starts
/// from that state. The requests the workload had outstanding after `at`
/// are named in it, by their records on `.out`, and the copy is answered
/// each `unknown`: it never performs them.
pub async fn seed(settings: &Settings, id: &str, at: u64) -> Result<Seed> {
    let (felix, spec) = open(settings, id).await?;
    let secret = crate::module_store::chunk_secret(&felix).await?.context(
        "the namespace has no chunk secret to keep a seed under: run `felixd init` again",
    )?;
    let feed = Feed::new(&felix, id, &spec);
    let input_tail = felix.tail(feed.stream()).await?;
    let end = end_of(&felix, feed.stream(), Some(Target::Offset(at)), input_tail).await?;
    if spec.skips(at) {
        bail!("input {at} is skipped, so no state is after it: take the step before it");
    }
    // The requests outstanding since before the snapshot it starts from are
    // named only by a replay from the first input.
    let (mut workload, open) = match replay_asking(&felix, id, &spec, at, end, false).await? {
        (workload, Some(open)) => (workload, open),
        (_, None) => match replay_asking(&felix, id, &spec, at, end, true).await {
            Ok((workload, Some(open))) => (workload, open),
            Ok((_, None)) => {
                bail!("workload {id}'s outstanding requests after input {at} can't be named")
            }
            Err(error) => {
                return Err(error.context(format!(
                    "workload {id} had requests outstanding after input {at} that it asked \
                     before its snapshot, which only a replay from its first input names"
                )));
            }
        },
    };
    if open.len() as u64 != workload.outstanding() {
        bail!(
            "workload {id} has {} requests outstanding after input {at}, but its replay named {}",
            workload.outstanding(),
            open.len()
        );
    }
    let outstanding = epochs_of(&felix, &spec.output, &open).await?;
    let alarm = workload.alarm();
    let chunks = workload
        .snapshot()
        .await?
        .map_err(|e| anyhow!("the workload couldn't take its state: {e}"))?
        .all()
        .await?;
    let (refs, addresses) = crate::archive::put_keyed(&felix, &chunks, &secret).await?;
    let seed = Seed {
        workload: id.to_owned(),
        at,
        module: spec.module_at(at).to_owned(),
        chunks: refs
            .iter()
            .zip(&addresses)
            .map(|(chunk, address)| SeedChunk {
                sha256: felixd_core::seed::hex(&chunk.sha256),
                address: felixd_core::seed::hex(address),
            })
            .collect(),
        outstanding,
        alarm: alarm.map(|a| SeedAlarm {
            input_offset: a.request.input_offset,
            index: a.request.index,
            due: a.due,
        }),
    };
    seed.validate(&seed.module)?;
    Ok(seed)
}

/// Replays workload `id` up to `end`, from its last snapshot before it or,
/// with `from_start`, its first input, and names the requests outstanding
/// after it: those asked and not answered on the way. `None` when some were
/// asked before the replay started, which it can't name.
async fn replay_asking(
    felix: &Felix,
    id: &str,
    spec: &WorkloadSpec,
    at: u64,
    end: u64,
    from_start: bool,
) -> Result<(Instance, Option<BTreeSet<output::OutputHeader>>)> {
    let mut feed = Feed::new(felix, id, spec);
    let (mut workload, start, kept, mut upgrades) =
        start(felix, id, spec, Trial::default(), end, from_start).await?;
    let before = workload.outstanding();
    let mut asked = BTreeSet::new();
    let mut answered = BTreeSet::new();
    run_admitted(
        &mut feed,
        (&mut workload, &mut upgrades),
        &spec.skips,
        &[],
        (replay::first_input(start.snapshot()), end),
        |_, response| {
            if response.outcome.answers_outstanding() {
                answered.insert(response.request.header);
            }
            true
        },
        |offset, produced| {
            for (index, produced) in produced.iter().enumerate() {
                // An alarm is never outstanding (#456): the seed carries it apart.
                if let Produced::Request {
                    held: false, kind, ..
                } = produced
                    && kind != felixd_core::alarm::KIND
                {
                    asked.insert(output::OutputHeader {
                        input_offset: offset,
                        index: index as u32,
                    });
                }
            }
            None::<()>
        },
    )
    .await
    .map_err(|e| older_than_snapshots(e, &start, &kept, at, 0))?;
    let earlier = answered.difference(&asked).count() as u64;
    let open: BTreeSet<_> = asked.difference(&answered).copied().collect();
    Ok((workload, (before <= earlier).then_some(open)))
}

/// The ids of the requests at `open`, by their records on `output`.
async fn epochs_of(
    felix: &Felix,
    output: &str,
    open: &BTreeSet<output::OutputHeader>,
) -> Result<Vec<felixd_core::seed::SeedRequest>> {
    if open.is_empty() {
        return Ok(Vec::new());
    }
    let tail = felix.tail(output).await?;
    let held = read_held(felix, output, tail).await?;
    let mut epochs = std::collections::BTreeMap::new();
    for record in &held.records {
        if let Some((id, _)) = output::decode(&record.payload)
            .ok()
            .and_then(output::Record::request)
            && open.contains(&id.header)
        {
            epochs.entry(id.header).or_insert(id.epoch);
        }
    }
    open.iter()
        .map(|header| {
            let epoch = epochs.get(header).with_context(|| {
                format!(
                    "the request input {} asked at index {} is no longer on {output}, so its id \
                     can't be named",
                    header.input_offset, header.index
                )
            })?;
            Ok(felixd_core::seed::SeedRequest {
                input_offset: header.input_offset,
                index: header.index,
                epoch: *epoch,
            })
        })
        .collect()
}

/// Replays workload `id` over inputs `from` up to `to`, or every input, and
/// compares each output it produces with the one recorded on the output
/// stream, by header and payload digest. It stops at the first divergence,
/// and at the last input with a recorded output, which the workload may not
/// have got past yet. `trial` and `from_start` are as for [`replay`]. With
/// `all` it carries on past divergences and reports each, which says
/// something for a workload whose outputs depend on their input alone, such
/// as admission: with another module, which recorded requests it decides
/// otherwise.
pub async fn diff(
    settings: &Settings,
    id: &str,
    from: Target,
    to: Option<Target>,
    trial: Trial<'_>,
    all: bool,
    from_start: bool,
) -> Result<Diffed> {
    let (felix, spec) = open(settings, id).await?;
    let from = first_of(&felix, id, &spec, from).await?;
    // The output stream first, so every input a recorded output came from is
    // on the input stream when its tail is read.
    let output_tail = felix.tail(&spec.output).await?;
    let held = read_held(&felix, &spec.output, output_tail).await?;
    let (records, cut) = (held.records, held.cut);
    // A cut head leaves outputs only from the oldest kept snapshot on, so the
    // diff starts right after it, as `felixd check` does.
    let from = match held.trimmed {
        Some(error) if from_start => return Err(Trimmed::explained(error, "felixd replay")),
        Some(error) => {
            let kept = records
                .iter()
                .rev()
                .find_map(|r| output::decode(&r.payload).ok()?.trim());
            let kept = kept.ok_or_else(|| Trimmed::explained(error, "felixd replay"))?;
            from.max(kept.step + 1)
        }
        None => from,
    };
    let mut feed = Feed::new(&felix, id, &spec);
    let input_tail = felix.tail(feed.stream()).await?;
    let end = end_of(&felix, feed.stream(), to, input_tail).await?;
    let recorded = Recorded::read(
        records.iter().map(|r| (r.offset, r.payload.as_ref())),
        from..end,
    )
    .map_err(|e| anyhow!("{} holds a record that does not decode: {e}", spec.output))?;
    let end = end.min(recorded.end());
    // The upgrades the stream was written under, which may be later than the
    // cached spec's. `start` takes them from the spec it is given.
    let (judged_spec, limits) = judged(&felix, id, &spec, &records, cut).await?;
    let (mut workload, start, kept, mut upgrades) =
        start(&felix, id, &judged_spec, trial, from, from_start).await?;
    let other_abis =
        judged_spec.other_abis(replay::first_input(start.snapshot()), end, &faults::abi());
    let mut matched = 0;
    let mut found_all = Vec::new();
    let first = run_inputs(
        &mut feed,
        (&mut workload, &mut upgrades),
        &judged_spec.skips,
        &limits,
        replay::first_input(start.snapshot()),
        end,
        |offset, outputs| {
            if offset < from {
                return None;
            }
            let found = recorded.compare(offset, outputs);
            if found.is_none() {
                matched += outputs.len() as u64;
            }
            if all {
                found_all.extend(found);
                return None;
            }
            found
        },
    )
    .await
    .map_err(|e| older_than_snapshots(e, &start, &kept, from, 1))?;
    let mut found_all = first.into_iter().chain(found_all);
    Ok(Diffed {
        from,
        end,
        start,
        matched,
        divergence: found_all.next(),
        more: found_all.collect(),
        other_abis,
    })
}

/// Runs `trial` over the last `window` inputs workload `id` has run, as a
/// shadow of an upgrade to it (#102): from the nearest snapshot before them, which the
/// module must declare it can read, and comparing every output with the
/// recorded one. An input that fails the module is an error. Outputs that
/// differ are reported, not refused, since an upgrade may mean to change
/// them. Writes nothing.
pub async fn shadow(
    settings: &Settings,
    id: &str,
    trial: Trial<'_>,
    window: u64,
) -> Result<Diffed> {
    let (felix, spec) = open(settings, id).await?;
    let feed = Feed::new(&felix, id, &spec);
    let tail = felix.tail(feed.stream()).await?;
    let from = tail.saturating_sub(window);
    diff(settings, id, Target::Offset(from), None, trial, true, false).await
}

/// Where a live shadow of workload `id` starts ([`shadow_live`]): the next
/// input to arrive, on its input stream or its merge log.
pub async fn live_from(settings: &Settings, id: &str) -> Result<u64> {
    let (felix, spec) = open(settings, id).await?;
    let feed = Feed::new(&felix, id, &spec);
    felix.tail(feed.stream()).await
}

/// Waits, up to `within`, until workload `id` has recorded what it made of
/// `window` live inputs from `from`, as [`live_from`] gave it, then runs
/// `trial` over them as [`shadow`] does over recorded ones (#102). An input that
/// fails the module is an error, as is a workload that does not get through
/// the window in time. Writes nothing.
pub async fn shadow_live(
    settings: &Settings,
    id: &str,
    trial: Trial<'_>,
    from: u64,
    window: u64,
    within: std::time::Duration,
) -> Result<Diffed> {
    let (felix, spec) = open(settings, id).await?;
    let end = from + window;
    let deadline = std::time::Instant::now() + within;
    loop {
        let tail = felix.tail(&spec.output).await?;
        let reached = crate::runner::last_output(&felix, &spec.output, tail)
            .await?
            .map_or(0, |(_, last)| last.header.input_offset + 1);
        if reached >= end {
            break;
        }
        if std::time::Instant::now() >= deadline {
            bail!(
                "workload {id} recorded {} of the {window} live inputs from {from} within {}s",
                reached.saturating_sub(from),
                within.as_secs()
            );
        }
        tokio::time::sleep(std::time::Duration::from_secs(1)).await;
    }
    diff(
        settings,
        id,
        Target::Offset(from),
        Some(Target::Offset(end - 1)),
        trial,
        true,
        false,
    )
    .await
}

/// How many of a workload's latest inputs a run that lowers its limits is
/// checked against ([`lowered`]).
pub const LOWERED_WINDOW: u64 = 500;

/// What a run that lowers a workload's limits would do to its latest inputs
/// ([`lowered`]).
#[derive(Debug)]
pub struct Lowered {
    /// Each limit lowered, as `name old -> new`.
    pub limits: Vec<String>,
    /// The inputs below `end` from `from` were checked, and every input
    /// between the start and `from` too.
    pub from: u64,
    pub end: u64,
    /// Where the check's state began: a snapshot or the initial state.
    pub start: Start,
    /// The first input that fails the workload under the new limits, and
    /// why.
    pub fails: Option<(u64, String)>,
}

/// Each of `new`'s limits that is lower than `old`'s, as `name old -> new`.
/// `snapshot_fuel` is not counted: it bounds the snapshot export, which a
/// replay does not call.
pub fn lowered_limits(old: &Limits, new: &Limits) -> Vec<String> {
    let mut lowered = Vec::new();
    if new.fuel_per_call < old.fuel_per_call {
        lowered.push(format!(
            "fuel per call {} -> {}",
            old.fuel_per_call, new.fuel_per_call
        ));
    }
    if new.max_memory_bytes < old.max_memory_bytes {
        lowered.push(format!(
            "max memory {} -> {} bytes",
            old.max_memory_bytes, new.max_memory_bytes
        ));
    }
    lowered
}

/// Runs workload `id`'s own module over its last `window` inputs under
/// `limits`, the ones a new spec would give it, when they are lower than its
/// spec's (#101). Its spec's effects stay, so a failure is the limits'. It starts from the nearest
/// snapshot before them, restored under the new limits, since memory a
/// replay has grown stays grown. `None` when there is no such workload or
/// nothing is lowered. Writes nothing.
pub async fn lowered(
    settings: &Settings,
    id: &str,
    new: Limits,
    window: u64,
) -> Result<Option<Lowered>> {
    // A lookup, which needs no control plane token, unlike asking whether
    // the cache exists: a submitter has none.
    let felix = Felix::connect(settings).await?;
    let Lookup::Value(Some(cached)) = felix.cache_lookup(names::WORKLOADS, id).await? else {
        return Ok(None);
    };
    let latest = WorkloadSpec::decode(&cached)?;
    let limits = lowered_limits(&latest.limits, &new);
    if limits.is_empty() {
        return Ok(None);
    }
    let (felix, mut spec) = open(settings, id).await?;
    spec.limits = new;
    spec.effects = latest.effects;
    let mut feed = Feed::new(&felix, id, &spec);
    let end = felix.tail(feed.stream()).await?;
    let from = end.saturating_sub(window);
    let (mut workload, start, _, mut upgrades) =
        start(&felix, id, &spec, Trial::default(), from, false).await?;
    let fails = match run_inputs(
        &mut feed,
        (&mut workload, &mut upgrades),
        &spec.skips,
        &[],
        replay::first_input(start.snapshot()),
        end,
        |_, _| None::<()>,
    )
    .await
    {
        Ok(_) => None,
        Err(error) => match error.downcast_ref::<StepFailed>() {
            Some(StepFailed(at)) => {
                let why: Vec<String> = error.chain().skip(1).map(|e| e.to_string()).collect();
                Some((*at, why.join(": ")))
            }
            None => return Err(error),
        },
    };
    Ok(Some(Lowered {
        limits,
        from,
        end,
        start,
        fails,
    }))
}

/// Where a scheduler module would leave every workload ([`placements`]).
#[derive(Debug)]
pub struct Simulated {
    /// The module's assignments for inputs in `from..end` were folded.
    pub from: u64,
    pub end: u64,
    /// Where the module's state began: a snapshot or the initial state.
    pub start: Start,
    /// Where the recorded assignments leave each workload as of `end`.
    pub recorded: Placements,
    /// Where the module's assignments leave each workload as of `end`.
    pub candidate: Placements,
    /// Every workload the two place differently.
    pub moved: Vec<Moved>,
    /// How many inputs the module rejected, which the recorded scheduler
    /// may have stepped.
    pub rejected: u64,
    /// Capacity, headroom, and unplaceable workload summary (#103).
    pub capacity: placements::CapacitySummary,
    /// Synthetic what-if scenario applied in memory during replay (#103).
    pub scenario: placements::Scenario,
}

/// Runs `module`, a scheduler component file or the hash of one in the
/// `modules` cache, or the scheduler's own module when `None`, over the
/// node facts and spec records the scheduler stepped from input `from`, and
/// says which workloads it would place elsewhere than the recorded
/// assignments did (#103). Before `from` both start from the recorded
/// assignments. Writes nothing. An input that fails the module is an error;
/// one it rejects is counted.
pub async fn placements(
    settings: &Settings,
    module: Option<&str>,
    from: Target,
) -> Result<Simulated> {
    placements_with_scenario(settings, module, from, placements::Scenario::default()).await
}

/// As [`placements`], applying synthetic in-memory what-if perturbations
/// (`--drop-node`, `--add-node`, `--extra-workloads`, #103) without writing
/// anything to Felix.
pub async fn placements_with_scenario(
    settings: &Settings,
    module: Option<&str>,
    from: Target,
    scenario: placements::Scenario,
) -> Result<Simulated> {
    use std::collections::BTreeMap;

    let id = names::SCHEDULER;
    let (felix, spec) = open(settings, id).await?;
    let from = first_of(&felix, id, &spec, from).await?;
    let output_tail = felix.tail(&spec.output).await?;
    let held = read_held(&felix, &spec.output, output_tail).await?;
    let (records, cut) = (held.records, held.cut);
    // Each recorded assignment, with the input that produced it.
    let assignments: Vec<(u64, schedule::Record)> = records
        .iter()
        .filter_map(|r| match output::decode(&r.payload).ok()? {
            output::Record::Output(written, addressed) => Some((
                written.header.input_offset,
                schedule::Record::decode(addressed.payload).ok()?,
            )),
            _ => None,
        })
        .collect();
    // A cut head may have dropped assignments still in force, so the fold
    // starts at the last full table kept before `from`.
    let first = if cut {
        assignments
            .iter()
            .rposition(|(at, r)| *at < from && matches!(r.change, schedule::Change::Table { .. }))
            .ok_or_else(|| {
                anyhow!(
                    "{}'s head was trimmed and it keeps no full assignment table before input \
                     {from}; start later with --from",
                    spec.output
                )
            })?
    } else {
        0
    };
    let mut feed = Feed::new(&felix, id, &spec);
    let input_tail = felix.tail(feed.stream()).await?;
    let end = end_of(&felix, feed.stream(), None, input_tail).await?;
    let mut base = Placements::default();
    let mut recorded = Placements::default();
    for (at, record) in &assignments[first..] {
        if *at < from {
            base.fold(record);
        }
        if *at < end {
            recorded.fold(record);
        }
    }
    let (judged_spec, limits) = judged(&felix, id, &spec, &records, cut).await?;
    let (mut workload, start, kept, mut upgrades) = start(
        &felix,
        id,
        &judged_spec,
        Trial {
            module,
            ..Trial::default()
        },
        from,
        false,
    )
    .await?;

    // Track cluster state for capacity & headroom reporting and synthetic
    // scenario injection (all purely in memory).
    let mut wanted: BTreeSet<String> = recorded.placed().into_keys().collect();
    let mut capacities: BTreeMap<String, usize> = BTreeMap::new();
    let mut seen_dropped: BTreeSet<String> = BTreeSet::new();
    let mut observed_serves: BTreeSet<String> = BTreeSet::new();
    let mut observed_abi: Option<String> = None;
    let mut added_injected = false;
    let mut next_spec_offset = 0u64;
    let mut next_fact_offset = 0u64;
    let mut last_ts = 0u64;

    let mut candidate = base;
    let mut rejected = 0u64;
    let mut next = replay::first_input(start.snapshot());
    let mut limits_iter = limits.iter().peekable();
    let mut step_offset = end;

    let fold_outputs = |outputs: &[Produced], candidate: &mut Placements, rejected: &mut u64| {
        for produced in outputs {
            match produced {
                Produced::Output { payload, .. } => {
                    if let Ok(record) = schedule::Record::decode(payload) {
                        candidate.fold(&record);
                    }
                }
                Produced::Rejection { .. } => *rejected += 1,
                _ => {}
            }
        }
    };

    while next < end {
        let (page, after) = feed
            .page(next, end)
            .await
            .map_err(|e| older_than_snapshots(e, &start, &kept, from, 1))?;
        for step in page {
            if judged_spec.skips.contains(&step.at) {
                continue;
            }
            while let Some((_, applied)) = limits_iter.next_if(|(at, _)| *at <= step.at) {
                workload.run_under(applied.clone()).await?;
            }
            upgrades.reach(&mut workload, step.at).await?;
            let Some(mut input) = step
                .input
                .map_err(|e| older_than_snapshots(e, &start, &kept, from, 1))?
            else {
                continue;
            };
            last_ts = last_ts.max(input.timestamp_micros());
            if step.at >= from && !added_injected && !scenario.add_nodes.is_empty() {
                added_injected = true;
                let abi = observed_abi.clone().unwrap_or_else(faults::abi);
                let ts = input.timestamp_micros().saturating_sub(1);
                for added in &scenario.add_nodes {
                    let fact = added.to_fact(Some(&abi), &observed_serves);
                    capacities.insert(fact.node.clone(), fact.max_workloads);
                    let syn = input::StepInput::synthetic(
                        names::FACTS,
                        next_fact_offset,
                        ts,
                        fact.encode(),
                    );
                    next_fact_offset += 1;
                    let stepped = workload
                        .step(step_offset, syn)
                        .await?
                        .with_context(|| StepFailed(step_offset))?;
                    step_offset += 1;
                    fold_outputs(&input::produced(stepped), &mut candidate, &mut rejected);
                }
            }
            match input.stream() {
                names::SPECS => {
                    next_spec_offset = next_spec_offset.max(input.offset().saturating_add(1));
                    if let Ok(rec) = felixd_core::spec::SpecRecord::decode(input.payload())
                        && rec.id != names::SCHEDULER
                        && !rec.skipped
                    {
                        if rec.spec.state == felixd_core::spec::WorkloadState::Running {
                            wanted.insert(rec.id);
                        } else {
                            wanted.remove(&rec.id);
                        }
                    }
                }
                names::FACTS => {
                    next_fact_offset = next_fact_offset.max(input.offset().saturating_add(1));
                    if let Ok(fact) = schedule::NodeFact::decode(input.payload()) {
                        if observed_abi.is_none() && fact.abi.is_some() {
                            observed_abi = fact.abi.clone();
                        }
                        observed_serves.extend(fact.serves.iter().cloned());
                        if step.at >= from
                            && let Some(rewritten) = scenario.rewrite_fact(&fact)
                        {
                            seen_dropped.insert(rewritten.node.clone());
                            capacities.remove(&rewritten.node);
                            input = input.with_payload(rewritten.encode());
                        } else if fact.draining || fact.blocked {
                            capacities.remove(&fact.node);
                        } else {
                            capacities.insert(fact.node.clone(), fact.max_workloads);
                        }
                    }
                }
                _ => {}
            }
            let stepped = workload
                .step(step.at, input)
                .await?
                .with_context(|| StepFailed(step.at))?;
            if step.at >= from {
                fold_outputs(&input::produced(stepped), &mut candidate, &mut rejected);
            }
        }
        next = after;
    }

    // Apply end-of-window synthetic scenario events purely in memory:
    // 1. Refresh/inject added nodes so they are live at the final timestamp.
    // 2. Drain any dropped node not seen during `from..end`.
    // 3. Append synthetic extra workloads to measure capacity headroom.
    if !scenario.is_empty() {
        let abi = observed_abi.clone().unwrap_or_else(faults::abi);
        let end_ts = last_ts.saturating_add(1_000_000);
        for added in &scenario.add_nodes {
            let fact = added.to_fact(Some(&abi), &observed_serves);
            capacities.insert(fact.node.clone(), fact.max_workloads);
            let syn =
                input::StepInput::synthetic(names::FACTS, next_fact_offset, end_ts, fact.encode());
            next_fact_offset += 1;
            let stepped = workload
                .step(step_offset, syn)
                .await?
                .with_context(|| StepFailed(step_offset))?;
            step_offset += 1;
            fold_outputs(&input::produced(stepped), &mut candidate, &mut rejected);
        }
        for dropped in &scenario.drop_nodes {
            if !seen_dropped.contains(dropped) {
                let fact = placements::Scenario::draining_fact(dropped);
                capacities.remove(dropped);
                let syn = input::StepInput::synthetic(
                    names::FACTS,
                    next_fact_offset,
                    end_ts,
                    fact.encode(),
                );
                next_fact_offset += 1;
                let stepped = workload
                    .step(step_offset, syn)
                    .await?
                    .with_context(|| StepFailed(step_offset))?;
                step_offset += 1;
                fold_outputs(&input::produced(stepped), &mut candidate, &mut rejected);
            }
        }
        for extra in scenario.extra_spec_records(Some(&abi)) {
            wanted.insert(extra.id.clone());
            let syn =
                input::StepInput::synthetic(names::SPECS, next_spec_offset, end_ts, extra.encode());
            next_spec_offset += 1;
            let stepped = workload
                .step(step_offset, syn)
                .await?
                .with_context(|| StepFailed(step_offset))?;
            step_offset += 1;
            fold_outputs(&input::produced(stepped), &mut candidate, &mut rejected);
        }
    }

    let moved = placements::moved(&recorded, &candidate);
    let capacity = placements::CapacitySummary::compute(
        &recorded,
        &candidate,
        &wanted,
        &capacities,
        &scenario,
    );
    Ok(Simulated {
        from,
        end,
        start,
        recorded,
        candidate,
        moved,
        rejected,
        capacity,
        scenario,
    })
}

/// Runs `trial`, or the workload's own modules and settings where it names
/// none, over workload `id`'s
/// recorded inputs from `from` up to `to` or the last input with a recorded
/// output, and lists every input whose decisions differ from the recorded
/// ones, decoded. Effects are record-only ([`felixd_core::whatif`]): a
/// recorded response is stepped only when the module asked the same request.
/// Writes nothing. An input that fails the module is an error.
pub async fn what_if(
    settings: &Settings,
    id: &str,
    from: Target,
    to: Option<Target>,
    trial: Trial<'_>,
) -> Result<(WhatIf, Start)> {
    let (felix, spec) = open(settings, id).await?;
    let from = first_of(&felix, id, &spec, from).await?;
    // The output stream first, so every input a recorded output came from is
    // on the input stream when its tail is read.
    let output_tail = felix.tail(&spec.output).await?;
    let held = read_held(&felix, &spec.output, output_tail).await?;
    let (records, cut) = (held.records, held.cut);
    let from = match held.trimmed {
        Some(error) => {
            let kept = records
                .iter()
                .rev()
                .find_map(|r| output::decode(&r.payload).ok()?.trim());
            let kept = kept.ok_or_else(|| Trimmed::explained(error, "felixd replay"))?;
            from.max(kept.step + 1)
        }
        None => from,
    };
    let mut feed = Feed::new(&felix, id, &spec);
    let input_tail = felix.tail(feed.stream()).await?;
    let to_given = to.is_some();
    let end = end_of(&felix, feed.stream(), to, input_tail).await?;
    let (judged_spec, limits) = judged(&felix, id, &spec, &records, cut).await?;
    let (mut workload, start, kept, mut upgrades) =
        start(&felix, id, &judged_spec, trial, from, false).await?;
    let first = replay::first_input(start.snapshot());
    // Every decision from the restored state on: requests asked before `from`
    // decide which responses after it the module steps.
    let recorded = Decisions::read(
        records.iter().map(|r| (r.offset, r.payload.as_ref())),
        first..end,
    )
    .map_err(|e| anyhow!("{} holds a record that does not decode: {e}", spec.output))?;
    let asked = end;
    let end = end.min(recorded.end());
    let tracker = std::cell::RefCell::new(Tracker::new(&recorded, from, first));
    run_admitted(
        &mut feed,
        (&mut workload, &mut upgrades),
        &judged_spec.skips,
        &limits,
        (first, end),
        |at, response| tracker.borrow_mut().admit(at, response),
        |at, outputs| {
            tracker.borrow_mut().stepped(at, outputs);
            None::<()>
        },
    )
    .await
    .map_err(|e| older_than_snapshots(e, &start, &kept, from, 1))?;
    let mut report = tracker.into_inner().finish(end.max(from));
    // A report of no differences over no inputs would read as a pass.
    if report.inputs == 0 {
        bail!(
            "compared no input: {} records no decision of an input from {from} below {}",
            spec.output,
            asked.max(from)
        );
    }
    if to_given && end < asked {
        report.asked_end = Some(asked);
    }
    Ok((report, start))
}

/// What a skipped input does when it is run again ([`skipped`]).
#[derive(Debug)]
pub struct Rerun {
    /// The skipped input's offset, on the merge log for a workload with
    /// several inputs.
    pub at: u64,
    /// Where the state it ran on began: a snapshot or the initial state.
    pub start: Start,
    pub outcome: Outcome,
}

/// Whether a skipped input still fails the module that ran it again.
#[derive(Debug, PartialEq, Eq)]
pub enum Outcome {
    /// It ran and produced this many outputs.
    Runs { outputs: usize },
    /// It failed the module again, for this reason.
    Fails(String),
    /// An earlier input, which the workload ran, failed the module first, at
    /// this offset and for this reason. Only another module or other settings can do this.
    FailsEarlier(u64, String),
}

/// Runs each input workload `id` skipped (#101), the poison inputs an operator
/// passed over with `felixd run --skip`, again on the state the workload had
/// just before it, and says whether it still fails. With a `trial`, as for
/// [`replay`], that runs instead, so the skipped inputs are a
/// regression corpus for a fix: every one should run. Each starts from the
/// nearest snapshot before it, or the initial state, and runs the inputs
/// between under the workload's other skips. Writes nothing.
pub async fn skipped(settings: &Settings, id: &str, trial: Trial<'_>) -> Result<Vec<Rerun>> {
    let (felix, spec) = open(settings, id).await?;
    let mut feed = Feed::new(&felix, id, &spec);
    let mut reruns = Vec::new();
    for &at in &spec.skips {
        let (mut workload, start, kept, mut upgrades) =
            start(&felix, id, &spec, trial, at, false).await?;
        let ran = run_inputs(
            &mut feed,
            (&mut workload, &mut upgrades),
            &spec.skips,
            &[],
            replay::first_input(start.snapshot()),
            at,
            |_, _| None::<()>,
        )
        .await;
        if let Err(error) = ran {
            // An input the workload ran that fails this module, rather than
            // one that cannot be read.
            if (trial.module.is_some() || trial.settings.is_some() || trial.names.is_some())
                && let Some(&StepFailed(failed)) = error.downcast_ref::<StepFailed>()
            {
                let reason = format!("{:#}", error.root_cause());
                reruns.push(Rerun {
                    at,
                    start,
                    outcome: Outcome::FailsEarlier(failed, reason),
                });
                continue;
            }
            return Err(older_than_snapshots(error, &start, &kept, at, 0));
        }
        let (page, _) = feed.page(at, at + 1).await?;
        let step = page
            .into_iter()
            .find(|step| step.at == at)
            .with_context(|| format!("skipped input {at} is not on {}", feed.stream()))?;
        upgrades.reach(&mut workload, at).await?;
        let input = step
            .input?
            .with_context(|| format!("skipped offset {at} on {} is not an input", feed.stream()))?;
        let outcome = match workload.step(at, input).await? {
            Ok(stepped) => Outcome::Runs {
                outputs: input::produced(stepped).len(),
            },
            Err(error) => Outcome::Fails(format!("{error:#}")),
        };
        reruns.push(Rerun { at, start, outcome });
    }
    Ok(reruns)
}

async fn open(settings: &Settings, id: &str) -> Result<(Felix, WorkloadSpec)> {
    let felix = Felix::connect(settings).await?;
    let spec = felix
        .cache_get(names::WORKLOADS, id)
        .await?
        .context("no such workload")?;
    let cached = WorkloadSpec::decode(&spec)?;
    // Module and input are the first claim's; the upgrades and skips are the
    // latest spec's, which says where each later module takes over and every
    // input an operator has passed over since. Skips only grow.
    let upgrades = cached.upgrades.clone();
    let skips = cached.skips.clone();
    let mut spec = specs::lineage(&felix, id, cached).await?;
    spec.upgrades = upgrades;
    spec.skips = skips;
    Ok((felix, spec))
}

/// The step a replay to `to` stops below, on `stream`, the input or the
/// merge log; every step when `None`.
async fn end_of(felix: &Felix, stream: &str, to: Option<Target>, input_tail: u64) -> Result<u64> {
    match to {
        None => Ok(input_tail),
        Some(Target::Offset(offset)) => {
            if offset >= input_tail {
                bail!("input {offset} is not on {stream}: its next offset is {input_tail}");
            }
            Ok(offset + 1)
        }
        Some(Target::Time(micros)) => as_of::end_before(felix, stream, micros).await,
    }
}

/// The first step a comparison from `from` takes: an offset as given, or the
/// first step appended at or after a time, on the input or the merge log.
async fn first_of(felix: &Felix, id: &str, spec: &WorkloadSpec, from: Target) -> Result<u64> {
    match from {
        Target::Offset(offset) => Ok(offset),
        Target::Time(micros) => {
            let feed = Feed::new(felix, id, spec);
            as_of::end_before(felix, feed.stream(), micros).await
        }
    }
}

/// A fresh instance of the workload's module and settings, or of `trial`,
/// under the spec's limits. The nearest snapshot of inputs below `before` is
/// restored into it, unless `from_start` asks for the initial state. Another
/// module restores the recorded module's snapshot only when it declares it can
/// ([`module::can_restore`]). Where the state began is returned, and the
/// input offsets of the snapshots Felix holds.
async fn start<'a>(
    felix: &'a Felix,
    id: &str,
    spec: &WorkloadSpec,
    trial: Trial<'_>,
    before: u64,
    from_start: bool,
) -> Result<(Instance, Start, Vec<u64>, Upgrades<'a>)> {
    let engine = Engine::for_command()?;
    let instead = Instead {
        module: match trial.module {
            Some(module) => {
                let (hash, bytes) = candidate(felix, module).await?;
                Some((hash, bytes.into()))
            }
            None => None,
        },
        settings: trial.settings.cloned(),
        names: trial.names.cloned(),
    };
    let (engine, instead) = (&engine, &instead);
    let upgrades = |taken: Option<u64>| async move {
        Upgrades::instead(engine, felix, id, spec, taken, instead).await
    };
    // The module that runs from the state at `taken`: the one that wrote
    // the snapshot, unless another was asked for.
    let load = |taken: Option<u64>| async move {
        let from = taken.unwrap_or(0);
        let recorded = spec.module_at(from).to_owned();
        let (hash, bytes) = match &instead.module {
            Some(module) => module.clone(),
            None => {
                let bytes = Bytes::from(module_bytes(felix, &recorded).await?);
                (recorded.clone(), bytes)
            }
        };
        let key = Key::of(id, spec, &hash);
        let workload = engine
            .load(
                &key,
                bytes.clone(),
                spec.runs_under(),
                &instead.given(spec, from),
            )
            .await?;
        Ok::<_, anyhow::Error>((workload, hash, bytes, recorded))
    };
    if from_start {
        let (mut workload, hash, bytes, _) = load(None).await?;
        crate::seeds::restore(felix, spec, (&hash, Some(&bytes)), &mut workload)
            .await?
            .map_err(|e| anyhow!("restoring the seed: {e}"))?;
        let upgrades = upgrades(None).await?;
        return Ok((
            workload,
            Start::Initial(Initial::Requested),
            Vec::new(),
            upgrades,
        ));
    }
    // From the oldest snapshot Felix holds, on the snapshot stream and the
    // archive (#76): `keep_snapshots` and `keep_archive` delete the rest.
    let snap_stream = names::snapshot_stream(id);
    let archive = names::archive_stream(id);
    let snap_tail = felix.tail(&snap_stream).await?;
    // A workload that never archived has no archive. One whose spec keeps it
    // has, so its owner is waited for.
    let archive_tail = match spec.archive_every {
        Some(_) => felix.read_tail_if_exists(&archive).await?,
        None => felix.tail_if_served(&archive).await?,
    };
    let mut found = Vec::new();
    for (stream, tail) in [(&snap_stream, Some(snap_tail)), (&archive, archive_tail)] {
        let Some(tail) = tail else { continue };
        let (records, _) = felix.read_back(stream, 0, tail).await?;
        let held = snapshots::restorable(stream, records.iter().map(|r| (r.offset, &r.payload)))?;
        found.extend(held.into_iter().map(|snapshot| (stream, snapshot)));
    }
    // By input. Where both hold one, the snapshot stream's goes last, so
    // the nearest snapshot, which takes the last of equals, is the one
    // resume reads.
    found.sort_by_key(|(stream, snapshot)| {
        (
            snapshot.taken().header.input_offset,
            *stream == &snap_stream,
        )
    });
    let headers = found.iter().map(|(_, s)| s.taken().header);
    let kept: Vec<u64> = headers.clone().map(|h| h.input_offset).collect();
    let Some(index) = replay::nearest_snapshot(headers, before) else {
        let (mut workload, hash, bytes, _) = load(None).await?;
        crate::seeds::restore(felix, spec, (&hash, Some(&bytes)), &mut workload)
            .await?
            .map_err(|e| anyhow!("restoring the seed: {e}"))?;
        let upgrades = upgrades(None).await?;
        return Ok((
            workload,
            Start::Initial(Initial::NoSnapshot),
            kept,
            upgrades,
        ));
    };
    let (stream, snapshot) = &found[index];
    let taken = snapshot.taken().header.input_offset;
    let (mut workload, hash, bytes, recorded) = load(Some(taken)).await?;
    let swapped = hash != recorded;
    if swapped && let Some(why) = unreadable(felix, &recorded, &bytes).await? {
        let (mut workload, hash, bytes, _) = load(None).await?;
        crate::seeds::restore(felix, spec, (&hash, Some(&bytes)), &mut workload)
            .await?
            .map_err(|e| anyhow!("restoring the seed: {e}"))?;
        let upgrades = upgrades(None).await?;
        return Ok((
            workload,
            Start::Initial(Initial::Unreadable(why)),
            kept,
            upgrades,
        ));
    }
    let header = restore(felix, stream, snapshot, &mut workload, swapped).await?;
    let upgrades = upgrades(Some(taken)).await?;
    Ok((workload, Start::Snapshot(header), kept, upgrades))
}

/// `error` from replaying inputs, explained. When no kept snapshot is at or
/// below `target` and Felix has trimmed the inputs the replay then needs, the
/// target is older than the oldest snapshot replay can restore, so say where
/// replay can start instead. That snapshot is the oldest in `kept`, the input
/// offsets of the snapshots held, whose following input Felix still holds: an
/// older one can survive on a chunk a newer snapshot shares. `target` is the
/// input offset asked for, and `after` is how far past a snapshot's input the
/// lowest target is: a replay to the snapshot's own input restores it (0), a
/// diff from it starts at the input after (1).
fn older_than_snapshots(
    error: anyhow::Error,
    start: &Start,
    kept: &[u64],
    target: u64,
    after: u64,
) -> anyhow::Error {
    let Some(trimmed) = Trimmed::of(&error) else {
        return error;
    };
    let usable = kept.iter().filter(|&&s| s + 1 >= trimmed.oldest).min();
    match (start, usable) {
        (Start::Initial(Initial::NoSnapshot), Some(oldest)) => anyhow!(
            "felixd replay: input {target} is older than the oldest snapshot it can restore, \
             which is of input {oldest}, and {} no longer holds the inputs before offset {}; \
             the oldest offset replay can reach is {}",
            trimmed.stream,
            trimmed.oldest,
            oldest + after,
        ),
        _ => Trimmed::explained(error, "felixd replay"),
    }
}

/// Restores `snapshot`, read from `stream`, into `workload`, and returns its
/// header. `swapped` says the workload runs another module than the one that
/// took the snapshot, which changes what a failed restore is called.
pub(crate) async fn restore(
    felix: &Felix,
    stream: &str,
    snapshot: &Snapshot,
    workload: &mut Instance,
    swapped: bool,
) -> Result<SnapshotHeader> {
    let header = snapshot.taken().header;
    let chunks = snapshots::chunks(felix, stream, snapshot)
        .await
        .map_err(snapshots::ReadError::into_anyhow)?;
    workload
        .restore(chunks, header.outstanding, header.alarm)
        .await?
        .map_err(|e| {
        let offset = header.input_offset;
        if swapped {
            anyhow!("snapshot not readable by the new module: restoring the snapshot of input {offset} failed: {e}")
        } else {
            anyhow!(e).context(format!("restore the snapshot of input {offset}"))
        }
    })?;
    Ok(header)
}

/// The module a replay tries, as its hash and bytes. `module` is the hash of
/// one in the `modules` cache, or else the path of a component file, which
/// needs no upload and so changes nothing on Felix.
async fn candidate(felix: &Felix, which: &str) -> Result<(String, Vec<u8>)> {
    if is_hash(which) {
        return Ok((which.to_owned(), module_bytes(felix, which).await?));
    }
    let bytes = tokio::fs::read(which).await.with_context(|| {
        format!(
            "read {which}; --module takes the sha256 of a module in the modules cache or the path of a component"
        )
    })?;
    Ok((module::hash(&bytes), bytes))
}

fn unparsed(which: &str, error: SectionError) -> anyhow::Error {
    anyhow!("{which}: {error}; --from-start replays without reading snapshots")
}

fn is_hash(which: &str) -> bool {
    which.len() == 64
        && which
            .bytes()
            .all(|b| matches!(b, b'0'..=b'9' | b'a'..=b'f'))
}

/// Why `candidate`, a module's bytes, cannot restore what the module the
/// workload runs snapshotted, or `None` when it can.
async fn unreadable(felix: &Felix, module: &str, candidate: &[u8]) -> Result<Option<Unreadable>> {
    let recorded = module_bytes(felix, module).await?;
    let recorded = ModuleInfo::of(&recorded)
        .map_err(|e| unparsed(&format!("the workload's module {module}"), e))?;
    let candidate = ModuleInfo::of(candidate).map_err(|e| unparsed("the new module", e))?;
    Ok(module::can_restore(&recorded, &candidate).err())
}

/// Runs the steps at offsets `from..end` of `feed` through `workload`,
/// handing each step's offset and outputs to `each`, and stops at the first
/// step `each` returns something for. `limits` are `(first input, runs
/// under)` changes, as [`judged`] gives them.
/// The context of an input that fails the module stepping it, so a caller can
/// tell it from an input that cannot be read.
#[derive(Debug)]
struct StepFailed(u64);

impl std::fmt::Display for StepFailed {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "input {} fails the workload", self.0)
    }
}

async fn run_inputs<T>(
    feed: &mut Feed<'_>,
    (workload, upgrades): (&mut Instance, &mut Upgrades<'_>),
    skips: &BTreeSet<u64>,
    limits: &[(u64, RunsUnder)],
    from: u64,
    end: u64,
    each: impl FnMut(u64, &[Produced]) -> Option<T>,
) -> Result<Option<T>> {
    run_admitted(
        feed,
        (workload, upgrades),
        skips,
        limits,
        (from, end),
        |_, _| true,
        each,
    )
    .await
}

/// [`run_inputs`], stepping a response only when `admit` says so, with its
/// offset and the response. A response it refuses is passed over like a
/// skipped input.
async fn run_admitted<T>(
    feed: &mut Feed<'_>,
    (workload, upgrades): (&mut Instance, &mut Upgrades<'_>),
    skips: &BTreeSet<u64>,
    limits: &[(u64, RunsUnder)],
    (from, end): (u64, u64),
    mut admit: impl FnMut(u64, &Response) -> bool,
    mut each: impl FnMut(u64, &[Produced]) -> Option<T>,
) -> Result<Option<T>> {
    let mut limits = limits.iter().peekable();
    let mut next = from;
    while next < end {
        let (page, after) = feed.page(next, end).await?;
        for step in page {
            // As a node does: unread, before any upgrade at it (#98).
            if skips.contains(&step.at) {
                continue;
            }
            while let Some((_, applied)) = limits.next_if(|(at, _)| *at <= step.at) {
                workload.run_under(applied.clone()).await?;
            }
            upgrades.reach(workload, step.at).await?;
            let Some(input) = step.input? else {
                continue;
            };
            if let Some(response) = input.answer()
                && !admit(step.at, response)
            {
                continue;
            }
            let stepped = workload
                .step(step.at, input)
                .await?
                .with_context(|| StepFailed(step.at))?;
            let outputs = input::produced(stepped);
            if let Some(found) = each(step.at, &outputs) {
                return Ok(Some(found));
            }
        }
        next = after;
    }
    Ok(None)
}
