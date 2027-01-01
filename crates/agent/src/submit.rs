//! `felixd run`: store a module and start a workload.

use std::collections::{BTreeMap, BTreeSet};
use std::time::{Duration, Instant};

use anyhow::{Context, Result, anyhow, bail};
use felix_client::ConditionalWrite;
use felixd_core::guest_names::{Given, GuestNames};
use felixd_core::guest_settings::{Change, GuestSettings};
use felixd_core::labels::Labels;
use felixd_core::module::ModuleInfo;
use felixd_core::snapshot::{self, Pending};
use felixd_core::spec::{
    ANSWERS_READS, CONTRACT_08_READS, ChangeFact, ChangeFound, DEFAULT_SNAPSHOT_EVERY, Effects,
    Group, Limits, NextChange, RestartIntensity, SETTINGS_READS, SpecRecord, Upgrade, WorkloadSpec,
    WorkloadState, validate_abi, validate_group, validate_inputs,
};
use felixd_core::{module, names, node, output};
use felixd_runtime::Runtime;

use crate::admin::{self, StreamKind};
use crate::faults;
use crate::felix::Felix;
use crate::input::Feed;
use crate::module_store;
use crate::runner::last_output;
use crate::settings::Settings;
use crate::skip;
use crate::snapshots;
use crate::specs;

/// Replicas of felixd's caches and a workload's streams, enough to lose one
/// broker without losing an acknowledged write.
pub const DEFAULT_REPLICATION_FACTOR: u32 = 3;

#[derive(Clone, Debug)]
pub struct Submission {
    pub id: String,
    pub module: Vec<u8>,
    /// The state a new workload starts from: another's, taken with
    /// [`crate::replay::seed`] (#480). `None` keeps the spec's.
    pub start_from: Option<felixd_core::seed::Seed>,
    /// One stream, or several merged through a merge log.
    pub inputs: Vec<String>,
    /// The spec's settings, as far as the submission names them.
    pub named: Named,
    pub replication_factor: u32,
    /// Replace the workload's module with `module` from this input on, and
    /// keep running its earlier inputs under the old one.
    pub upgrade_at: Option<u64>,
    /// Ask for the module, settings and names to take over at the next input,
    /// wherever that is ([`WorkloadSpec::change`]). [`change_next`] writes it
    /// and settles it.
    pub at_next: bool,
    /// Steps to pass over, for a workload that failed at one of them (#98).
    /// Their inputs are copied to the workload's dead-letter stream first.
    pub skips: BTreeSet<u64>,
    /// Write the upgrade at `upgrade_at` as provisional (#102): no holder
    /// steps its input until a later run confirms or withdraws it.
    pub provisional: bool,
    /// Confirm or withdraw the workload's provisional upgrade (#102).
    pub settle: Option<Settle>,
    /// Write only if the workload's current spec is still the spec record at
    /// this `sys.specs` offset, so a run that wrote a provisional upgrade and
    /// settles it later never settles a spec someone else wrote since. What
    /// the submission leaves out stays as that spec has it.
    pub expected_record: Option<u64>,
    /// The module of `upgrade_at` builds its state from the initial state
    /// over every step before it, instead of restoring the old module's
    /// (#380).
    pub from_start: bool,
    /// What the run asks of the settings the module is given.
    pub settings: Wanted,
    /// The names the module goes by, all of them (#454): what `inputs` and
    /// the effects it may ask for are to it. `None` keeps the ones in force,
    /// or none for a new workload. They change as settings do.
    pub names: Option<GuestNames>,
    /// Which named output of another workload an input is read for
    /// ([`WorkloadSpec::reads_output`]). `None` keeps the spec's, or reads
    /// `out` for a new workload.
    pub reads_output: Option<BTreeMap<String, String>>,
}

/// The settings a run asks for. Like the module they are fixed for the inputs
/// already run, so on a workload that has run any they change only with
/// `upgrade_at`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Wanted {
    /// The ones in force, or none for a new workload, after this change.
    Changed(Change),
    /// Exactly these, as a rollback asks for.
    Exactly(GuestSettings),
}

impl Default for Wanted {
    fn default() -> Self {
        Wanted::Changed(Change::default())
    }
}

impl Wanted {
    fn from(&self, running: &GuestSettings) -> Result<GuestSettings> {
        Ok(match self {
            Wanted::Changed(change) => running.changed(change)?,
            Wanted::Exactly(settings) => settings.clone(),
        })
    }
}

/// What a run does with a workload's provisional upgrade (#102).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Settle {
    /// The upgrade stands: its module runs from its input on.
    Confirm,
    /// The upgrade is dropped: the module before it runs on.
    Withdraw,
}

impl Submission {
    /// Whether it changes a spec, and so keeps what it does not name.
    fn replaces(&self) -> bool {
        self.upgrade_at.is_some() || self.at_next || self.expected_record.is_some()
    }

    pub fn new(id: &str, module: Vec<u8>, input: &str) -> Submission {
        Submission {
            start_from: None,
            id: id.to_owned(),
            module,
            inputs: vec![input.to_owned()],
            named: Named::default(),
            replication_factor: DEFAULT_REPLICATION_FACTOR,
            upgrade_at: None,
            at_next: false,
            skips: BTreeSet::new(),
            provisional: false,
            settle: None,
            expected_record: None,
            from_start: false,
            settings: Wanted::default(),
            names: None,
            reads_output: None,
        }
    }
}

/// Value for `--abi` that leaves a workload unpinned rather than pinning it
/// to this build's determinism ABI (#62).
pub const UNPINNED_ABI: &str = "any";

/// The spec settings a submission names. Each `None` was left out: a run
/// that is not an upgrade takes the default for it, and an upgrade keeps
/// what the spec it replaces has, so an operator who means to change only
/// the module changes nothing else (#220). An upgrade cannot unset an
/// optional setting; a run of the module the workload runs now, without
/// `upgrade_at`, writes every setting from the command.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Named {
    pub snapshot_every: Option<u64>,
    pub snapshot_every_ms: Option<u64>,
    pub snapshot_every_fuel: Option<u64>,
    pub keep_snapshots: Option<u32>,
    /// Archive every this many snapshots (#76).
    pub archive_every: Option<u32>,
    /// Keep this many archived snapshots.
    pub keep_archive: Option<u32>,
    /// How many takeovers in a row without progress the spec allows.
    pub restart_intensity: Option<RestartIntensity>,
    pub fuel_per_call: Option<u64>,
    pub max_memory_bytes: Option<u64>,
    pub snapshot_fuel: Option<u64>,
    /// Workloads placed together with this one or not at all.
    pub group: Option<Group>,
    /// The effect kinds and credentials the workload may name in its
    /// requests. Named means the whole set: an upgrade that names it
    /// replaces the spec's, one that does not keeps it.
    pub effects: Option<Effects>,
    /// The determinism ABI the workload is pinned to (#62).
    pub abi: Option<String>,
    /// Explicitly leave the workload unpinned (`--abi any`), overriding the
    /// default pin to this build's determinism ABI (#62).
    pub unpinned_abi: bool,
    /// The node labels the workload is placed on (#100). Named means the
    /// whole set, as for `effects`.
    pub on: Option<Labels>,
    /// The operator's own labels (#101). Named means the whole set, as for
    /// `on`.
    pub labels: Option<Labels>,
    /// Render each snapshot beside it (#76). `None` or `Some(false)` was
    /// not asked for: a run then renders nothing, and an upgrade keeps the
    /// spec's.
    pub render: Option<bool>,
    /// The outputs whose latest per key the holder keeps in cache `views`
    /// ([`felixd_core::views`]). `None` was not asked for: a run keeps no
    /// view, and an upgrade keeps the spec's.
    pub view: Option<String>,
    /// That the workload takes calls, and how long answers are kept (#457).
    /// `None` was not asked for: a run takes none, and an upgrade keeps the
    /// spec's.
    pub answers: Option<felixd_core::calls::Answers>,
}

/// The settings a spec gets from a submission.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Resolved {
    pub snapshot_every: u64,
    pub snapshot_every_ms: Option<u64>,
    pub snapshot_every_fuel: Option<u64>,
    pub keep_snapshots: Option<u32>,
    pub archive_every: Option<u32>,
    pub keep_archive: Option<u32>,
    pub restart_intensity: Option<RestartIntensity>,
    pub limits: Limits,
    pub group: Option<Group>,
    pub effects: Effects,
    pub abi: Option<String>,
    pub on: Labels,
    pub labels: Labels,
    pub render: bool,
    pub view: Option<String>,
    pub answers: Option<felixd_core::calls::Answers>,
}

impl Named {
    /// The settings named here, and the rest from `kept`, the spec an
    /// upgrade replaces, or the defaults when there is none.
    pub fn over(&self, kept: Option<&WorkloadSpec>) -> Resolved {
        let limits = kept.map_or_else(Limits::default, |k| k.limits);
        Resolved {
            snapshot_every: self
                .snapshot_every
                .or(kept.map(|k| k.snapshot_every))
                .unwrap_or(DEFAULT_SNAPSHOT_EVERY),
            snapshot_every_ms: self
                .snapshot_every_ms
                .or(kept.and_then(|k| k.snapshot_every_ms)),
            snapshot_every_fuel: self
                .snapshot_every_fuel
                .or(kept.and_then(|k| k.snapshot_every_fuel)),
            keep_snapshots: self.keep_snapshots.or(kept.and_then(|k| k.keep_snapshots)),
            archive_every: self.archive_every.or(kept.and_then(|k| k.archive_every)),
            keep_archive: self.keep_archive.or(kept.and_then(|k| k.keep_archive)),
            restart_intensity: self
                .restart_intensity
                .or(kept.and_then(|k| k.restart_intensity)),
            limits: Limits {
                fuel_per_call: self.fuel_per_call.unwrap_or(limits.fuel_per_call),
                max_memory_bytes: self.max_memory_bytes.unwrap_or(limits.max_memory_bytes),
                snapshot_fuel: self.snapshot_fuel.unwrap_or(limits.snapshot_fuel),
            },
            group: self
                .group
                .clone()
                .or_else(|| kept.and_then(|k| k.group.clone())),
            effects: match (&self.effects, kept) {
                // The bound alone changes nothing else.
                (Some(bound), Some(kept)) if bound.is_empty() => Effects {
                    max_outstanding: bound.max_outstanding,
                    ..kept.effects.clone()
                },
                (Some(named), _) => named.clone(),
                (None, kept) => kept.map(|k| k.effects.clone()).unwrap_or_default(),
            },
            abi: if self.unpinned_abi {
                None
            } else {
                self.abi
                    .clone()
                    .or_else(|| kept.and_then(|k| k.abi.clone()))
            },
            on: self
                .on
                .clone()
                .or_else(|| kept.map(|k| k.on.clone()))
                .unwrap_or_default(),
            labels: self
                .labels
                .clone()
                .or_else(|| kept.map(|k| k.labels.clone()))
                .unwrap_or_default(),
            render: self.render.or(kept.map(|k| k.render)).unwrap_or_default(),
            view: self
                .view
                .clone()
                .or_else(|| kept.and_then(|k| k.view.clone())),
            answers: self.answers.or_else(|| kept.and_then(|k| k.answers)),
        }
    }
}

/// Checks the module is a component no node would refuse, then creates the
/// caches and streams, uploads the module, appends the spec record to
/// `sys.specs` and writes it into `workloads` last, so an agent that sees the
/// spec finds everything else. Returns the module's hash.
pub async fn submit(settings: &Settings, submission: Submission) -> Result<String> {
    Ok(write_or_plan(settings, submission, Write::Yes).await?.0)
}

/// The spec [`submit`] would write for `submission`, after every check it
/// makes before its first write, writing nothing (#101): no stream, cache,
/// module, dead letter, upgrade record or spec record. A submit that races
/// this one, or a node that comes up reading a lower record level, can
/// still refuse the real run.
pub async fn plan(settings: &Settings, submission: Submission) -> Result<WorkloadSpec> {
    Ok(write_or_plan(settings, submission, Write::No).await?.1)
}

/// Changes what a workload runs at its next input, whichever that is when its
/// holder reads of it, and returns that input: writes a spec with the change,
/// waits up to `within` for the holder to say where it can start, and writes the
/// spec with the upgrade there. A change the holder refuses, or nobody answers,
/// is taken back, and the workload runs on as it did.
///
/// A run that ends between the two writes leaves the workload waiting at its
/// next input. The same run again settles it, and `--withdraw-upgrade` takes it
/// back.
pub async fn change_next(
    settings: &Settings,
    submission: Submission,
    within: Duration,
) -> Result<(String, u64)> {
    let id = submission.id.clone();
    let felix = Felix::connect(settings).await?;
    // Read first, so the holder's answer is after it.
    let facts_from = felix.read_tail(names::FACTS).await?;
    let asked = Submission {
        at_next: true,
        upgrade_at: None,
        ..submission.clone()
    };
    let (hash, spec) = write_or_plan(settings, asked, Write::Yes).await?;
    let record = spec.record.context("the spec was written as no record")?;
    let answer = crate::admission::wait_for(
        &felix,
        names::FACTS,
        facts_from,
        Instant::now() + within,
        |payload| {
            ChangeFact::decode(payload)
                .ok()
                .filter(|fact| fact.workload == id && fact.record == record)
                .map(|fact| fact.found)
        },
    )
    .await;
    let why = match answer {
        Ok((ChangeFound::Ready(at), _)) => {
            let settled = Submission {
                upgrade_at: Some(at),
                at_next: false,
                expected_record: Some(record),
                ..submission
            };
            submit(settings, settled).await.with_context(|| {
                format!(
                    "the change can start at input {at}, and writing that failed; run it again, or \
                     take it back with --withdraw-upgrade"
                )
            })?;
            return Ok((hash, at));
        }
        Ok((ChangeFound::Refused(why), _)) => why,
        Err(error) => format!(
            "no node running it answered in {} s ({error:#})",
            within.as_secs()
        ),
    };
    let (_, bytes) = provisional_module(settings, &id).await?;
    let mut back = Submission::new(&id, bytes, "");
    back.inputs = spec.inputs.clone();
    back.replication_factor = submission.replication_factor;
    back.settle = Some(Settle::Withdraw);
    back.expected_record = Some(record);
    let taken = match submit(settings, back).await {
        Ok(_) => "so it was taken back and nothing changed".to_owned(),
        Err(error) => format!("and taking it back failed: {error:#}"),
    };
    bail!("workload {id} cannot change: {why}, {taken}")
}

/// Whether [`write_or_plan`] writes.
#[derive(Clone, Copy, PartialEq, Eq)]
enum Write {
    Yes,
    No,
}

async fn write_or_plan(
    settings: &Settings,
    mut submission: Submission,
    write: Write,
) -> Result<(String, WorkloadSpec)> {
    names::validate_id(&submission.id)?;
    validate_inputs(&submission.id, &submission.inputs)?;
    if let Some(group) = &submission.named.group {
        validate_group(&submission.id, group)?;
    }
    if let Some(abi) = &submission.named.abi {
        validate_abi(abi)?;
    }
    if let Some(on) = &submission.named.on {
        felixd_core::labels::validate_all(on)?;
    }
    if let Some(labels) = &submission.named.labels {
        felixd_core::labels::validate_all(labels)?;
    }
    if let Some(why) =
        module::size_problem(submission.module.len() as u64, module::MAX_MODULE_BYTES)
    {
        bail!(why);
    }
    let named = &submission.named;
    if named.snapshot_every == Some(0) {
        bail!("snapshot_every must be at least 1");
    }
    if named.keep_snapshots == Some(0) {
        bail!("keep_snapshots must be at least 1");
    }
    if named.archive_every == Some(0) || named.keep_archive == Some(0) {
        bail!("archive_every and keep_archive must be at least 1");
    }
    if named.snapshot_every_ms == Some(0) {
        bail!("snapshot_every_ms must be at least 1");
    }
    if named.snapshot_every_fuel == Some(0) {
        bail!("snapshot_every_fuel must be at least 1");
    }
    if named.restart_intensity.is_some_and(|r| r.window_ms == 0) {
        bail!("the restart intensity window must be at least 1 ms");
    }
    if let Some(effects) = &named.effects {
        effects.validate()?;
    }
    if let Some(view) = &named.view {
        felixd_core::output::validate_name(view)
            .map_err(|_| anyhow!("a view names outputs: 1 to 64 bytes of a-z, 0-9 and '-'"))?;
        anyhow::ensure!(
            view != felixd_core::calls::ANSWER,
            "{} is the name of answers, which --answers-keep-s keeps",
            felixd_core::calls::ANSWER
        );
    }
    if let Some(answers) = &named.answers {
        answers.validate()?;
    }
    if submission.upgrade_at.is_some() && !submission.skips.is_empty() {
        bail!("skip an input and upgrade the module in two runs");
    }
    if submission.upgrade_at.is_some() && named.unpinned_abi {
        bail!(
            "--abi {UNPINNED_ABI} cannot be used with --upgrade-at: name the determinism ABI to \
             switch to, or omit --abi to keep the current pin"
        );
    }
    if submission.at_next
        && (submission.upgrade_at.is_some()
            || submission.provisional
            || submission.from_start
            || submission.settle.is_some()
            || !submission.skips.is_empty()
            || named.abi.is_some()
            || named.unpinned_abi)
    {
        bail!("a change at the next input is a run of its own, and moves no ABI");
    }
    if submission.provisional && submission.upgrade_at.is_none() {
        bail!("only an upgrade can be provisional");
    }
    if submission.settle.is_some()
        && (submission.upgrade_at.is_some() || !submission.skips.is_empty())
    {
        bail!("confirm or withdraw a provisional upgrade in a run of its own");
    }
    let kind = StreamKind {
        replication_factor: submission.replication_factor,
    };
    let output = names::output_stream(&submission.id);
    let felix = Felix::connect(settings).await?;
    let hash = module::hash(&submission.module);
    let snap_stream = names::snapshot_stream(&submission.id);
    // A namespace no run has written to has no `workloads` cache.
    let previous = if admin::cache_exists(settings, names::WORKLOADS).await? {
        previous_spec(&felix, &submission.id).await?
    } else {
        None
    };
    let running = previous
        .as_ref()
        .map(|p| p.given_at(u64::MAX))
        .unwrap_or_default();
    let wanted = Given {
        settings: submission.settings.from(&running.settings)?,
        names: match &submission.names {
            Some(names) => names.clone(),
            None => running.names.clone(),
        },
    };
    // The order inputs are merged in was fixed by the first spec, and names
    // say nothing of it.
    if let (Some(previous), Some(_)) = (&previous, &submission.names) {
        let set = |inputs: &[String]| inputs.iter().cloned().collect::<BTreeSet<_>>();
        if set(&previous.inputs) == set(&submission.inputs) {
            submission.inputs.clone_from(&previous.inputs);
        }
    }
    let named = &submission.named;
    // Before anything is written, so a module that cannot use what it is
    // given is never on record with it.
    let limits = named
        .over(previous.as_ref().filter(|_| submission.replaces()))
        .limits;
    let contract = configured(&submission.module, limits, &wanted)?;
    // Read before the put, so the level the spec asks for is the one the
    // module is stored for.
    let secret = module_store::secret_for(&felix, &submission.module).await?;
    if write == Write::Yes {
        ensure_streams(settings, &submission, kind).await?;
        module_store::put_with(&felix, &submission.module, secret.as_ref()).await?;
    }
    if let Some(expected) = submission.expected_record {
        let current = previous.as_ref().and_then(|p| p.record);
        if current != Some(expected) {
            bail!(
                "workload {}'s spec is no longer the one at {}:{expected} but {}; another run \
                 wrote it meanwhile, so nothing was written",
                submission.id,
                names::SPECS,
                current.map_or("none".to_owned(), |c| format!("the one at {c}"))
            );
        }
    }
    let (module, upgrades, checked) =
        modules_for(&felix, &submission, &hash, previous.as_ref(), &wanted).await?;
    let change = match &previous {
        _ if !submission.at_next => None,
        Some(previous) => Some(NextChange {
            module: hash.clone(),
            settings: Some(&wanted.settings)
                .filter(|s| *s != previous.settings_at(u64::MAX))
                .cloned(),
            names: Some(&wanted.names)
                .filter(|n| *n != previous.names_at(u64::MAX))
                .cloned(),
        }),
        None => None,
    };
    let from_start = match &previous {
        // An upgrade's settings and names are in `upgrades`, from its input on.
        Some(previous)
            if submission.upgrade_at.is_some() || submission.at_next || wanted == running =>
        {
            Given {
                settings: previous.settings.clone(),
                names: previous.names.clone(),
            }
        }
        Some(_) if !upgrades.is_empty() => bail!(
            "workload {} has run inputs under other settings or names; give the input the new \
             ones start at with --upgrade-at",
            submission.id
        ),
        _ => wanted,
    };
    let (skips, letters) =
        skip::skips_for(&felix, &submission.id, previous.as_ref(), &submission.skips).await?;
    // `modules_for` refuses an upgrade, and `skips_for` a skip, with no
    // spec to replace. Both keep the spec's settings.
    let changes_history =
        submission.upgrade_at.is_some() || submission.at_next || submission.settle.is_some();
    let kept = previous
        .as_ref()
        .filter(|_| changes_history || !submission.skips.is_empty());
    let resolved = submission.named.over(kept);
    if write == Write::Yes
        && (!resolved.effects.is_empty() || from_start.names.asks().next().is_some())
    {
        // Its responses are merged into the input (#71).
        admin::ensure_stream(settings, &names::merge_stream(&submission.id), kind).await?;
        admin::ensure_stream(settings, &names::response_stream(&submission.id), kind).await?;
    }
    if write == Write::Yes && resolved.answers.is_some() {
        // The calls other workloads ask of it are merged in too (#457).
        admin::ensure_stream(settings, &names::merge_stream(&submission.id), kind).await?;
        admin::ensure_stream(settings, &names::calls_stream(&submission.id), kind).await?;
    }
    let start_from = match (&previous, submission.start_from) {
        (Some(previous), Some(seed)) if previous.start_from.as_ref() != Some(&seed) => bail!(
            "workload {} exists, and only a new workload starts from another's state",
            submission.id
        ),
        (previous, seed) => seed.or_else(|| previous.as_ref().and_then(|p| p.start_from.clone())),
    };
    if let Some(seed) = &start_from {
        seed.validate(&module)?;
    }
    let mut spec = WorkloadSpec {
        start_from,
        // An operator's change keeps whoever owns the workload (#380).
        owner: previous.as_ref().and_then(|p| p.owner.clone()),
        module,
        inputs: submission.inputs,
        output,
        settings: from_start.settings,
        names: from_start.names,
        reads_output: submission
            .reads_output
            .or_else(|| previous.as_ref().map(|p| p.reads_output.clone()))
            .unwrap_or_default(),
        snapshot_every: resolved.snapshot_every,
        snapshot_every_ms: resolved.snapshot_every_ms,
        snapshot_every_fuel: resolved.snapshot_every_fuel,
        keep_snapshots: resolved.keep_snapshots,
        archive_every: resolved.archive_every,
        keep_archive: resolved.keep_archive,
        restart_intensity: resolved.restart_intensity,
        upgrades,
        change,
        state: WorkloadState::Running,
        group: resolved.group,
        limits: resolved.limits,
        failure: None,
        effects: resolved.effects,
        skips,
        reads: 0,
        // An upgrade's `--abi` is the pin from its input on, not from the
        // start. A new workload pins to this build's determinism ABI by
        // default unless `--abi any` was passed or a pre-level-1 node is up
        // (#62). Re-running an existing workload without `--abi` keeps its pin.
        abi: match (&previous, kept) {
            (_, Some(kept)) if changes_history => kept.abi.clone(),
            (Some(prev), _) if submission.named.abi.is_none() && !submission.named.unpinned_abi => {
                prev.abi.clone()
            }
            (None, _) if submission.named.abi.is_none() && !submission.named.unpinned_abi => {
                default_abi(&felix).await?
            }
            _ => resolved.abi,
        },
        on: resolved.on,
        labels: resolved.labels,
        render: resolved.render,
        record: None,
        view: resolved.view,
        answers: resolved.answers,
    };
    if let Some(why) = spec.bindings_problem() {
        bail!("workload {}: {why}", submission.id);
    }
    spec.say_reads();
    // A step on contract 0.4 can name a request's target and key, which only
    // a build at level 10 reads on the output stream.
    // A spec stays at the level once a module stored with keyed chunks has
    // run under it: a node resuming before an upgrade reads that module.
    let keyed = secret.is_some()
        || previous
            .as_ref()
            .is_some_and(|p| p.reads >= module::KEYED_READS);
    let needs = needs_for(&spec, &contract, keyed);
    spec.reads = needs.map_or(0, |(level, _)| level);
    ready_for(&felix, &submission.id, needs).await?;
    // A new workload has nothing to conflict with, and its streams, just
    // created, may refuse reads until their leader has committed.
    let new = previous.is_none();
    let written = match previous {
        None => None,
        Some(previous) => match specs::written_under(&felix, &submission.id).await? {
            Some(written) => Some(written),
            None if specs::first_run_record(&felix, &spec.output)
                .await?
                .is_some()
                || has_records(&felix, &snap_stream).await? =>
            {
                Some(previous)
            }
            None => None,
        },
    };
    if let Some(conflict) = written.and_then(|w| w.conflicts_with_history(&spec)) {
        bail!(
            "workload {} already has output, and {conflict}; submit the change under a new id",
            submission.id
        );
    }
    if write == Write::No {
        return Ok((hash, spec));
    }
    if !letters.is_empty() {
        admin::ensure_stream(settings, &names::dead_letter_stream(&submission.id), kind).await?;
        skip::bury(&felix, &submission.id, &letters).await?;
    }
    if let Some(checked) = &checked {
        record_upgrade(&felix, checked).await?;
        if faults::stop_after_upgrade_record() {
            bail!("injected: stopped before the spec record");
        }
    }
    if let Some(seed) = spec.start_from.as_ref().filter(|_| new)
        && let Some(why) = crate::seeds::answer(&felix, &submission.id, seed).await?
    {
        bail!("{why}");
    }
    let record = SpecRecord::new(&submission.id, spec.clone());
    let ours = specs::append(&felix, &record).await?;
    spec.record = Some(ours);
    if let Some(current) = specs::project(&felix, &submission.id, &spec).await? {
        bail!(
            "workload {}'s workloads entry names spec record {current}, not before this one at \
             {}:{ours}, so nothing changed; another submit won, or {} was recreated",
            submission.id,
            names::SPECS,
            names::SPECS
        );
    }
    Ok((hash, spec))
}

/// Creates the caches and streams a workload needs, as far as they do not
/// exist yet.
async fn ensure_streams(
    settings: &Settings,
    submission: &Submission,
    kind: StreamKind,
) -> Result<()> {
    admin::ensure_workload_namespace(settings, kind).await?;
    admin::ensure_stream(settings, names::INTAKE, kind).await?;
    // Felix's revocations and the tenant's rules, which admission's holder
    // copies there (#394, typed requests).
    admin::ensure_stream(settings, names::REVOCATIONS, kind).await?;
    admin::ensure_stream(settings, names::GRANTS, kind).await?;
    let own = names::input_stream(&submission.id);
    if submission.inputs.contains(&own) {
        admin::ensure_stream(settings, &own, kind).await?;
    }
    // A system program's requests, in the system namespace (#465).
    let requests = names::system_input(&submission.id);
    if names::REQUESTED.contains(&submission.id.as_str()) && submission.inputs.contains(&requests) {
        admin::ensure_stream(settings, &requests, kind).await?;
    }
    admin::ensure_stream(settings, &names::output_stream(&submission.id), kind).await?;
    admin::ensure_stream(settings, &names::snapshot_stream(&submission.id), kind).await?;
    // An archive kept from the spec before was made when that one was.
    if submission.named.archive_every.is_some() {
        admin::ensure_stream(settings, &names::archive_stream(&submission.id), kind).await?;
    }
    admin::ensure_stream(settings, &names::placed_stream(&submission.id), kind).await?;
    if submission.inputs.len() > 1 {
        admin::ensure_stream(settings, &names::merge_stream(&submission.id), kind).await?;
    }
    Ok(())
}

/// Compiles `module`, gives it its settings and names under `limits`, as
/// every node will, and returns the workload contract version it implements.
/// An error says why a node would refuse the module, or the module what it is
/// given.
pub fn configured(module: &[u8], limits: Limits, given: &Given) -> Result<String> {
    let runtime = Runtime::new().map_err(|e| anyhow!("{e}"))?;
    let compiled = runtime.compile(module).map_err(|e| anyhow!("{e}"))?;
    let workload = runtime
        .instantiate(&compiled, limits, given)
        .map_err(|e| anyhow!("{e}"))?;
    if let Some(failure) = workload.failure() {
        bail!(
            "the workload fails on the settings and names it is given: {}",
            failure.message
        );
    }
    Ok(compiled.contract().to_owned())
}

/// The record level `spec` needs, with what needs it, when its module is on
/// workload contract `contract` (#65): [`WorkloadSpec::reads_needed`], or
/// level 10 for a module on 0.4 that binds effects, whose requests may name a
/// target or key (#382), or [`SETTINGS_READS`] for one on 0.5, which a build
/// below it does not know, or [`ANSWERS_READS`] for one on 0.7, which takes
/// calls from other workloads (#457), or [`module::KEYED_READS`] when `keyed`, for a
/// module stored in chunks under keyed addresses (#77).
pub(crate) fn needs_for(
    spec: &WorkloadSpec,
    contract: &str,
    keyed: bool,
) -> Option<(u32, &'static str)> {
    let mut needs = spec.reads_needed();
    if contract == "0.5.0" && needs.is_none_or(|(level, _)| level < SETTINGS_READS) {
        needs = Some((SETTINGS_READS, "a module on workload contract 0.5"));
    }
    if contract == "0.7.0" && needs.is_none_or(|(level, _)| level < ANSWERS_READS) {
        needs = Some((ANSWERS_READS, "a module on workload contract 0.7"));
    }
    if contract == "0.8.0" && needs.is_none_or(|(level, _)| level < CONTRACT_08_READS) {
        needs = Some((CONTRACT_08_READS, "a module on workload contract 0.8"));
    }
    if contract == "0.4.0"
        && !spec.effects.is_empty()
        && needs.is_none_or(|(level, _)| level < output::ADDRESSED_REQUEST_READS)
    {
        needs = Some((
            output::ADDRESSED_REQUEST_READS,
            "a module on workload contract 0.4 that binds effects",
        ));
    }
    if keyed && needs.is_none_or(|(level, _)| level < module::KEYED_READS) {
        needs = Some((
            module::KEYED_READS,
            "a module stored in chunks under keyed addresses",
        ));
    }
    needs
}

/// Refuses a spec that `needs` a record level, for what it names, that some
/// node that is up does not read (#65): that node would ignore or refuse what the spec asks for, so
/// the spec waits until it is upgraded. A node that is down is not counted;
/// it reads the spec when it comes back, so upgrade it before it does.
async fn ready_for(felix: &Felix, id: &str, needs: Option<(u32, &str)>) -> Result<()> {
    let Some((level, field)) = needs else {
        return Ok(());
    };
    let entries = felix.entries(names::NODES).await?;
    let behind = node::behind(
        entries
            .iter()
            .map(|(id, value)| (id.as_str(), value.as_ref())),
        level,
    );
    if behind.is_empty() {
        return Ok(());
    }
    let named: Vec<String> = behind
        .iter()
        .map(|(node, version)| format!("{node} ({version})"))
        .collect();
    bail!(
        "workload {id}'s spec has {field}, which needs record level {level}, and {} below it: \
         upgrade {} first",
        if named.len() == 1 {
            format!("node {} reads", named[0])
        } else {
            format!("nodes {} read", named.join(", "))
        },
        if named.len() == 1 { "it" } else { "them" }
    )
}

/// The default determinism ABI pin for a new workload (#62): this build's ABI
/// when every node that is up reads at least record level 1 (including when no
/// node is registered yet), or `None` while a pre-level-1 node is still up so
/// rolling upgrades from builds that cannot read `spec.abi` keep working.
pub async fn default_abi(felix: &Felix) -> Result<Option<String>> {
    let entries = match felix.entries(names::NODES).await {
        Ok(entries) => entries,
        // A submitter without `cache.read` on `nodes` (for example a
        // non-operator submitting through admission) cannot inspect cluster
        // node entries; pin to this build's determinism ABI (#62).
        Err(error) if crate::felix::forbidden(&error) => return Ok(Some(faults::abi())),
        Err(error) => return Err(error),
    };
    Ok(default_abi_for(
        entries
            .iter()
            .map(|(id, value)| (id.as_str(), value.as_ref())),
        &faults::abi(),
    ))
}

fn default_abi_for<'a>(
    entries: impl IntoIterator<Item = (&'a str, &'a [u8])>,
    own_abi: &str,
) -> Option<String> {
    if node::behind(entries, 1).is_empty() {
        Some(own_abi.to_owned())
    } else {
        None
    }
}

/// The module a submission starts with and the upgrades after it. An upgrade
/// is a module that takes over at an input the workload has not run yet, and
/// the new module must be able to restore the state of the one before it.
/// Without `upgrade_at`, a workload with upgrades keeps them, and submitting
/// the module it runs now is a change of limits, not of module.
async fn modules_for(
    felix: &Felix,
    submission: &Submission,
    hash: &str,
    previous: Option<&WorkloadSpec>,
    wanted: &Given,
) -> Result<(String, Vec<Upgrade>, Option<Checked>)> {
    let id = &submission.id;
    if let Some(settle) = submission.settle {
        let previous = previous.ok_or_else(|| anyhow!("workload {id} does not exist"))?;
        return Ok((
            previous.module.clone(),
            settled(felix, id, previous, settle).await?,
            None,
        ));
    }
    if submission.at_next {
        let previous = running_alone(id, previous, "change")?;
        let running = previous.module_at(u64::MAX);
        if running == hash && previous.given_at(u64::MAX) == *wanted {
            bail!("workload {id} already runs module {hash} with these settings and names");
        }
        // The holder tries it whole; this refuses the plain case before the
        // workload is held.
        let snap_tail = felix.tail(&names::snapshot_stream(id)).await?;
        let stepped = stepped(felix, id, previous, snap_tail).await?;
        let state_of = previous.module_at(stepped.unwrap_or(0));
        takes_over(felix, state_of, &submission.module).await?;
        return Ok((previous.module.clone(), previous.upgrades.clone(), None));
    }
    let Some(at) = submission.upgrade_at else {
        return Ok(match previous {
            Some(previous)
                if !previous.upgrades.is_empty() && hash == previous.module_at(u64::MAX) =>
            {
                (previous.module.clone(), previous.upgrades.clone(), None)
            }
            _ => (hash.to_owned(), Vec::new(), None),
        });
    };
    let previous = running_alone(id, previous, "upgrade")?;
    let running = previous.module_at(u64::MAX);
    // With `--abi`, the upgrade moves the workload to that determinism ABI
    // at `at` (#62), with the module it names, which may be the same.
    let abi = submission
        .named
        .abi
        .clone()
        .filter(|abi| previous.abi_at(u64::MAX) != Some(abi.as_str()));
    let settings = Some(&wanted.settings).filter(|s| *s != previous.settings_at(u64::MAX));
    let names = Some(&wanted.names).filter(|n| *n != previous.names_at(u64::MAX));
    if running == hash && abi.is_none() && settings.is_none() && names.is_none() {
        bail!("workload {id} already runs module {hash} with these settings and names");
    }
    let snapshots = names::snapshot_stream(id);
    let snap_tail = felix.tail(&snapshots).await?;
    let stepped = stepped(felix, id, previous, snap_tail).await?;
    let mut upgrades = previous.upgrades.clone();
    upgrades.push(Upgrade {
        at,
        module: hash.to_owned(),
        abi,
        provisional: submission.provisional,
        from_start: submission.from_start,
        settings: settings.cloned(),
        names: names.cloned(),
    });
    let next = WorkloadSpec {
        upgrades,
        ..previous.clone()
    };
    // Where the holder named the input, nothing at or past it has run, not even
    // under an upgrade already there.
    let holders = submission.expected_record.is_some();
    if at == 0 && !holders {
        bail!(
            "a module, settings or names cannot take over at input 0; submit the workload under a \
             new id"
        );
    }
    if let Some(last) = previous.upgrades.last()
        && (at < last.at || at == last.at && !holders)
    {
        bail!(
            "the module of input {} is already recorded; an upgrade must come after it",
            last.at
        );
    }
    if let Some(conflict) = next.upgrade_conflict(previous, stepped) {
        bail!("workload {id}: {conflict}; choose a later input");
    }
    if submission.from_start {
        from_start_allowed(felix, id, &next).await?;
    } else {
        let state_of = previous.module_at(at.saturating_sub(1));
        takes_over(felix, state_of, &submission.module).await?;
    }
    let checked = Checked {
        snapshots,
        snap_tail,
        at,
    };
    Ok((previous.module.clone(), next.upgrades, Some(checked)))
}

/// The spec workload `id` runs under, `previous`, to `what`, with no
/// provisional upgrade left open.
fn running_alone<'a>(
    id: &str,
    previous: Option<&'a WorkloadSpec>,
    what: &str,
) -> Result<&'a WorkloadSpec> {
    let Some(previous) = previous else {
        bail!("workload {id} does not exist, so there is no module to {what}");
    };
    if let Some(pending) = previous.upgrades.last().filter(|u| u.provisional) {
        bail!(
            "workload {id} has a provisional upgrade at input {}; confirm or withdraw it first",
            pending.at
        );
    }
    Ok(previous)
}

/// Refuses `module` if it cannot restore the state of module `running`.
async fn takes_over(felix: &Felix, running: &str, module: &[u8]) -> Result<()> {
    let old = module_info(felix, running).await?;
    let new = ModuleInfo::of(module).map_err(|e| anyhow!("the new module: {e}"))?;
    if let Err(why) = module::can_restore(&old, &new) {
        bail!(
            "the new module cannot take over the state of {running}: {why}; \
             --from-start builds its state from the first input instead"
        );
    }
    Ok(())
}

/// Whether workload `id`, under `spec`, may take an upgrade from the start:
/// every step before it is still on Felix to run again, and will stay there
/// until a holder has passed the upgrade. A workload that binds effects may
/// not: the new module would be handed responses to requests it did not
/// make. Nor may one that keeps a bounded number of snapshots, whose nodes
/// may delete the inputs below the ones they keep before every holder has
/// rebuilt.
async fn from_start_allowed(felix: &Felix, id: &str, spec: &WorkloadSpec) -> Result<()> {
    if let Some(seed) = &spec.start_from {
        bail!(
            "workload {id} started from the state of {} at {}, so it can't be upgraded from the \
             start: a later upgrade hands its state over",
            seed.workload,
            seed.at
        );
    }
    if spec.asks() {
        bail!(
            "workload {id} binds effects, so an upgrade from the start would replay responses \
             to requests the new module never made"
        );
    }
    if let Some(keep) = spec.keep_snapshots {
        bail!(
            "workload {id} keeps {keep} snapshots, so nodes may delete the inputs an upgrade \
             from the start runs again"
        );
    }
    let feed = Feed::new(felix, id, spec);
    let mut streams = vec![feed.stream().to_owned()];
    if spec.merged() {
        streams.extend(spec.sources());
    }
    for stream in streams {
        let oldest = felix.oldest_held(&stream).await?;
        if oldest > 0 {
            bail!(
                "{stream} holds nothing below {oldest}, so the new module cannot run every \
                 input from the start"
            );
        }
    }
    Ok(())
}

/// The highest input workload `id`, under `previous`, has run, by its outputs and by its
/// latest snapshot on the snapshot stream up to `snap_tail`.
async fn stepped(
    felix: &Felix,
    id: &str,
    previous: &WorkloadSpec,
    snap_tail: u64,
) -> Result<Option<u64>> {
    let output = &previous.output;
    let ran = last_output(felix, output, felix.tail(output).await?)
        .await?
        .map(|(_, last)| last.header.input_offset);
    let snapshots = names::snapshot_stream(id);
    let snapshot = snapshots::latest(felix, &snapshots, snap_tail)
        .await
        .map_err(snapshots::ReadError::into_anyhow)?
        .snapshot
        .map(|s| s.taken().header.input_offset);
    Ok(ran.max(snapshot))
}

/// The upgrades of `previous` once its provisional upgrade is confirmed or
/// withdrawn (#102). A confirmed one is checked again against the inputs the
/// workload has run, as a new upgrade would be.
async fn settled(
    felix: &Felix,
    id: &str,
    previous: &WorkloadSpec,
    settle: Settle,
) -> Result<Vec<Upgrade>> {
    if previous.change.is_some() {
        // Its holder steps nothing while it waits, so nothing has to be
        // checked: the spec written next has no change.
        if settle == Settle::Confirm {
            bail!(
                "workload {id} waits on a change at its next input; run it again to settle it, \
                 or withdraw it"
            );
        }
        return Ok(previous.upgrades.clone());
    }
    let Some(pending) = previous.upgrades.last().filter(|u| u.provisional) else {
        bail!("workload {id} has no provisional upgrade to confirm or withdraw");
    };
    let mut upgrades = previous.upgrades.clone();
    match settle {
        Settle::Confirm => {
            if let Some(last) = upgrades.last_mut() {
                last.provisional = false;
            }
        }
        Settle::Withdraw => {
            upgrades.pop();
        }
    }
    let next = WorkloadSpec {
        upgrades,
        ..previous.clone()
    };
    let snap_tail = felix.tail(&names::snapshot_stream(id)).await?;
    let stepped = stepped(felix, id, previous, snap_tail).await?;
    if let Some(conflict) = next.upgrade_conflict(previous, stepped) {
        bail!(
            "workload {id}: {conflict}, though input {} was held for its provisional upgrade",
            pending.at
        );
    }
    Ok(next.upgrades)
}

/// An upgrade checked against the snapshot stream up to `snap_tail`.
struct Checked {
    snapshots: String,
    snap_tail: u64,
    at: u64,
}

/// Appends the upgrade record at the tail the check read, before the spec
/// naming the upgrade. Landing there proves no snapshot was written since the
/// check, and an owner still on the old spec writes none after it, so none
/// can be taken past `at` by the old module. Refused, something landed
/// in between and the check must run again.
async fn record_upgrade(felix: &Felix, checked: &Checked) -> Result<()> {
    let pending = Pending {
        at: checked.at,
        specs_from: felix.tail(names::SPECS).await?,
    };
    let record = snapshot::encode_upgrade(&pending);
    match felix
        .publish_if(&checked.snapshots, vec![record], checked.snap_tail)
        .await?
    {
        ConditionalWrite::Written { .. } => Ok(()),
        ConditionalWrite::Refused { .. } => bail!(
            "a snapshot was written while the upgrade was checked; run it again to check \
             input {} against it",
            checked.at
        ),
    }
}

async fn module_info(felix: &Felix, hash: &str) -> Result<ModuleInfo> {
    let bytes = crate::check::module_bytes(felix, hash).await?;
    ModuleInfo::of(&bytes).map_err(|e| anyhow!("module {hash}: {e}"))
}

/// The module of workload `id`'s provisional upgrade, or the running one while
/// a change waits, as its hash and bytes from the `modules` cache, for a run
/// that confirms or withdraws it (#102).
pub async fn provisional_module(settings: &Settings, id: &str) -> Result<(String, Vec<u8>)> {
    let felix = Felix::connect(settings).await?;
    let spec = previous_spec(&felix, id)
        .await?
        .ok_or_else(|| anyhow!("workload {id} does not exist"))?;
    let hash = spec
        .upgrades
        .last()
        .filter(|u| u.provisional)
        .map(|u| u.module.clone())
        .or_else(|| {
            spec.change
                .is_some()
                .then(|| spec.module_at(u64::MAX).to_owned())
        })
        .ok_or_else(|| {
            anyhow!("workload {id} has no provisional upgrade to confirm or withdraw")
        })?;
    let bytes = crate::check::module_bytes(&felix, &hash).await?;
    Ok((hash, bytes))
}

/// What a rollback of workload `id`'s latest upgrade returns to (#102): the
/// module, and what it was given, before the ones its spec ends on
/// ([`WorkloadSpec::rolled_back`]), the module as its hash and bytes from the
/// `modules` cache.
pub async fn rolled_back(settings: &Settings, id: &str) -> Result<(String, Vec<u8>, Given)> {
    let felix = Felix::connect(settings).await?;
    let spec = previous_spec(&felix, id)
        .await?
        .ok_or_else(|| anyhow!("no workload {id} to roll back"))?;
    let (hash, given) = spec.rolled_back().ok_or_else(|| {
        anyhow!(
            "workload {id} has run one module with one set of settings and names only, so there is nothing \
             to roll back to"
        )
    })?;
    let bytes = crate::check::module_bytes(&felix, hash).await?;
    Ok((hash.to_owned(), bytes, given))
}

/// The module workload `id`'s spec ends on, as its hash and bytes from the
/// `modules` cache, for an upgrade that changes only its settings
/// or names.
pub async fn running_module(settings: &Settings, id: &str) -> Result<(String, Vec<u8>)> {
    let felix = Felix::connect(settings).await?;
    let spec = previous_spec(&felix, id)
        .await?
        .ok_or_else(|| anyhow!("no workload {id} to change; give its module to create it"))?;
    let hash = spec.module_at(u64::MAX).to_owned();
    let bytes = crate::check::module_bytes(&felix, &hash).await?;
    Ok((hash, bytes))
}

/// The spec the `workloads` entry projects. Not the last record on
/// `sys.specs`, which may be one that lost to a later one and never ran. The
/// entry carries the spec, and agents run it only when its record agrees.
/// `None` for a workload with no entry, which no agent has run.
/// The `sys.specs` offset of workload `id`'s current spec record, if it has
/// a spec.
pub async fn current_record(settings: &Settings, id: &str) -> Result<Option<u64>> {
    let felix = Felix::connect(settings).await?;
    Ok(previous_spec(&felix, id).await?.and_then(|s| s.record))
}

/// What became of [`remove`].
#[derive(Debug)]
pub enum Removed {
    /// Submitted through admission, which decided and projected the removal.
    Admitted(crate::admission::Submitted),
    /// Recorded directly on `sys.specs` and deleted from `workloads`.
    Direct {
        record: u64,
        /// A later spec record that already replaced the `workloads` entry
        /// before the delete ran, if any.
        superseded: Option<u64>,
    },
}

/// Removes stopped workload `id`: records a [`WorkloadState::Removed`]
/// tombstone on `sys.specs` and deletes its entry from the `workloads` cache
/// (directly when admission is not running, or through admission otherwise).
/// Refuses to remove a running, missing or system workload.
pub async fn remove(
    settings: &Settings,
    id: &str,
    admission_namespace: Option<&str>,
    wait: Duration,
) -> Result<Removed> {
    names::validate_id(id).with_context(|| format!("invalid workload id {id:?}"))?;
    if names::is_system(id) {
        bail!("{id} is a system workload and cannot be removed");
    }
    let felix = Felix::connect(settings).await?;
    let Some(raw) = felix.cache_get(names::WORKLOADS, id).await? else {
        bail!("workload {id} does not exist");
    };
    let current =
        WorkloadSpec::decode(&raw).with_context(|| format!("decoding workload {id}'s spec"))?;
    match current.state {
        WorkloadState::Running => bail!("stop workload {id} before removing it"),
        WorkloadState::Removed => bail!("workload {id} is already removed"),
        WorkloadState::Stopped | WorkloadState::Failed => {}
    }
    let mut spec = current.clone();
    spec.state = WorkloadState::Removed;
    spec.record = None;
    spec.failure = None;
    let elsewhere = match admission_namespace {
        Some(namespace) => Some(felix.beside(namespace)?),
        None => None,
    };
    if crate::admission::runs(elsewhere.as_ref().unwrap_or(&felix)).await? {
        let module = crate::check::module_bytes(&felix, &spec.module).await?;
        let submitted =
            crate::admission::request_of(&felix, elsewhere.as_ref(), id, module, spec, 1, wait)
                .await?;
        return Ok(Removed::Admitted(submitted));
    }
    let needs = spec.reads_needed();
    ready_for(&felix, id, needs).await?;
    spec.say_reads();
    spec.reads = spec.reads.max(current.reads);
    let record = SpecRecord::new(id, spec.clone());
    let offset = specs::append(&felix, &record).await?;
    spec.record = Some(offset);
    let superseded = specs::project(&felix, id, &spec).await?;
    Ok(Removed::Direct {
        record: offset,
        superseded,
    })
}

async fn previous_spec(felix: &Felix, id: &str) -> Result<Option<WorkloadSpec>> {
    let cached = felix.cache_get(names::WORKLOADS, id).await?;
    Ok(cached.and_then(|c| WorkloadSpec::decode(&c).ok()))
}

/// Whether `stream` holds any record. Its tail alone does not say: a new
/// shard leader's generation-start record takes an offset but is not one.
async fn has_records(felix: &Felix, stream: &str) -> Result<bool> {
    let tail = felix.tail(stream).await?;
    Ok(felix.last_record(stream, tail).await?.is_some())
}

#[cfg(test)]
mod tests;
