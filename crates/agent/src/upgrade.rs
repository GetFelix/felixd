//! Upgrades for replays: the instance changes modules, settings, names or several at
//! the input a spec says, carrying its state across with a snapshot and a restore, or,
//! for an upgrade from the start, building the new module's state over every
//! step before it.

use anyhow::{Context, Result};
use bytes::Bytes;
use felixd_core::guest_names::{Given, GuestNames};
use felixd_core::guest_settings::GuestSettings;
use felixd_core::spec::{RunsUnder, WorkloadSpec};
use felixd_core::worker::Key;

use crate::check::module_bytes;
use crate::engine::{Engine, Instance};
use crate::felix::Felix;
use crate::input::Feed;

/// The upgrades a replay has yet to reach.
pub(crate) struct Upgrades<'a> {
    engine: Engine,
    /// The upgrades not reached yet, the next one last.
    pending: Vec<Pending>,
    /// Where an upgrade from the start reads the steps before it.
    history: Option<History<'a>>,
}

struct Pending {
    at: u64,
    /// The module's key, its sha256 in hex.
    module: String,
    bytes: Bytes,
    /// All the settings and names in force from `at` on.
    given: Given,
    from_start: bool,
}

/// What a replay runs in place of what the workload ran.
#[derive(Clone, Debug, Default)]
pub(crate) struct Instead {
    /// Another module, as its hash and bytes, for every input.
    pub(crate) module: Option<(String, Bytes)>,
    /// Other settings, all of them, for every input.
    pub(crate) settings: Option<GuestSettings>,
    /// Other names, all of them, for every input.
    pub(crate) names: Option<GuestNames>,
}

impl Instead {
    /// What an instance that runs input `at` of `spec` is given.
    pub(crate) fn given(&self, spec: &WorkloadSpec, at: u64) -> Given {
        let recorded = || spec.given_at(at);
        Given {
            settings: self.settings.clone().unwrap_or_else(|| recorded().settings),
            names: self.names.clone().unwrap_or_else(|| recorded().names),
        }
    }
}

/// A workload's steps, for an upgrade from the start to run again.
struct History<'a> {
    felix: &'a Felix,
    id: String,
    spec: WorkloadSpec,
}

impl<'a> Upgrades<'a> {
    /// The upgrades of workload `id`'s `spec` after a state taken at input
    /// `taken`, or the initial state for `None`, with their modules read
    /// from the cache.
    pub(crate) async fn after(
        engine: &Engine,
        felix: &'a Felix,
        id: &str,
        spec: &WorkloadSpec,
        taken: Option<u64>,
    ) -> Result<Upgrades<'a>> {
        Upgrades::instead(engine, felix, id, spec, taken, &Instead::default()).await
    }

    /// As [`Upgrades::after`], for a replay that runs `instead`. Another
    /// module runs every input, so of the upgrades only the changes of
    /// settings and names are left, unless those are replaced too.
    pub(crate) async fn instead(
        engine: &Engine,
        felix: &'a Felix,
        id: &str,
        spec: &WorkloadSpec,
        taken: Option<u64>,
        instead: &Instead,
    ) -> Result<Upgrades<'a>> {
        let mut pending = Vec::new();
        for upgrade in spec.upgrades_after(taken) {
            let given = instead.given(spec, upgrade.at);
            let (settings, names) = spec.gives_at(upgrade.at);
            let changes =
                settings && instead.settings.is_none() || names && instead.names.is_none();
            let (module, bytes, from_start) = match &instead.module {
                Some(_) if !changes => continue,
                Some((module, bytes)) => (module.clone(), bytes.clone(), false),
                None => (
                    upgrade.module.clone(),
                    module_bytes(felix, &upgrade.module).await?.into(),
                    upgrade.from_start,
                ),
            };
            pending.push(Pending {
                at: upgrade.at,
                module,
                bytes,
                given,
                from_start,
            });
        }
        pending.reverse();
        Ok(Upgrades {
            engine: engine.clone(),
            pending,
            history: Some(History {
                felix,
                id: id.to_owned(),
                spec: spec.clone(),
            }),
        })
    }

    /// The key `module` runs under for the workload these upgrades are
    /// of. Upgrades made without it, as a test's are, run under a key of
    /// their own.
    fn key(&self, module: &str) -> Key {
        match &self.history {
            Some(history) => Key::of(&history.id, &history.spec, module),
            None => Key {
                principal: felixd_core::worker::Principal::Unowned(String::new()),
                module: module.to_owned(),
                kinds: Default::default(),
                credentials: Default::default(),
                asks: Default::default(),
                inputs: Vec::new(),
            },
        }
    }

    /// Switches `workload` to the module, settings and names of each upgrade at or below input
    /// `at` it has not reached yet, in order.
    pub(crate) async fn reach(&mut self, workload: &mut Instance, at: u64) -> Result<()> {
        while self.pending.last().is_some_and(|p| p.at <= at) {
            let Some(upgrade) = self.pending.pop() else {
                break;
            };
            // An upgrade from the start runs under the spec's limits, as a
            // node's does, not under whatever an earlier input ran under.
            let key = self.key(&upgrade.module);
            let history = self.history.as_ref().filter(|_| upgrade.from_start);
            let RunsUnder { limits, effects } = workload.runs_under()?;
            let limits = history.map_or(limits, |h| h.spec.limits);
            let under = RunsUnder { limits, effects };
            let mut next = self
                .engine
                .load(&key, upgrade.bytes, under, &upgrade.given)
                .await?;
            if upgrade.from_start {
                let history =
                    history.context("an upgrade from the start needs the workload's steps")?;
                rebuild(
                    history.felix,
                    &history.id,
                    &history.spec,
                    &mut next,
                    upgrade.at,
                )
                .await
                .with_context(|| {
                    format!(
                        "the module of input {} could not build its state from the start",
                        upgrade.at
                    )
                })?;
            } else {
                let chunks = workload.snapshot().await?.with_context(|| {
                    format!(
                        "snapshot the state to hand to the module of input {}",
                        upgrade.at
                    )
                })?;
                next.restore(
                    chunks.all().await?,
                    workload.outstanding(),
                    workload.alarm(),
                )
                .await?
                .with_context(|| {
                    format!(
                        "the module of input {} could not restore the state",
                        upgrade.at
                    )
                })?;
            }
            *workload = next;
        }
        Ok(())
    }
}

/// Runs `workload`, a fresh instance, over every step of workload `id`
/// before `at`, from the first, as `spec` skips them, and drops what it
/// produces: the state an upgrade from the start at `at` hands its module
/// (#380). `felixd run` allows one only where none of those steps is
/// trimmed and the spec binds no effects.
pub(crate) async fn rebuild(
    felix: &Felix,
    id: &str,
    spec: &WorkloadSpec,
    workload: &mut Instance,
    at: u64,
) -> Result<()> {
    let mut feed = Feed::new(felix, id, spec);
    let mut next = 0;
    while next < at {
        let (page, after) = feed.page(next, at).await?;
        for step in page {
            if spec.skips(step.at) {
                continue;
            }
            let Some(input) = step.input? else {
                continue;
            };
            workload
                .step(step.at, input)
                .await?
                .with_context(|| format!("step {} failed", step.at))?;
        }
        next = after;
    }
    Ok(())
}

#[cfg(test)]
mod tests;
