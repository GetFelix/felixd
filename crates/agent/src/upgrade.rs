//! Module upgrades for replays: the instance changes modules at the input a
//! spec says, carrying its state across with a snapshot and a restore, or,
//! for an upgrade from the start, building the new module's state over every
//! step before it.

use anyhow::{Context, Result};
use felixd_core::spec::WorkloadSpec;
use felixd_runtime::{Runtime, Workload};

use crate::check::module_bytes;
use crate::felix::Felix;
use crate::input::Feed;

/// The upgrades a replay has yet to reach.
pub(crate) struct Upgrades<'a> {
    runtime: Runtime,
    /// The upgrades not reached yet, the next one last.
    pending: Vec<Pending>,
    /// Where an upgrade from the start reads the steps before it.
    history: Option<History<'a>>,
}

struct Pending {
    at: u64,
    bytes: Vec<u8>,
    from_start: bool,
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
        runtime: &Runtime,
        felix: &'a Felix,
        id: &str,
        spec: &WorkloadSpec,
        taken: Option<u64>,
    ) -> Result<Upgrades<'a>> {
        let mut pending = Vec::new();
        for upgrade in spec.upgrades_after(taken) {
            pending.push(Pending {
                at: upgrade.at,
                bytes: module_bytes(felix, &upgrade.module).await?,
                from_start: upgrade.from_start,
            });
        }
        pending.reverse();
        Ok(Upgrades {
            runtime: runtime.clone(),
            pending,
            history: Some(History {
                felix,
                id: id.to_owned(),
                spec: spec.clone(),
            }),
        })
    }

    /// No upgrades: one module runs every input.
    pub(crate) fn none(runtime: &Runtime) -> Upgrades<'a> {
        Upgrades {
            runtime: runtime.clone(),
            pending: Vec::new(),
            history: None,
        }
    }

    /// Switches `workload` to the module of each upgrade at or below input
    /// `at` it has not reached yet, in order.
    pub(crate) async fn reach(&mut self, workload: &mut Workload, at: u64) -> Result<()> {
        while self.pending.last().is_some_and(|p| p.at <= at) {
            let Some(upgrade) = self.pending.pop() else {
                break;
            };
            // An upgrade from the start runs under the spec's limits, as a
            // node's does, not under whatever an earlier input ran under.
            let history = self.history.as_ref().filter(|_| upgrade.from_start);
            let limits = history.map_or(workload.limits(), |h| h.spec.limits);
            let mut next = self
                .runtime
                .load(&upgrade.bytes, limits)
                .map_err(|e| anyhow::anyhow!("{e}"))?;
            next.set_effects(workload.effects().clone());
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
                let chunks = workload.snapshot().with_context(|| {
                    format!(
                        "snapshot the state to hand to the module of input {}",
                        upgrade.at
                    )
                })?;
                next.set_outstanding(workload.outstanding());
                let chunks: Vec<&[u8]> = chunks.iter().map(Vec::as_slice).collect();
                next.restore(&chunks).with_context(|| {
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
    workload: &mut Workload,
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
                .step(input.as_input())
                .with_context(|| format!("step {} failed", step.at))?;
        }
        next = after;
    }
    Ok(())
}

#[cfg(test)]
mod tests;
