//! How `felixd replay --placements` prints what a scheduler module would
//! move (#103).

use std::collections::BTreeSet;
use std::fmt::Write;

use felixd_agent::replay::Simulated;
use felixd_core::schedule::placements::per_node;

/// A line saying how many workloads `module` places elsewhere, one line for
/// each of them, and a table of how many workloads each node holds as
/// recorded and under the module.
pub(crate) fn render(simulated: &Simulated, module: Option<&str>) -> String {
    let which = module.map_or_else(
        || "the scheduler's own module".to_owned(),
        |m| format!("module {m}"),
    );
    let recorded = simulated.recorded.placed();
    let candidate = simulated.candidate.placed();
    let placed: BTreeSet<&String> = recorded.keys().chain(candidate.keys()).collect();
    let mut out = String::new();
    let span = format!("inputs {} below {}", simulated.from, simulated.end);
    if simulated.moved.is_empty() {
        let _ = writeln!(
            out,
            "{which} over {span}: all {} workloads placed as recorded",
            placed.len()
        );
    } else {
        let _ = writeln!(
            out,
            "{which} over {span}: {} of {} workloads placed elsewhere",
            simulated.moved.len(),
            placed.len()
        );
    }
    for m in &simulated.moved {
        let _ = writeln!(
            out,
            "  {}: {} -> {}",
            m.workload,
            m.from.as_deref().unwrap_or("unplaced"),
            m.to.as_deref().unwrap_or("unplaced")
        );
    }
    if simulated.rejected > 0 {
        let _ = writeln!(out, "it rejected {} inputs", simulated.rejected);
    }
    let (before, after) = (
        per_node(&simulated.recorded),
        per_node(&simulated.candidate),
    );
    let nodes: BTreeSet<&String> = before.keys().chain(after.keys()).collect();
    if !nodes.is_empty() {
        let width = nodes.iter().map(|n| n.len()).max().unwrap_or(0).max(4);
        let _ = writeln!(out, "{:width$}  RECORDED  CANDIDATE", "NODE");
        for node in nodes {
            let _ = writeln!(
                out,
                "{node:width$}  {:>8}  {:>9}",
                before.get(node).copied().unwrap_or(0),
                after.get(node).copied().unwrap_or(0)
            );
        }
    }
    out
}

#[cfg(test)]
mod tests;
