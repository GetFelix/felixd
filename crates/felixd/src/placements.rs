//! How `felixd replay --placements` prints what a scheduler module or what-if
//! scenario would move and how much capacity headroom remains (#103).

use std::collections::BTreeSet;
use std::fmt::Write;

use felixd_agent::replay::Simulated;
use felixd_core::schedule::placements::per_node;
use serde_json::json;

/// A line saying how many workloads `module` places elsewhere, one line for
/// each of them, optional what-if scenario and capacity headroom lines, and a
/// table of how many workloads each node holds as recorded and under the
/// candidate policy/scenario.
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
    if !simulated.scenario.is_empty() {
        let mut parts = Vec::new();
        if !simulated.scenario.drop_nodes.is_empty() {
            let list: Vec<&str> = simulated
                .scenario
                .drop_nodes
                .iter()
                .map(String::as_str)
                .collect();
            parts.push(format!("drop-node=[{}]", list.join(", ")));
        }
        if !simulated.scenario.add_nodes.is_empty() {
            let list: Vec<String> = simulated
                .scenario
                .add_nodes
                .iter()
                .map(|n| format!("{}(max={})", n.id, n.max_workloads))
                .collect();
            parts.push(format!("add-node=[{}]", list.join(", ")));
        }
        if simulated.scenario.extra_workloads > 0 {
            let mem = simulated
                .scenario
                .extra_memory_bytes
                .map(|b| format!(" ({} MiB each)", b / (1024 * 1024)))
                .unwrap_or_default();
            parts.push(format!(
                "extra-workloads={}{mem}",
                simulated.scenario.extra_workloads
            ));
        }
        let _ = writeln!(out, "scenario: {}", parts.join(", "));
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

    let show_capacity = !simulated.scenario.is_empty()
        || simulated.capacity.total_capacity > 0
        || !simulated.capacity.unplaceable.is_empty();
    if show_capacity {
        let cap = &simulated.capacity;
        let _ = writeln!(
            out,
            "capacity: {}/{} placed, {} unplaceable, {} moved, headroom {}/{}, max per node {}",
            cap.placed,
            cap.wanted,
            cap.unplaceable.len(),
            cap.moved,
            cap.total_headroom,
            cap.total_capacity,
            cap.max_per_node,
        );
        if !cap.unplaceable.is_empty() {
            let _ = writeln!(out, "unplaceable: {}", cap.unplaceable.join(", "));
        }
        if !cap.nodes.is_empty() {
            let width = cap.nodes.keys().map(|n| n.len()).max().unwrap_or(0).max(4);
            let _ = writeln!(
                out,
                "{:width$}  RECORDED  CANDIDATE   CAP  HEADROOM",
                "NODE"
            );
            for (node, load) in &cap.nodes {
                let cap_str = load
                    .max_workloads
                    .map_or_else(|| "-".to_owned(), |v| v.to_string());
                let head_str = load
                    .headroom
                    .map_or_else(|| "-".to_owned(), |v| v.to_string());
                let note = if load.dropped {
                    "  [dropped]"
                } else if load.added {
                    "  [added]"
                } else {
                    ""
                };
                let _ = writeln!(
                    out,
                    "{node:width$}  {:>8}  {:>9}  {:>4}  {:>8}{note}",
                    load.recorded, load.candidate, cap_str, head_str
                );
            }
        }
        return out;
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

/// The placement simulation report as one JSON object, including moved
/// workloads, scenario perturbations, and capacity headroom (#103).
pub(crate) fn json(simulated: &Simulated, module: Option<&str>) -> String {
    json!({
        "from": simulated.from,
        "end": simulated.end,
        "started_from": simulated.start.to_string(),
        "module": module,
        "scenario": simulated.scenario,
        "moved": simulated.moved,
        "rejected": simulated.rejected,
        "capacity": simulated.capacity,
    })
    .to_string()
}

#[cfg(test)]
mod tests;
