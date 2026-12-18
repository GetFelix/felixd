//! A drain of several nodes in stages, one failure domain at a time (#101):
//! which nodes go together, and whether a stage left workloads worse off.

use std::collections::BTreeMap;

use felixd_agent::ps::Report;
use felixd_core::status::State;

/// `nodes` in the order to drain them: the nodes of one machine together,
/// since they fail together anyway (#82), in the order each machine first
/// appears. A node whose machine is not known, because it is down or of an
/// older build, is a stage of its own. A node named twice is drained once.
pub(crate) fn stages(nodes: &[String], report: &Report) -> Vec<Vec<String>> {
    let machine = |id: &str| {
        report
            .nodes
            .iter()
            .find(|n| n.id == id)
            .and_then(|n| n.info.as_ref()?.machine.clone())
    };
    let mut stages: Vec<(Option<String>, Vec<String>)> = Vec::new();
    for node in nodes {
        if stages.iter().any(|(_, s)| s.contains(node)) {
            continue;
        }
        let on = machine(node);
        match stages.iter_mut().find(|(m, _)| on.is_some() && *m == on) {
            Some((_, stage)) => stage.push(node.clone()),
            None => stages.push((on, vec![node.clone()])),
        }
    }
    stages.into_iter().map(|(_, stage)| stage).collect()
}

/// Each workload that is failed, needs an operator or is degraded, with
/// the word `felixd ps` gives its state.
pub(crate) fn troubled(report: &Report) -> BTreeMap<String, &'static str> {
    report
        .workloads
        .iter()
        .filter_map(|w| {
            let word = match w.state.as_ref()? {
                State::Failed(_) => "failed",
                State::NeedsOperator(_) => "needs-operator",
                State::Degraded(_) => "degraded",
                _ => return None,
            };
            Some((w.id.clone(), word))
        })
        .collect()
}

/// The workloads troubled `after` a stage that were not, or not that way,
/// `before` the drain began.
pub(crate) fn worse(
    before: &BTreeMap<String, &'static str>,
    after: &BTreeMap<String, &'static str>,
) -> Vec<String> {
    after
        .iter()
        .filter(|(id, word)| before.get(*id) != Some(*word))
        .map(|(id, word)| format!("{id} is {word}"))
        .collect()
}

#[cfg(test)]
mod tests;
