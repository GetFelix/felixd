//! How `felixd replay --what-if` prints the decisions a module would change.

use std::fmt::Write;

use felixd_core::replay::Start;
use felixd_core::whatif::{ChangeKind, Tally, WhatIf, show};
use serde_json::json;

/// A summary line, one line per label, then each changed input with its
/// decisions both ways, and the unanswered requests and withheld responses.
pub(crate) fn render(report: &WhatIf, module: Option<&str>) -> String {
    let mut out = String::new();
    let which = which(module);
    let span = format!("inputs {} below {}", report.from, report.end);
    let total = report.total();
    if report.changed.is_empty() {
        let _ = writeln!(
            out,
            "{which} over {span}: {} inputs, every decision as recorded",
            report.inputs
        );
    } else {
        let _ = writeln!(
            out,
            "{which} over {span}: {} inputs, {} with a changed decision; {}",
            report.inputs,
            report.changed.len(),
            counts(&total)
        );
        for (label, tally) in &report.tally {
            let _ = writeln!(out, "  {label}: {}", counts(tally));
        }
    }
    if let Some(asked) = report.asked_end {
        let _ = writeln!(
            out,
            "--to asked for inputs below {asked}, but the recorded decisions end at {}: nothing \
             past them was compared",
            report.end
        );
    }
    if !report.unanswered.is_empty() || !report.withheld.is_empty() {
        let _ = writeln!(
            out,
            "{} requests unanswered, {} recorded responses withheld; changed decisions after the \
             first are marked",
            report.unanswered.len(),
            report.withheld.len()
        );
    }
    for input in &report.changed {
        for change in &input.changes {
            let mut notes = vec![change.kind().as_str()];
            if change.unanswered {
                notes.push("unanswered");
            }
            if input.after_unanswered {
                notes.push("after an unanswered request");
            }
            let _ = writeln!(
                out,
                "input {} output {}: {}",
                input.input_offset,
                change.index,
                notes.join(", ")
            );
            if let Some(recorded) = &change.recorded {
                let _ = writeln!(out, "  recorded:  {}", show(recorded));
            }
            if let Some(candidate) = &change.candidate {
                let _ = writeln!(out, "  candidate: {}", show(candidate));
            }
        }
    }
    for withheld in &report.withheld {
        let _ = writeln!(
            out,
            "withheld the response at {} to the request of input {} output {}",
            withheld.merge_offset, withheld.request.input_offset, withheld.request.index
        );
    }
    out
}

/// The report as one JSON object, with the module and where it started.
pub(crate) fn json(report: &WhatIf, start: &Start, module: Option<&str>) -> String {
    let mut value = report.to_json();
    value["module"] = json!(module);
    value["started_from"] = json!(start.to_string());
    value.to_string()
}

fn which(module: Option<&str>) -> String {
    module.map_or_else(
        || "the workload's own module".to_owned(),
        |m| format!("module {m}"),
    )
}

fn counts(tally: &Tally) -> String {
    [
        (tally.changed, ChangeKind::Changed),
        (tally.added, ChangeKind::Added),
        (tally.removed, ChangeKind::Removed),
    ]
    .iter()
    .filter(|(n, _)| *n > 0)
    .map(|(n, kind)| format!("{n} {}", kind.as_str()))
    .collect::<Vec<_>>()
    .join(", ")
}

#[cfg(test)]
mod tests;
