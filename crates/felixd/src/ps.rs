//! How `felixd ps` prints its report.

use std::fmt::Write;

use felixd_agent::ps::{AssignmentLag, HeldAt, Node, PlacedBy, Reading, Report};
use felixd_core::node::{Claims, NodeInfo};
use felixd_core::placement::Authority;
use felixd_core::spec::LEVELLED;
use felixd_core::status::State;
use felixd_core::{labels, node};

/// The report as two tables, workloads then nodes, each followed by the
/// details that do not fit in a column. While a scheduler runs, the
/// workloads table has an ASSIGNED column: the node the scheduler assigned
/// and the offset of that assignment on its output stream, and a PLACED
/// column: who placed the holder's claim. HELD_AT is the claim's epoch and
/// the assignment it acted on, and ASSIGN_LAG how many scheduler records that
/// assignment is behind the one in force (0 when current), or `trimmed` when
/// the scheduler's output no longer holds it. The nodes table shows
/// the CORES and MEMORY each node found it may use, `-` where it does not
/// say, and while a scheduler runs it has ASSIGNMENT: the offset of the
/// newest assignment naming the node, READ_TO: the next scheduler offset its latest fact says it has not read,
/// and READING: whether it has read that assignment, by its facts. A workload
/// pinned to a determinism ABI says so below the table, and whether any node
/// that is up implements it, and one that binds an effect kind no node that
/// is up performs names the kind. One whose memory cap is more than every
/// node that is up may use says so, and one the operator labelled names its
/// labels. A workload says so when no node that is up claims it, as when
/// every one claims system workloads only, and a node that does not claim
/// all has `(system)` or `(labelled)` after its id. Nodes up on
/// one machine are named below the nodes table.
pub(crate) fn render(report: &Report) -> String {
    let mut out = String::new();
    let mut header = row(&[
        "WORKLOAD", "STATE", "HOLDER", "EPOCH", "OUTPUTS", "INPUT", "NEXT", "TAIL", "LAG",
    ]);
    // Columns before the input ones, which continuation lines leave blank.
    let mut leading = 5;
    if report.scheduled {
        header.insert(3, "ASSIGNED".to_owned());
        header.insert(4, "PLACED".to_owned());
        leading += 2;
        header.push("HELD_AT".to_owned());
        header.push("ASSIGN_LAG".to_owned());
    }
    let mut rows = vec![header];
    let mut details = Vec::new();
    let mut trimmed = false;
    for w in &report.workloads {
        let holder = match &w.holder {
            Some(lease) if w.holder_draining => format!("{} (draining)", lease.owner),
            Some(lease) => lease.owner.clone(),
            None => "-".to_owned(),
        };
        let epoch = match (&w.holder, w.last_epoch) {
            (Some(lease), _) if lease.epoch > 0 => lease.epoch.to_string(),
            (None, Some(epoch)) => format!("({epoch})"),
            _ => "-".to_owned(),
        };
        // A claim whose placement record could not be read, as opposed to
        // a workload nothing holds.
        let claimed = w.holder.as_ref().is_some_and(|l| l.epoch > 0);
        let mut lines = w.inputs.iter().chain(&w.steps).map(|p| {
            [
                p.stream.clone(),
                p.next.to_string(),
                p.tail.to_string(),
                p.lag().to_string(),
            ]
        });
        let first = lines
            .next()
            .unwrap_or_else(|| ["-".into(), "-".into(), "-".into(), "-".into()]);
        let mut cells = vec![
            w.id.clone(),
            state_word(w.state.as_ref()).to_owned(),
            holder,
            epoch,
            w.outputs.to_string(),
        ];
        if report.scheduled {
            let assigned = match &w.assigned {
                Some(placed) => format!("{}@{}", placed.node, placed.offset),
                None => "-".to_owned(),
            };
            cells.insert(3, assigned);
            cells.insert(4, placed_word(w.placed.as_ref(), claimed));
        }
        cells.extend(first);
        if report.scheduled {
            cells.push(held_word(w.held_at.as_ref(), claimed));
            let lag = w
                .held_at
                .and_then(|h| h.assignment_lag(w.assigned.as_ref()));
            trimmed |= lag == Some(AssignmentLag::Trimmed);
            cells.push(lag.map_or("-".to_owned(), |l| match l {
                AssignmentLag::Behind(n) => n.to_string(),
                AssignmentLag::Ahead => "ahead".to_owned(),
                AssignmentLag::OtherEpoch => "epoch".to_owned(),
                AssignmentLag::Trimmed => "trimmed".to_owned(),
            }));
        }
        rows.push(cells);
        for more in lines {
            let mut cells = vec![String::new(); leading];
            cells.extend(more);
            rows.push(cells);
        }
        if let Some(state @ (State::Failed(_) | State::NeedsOperator(_) | State::Degraded(_))) =
            &w.state
        {
            details.push(format!("{}: {state}", w.id));
        }
        if let Some(divergence) = &w.divergence {
            details.push(format!("{}: {divergence}", w.id));
        }
        if let Some((claim, in_force)) = w.stale_spec() {
            details.push(format!(
                "{}: running a stale spec: the claim names spec record {claim}, {in_force} is in force",
                w.id
            ));
        }
        if let Some(abi) = &w.abi {
            // A node up with another ABI never claims it.
            let served = report.nodes.iter().any(|n| {
                n.up && n
                    .info
                    .as_ref()
                    .is_some_and(|info| info.abi.as_ref() == Some(abi))
            });
            details.push(if served {
                format!("{}: pinned to determinism ABI {abi}", w.id)
            } else {
                format!(
                    "{}: pinned to determinism ABI {abi}, which no node that is up implements",
                    w.id
                )
            });
        }
        // A node up whose executor lacks a kind never claims it (#71).
        let unserved: Vec<&str> = w
            .bound
            .iter()
            .filter(|kind| {
                !report.nodes.iter().any(|n| {
                    n.up && n
                        .info
                        .as_ref()
                        .is_some_and(|info| info.serves.contains(*kind))
                })
            })
            .map(String::as_str)
            .collect();
        if !unserved.is_empty() {
            details.push(format!(
                "{}: binds effect kind {}, which no node that is up performs",
                w.id,
                unserved.join(", ")
            ));
        }
        details.extend(w.names.iter().map(|(name, binding)| {
            let from = binding.from.as_ref();
            let from = from.map_or(String::new(), |path| format!(" (from {path})"));
            format!("{}: {name} {}{from}", w.id, binding.to)
        }));
        if !w.on.is_empty() {
            // A node up without one of the labels never claims it (#100).
            let placed = report.nodes.iter().any(|n| {
                n.up && n
                    .info
                    .as_ref()
                    .is_some_and(|info| labels::matches(&info.labels, &w.on))
            });
            let on = labels::show(&w.on);
            details.push(if placed {
                format!("{}: placed on nodes labelled {on}", w.id)
            } else {
                format!(
                    "{}: placed on nodes labelled {on}, which no node that is up has",
                    w.id
                )
            });
        }
        // The operator's own labels, which place nothing (#101).
        if !w.labels.is_empty() {
            details.push(format!("{}: labelled {}", w.id, labels::show(&w.labels)));
        }
        // Only the owner or an operator may change it through admission (#380).
        if let Some(owner) = &w.owner {
            details.push(format!("{}: owned by {owner}", w.id));
        }
        // Its `felixd run` settles that in a moment, unless it died first.
        if w.changing {
            details.push(format!(
                "{}: waits on a change at its next input and steps nothing new. If that lasts, \
                 the felixd run that asked is gone: run it again, or felixd run \
                 --withdraw-upgrade",
                w.id
            ));
        }
        // A node up whose build reads a lower level never claims it (#65).
        if w.reads > 0
            && !report
                .nodes
                .iter()
                .any(|n| n.up && n.info.as_ref().is_some_and(|info| info.reads >= w.reads))
        {
            details.push(format!(
                "{}: its spec needs record level {}, which no node that is up reads",
                w.id, w.reads
            ));
        }
        if let Some(cap) = w.max_memory {
            // The scheduler gives it no node it would not fit in, and a node
            // that says no memory is limited by count alone (#100).
            let fits = report.nodes.iter().any(|n| {
                n.up && n
                    .info
                    .as_ref()
                    .is_some_and(|info| info.resources.memory_bytes.is_none_or(|may| cap <= may))
            });
            if !fits && report.nodes.iter().any(|n| n.up) {
                details.push(format!(
                    "{}: caps its memory at {}, more than any node that is up may use",
                    w.id,
                    memory(cap)
                ));
            }
        }
        if let Some(due) = w.alarm {
            details.push(format!("{}: alarm due at {}", w.id, crate::rfc3339(due)));
        }
        if let Some(unread) = &w.unread {
            details.push(format!("{}: could not read: {unread}", w.id));
        }
        // A node up that claims system workloads only never claims a user
        // workload (#395), nor one that claims what is placed on its labels
        // a workload placed elsewhere (ninelives#348).
        let up: Vec<&NodeInfo> = report
            .nodes
            .iter()
            .filter(|n| n.up)
            .filter_map(|n| n.info.as_ref())
            .collect();
        let refused = !up.is_empty()
            && up
                .iter()
                .all(|info| !info.claims.takes(&w.id, Some(&w.on), &info.labels));
        if refused && up.iter().all(|info| info.claims == Claims::System) {
            details.push(format!(
                "{}: a user workload, and every node that is up claims system workloads only",
                w.id
            ));
        } else if refused {
            details.push(format!(
                "{}: every node that is up claims system workloads only or only workloads placed on all its labels",
                w.id
            ));
        }
    }
    table(&mut out, &rows);
    for line in details {
        let _ = writeln!(out, "{line}");
    }
    if trimmed {
        let _ = writeln!(
            out,
            "trimmed: the assignment the claim acted on is below the oldest record \
             wl.scheduler.out still holds"
        );
    }

    if !report.groups.is_empty() {
        let _ = writeln!(out);
        let mut rows = vec![row(&["GROUP", "STATUS", "MEMBERS"])];
        for g in &report.groups {
            let members: Vec<String> = g
                .members
                .iter()
                .map(|(m, holder)| format!("{m}@{}", holder.as_deref().unwrap_or("-")))
                .collect();
            rows.push(vec![
                g.name.clone(),
                g.status.name().to_owned(),
                members.join(" "),
            ]);
        }
        table(&mut out, &rows);
    }
    let _ = writeln!(out);
    let mut header = row(&[
        "NODE", "UP", "LEASES", "MAX", "CORES", "MEMORY", "VERSION", "DRAINING",
    ]);
    if report.scheduled {
        header.extend(row(&["ASSIGNMENT", "READ_TO", "READING"]));
    }
    let mut rows = vec![header];
    let mut pending = false;
    for n in &report.nodes {
        let (up, max, version) = match (&n.info, n.up) {
            (Some(info), _) => ("yes", info.max_workloads.to_string(), info.version.clone()),
            // An entry this build cannot read, from a newer one.
            (None, true) => ("yes", "?".to_owned(), "?".to_owned()),
            (None, false) => ("no", "-".to_owned(), "-".to_owned()),
        };
        let draining = match (n.draining, n.acknowledged()) {
            (true, true) => "yes",
            (true, false) if n.up => {
                pending = true;
                "pending"
            }
            (true, false) => "yes",
            (false, _) => "no",
        };
        let resources = n
            .info
            .as_ref()
            .map(|info| info.resources.clone())
            .unwrap_or_default();
        // A node that claims system workloads only, or what is placed on its
        // labels, says so by its id (#395, ninelives#348).
        let id = match &n.info {
            Some(info) if !info.claims.is_all() => format!("{} ({})", n.id, info.claims.name()),
            _ => n.id.clone(),
        };
        let mut cells = vec![
            id,
            up.to_owned(),
            n.leases.to_string(),
            max,
            resources
                .cores
                .map_or_else(|| "-".to_owned(), |c| c.to_string()),
            resources
                .memory_bytes
                .map_or_else(|| "-".to_owned(), memory),
            version,
            draining.to_owned(),
        ];
        if report.scheduled {
            cells.extend(reading_cells(n));
        }
        rows.push(cells);
    }
    table(&mut out, &rows);
    let waiting = report
        .workloads
        .iter()
        .any(|w| w.state == Some(State::Waiting));
    let takers = report.nodes.iter().any(|n| n.up && !n.draining);
    if waiting && !takers {
        let _ = writeln!(
            out,
            "no node is up and not draining: waiting workloads wait until one is"
        );
    }
    // Agents on one machine fail together (#82).
    let up = report
        .nodes
        .iter()
        .filter(|n| n.up)
        .filter_map(|n| Some((n.id.as_str(), n.info.as_ref()?)));
    for ids in node::sharing_a_machine(up) {
        let _ = writeln!(
            out,
            "{} run on one machine, so they are one failure domain",
            ids.join(", ")
        );
    }
    let readings: Vec<Reading> = if report.scheduled {
        report.nodes.iter().map(Node::reading).collect()
    } else {
        Vec::new()
    };
    if readings.contains(&Reading::Lagging) {
        let _ = writeln!(
            out,
            "lagging: a fact the node appended at least a second after its newest assignment \
             landed says it has not read that assignment"
        );
    }
    if readings.contains(&Reading::NotYetReported) {
        let _ = writeln!(
            out,
            "not-yet-reported: no fact from the node since a second after its newest assignment \
             landed; one comes within its facts interval or at its next claim or release"
        );
    }
    if pending {
        let _ = writeln!(
            out,
            "pending: the node has not said it read its drain mark; a node of an older build, \
             or one without read on the drains cache, never does"
        );
    }
    // A spec that needs a newer level is refused while such a node is up
    // (#65).
    for n in &report.nodes {
        if let Some(info) = n.info.as_ref().filter(|i| n.up && i.reads < node::READS) {
            let fields: Vec<&str> = LEVELLED
                .iter()
                .filter(|(level, _)| *level > info.reads)
                .map(|(_, field)| *field)
                .collect();
            if fields.is_empty() {
                // Its level adds no spec field, only records a holder writes
                // once every node reads them.
                let _ = writeln!(
                    out,
                    "{}: reads records up to level {}, below this build's {}: no spec is refused, \
                     but records of the newer levels are not written while it is up",
                    n.id,
                    info.reads,
                    node::READS
                );
                continue;
            }
            let _ = writeln!(
                out,
                "{}: reads records up to level {}, below this build's {}: a spec with {} is \
                 refused until it is upgraded",
                n.id,
                info.reads,
                node::READS,
                either(&fields)
            );
        }
    }
    out
}

/// The ASSIGNMENT, READ_TO and READING cells of node `n`: `-` for no
/// assignment or no fact, `?` for a fact that does not report `assignments`.
fn reading_cells(n: &Node) -> [String; 3] {
    let assignment = n
        .newest_assignment
        .map_or("-".to_owned(), |a| a.offset.to_string());
    let read_to = match &n.reported {
        Some(reported) => reported
            .assignments
            .map_or("?".to_owned(), |a| a.to_string()),
        None => "-".to_owned(),
    };
    [assignment, read_to, n.reading().name().to_owned()]
}

/// `assigned@<offset>`, `first-claim:<reason>`, `unknown` for a claim with
/// no placement record, `newer-build` for an authority this build does not
/// know, `?` when the record could not be read, or `-` when nothing holds the
/// workload.
fn placed_word(placed: Option<&PlacedBy>, claimed: bool) -> String {
    match placed {
        Some(PlacedBy::Recorded(Authority::Assigned { assignment, .. })) => {
            format!("assigned@{assignment}")
        }
        Some(PlacedBy::Recorded(Authority::FirstClaim { reason })) => {
            format!("first-claim:{}", reason.name())
        }
        Some(PlacedBy::Recorded(Authority::Unknown)) => "newer-build".to_owned(),
        Some(PlacedBy::Unknown) => "unknown".to_owned(),
        None if claimed => "?".to_owned(),
        None => "-".to_owned(),
    }
}

/// `<epoch>` for a claim, `<epoch>@<assignment>` when an assignment placed
/// it, `?` when the placement record could not be read, `-` when nothing
/// holds the workload.
fn held_word(held: Option<&HeldAt>, claimed: bool) -> String {
    match held {
        Some(HeldAt {
            epoch,
            assignment: Some(a),
            ..
        }) => format!("{epoch}@{a}"),
        Some(HeldAt { epoch, .. }) => epoch.to_string(),
        None if claimed => "?".to_owned(),
        None => "-".to_owned(),
    }
}

fn state_word(state: Option<&State>) -> &'static str {
    match state {
        None => "unreadable",
        Some(State::Stopped) => "stopped",
        Some(State::Removed) => "removed",
        Some(State::Failed(_)) => "failed",
        Some(State::NeedsOperator(_)) => "needs-operator",
        Some(State::Degraded(_)) => "degraded",
        Some(State::Running) => "running",
        Some(State::Claiming) => "claiming",
        Some(State::Waiting) => "waiting",
    }
}

/// Memory as `ps` prints it: whole MiB below a GiB, else GiB to one place.
fn memory(bytes: u64) -> String {
    const MIB: u64 = 1 << 20;
    const GIB: u64 = 1 << 30;
    if bytes < GIB {
        format!("{}MiB", bytes / MIB)
    } else {
        format!("{:.1}GiB", bytes as f64 / GIB as f64)
    }
}

fn row(cells: &[&str]) -> Vec<String> {
    cells.iter().map(|&c| c.to_owned()).collect()
}

/// Writes `rows` with each column as wide as its widest cell.
fn table(out: &mut String, rows: &[Vec<String>]) {
    let columns = rows.iter().map(Vec::len).max().unwrap_or(0);
    let widths: Vec<usize> = (0..columns)
        .map(|c| {
            rows.iter()
                .filter_map(|r| r.get(c))
                .map(|cell| cell.chars().count())
                .max()
                .unwrap_or(0)
        })
        .collect();
    for r in rows {
        let mut line = String::new();
        for (cell, width) in r.iter().zip(&widths) {
            let _ = write!(line, "{cell:width$}  ");
        }
        let _ = writeln!(out, "{}", line.trim_end());
    }
}

#[cfg(test)]
mod tests;

/// `a, b or c`.
fn either(items: &[&str]) -> String {
    match items {
        [] => String::new(),
        [one] => (*one).to_owned(),
        [rest @ .., last] => format!("{} or {last}", rest.join(", ")),
    }
}

/// The report as JSON (`felixd ps --json`). Optional fields such as a
/// pending alarm deadline (#456) are omitted when unset.
pub(crate) fn json(report: &Report) -> String {
    use serde_json::{Map, Value, json};

    let workloads: Vec<Value> = report
        .workloads
        .iter()
        .map(|w| {
            let mut obj = Map::new();
            obj.insert("id".into(), json!(w.id));
            obj.insert("state".into(), json!(state_word(w.state.as_ref())));
            if let Some(lease) = &w.holder {
                obj.insert("holder".into(), json!(lease.owner));
                obj.insert("holder_draining".into(), json!(w.holder_draining));
                if lease.epoch > 0 {
                    obj.insert("epoch".into(), json!(lease.epoch));
                }
            }
            obj.insert("outputs".into(), json!(w.outputs));
            if let Some(record) = w.spec_record {
                obj.insert("spec_record".into(), json!(record));
            }
            if let Some(owner) = &w.owner {
                obj.insert("owner".into(), json!(owner));
            }
            if let Some(due) = w.alarm {
                obj.insert("alarm_due_micros".into(), json!(due));
                obj.insert("alarm_due".into(), json!(crate::rfc3339(due)));
            }
            let inputs: Vec<Value> = w
                .inputs
                .iter()
                .map(|p| {
                    json!({
                        "stream": p.stream,
                        "next": p.next,
                        "tail": p.tail,
                        "lag": p.lag(),
                    })
                })
                .collect();
            obj.insert("inputs".into(), Value::Array(inputs));
            if let Some(steps) = &w.steps {
                obj.insert(
                    "steps".into(),
                    json!({
                        "stream": steps.stream,
                        "next": steps.next,
                        "tail": steps.tail,
                        "lag": steps.lag(),
                    }),
                );
            }
            if let Some(unread) = &w.unread {
                obj.insert("unread".into(), json!(unread));
            }
            Value::Object(obj)
        })
        .collect();
    let nodes: Vec<Value> = report
        .nodes
        .iter()
        .map(|n| {
            let mut obj = Map::new();
            obj.insert("id".into(), json!(n.id));
            obj.insert("up".into(), json!(n.up));
            obj.insert("leases".into(), json!(n.leases));
            obj.insert("draining".into(), json!(n.draining));
            if let Some(info) = &n.info {
                obj.insert("max_workloads".into(), json!(info.max_workloads));
                obj.insert("version".into(), json!(info.version));
                obj.insert("reads".into(), json!(info.reads));
            }
            Value::Object(obj)
        })
        .collect();
    let mut root = Map::new();
    root.insert("scheduled".into(), json!(report.scheduled));
    root.insert("workloads".into(), Value::Array(workloads));
    root.insert("nodes".into(), Value::Array(nodes));
    if !report.groups.is_empty() {
        let groups: Vec<Value> = report
            .groups
            .iter()
            .map(|g| {
                json!({
                    "name": g.name,
                    "status": g.status.name(),
                    "members": g.members.iter().map(|(m, h)| json!({"id": m, "holder": h})).collect::<Vec<_>>(),
                })
            })
            .collect();
        root.insert("groups".into(), Value::Array(groups));
    }
    Value::Object(root).to_string()
}
