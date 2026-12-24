//! `felixd replay --what-if`: which decisions another module makes otherwise
//! over recorded inputs, decoded, and how its effect requests are answered
//! without an executor.
//!
//! A replay never calls an executor, so effects are record-only. A recorded
//! response answers one request, and the module steps it only when it asked
//! that same request (kind, credential, body and held) at the same input and
//! index. Otherwise the response is withheld, and a request the stream does
//! not record is left unanswered. Nothing here invents an outcome. Changed
//! decisions on inputs after the first unanswered request or withheld
//! response are marked, since the module may be acting on answers the history
//! cannot supply.

use std::collections::{BTreeMap, BTreeSet};
use std::ops::Range;

use serde_json::{Value, json};

use crate::check::Produced;
use crate::codec::DecodeError;
use crate::output::{self, OutputHeader};
use crate::replay::digest;
use crate::response::Response;

/// The decisions an output stream records: every output, rejection and
/// request, by header, with its bytes.
#[derive(Debug, Default)]
pub struct Decisions {
    by_header: BTreeMap<OutputHeader, Produced>,
}

impl Decisions {
    /// Reads the output stream's records, in stream order with their
    /// offsets, keeping decisions of inputs in `inputs`. The first record for
    /// a header counts, as for a diff. Records that are not decisions (claims,
    /// failures, divergences and the like) are passed over, and so is a
    /// divergence record this build cannot read.
    pub fn read<'a>(
        records: impl IntoIterator<Item = (u64, &'a [u8])>,
        inputs: Range<u64>,
    ) -> Result<Decisions, DecodeError> {
        let mut decisions = Decisions::default();
        for (_, record) in records {
            if output::divergence_spec_of(record).is_some() && output::decode(record).is_err() {
                continue;
            }
            let decoded = output::decode(record)?;
            let Some(produced) = Produced::of(&decoded) else {
                continue;
            };
            let written = decoded.written().expect("an output or a rejection");
            if inputs.contains(&written.header.input_offset) {
                decisions
                    .by_header
                    .entry(written.header)
                    .or_insert(produced);
            }
        }
        Ok(decisions)
    }

    /// Builds the decisions from `(header, decision)` pairs, for tests and
    /// callers that already decoded them.
    pub fn from_pairs(pairs: impl IntoIterator<Item = (OutputHeader, Produced)>) -> Decisions {
        Decisions {
            by_header: pairs.into_iter().collect(),
        }
    }

    /// The input after the last one with a recorded decision. The workload
    /// may not have reached later inputs, so a what-if stops there.
    pub fn end(&self) -> u64 {
        self.by_header
            .keys()
            .next_back()
            .map_or(0, |h| h.input_offset + 1)
    }

    /// The decisions recorded for the input at `input_offset`, by index.
    pub fn at(&self, input_offset: u64) -> impl Iterator<Item = (u32, &Produced)> {
        let from = OutputHeader {
            input_offset,
            index: 0,
        };
        let to = OutputHeader {
            input_offset,
            index: u32::MAX,
        };
        self.by_header.range(from..=to).map(|(h, p)| (h.index, p))
    }

    fn get(&self, header: &OutputHeader) -> Option<&Produced> {
        self.by_header.get(header)
    }
}

/// One decision that differs: recorded only (removed), the module's only
/// (added), or both and different (changed).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Change {
    pub index: u32,
    pub recorded: Option<Produced>,
    pub candidate: Option<Produced>,
    /// The module's decision here is a request the stream does not record,
    /// so nothing answers it.
    pub unanswered: bool,
}

/// What kind of difference a [`Change`] is.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub enum ChangeKind {
    Changed,
    Added,
    Removed,
}

impl ChangeKind {
    pub fn as_str(self) -> &'static str {
        match self {
            ChangeKind::Changed => "changed",
            ChangeKind::Added => "added",
            ChangeKind::Removed => "removed",
        }
    }
}

impl Change {
    pub fn kind(&self) -> ChangeKind {
        match (&self.recorded, &self.candidate) {
            (Some(_), Some(_)) => ChangeKind::Changed,
            (None, _) => ChangeKind::Added,
            (Some(_), None) => ChangeKind::Removed,
        }
    }

    /// What the change is counted under: the output's name, `rejection` or
    /// `request <kind>`, of the recorded decision when there is one.
    pub fn label(&self) -> String {
        let decision = self
            .recorded
            .as_ref()
            .or(self.candidate.as_ref())
            .expect("a change has a side");
        label(decision)
    }
}

/// The name a decision is counted under.
pub fn label(decision: &Produced) -> String {
    match decision {
        Produced::Output { name, .. } => name.clone(),
        Produced::Rejection { .. } => "rejection".to_owned(),
        Produced::Request { kind, .. } => format!("request {kind}"),
    }
}

/// An input whose decisions differ.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ChangedInput {
    pub input_offset: u64,
    /// The input comes after an unanswered request or a withheld response,
    /// so the module may be deciding on answers the history cannot supply.
    pub after_unanswered: bool,
    pub changes: Vec<Change>,
}

/// How many decisions of one label changed, were added and were removed.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct Tally {
    pub changed: u64,
    pub added: u64,
    pub removed: u64,
}

impl Tally {
    fn count(&mut self, kind: ChangeKind) {
        match kind {
            ChangeKind::Changed => self.changed += 1,
            ChangeKind::Added => self.added += 1,
            ChangeKind::Removed => self.removed += 1,
        }
    }

    pub fn total(&self) -> u64 {
        self.changed + self.added + self.removed
    }
}

/// A recorded response the module did not step, at `merge_offset` on the
/// step stream, for the request at `request`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Withheld {
    pub merge_offset: u64,
    pub request: OutputHeader,
}

/// What a what-if found.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct WhatIf {
    /// Decisions of inputs in `from..end` were compared.
    pub from: u64,
    pub end: u64,
    /// How many inputs in the range were compared, withheld responses
    /// included.
    pub inputs: u64,
    pub changed: Vec<ChangedInput>,
    /// By [`Change::label`].
    pub tally: BTreeMap<String, Tally>,
    /// The module's requests the stream does not record, by header, from
    /// `from` on.
    pub unanswered: Vec<OutputHeader>,
    /// Recorded responses the module did not step, from `from` on.
    pub withheld: Vec<Withheld>,
    /// The end `--to` asked for, when the recorded decisions end before it
    /// and the comparison stops at `end` instead: past the last recorded
    /// output there is nothing to compare a new decision with.
    pub asked_end: Option<u64>,
}

impl WhatIf {
    /// Every label's counts added up.
    pub fn total(&self) -> Tally {
        self.tally.values().fold(Tally::default(), |mut t, x| {
            t.changed += x.changed;
            t.added += x.added;
            t.removed += x.removed;
            t
        })
    }
}

/// The decisions at one input that differ, lined up by index.
pub fn compare<'a>(
    recorded: impl IntoIterator<Item = (u32, &'a Produced)>,
    candidate: &[Produced],
) -> Vec<Change> {
    let recorded: BTreeMap<u32, &Produced> = recorded.into_iter().collect();
    let mut indexes: BTreeSet<u32> = recorded.keys().copied().collect();
    indexes.extend((0..candidate.len()).filter_map(|i| u32::try_from(i).ok()));
    indexes
        .into_iter()
        .filter_map(|index| {
            let was = recorded.get(&index).copied();
            let now = candidate.get(index as usize);
            (was != now).then(|| Change {
                index,
                recorded: was.cloned(),
                candidate: now.cloned(),
                unanswered: false,
            })
        })
        .collect()
}

/// Follows a module through a what-if replay: decides which recorded
/// responses it steps, and gathers what differs.
#[derive(Debug)]
pub struct Tracker<'a> {
    recorded: &'a Decisions,
    from: u64,
    /// Requests asked before this input are the recorded module's, from the
    /// snapshot the module restored, so their responses are its own.
    own_before: u64,
    /// The module's requests, by header.
    asked: BTreeMap<OutputHeader, Produced>,
    /// The first step at which an answer was missing: an unanswered request
    /// or a withheld response.
    first_gap: Option<u64>,
    report: WhatIf,
}

impl<'a> Tracker<'a> {
    /// A tracker that compares decisions of inputs from `from` on against
    /// `recorded`. The module restored the state after input `own_before - 1`,
    /// or starts from the initial state when `own_before` is 0.
    pub fn new(recorded: &'a Decisions, from: u64, own_before: u64) -> Self {
        Tracker {
            recorded,
            from,
            own_before,
            asked: BTreeMap::new(),
            first_gap: None,
            report: WhatIf {
                from,
                ..WhatIf::default()
            },
        }
    }

    /// Whether the module steps `response`, at `merge_offset` on its step
    /// stream: only when it asked the request the response answers, as
    /// recorded. A withheld response's recorded decisions count as removed.
    pub fn admit(&mut self, merge_offset: u64, response: &Response) -> bool {
        let header = response.request.header;
        if header.input_offset < self.own_before {
            return true;
        }
        let recorded = self.recorded.get(&header);
        if recorded.is_some() && recorded == self.asked.get(&header) {
            return true;
        }
        let after_unanswered = self.after_gap(merge_offset);
        self.first_gap.get_or_insert(merge_offset);
        if merge_offset >= self.from {
            self.report.withheld.push(Withheld {
                merge_offset,
                request: header,
            });
        }
        self.record(merge_offset, &[], &BTreeSet::new(), after_unanswered);
        false
    }

    /// Takes the decisions the module made for the input at `input_offset`.
    pub fn stepped(&mut self, input_offset: u64, outputs: &[Produced]) {
        let mut unanswered = BTreeSet::new();
        for (index, produced) in outputs.iter().enumerate() {
            let Ok(index) = u32::try_from(index) else {
                continue;
            };
            if !matches!(produced, Produced::Request { .. }) {
                continue;
            }
            let header = OutputHeader {
                input_offset,
                index,
            };
            if self.recorded.get(&header) != Some(produced) {
                unanswered.insert(index);
                if input_offset >= self.from {
                    self.report.unanswered.push(header);
                }
            }
            self.asked.insert(header, produced.clone());
        }
        // A gap on this very input does not mark it: its decisions were made
        // before any answer went missing.
        let after_unanswered = self.after_gap(input_offset);
        if !unanswered.is_empty() {
            self.first_gap.get_or_insert(input_offset);
        }
        self.record(input_offset, outputs, &unanswered, after_unanswered);
    }

    fn after_gap(&self, at: u64) -> bool {
        self.first_gap.is_some_and(|gap| gap < at)
    }

    fn record(
        &mut self,
        input_offset: u64,
        outputs: &[Produced],
        unanswered: &BTreeSet<u32>,
        after_unanswered: bool,
    ) {
        if input_offset < self.from {
            return;
        }
        self.report.inputs += 1;
        let mut changes = compare(self.recorded.at(input_offset), outputs);
        if changes.is_empty() {
            return;
        }
        for change in &mut changes {
            change.unanswered = unanswered.contains(&change.index);
            self.report
                .tally
                .entry(change.label())
                .or_default()
                .count(change.kind());
        }
        self.report.changed.push(ChangedInput {
            input_offset,
            after_unanswered,
            changes,
        });
    }

    /// The report, for inputs below `end`.
    pub fn finish(mut self, end: u64) -> WhatIf {
        self.report.end = end;
        self.report
    }
}

/// At most this many characters of a decision's bytes are shown as text.
pub const TEXT_CHARS: usize = 120;
/// Bytes that are not text show this many in hex.
pub const HEX_BYTES: usize = 16;

/// `bytes` for a person: quoted UTF-8 up to [`TEXT_CHARS`] characters, or
/// the first [`HEX_BYTES`] in hex and the length.
pub fn show_bytes(bytes: &[u8]) -> String {
    if bytes.is_empty() {
        return "empty".to_owned();
    }
    match std::str::from_utf8(bytes) {
        Ok(text)
            if !text
                .chars()
                .any(|c| c.is_control() && c != '\n' && c != '\t') =>
        {
            let shown: String = text.chars().take(TEXT_CHARS).collect();
            let more = if shown.len() < text.len() { "..." } else { "" };
            format!("{shown:?}{more}")
        }
        _ => {
            let head: String = bytes
                .iter()
                .take(HEX_BYTES)
                .map(|b| format!("{b:02x}"))
                .collect();
            let more = if bytes.len() > HEX_BYTES { "..." } else { "" };
            format!("{head}{more} ({} bytes)", bytes.len())
        }
    }
}

/// A decision for a person, on one line.
pub fn show(decision: &Produced) -> String {
    match decision {
        Produced::Output { name, key, payload } => {
            let key = match key {
                Some(key) => format!(", key {}", hex(key)),
                None => String::new(),
            };
            format!("{name}{key}, {}", show_bytes(payload))
        }
        Produced::Rejection { code, detail } => {
            format!("rejection {code}, {}", show_bytes(detail))
        }
        Produced::Request {
            kind,
            credential,
            body,
            held,
            target,
            key,
        } => {
            let held = if *held { "held " } else { "" };
            let credential = match credential {
                Some(c) => format!("credential {c}"),
                None => "no credential".to_owned(),
            };
            let target = target
                .as_ref()
                .map_or(String::new(), |t| format!(", target {t}"));
            let key = key.as_ref().map_or(String::new(), |k| format!(", key {k}"));
            format!(
                "{held}request {kind}, {credential}{target}{key}, body {}",
                show_bytes(body)
            )
        }
    }
}

fn hex(bytes: &[u8]) -> String {
    bytes.iter().map(|b| format!("{b:02x}")).collect()
}

/// A decision as JSON: its kind, address, bytes as shown and sha256.
pub fn decision_json(decision: &Produced) -> Value {
    match decision {
        Produced::Output { name, key, payload } => json!({
            "type": "output",
            "name": name,
            "key": key.as_deref().map(hex),
            "payload": show_bytes(payload),
            "sha256": digest(payload),
            "bytes": payload.len(),
        }),
        Produced::Rejection { code, detail } => json!({
            "type": "rejection",
            "code": code,
            "detail": show_bytes(detail),
            "sha256": digest(detail),
            "bytes": detail.len(),
        }),
        Produced::Request {
            kind,
            credential,
            body,
            held,
            target,
            key,
        } => json!({
            "type": "request",
            "kind": kind,
            "credential": credential,
            "held": held,
            "target": target,
            "key": key,
            "body": show_bytes(body),
            "sha256": digest(body),
            "bytes": body.len(),
        }),
    }
}

impl WhatIf {
    /// The whole report as one JSON object.
    pub fn to_json(&self) -> Value {
        let total = self.total();
        let tally: serde_json::Map<String, Value> = self
            .tally
            .iter()
            .map(|(label, t)| {
                (
                    label.clone(),
                    json!({"changed": t.changed, "added": t.added, "removed": t.removed}),
                )
            })
            .collect();
        let header = |h: &OutputHeader| json!({"input": h.input_offset, "index": h.index});
        json!({
            "from": self.from,
            "end": self.end,
            "asked_end": self.asked_end,
            "inputs": self.inputs,
            "changed_inputs": self.changed.len(),
            "changed": total.changed,
            "added": total.added,
            "removed": total.removed,
            "by_label": tally,
            "unanswered": self.unanswered.iter().map(header).collect::<Vec<_>>(),
            "withheld": self.withheld.iter().map(|w| json!({
                "merge_offset": w.merge_offset,
                "request": header(&w.request),
            })).collect::<Vec<_>>(),
            "changes": self.changed.iter().map(|c| json!({
                "input": c.input_offset,
                "after_unanswered": c.after_unanswered,
                "decisions": c.changes.iter().map(|d| json!({
                    "index": d.index,
                    "change": d.kind().as_str(),
                    "unanswered": d.unanswered,
                    "label": d.label(),
                    "recorded": d.recorded.as_ref().map(decision_json),
                    "candidate": d.candidate.as_ref().map(decision_json),
                })).collect::<Vec<_>>(),
            })).collect::<Vec<_>>(),
        })
    }
}

#[cfg(test)]
mod tests;
