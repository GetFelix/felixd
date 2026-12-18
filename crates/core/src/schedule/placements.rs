//! Where the scheduler's records place each workload, and what a different
//! sequence of records would move (#103). `felixd replay --placements` folds
//! the recorded assignments and the ones a candidate scheduler module gives
//! for the same inputs, and compares where each leaves every workload.

use std::collections::BTreeMap;

use super::{Change, Record};

/// The node each workload is placed on, folded from scheduler records in
/// order: a single workload's assignment or return, a group's record, and a
/// table that replaces everything before it.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Placements {
    table: BTreeMap<String, String>,
    groups: BTreeMap<String, BTreeMap<String, String>>,
}

impl Placements {
    pub fn fold(&mut self, record: &Record) {
        match &record.change {
            Change::Assign {
                workload,
                node: Some(node),
            }
            | Change::Return { workload, node } => {
                self.table.insert(workload.clone(), node.clone());
            }
            Change::Assign {
                workload,
                node: None,
            } => {
                self.table.remove(workload);
            }
            Change::Group { group, members } if members.is_empty() => {
                self.groups.remove(group);
            }
            Change::Group { group, members } => {
                self.groups.insert(group.clone(), members.clone());
            }
            Change::Table {
                assignments,
                groups,
                ..
            } => {
                self.table = assignments.clone();
                self.groups = groups.clone();
            }
            Change::Progress | Change::Relisted { .. } => {}
        }
    }

    /// The node of every placed workload. A group's record places its
    /// members, ahead of any single assignment of the same workload.
    pub fn placed(&self) -> BTreeMap<String, String> {
        let mut placed = self.table.clone();
        for members in self.groups.values() {
            placed.extend(members.iter().map(|(w, n)| (w.clone(), n.clone())));
        }
        placed
    }
}

/// A workload placed differently in two [`Placements`]: on another node, or
/// on a node in one and on none in the other.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Moved {
    pub workload: String,
    pub from: Option<String>,
    pub to: Option<String>,
}

/// Every workload `after` places differently from `before`, by id.
pub fn moved(before: &Placements, after: &Placements) -> Vec<Moved> {
    let (before, after) = (before.placed(), after.placed());
    let mut ids: Vec<&String> = before.keys().chain(after.keys()).collect();
    ids.sort();
    ids.dedup();
    ids.into_iter()
        .filter_map(|id| {
            let (from, to) = (before.get(id), after.get(id));
            (from != to).then(|| Moved {
                workload: id.clone(),
                from: from.cloned(),
                to: to.cloned(),
            })
        })
        .collect()
}

/// How many workloads each node holds in `placements`, by node.
pub fn per_node(placements: &Placements) -> BTreeMap<String, usize> {
    let mut counts = BTreeMap::new();
    for node in placements.placed().into_values() {
        *counts.entry(node).or_default() += 1;
    }
    counts
}

#[cfg(test)]
mod tests;
