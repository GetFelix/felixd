//! Revocations of a tenant's principals in Felix, as the node holding
//! admission's lease copies them to [`names::REVOCATIONS`] for admission to
//! read (#394, `docs/proposals/394-revoked-grants.md`).
//!
//! Felix records a revocation, a cutoff time for one principal or for every
//! principal of the tenant ([`ALL`]), whenever rights shrink. Each record
//! here is one row of Felix's feed with the grants and role assignments that
//! reached the principal when it was copied, so whatever admission decides
//! from it needs nothing but the record, and replays the same.

use std::collections::BTreeSet;

use serde::{Deserialize, Serialize};

use crate::DecodeError;
#[cfg(doc)]
use crate::names;

/// The record format.
pub const FORMAT: u32 = 1;

/// The principal of a revocation of every principal of the tenant, which
/// Felix records when a change reaches an IdP group, whose members it
/// cannot tell.
pub const ALL: &str = "*";

/// One Felix RBAC rule: `subject` may do `action` on `object`.
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
pub struct Grant {
    pub subject: String,
    pub object: String,
    pub action: String,
}

/// One Felix role assignment: `user` holds `role`'s grants.
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
pub struct Assignment {
    pub user: String,
    pub role: String,
}

/// One revocation as admission reads it.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Revocation {
    /// Its position in Felix's feed. The next copy starts after it.
    pub seq: u64,
    /// The principal, as a token's `sub` names it, or [`ALL`].
    pub principal: String,
    /// The cutoff, in seconds since the epoch: tokens issued at or before it
    /// are refused.
    pub revoked_at: i64,
    /// The grants that reached the principal when the row was copied: its
    /// own and its roles'. Every grant of the tenant for [`ALL`].
    pub grants: Vec<Grant>,
    /// The assignments by which they reached it.
    pub assignments: Vec<Assignment>,
    /// Which of [`Self::parts`] records of this revocation this is, from 1.
    pub part: u32,
    /// How many records the grants and assignments are split over: 1 unless
    /// they do not fit one, as a large tenant's may not for [`ALL`]. A reader
    /// decides once it has the last.
    pub parts: u32,
}

impl Revocation {
    /// The record for feed row `seq` revoking `principal` at `revoked_at`,
    /// with what of the tenant's `grants` and `assignments` reaches it.
    pub fn of(
        seq: u64,
        principal: &str,
        revoked_at: i64,
        grants: &[Grant],
        assignments: &[Assignment],
    ) -> Revocation {
        let (grants, assignments) = reaching(principal, grants, assignments);
        Revocation {
            seq,
            principal: principal.to_owned(),
            revoked_at,
            grants,
            assignments,
            part: 1,
            parts: 1,
        }
    }

    /// Whether the revocation is complete with this record.
    pub fn is_last(&self) -> bool {
        self.part == self.parts
    }

    /// This revocation as records of about `max` bytes at most, in order.
    pub fn split(self, max: usize) -> Vec<Revocation> {
        if self.encode().len() <= max {
            return vec![self];
        }
        let Revocation {
            seq,
            principal,
            revoked_at,
            grants,
            assignments,
            ..
        } = self;
        let empty = || Revocation {
            seq,
            principal: principal.clone(),
            revoked_at,
            grants: Vec::new(),
            assignments: Vec::new(),
            part: 1,
            parts: 1,
        };
        // What a record takes besides its rules, the part numbers' digits
        // included, and what each rule takes, its comma included.
        let base = empty().encode().len() + 20;
        let size = |json: serde_json::Result<String>| json.map_or(0, |json| json.len() + 1);
        let mut records = vec![empty()];
        let mut used = base;
        let mut room = |records: &mut Vec<Revocation>, bytes: usize| {
            if used + bytes > max && used > base {
                records.push(empty());
                used = base;
            }
            used += bytes;
        };
        for grant in grants {
            room(&mut records, size(serde_json::to_string(&grant)));
            if let Some(last) = records.last_mut() {
                last.grants.push(grant);
            }
        }
        for assignment in assignments {
            room(&mut records, size(serde_json::to_string(&assignment)));
            if let Some(last) = records.last_mut() {
                last.assignments.push(assignment);
            }
        }
        let parts = u32::try_from(records.len()).unwrap_or(u32::MAX);
        for (record, part) in records.iter_mut().zip(1..) {
            (record.part, record.parts) = (part, parts);
        }
        records
    }

    pub fn encode(&self) -> Vec<u8> {
        crate::codec::encode_json(FORMAT, self)
    }

    pub fn decode(bytes: &[u8]) -> Result<Revocation, DecodeError> {
        crate::codec::decode_json(FORMAT, bytes)
    }
}

/// The grants of `grants` that reach `principal`, its own and those of every
/// role it holds through `assignments`, roles of roles included, and the
/// assignments they reach it by, each sorted. Everything for [`ALL`].
pub fn reaching(
    principal: &str,
    grants: &[Grant],
    assignments: &[Assignment],
) -> (Vec<Grant>, Vec<Assignment>) {
    let mut grants = grants.to_vec();
    let mut assignments = assignments.to_vec();
    if principal != ALL {
        let mut subjects = BTreeSet::from([principal.to_owned()]);
        loop {
            let more: Vec<String> = assignments
                .iter()
                .filter(|a| subjects.contains(&a.user) && !subjects.contains(&a.role))
                .map(|a| a.role.clone())
                .collect();
            if more.is_empty() {
                break;
            }
            subjects.extend(more);
        }
        grants.retain(|g| subjects.contains(&g.subject));
        assignments.retain(|a| subjects.contains(&a.user));
    }
    grants.sort();
    grants.dedup();
    assignments.sort();
    assignments.dedup();
    (grants, assignments)
}

#[cfg(test)]
mod tests;
