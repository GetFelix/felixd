//! The tenant's Felix rules as the node holding admission's lease copies them
//! to [`names::GRANTS`], so admission can decide what a requester may do from
//! the log alone (docs/proposals/typed-requests.md).
//!
//! A copy is the tenant's every grant and role assignment, sorted, written
//! again whenever they change. It is named by the hash of what it holds, and
//! split over records when it does not fit one, as a large tenant's may not.
//! A reader takes a copy once it has every part ([`Assembler`]).

use std::collections::BTreeSet;

use serde::{Deserialize, Serialize};

use crate::DecodeError;
#[cfg(doc)]
use crate::names;
use crate::revocations::{Assignment, Grant};

/// The record format.
pub const FORMAT: u32 = 1;

/// One record of a copy of the tenant's rules.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Rules {
    /// The tenant and namespace they were copied for, which a grant's
    /// object names (`stream:{tenant}/{namespace}/{name}`).
    pub tenant: String,
    pub namespace: String,
    /// The sha256 of the whole copy, hex, the same in each of its records.
    pub hash: String,
    pub grants: Vec<Grant>,
    pub assignments: Vec<Assignment>,
    /// Which of [`Self::parts`] records of the copy this is, from 1.
    pub part: u32,
    /// How many records the copy is split over.
    pub parts: u32,
}

impl Rules {
    /// One copy of `grants` and `assignments`, sorted and without repeats,
    /// so the same rules always hash the same.
    pub fn of(
        tenant: &str,
        namespace: &str,
        grants: &[Grant],
        assignments: &[Assignment],
    ) -> Rules {
        let grants: Vec<Grant> = grants
            .iter()
            .cloned()
            .collect::<BTreeSet<_>>()
            .into_iter()
            .collect();
        let assignments: Vec<Assignment> = assignments
            .iter()
            .cloned()
            .collect::<BTreeSet<_>>()
            .into_iter()
            .collect();
        let hash = crate::module::hash(
            &serde_json::to_vec(&(tenant, namespace, &grants, &assignments))
                .expect("rules are always valid JSON"),
        );
        Rules {
            tenant: tenant.to_owned(),
            namespace: namespace.to_owned(),
            hash,
            grants,
            assignments,
            part: 1,
            parts: 1,
        }
    }

    pub fn is_last(&self) -> bool {
        self.part == self.parts
    }

    /// This copy as records of at most `max` bytes each, as far as one rule
    /// allows: one record when it fits.
    pub fn split(self, max: usize) -> Vec<Rules> {
        if self.encode().len() <= max {
            return vec![self];
        }
        let Rules {
            tenant,
            namespace,
            hash,
            grants,
            assignments,
            ..
        } = self;
        let empty = || Rules {
            tenant: tenant.clone(),
            namespace: namespace.clone(),
            hash: hash.clone(),
            grants: Vec::new(),
            assignments: Vec::new(),
            part: 1,
            parts: 1,
        };
        // Room for the part numbers once they are known.
        let base = empty().encode().len() + 20;
        let size = |json: serde_json::Result<String>| json.map_or(0, |json| json.len() + 1);
        let mut records = vec![empty()];
        let mut used = base;
        let mut room = |records: &mut Vec<Rules>, bytes: usize| {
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

    pub fn decode(bytes: &[u8]) -> Result<Rules, DecodeError> {
        crate::codec::decode_json(FORMAT, bytes)
    }

    /// Whether `principal`, or a role it reaches through the assignments,
    /// may do `action` on `object`, as Felix decides it: the rule's object
    /// is a `keyMatch2` pattern ([`object_matches`]). A rule held by an IdP
    /// group (`group:...`) counts as held, since who is in the group cannot
    /// be told from here.
    pub fn allows(&self, principal: &str, action: &str, object: &str) -> bool {
        let mut subjects = BTreeSet::from([principal]);
        loop {
            let more: Vec<&str> = self
                .assignments
                .iter()
                .filter(|a| {
                    subjects.contains(a.user.as_str()) && !subjects.contains(a.role.as_str())
                })
                .map(|a| a.role.as_str())
                .collect();
            if more.is_empty() {
                break;
            }
            subjects.extend(more);
        }
        self.grants.iter().any(|g| {
            (subjects.contains(g.subject.as_str()) || g.subject.starts_with("group:"))
                && g.action == action
                && object_matches(object, &g.object)
        })
    }
}

/// Assembles copies from records read in order: a copy is whole once its
/// last part is read after every earlier one. A part out of order, or of
/// another copy, starts over, as a copier that stopped part way writes its
/// copy again whole.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct Assembler {
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    parts: Vec<Rules>,
}

impl Assembler {
    /// Takes the next record; the whole copy when it is the last part.
    pub fn push(&mut self, record: Rules) -> Option<Rules> {
        let follows = self
            .parts
            .last()
            .is_some_and(|last| last.hash == record.hash && last.part + 1 == record.part);
        if record.part == 1 {
            self.parts.clear();
        } else if !follows {
            self.parts.clear();
            return None;
        }
        let last = record.is_last();
        self.parts.push(record);
        if !last {
            return None;
        }
        let mut parts = std::mem::take(&mut self.parts).into_iter();
        let mut whole = parts.next()?;
        for part in parts {
            whole.grants.extend(part.grants);
            whole.assignments.extend(part.assignments);
        }
        (whole.part, whole.parts) = (1, 1);
        Some(whole)
    }
}

/// Whether `object` matches `pattern` as Casbin's `keyMatch2`, which Felix's
/// RBAC uses: the pattern is a regular expression in which `/*` stands for
/// `/` and anything after it and `:name` for one path segment, so a `.`
/// matches any character, a `*` repeats what is before it, and the whole
/// object must match. Other regular expression syntax is taken as written.
pub fn object_matches(object: &str, pattern: &str) -> bool {
    let tokens = tokens(pattern);
    matches(object.as_bytes(), &tokens)
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Token {
    /// One byte, as written.
    Byte(u8),
    /// `.`: any one byte.
    Any,
    /// `.*`: any run of bytes.
    AnyRun,
    /// `[^/]+`: one or more bytes, none a `/`.
    Segment,
    /// `x*`: any run of one byte.
    Repeat(u8),
}

fn tokens(pattern: &str) -> Vec<Token> {
    let bytes = pattern.as_bytes();
    let mut out = Vec::new();
    let mut i = 0;
    while i < bytes.len() {
        match bytes[i] {
            b'/' if bytes.get(i + 1) == Some(&b'*') => {
                out.push(Token::Byte(b'/'));
                out.push(Token::AnyRun);
                i += 2;
            }
            b':' if i + 1 < bytes.len() && bytes[i + 1] != b'/' => {
                out.push(Token::Segment);
                i += 1;
                while i < bytes.len() && bytes[i] != b'/' {
                    i += 1;
                }
            }
            b'.' if bytes.get(i + 1) == Some(&b'*') => {
                out.push(Token::AnyRun);
                i += 2;
            }
            b'.' => {
                out.push(Token::Any);
                i += 1;
            }
            byte if bytes.get(i + 1) == Some(&b'*') => {
                out.push(Token::Repeat(byte));
                i += 2;
            }
            byte => {
                out.push(Token::Byte(byte));
                i += 1;
            }
        }
    }
    out
}

fn matches(object: &[u8], tokens: &[Token]) -> bool {
    let Some((first, rest)) = tokens.split_first() else {
        return object.is_empty();
    };
    match first {
        Token::Byte(byte) => object.first() == Some(byte) && matches(&object[1..], rest),
        Token::Any => !object.is_empty() && matches(&object[1..], rest),
        Token::AnyRun => (0..=object.len()).any(|skip| matches(&object[skip..], rest)),
        Token::Repeat(byte) => {
            let run = object.iter().take_while(|b| *b == byte).count();
            (0..=run).any(|take| matches(&object[take..], rest))
        }
        Token::Segment => {
            let run = object.iter().take_while(|b| **b != b'/').count();
            (1..=run).any(|take| matches(&object[take..], rest))
        }
    }
}

#[cfg(test)]
mod tests;
