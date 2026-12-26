//! The tenant's Felix rules as the node holding admission's lease copies them
//! to [`names::GRANTS`], so admission can decide what a requester may do from
//! the log alone (docs/proposals/typed-requests.md).
//!
//! A copy is the tenant's every grant and role assignment, sorted, written
//! again whenever they change. It is named by the hash of what it holds, and
//! split over records when it does not fit one, as a large tenant's may not.
//! A reader takes a copy once it has every part ([`Assembler`]).

use std::collections::{BTreeSet, HashMap, HashSet};
use std::hash::{BuildHasher, Hasher};

use serde::{Deserialize, Serialize};

use crate::DecodeError;
#[cfg(doc)]
use crate::names;
use crate::revocations::{Assignment, Grant};

/// The record format.
pub const FORMAT: u32 = 1;

/// The most bytes of one record of a copy or a revocation that a copier
/// hands admission. Admission reads each in one step, and reading JSON
/// inside a workload costs about a hundred units of fuel a byte, so a record
/// of this size takes a few million of a step's 50 million however large the
/// tenant. Larger tenants have more records, not larger ones.
pub const PART_BYTES: usize = 64 * 1024;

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
    /// Where the copy's last part landed on [`names::GRANTS`], the copier's
    /// ledger, set on the records it hands admission. Admission keeps a copy
    /// only from later in the ledger than the one it has, so a holder that
    /// read the rules, stalled and lost its lease can't put older rules
    /// back. Not part of [`Self::hash`].
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub at: Option<u64>,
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
            at: None,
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
            at,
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
            at,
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
    /// holds `action` on `object`, as Felix decides it: the rule's object is
    /// a `keyMatch2` pattern ([`object_matches`]). A rule held by an IdP
    /// group (`group:...`) does not count, since who is in the group can't
    /// be told from here: this is the question for granting something.
    pub fn holds(&self, principal: &str, action: &str, object: &str) -> bool {
        Index::of(self).holds(principal, action, object, false)
    }

    /// As [`Self::holds`], with every group's rules counted as held: the
    /// question for taking something away, where a grant that may still
    /// reach the principal through a group must not be read as gone.
    pub fn may_hold(&self, principal: &str, action: &str, object: &str) -> bool {
        Index::of(self).holds(principal, action, object, true)
    }
}

/// A copy's rules looked up by subject, built once for many questions: a
/// revocation of every principal asks of each workload's owner, and going
/// over every rule for each would cost a step's fuel on a large tenant.
/// Building it is a hash insert a rule, which inside a workload costs far
/// less than keeping them in order.
pub struct Index<'a> {
    grants: HashMap<&'a str, Vec<&'a Grant>, Fnv>,
    roles: HashMap<&'a str, Vec<&'a str>, Fnv>,
    groups: Vec<&'a Grant>,
    /// Only rules of this action are kept, when set.
    action: Option<&'a str>,
}

impl<'a> Index<'a> {
    pub fn of(rules: &'a Rules) -> Index<'a> {
        Index::build(&rules.grants, &rules.assignments, None)
    }

    pub fn from_parts(grants: &'a [Grant], assignments: &'a [Assignment]) -> Index<'a> {
        Index::build(grants, assignments, None)
    }

    /// An index of the rules of `action` only: the rest are passed over
    /// unread, and asking it of another action finds nothing.
    pub fn for_action(
        grants: &'a [Grant],
        assignments: &'a [Assignment],
        action: &'a str,
    ) -> Index<'a> {
        Index::build(grants, assignments, Some(action))
    }

    /// As [`Self::for_action`], for questions about `principals` only: rules
    /// that reach none of them, by name, role or group, are passed over
    /// unread, which on a large tenant is most of them.
    pub fn for_principals<'p>(
        grants: &'a [Grant],
        assignments: &'a [Assignment],
        action: &'a str,
        principals: impl IntoIterator<Item = &'p str>,
    ) -> Index<'a> {
        let mut reach: HashSet<&str, Fnv> = HashSet::default();
        let mut next: Vec<&str> = Vec::new();
        let mut roles: HashMap<&str, Vec<&str>, Fnv> = HashMap::default();
        for assignment in assignments {
            roles
                .entry(assignment.user.as_str())
                .or_default()
                .push(assignment.role.as_str());
        }
        for principal in principals {
            if reach.insert(principal)
                && let Some(found) = roles.get(principal)
            {
                next.extend(found.iter().copied());
            }
        }
        while let Some(role) = next.pop() {
            if reach.insert(role)
                && let Some(found) = roles.get(role)
            {
                next.extend(found.iter().copied());
            }
        }
        let mut index = Index::build(&[], assignments, Some(action));
        for grant in grants {
            if grant.action != action {
                continue;
            }
            let subject = grant.subject.as_str();
            if subject.starts_with("group:") {
                index.groups.push(grant);
            } else if !reach.contains(subject) {
                continue;
            }
            index.grants.entry(subject).or_default().push(grant);
        }
        index
    }

    /// Adds `grants` held by groups, as rules that may reach anyone.
    pub fn with_groups(mut self, grants: impl IntoIterator<Item = &'a Grant>) -> Index<'a> {
        for grant in grants {
            if grant.subject.starts_with("group:")
                && self.action.is_none_or(|action| grant.action == action)
            {
                self.groups.push(grant);
                self.grants
                    .entry(grant.subject.as_str())
                    .or_default()
                    .push(grant);
            }
        }
        self
    }

    /// The objects on which some group holds `action`.
    pub(crate) fn group_objects(&self, action: &str) -> impl Iterator<Item = &'a str> {
        let held = self
            .groups
            .iter()
            .filter(move |grant| grant.action == action);
        held.map(|grant| grant.object.as_str())
    }

    fn build(
        grants: &'a [Grant],
        assignments: &'a [Assignment],
        action: Option<&'a str>,
    ) -> Index<'a> {
        let mut index = Index {
            grants: HashMap::default(),
            roles: HashMap::default(),
            groups: Vec::new(),
            action,
        };
        for grant in grants {
            if action.is_some_and(|action| grant.action != action) {
                continue;
            }
            if grant.subject.starts_with("group:") {
                index.groups.push(grant);
            }
            index
                .grants
                .entry(grant.subject.as_str())
                .or_default()
                .push(grant);
        }
        for assignment in assignments {
            index
                .roles
                .entry(assignment.user.as_str())
                .or_default()
                .push(assignment.role.as_str());
        }
        index
    }

    /// The objects of the `action` rules that reach `principal`, its own
    /// and its roles', and every group's with `groups`.
    pub fn objects(&self, principal: &'a str, action: &str, groups: bool) -> Vec<&'a str> {
        if self.action.is_some_and(|only| only != action) {
            return Vec::new();
        }
        let mut seen = vec![principal];
        let mut next = vec![principal];
        while let Some(subject) = next.pop() {
            for role in self.roles.get(subject).into_iter().flatten() {
                if !seen.contains(role) {
                    seen.push(role);
                    next.push(role);
                }
            }
        }
        let own = seen
            .iter()
            .flat_map(|subject| self.grants.get(subject).into_iter().flatten());
        let group = self.groups.iter().filter(|_| groups);
        own.chain(group)
            .filter(|grant| grant.action == action)
            .map(|grant| grant.object.as_str())
            .collect()
    }

    pub fn holds(&self, principal: &'a str, action: &str, object: &str, groups: bool) -> bool {
        self.objects(principal, action, groups)
            .iter()
            .any(|pattern| object_matches(object, pattern))
    }
}

/// FNV-1a, for [`Index`]: no keys come from anyone who could pick them to
/// collide, only the tenant's own rules, and inside a workload it costs a
/// fraction of the standard hasher.
#[derive(Clone, Copy, Default)]
pub struct Fnv;

impl BuildHasher for Fnv {
    type Hasher = FnvHasher;

    fn build_hasher(&self) -> FnvHasher {
        FnvHasher(0xcbf2_9ce4_8422_2325)
    }
}

pub struct FnvHasher(u64);

impl Hasher for FnvHasher {
    fn finish(&self) -> u64 {
        self.0
    }

    fn write(&mut self, bytes: &[u8]) {
        for byte in bytes {
            self.0 ^= u64::from(*byte);
            self.0 = self.0.wrapping_mul(0x0100_0000_01b3);
        }
    }
}

/// How many copies an [`Assembler`] puts together at once. Two copiers
/// whose records interleave are each assembled; past this many the oldest
/// copy still arriving is dropped.
pub const ASSEMBLING: usize = 4;

/// Assembles copies from records read in order: a copy, named by its hash
/// and where it landed on the ledger, is whole once its last part is read
/// after every earlier one of the same copy. Records of other copies may come
/// between, as when two holders hand admission one each. A part out of order
/// starts that copy over, as a copier that stopped part way writes its copy
/// again whole.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct Assembler {
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    copies: Vec<Vec<Rules>>,
}

impl Assembler {
    /// Takes the next record; the whole copy when it is the last part.
    pub fn push(&mut self, record: Rules) -> Option<Rules> {
        let same = |copy: &Vec<Rules>| {
            copy.first()
                .is_some_and(|first| first.hash == record.hash && first.at == record.at)
        };
        let had = self.copies.iter().position(same);
        let mut parts = match had {
            Some(at) => self.copies.remove(at),
            None => Vec::new(),
        };
        if record.part == 1 {
            parts.clear();
        } else if parts.last().is_none_or(|last| last.part + 1 != record.part) {
            return None;
        }
        let last = record.is_last();
        parts.push(record);
        if !last {
            self.copies.push(parts);
            if self.copies.len() > ASSEMBLING {
                self.copies.remove(0);
            }
            return None;
        }
        let mut parts = parts.into_iter();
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
    matches(object.as_bytes(), pattern.as_bytes())
}

/// A pattern that many objects are held against. What it says as written, up to
/// a tenant (`stream:t` is `stream` and a segment) and after it, is read
/// once, and tells most objects apart without the rest.
#[derive(Clone, Copy, Debug)]
pub(crate) struct Pattern<'a> {
    head: &'a [u8],
    /// After the segment that follows `head`, if one does.
    then: Option<&'a [u8]>,
    rest: &'a [u8],
}

impl<'a> Pattern<'a> {
    pub(crate) fn of(pattern: &'a str) -> Pattern<'a> {
        let written = |pattern: &'a [u8]| {
            let mut rest = pattern;
            while let Some((Token::Byte(_), after)) = next_token(rest) {
                rest = after;
            }
            (&pattern[..pattern.len() - rest.len()], rest)
        };
        let (head, rest) = written(pattern.as_bytes());
        let (then, rest) = match next_token(rest) {
            Some((Token::Segment, after)) => {
                let (then, rest) = written(after);
                (Some(then), rest)
            }
            _ => (None, rest),
        };
        Pattern { head, then, rest }
    }

    /// As [`object_matches`] says.
    pub(crate) fn matches(&self, object: &str) -> bool {
        let Some(mut object) = object.as_bytes().strip_prefix(self.head) else {
            return false;
        };
        if let Some(then) = self.then {
            // What follows a segment starts with a `/`, or nothing does.
            let segment = object.iter().take_while(|b| **b != b'/').count();
            match object[segment..].strip_prefix(then) {
                Some(after) if segment > 0 => object = after,
                _ => return false,
            }
        }
        matches(object, self.rest)
    }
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
    /// `/*`: a `/` and any run of bytes after it.
    SlashRun,
}

/// The first token of `pattern` and the rest of the pattern after it, read
/// as it is matched, so no list of tokens is built for each question.
fn next_token(pattern: &[u8]) -> Option<(Token, &[u8])> {
    let first = *pattern.first()?;
    let second = pattern.get(1).copied();
    Some(match first {
        b'/' if second == Some(b'*') => (Token::SlashRun, &pattern[2..]),
        b':' if second.is_some_and(|b| b != b'/') => {
            let end = pattern
                .iter()
                .position(|b| *b == b'/')
                .unwrap_or(pattern.len());
            (Token::Segment, &pattern[end..])
        }
        b'.' if second == Some(b'*') => (Token::AnyRun, &pattern[2..]),
        b'.' => (Token::Any, &pattern[1..]),
        byte if second == Some(b'*') => (Token::Repeat(byte), &pattern[2..]),
        byte => (Token::Byte(byte), &pattern[1..]),
    })
}

fn matches(object: &[u8], pattern: &[u8]) -> bool {
    let Some((first, rest)) = next_token(pattern) else {
        return object.is_empty();
    };
    match first {
        Token::Byte(byte) => object.first() == Some(&byte) && matches(&object[1..], rest),
        Token::Any => !object.is_empty() && matches(&object[1..], rest),
        Token::AnyRun => (0..=object.len()).any(|skip| matches(&object[skip..], rest)),
        Token::SlashRun => {
            object.first() == Some(&b'/')
                && (1..=object.len()).any(|skip| matches(&object[skip..], rest))
        }
        Token::Repeat(byte) => {
            let run = object.iter().take_while(|b| **b == byte).count();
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
