//! A workload's names (#454): all it may touch, by the names its module uses.
//!
//! A module reads `in` and asks `model`. Which stream and which service those
//! are is in the spec, bound once when it was written, so one module serves
//! many workloads and no module can send a credential to another target than
//! the one it is bound with. The host looks a name up in the binding at every
//! input, a replay in the same one, and nothing is resolved while a workload
//! runs.
//!
//! Names are positioned in the input as settings are: a spec's `names` hold
//! from the first input and an upgrade's from its own
//! ([`crate::spec::WorkloadSpec::names_at`]).

use std::collections::{BTreeMap, BTreeSet};

use serde::{Deserialize, Serialize};

use crate::guest_settings::GuestSettings;
use crate::names::validate_id;
use crate::output::{InvalidRequest, validate_effect_kind, validate_request_target};

/// The most names a workload has.
pub const MAX_NAMES: usize = 64;
/// The most the names and their bindings take together, in bytes.
pub const MAX_NAMES_BYTES: usize = 32 << 10;
/// The longest path a binding says it was resolved from, in bytes.
pub const MAX_FROM_BYTES: usize = 255;
/// The longest path a request can give, since it and its target take no more.
const MAX_PATH_BYTES: usize = 255;

/// What an instance is given before anything else, and keeps for life.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Given {
    pub settings: GuestSettings,
    pub names: GuestNames,
}

impl From<GuestSettings> for Given {
    fn from(settings: GuestSettings) -> Given {
        Given {
            settings,
            names: GuestNames::default(),
        }
    }
}

/// Bindings by local name, in the order of the names. Always valid: at most
/// [`MAX_NAMES`], each name 1 to 64 characters of `a-z`, `0-9` and `-`, no
/// stream read under two names, each binding as [`Bound`] says, and
/// [`MAX_NAMES_BYTES`] together.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(
    try_from = "BTreeMap<String, Written>",
    into = "BTreeMap<String, Written>"
)]
pub struct GuestNames(BTreeMap<String, Binding>);

/// What a name is bound to.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Binding {
    pub to: Bound,
    /// The path a person or a tool resolved it from, for people. Nothing
    /// reads it back.
    pub from: Option<String>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Bound {
    /// An input stream.
    Read(String),
    /// Effects of one kind.
    Ask(Ask),
}

/// What a person is told a name does, such as `reads orders`.
impl std::fmt::Display for Bound {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let ask = match self {
            Bound::Read(stream) => return write!(f, "reads {stream}"),
            Bound::Ask(ask) => ask,
        };
        write!(f, "asks {}", ask.kind)?;
        if let Some(target) = &ask.target {
            write!(f, " on {target}")?;
        }
        if let Some(credential) = &ask.credential {
            write!(f, " with credential {credential}")?;
        }
        Ok(())
    }
}

/// The effect a name asks for: a kind, what it acts on and the credential it
/// uses, together, so none of them can be used with another.
#[derive(Clone, Debug, PartialEq, Eq, Hash, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Ask {
    /// A versioned interface such as `felixd:http/fetch@0.1.0`.
    pub kind: String,
    /// What it acts on. One that ends in `/` covers what lies below it, and a
    /// request's path says which; any other is exact.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub target: Option<String>,
    /// The name of a credential, never a secret.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub credential: Option<String>,
}

/// A binding as a spec writes it: one of `read` and `ask`, and `from`.
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Written {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    read: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    ask: Option<Ask>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    from: Option<String>,
}

/// What a request under a name comes to: what is written on the output
/// stream.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Resolved {
    pub kind: String,
    pub target: Option<String>,
    pub credential: Option<String>,
}

impl GuestNames {
    pub fn is_empty(&self) -> bool {
        self.0.is_empty()
    }

    pub fn len(&self) -> usize {
        self.0.len()
    }

    /// What `name` is bound to.
    pub fn get(&self, name: &str) -> Option<&Binding> {
        self.0.get(name)
    }

    /// Each name and its binding, by name.
    pub fn iter(&self) -> impl ExactSizeIterator<Item = (&str, &Binding)> {
        self.0
            .iter()
            .map(|(name, binding)| (name.as_str(), binding))
    }

    /// The streams it reads, in the order of their names.
    pub fn reads(&self) -> impl Iterator<Item = &str> {
        self.0.values().filter_map(|binding| match &binding.to {
            Bound::Read(stream) => Some(stream.as_str()),
            Bound::Ask(_) => None,
        })
    }

    /// The effects it may ask for.
    pub fn asks(&self) -> impl Iterator<Item = &Ask> {
        self.0.values().filter_map(|binding| match &binding.to {
            Bound::Read(_) => None,
            Bound::Ask(ask) => Some(ask),
        })
    }

    /// The name the workload reads `stream` under.
    pub fn reading(&self, stream: &str) -> Option<&str> {
        self.0.iter().find_map(|(name, binding)| {
            matches!(&binding.to, Bound::Read(read) if read == stream).then_some(name.as_str())
        })
    }

    /// The request for `name`, with `path` below its target. An error is a
    /// breach of the contract, the same at every node and in every replay.
    pub fn resolve(&self, name: &str, path: Option<&str>) -> Result<Resolved, NameError> {
        let ask = match self.0.get(name).map(|binding| &binding.to) {
            None => return Err(NameError::Unknown(shortened(name))),
            Some(Bound::Read(_)) => return Err(NameError::Reads(name.to_owned())),
            Some(Bound::Ask(ask)) => ask,
        };
        let target = match (&ask.target, path) {
            (Some(target), Some(path)) if target.ends_with('/') => {
                if !is_below(path) {
                    return Err(NameError::Path(name.to_owned(), shortened(path)));
                }
                let joined = format!("{target}{path}");
                if validate_request_target(&joined).is_err() {
                    return Err(NameError::Path(name.to_owned(), shortened(path)));
                }
                Some(joined)
            }
            (Some(target), None) if target.ends_with('/') => {
                return Err(NameError::NoPath(name.to_owned()));
            }
            (_, Some(path)) => return Err(NameError::Exact(name.to_owned(), shortened(path))),
            (target, None) => target.clone(),
        };
        Ok(Resolved {
            kind: ask.kind.clone(),
            target,
            credential: ask.credential.clone(),
        })
    }

    /// Whether some name comes to a request of `kind` on `target` with
    /// `credential`, for a holder that checks what a worker says a step asked
    /// for.
    pub fn allow(&self, kind: &str, target: Option<&str>, credential: Option<&str>) -> bool {
        self.asks().any(|ask| {
            let below = match (ask.target.as_deref(), target) {
                (Some(bound), Some(target)) if bound.ends_with('/') => {
                    target.strip_prefix(bound).is_some_and(is_below)
                }
                (bound, target) => bound == target,
            };
            below && ask.kind == kind && ask.credential.as_deref() == credential
        })
    }

    /// The kinds its asks are of.
    pub fn kinds(&self) -> BTreeSet<String> {
        self.asks().map(|ask| ask.kind.clone()).collect()
    }

    /// The credentials its asks use.
    pub fn credentials(&self) -> BTreeSet<String> {
        self.asks()
            .filter_map(|ask| ask.credential.clone())
            .collect()
    }
}

/// Whether `path` names something below a target: printable ASCII without
/// spaces, not from the root, and no segment that is empty, `.` or `..`,
/// written plainly or percent-encoded, however many times. A `\`, and an
/// encoded `/` or `\`, part segments too, since a server may take them for
/// one, and `..;x` is `..`, since some servers cut a segment at its `;`.
fn is_below(path: &str) -> bool {
    // A guest's path can be megabytes, and each pass below reads all of it.
    if path.len() > MAX_PATH_BYTES || !path.bytes().all(|b| b.is_ascii_graphic()) {
        return false;
    }
    let mut once = path.to_owned();
    while once.contains("%25") {
        once = once.replace("%25", "%");
    }
    let plain = once
        .replace("%2e", ".")
        .replace("%2E", ".")
        .replace("%2f", "/")
        .replace("%2F", "/")
        .replace("%5c", "/")
        .replace("%5C", "/")
        .replace("%3b", ";")
        .replace("%3B", ";")
        .replace('\\', "/");
    plain
        .split('/')
        .all(|segment| !matches!(segment.split(';').next(), None | Some("" | "." | "..")))
}

/// Whether a binding to `target` stays within `allowed`: it is the same
/// target, or `allowed` ends in `/` and it lies below, be it one thing or all
/// that lies below another.
pub fn within(allowed: &str, target: &str) -> bool {
    allowed == target
        || allowed.ends_with('/')
            && target
                .strip_prefix(allowed)
                .is_some_and(|rest| is_below(rest.strip_suffix('/').unwrap_or(rest)))
}

/// `text` for an error: what a guest wrote can be megabytes.
fn shortened(text: &str) -> String {
    const MOST: usize = 80;
    match text.char_indices().nth(MOST) {
        Some((at, _)) => format!("{}…", &text[..at]),
        None => text.to_owned(),
    }
}

/// Whether `target`, which ends in `/`, says what it covers: a scheme alone
/// or nothing at all would cover everything of its kind. So would `https:/`,
/// since a URL parser reads `https:/a.example` as `https://a.example`.
fn covers_something(target: &str) -> bool {
    let rest = target.split_once("://").map_or(target, |(_, rest)| rest);
    rest.strip_suffix('/')
        .is_some_and(|rest| is_below(rest) && !rest.ends_with(':'))
}

impl TryFrom<BTreeMap<String, Binding>> for GuestNames {
    type Error = InvalidNames;

    fn try_from(names: BTreeMap<String, Binding>) -> Result<Self, InvalidNames> {
        if names.len() > MAX_NAMES {
            return Err(InvalidNames::Count(names.len()));
        }
        let mut bytes = 0;
        let mut streams = BTreeSet::new();
        for (name, binding) in &names {
            if validate_id(name).is_err() {
                return Err(InvalidNames::Name(name.clone()));
            }
            bytes += name.len();
            match &binding.to {
                Bound::Read(stream) => {
                    if stream.is_empty() {
                        return Err(InvalidNames::NoStream(name.clone()));
                    }
                    if !streams.insert(stream.as_str()) {
                        return Err(InvalidNames::Twice(stream.clone()));
                    }
                    bytes += stream.len();
                }
                Bound::Ask(ask) => {
                    let invalid = |e| InvalidNames::Ask(name.clone(), e);
                    validate_effect_kind(&ask.kind).map_err(invalid)?;
                    if let Some(target) = &ask.target {
                        validate_request_target(target).map_err(invalid)?;
                        if target.ends_with('/') && !covers_something(target) {
                            return Err(InvalidNames::NoPlace(name.clone(), target.clone()));
                        }
                        bytes += target.len();
                    }
                    if let Some(credential) = &ask.credential {
                        validate_id(credential).map_err(|_| invalid(InvalidRequest::Credential))?;
                        bytes += credential.len();
                    }
                    bytes += ask.kind.len();
                }
            }
            if let Some(from) = &binding.from {
                let printable = from.bytes().all(|b| b.is_ascii_graphic());
                if !from.starts_with('/') || from.len() > MAX_FROM_BYTES || !printable {
                    return Err(InvalidNames::From(name.clone()));
                }
                bytes += from.len();
            }
        }
        if bytes > MAX_NAMES_BYTES {
            return Err(InvalidNames::Bytes(bytes));
        }
        Ok(GuestNames(names))
    }
}

impl TryFrom<BTreeMap<String, Written>> for GuestNames {
    type Error = InvalidNames;

    fn try_from(names: BTreeMap<String, Written>) -> Result<Self, InvalidNames> {
        names
            .into_iter()
            .map(|(name, written)| {
                let to = match (written.read, written.ask) {
                    (Some(stream), None) => Bound::Read(stream),
                    (None, Some(ask)) => Bound::Ask(ask),
                    _ => return Err(InvalidNames::Form(name)),
                };
                let from = written.from;
                Ok((name, Binding { to, from }))
            })
            .collect::<Result<BTreeMap<_, _>, _>>()?
            .try_into()
    }
}

impl From<GuestNames> for BTreeMap<String, Written> {
    fn from(names: GuestNames) -> Self {
        names
            .0
            .into_iter()
            .map(|(name, Binding { to, from })| {
                let (read, ask) = match to {
                    Bound::Read(stream) => (Some(stream), None),
                    Bound::Ask(ask) => (None, Some(ask)),
                };
                (name, Written { read, ask, from })
            })
            .collect()
    }
}

/// Why a step may not ask for what it did.
#[derive(Clone, Debug, PartialEq, Eq, thiserror::Error)]
pub enum NameError {
    #[error("it asks {0:?}, which is not one of the workload's names")]
    Unknown(String),
    #[error("it asks {0}, a stream the workload reads")]
    Reads(String),
    #[error("it asks {0} with the path {1:?}, and {0} is bound to one target")]
    Exact(String, String),
    #[error("it asks {0} without a path, and {0} is bound to all that lies below a target")]
    NoPath(String),
    #[error(
        "it asks {0} with the path {1:?}, which is not a path below its target: printable ASCII \
         without spaces, no empty, '.' or '..' segment, at most 255 bytes with the target"
    )]
    Path(String, String),
}

#[derive(Clone, Debug, PartialEq, Eq, thiserror::Error)]
pub enum InvalidNames {
    #[error("a workload has at most {MAX_NAMES} names, not {0}")]
    Count(usize),
    #[error("a name is 1 to 64 characters of a-z, 0-9 and '-', not {0:?}")]
    Name(String),
    #[error("name {0} is bound to one of `read` and `ask`")]
    Form(String),
    #[error("name {0} reads no stream")]
    NoStream(String),
    #[error("stream {0} is read under two names")]
    Twice(String),
    #[error("name {0}: {1}")]
    Ask(String, InvalidRequest),
    #[error(
        "name {0} is bound to all that lies below {1:?}, which says no one place: a scheme or '/' \
         alone, or a part that is empty, '.' or '..'"
    )]
    NoPlace(String, String),
    #[error("name {0}'s `from` is a path of at most {MAX_FROM_BYTES} bytes, such as /app/desk/in")]
    From(String),
    #[error("a workload's names take at most {MAX_NAMES_BYTES} bytes together, not {0}")]
    Bytes(usize),
}

#[cfg(test)]
mod tests;
