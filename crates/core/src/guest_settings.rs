//! A workload's settings: the names and values its spec gives its module, so
//! one module serves many workloads that differ in a limit or a field name.
//!
//! They decide what the module makes of an input, so like the module they are
//! positioned in the input: a spec's `settings` hold from the first input and
//! an upgrade's from its own ([`crate::spec::WorkloadSpec::settings_at`]).
//! The host hands them to the guest once, on a fresh instance, before it
//! restores a snapshot or steps an input (contract 0.5). They are in the spec
//! record, which everyone who may read `sys.specs` can read, so they never
//! hold a secret.

use std::collections::BTreeMap;

use serde::{Deserialize, Serialize};

use crate::names::validate_id;

/// The most settings a workload has.
pub const MAX_SETTINGS: usize = 64;
/// The longest value, in bytes.
pub const MAX_VALUE_BYTES: usize = 4 << 10;
/// The most the names and values take together, in bytes.
pub const MAX_SETTINGS_BYTES: usize = 32 << 10;

/// Settings by name, in the order of their names. Always valid: at most
/// [`MAX_SETTINGS`], each name 1 to 64 characters of `a-z`, `0-9` and `-`,
/// each value at most [`MAX_VALUE_BYTES`] of UTF-8, and
/// [`MAX_SETTINGS_BYTES`] together.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(
    try_from = "BTreeMap<String, String>",
    into = "BTreeMap<String, String>"
)]
pub struct GuestSettings(BTreeMap<String, String>);

impl GuestSettings {
    pub fn is_empty(&self) -> bool {
        self.0.is_empty()
    }

    pub fn len(&self) -> usize {
        self.0.len()
    }

    /// The value of the setting `name`.
    pub fn get(&self, name: &str) -> Option<&str> {
        self.0.get(name).map(String::as_str)
    }

    /// Each name and value, by name.
    pub fn iter(&self) -> impl ExactSizeIterator<Item = (&str, &str)> {
        self.0.iter().map(|(k, v)| (k.as_str(), v.as_str()))
    }

    /// These settings after `change`. A name to unset that is not there is
    /// an error, since it is most likely misspelled.
    pub fn changed(&self, change: &Change) -> Result<GuestSettings, InvalidSettings> {
        let mut next = self.0.clone();
        for name in &change.unset {
            if next.remove(name).is_none() {
                return Err(InvalidSettings::Absent(name.clone()));
            }
        }
        next.extend(change.set.0.clone());
        next.try_into()
    }
}

/// What a command asks of a workload's settings, each setting it does not
/// name kept.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Change {
    pub set: GuestSettings,
    /// Names to drop, so the module's own default holds again.
    pub unset: Vec<String>,
}

impl Change {
    /// Whether it changes nothing.
    pub fn is_empty(&self) -> bool {
        self.set.is_empty() && self.unset.is_empty()
    }
}

impl TryFrom<BTreeMap<String, String>> for GuestSettings {
    type Error = InvalidSettings;

    fn try_from(settings: BTreeMap<String, String>) -> Result<Self, InvalidSettings> {
        if settings.len() > MAX_SETTINGS {
            return Err(InvalidSettings::Count(settings.len()));
        }
        let mut bytes = 0;
        for (name, value) in &settings {
            if validate_id(name).is_err() {
                return Err(InvalidSettings::Name(name.clone()));
            }
            if value.len() > MAX_VALUE_BYTES {
                return Err(InvalidSettings::Value(name.clone(), value.len()));
            }
            bytes += name.len() + value.len();
        }
        if bytes > MAX_SETTINGS_BYTES {
            return Err(InvalidSettings::Bytes(bytes));
        }
        Ok(GuestSettings(settings))
    }
}

impl From<GuestSettings> for BTreeMap<String, String> {
    fn from(settings: GuestSettings) -> Self {
        settings.0
    }
}

/// Parses `name=value`, as `felixd run --set` takes a setting. The value is
/// everything after the first `=` and may be empty.
pub fn parse(setting: &str) -> Result<(String, String), InvalidSettings> {
    let (name, value) = setting
        .split_once('=')
        .ok_or_else(|| InvalidSettings::Form(setting.to_owned()))?;
    let one = BTreeMap::from([(name.to_owned(), value.to_owned())]);
    GuestSettings::try_from(one)?;
    Ok((name.to_owned(), value.to_owned()))
}

#[derive(Clone, Debug, PartialEq, Eq, thiserror::Error)]
pub enum InvalidSettings {
    #[error("a setting is name=value, not {0:?}")]
    Form(String),
    #[error("a workload has at most {MAX_SETTINGS} settings, not {0}")]
    Count(usize),
    #[error("a setting's name is 1 to 64 characters of a-z, 0-9 and '-', not {0:?}")]
    Name(String),
    #[error("setting {0}'s value is at most {MAX_VALUE_BYTES} bytes, not {1}")]
    Value(String, usize),
    #[error("a workload's settings take at most {MAX_SETTINGS_BYTES} bytes together, not {0}")]
    Bytes(usize),
    #[error("setting {0} is not set, so it cannot be unset")]
    Absent(String),
}

#[cfg(test)]
mod tests;
