//! Node labels (#100): facts an operator gives a node, such as its failure
//! domain, and the labels a workload's spec asks of the node that runs it.
//!
//! A node says its labels in its facts and its `nodes` entry. A spec's `on`
//! lists labels; only a node with every one of them, each with the same
//! value, claims the workload, and the scheduler assigns it only to such a
//! node. A node also has [`ARCH`], its instruction set, which it sets itself.

use std::collections::BTreeMap;

/// The label every node sets itself: its instruction set, as Rust names it
/// (`x86_64`, `aarch64`). An operator cannot set it.
pub const ARCH: &str = "arch";
/// The most labels a node or a spec has, [`ARCH`] included.
pub const MAX_LABELS: usize = 16;
/// The longest label key or value.
pub const MAX_LABEL_LEN: usize = 63;

/// Labels by key.
pub type Labels = BTreeMap<String, String>;

/// Whether a node labelled `labels` has every label of `wanted`.
pub fn matches(labels: &Labels, wanted: &Labels) -> bool {
    wanted.iter().all(|(k, v)| labels.get(k) == Some(v))
}

/// The labels of this build's node: `given` and its [`ARCH`].
pub fn of_node(given: &Labels) -> Labels {
    let mut labels = given.clone();
    labels.insert(ARCH.to_owned(), std::env::consts::ARCH.to_owned());
    labels
}

/// The labels for a person to read: each `key=value`, comma separated.
pub fn show(labels: &Labels) -> String {
    labels
        .iter()
        .map(|(k, v)| format!("{k}={v}"))
        .collect::<Vec<_>>()
        .join(", ")
}

/// Parses `key=value`, as `felixd agent --label` and `felixd run --on` take
/// a label.
pub fn parse(label: &str) -> Result<(String, String), InvalidLabel> {
    let (key, value) = label
        .split_once('=')
        .ok_or_else(|| InvalidLabel::Form(label.to_owned()))?;
    validate(key, value)?;
    Ok((key.to_owned(), value.to_owned()))
}

/// Checks one label: a key of 1 to [`MAX_LABEL_LEN`] bytes of `a-z`, `0-9`,
/// `-`, `.` and `/`, starting and ending with a letter or digit, and a value
/// of 1 to [`MAX_LABEL_LEN`] bytes of letters, digits, `-`, `.` and `_`.
pub fn validate(key: &str, value: &str) -> Result<(), InvalidLabel> {
    let edge = |b: Option<&u8>| b.is_some_and(|b| b.is_ascii_lowercase() || b.is_ascii_digit());
    let key_ok = !key.is_empty()
        && key.len() <= MAX_LABEL_LEN
        && edge(key.as_bytes().first())
        && edge(key.as_bytes().last())
        && key
            .bytes()
            .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b"-./".contains(&b));
    if !key_ok {
        return Err(InvalidLabel::Key(key.to_owned()));
    }
    let value_ok = !value.is_empty()
        && value.len() <= MAX_LABEL_LEN
        && value
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || b"-._".contains(&b));
    if !value_ok {
        return Err(InvalidLabel::Value(key.to_owned(), value.to_owned()));
    }
    Ok(())
}

/// Checks a set of labels: each one, and at most [`MAX_LABELS`].
pub fn validate_all(labels: &Labels) -> Result<(), InvalidLabel> {
    if labels.len() > MAX_LABELS {
        return Err(InvalidLabel::Count(labels.len()));
    }
    labels.iter().try_for_each(|(k, v)| validate(k, v))
}

/// Checks the labels an operator gives a node: valid, and leaving room for
/// [`ARCH`], which only the node sets.
pub fn validate_given(labels: &Labels) -> Result<(), InvalidLabel> {
    if labels.contains_key(ARCH) {
        return Err(InvalidLabel::Reserved);
    }
    validate_all(&of_node(labels))
}

#[derive(Debug, PartialEq, Eq, thiserror::Error)]
pub enum InvalidLabel {
    #[error("a label is key=value, not {0:?}")]
    Form(String),
    #[error(
        "a label key is 1 to {MAX_LABEL_LEN} bytes of a-z, 0-9, '-', '.' and '/', starting and \
         ending with a letter or digit, not {0:?}"
    )]
    Key(String),
    #[error(
        "the value of label {0} is 1 to {MAX_LABEL_LEN} bytes of letters, digits, '-', '.' and \
         '_', not {1:?}"
    )]
    Value(String, String),
    #[error("a node or a spec has at most {MAX_LABELS} labels, not {0}")]
    Count(usize),
    #[error("the label {ARCH} is the node's instruction set, which it sets itself")]
    Reserved,
}

#[cfg(test)]
mod tests;
