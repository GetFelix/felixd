//! Requests with answers (#457): a call to a workload, the answer that
//! belongs to it, and where a caller finds that answer.
//!
//! A call is a head and a body in the form the web calls use
//! ([`crate::web`]): a 4-byte big-endian length, that many bytes of JSON
//! ([`Call`]), and the body's bytes. An answer is an output under the
//! reserved name [`ANSWER`] whose key is [`answer_key`], with a head
//! ([`Answer`]) and the body in the same form. A workload whose spec has
//! `answers` ([`Answers`]) has its holder fold those outputs into cache
//! `views`, each kept for `keep_s`, so a caller reads one key
//! ([`crate::views::entry_key`] with [`ANSWER`]).
//!
//! The caller is who the platform says sent the call, never a field the
//! sender fills in: the publisher Felix recorded, or the workload whose
//! request it copies.

use serde::{Deserialize, Serialize};

pub mod copies;

/// The version of a call's head this build writes.
pub const VERSION: u8 = 1;

/// The output name of answers. A spec that takes calls can't name it as its
/// view.
pub const ANSWER: &str = "answer";

/// The longest call id, in bytes.
pub const MAX_ID: usize = 64;
/// The longest `what`, in bytes.
pub const MAX_WHAT: usize = 256;
/// The longest `key`, in bytes.
pub const MAX_KEY: usize = 512;
/// The longest an answer is kept, in seconds: a day.
pub const MAX_KEEP_S: u32 = 86_400;

/// What a call asks, besides its body.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Call {
    /// [`VERSION`].
    pub call: u8,
    /// New for each thing the caller wants done, the same when it asks
    /// again: 1 to [`MAX_ID`] printable ASCII characters.
    pub id: String,
    /// The interface and the function, such as `receipts:desk/file@1`, for
    /// the workload to read.
    pub what: String,
    /// Which of the workload's things the call is about.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub key: Option<String>,
    /// The latest time the call may still be taken up, in microseconds
    /// since the Unix epoch.
    pub by: u64,
    /// Who a gateway checked, believed only from a publisher the workload's
    /// settings name as a gateway.
    #[serde(default, rename = "as", skip_serializing_if = "Option::is_none")]
    pub on_behalf: Option<String>,
    /// Those of that person's groups the gateway passes on, believed as `as`
    /// is.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub as_groups: Option<Vec<String>>,
    /// What a gateway for the web was sent, believed as `as` is.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub web: Option<Web>,
}

/// What a browser sent a gateway for the web, as it passes it on.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Web {
    pub method: String,
    pub path: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub query: Option<String>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub headers: Vec<(String, String)>,
}

/// What came of a call.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "outcome", rename_all = "snake_case", deny_unknown_fields)]
pub enum Answer {
    /// The body is the result.
    Answered,
    /// Nothing was done.
    Refused { code: u32, detail: String },
    /// It arrived after `by`, and nothing was done.
    Expired,
    /// It was taken up, and it may or may not have happened: the workload's
    /// own request on the way came back `unknown`. `detail` says what was
    /// lost. A caller that wants it done after all sends a new `id`.
    Unknown { detail: String },
}

/// The codes a workload refuses a call with that every workload shares.
pub mod refused {
    /// The same id came with other contents.
    pub const ID_REUSED: u32 = 1;
    /// `by` is further off than the workload keeps answers.
    pub const BY_TOO_FAR: u32 = 2;
    /// The call is not a head and a body as [`super`] says.
    pub const MALFORMED: u32 = 3;
}

/// What a spec says of the calls its workload takes.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Answers {
    /// How long an answer is kept in the cache, 1 to [`MAX_KEEP_S`] seconds.
    pub keep_s: u32,
}

impl Answers {
    pub fn validate(&self) -> Result<(), InvalidCall> {
        if (1..=MAX_KEEP_S).contains(&self.keep_s) {
            Ok(())
        } else {
            Err(InvalidCall::Keep(self.keep_s))
        }
    }

    /// The time to live of an answer in the cache, in milliseconds.
    pub fn ttl_ms(&self) -> u64 {
        u64::from(self.keep_s) * 1000
    }
}

#[derive(Clone, Debug, PartialEq, Eq, thiserror::Error)]
pub enum InvalidCall {
    #[error("{0}")]
    Form(String),
    #[error("a call is version {VERSION}, not {0}")]
    Version(u8),
    #[error("a call's id is 1 to {MAX_ID} printable ASCII characters")]
    Id,
    #[error("a call's what is 1 to {MAX_WHAT} printable ASCII characters")]
    What,
    #[error("a call's key is 1 to {MAX_KEY} printable ASCII characters")]
    Key,
    #[error("answers are kept 1 to {MAX_KEEP_S} seconds, not {0}")]
    Keep(u32),
}

fn printable(text: &str, most: usize) -> bool {
    (1..=most).contains(&text.len()) && text.bytes().all(|b| b.is_ascii_graphic())
}

impl Call {
    pub fn validate(&self) -> Result<(), InvalidCall> {
        if self.call != VERSION {
            return Err(InvalidCall::Version(self.call));
        }
        if !printable(&self.id, MAX_ID) {
            return Err(InvalidCall::Id);
        }
        if !printable(&self.what, MAX_WHAT) {
            return Err(InvalidCall::What);
        }
        if self.key.as_deref().is_some_and(|k| !printable(k, MAX_KEY)) {
            return Err(InvalidCall::Key);
        }
        Ok(())
    }

    /// The call as a record: its head, then `body`.
    pub fn encode(&self, body: &[u8]) -> Vec<u8> {
        crate::web::encode(self, body)
    }

    /// A record's call and body, checked.
    pub fn decode(record: &[u8]) -> Result<(Call, &[u8]), InvalidCall> {
        let (call, body): (Call, &[u8]) = crate::web::decode(record).map_err(InvalidCall::Form)?;
        call.validate()?;
        Ok((call, body))
    }

    /// Whether the call may be taken up, appended at `appended` (the
    /// broker's time, in microseconds) by a workload that keeps answers for
    /// `keep_s` seconds. `Err` with the answer it gets instead.
    pub fn take_up(&self, appended: u64, keep_s: u32) -> Result<(), Answer> {
        if appended > self.by {
            return Err(Answer::Expired);
        }
        if self.by - appended > u64::from(keep_s) * 1_000_000 {
            return Err(Answer::Refused {
                code: refused::BY_TOO_FAR,
                detail: format!("by is more than {keep_s} s after the call was appended"),
            });
        }
        Ok(())
    }
}

impl Answer {
    /// The answer as an output's payload: its head, then `body`.
    pub fn encode(&self, body: &[u8]) -> Vec<u8> {
        crate::web::encode(self, body)
    }

    pub fn decode(payload: &[u8]) -> Result<(Answer, &[u8]), InvalidCall> {
        crate::web::decode(payload).map_err(InvalidCall::Form)
    }
}

/// The caller a publisher is: `p/` and the publisher, with `/` and `%`
/// percent-encoded, so the caller is one key segment.
pub fn publisher_caller(publisher: &str) -> String {
    format!("p/{}", encode_segment(publisher))
}

/// The caller a workload is: `w/` and its id.
pub fn workload_caller(id: &str) -> String {
    format!("w/{}", encode_segment(id))
}

/// The output key of the answer to call `id` from `caller`.
pub fn answer_key(caller: &str, id: &str) -> String {
    format!("{caller}/{id}")
}

/// The prefix of every answer to `caller` in workload `workload`'s answers,
/// which a grant on it lets a caller read and no one else's.
pub fn answers_prefix(workload: &str, caller: &str) -> String {
    format!("{}{caller}/", crate::views::prefix(workload, ANSWER))
}

fn encode_segment(text: &str) -> String {
    let mut out = String::with_capacity(text.len());
    for c in text.chars() {
        match c {
            '/' => out.push_str("%2F"),
            '%' => out.push_str("%25"),
            c => out.push(c),
        }
    }
    out
}

#[cfg(test)]
mod tests;
