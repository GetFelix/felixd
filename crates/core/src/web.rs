//! Calls to the web (#455): the two kinds, their codes, and the request and
//! answer a guest and `felixd-http` exchange.
//!
//! A request's body is a head and the bytes to send: a 4-byte big-endian
//! length, that many bytes of JSON ([`Head`]), then the rest as they are. An
//! `ok` answer has the same form, with an [`Answered`] head. The request's
//! target is a URL that a name in the spec covers (#454); its query is in the
//! head, since a target holds none.

use serde::{Deserialize, Serialize};

/// `GET` and `HEAD`. Performed again by the next holder when the service or
/// the holder is lost, as `felixd:time/now` is.
pub const GET: &str = "felixd:http/get@0.1.0";
/// `POST`, `PUT`, `PATCH` and `DELETE`. Answered `unknown` when the service or
/// the holder is lost after the request was sent, since the server may have
/// acted.
pub const FETCH: &str = "felixd:http/fetch@0.1.0";

/// The methods each kind takes.
pub fn methods(kind: &str) -> &'static [&'static str] {
    match kind {
        GET => &["GET", "HEAD"],
        FETCH => &["POST", "PUT", "PATCH", "DELETE"],
        _ => &[],
    }
}

/// The target, method or a header is not allowed.
pub const NOT_ALLOWED: u32 = 16;
/// The credential is unknown, unreadable, or not for this target or tenant.
pub const CREDENTIAL: u32 = 17;
/// The host has no address, or none it may be called at.
pub const ADDRESS: u32 = 18;
/// No connection could be made.
pub const CONNECT: u32 = 19;
/// The TLS handshake failed.
pub const TLS: u32 = 20;
/// A `get` lost its connection, or ran out of time, after it was sent.
pub const INCOMPLETE: u32 = 21;
/// The answer is larger than the request or the service allows.
pub const TOO_LARGE: u32 = 22;
/// The answer holds the credential's bytes, so nothing of it is recorded.
pub const CREDENTIAL_IN_ANSWER: u32 = 23;
/// The request's body is not a head and bytes as this module says.
pub const MALFORMED: u32 = 24;

/// The most a head takes, in bytes.
pub const MAX_HEAD: usize = 64 << 10;

/// What a request asks, besides its target.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Head {
    pub method: String,
    /// What follows `?`, without it.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub query: Option<String>,
    /// Name and value, in the order sent. Names in lower case.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub headers: Vec<(String, String)>,
    /// Headers of the answer to keep beside those always kept.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub want: Vec<String>,
    /// How long the call may take, at most the service's ceiling.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub within_ms: Option<u64>,
    /// The largest answer body to take, at most the service's ceiling.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_bytes: Option<u64>,
}

/// The head of an `ok` answer.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Answered {
    pub status: u16,
    #[serde(default)]
    pub headers: Vec<(String, String)>,
}

/// The headers of an answer that are always kept.
pub const KEPT: [&str; 6] = [
    "content-type",
    "content-encoding",
    "etag",
    "last-modified",
    "location",
    "retry-after",
];

/// `head` and `bytes` as a body.
pub fn encode<T: Serialize>(head: &T, bytes: &[u8]) -> Vec<u8> {
    let json = serde_json::to_vec(head).expect("a head serialises");
    let mut out = Vec::with_capacity(4 + json.len() + bytes.len());
    out.extend_from_slice(&(json.len() as u32).to_be_bytes());
    out.extend_from_slice(&json);
    out.extend_from_slice(bytes);
    out
}

/// A body's head and the bytes after it.
pub fn decode<'a, T: Deserialize<'a>>(body: &'a [u8]) -> Result<(T, &'a [u8]), String> {
    let prefix: [u8; 4] = body
        .get(..4)
        .and_then(|p| p.try_into().ok())
        .ok_or("the body is shorter than its head's length")?;
    let len = u32::from_be_bytes(prefix) as usize;
    if len > MAX_HEAD {
        return Err(format!("a head of {len} bytes, over {MAX_HEAD}"));
    }
    let json = body
        .get(4..4 + len)
        .ok_or("the body is shorter than its head")?;
    let head = serde_json::from_slice(json).map_err(|e| format!("the head: {e}"))?;
    Ok((head, &body[4 + len..]))
}

#[cfg(test)]
mod tests;
