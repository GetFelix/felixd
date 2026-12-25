//! A call, checked against its kind, the configuration and the credential
//! before anything is resolved or sent.

use std::path::Path;

use felixd_core::service::Perform;
use felixd_core::web::{self, Head};
use sha2::{Digest, Sha256};

use crate::config::Config;
use felixd_core::guest_names::within;

use crate::target::{Target, is_token};

/// A call ready to send.
#[derive(Debug)]
pub struct Prepared {
    pub target: Target,
    /// The whole target, as the call named it.
    pub url: String,
    pub method: String,
    pub query: Option<String>,
    /// What is sent, in order, after the lines the service writes itself.
    pub headers: Vec<(String, String)>,
    pub want: Vec<String>,
    pub body: Vec<u8>,
    pub within_ms: u64,
    pub max_bytes: u64,
    /// The secret's bytes, to look for in the answer.
    pub secret: Option<Vec<u8>>,
    pub private: bool,
}

/// Why a call is refused before it starts: a code of [`web`] and detail for
/// people. The detail never holds a secret or a header's value.
#[derive(Debug, PartialEq, Eq)]
pub struct Refusal {
    pub code: u32,
    pub detail: String,
}

fn refuse(code: u32, detail: impl Into<String>) -> Refusal {
    Refusal {
        code,
        detail: detail.into(),
    }
}

/// Headers a guest can't set: the service writes them, they belong to a hop,
/// or they would carry what no record should.
const FORBIDDEN: [&str; 17] = [
    "host",
    "content-length",
    "connection",
    "keep-alive",
    "transfer-encoding",
    "te",
    "trailer",
    "upgrade",
    "expect",
    "cookie",
    "idempotency-key",
    "authorization",
    "forwarded",
    "via",
    // A binding for `get` alone mustn't write through a server that reads
    // the method from these.
    "x-http-method-override",
    "x-http-method",
    "x-method-override",
];

/// The `Idempotency-Key` for `call`: the SHA-256 of its tenant and key, in
/// hex. The key holds the namespace and the workload's id, which the server
/// has no business knowing.
pub fn idempotency_key(call: &Perform) -> String {
    let mut hash = Sha256::new();
    hash.update(call.tenant.as_bytes());
    hash.update([0]);
    hash.update(call.key.as_bytes());
    hash.finalize().iter().map(|b| format!("{b:02x}")).collect()
}

/// Checks `call` and reads its credential.
pub fn prepare(call: &Perform, config: &Config) -> Result<Prepared, Refusal> {
    let methods = web::methods(&call.kind);
    if methods.is_empty() {
        return Err(refuse(
            web::NOT_ALLOWED,
            format!("this service doesn't perform {}", call.kind),
        ));
    }
    let url = call
        .target
        .clone()
        .ok_or_else(|| refuse(web::NOT_ALLOWED, "a web call needs a target"))?;
    let target =
        Target::parse(&url).map_err(|e| refuse(web::NOT_ALLOWED, format!("the target: {e}")))?;
    let (head, bytes): (Head, &[u8]) =
        web::decode(&call.body).map_err(|e| refuse(web::MALFORMED, e))?;
    if !methods.contains(&head.method.as_str()) {
        return Err(refuse(
            web::NOT_ALLOWED,
            format!("{} doesn't take {:?}", call.kind, head.method),
        ));
    }
    if call.kind == web::GET && !bytes.is_empty() {
        return Err(refuse(web::NOT_ALLOWED, "a get sends no body"));
    }
    if bytes.len() as u64 > config.limits.request_bytes {
        return Err(refuse(
            web::TOO_LARGE,
            format!(
                "a body of {} bytes, over {}",
                bytes.len(),
                config.limits.request_bytes
            ),
        ));
    }
    if let Some(query) = &head.query
        && (query.len() > 2048
            || !query.bytes().all(|b| b.is_ascii_graphic())
            || query.contains('#'))
    {
        return Err(refuse(
            web::NOT_ALLOWED,
            "a query is printable ASCII with no #",
        ));
    }
    if !target.tls && !config.is_plain(&url) {
        return Err(refuse(
            web::NOT_ALLOWED,
            "a target the configuration doesn't list as plain is https",
        ));
    }
    let credential = match &call.credential {
        None => None,
        Some(name) => {
            // One text whatever the reason, so a tenant can't learn which
            // names exist or whom they are for.
            let unusable = || {
                refuse(
                    web::CREDENTIAL,
                    format!("credential {name} can't be used for this call"),
                )
            };
            let credential = config.credential.get(name).ok_or_else(unusable)?;
            if !credential.tenants.contains(&call.tenant)
                || !credential.targets.iter().any(|t| within(t, &url))
            {
                return Err(unusable());
            }
            if !target.tls {
                return Err(refuse(
                    web::CREDENTIAL,
                    "a credential is never sent in the clear",
                ));
            }
            let secret = read_secret(&credential.file)
                .map_err(|e| refuse(web::CREDENTIAL, format!("credential {name}: {e}")))?;
            Some((credential.header.clone(), credential.prefix.clone(), secret))
        }
    };
    let mut headers = Vec::with_capacity(head.headers.len() + 1);
    for (name, value) in head.headers {
        let lower = name.to_ascii_lowercase();
        if !is_token(&name) {
            return Err(refuse(
                web::NOT_ALLOWED,
                format!("{name:?} is not a header name"),
            ));
        }
        if FORBIDDEN.contains(&lower.as_str())
            || lower.starts_with("proxy-")
            || credential.as_ref().is_some_and(|(h, _, _)| *h == lower)
        {
            return Err(refuse(
                web::NOT_ALLOWED,
                format!("a request can't set {lower}"),
            ));
        }
        if value.len() > 8192
            || !value
                .bytes()
                .all(|b| b == b'\t' || (b' '..=b'~').contains(&b))
        {
            return Err(refuse(
                web::NOT_ALLOWED,
                format!("header {lower}'s value holds a byte a header can't"),
            ));
        }
        headers.push((lower, value));
    }
    let want = head
        .want
        .iter()
        .map(|w| w.to_ascii_lowercase())
        .filter(|w| is_token(w) && w != "set-cookie")
        .collect();
    let secret = credential.map(|(header, prefix, secret)| {
        let mut value = prefix.into_bytes();
        value.extend_from_slice(&secret);
        headers.push((header, String::from_utf8(value).expect("checked as ASCII")));
        secret
    });
    headers.push(("idempotency-key".to_owned(), idempotency_key(call)));
    let within_ms = head
        .within_ms
        .map_or(config.limits.call_ms, |w| w.min(config.limits.call_ms));
    let max_bytes = head.max_bytes.map_or(config.limits.answer_bytes, |m| {
        m.min(config.limits.answer_bytes)
    });
    Ok(Prepared {
        private: config.is_private(&url),
        target,
        url,
        method: head.method,
        query: head.query,
        headers,
        want,
        body: bytes.to_vec(),
        within_ms,
        max_bytes,
        secret,
    })
}

/// A secret file's bytes, without a trailing line end. It must fit in a
/// header.
fn read_secret(path: &Path) -> Result<Vec<u8>, String> {
    let mut secret = std::fs::read(path).map_err(|e| format!("reading its file: {}", e.kind()))?;
    while secret.last().is_some_and(|b| *b == b'\n' || *b == b'\r') {
        secret.pop();
    }
    if secret.is_empty()
        || secret.len() > 8192
        || !secret.iter().all(|b| b.is_ascii_graphic() || *b == b' ')
    {
        return Err("its file is empty or holds a byte a header can't".to_owned());
    }
    Ok(secret)
}
