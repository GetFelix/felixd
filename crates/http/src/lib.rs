#![doc = include_str!("../README.md")]

pub mod address;
pub mod client;
pub mod config;
pub mod request;
pub mod target;

use std::collections::HashMap;
use std::io;
use std::sync::{Arc, Condvar, Mutex};
use std::time::{Duration, Instant};

use anyhow::{Context, Result};
use felixd_core::service::{Perform, Reply};
use felixd_core::web::{self, Answered};
use rustls::ClientConfig;
use rustls::pki_types::CertificateDer;
use rustls::pki_types::pem::PemObject;

use crate::client::{Client, Ended};
use crate::config::Config;

/// How long before the agent stops waiting a call's reply must be on its
/// way.
const REPLY_MARGIN: Duration = Duration::from_secs(5);

/// Performs `felixd:http/get` and `felixd:http/fetch` for the agent on its
/// node.
pub struct Http {
    config: Config,
    client: Client,
    slots: Slots,
}

impl Http {
    /// A service with `config`, trusting the system's roots and the
    /// configuration's `ca_file`.
    pub fn new(config: Config) -> Result<Http> {
        config.check()?;
        let provider = Arc::new(rustls::crypto::aws_lc_rs::default_provider());
        let extra = match &config.ca_file {
            Some(path) => CertificateDer::pem_file_iter(path)
                .with_context(|| format!("reading {}", path.display()))?
                .collect::<Result<Vec<_>, _>>()
                .with_context(|| format!("reading {}", path.display()))?,
            None => Vec::new(),
        };
        let verifier =
            rustls_platform_verifier::Verifier::new_with_extra_roots(extra, provider.clone())
                .context("the system's roots")?;
        let tls = ClientConfig::builder_with_provider(provider)
            .with_safe_default_protocol_versions()?
            .dangerous()
            .with_custom_certificate_verifier(Arc::new(verifier))
            .with_no_client_auth();
        Ok(Http::with_tls(config, Arc::new(tls)))
    }

    fn with_tls(config: Config, tls: Arc<ClientConfig>) -> Http {
        Http {
            slots: Slots::new(config.limits.calls, config.limits.per_target),
            client: Client {
                tls,
                cluster: config.cluster(),
                loopback: false,
            },
            config,
        }
    }

    /// Performs `call` and says how it ended, as the kind defines.
    pub fn call(&self, call: &Perform) -> Reply {
        let started = Instant::now();
        let prepared = match request::prepare(call, &self.config) {
            Ok(prepared) => prepared,
            Err(refusal) => {
                return Reply::Error {
                    code: refusal.code,
                    detail: refusal.detail,
                };
            }
        };
        // The agent stops waiting at the call's deadline and FINISH, or when
        // the call says, if later; the service answers before that, with a
        // margin for the reply, or a slow get would be lost and asked again
        // for ever.
        let agent_waits = call.answer_by.unwrap_or(
            call.deadline
                .saturating_add(felixd_core::service::FINISH.as_micros() as u64),
        );
        let heard_until = Instant::now()
            + Duration::from_micros(
                agent_waits
                    .saturating_sub(REPLY_MARGIN.as_micros() as u64)
                    .saturating_sub(felixd_service::now_micros()),
            );
        let until = (started + Duration::from_millis(prepared.within_ms)).min(heard_until);
        // Waiting for a place counts against the call's start deadline: past
        // it, the call never started.
        let start_by = Instant::now()
            + Duration::from_micros(call.deadline.saturating_sub(felixd_service::now_micros()));
        let Some(slot) = self
            .slots
            .take(&prepared.target.place(), start_by.min(until))
        else {
            return Reply::NotStarted;
        };
        let ended = self.client.exchange(&prepared, until, Arc::new(slot));
        let reply = self.reply(call, &prepared, ended);
        let status = match &reply {
            Reply::Ok(body) => web::decode::<Answered>(body)
                .map(|(a, _)| a.status.to_string())
                .unwrap_or_default(),
            Reply::Error { code, .. } => format!("error {code}"),
            other => format!("{other:?}").to_lowercase(),
        };
        // No path, query, header or body: each can hold something private.
        tracing::info!(
            host = %prepared.target.host.server_name(),
            method = %prepared.method,
            status,
            sent = prepared.body.len(),
            ms = started.elapsed().as_millis() as u64,
            "web call"
        );
        reply
    }

    fn reply(&self, call: &Perform, prepared: &request::Prepared, ended: Ended) -> Reply {
        let get = call.kind == web::GET;
        match ended {
            Ended::Refused { code, detail } => Reply::Error { code, detail },
            Ended::NotSent => Reply::NotStarted,
            Ended::Lost { detail } if get => Reply::Error {
                code: web::INCOMPLETE,
                detail,
            },
            // The server may have acted.
            Ended::Lost { .. } => Reply::Unknown,
            Ended::TooLarge { status } => Reply::Error {
                code: web::TOO_LARGE,
                detail: if get {
                    format!("an answer over {} bytes", prepared.max_bytes)
                } else {
                    format!(
                        "an answer over {} bytes, with status {status}",
                        prepared.max_bytes
                    )
                },
            },
            Ended::Answered {
                status,
                headers,
                body,
            } => {
                // Kept headers stop short of a head the guest can't decode.
                let mut room = web::MAX_HEAD - 1024;
                let kept: Vec<(String, String)> = headers
                    .into_iter()
                    .filter(|(name, _)| {
                        name != "set-cookie"
                            && (web::KEPT.contains(&name.as_str()) || prepared.want.contains(name))
                    })
                    .filter(|(name, value)| {
                        // JSON can double a value's length, and quotes and
                        // commas add a few bytes.
                        let takes = name.len() + 2 * value.len() + 8;
                        let fits = takes <= room;
                        if fits {
                            room -= takes;
                        }
                        fits
                    })
                    .collect();
                if let Some(secret) = &prepared.secret
                    && (holds(&body, secret)
                        || kept.iter().any(|(_, v)| holds(v.as_bytes(), secret)))
                {
                    return Reply::Error {
                        code: web::CREDENTIAL_IN_ANSWER,
                        detail: format!("the answer, with status {status}, holds the credential"),
                    };
                }
                Reply::Ok(web::encode(
                    &Answered {
                        status,
                        headers: kept,
                    },
                    &body,
                ))
            }
        }
    }
}

fn holds(haystack: &[u8], needle: &[u8]) -> bool {
    !needle.is_empty() && haystack.windows(needle.len()).any(|w| w == needle)
}

impl felixd_service::Target for Http {
    /// The kinds are not fenced (#455): a web server knows nothing of epochs.
    /// A frozen holder can't start a call after it lost its lease, since the
    /// start is a fenced write to Felix; one it had started can still arrive.
    fn fence(&self, _: &str, _: &str, _: u64) -> io::Result<Result<(), u64>> {
        Ok(Ok(()))
    }

    fn perform(&self, call: &Perform) -> Reply {
        self.call(call)
    }
}

/// Calls under way, in all and by host and port, and a signal when one ends.
type Shared = Arc<(Mutex<(usize, HashMap<String, usize>)>, Condvar)>;

/// Places for calls: so many at a time, and so many to one host and port.
struct Slots {
    state: Shared,
    calls: usize,
    per_target: usize,
}

/// A place, given back when dropped.
struct Slot {
    state: Shared,
    place: String,
}

impl Slots {
    fn new(calls: usize, per_target: usize) -> Slots {
        Slots {
            state: Arc::default(),
            calls,
            per_target,
        }
    }

    /// A place for a call to `place`, or none if none frees by `until`.
    fn take(&self, place: &str, until: Instant) -> Option<Slot> {
        let (lock, freed) = &*self.state;
        let mut state = lock.lock().unwrap_or_else(|e| e.into_inner());
        loop {
            let (all, by_place) = &mut *state;
            let here = by_place.get(place).copied().unwrap_or(0);
            if *all < self.calls && here < self.per_target {
                *all += 1;
                *by_place.entry(place.to_owned()).or_default() += 1;
                return Some(Slot {
                    state: self.state.clone(),
                    place: place.to_owned(),
                });
            }
            let left = until.checked_duration_since(Instant::now())?;
            state = freed
                .wait_timeout(state, left)
                .unwrap_or_else(|e| e.into_inner())
                .0;
        }
    }
}

impl Drop for Slot {
    fn drop(&mut self) {
        let (lock, freed) = &*self.state;
        let mut state = lock.lock().unwrap_or_else(|e| e.into_inner());
        state.0 -= 1;
        if let Some(n) = state.1.get_mut(&self.place) {
            *n -= 1;
            if *n == 0 {
                state.1.remove(&self.place);
            }
        }
        freed.notify_all();
    }
}

#[cfg(test)]
mod tests;
