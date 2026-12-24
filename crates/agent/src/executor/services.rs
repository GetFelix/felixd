//! Executor services: effect kinds the node performs through a local
//! service, not in the agent (#382, NineLives decisions 0013 and 0015).
//!
//! Each service runs under its own user with only its kinds' credentials,
//! and the agent reaches it over a Unix socket with `felixd_core::service`
//! calls. To the executor a service is a fenced target: the holder raises
//! every service to its epoch for the workload before it answers or performs
//! anything, and hands each perform the token, an idempotency key and a
//! deadline. The server side is the `felixd-service` crate.
//!
//! The executor connects before it writes a request's start. A service it
//! cannot reach then is not reached at all: the executor fails and starts
//! again, and answers nothing, rather than answer `unknown` for a call that
//! never left. Once the call is sent, a lost connection or no reply is
//! `unknown`, since the service may have acted.

use std::collections::{BTreeMap, BTreeSet};
use std::io;
use std::path::PathBuf;
use std::sync::OnceLock;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use anyhow::{Context, Result};
use felixd_core::output::{self, EffectId, Requested};
use felixd_core::response::Outcome;
use felixd_core::service::{self, Call, Perform, Reply};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::UnixStream;

use super::fencing::{FENCED, Fenced, TEST_ACTUATE, Token};

/// How long past a call's deadline the executor waits for its reply before
/// it answers `unknown`: the service may start a call up to its deadline,
/// and this is the time it has to finish one.
pub const FINISH: Duration = Duration::from_secs(30);

/// How long the executor waits to connect, or for a fence's reply.
const FENCE_WAIT: Duration = Duration::from_secs(10);

/// The services a node's executor forwards kinds to.
#[derive(Clone, Debug)]
pub struct Services {
    sockets: BTreeMap<String, PathBuf>,
    limit: Duration,
    tenant: String,
}

static CONFIGURED: OnceLock<Services> = OnceLock::new();

/// Sets the node's services, once, before its agent starts.
pub fn configure(services: Services) -> Result<()> {
    CONFIGURED
        .set(services)
        .map_err(|_| anyhow::anyhow!("the executor services are already set"))
}

/// The node's services, if any were set.
pub(crate) fn configured() -> Option<&'static Services> {
    CONFIGURED.get()
}

impl Services {
    /// Services for `sockets`, a kind to the socket of the service that
    /// performs it, each call allowed `limit` to start, for `tenant`. A kind
    /// this build's executor performs itself cannot be given to a service.
    pub fn new(sockets: BTreeMap<String, PathBuf>, limit: Duration, tenant: &str) -> Result<Self> {
        for kind in sockets.keys() {
            output::validate_effect_kind(kind)
                .with_context(|| format!("executor service kind {kind:?}"))?;
            anyhow::ensure!(
                !super::SERVED.contains(&kind.as_str()) && kind != TEST_ACTUATE,
                "this build's executor performs {kind} itself"
            );
        }
        anyhow::ensure!(
            !limit.is_zero(),
            "an executor service's limit must be above 0"
        );
        Ok(Services {
            sockets,
            limit,
            tenant: tenant.to_owned(),
        })
    }

    /// Reads `KIND=SOCKET`, as `felixd agent --executor-service` takes it.
    pub fn parse(arg: &str) -> Result<(String, PathBuf)> {
        let (kind, socket) = arg
            .split_once('=')
            .filter(|(kind, socket)| !kind.is_empty() && !socket.is_empty())
            .with_context(|| format!("{arg:?} is not KIND=SOCKET"))?;
        Ok((kind.to_owned(), PathBuf::from(socket)))
    }

    /// The kinds the services perform.
    pub fn kinds(&self) -> impl Iterator<Item = &str> {
        self.sockets.keys().map(String::as_str)
    }

    /// Whether a service performs `kind`.
    pub fn serves(&self, kind: &str) -> bool {
        self.sockets.contains_key(kind)
    }

    /// Raises every service to `token`'s epoch for its workload, or finds
    /// one already past it. A service it cannot reach is an error: the
    /// holder performs nothing until every one is fenced.
    pub async fn fence(&self, token: &Token) -> io::Result<Result<(), Fenced>> {
        let sockets: BTreeSet<&PathBuf> = self.sockets.values().collect();
        for socket in sockets {
            let call = Call::Fence {
                tenant: self.tenant.clone(),
                domain: token.domain.clone(),
                epoch: token.epoch,
            };
            let reply = tokio::time::timeout(FENCE_WAIT, async {
                let mut stream = UnixStream::connect(socket).await?;
                exchange(&mut stream, &call).await
            })
            .await
            .map_err(|_| timed_out(socket))?
            .map_err(|e| io::Error::new(e.kind(), format!("{}: {e}", socket.display())))?;
            match reply {
                Reply::Raised => {}
                Reply::Fenced { at } => return Ok(Err(Fenced { at })),
                other => {
                    return Err(io::Error::new(
                        io::ErrorKind::InvalidData,
                        format!("{} answered a fence with {other:?}", socket.display()),
                    ));
                }
            }
        }
        Ok(Ok(()))
    }

    /// Opens a connection to the service that performs `kind`, before the
    /// executor writes the request's start.
    pub async fn connect(&self, kind: &str) -> io::Result<UnixStream> {
        let socket = self.sockets.get(kind).ok_or_else(|| {
            io::Error::new(io::ErrorKind::NotFound, format!("no service for {kind}"))
        })?;
        tokio::time::timeout(FENCE_WAIT, UnixStream::connect(socket))
            .await
            .map_err(|_| timed_out(socket))?
    }

    /// Performs `requested`, the request `id`, over `stream`, under
    /// `token`, and returns how it ended.
    pub async fn perform(
        &self,
        mut stream: UnixStream,
        requested: &Requested<'_>,
        token: &Token,
        id: &EffectId,
    ) -> Outcome {
        let call = self.call(requested, token, id, now_micros());
        match tokio::time::timeout(self.limit + FINISH, exchange(&mut stream, &call)).await {
            Ok(Ok(reply)) => outcome(reply, token),
            Ok(Err(error)) => {
                tracing::warn!(%error, kind = requested.kind, "an executor service call was lost");
                Outcome::Unknown
            }
            Err(_) => {
                tracing::warn!(
                    kind = requested.kind,
                    "an executor service did not answer in time"
                );
                Outcome::Unknown
            }
        }
    }

    /// The call for `requested`, sent at `now`.
    pub fn call(&self, requested: &Requested<'_>, token: &Token, id: &EffectId, now: u64) -> Call {
        Call::Perform(Perform {
            kind: requested.kind.to_owned(),
            credential: requested.credential.map(str::to_owned),
            tenant: self.tenant.clone(),
            domain: token.domain.clone(),
            epoch: token.epoch,
            key: key(&token.domain, id),
            deadline: now.saturating_add(self.limit.as_micros() as u64),
            body: requested.body.to_vec(),
        })
    }
}

/// The idempotency key of request `id` of the workload `domain`: its effect
/// id, the same for every holder that performs it.
pub fn key(domain: &str, id: &EffectId) -> String {
    format!(
        "{domain}/{}:{}:{}",
        id.header.input_offset, id.header.index, id.epoch
    )
}

/// What a service's reply says of the request.
pub fn outcome(reply: Reply, token: &Token) -> Outcome {
    match reply {
        Reply::Ok(result) => Outcome::Ok(result),
        Reply::Error { code, detail } => Outcome::Error { code, detail },
        Reply::Fenced { at } => Outcome::Error {
            code: FENCED,
            detail: format!(
                "the service is fenced at epoch {at} for {}, above this holder's {}",
                token.domain, token.epoch
            ),
        },
        // The service says it never started, so nothing happened.
        Reply::NotStarted => Outcome::Timeout,
        // A fence's reply to a perform: the service is broken, and may have
        // done anything.
        Reply::Raised => Outcome::Unknown,
    }
}

async fn exchange(stream: &mut UnixStream, call: &Call) -> io::Result<Reply> {
    stream.write_all(&service::frame(&call.encode())).await?;
    let mut prefix = [0; 4];
    stream.read_exact(&mut prefix).await?;
    let len = service::frame_len(prefix)
        .ok_or_else(|| io::Error::new(io::ErrorKind::InvalidData, "a reply over the cap"))?;
    let mut message = vec![0; len];
    stream.read_exact(&mut message).await?;
    Reply::decode(&message).map_err(|e| io::Error::new(io::ErrorKind::InvalidData, e))
}

fn timed_out(socket: &std::path::Path) -> io::Error {
    io::Error::new(
        io::ErrorKind::TimedOut,
        format!("{} did not answer in time", socket.display()),
    )
}

fn now_micros() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_micros() as u64
}

#[cfg(test)]
mod tests;
