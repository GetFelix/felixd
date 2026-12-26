//! Executor services: effect kinds the node performs through a local
//! service, not in the agent (#382, NineLives decisions 0013 and 0015).
//!
//! Each service runs under its own user with only its kinds' credentials,
//! and the agent reaches it over a Unix socket with `felixd_core::service`
//! calls. To the executor a service is a fenced target: the holder raises a
//! service to its epoch for the workload before it performs anything there,
//! and every service before it answers a lost request `unknown`, since a lost
//! request's kind is not known on the claim. It hands each perform the
//! token, an idempotency key and a deadline. So a service that cannot be
//! reached holds only the requests that would reach it, unless the claim
//! has a lost request to answer. The server side is the `felixd-service`
//! crate.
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
pub use felixd_core::service::FINISH;

/// How long the executor waits to connect, or for a fence's reply.
const FENCE_WAIT: Duration = Duration::from_secs(10);

/// The services a node's executor forwards kinds to.
#[derive(Clone, Debug)]
pub struct Services {
    sockets: BTreeMap<String, PathBuf>,
    /// Families of kinds (#382): a prefix to the socket of the service that
    /// says which kinds under it it performs now ([`super::families`]).
    families: BTreeMap<String, PathBuf>,
    limit: Duration,
    /// How long past a call's deadline the executor waits for its reply.
    finish: Duration,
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
        Services::with_families(sockets, BTreeMap::new(), limit, tenant)
    }

    /// As [`Services::new`], with `families`, a prefix of kinds to the
    /// socket of the service that performs those under it it names (#382).
    /// A prefix holds the `/`, and is no prefix of another or of a kind of
    /// `sockets`.
    pub fn with_families(
        sockets: BTreeMap<String, PathBuf>,
        families: BTreeMap<String, PathBuf>,
        limit: Duration,
        tenant: &str,
    ) -> Result<Self> {
        for prefix in families.keys() {
            let (package, _) = prefix
                .split_once('/')
                .with_context(|| format!("a family's prefix holds the '/': {prefix:?}"))?;
            anyhow::ensure!(
                !package.is_empty() && !prefix.contains('@'),
                "{prefix:?} is no prefix of kinds, such as `ninelives:app/vm-`"
            );
            for other in families.keys().filter(|other| *other != prefix) {
                anyhow::ensure!(
                    !other.starts_with(prefix.as_str()),
                    "the family {prefix} is a prefix of the family {other}"
                );
            }
            for kind in sockets.keys() {
                anyhow::ensure!(
                    !kind.starts_with(prefix.as_str()),
                    "the family {prefix} is a prefix of {kind}, which another service performs"
                );
            }
            for kind in super::SERVED.iter().chain([&TEST_ACTUATE]) {
                anyhow::ensure!(
                    !kind.starts_with(prefix.as_str()),
                    "this build's executor performs {kind} itself"
                );
            }
        }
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
            families,
            limit,
            finish: FINISH,
            tenant: tenant.to_owned(),
        })
    }

    /// The families, each prefix with its service's socket.
    pub fn families(&self) -> impl Iterator<Item = (&str, &PathBuf)> {
        self.families.iter().map(|(p, s)| (p.as_str(), s))
    }

    /// The prefix of the family `kind` is of, if it is of one.
    pub fn family_of(&self, kind: &str) -> Option<&str> {
        self.families
            .keys()
            .find(|prefix| kind.starts_with(prefix.as_str()))
            .map(String::as_str)
    }

    /// These services, with the executor waiting `finish` past a call's
    /// deadline for its reply, [`FINISH`] to [`service::MOST_FINISH`]. Longer
    /// than [`FINISH`], each perform says so, which only a service built
    /// with this build's `felixd-service` reads: an older one refuses the
    /// call, and the request is lost with it.
    pub fn with_finish(mut self, finish: Duration) -> Result<Self> {
        anyhow::ensure!(
            (FINISH..=service::MOST_FINISH).contains(&finish),
            "an executor service's finish is {} to {} s",
            FINISH.as_secs(),
            service::MOST_FINISH.as_secs()
        );
        self.finish = finish;
        Ok(self)
    }

    /// Reads `PREFIX=SOCKET` or `KIND=SOCKET`, as `felixd agent
    /// --executor-service` and `--executor-services-of` take them.
    pub fn parse(arg: &str) -> Result<(String, PathBuf)> {
        let (kind, socket) = arg
            .split_once('=')
            .filter(|(kind, socket)| !kind.is_empty() && !socket.is_empty())
            .with_context(|| format!("{arg:?} is not KIND=SOCKET"))?;
        Ok((kind.to_owned(), PathBuf::from(socket)))
    }

    /// The kinds the services perform: the fixed ones, and those each
    /// family's service says it performs now.
    pub fn kinds(&self) -> impl Iterator<Item = String> + '_ {
        self.sockets
            .keys()
            .cloned()
            .chain(super::families::current())
    }

    /// Whether a service performs `kind` now.
    pub fn serves(&self, kind: &str) -> bool {
        self.sockets.contains_key(kind)
            || (self.family_of(kind).is_some() && super::families::performs(kind))
    }

    /// Raises every service to `token`'s epoch for its workload, or finds
    /// one already past it. A service it cannot reach is an error: the
    /// holder performs nothing until every one is fenced.
    pub async fn fence(&self, token: &Token) -> io::Result<Result<(), Fenced>> {
        for socket in self.sockets() {
            if let Err(fenced) = self.fence_one(socket, token).await? {
                return Ok(Err(fenced));
            }
        }
        Ok(Ok(()))
    }

    /// Every service's socket, once each.
    pub fn sockets(&self) -> BTreeSet<&PathBuf> {
        self.sockets
            .values()
            .chain(self.families.values())
            .collect()
    }

    /// The socket of the service that performs `kind`, or would.
    pub fn socket_of(&self, kind: &str) -> Option<&PathBuf> {
        self.sockets
            .get(kind)
            .or_else(|| self.family_of(kind).and_then(|p| self.families.get(p)))
    }

    /// Raises the service on `socket` to `token`'s epoch for its workload,
    /// or finds it already past it.
    pub async fn fence_one(
        &self,
        socket: &PathBuf,
        token: &Token,
    ) -> io::Result<Result<(), Fenced>> {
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
            Reply::Raised => Ok(Ok(())),
            Reply::Fenced { at } => Ok(Err(Fenced { at })),
            other => Err(io::Error::new(
                io::ErrorKind::InvalidData,
                format!("{} answered a fence with {other:?}", socket.display()),
            )),
        }
    }

    /// Opens a connection to the service that performs `kind`, before the
    /// executor writes the request's start.
    pub async fn connect(&self, kind: &str) -> io::Result<UnixStream> {
        let socket = self.socket_of(kind).ok_or_else(|| {
            io::Error::new(io::ErrorKind::NotFound, format!("no service for {kind}"))
        })?;
        tokio::time::timeout(FENCE_WAIT, UnixStream::connect(socket))
            .await
            .map_err(|_| timed_out(socket))?
    }

    /// Performs `requested`, the request `id`, over `stream`, under
    /// `token`, and returns how it ended. Once the call is sent, a lost
    /// connection or no reply is `unknown`, since the service may have acted,
    /// except for a kind safe to perform again: that is an error, and the
    /// executor starts again and performs it again, as it would after a
    /// holder was lost (#455).
    pub async fn perform(
        &self,
        mut stream: UnixStream,
        requested: &Requested<'_>,
        token: &Token,
        id: &EffectId,
        deadline: u64,
    ) -> io::Result<Outcome> {
        let call = self.call(requested, token, id, deadline);
        let lost = match tokio::time::timeout(
            self.limit + self.finish,
            exchange(&mut stream, &call),
        )
        .await
        {
            Ok(Ok(reply)) => return Ok(outcome(reply, token)),
            Ok(Err(error)) => error,
            Err(_) => io::Error::new(io::ErrorKind::TimedOut, "no reply in time"),
        };
        if super::retry_safe(requested.kind) {
            return Err(io::Error::new(
                lost.kind(),
                format!("the service for {} was lost: {lost}", requested.kind),
            ));
        }
        tracing::warn!(error = %lost, kind = requested.kind, "an executor service call was lost");
        Ok(Outcome::Unknown)
    }

    /// What came of request `id`, a call to the service for `kind` that a
    /// lost holder started under `token`'s domain with the key the request
    /// `named`, if any, which could start no later than `deadline`. It waits for the deadline to pass first, so a call the
    /// service never started never will be. An error when the service cannot
    /// be reached or does not answer, or when the deadline is further off
    /// than a call sent now would have: the starting node's clock was ahead,
    /// and the claim does not wait for it.
    pub async fn settle(
        &self,
        kind: &str,
        token: &Token,
        id: &EffectId,
        named: Option<&str>,
        deadline: u64,
    ) -> io::Result<Outcome> {
        let now = now_micros();
        if deadline > self.deadline(now) {
            return Err(io::Error::other(
                "the call's deadline is further off than the limit",
            ));
        }
        if now <= deadline {
            tokio::time::sleep(Duration::from_micros(deadline - now + 1_000)).await;
        }
        let call = Call::Settle {
            tenant: self.tenant.clone(),
            domain: token.domain.clone(),
            key: key(&token.domain, id, named),
            deadline,
        };
        let mut stream = self.connect(kind).await?;
        let reply = tokio::time::timeout(FINISH, exchange(&mut stream, &call))
            .await
            .map_err(|_| io::Error::new(io::ErrorKind::TimedOut, "no answer to a settle"))??;
        Ok(match reply {
            // Past its deadline and never started: nothing happened.
            Reply::NotStarted => Outcome::Timeout,
            Reply::Ok(_) | Reply::Error { .. } => outcome(reply, token),
            Reply::Unknown | Reply::Fenced { .. } | Reply::Raised | Reply::Kinds(_) => {
                Outcome::Unknown
            }
        })
    }

    /// The deadline of a call sent at `now`: the latest time its service may
    /// start it.
    pub fn deadline(&self, now: u64) -> u64 {
        now.saturating_add(self.limit.as_micros() as u64)
    }

    /// The call for `requested`, to be started by `deadline`.
    pub fn call(
        &self,
        requested: &Requested<'_>,
        token: &Token,
        id: &EffectId,
        deadline: u64,
    ) -> Call {
        Call::Perform(Perform {
            kind: requested.kind.to_owned(),
            credential: requested.credential.map(str::to_owned),
            tenant: self.tenant.clone(),
            domain: token.domain.clone(),
            epoch: token.epoch,
            key: key(&token.domain, id, requested.key),
            target: requested.target.map(str::to_owned),
            deadline,
            body: requested.body.to_vec(),
            answer_by: (self.finish > FINISH)
                .then(|| deadline.saturating_add(self.finish.as_micros() as u64)),
        })
    }
}

/// The idempotency key of request `id` of the workload `domain`: the key the
/// request `named` (contract 0.4), as `domain/key:<key>`, so a request the
/// workload reissues after `unknown` shares it; else its effect id,
/// `domain/<input offset>:<index>:<epoch>`, the same for every holder that
/// performs it. One never reads as the other: an effect id starts with a
/// digit.
pub fn key(domain: &str, id: &EffectId, named: Option<&str>) -> String {
    match named {
        Some(named) => format!("{domain}/key:{named}"),
        None => format!(
            "{domain}/{}:{}:{}",
            id.header.input_offset, id.header.index, id.epoch
        ),
    }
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
        // A fence's, a settle's or a list's reply to a perform: the service
        // is broken, and may have done anything.
        Reply::Raised | Reply::Unknown | Reply::Kinds(_) => Outcome::Unknown,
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

pub fn now_micros() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_micros() as u64
}

#[cfg(test)]
mod tests;
