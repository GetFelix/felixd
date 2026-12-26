#![doc = include_str!("../README.md")]

use std::io;
use std::sync::Arc;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use felixd_core::service::{self, Call, Perform, Reply};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{UnixListener, UnixStream};
use tokio::sync::watch;

/// How long the service waits for a call once a connection is open. The
/// executor connects, then writes the request's start to Felix, then sends
/// the call, so this covers a slow write there: a connection closed under it
/// makes the request `unknown`.
pub const READ_CALL: Duration = Duration::from_secs(60);

/// What an executor service acts on. Both methods block, and run on a
/// thread of their own.
///
/// **Keep the epochs with what is acted on, not in this process.** Each node
/// has its own service, and a new holder on another node fences that node's.
/// The holder it replaces, if it was only frozen, wakes and calls the
/// service here. This service refuses it only if both services read and
/// raise the same epochs: in the target itself, or in a store both share
/// that can compare and raise in one step with the action. They must also
/// outlive a restart of the service. A target that offers neither is not
/// fenced, and its kind must say so.
pub trait Target: Send + Sync + 'static {
    /// Raises the target to `epoch` for `domain` of `tenant`, or returns
    /// `Err(at)` with the later epoch it has already seen. An equal epoch is the same
    /// holder again. An I/O error answers nothing: the executor tries again
    /// and performs nothing in the meantime.
    fn fence(&self, tenant: &str, domain: &str, epoch: u64) -> io::Result<Result<(), u64>>;

    /// Performs `call`, which is not past its deadline. The target compares
    /// `call.epoch` with the highest it has seen for `call.domain` of
    /// `call.tenant`, and raises it, in one step with the action, and answers
    /// [`Reply::Fenced`] for a lower one. It deduplicates on `call.key`: one
    /// it has finished is answered with the outcome it had. It checks that
    /// what the call acts on, `call.target` or what the body names, belongs
    /// to `call.tenant`.
    fn perform(&self, call: &Perform) -> Reply;

    /// What came of the call with `key` under `domain` of `tenant`, asked
    /// once its `deadline` has passed by a holder that lost track of it. The
    /// target keeps the keys it started, with their outcomes, for at least
    /// the agent's limit; it deduplicates on them already. A key the workload
    /// named (contract 0.4) can come again much later than that, so a kind
    /// says how long it keeps those.
    ///
    /// [`Settled::NeverStarted`] lets the holder answer the request
    /// `timeout`, which says that nothing happened, so it takes two things:
    ///
    /// - No node's service started the key. The holder that was lost may have
    ///   run on another node and called the service there. Say it only if the
    ///   keys are kept where the epochs are, with what is acted on or in a
    ///   store every node's service shares, never from this process's own
    ///   memory.
    /// - The target refuses from then on, with [`Reply::NotStarted`], any
    ///   call with the key whose own deadline is `deadline` or earlier, in one
    ///   step with saying so: a perform that passed its deadline check may
    ///   still be waiting for a thread. It does not refuse one with a later
    ///   deadline: that is the workload asking again, with a key it named,
    ///   after hearing that nothing happened.
    ///
    /// By default a target cannot tell.
    fn settle(&self, tenant: &str, domain: &str, key: &str, deadline: u64) -> io::Result<Settled> {
        let _ = (tenant, domain, key, deadline);
        Ok(Settled::Unknown)
    }

    /// For a service of a family of kinds (#382), such as one kind per VM on
    /// this machine: the kinds it performs now, which change while it runs.
    /// The agent asks once and is told the whole list again at each change,
    /// so send a new list on the channel whenever one starts or stops. At
    /// most [`service::MAX_KINDS`], each under the prefix the agent was given
    /// for this service; the agent takes a broken list as none.
    ///
    /// A target whose kinds are fixed returns `None`, the default, and the
    /// agent's `Kinds` call is answered with an error.
    fn kinds(&self) -> Option<watch::Receiver<Vec<String>>> {
        None
    }
}

/// What a target knows of a call it was asked to settle.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Settled {
    /// No node's service started the call, and none will: see
    /// [`Target::settle`].
    NeverStarted,
    /// It started the call, and this is what came of it: [`Reply::Ok`] or
    /// [`Reply::Error`].
    Finished(Reply),
    /// It cannot tell, or the call has not finished.
    Unknown,
}

/// Serves calls on `listener` until it fails, each connection on a task of
/// its own. A connection from any user but `agent_uid` is closed unread.
pub async fn serve<T: Target>(
    listener: UnixListener,
    agent_uid: u32,
    target: Arc<T>,
) -> io::Result<()> {
    loop {
        let (stream, _) = listener.accept().await?;
        let target = target.clone();
        tokio::spawn(async move {
            if let Err(error) = answer(stream, agent_uid, target).await {
                tracing::warn!(%error, "an executor service call failed");
            }
        });
    }
}

/// Reads one call from `stream`, from the agent's user, and writes its reply.
pub async fn answer<T: Target>(
    mut stream: UnixStream,
    agent_uid: u32,
    target: Arc<T>,
) -> io::Result<()> {
    let peer = stream.peer_cred()?.uid();
    if peer != agent_uid {
        return Err(io::Error::new(
            io::ErrorKind::PermissionDenied,
            format!("a connection from uid {peer}, not the agent's {agent_uid}"),
        ));
    }
    let message = tokio::time::timeout(READ_CALL, read_frame(&mut stream))
        .await
        .map_err(|_| io::Error::new(io::ErrorKind::TimedOut, "no call arrived"))??;
    let call = Call::decode(&message).map_err(|e| io::Error::new(io::ErrorKind::InvalidData, e))?;
    if call == Call::Kinds {
        return say_kinds(stream, target.kinds()).await;
    }
    let reply = match call {
        Call::Fence {
            tenant,
            domain,
            epoch,
        } => match blocking(move || target.fence(&tenant, &domain, epoch)).await?? {
            Ok(()) => Reply::Raised,
            Err(at) => Reply::Fenced { at },
        },
        // Past its deadline a call is never started, so the executor can
        // write `timeout`, which says nothing happened.
        Call::Perform(perform) if now_micros() > perform.deadline => Reply::NotStarted,
        Call::Perform(perform) => blocking(move || target.perform(&perform)).await?,
        // Before the deadline the call could still start, so nothing is
        // certain yet.
        Call::Settle { deadline, .. } if now_micros() <= deadline => Reply::Unknown,
        Call::Settle {
            tenant,
            domain,
            key,
            deadline,
        } => match blocking(move || target.settle(&tenant, &domain, &key, deadline)).await?? {
            Settled::NeverStarted => Reply::NotStarted,
            Settled::Finished(reply @ (Reply::Ok(_) | Reply::Error { .. })) => reply,
            Settled::Finished(_) | Settled::Unknown => Reply::Unknown,
        },
        Call::Kinds => unreachable!("answered above"),
    };
    stream.write_all(&service::frame(&reply.encode())).await?;
    stream.shutdown().await
}

/// Answers `Kinds`: the list now, and again at each change, until the agent
/// closes the connection or the target drops its sender. A target with no
/// family answers with an error.
async fn say_kinds(
    mut stream: UnixStream,
    kinds: Option<watch::Receiver<Vec<String>>>,
) -> io::Result<()> {
    let Some(mut kinds) = kinds else {
        let reply = Reply::Error {
            code: 0,
            detail: "this service performs a fixed set of kinds".to_owned(),
        };
        stream.write_all(&service::frame(&reply.encode())).await?;
        return stream.shutdown().await;
    };
    let mut closed = [0u8; 1];
    loop {
        let list = kinds.borrow_and_update().clone();
        stream
            .write_all(&service::frame(&Reply::Kinds(list).encode()))
            .await?;
        tokio::select! {
            changed = kinds.changed() => {
                if changed.is_err() {
                    return stream.shutdown().await;
                }
            }
            // The agent sends nothing more: a read that ends is it closing.
            _ = stream.read(&mut closed) => return Ok(()),
        }
    }
}

/// Reads one frame's message from `stream`.
pub async fn read_frame(stream: &mut UnixStream) -> io::Result<Vec<u8>> {
    let mut prefix = [0; 4];
    stream.read_exact(&mut prefix).await?;
    let len = service::frame_len(prefix)
        .ok_or_else(|| io::Error::new(io::ErrorKind::InvalidData, "a frame over the cap"))?;
    let mut message = vec![0; len];
    stream.read_exact(&mut message).await?;
    Ok(message)
}

/// The time now in microseconds since the Unix epoch, as deadlines count.
pub fn now_micros() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_micros() as u64
}

async fn blocking<R: Send + 'static>(f: impl FnOnce() -> R + Send + 'static) -> io::Result<R> {
    tokio::task::spawn_blocking(f)
        .await
        .map_err(|e| io::Error::other(format!("the target panicked: {e}")))
}
