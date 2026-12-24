#![doc = include_str!("../README.md")]

use std::io;
use std::sync::Arc;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use felixd_core::service::{self, Call, Perform, Reply};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{UnixListener, UnixStream};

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
    /// [`Reply::Fenced`] for a lower one. It deduplicates on `call.key`, and
    /// checks that what the body acts on belongs to `call.tenant`.
    fn perform(&self, call: &Perform) -> Reply;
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
    };
    stream.write_all(&service::frame(&reply.encode())).await?;
    stream.shutdown().await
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
