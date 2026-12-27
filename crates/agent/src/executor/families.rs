//! Families of kinds (#382): a service the operator gives a prefix of kinds,
//! such as `ninelives:app/vm-`, says which kinds under it it performs now,
//! and says it again each time that changes. NineLives runs one per machine
//! for the VMs that machine runs, which start, stop and move while the agent
//! runs.
//!
//! The node performs the kinds each service last said. A list that breaks
//! the rules, a kind outside the prefix, out of order or not a kind, is a
//! broken service: it is logged and taken as none. A service that goes away
//! keeps its last list for [`KEEP_LIST`] while the agent connects again, so a
//! restart moves nothing; after that its list is empty.
//!
//! What the node performs is in its facts and its `nodes` entry, and a
//! change wakes whatever waits on [`changes`]: the agent reads every
//! workload again, so one whose kind appeared is claimed and one whose kind
//! went is let go.

use std::collections::{BTreeMap, BTreeSet};
use std::path::{Path, PathBuf};
use std::sync::OnceLock;
use std::time::Duration;

use felixd_core::output;
use felixd_core::service::{self, Call, Reply};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::UnixStream;
use tokio::sync::watch;

/// How long a service's last list is kept once its connection breaks.
pub const KEEP_LIST: Duration = Duration::from_secs(10);

/// How long between tries to connect to a service again.
const RECONNECT: Duration = Duration::from_millis(500);

/// Each family's kinds now, by its prefix.
fn live() -> &'static watch::Sender<BTreeMap<String, BTreeSet<String>>> {
    static LIVE: OnceLock<watch::Sender<BTreeMap<String, BTreeSet<String>>>> = OnceLock::new();
    LIVE.get_or_init(|| watch::channel(BTreeMap::new()).0)
}

/// Every kind a family's service performs now.
pub fn current() -> BTreeSet<String> {
    live().borrow().values().flatten().cloned().collect()
}

/// Whether a family's service performs `kind` now.
pub fn performs(kind: &str) -> bool {
    live().borrow().values().any(|kinds| kinds.contains(kind))
}

/// Changes whenever a family's kinds do.
pub fn changes() -> watch::Receiver<BTreeMap<String, BTreeSet<String>>> {
    live().subscribe()
}

fn set(prefix: &str, kinds: BTreeSet<String>) {
    live().send_if_modified(|all| {
        let now = all.entry(prefix.to_owned()).or_default();
        if *now == kinds {
            return false;
        }
        tracing::info!(family = prefix, ?kinds, "a family's kinds changed");
        *now = kinds;
        true
    });
}

/// The kinds `list` says, if it keeps the rules for `prefix`.
pub fn checked(prefix: &str, list: &[String]) -> Result<BTreeSet<String>, String> {
    if list.len() > service::MAX_KINDS {
        return Err(format!("{} kinds, over {}", list.len(), service::MAX_KINDS));
    }
    for pair in list.windows(2) {
        if pair[0] >= pair[1] {
            return Err(format!("{} is not before {}", pair[0], pair[1]));
        }
    }
    for kind in list {
        if !kind.starts_with(prefix) {
            return Err(format!("{kind} is not under {prefix}"));
        }
        output::validate_effect_kind(kind).map_err(|e| format!("{kind}: {e}"))?;
    }
    Ok(list.iter().cloned().collect())
}

/// Starts following each family's service.
pub(crate) fn start(services: &super::services::Services) {
    for (prefix, socket) in services.families() {
        set(prefix, BTreeSet::new());
        tokio::spawn(follow(prefix.to_owned(), socket.clone()));
    }
}

/// Follows the service on `socket` for the kinds under `prefix`, for as long
/// as the agent runs.
async fn follow(prefix: String, socket: PathBuf) {
    let mut lost_since: Option<tokio::time::Instant> = None;
    let mut warned = false;
    loop {
        match listen(&prefix, &socket, &mut lost_since).await {
            Ok(()) => {}
            Err(error) if !warned => {
                tracing::warn!(family = prefix, socket = %socket.display(), %error, "a family's service cannot be followed; trying again");
                warned = true;
            }
            Err(_) => {}
        }
        let since = *lost_since.get_or_insert_with(tokio::time::Instant::now);
        if since.elapsed() >= KEEP_LIST {
            set(&prefix, BTreeSet::new());
        }
        tokio::time::sleep(RECONNECT).await;
    }
}

/// One connection: asks for the kinds and takes each list until it ends.
async fn listen(
    prefix: &str,
    socket: &Path,
    lost_since: &mut Option<tokio::time::Instant>,
) -> std::io::Result<()> {
    let mut stream = tokio::time::timeout(RECONNECT, UnixStream::connect(socket))
        .await
        .map_err(|_| std::io::Error::new(std::io::ErrorKind::TimedOut, "connecting"))??;
    stream
        .write_all(&service::frame(&Call::Kinds.encode()))
        .await?;
    loop {
        // Waiting for the next list: once the list is old enough, empty it.
        let read = async {
            let mut prefix_bytes = [0; 4];
            stream.read_exact(&mut prefix_bytes).await?;
            let len = service::frame_len(prefix_bytes).ok_or_else(|| {
                std::io::Error::new(std::io::ErrorKind::InvalidData, "a frame over the cap")
            })?;
            let mut message = vec![0; len];
            stream.read_exact(&mut message).await?;
            Ok::<_, std::io::Error>(message)
        };
        let message = read.await?;
        *lost_since = None;
        match Reply::decode(&message) {
            Ok(Reply::Kinds(list)) => match checked(prefix, &list) {
                Ok(kinds) => set(prefix, kinds),
                Err(why) => {
                    tracing::warn!(family = prefix, %why, "a family's service said a broken list; taking it as none");
                    set(prefix, BTreeSet::new());
                }
            },
            Ok(other) => {
                set(prefix, BTreeSet::new());
                return Err(std::io::Error::new(
                    std::io::ErrorKind::InvalidData,
                    format!("answered the list of kinds with {other:?}; it cannot serve a family"),
                ));
            }
            Err(error) => {
                set(prefix, BTreeSet::new());
                return Err(std::io::Error::new(
                    std::io::ErrorKind::InvalidData,
                    format!("a list that does not read: {error}"),
                ));
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_list_outside_its_prefix_out_of_order_or_not_kinds_is_broken() {
        let list = |kinds: &[&str]| kinds.iter().map(|k| (*k).to_owned()).collect::<Vec<_>>();
        let prefix = "nl:app/vm-";
        assert_eq!(
            checked(prefix, &list(&["nl:app/vm-1@0.1.0", "nl:app/vm-2@0.1.0"])).unwrap(),
            BTreeSet::from([
                "nl:app/vm-1@0.1.0".to_owned(),
                "nl:app/vm-2@0.1.0".to_owned()
            ])
        );
        assert!(checked(prefix, &[]).unwrap().is_empty());
        assert!(checked(prefix, &list(&["nl:app/other@0.1.0"])).is_err());
        assert!(checked(prefix, &list(&["nl:app/vm-2@0.1.0", "nl:app/vm-1@0.1.0"])).is_err());
        assert!(checked(prefix, &list(&["nl:app/vm-1@0.1.0", "nl:app/vm-1@0.1.0"])).is_err());
        assert!(checked(prefix, &list(&["nl:app/vm-1"])).is_err());
    }
}
