//! What the executor acts on, and the fencing token it hands each target.
//!
//! The response stream fences the log: a stale holder's start or response is
//! refused once the next holder's claim is on. It does not fence the world.
//! A holder frozen after its start landed and before it performed the
//! request can still act once it wakes, after the next holder has answered
//! the request `unknown`. So every target an effect acts on is handed a
//! [`Token`], the workload it acts for and the holder's epoch, and checks it
//! itself: it keeps the highest epoch it has seen for each workload, refuses
//! a lower one, and raises its own on a higher one. The next holder raises
//! every fenced target the node acts on to its epoch for the workload ([`Targets::fence`]) before
//! it answers anything or performs anything, so once it has, nothing the
//! stale holder sends is acted on.
//!
//! The only fenced target this build has is [`TestTarget`], which the tests
//! turn on with the `test-target` fault and drive with [`TEST_ACTUATE`]. A
//! real target, a hypervisor, a disk array or a BMC, keeps its epoch in its
//! own store and does the same compare-and-raise atomically with the action.

use std::fs::{File, OpenOptions};
use std::io::{self, BufRead, BufReader, Write};
use std::path::{Path, PathBuf};

use felixd_core::output::Requested;
use felixd_core::response::Outcome;

/// A request the test target acts on: it records the action, in the order
/// performed, unless the request's epoch is below the target's for the
/// workload. It takes no body and no credential, and answers `ok` with the
/// epoch it acted at, 8 bytes big endian. It is not safe to perform again,
/// so the executor writes a start before it.
pub const TEST_ACTUATE: &str = "felixd:test/actuate@0.1.0";

/// The `error` code for a request its target refused: the target has seen
/// a later holder's epoch for the workload, so this holder is stale.
pub const FENCED: u32 = 3;

/// What an actuation carries to its target: the workload it acts for, as
/// `namespace/id`, and the epoch of the holder that sends it.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Token {
    pub domain: String,
    pub epoch: u64,
}

/// A target refused a token: it has seen `at`, a later epoch, for the
/// workload.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Fenced {
    pub at: u64,
}

/// The fenced targets a node's executor can act on.
#[derive(Clone, Debug, Default)]
pub struct Targets {
    test: Option<TestTarget>,
}

impl Targets {
    /// No fenced target: the kinds this build serves act on none.
    pub fn none() -> Targets {
        Targets::default()
    }

    /// The test target at `target`.
    pub fn with_test(target: TestTarget) -> Targets {
        Targets { test: Some(target) }
    }

    /// Whether a target here performs `kind`.
    pub fn serves(&self, kind: &str) -> bool {
        kind == TEST_ACTUATE && self.test.is_some()
    }

    /// Raises every fenced target here to `token`'s epoch for its
    /// workload, or finds one already past it. A holder does this once it
    /// has claimed the response stream and before it answers or performs
    /// anything. It fences them all, not only those of the kinds the spec
    /// binds now: an upgrade can bind another kind, and a request a stale
    /// holder started under it must meet a fenced target too.
    pub fn fence(&self, token: &Token) -> io::Result<Result<(), Fenced>> {
        match &self.test {
            Some(target) => target.fence(token),
            None => Ok(Ok(())),
        }
    }

    /// Performs `requested`, a request of a kind a target here performs,
    /// under `token`. `action` names the request in the target's record.
    pub(crate) fn act(&self, requested: &Requested<'_>, token: &Token, action: &str) -> Outcome {
        let Some(target) = self
            .test
            .as_ref()
            .filter(|_| requested.kind == TEST_ACTUATE)
        else {
            return Outcome::Error {
                code: super::NOT_SERVED,
                detail: format!("no executor on this node performs {}", requested.kind),
            };
        };
        if requested.credential.is_some() {
            return Outcome::Error {
                code: super::NO_CREDENTIAL,
                detail: format!("{TEST_ACTUATE} takes no credential"),
            };
        }
        match target.act(token, action) {
            Ok(Ok(())) => Outcome::Ok(token.epoch.to_be_bytes().to_vec()),
            Ok(Err(Fenced { at })) => Outcome::Error {
                code: FENCED,
                detail: format!(
                    "the target is fenced at epoch {at} for {}, above this holder's {}",
                    token.domain, token.epoch
                ),
            },
            // It may have written the action and failed after: the target
            // cannot say whether it acted.
            Err(error) => {
                tracing::warn!(%error, action, "the test target failed");
                Outcome::Unknown
            }
        }
    }
}

/// A fenced target that keeps its state in a directory, so the agents of
/// one test, separate processes on one machine, share it. It keeps the
/// highest epoch it has seen for each workload in `fences`, and a line in
/// `log` for each fence, action and refusal, under an exclusive lock on
/// `lock`, so each compare-and-raise and the action it allows are one step.
#[derive(Clone, Debug)]
pub struct TestTarget {
    dir: PathBuf,
}

/// A line of the test target's log.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Entry {
    /// A holder raised the target to `epoch` for `domain`.
    Fenced { domain: String, epoch: u64 },
    /// The target acted on `action` for `domain` at `epoch`.
    Performed {
        domain: String,
        epoch: u64,
        action: String,
    },
    /// The target refused `action` for `domain` at `epoch`, being at `at`.
    Refused {
        domain: String,
        epoch: u64,
        at: u64,
        action: String,
    },
}

impl TestTarget {
    /// The test target in `dir`, made when first used.
    pub fn at(dir: impl Into<PathBuf>) -> TestTarget {
        TestTarget { dir: dir.into() }
    }

    /// The test target the nodes of `namespace` share: a directory under
    /// the system's temporary directory named for it, so a test and its
    /// agents find the same one.
    pub fn for_namespace(namespace: &str) -> TestTarget {
        TestTarget::at(std::env::temp_dir().join(format!("felixd-target-{namespace}")))
    }

    pub fn dir(&self) -> &Path {
        &self.dir
    }

    /// Raises the target to `token`'s epoch for its workload, unless it is
    /// already past it. An equal epoch is the same holder again.
    pub fn fence(&self, token: &Token) -> io::Result<Result<(), Fenced>> {
        self.locked(|fences, log| {
            let at = fences.get(&token.domain).copied().unwrap_or(0);
            if token.epoch < at {
                return Ok(Err(Fenced { at }));
            }
            if token.epoch > at {
                fences.insert(token.domain.clone(), token.epoch);
                log.push(Entry::Fenced {
                    domain: token.domain.clone(),
                    epoch: token.epoch,
                });
            }
            Ok(Ok(()))
        })
    }

    /// Acts on `action` under `token`: refuses it if the target is past
    /// the token's epoch for its workload, and otherwise raises the target
    /// to the epoch and records the action, as one step.
    pub fn act(&self, token: &Token, action: &str) -> io::Result<Result<(), Fenced>> {
        self.locked(|fences, log| {
            let at = fences.get(&token.domain).copied().unwrap_or(0);
            if token.epoch < at {
                log.push(Entry::Refused {
                    domain: token.domain.clone(),
                    epoch: token.epoch,
                    at,
                    action: action.to_owned(),
                });
                return Ok(Err(Fenced { at }));
            }
            fences.insert(token.domain.clone(), token.epoch);
            log.push(Entry::Performed {
                domain: token.domain.clone(),
                epoch: token.epoch,
                action: action.to_owned(),
            });
            Ok(Ok(()))
        })
    }

    /// Every fence, action and refusal, in the order the target took them.
    pub fn log(&self) -> io::Result<Vec<Entry>> {
        let file = match File::open(self.dir.join("log")) {
            Ok(file) => file,
            Err(error) if error.kind() == io::ErrorKind::NotFound => return Ok(Vec::new()),
            Err(error) => return Err(error),
        };
        BufReader::new(file)
            .lines()
            .map(|line| parse_entry(&line?))
            .collect()
    }

    /// Runs `step` on the fences and the entries it adds, under the lock,
    /// then writes them back.
    fn locked<T>(
        &self,
        step: impl FnOnce(
            &mut std::collections::BTreeMap<String, u64>,
            &mut Vec<Entry>,
        ) -> io::Result<T>,
    ) -> io::Result<T> {
        std::fs::create_dir_all(&self.dir)?;
        let lock = OpenOptions::new()
            .create(true)
            .truncate(false)
            .write(true)
            .open(self.dir.join("lock"))?;
        lock.lock()?;
        let fences_path = self.dir.join("fences");
        let mut fences = std::collections::BTreeMap::new();
        match File::open(&fences_path) {
            Ok(file) => {
                for line in BufReader::new(file).lines() {
                    let line = line?;
                    let (epoch, domain) = line.split_once('\t').ok_or_else(|| bad(&line))?;
                    fences.insert(domain.to_owned(), epoch.parse().map_err(|_| bad(&line))?);
                }
            }
            Err(error) if error.kind() == io::ErrorKind::NotFound => {}
            Err(error) => return Err(error),
        }
        let before = fences.clone();
        let mut added = Vec::new();
        let result = step(&mut fences, &mut added)?;
        if fences != before {
            let staged = self.dir.join("fences.new");
            let mut file = File::create(&staged)?;
            for (domain, epoch) in &fences {
                writeln!(file, "{epoch}\t{domain}")?;
            }
            file.sync_all()?;
            std::fs::rename(&staged, &fences_path)?;
        }
        if !added.is_empty() {
            let mut log = OpenOptions::new()
                .create(true)
                .append(true)
                .open(self.dir.join("log"))?;
            for entry in &added {
                writeln!(log, "{}", format_entry(entry))?;
            }
            log.sync_all()?;
        }
        drop(lock);
        Ok(result)
    }
}

fn format_entry(entry: &Entry) -> String {
    match entry {
        Entry::Fenced { domain, epoch } => format!("fenced\t{epoch}\t{domain}"),
        Entry::Performed {
            domain,
            epoch,
            action,
        } => format!("performed\t{epoch}\t{domain}\t{action}"),
        Entry::Refused {
            domain,
            epoch,
            at,
            action,
        } => format!("refused\t{epoch}\t{domain}\t{action}\t{at}"),
    }
}

fn parse_entry(line: &str) -> io::Result<Entry> {
    let fields: Vec<&str> = line.split('\t').collect();
    let number = |s: &str| s.parse::<u64>().map_err(|_| bad(line));
    match fields[..] {
        ["fenced", epoch, domain] => Ok(Entry::Fenced {
            domain: domain.to_owned(),
            epoch: number(epoch)?,
        }),
        ["performed", epoch, domain, action] => Ok(Entry::Performed {
            domain: domain.to_owned(),
            epoch: number(epoch)?,
            action: action.to_owned(),
        }),
        ["refused", epoch, domain, action, at] => Ok(Entry::Refused {
            domain: domain.to_owned(),
            epoch: number(epoch)?,
            at: number(at)?,
            action: action.to_owned(),
        }),
        _ => Err(bad(line)),
    }
}

fn bad(line: &str) -> io::Error {
    io::Error::new(
        io::ErrorKind::InvalidData,
        format!("not a test target line: {line:?}"),
    )
}

#[cfg(test)]
mod tests;
