//! The cores and memory a node may use, discovered once when it starts and
//! said in its facts and `nodes` entry ([`Resources`]).
//!
//! Cores are what the standard library says the process may run at once,
//! which follows the CPU affinity mask and a cgroup's CPU quota. Memory is
//! the machine's `MemTotal` from `/proc/meminfo`, or a cgroup's limit where
//! it is lower (cgroup v2's `memory.max`, else v1's
//! `memory.limit_in_bytes`). Where it can't read one, the node leaves it out.

use felixd_core::node::Resources;

const MEMINFO: &str = "/proc/meminfo";
const CGROUP_V2_MAX: &str = "/sys/fs/cgroup/memory.max";
const CGROUP_V1_LIMIT: &str = "/sys/fs/cgroup/memory/memory.limit_in_bytes";

/// What this node may use, read now.
pub(crate) fn discover() -> Resources {
    let cores = std::thread::available_parallelism()
        .ok()
        .and_then(|n| u32::try_from(n.get()).ok());
    let read = |path: &str| std::fs::read_to_string(path).ok();
    let limit = read(CGROUP_V2_MAX)
        .as_deref()
        .and_then(cgroup_limit)
        .or_else(|| read(CGROUP_V1_LIMIT).as_deref().and_then(cgroup_limit));
    let memory_bytes = memory(read(MEMINFO).as_deref().and_then(mem_total), limit);
    Resources {
        cores,
        memory_bytes,
    }
}

/// The lower of the machine's memory and a cgroup limit, or whichever is
/// known.
fn memory(total: Option<u64>, limit: Option<u64>) -> Option<u64> {
    match (total, limit) {
        (Some(total), Some(limit)) => Some(total.min(limit)),
        (total, limit) => total.or(limit),
    }
}

/// `MemTotal` from `/proc/meminfo`, in bytes.
fn mem_total(meminfo: &str) -> Option<u64> {
    let line = meminfo.lines().find(|l| l.starts_with("MemTotal:"))?;
    let mut words = line["MemTotal:".len()..].split_whitespace();
    let amount: u64 = words.next()?.parse().ok()?;
    match words.next() {
        Some("kB") => amount.checked_mul(1024),
        None => Some(amount),
        Some(_) => None,
    }
}

/// A cgroup memory limit in bytes. `max` (v2) is no limit, and so is v1's
/// "no limit", a number near `i64::MAX` rounded to the page size.
fn cgroup_limit(value: &str) -> Option<u64> {
    let value = value.trim();
    if value == "max" {
        return None;
    }
    let bytes: u64 = value.parse().ok()?;
    (bytes > 0 && bytes < (1 << 62)).then_some(bytes)
}

#[cfg(test)]
mod tests;
