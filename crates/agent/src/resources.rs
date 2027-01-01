//! The cores, memory, NUMA topology, and accelerators a node may use,
//! discovered once when it starts and said in its facts and `nodes` entry
//! ([`Resources`], #82).
//!
//! Cores are what the standard library says the process may run at once,
//! which follows the CPU affinity mask and a cgroup's CPU quota. Memory is
//! the machine's `MemTotal` from `/proc/meminfo`, or a cgroup's limit where
//! it is lower (cgroup v2's `memory.max`, else v1's
//! `memory.limit_in_bytes`). NUMA node count is read from
//! `/sys/devices/system/node/online` (falling back to counting `node<N>`
//! directories), and accelerators are discovered from `/sys/bus/pci/devices`
//! by PCI class code. Where it can't read one, the node leaves it out.

use std::collections::{BTreeMap, BTreeSet};
use std::path::Path;

use felixd_core::node::{Accelerator, MAX_ACCELERATORS, Resources};

const MEMINFO: &str = "/proc/meminfo";
const BOOT_ID: &str = "/proc/sys/kernel/random/boot_id";
const CGROUP_V2_MAX: &str = "/sys/fs/cgroup/memory.max";
const CGROUP_V1_LIMIT: &str = "/sys/fs/cgroup/memory/memory.limit_in_bytes";
const SYS_NODE_DIR: &str = "/sys/devices/system/node";
const SYS_PCI_DEVICES: &str = "/sys/bus/pci/devices";

/// PCI vendor IDs whose VGA / Display controllers (`0x0300` / `0x0380`) represent
/// discrete GPUs rather than virtual/BMC framebuffers.
const DISCRETE_GPU_VENDORS: &[&str] = &["10de", "1002"];
/// Intel vendor ID (`0x0380` display controller for discrete Intel Data Center GPUs).
const INTEL_VENDOR: &str = "8086";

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
    let numa_nodes = discover_numa_nodes(Path::new(SYS_NODE_DIR));
    let accelerators = discover_accelerators(Path::new(SYS_PCI_DEVICES));
    Resources {
        cores,
        memory_bytes,
        numa_nodes,
        accelerators,
    }
}

/// The machine this node runs on (#82): an id from the running kernel's
/// boot id, which every process on the machine reads alike, in a container
/// or not, and which a reboot changes. `None` where the kernel says none.
pub(crate) fn machine() -> Option<String> {
    let boot_id = std::fs::read_to_string(BOOT_ID).ok()?;
    (!boot_id.trim().is_empty()).then(|| felixd_core::node::machine_id(&boot_id))
}

/// Counts online NUMA nodes under `sys_node_dir` (Linux
/// `/sys/devices/system/node`). Prefers the `online` node-list file and falls
/// back to counting `node<N>` directories when `online` is absent. Returns
/// `None` when the directory is missing or yields zero nodes.
pub(crate) fn discover_numa_nodes(sys_node_dir: &Path) -> Option<u32> {
    if let Ok(online) = std::fs::read_to_string(sys_node_dir.join("online"))
        && let Some(count) = parse_node_list(&online)
    {
        return Some(count);
    }
    let entries = std::fs::read_dir(sys_node_dir).ok()?;
    let mut ids = BTreeSet::new();
    for entry in entries.flatten() {
        let name = entry.file_name();
        let Some(name) = name.to_str() else {
            continue;
        };
        if let Some(rest) = name.strip_prefix("node")
            && !rest.is_empty()
            && rest.bytes().all(|b| b.is_ascii_digit())
            && let Ok(id) = rest.parse::<u32>()
        {
            ids.insert(id);
        }
    }
    u32::try_from(ids.len()).ok().filter(|&n| n > 0)
}

/// Parses a Linux sysfs node list such as `"0"`, `"0-1"`, or `"0,2-3"` into
/// the number of distinct online NUMA nodes.
fn parse_node_list(text: &str) -> Option<u32> {
    let trimmed = text.trim();
    if trimmed.is_empty() {
        return None;
    }
    let mut nodes = BTreeSet::new();
    for part in trimmed.split(',') {
        let part = part.trim();
        if part.is_empty() {
            return None;
        }
        if let Some((start, end)) = part.split_once('-') {
            let start: u32 = start.trim().parse().ok()?;
            let end: u32 = end.trim().parse().ok()?;
            if start > end || end - start > 4096 {
                return None;
            }
            for id in start..=end {
                nodes.insert(id);
            }
        } else {
            let id: u32 = part.parse().ok()?;
            nodes.insert(id);
        }
    }
    u32::try_from(nodes.len()).ok().filter(|&n| n > 0)
}

/// Discovers PCI accelerators under `pci_devices_dir` (Linux
/// `/sys/bus/pci/devices`), aggregating matching devices by
/// `(kind, vendor, device)` in sorted order and capping to
/// [`MAX_ACCELERATORS`]. Returns an empty list on non-Linux or virtualized
/// hosts without PCI sysfs entries.
pub(crate) fn discover_accelerators(pci_devices_dir: &Path) -> Vec<Accelerator> {
    let Ok(entries) = std::fs::read_dir(pci_devices_dir) else {
        return Vec::new();
    };
    let mut grouped: BTreeMap<(String, Option<String>, Option<String>), u32> = BTreeMap::new();
    for entry in entries.flatten() {
        let path = entry.path();
        let Ok(class_text) = std::fs::read_to_string(path.join("class")) else {
            continue;
        };
        let Some(class) = parse_pci_hex_u32(&class_text) else {
            continue;
        };
        let vendor = std::fs::read_to_string(path.join("vendor"))
            .ok()
            .and_then(|s| normalize_pci_id(&s));
        let device = std::fs::read_to_string(path.join("device"))
            .ok()
            .and_then(|s| normalize_pci_id(&s));
        let Some(kind) = classify_pci_device(class, vendor.as_deref()) else {
            continue;
        };
        let count = grouped
            .entry((kind.to_owned(), vendor, device))
            .or_insert(0);
        *count = count.saturating_add(1);
    }
    grouped
        .into_iter()
        .take(MAX_ACCELERATORS)
        .map(|((kind, vendor, device), count)| Accelerator {
            kind,
            vendor,
            device,
            count,
        })
        .collect()
}

/// Classifies a 24-bit PCI class code (`0xBBSSPP`) into an accelerator kind,
/// ignoring standard NICs, storage controllers, and virtual/BMC VGA adapters.
fn classify_pci_device(class: u32, vendor: Option<&str>) -> Option<&'static str> {
    let base = (class >> 16) & 0xff;
    let sub = (class >> 8) & 0xff;
    match (base, sub) {
        // 3D controller (e.g. datacenter GPUs like NVIDIA H100/A100, AMD MI300).
        (0x03, 0x02) => Some("gpu"),
        // VGA or Display controller from known discrete GPU vendors (excluding
        // virtual hypervisor / BMC VGA devices).
        (0x03, 0x00) | (0x03, 0x80)
            if vendor.is_some_and(|v| DISCRETE_GPU_VENDORS.contains(&v)) =>
        {
            Some("gpu")
        }
        (0x03, 0x80) if vendor == Some(INTEL_VENDOR) => Some("gpu"),
        // PCI-SIG Processing Accelerator (TPUs, NPUs, FPGAs, DPU accelerators).
        (0x12, _) => Some("accelerator"),
        // Co-processor (e.g. crypto / QAT / DPU offload functions).
        (0x0b, 0x40) => Some("coprocessor"),
        _ => None,
    }
}

fn parse_pci_hex_u32(text: &str) -> Option<u32> {
    let trimmed = text.trim();
    let hex = trimmed
        .strip_prefix("0x")
        .or_else(|| trimmed.strip_prefix("0X"))?;
    u32::from_str_radix(hex, 16).ok()
}

fn normalize_pci_id(text: &str) -> Option<String> {
    let trimmed = text.trim();
    let hex = trimmed
        .strip_prefix("0x")
        .or_else(|| trimmed.strip_prefix("0X"))
        .unwrap_or(trimmed);
    if hex.is_empty() || hex.len() > 8 || !hex.bytes().all(|b| b.is_ascii_hexdigit()) {
        return None;
    }
    Some(hex.to_ascii_lowercase())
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
