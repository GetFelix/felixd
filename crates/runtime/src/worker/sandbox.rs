//! The sandbox a worker puts itself in on Linux (#379), at start, before it
//! reads a frame from the agent, so what it reports in `ready` is honest.
//!
//! In order: the parent-death signal, a raised `oom_score_adj`,
//! `no_new_privs`, a Landlock ruleset that grants nothing, and a seccomp
//! filter that kills the process on any system call outside a short list.
//! The worker opens nothing after start, so Landlock only matters if the
//! filter is wrong. Each step is best effort: what the kernel refuses is
//! reported as not applied, and `--workers required` refuses a worker that
//! lacks any of the three.

use felixd_core::worker::Sandbox;
use landlock::{
    ABI, Access, AccessFs, AccessNet, CompatLevel, Compatible, Ruleset, RulesetAttr, RulesetStatus,
    Scope,
};
use seccompiler::{
    BpfProgram, SeccompAction, SeccompCmpArgLen, SeccompCmpOp, SeccompCondition, SeccompFilter,
    SeccompRule, TargetArch,
};
use std::collections::BTreeMap;

/// What the kernel's OOM killer adds to the worker's badness, so it picks a
/// worker before the agent. A process may raise its own without privilege.
const OOM_SCORE_ADJ: &str = "500";

/// Puts this process in the sandbox. Call it on the main thread before any
/// other thread starts: Landlock applies to the calling thread and those it
/// starts after, and the seccomp filter is synced to every thread anyway.
pub fn apply() -> Sandbox {
    // The agent also closes the channel when it ends, which the worker reads
    // as EOF; the signal covers a worker that is busy in a call then.
    let _ = rustix::process::set_parent_process_death_signal(Some(rustix::process::Signal::KILL));
    let _ = std::fs::write("/proc/self/oom_score_adj", OOM_SCORE_ADJ);
    let no_new_privs = rustix::thread::set_no_new_privs(true).is_ok();
    let landlock = landlock();
    let seccomp = no_new_privs && seccomp().is_ok();
    Sandbox {
        no_new_privs,
        seccomp,
        landlock,
    }
}

/// A Landlock ruleset that handles every filesystem and network right this
/// crate knows, and scopes signals and abstract sockets to the worker, with
/// no rule that grants any. Whether the kernel enforced it.
fn landlock() -> bool {
    // The newest ABI this crate knows: best effort keeps what the kernel has.
    let abi = ABI::V10;
    let restricted = Ruleset::default()
        .set_compatibility(CompatLevel::BestEffort)
        .handle_access(AccessFs::from_all(abi))
        .and_then(|r| r.handle_access(AccessNet::from_all(abi)))
        .and_then(|r| r.scope(Scope::from_all(abi)))
        .and_then(|r| r.create())
        .and_then(|r| r.restrict_self());
    // A kernel before the network rights or the scopes still takes every
    // filesystem right, which is what the ruleset is for.
    match restricted {
        Ok(status) => status.ruleset != RulesetStatus::NotEnforced,
        Err(_) => false,
    }
}

#[cfg(target_arch = "x86_64")]
const ARCH: TargetArch = TargetArch::x86_64;
#[cfg(target_arch = "aarch64")]
const ARCH: TargetArch = TargetArch::aarch64;

/// The namespace flags `clone` may not carry.
const CLONE_NEW: u64 = (libc::CLONE_NEWNS
    | libc::CLONE_NEWCGROUP
    | libc::CLONE_NEWUTS
    | libc::CLONE_NEWIPC
    | libc::CLONE_NEWUSER
    | libc::CLONE_NEWPID
    | libc::CLONE_NEWNET) as u64;

/// Installs the filters on every thread, the allowlist last, since it does
/// not let a filter be installed after it.
fn seccomp() -> Result<(), seccompiler::Error> {
    let [allowed, clone3, opens] = filters()?;
    seccompiler::apply_filter_all_threads(&clone3)?;
    seccompiler::apply_filter_all_threads(&opens)?;
    seccompiler::apply_filter_all_threads(&allowed)
}

/// The calls that open a path.
#[cfg(target_arch = "x86_64")]
const OPENS: &[i64] = &[libc::SYS_open, libc::SYS_openat, libc::SYS_openat2];
#[cfg(target_arch = "aarch64")]
const OPENS: &[i64] = &[libc::SYS_openat, libc::SYS_openat2];

/// The worker's filters. The first lets the calls the worker makes through
/// and kills the process on any other. The second makes `clone3` fail with
/// `ENOSYS`, since a filter cannot read its flags, which sit in memory, so
/// the C library falls back to `clone`, whose flags it can read. The third
/// makes every open fail with `EACCES`, as Landlock would: the C library's
/// allocator reads `/proc/sys/vm/overcommit_memory` the first time it gives
/// memory back, and takes a refusal in its stride. Of several filters the
/// stricter answer wins, so the first lets `clone3` and the opens through.
pub(crate) fn filters() -> Result<[BpfProgram; 3], seccompiler::Error> {
    let only = |calls: &[i64], errno: i32| {
        SeccompFilter::new(
            calls.iter().map(|&call| (call, Vec::new())).collect(),
            SeccompAction::Allow,
            SeccompAction::Errno(errno.unsigned_abs()),
            ARCH,
        )
    };
    let allowed = SeccompFilter::new(
        allowed()?,
        SeccompAction::KillProcess,
        SeccompAction::Allow,
        ARCH,
    )?;
    let clone3 = only(&[libc::SYS_clone3], libc::ENOSYS)?;
    let opens = only(OPENS, libc::EACCES)?;
    Ok([allowed.try_into()?, clone3.try_into()?, opens.try_into()?])
}

/// Every system call the worker makes once it has started, found by tracing
/// the worker over the integration suite, and the conditions on its
/// arguments where it has any.
fn allowed() -> Result<BTreeMap<i64, Vec<SeccompRule>>, seccompiler::Error> {
    let arg = |index, op, value| SeccompCondition::new(index, SeccompCmpArgLen::Qword, op, value);
    let pid = u64::from(
        rustix::process::getpid()
            .as_raw_nonzero()
            .get()
            .unsigned_abs(),
    );
    let mut rules: BTreeMap<i64, Vec<SeccompRule>> = BTreeMap::new();
    for call in ANY_ARGS {
        rules.insert(*call, Vec::new());
    }
    // A thread, in the worker's own namespaces.
    rules.insert(
        libc::SYS_clone,
        vec![SeccompRule::new(vec![
            arg(
                0,
                SeccompCmpOp::MaskedEq(libc::CLONE_THREAD as u64),
                libc::CLONE_THREAD as u64,
            )?,
            arg(0, SeccompCmpOp::MaskedEq(CLONE_NEW), 0)?,
        ])?],
    );
    // Let through here; the other filters answer these with an error.
    rules.insert(libc::SYS_clone3, Vec::new());
    for open in OPENS {
        rules.insert(*open, Vec::new());
    }
    // A signal only to one of its own threads, as a trap or a panic sends.
    rules.insert(
        libc::SYS_tgkill,
        vec![SeccompRule::new(vec![arg(0, SeccompCmpOp::Eq, pid)?])?],
    );
    // Sealing a memory image, so no instance can change it.
    rules.insert(
        libc::SYS_fcntl,
        vec![SeccompRule::new(vec![arg(
            1,
            SeccompCmpOp::Eq,
            libc::F_ADD_SEALS as u64,
        )?])?],
    );
    // Naming its own threads.
    rules.insert(
        libc::SYS_prctl,
        vec![SeccompRule::new(vec![arg(
            0,
            SeccompCmpOp::Eq,
            libc::PR_SET_NAME as u64,
        )?])?],
    );
    Ok(rules)
}

/// The calls let through whatever their arguments.
const ANY_ARGS: &[i64] = &[
    // The channel.
    libc::SYS_read,
    libc::SYS_write,
    libc::SYS_readv,
    libc::SYS_writev,
    libc::SYS_recvfrom,
    libc::SYS_sendto,
    libc::SYS_recvmsg,
    libc::SYS_sendmsg,
    libc::SYS_close,
    // Ending the channel on a call it cannot answer.
    libc::SYS_shutdown,
    // Memory: wasmtime maps, protects and releases code, linear memories and
    // guard pages.
    libc::SYS_mmap,
    libc::SYS_munmap,
    libc::SYS_mprotect,
    libc::SYS_madvise,
    libc::SYS_mremap,
    libc::SYS_brk,
    // A module's initial memory image, which wasmtime keeps in an anonymous
    // file and maps copy-on-write into each instance.
    libc::SYS_memfd_create,
    // Threads. A wait with a timeout that is stopped and continued, as by
    // SIGSTOP or a frozen cgroup, goes on through `restart_syscall`.
    libc::SYS_futex,
    libc::SYS_restart_syscall,
    libc::SYS_sched_yield,
    // The C library's allocator sizes its arenas by the CPUs a thread may
    // run on, when a thread first allocates.
    libc::SYS_sched_getaffinity,
    libc::SYS_set_robust_list,
    libc::SYS_rseq,
    libc::SYS_gettid,
    libc::SYS_getpid,
    libc::SYS_exit,
    libc::SYS_exit_group,
    // Traps arrive as signals.
    libc::SYS_rt_sigaction,
    libc::SYS_rt_sigprocmask,
    libc::SYS_rt_sigreturn,
    libc::SYS_sigaltstack,
    // Code publication on aarch64.
    libc::SYS_membarrier,
    libc::SYS_getrandom,
    libc::SYS_clock_gettime,
];
