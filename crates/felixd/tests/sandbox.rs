//! The sandbox a worker puts itself in on Linux (#379): `felixd worker` with
//! the fault `sandbox-probe=N` applies it and then tries case N (see the
//! agent's `probe` module). What the filter lets through works; anything
//! else kills the process with `SIGSYS`, from the main thread and from a
//! second thread alike.
//!
//! Needs no broker.

#![cfg(target_os = "linux")]

use std::os::unix::process::ExitStatusExt;
use std::process::{Command, Output, Stdio};

/// `SIGSYS`, the signal seccomp kills a process with, on x86_64 and aarch64.
const SIGSYS: i32 = 31;

fn probe(case: u64) -> Output {
    Command::new(env!("CARGO_BIN_EXE_felixd"))
        .arg("worker")
        .env_clear()
        .env("FELIXD_FAULTS", format!("sandbox-probe={case}"))
        .stdin(Stdio::null())
        .output()
        .unwrap()
}

/// What the probe said it applied: no_new_privs, seccomp and Landlock.
fn applied(output: &Output) -> (bool, bool, bool) {
    let said = String::from_utf8_lossy(&output.stdout);
    let flags: Vec<bool> = said.split_whitespace().map(|f| f == "1").collect();
    assert_eq!(flags.len(), 3, "the probe said {said:?}");
    (flags[0], flags[1], flags[2])
}

/// The worker applies no_new_privs and its filter, and Landlock where the
/// kernel has it, and still runs a thread.
#[test]
fn a_worker_sandboxes_itself_and_still_runs_threads() {
    for case in [0, 1] {
        let output = probe(case);
        assert!(output.status.success(), "case {case}: {output:?}");
        let (no_new_privs, seccomp, landlock) = applied(&output);
        assert!(no_new_privs && seccomp, "case {case}: {output:?}");
        if !landlock {
            eprintln!("this kernel enforces no Landlock ruleset");
        }
    }
}

/// Opening a file, from the main thread or another, is refused with
/// `EACCES`, as Landlock would refuse it, so a C library that opens a file
/// it can do without carries on. Making a socket, starting a program and
/// signalling the agent each kill the worker.
#[test]
fn what_the_filter_does_not_list_is_refused_or_kills_the_worker() {
    for (case, what) in [
        (2, "opening a file"),
        (3, "opening a file from a second thread"),
    ] {
        let output = probe(case);
        assert!(!output.status.success(), "{what} worked: {output:?}");
        assert!(
            String::from_utf8_lossy(&output.stderr).contains("Permission denied"),
            "{what} was not refused: {output:?}"
        );
    }
    for (case, what) in [
        (4, "making a socket"),
        (5, "starting a program"),
        (6, "signalling its parent"),
    ] {
        let output = probe(case);
        assert_eq!(
            output.status.signal(),
            Some(SIGSYS),
            "{what} did not kill the worker: {output:?}"
        );
    }
}
