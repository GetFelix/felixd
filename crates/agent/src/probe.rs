//! The sandbox probe (#379): `felixd worker` run with the fault
//! `sandbox-probe=N` puts itself in the worker's sandbox, prints what it
//! applied, and then tries case N. A test runs it and checks that each
//! forbidden case kills the process or fails, and each allowed one works.
//! A build without the `faults` feature never runs it.

use anyhow::{Result, bail};

/// Prints `no_new_privs seccomp landlock`, each `1` or `0`, then tries:
///
/// - 0: nothing, and exits 0.
/// - 1: starts a thread and joins it, which the filter lets through.
/// - 2: opens a file.
/// - 3: opens a file from a second thread.
/// - 4: makes a socket.
/// - 5: starts a program.
/// - 6: sends its parent a signal.
pub(crate) fn run(case: u64) -> Result<()> {
    let applied = sandbox();
    println!(
        "{} {} {}",
        u8::from(applied.no_new_privs),
        u8::from(applied.seccomp),
        u8::from(applied.landlock)
    );
    match case {
        0 => {}
        1 => std::thread::spawn(|| 1 + 1)
            .join()
            .map(drop)
            .map_err(|_| anyhow::anyhow!("the thread panicked"))?,
        2 => drop(std::fs::File::open("/etc/hostname")?),
        3 => std::thread::spawn(|| std::fs::File::open("/etc/hostname").map(drop))
            .join()
            .map_err(|_| anyhow::anyhow!("the thread panicked"))??,
        4 => drop(std::os::unix::net::UnixDatagram::unbound()?),
        5 => drop(std::process::Command::new("/bin/true").status()?),
        6 => kill_parent()?,
        other => bail!("no sandbox probe case {other}"),
    }
    Ok(())
}

#[cfg(target_os = "linux")]
fn sandbox() -> felixd_core::worker::Sandbox {
    felixd_runtime::worker::sandbox::apply()
}

#[cfg(not(target_os = "linux"))]
fn sandbox() -> felixd_core::worker::Sandbox {
    felixd_core::worker::Sandbox::default()
}

#[cfg(target_os = "linux")]
fn kill_parent() -> Result<()> {
    let parent = rustix::process::getppid().ok_or_else(|| anyhow::anyhow!("no parent"))?;
    rustix::process::kill_process(parent, rustix::process::Signal::CONT)?;
    Ok(())
}

#[cfg(not(target_os = "linux"))]
fn kill_parent() -> Result<()> {
    bail!("not on Linux")
}
