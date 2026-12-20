//! `felixd run --upgrade-at`: a new module takes over a running workload at an
//! input offset. Inputs before it keep the old module, so the output stream
//! stays what an uninterrupted run of the two modules in turn would write, on
//! every node that resumes it.
//!
//! Needs a Felix broker; see `common`.

mod common;

use std::process::Stdio;
use std::time::Duration;

use common::{ID, INPUT, eventually, test_felix};
use felixd_core::spec::WorkloadSpec;
use felixd_core::{names, output, snapshot};

fn count(i: u64) -> Vec<u8> {
    i.to_be_bytes().to_vec()
}

/// The counter's total after each input: one per input, and two per input
/// once the `changed` build has the total at ten. `upgrade_at` counts inputs,
/// not offsets: upgrading at the 21st input from the plain build gives 1 to
/// 20, then 22, 24 and on.
fn totals(inputs: u64, upgrade_at: u64) -> Vec<u64> {
    let mut total = 0;
    (0..inputs)
        .map(|at| {
            total += if at >= upgrade_at && total >= 10 {
                2
            } else {
                1
            };
            total
        })
        .collect()
}

async fn written(t: &common::TestFelix, outputs: usize) -> Vec<u64> {
    let found = eventually("the outputs", Duration::from_secs(60), || async {
        let found = t.outputs(common::OUTPUT).await;
        (found.len() >= outputs).then_some(found)
    })
    .await;
    found
        .iter()
        .map(|(_, record)| {
            let (_, out) = output::decode(record).unwrap().output().unwrap();
            u64::from_be_bytes(out.payload.try_into().unwrap())
        })
        .collect()
}

#[tokio::test(flavor = "multi_thread")]
async fn a_module_takes_over_at_the_input_the_spec_names() {
    let Some(t) = test_felix().await else { return };
    t.submit("counter", &["--snapshot-every", "5", "--fuel", "40000000"])
        .await;
    // The spec names input offsets, and Felix 0.8 may start a new stream
    // past 0, so the 21st input is at `i0 + 20`.
    let i0 = t.first_offset(INPUT).await;
    let offset = |i: u64| (i0 + i).to_string();
    let mut agent = t.start_agent();
    t.publish_all(INPUT, (0..15).map(count)).await;
    assert_eq!(written(&t, 15).await, totals(15, 20));

    // The 15th input has run, so the new module cannot take over at the
    // 11th.
    let changed = felixd_testkit::workload_with("counter", &["changed"]);
    let behind = t.run(ID, &changed, INPUT, &["--upgrade-at", &offset(10)]);
    assert!(!behind.success());

    // One module has run, so there is nothing to roll back to.
    let (ok, said) = rollback(&t, &offset(20));
    assert!(!ok && said.contains("nothing to roll back to"), "{said}");

    // An upgrade names only the module, and keeps the cadence and limits
    // the workload was submitted with.
    assert!(
        t.run(ID, &changed, INPUT, &["--upgrade-at", &offset(20)])
            .success()
    );
    let upgraded = t.spec().await;
    assert_eq!(upgraded.snapshot_every, 5);
    assert_eq!(upgraded.limits.fuel_per_call, 40_000_000);
    t.publish_all(INPUT, (15..30).map(count)).await;
    assert_eq!(written(&t, 30).await, totals(30, 20));
    snapshot_from(&t, i0 + 20).await;

    // A node that takes over resumes from a snapshot of the old module and
    // reaches the upgrade on its own.
    agent.kill();
    let mut second = t.start_agent();
    t.publish_all(INPUT, (30..40).map(count)).await;
    assert_eq!(written(&t, 40).await, totals(40, 20));
    second.kill();

    let (ok, report) = t.check(&["--id", ID, "--complete"]);
    assert!(ok, "felixd check found problems:\n{report}");

    // Replay reaches the same state, whichever side of the upgrade it ends on.
    let replayed = |to: &str| {
        let out = t
            .felixd(&["replay", "--id", ID, "--to", to])
            .stdout(Stdio::piped())
            .output()
            .unwrap();
        assert!(out.status.success());
        String::from_utf8_lossy(&out.stdout).trim().to_owned()
    };
    assert_eq!(replayed(&offset(19)), r#"{"count":20}"#);
    assert_eq!(
        replayed(&offset(39)),
        format!(r#"{{"count":{}}}"#, totals(40, 20)[39])
    );

    // A rollback to the plain build is refused: it cannot restore the
    // changed build's snapshots, and rollback is forward-only (#102).
    let (ok, said) = rollback(&t, &offset(45));
    assert!(!ok && said.contains("cannot take over the state"), "{said}");

    // After a further upgrade to a build that counts by one again, a
    // rollback returns to the changed build at a later input, from the
    // modules cache, with no file given.
    let by_one = felixd_testkit::workload_with("counter", &["layout-v2"]);
    assert!(
        t.run(ID, &by_one, INPUT, &["--upgrade-at", &offset(45)])
            .success()
    );
    // A shadow run checks the module a rollback returns to, loaded by hash.
    let out = t
        .felixd(&[
            "run",
            "--id",
            ID,
            "--input",
            INPUT,
            "--rollback-at",
            &offset(50),
        ])
        .args(["--replication-factor", "1", "--shadow", "5", "--dry-run"])
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .output()
        .unwrap();
    let said = String::from_utf8_lossy(&out.stderr);
    assert!(
        out.status.success() && said.contains("outputs match"),
        "{said}"
    );
    let (ok, said) = rollback(&t, &offset(50));
    assert!(ok, "{said}");
    let changed_hash = felixd_core::module::hash(&changed);
    assert!(
        said.contains(&format!("rolling back to module {changed_hash}")),
        "{said}"
    );
    let rolled = t.spec().await;
    let last = rolled.upgrades.last().unwrap();
    assert_eq!(
        (last.at, last.module.as_str()),
        (i0 + 50, changed_hash.as_str())
    );
    assert_eq!(rolled.snapshot_every, 5);
    let _third = t.start_agent();
    t.publish_all(INPUT, (40..55).map(count)).await;
    let mut want = totals(45, 20);
    for at in 45..55 {
        let by = if at >= 50 { 2 } else { 1 };
        want.push(want.last().unwrap() + by);
    }
    assert_eq!(written(&t, 55).await, want);
    let (ok, report) = t.check(&["--id", ID, "--complete"]);
    assert!(ok, "felixd check found problems:\n{report}");
}

/// What `felixd run --rollback-at at` for workload `ID` did: whether it
/// succeeded, and its stderr.
fn rollback(t: &common::TestFelix, at: &str) -> (bool, String) {
    let out = t
        .felixd(&["run", "--id", ID, "--input", INPUT, "--rollback-at", at])
        .args(["--replication-factor", "1"])
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .output()
        .unwrap();
    (
        out.status.success(),
        String::from_utf8_lossy(&out.stderr).trim().to_owned(),
    )
}

/// The inputs of the snapshots on the stream.
async fn snapshots_taken(t: &common::TestFelix) -> Vec<u64> {
    t.read_all(common::SNAPSHOTS)
        .await
        .iter()
        .filter_map(|(_, r)| snapshot::decode(r).ok()?.taken())
        .map(|taken| taken.header.input_offset)
        .collect()
}

#[tokio::test(flavor = "multi_thread")]
async fn an_owner_on_the_old_spec_snapshots_nothing_once_an_upgrade_is_on_the_way() {
    let Some(t) = test_felix().await else { return };
    t.submit("counter", &["--snapshot-every", "5"]).await;
    // The spec names input offsets, and Felix 0.8 may start a new stream
    // past 0, so the 21st input is at `i0 + 20`.
    let i0 = t.first_offset(INPUT).await;
    let offset = |i: u64| (i0 + i).to_string();
    let _agent = t.start_agent();
    t.publish_all(INPUT, (0..15).map(count)).await;
    assert_eq!(written(&t, 15).await, totals(15, u64::MAX));

    // The submit writes its upgrade record and stops before the spec, as
    // when the old owner has not yet seen the spec: it keeps running the
    // old module past the 21st input, and must not snapshot there.
    let changed = felixd_testkit::workload_with("counter", &["changed"]);
    let dir = std::env::temp_dir().join(format!("felixd-{}", t.settings.namespace));
    std::fs::create_dir_all(&dir).unwrap();
    let path = dir.join("changed.wasm");
    std::fs::write(&path, &changed).unwrap();
    let stopped = t
        .felixd(&[
            "run",
            "--id",
            ID,
            "--input",
            INPUT,
            "--upgrade-at",
            &offset(20),
        ])
        .args([
            "--replication-factor",
            &common::replication_factor().to_string(),
        ])
        .arg(&path)
        .env("FELIXD_FAULTS", "stop-after-upgrade-record=1")
        .status()
        .unwrap();
    assert!(!stopped.success());
    t.publish_all(INPUT, (15..30).map(count)).await;
    assert_eq!(written(&t, 30).await, totals(30, u64::MAX));
    tokio::time::sleep(Duration::from_secs(2)).await;
    let late: Vec<u64> = snapshots_taken(&t)
        .await
        .into_iter()
        .filter(|&at| at >= i0 + 20)
        .collect();
    assert!(
        late.is_empty(),
        "the old module snapshotted inputs {late:?}"
    );

    // The spec that names an upgrade is written after the record, so its
    // owner snapshots again. A setting the upgrade names replaces the
    // spec's, and the rest are kept.
    assert!(
        t.run(
            ID,
            &changed,
            INPUT,
            &["--upgrade-at", &offset(40), "--snapshot-fuel", "600000000"]
        )
        .success()
    );
    let upgraded = t.spec().await;
    assert_eq!(upgraded.snapshot_every, 5);
    assert_eq!(upgraded.limits.snapshot_fuel, 600_000_000);
    t.publish_all(INPUT, (30..50).map(count)).await;
    assert_eq!(written(&t, 50).await, totals(50, 40));
    snapshot_from(&t, i0 + 40).await;
}

/// Waits for a snapshot of input offset `at` or later.
async fn snapshot_from(t: &common::TestFelix, at: u64) {
    eventually(
        "a snapshot after the upgrade",
        Duration::from_secs(60),
        || async {
            snapshots_taken(t)
                .await
                .iter()
                .any(|&taken| taken >= at)
                .then_some(())
        },
    )
    .await;
}

/// What `felixd run --dry-run` for `module` as workload `ID` printed, with
/// `args`: whether it succeeded, stdout and stderr.
fn dry_run(t: &common::TestFelix, module: &[u8], args: &[&str]) -> (bool, String, String) {
    let dir = std::env::temp_dir().join(format!("felixd-{}", t.settings.namespace));
    std::fs::create_dir_all(&dir).unwrap();
    let path = dir.join(format!("{}.wasm", felixd_core::module::hash(module)));
    std::fs::write(&path, module).unwrap();
    let out = t
        .felixd(&["run", "--id", ID, "--input", INPUT, "--dry-run"])
        .args(["--replication-factor", "1"])
        .args(args)
        .arg(&path)
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .output()
        .unwrap();
    (
        out.status.success(),
        String::from_utf8_lossy(&out.stdout).trim().to_owned(),
        String::from_utf8_lossy(&out.stderr).trim().to_owned(),
    )
}

#[tokio::test(flavor = "multi_thread")]
async fn a_dry_run_checks_an_upgrade_and_writes_nothing() {
    let Some(t) = test_felix().await else { return };
    let counter = felixd_testkit::workload("counter");
    // A new workload: the spec it would get, and no spec written.
    let (ok, printed, said) = dry_run(&t, &counter, &["--snapshot-every", "5"]);
    assert!(ok, "{said}");
    let planned = WorkloadSpec::decode(printed.as_bytes()).unwrap();
    assert_eq!(planned.module, felixd_core::module::hash(&counter));
    assert_eq!(planned.snapshot_every, 5);
    assert!(said.contains("nothing was written"), "{said}");
    assert_eq!(
        t.felix.cache_get(names::WORKLOADS, ID).await.ok().flatten(),
        None
    );

    t.submit("counter", &["--snapshot-every", "5"]).await;
    let i0 = t.first_offset(INPUT).await;
    let _agent = t.start_agent();
    t.publish_all(INPUT, (0..5).map(count)).await;
    assert_eq!(written(&t, 5).await, totals(5, 20));
    let before = t.spec().await;
    let specs = t.read_all(names::SPECS).await.len();

    // An upgrade behind what has run is refused as the run would refuse it.
    let changed = felixd_testkit::workload_with("counter", &["changed"]);
    let (ok, printed, said) = dry_run(&t, &changed, &["--upgrade-at", &(i0 + 2).to_string()]);
    assert!(!ok);
    assert_eq!(printed, "");
    assert!(said.contains("choose a later input"), "{said}");

    // One ahead passes and prints the upgrade, and changes nothing.
    let (ok, printed, said) = dry_run(&t, &changed, &["--upgrade-at", &(i0 + 20).to_string()]);
    assert!(ok, "{said}");
    let planned = WorkloadSpec::decode(printed.as_bytes()).unwrap();
    assert_eq!(planned.upgrades.len(), 1);
    assert_eq!(planned.upgrades[0].at, i0 + 20);
    assert_eq!(
        planned.upgrades[0].module,
        felixd_core::module::hash(&changed)
    );
    assert_eq!(planned.snapshot_every, 5);
    assert_eq!(t.spec().await, before);
    assert_eq!(t.read_all(names::SPECS).await.len(), specs);
    assert_eq!(
        t.felix
            .cache_get(names::MODULES, &felixd_core::module::hash(&changed))
            .await
            .ok()
            .flatten(),
        None
    );

    // A shadow run of the new module over the last three inputs: they run,
    // and the changed build only differs from ten on (#102).
    let (ok, _, said) = dry_run(
        &t,
        &changed,
        &["--upgrade-at", &(i0 + 20).to_string(), "--shadow", "3"],
    );
    assert!(ok, "{said}");
    assert!(
        said.contains(&format!("ran inputs {} below {}", i0 + 2, i0 + 5))
            && said.contains("3 outputs match and 0 differ"),
        "{said}"
    );

    // An input the new module fails refuses the upgrade before any check.
    t.publish_all(INPUT, [b"trap".to_vec()]).await;
    assert_eq!(written(&t, 6).await, totals(6, 20));
    let faulty = felixd_testkit::workload("faulty");
    let (ok, printed, said) = dry_run(
        &t,
        &faulty,
        &["--upgrade-at", &(i0 + 20).to_string(), "--shadow", "2"],
    );
    assert!(!ok);
    assert_eq!(printed, "");
    assert!(
        said.contains("the shadow run of the new module failed")
            && said.contains(&format!("input {} fails the workload", i0 + 5))
            && said.contains("wasm trap"),
        "{said}"
    );
    assert_eq!(t.spec().await, before);
}

/// Starts `felixd run --dry-run` for `module` as workload `ID` with `args`
/// and returns once it says it is waiting for live inputs, or has exited.
/// The child and what it has said so far on stderr, read on until it exits.
fn start_live_shadow(
    t: &common::TestFelix,
    module: &[u8],
    args: &[&str],
) -> (
    std::process::Child,
    std::sync::mpsc::Receiver<String>,
    String,
) {
    use std::io::BufRead;
    let dir = std::env::temp_dir().join(format!("felixd-{}", t.settings.namespace));
    std::fs::create_dir_all(&dir).unwrap();
    let path = dir.join(format!("{}.wasm", felixd_core::module::hash(module)));
    std::fs::write(&path, module).unwrap();
    let mut child = t
        .felixd(&["run", "--id", ID, "--input", INPUT])
        .args(["--replication-factor", "1"])
        .args(args)
        .arg(&path)
        .stdout(Stdio::null())
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();
    let stderr = child.stderr.take().unwrap();
    let (lines, said) = std::sync::mpsc::channel();
    std::thread::spawn(move || {
        for line in std::io::BufReader::new(stderr)
            .lines()
            .map_while(Result::ok)
        {
            if lines.send(line).is_err() {
                return;
            }
        }
    });
    let mut so_far = String::new();
    while let Ok(line) = said.recv_timeout(Duration::from_secs(60)) {
        so_far.push_str(&line);
        so_far.push('\n');
        if line.contains("waiting for live inputs") {
            break;
        }
    }
    (child, said, so_far)
}

/// Waits for the child `start_live_shadow` started: whether it succeeded,
/// and everything it said on stderr.
async fn finish_live_shadow(
    mut child: std::process::Child,
    said: std::sync::mpsc::Receiver<String>,
    mut so_far: String,
) -> (bool, String) {
    let status = tokio::task::spawn_blocking(move || child.wait().unwrap())
        .await
        .unwrap();
    while let Ok(line) = said.recv_timeout(Duration::from_secs(5)) {
        so_far.push_str(&line);
        so_far.push('\n');
    }
    (status.success(), so_far)
}

#[tokio::test(flavor = "multi_thread")]
async fn a_live_shadow_runs_the_new_module_over_inputs_as_they_arrive() {
    let Some(t) = test_felix().await else { return };
    t.submit("counter", &["--snapshot-every", "5"]).await;
    let i0 = t.first_offset(INPUT).await;
    let _agent = t.start_agent();
    t.publish_all(INPUT, (0..5).map(count)).await;
    assert_eq!(written(&t, 5).await, totals(5, 20));
    let before = t.spec().await;
    let changed = felixd_testkit::workload_with("counter", &["changed"]);

    // An upgrade inside the window it would wait for is refused at once.
    let (ok, _, said) = dry_run(
        &t,
        &changed,
        &["--upgrade-at", &(i0 + 7).to_string(), "--shadow-live", "3"],
    );
    assert!(!ok);
    assert!(
        said.contains(&format!("choose input {} or later", i0 + 8)),
        "{said}"
    );

    // The next three inputs, run by the new module as they arrive.
    let (child, lines, so_far) = start_live_shadow(
        &t,
        &changed,
        &[
            "--dry-run",
            "--upgrade-at",
            &(i0 + 20).to_string(),
            "--shadow-live",
            "3",
        ],
    );
    assert!(so_far.contains("waiting for live inputs"), "{so_far}");
    t.publish_all(INPUT, (5..8).map(count)).await;
    let (ok, said) = finish_live_shadow(child, lines, so_far).await;
    assert!(ok, "{said}");
    assert!(
        said.contains(&format!("ran live inputs {} below {}", i0 + 5, i0 + 8))
            && said.contains("3 outputs match and 0 differ"),
        "{said}"
    );

    // An arriving input the new module fails refuses the upgrade.
    let faulty = felixd_testkit::workload("faulty");
    let (child, lines, so_far) = start_live_shadow(
        &t,
        &faulty,
        &[
            "--dry-run",
            "--upgrade-at",
            &(i0 + 20).to_string(),
            "--shadow-live",
            "1",
        ],
    );
    assert!(so_far.contains("waiting for live inputs"), "{so_far}");
    t.publish_all(INPUT, [b"trap".to_vec()]).await;
    let (ok, said) = finish_live_shadow(child, lines, so_far).await;
    assert!(!ok);
    assert!(
        said.contains("the live shadow run of the new module failed")
            && said.contains(&format!("input {} fails the workload", i0 + 8)),
        "{said}"
    );

    // Inputs that do not arrive in time refuse it too.
    let (ok, _, said) = dry_run(
        &t,
        &changed,
        &[
            "--upgrade-at",
            &(i0 + 20).to_string(),
            "--shadow-live",
            "1",
            "--shadow-live-secs",
            "2",
        ],
    );
    assert!(!ok);
    assert!(said.contains("recorded 0 of the 1 live inputs"), "{said}");
    assert_eq!(t.spec().await, before);
}

/// `felixd run --upgrade-at N --provisional` (#102): no node runs input N
/// until the upgrade is confirmed or withdrawn, and the confirm or the
/// withdraw decides which module runs it.
#[tokio::test(flavor = "multi_thread")]
async fn a_provisional_upgrade_holds_its_input_until_confirmed_or_withdrawn() {
    let Some(t) = test_felix().await else { return };
    t.submit("counter", &["--snapshot-every", "5"]).await;
    let i0 = t.first_offset(INPUT).await;
    let offset = |i: u64| (i0 + i).to_string();
    let mut agent = t.start_agent();
    t.publish_all(INPUT, (0..12).map(count)).await;
    assert_eq!(written(&t, 12).await, totals(12, 100));

    let changed = felixd_testkit::workload_with("counter", &["changed"]);
    let settle = |how: &str| {
        t.felixd(&["run", "--id", ID, "--input", INPUT, how])
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .output()
            .unwrap()
    };
    // Nothing to confirm yet.
    assert!(!settle("--confirm-upgrade").status.success());
    assert!(
        t.run(
            ID,
            &changed,
            INPUT,
            &["--upgrade-at", &offset(15), "--provisional"]
        )
        .success()
    );
    let written_spec = t.spec().await;
    assert!(written_spec.upgrades[0].provisional);
    assert_eq!(written_spec.reads, 5);
    // Another upgrade waits for this one to be settled.
    let later = t.run(ID, &changed, INPUT, &["--upgrade-at", &offset(30)]);
    assert!(!later.success());

    // Inputs before 15 run; 15 and on wait under either module.
    t.publish_all(INPUT, (12..20).map(count)).await;
    assert_eq!(written(&t, 15).await, totals(15, 100));
    tokio::time::sleep(Duration::from_secs(3)).await;
    assert_eq!(t.outputs(common::OUTPUT).await.len(), 15);

    // A takeover waits too.
    agent.kill();
    let mut second = t.start_agent();
    tokio::time::sleep(Duration::from_secs(15)).await;
    assert_eq!(t.outputs(common::OUTPUT).await.len(), 15);

    // Withdrawn, the old module runs on from 15.
    let out = settle("--withdraw-upgrade");
    assert!(
        out.status.success(),
        "{}",
        String::from_utf8_lossy(&out.stderr)
    );
    let withdrawn = t.spec().await;
    assert!(withdrawn.upgrades.is_empty());
    assert_eq!(written(&t, 20).await, totals(20, 100));
    // A withdrawn upgrade is gone: there is nothing left to confirm.
    assert!(!settle("--confirm-upgrade").status.success());

    // A second provisional upgrade, confirmed: the new module runs its input.
    assert!(
        t.run(
            ID,
            &changed,
            INPUT,
            &["--upgrade-at", &offset(25), "--provisional"]
        )
        .success()
    );
    t.publish_all(INPUT, (20..30).map(count)).await;
    assert_eq!(written(&t, 25).await, totals(25, 100));
    let out = settle("--confirm-upgrade");
    assert!(
        out.status.success(),
        "{}",
        String::from_utf8_lossy(&out.stderr)
    );
    let confirmed = t.spec().await;
    assert!(!confirmed.upgrades[0].provisional);
    assert_eq!(written(&t, 30).await, totals(30, 25));
    second.kill();

    let (ok, report) = t.check(&["--id", ID, "--complete"]);
    assert!(ok, "felixd check found problems:\n{report}");
}

/// `--shadow-live --provisional` writes the upgrade first, provisionally,
/// and settles it on the shadow's result (#102): confirmed when every live
/// input passes, so the upgrade can take the first input after the window,
/// and withdrawn when one fails.
#[tokio::test(flavor = "multi_thread")]
async fn a_provisional_live_shadow_writes_the_upgrade_first_and_settles_it() {
    let Some(t) = test_felix().await else { return };
    t.submit("counter", &["--snapshot-every", "5"]).await;
    let i0 = t.first_offset(INPUT).await;
    let _agent = t.start_agent();
    t.publish_all(INPUT, (0..5).map(count)).await;
    assert_eq!(written(&t, 5).await, totals(5, 8));
    let changed = felixd_testkit::workload_with("counter", &["changed"]);

    let at = i0 + 8;
    let (child, lines, so_far) = start_live_shadow(
        &t,
        &changed,
        &[
            "--upgrade-at",
            &at.to_string(),
            "--shadow-live",
            "3",
            "--provisional",
        ],
    );
    assert!(so_far.contains("provisionally"), "{so_far}");
    let pending = t.spec().await;
    let upgrade = pending.upgrades.last().unwrap();
    assert!(upgrade.provisional && upgrade.at == at, "{pending:?}");
    t.publish_all(INPUT, (5..8).map(count)).await;
    let (ok, said) = finish_live_shadow(child, lines, so_far).await;
    assert!(ok, "{said}");
    assert!(said.contains("3 outputs match and 0 differ"), "{said}");
    let confirmed = t.spec().await;
    let upgrade = confirmed.upgrades.last().unwrap();
    assert!(!upgrade.provisional && upgrade.at == at, "{confirmed:?}");
    t.publish_all(INPUT, (8..15).map(count)).await;
    assert_eq!(written(&t, 15).await, totals(15, 8));

    // A shadow the new module fails withdraws the upgrade it wrote: this
    // build declares it reads the changed build's snapshots and traps
    // restoring them.
    let unreadable = felixd_testkit::workload_with("counter", &["unreadable"]);
    let (child, lines, so_far) = start_live_shadow(
        &t,
        &unreadable,
        &[
            "--upgrade-at",
            &(i0 + 16).to_string(),
            "--shadow-live",
            "1",
            "--provisional",
        ],
    );
    assert!(so_far.contains("provisionally"), "{so_far}");
    t.publish_all(INPUT, [count(15)]).await;
    let (ok, said) = finish_live_shadow(child, lines, so_far).await;
    assert!(!ok);
    assert!(
        said.contains("the live shadow run of the new module failed, so the upgrade was withdrawn"),
        "{said}"
    );
    assert_eq!(t.spec().await.upgrades, confirmed.upgrades);
    t.publish_all(INPUT, (16..18).map(count)).await;
    assert_eq!(written(&t, 18).await.len(), 18);

    // A spec someone else writes while the shadow runs is never settled
    // over: here the operator confirms the upgrade by hand first.
    let by_one = felixd_testkit::workload_with("counter", &["layout-v2"]);
    let (child, lines, so_far) = start_live_shadow(
        &t,
        &by_one,
        &[
            "--upgrade-at",
            &(i0 + 19).to_string(),
            "--shadow-live",
            "1",
            "--provisional",
        ],
    );
    assert!(so_far.contains("provisionally"), "{so_far}");
    let confirm = t
        .felixd(&["run", "--id", ID, "--input", INPUT, "--confirm-upgrade"])
        .args(["--replication-factor", "1"])
        .status()
        .unwrap();
    assert!(confirm.success());
    t.publish_all(INPUT, [count(18)]).await;
    let (ok, said) = finish_live_shadow(child, lines, so_far).await;
    assert!(!ok);
    assert!(said.contains("another run wrote it meanwhile"), "{said}");
    let upgrade = t.spec().await.upgrades.last().cloned().unwrap();
    assert!(!upgrade.provisional && upgrade.at == i0 + 19, "{upgrade:?}");
    let (ok, report) = t.check(&["--id", ID, "--complete"]);
    assert!(ok, "felixd check found problems:\n{report}");
}

/// A module that cannot read the old one's snapshots takes over with
/// `--from-start` (#380): each holder that reaches the upgrade runs it over
/// every input before, so the count goes on where the old module left it.
#[tokio::test(flavor = "multi_thread")]
async fn a_module_that_cannot_restore_the_old_state_builds_it_from_the_start() {
    let Some(t) = test_felix().await else { return };
    t.submit("counter", &["--snapshot-every", "5"]).await;
    let i0 = t.first_offset(INPUT).await;
    let offset = |i: u64| (i0 + i).to_string();
    let mut agent = t.start_agent();
    t.publish_all(INPUT, (0..15).map(count)).await;
    assert_eq!(written(&t, 15).await, (1..=15).collect::<Vec<u64>>());

    // The `tally` build reads no counter snapshot.
    let tally = felixd_testkit::workload_with("counter", &["foreign-layout"]);
    let file = std::env::temp_dir().join(format!(
        "felixd-tally-{}.wasm",
        felixd_core::module::hash(&tally)
    ));
    std::fs::write(&file, &tally).unwrap();
    let refused = t
        .felixd(&["run", "--id", ID, "--input", INPUT])
        .args(["--replication-factor", "1", "--upgrade-at", &offset(20)])
        .arg(&file)
        .stderr(Stdio::piped())
        .output()
        .unwrap();
    let said = String::from_utf8_lossy(&refused.stderr);
    assert!(
        !refused.status.success() && said.contains("--from-start builds its state"),
        "{said}"
    );
    assert!(
        t.run(
            ID,
            &tally,
            INPUT,
            &["--upgrade-at", &offset(20), "--from-start"]
        )
        .success()
    );
    let spec = t.spec().await;
    assert!(spec.upgrades[0].from_start);
    assert_eq!(spec.reads, 6);

    t.publish_all(INPUT, (15..30).map(count)).await;
    assert_eq!(written(&t, 30).await, (1..=30).collect::<Vec<u64>>());
    snapshot_from(&t, i0 + 20).await;

    // A node that resumes from a snapshot of the old module rebuilds at the
    // upgrade too, and one that resumes after it restores the new module's.
    agent.kill();
    let mut second = t.start_agent();
    t.publish_all(INPUT, (30..40).map(count)).await;
    assert_eq!(written(&t, 40).await, (1..=40).collect::<Vec<u64>>());
    second.kill();

    let out = t
        .felixd(&["replay", "--id", ID, "--to", &offset(39)])
        .stdout(Stdio::piped())
        .output()
        .unwrap();
    assert!(out.status.success());
    assert_eq!(
        String::from_utf8_lossy(&out.stdout).trim(),
        r#"{"count":40}"#
    );
    let (ok, report) = t.check(&["--id", ID, "--complete"]);
    assert!(ok, "felixd check found problems:\n{report}");
}
