use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

use super::*;

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn concurrent_misses_build_once() {
    let once = Arc::new(Once::<u32>::default());
    let builds = Arc::new(AtomicUsize::new(0));
    let mut tasks = Vec::new();
    for _ in 0..8 {
        let (once, builds) = (once.clone(), builds.clone());
        tasks.push(tokio::spawn(async move {
            once.get("m", || async {
                builds.fetch_add(1, Ordering::SeqCst);
                tokio::time::sleep(Duration::from_millis(100)).await;
                Ok(7)
            })
            .await
            .unwrap()
        }));
    }
    for task in tasks {
        assert_eq!(task.await.unwrap(), 7);
    }
    assert_eq!(builds.load(Ordering::SeqCst), 1);
}

#[tokio::test]
async fn a_failed_build_is_tried_again() {
    let once = Once::<u32>::default();
    assert!(
        once.get("m", || async { anyhow::bail!("no") })
            .await
            .is_err()
    );
    assert_eq!(once.get("m", || async { Ok(3) }).await.unwrap(), 3);
}

#[test]
fn an_input_is_behind_only_when_its_tail_is_below_the_position() {
    assert!(not_behind("in", 4, 4).is_ok());
    assert!(not_behind("in", 5, 4).is_ok());
    let error = not_behind("in", 3, 4).unwrap_err();
    let problem = error.downcast_ref::<NeedsOperator>().unwrap();
    assert_eq!(problem.reason, OperatorReason::InputBehind);
}

/// A skipped output the stream does not hold at all, or holds as a claim, has
/// nothing to digest; one it holds differently is told apart by its digest
/// whoever wrote it.
#[test]
fn a_divergence_digests_what_the_stream_holds_and_what_the_run_produced() {
    let at = OutputHeader {
        input_offset: 2,
        index: 0,
    };
    let held = output::encode(at, 1, b"held");
    let replayed = output::encode(at, 5, b"replayed");
    let found = Divergence::of(at, Some(1), (Some(&held), Some(&replayed)));
    assert_eq!(
        found.expected,
        output::compared_digest(&output::encode(at, 0, b"held"))
    );
    assert_eq!(
        found.actual,
        output::compared_digest(&output::encode(at, 0, b"replayed"))
    );
    let ran_out = Divergence::of(at, None, (None, Some(&replayed)));
    assert_eq!(ran_out.expected, None);
    assert!(ran_out.actual.is_some());
    let claim = output::encode_claim(1, "n");
    assert_eq!(
        Divergence::of(at, None, (Some(&claim), Some(&replayed))).expected,
        None
    );
}

/// Raising `keep_snapshots` on a merged workload leaves a kept snapshot below
/// the last trim, whose merge entry Felix has dropped. That is a trim to keep,
/// not an error that reaches the workload as lost history. Felix trimming
/// further than our own trim did is still an error.
#[test]
fn a_merge_entry_below_the_last_trim_is_not_an_error() {
    let trimmed = |oldest| Trimmed {
        stream: "wl.a.merge".into(),
        requested: 3,
        oldest,
    };
    let last = Trim {
        snapshot: 20,
        step: 9,
        snap_floor: 15,
        merge_floor: 9,
        input_floors: vec![4, 5],
        first_spec: None,
        claimed: None,
    };
    assert_eq!(
        below_the_trim(Err(trimmed(9).into()), Some(&last)).unwrap(),
        None
    );
    assert!(below_the_trim(Err(trimmed(10).into()), Some(&last)).is_err());
    assert!(below_the_trim(Err(trimmed(9).into()), None).is_err());
    assert_eq!(
        below_the_trim(Ok(vec![4, 5]), Some(&last)).unwrap(),
        Some(vec![4, 5])
    );
    let reset = anyhow::anyhow!("connection reset");
    assert!(below_the_trim(Err(reset), Some(&last)).is_err());
}

fn failure(kind: FailureKind) -> WorkloadError {
    WorkloadError::Failed(Failure {
        kind,
        message: "m".to_owned(),
    })
}

#[test]
fn a_host_resource_failure_is_retried_not_poison() {
    for error in [
        step_failed(3, failure(FailureKind::Host)),
        failed(failure(FailureKind::Host)),
    ] {
        assert!(!error.is::<Poison>(), "{error:#}");
        assert!(!error.is::<HostTrap>(), "{error:#}");
    }
}

#[test]
fn a_stack_overflow_is_a_host_trap_and_a_guest_trap_poison() {
    assert!(step_failed(3, failure(FailureKind::StackOverflow)).is::<HostTrap>());
    for kind in [
        FailureKind::Trap,
        FailureKind::OutOfFuel,
        FailureKind::Contract,
    ] {
        assert!(step_failed(3, failure(kind)).is::<Poison>(), "{kind:?}");
        assert!(failed(failure(kind)).is::<Poison>(), "{kind:?}");
    }
}

fn pinned_snapshot(abi: Option<&str>) -> Snapshot {
    Snapshot::Chunked(snapshot::Manifest {
        taken: Taken {
            header: SnapshotHeader {
                input_offset: 9,
                output_tail: 4,
                outstanding: 0,
                alarm: None,
            },
            epoch: 1,
        },
        chunks: Vec::new(),
        abi: abi.map(str::to_owned),
        addresses: Vec::new(),
    })
}

/// How a holder resumes from `pinned_snapshot` with the last output, at
/// offset 6, of input `last`, or none past the snapshot.
fn resuming(last: Option<u64>) -> Resume {
    resume::fold(Found {
        snapshot: Some(pinned_snapshot(None).taken().header),
        last_output: last.map(|input_offset| LastOutput {
            offset: 6,
            header: OutputHeader {
                input_offset,
                index: 0,
            },
        }),
        output_tail: 7,
    })
    .unwrap()
}

/// A spec pinned to `abi`.
fn pinned_to(abi: &str) -> WorkloadSpec {
    let mut spec = crate::admission::running("w", &"ab".repeat(32), vec!["in".to_owned()]);
    spec.abi = Some(abi.to_owned());
    spec
}

#[test]
fn a_snapshot_of_another_abi_is_restored_only_with_no_output_after_it() {
    let past = resuming(Some(12));
    let other_abi = |snapshot: &Snapshot, own: &str, resume: &Resume| {
        other_abi(snapshot, &pinned_to(own), own, resume)
    };
    // Of this node's ABI, or naming none: restored as before.
    assert!(other_abi(&pinned_snapshot(Some("B")), "B", &past).is_none());
    assert!(other_abi(&pinned_snapshot(None), "B", &past).is_none());
    // Another ABI with no output past it (claims aside): nothing to
    // diverge from.
    assert!(other_abi(&pinned_snapshot(Some("A")), "B", &resuming(None)).is_none());
    // Another ABI with outputs past it would replay them under B.
    let refused = other_abi(&pinned_snapshot(Some("A")), "B", &past).unwrap();
    assert_eq!(refused.reason, OperatorReason::SnapshotAbi);
    let message = refused.to_string();
    assert!(
        message.contains("ABI A") && message.contains("ABI B"),
        "{message}"
    );
    // A whole snapshot has no ABI.
    let whole = Snapshot::Whole(pinned_snapshot(None).taken(), Bytes::new());
    assert!(other_abi(&whole, "B", &past).is_none());
}

#[test]
fn a_record_a_newer_build_may_have_written_says_what_it_is_otherwise() {
    let unknown = felixd_core::DecodeError::UnknownKind(99);
    assert!(from_newer(&unknown));
    assert!(from_newer(&felixd_core::DecodeError::UnknownVersion(9)));
    assert!(!from_newer(&felixd_core::DecodeError::Json("x".into())));
    // Of its own output or a snapshot: poison to this build alone.
    let error = newer(poison("output at wl.w.out:4: unknown record kind 99")).context("resuming");
    assert_eq!(
        outcome(error).unwrap(),
        Outcome::Newer {
            reason: "output at wl.w.out:4: unknown record kind 99".to_owned(),
            otherwise: Box::new(Outcome::Failed(
                "output at wl.w.out:4: unknown record kind 99".to_owned()
            )),
        }
    );
    // Of an input: an operator's to this build alone.
    let problem = NeedsOperator::new(OperatorReason::InputUnreadable, "input 3 on s");
    let Outcome::Newer { otherwise, .. } = outcome(newer(problem.clone().into())).unwrap() else {
        panic!("not newer");
    };
    assert_eq!(
        *otherwise,
        Outcome::NeedsOperator {
            problem,
            recorded: false,
        }
    );
    // Anything else is as before.
    assert_eq!(
        outcome(poison("bad")).unwrap(),
        Outcome::Failed("bad".to_owned())
    );
}

/// Across a switch the snapshot before it was taken under the ABI before,
/// and the outputs after it are replayed under the ABI after, which is what
/// ran them (#62).
#[test]
fn the_snapshot_before_an_abi_switch_restores_under_the_abi_after() {
    let mut switched = pinned_to("A");
    switched.upgrades = vec![felixd_core::spec::Upgrade {
        names: None,
        settings: None,
        at: 10,
        module: switched.module.clone(),
        abi: Some("B".to_owned()),
        provisional: false,
        from_start: false,
    }];
    let past = resuming(Some(12));
    assert!(other_abi(&pinned_snapshot(Some("A")), &switched, "B", &past).is_none());
    // A snapshot of B before the switch was not taken under the ABI its
    // input runs under.
    let refused = other_abi(&pinned_snapshot(Some("B")), &switched, "A", &past).unwrap();
    assert_eq!(refused.reason, OperatorReason::SnapshotAbi);
    // The holder leaves where the next input runs under another ABI.
    assert!(other_abi_at(&switched, 9, "A").is_none());
    let other = other_abi_at(&switched, 10, "A").unwrap();
    assert_eq!(
        other.to_string(),
        "input 10 runs under determinism ABI B, not this build's A"
    );
    assert!(other_abi_at(&switched, 9, "B").is_some());
}

fn lost_call(why: crate::engine::Lost, alone: bool) -> anyhow::Error {
    crate::engine::CallLost {
        why,
        message: "lost".to_owned(),
        alone,
    }
    .into()
}

/// A step's answer that breaks the protocol stops the workload for an
/// operator, naming the input. A worker lost twice in a row on one step
/// alone is a host trap there; lost beside other calls, the step is retried
/// alone; a hang is retried.
#[test]
fn a_lost_step_is_handled_by_how_it_was_lost() {
    use crate::engine::Lost;
    use crate::stuck::Progress;

    let progress = Progress::default();
    let broke = lost_step(&progress, 5, lost_call(Lost::Broke, false));
    let problem = broke
        .downcast_ref::<NeedsOperator>()
        .expect("needs operator");
    assert_eq!(problem.reason, OperatorReason::WorkerProtocol);
    assert!(problem.detail.contains("input 5"), "{}", problem.detail);

    let first = lost_step(&progress, 6, lost_call(Lost::Ended, true));
    assert!(first.is::<crate::engine::CallLost>(), "{first:#}");
    let second = lost_step(&progress, 6, lost_call(Lost::Ended, true));
    let trap = second.downcast_ref::<HostTrap>().expect("a host trap");
    assert_eq!(trap.step, 6);

    let beside = lost_step(&progress, 9, lost_call(Lost::Ended, false));
    assert!(beside.is::<crate::engine::CallLost>(), "{beside:#}");
    assert_eq!(progress.alone_through(), Some(9));

    let hung = lost_step(&progress, 9, lost_call(Lost::Hung, true));
    assert!(hung.is::<crate::engine::CallLost>(), "{hung:#}");
}
