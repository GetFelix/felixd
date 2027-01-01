//! A workload that misbehaves is stopped and not retried.

mod common;

use common::payloads;
use felixd_runtime::{FailureKind, Limits, Runtime, Workload, WorkloadError};

fn load(limits: Limits) -> Workload {
    Runtime::new()
        .unwrap()
        .load(&felixd_testkit::workload("faulty"), limits)
        .unwrap()
}

fn failure(result: Result<Vec<Vec<u8>>, WorkloadError>) -> felixd_runtime::Failure {
    match result {
        Err(WorkloadError::Failed(f)) => f,
        Err(other) => panic!("expected a failure, got {other}"),
        Ok(out) => panic!("expected a failure, got {out:?}"),
    }
}

#[test]
fn an_endless_loop_is_stopped_by_fuel() {
    let mut wl = load(Limits {
        fuel_per_call: 1_000_000,
        ..Limits::default()
    });
    assert_eq!(
        failure(payloads(&mut wl, b"spin")).kind,
        FailureKind::OutOfFuel
    );
    assert_eq!(wl.failure().unwrap().kind, FailureKind::OutOfFuel);
}

#[test]
fn a_trap_fails_the_workload() {
    let mut wl = load(Limits::default());
    assert_eq!(failure(payloads(&mut wl, b"trap")).kind, FailureKind::Trap);
}

/// A stack overflow is the trap that can depend on the host, so it has a
/// kind of its own for the node to retry elsewhere.
#[test]
fn overflowing_the_stack_fails_the_workload_as_a_stack_overflow() {
    let mut wl = load(Limits::default());
    let failed = failure(payloads(&mut wl, b"recurse"));
    assert_eq!(
        failed.kind,
        FailureKind::StackOverflow,
        "{}",
        failed.message
    );
    assert_eq!(wl.failure().unwrap().kind, FailureKind::StackOverflow);
}

#[test]
fn growing_past_the_memory_cap_fails_the_workload() {
    let mut wl = load(Limits {
        max_memory_bytes: 16 << 20,
        fuel_per_call: 1 << 32,
        ..Limits::default()
    });
    assert_eq!(failure(payloads(&mut wl, b"grow")).kind, FailureKind::Trap);
}

#[test]
fn the_same_allocation_is_fine_under_a_larger_cap() {
    let mut wl = load(Limits {
        max_memory_bytes: 128 << 20,
        fuel_per_call: 1 << 32,
        ..Limits::default()
    });
    assert_eq!(payloads(&mut wl, b"grow").unwrap(), [vec![1]]);
}

#[test]
fn a_failed_workload_is_not_called_again() {
    let mut wl = load(Limits::default());
    let first = failure(payloads(&mut wl, b"trap"));
    // Echo would succeed on a healthy workload.
    assert_eq!(failure(payloads(&mut wl, b"hello")), first);
    assert!(wl.snapshot().is_err());
    assert!(wl.inspect().is_err());
}

#[test]
fn fuel_is_per_call_not_per_workload() {
    let mut wl = load(Limits {
        fuel_per_call: 1_000_000,
        ..Limits::default()
    });
    for _ in 0..200 {
        assert_eq!(payloads(&mut wl, b"hi").unwrap(), [b"hi".to_vec()]);
    }
}

#[test]
fn new_limits_apply_to_later_calls() {
    let mut wl = load(Limits {
        max_memory_bytes: 128 << 20,
        fuel_per_call: 1 << 32,
        ..Limits::default()
    });
    wl.set_limits(Limits {
        max_memory_bytes: 16 << 20,
        fuel_per_call: 1 << 32,
        ..Limits::default()
    });
    assert_eq!(failure(payloads(&mut wl, b"grow")).kind, FailureKind::Trap);
    let mut wl = load(Limits::default());
    wl.set_limits(Limits {
        fuel_per_call: 1_000_000,
        ..Limits::default()
    });
    assert_eq!(
        failure(payloads(&mut wl, b"spin")).kind,
        FailureKind::OutOfFuel
    );
}

/// Issue #62: the same inputs on two instances of different ages (refreshed
/// from a snapshot at a snapshot point) and on a restored instance produce
/// identical outputs, fuel counts, and snapshot digests, and trip memory and
/// fuel limits at the exact same input offset.
#[test]
fn instances_of_different_ages_and_restored_trip_fuel_and_memory_at_the_same_input() {
    use common::input;

    let wasm = felixd_testkit::workload("faulty");
    let restore = |rt: &Runtime, limits: Limits, snap: &[Vec<u8>]| -> Workload {
        let mut wl = rt.load(&wasm, limits).unwrap();
        let refs: Vec<&[u8]> = snap.iter().map(Vec::as_slice).collect();
        wl.restore(&refs).unwrap();
        wl
    };

    // Build a non-trivial snapshot state.
    let rt1 = Runtime::new().unwrap();
    let rt2 = Runtime::new().unwrap();
    let mut seed = rt1.load(&wasm, Limits::default()).unwrap();
    seed.step(input(0, b"chunks:4")).unwrap();
    seed.step(input(1, b"touch:0")).unwrap();
    seed.step(input(2, b"touch:2")).unwrap();
    let base_snap = seed.snapshot().unwrap();

    // 1. Memory cap: 20 MiB cap with 6 MiB per `leak:6` step.
    let mem_limits = Limits {
        max_memory_bytes: 20 << 20,
        fuel_per_call: 1 << 30,
        ..Limits::default()
    };

    // Instance A: fresh, restored from base_snap.
    let inst_a = restore(&rt1, mem_limits, &base_snap);

    // Instance B: aged (ran prior steps + leaked memory), then restored into a
    // fresh instance as the runner does after a snapshot point.
    let mut aged = restore(&rt1, mem_limits, &base_snap);
    for i in 0..20u64 {
        aged.step(input(100 + i, b"hi")).unwrap();
    }
    aged.step(input(120, b"leak:8")).unwrap();
    let aged_snap = aged.snapshot().unwrap();
    assert_eq!(
        aged_snap, base_snap,
        "un-snapshotted heap does not alter snapshot"
    );
    let inst_b = restore(&rt1, mem_limits, &aged_snap);

    // Instance C: restored on a second Runtime (simulating another node after failover).
    let inst_c = restore(&rt2, mem_limits, &base_snap);

    let mem_inputs: &[&[u8]] = &[
        b"touch:0", b"leak:6", b"leak:6", b"leak:6", b"leak:6", b"leak:6",
    ];
    let run_seq = |mut wl: Workload, seq: &[&[u8]]| {
        let mut results = Vec::new();
        for (i, payload) in seq.iter().enumerate() {
            let offset = 10 + i as u64;
            match wl.step(input(offset, payload)) {
                Ok(stepped) => {
                    let fuel = wl.step_fuel();
                    let snap = wl.snapshot().unwrap();
                    results.push(Ok((offset, stepped, fuel, snap)));
                }
                Err(WorkloadError::Failed(f)) => {
                    results.push(Err((offset, f.kind)));
                    break;
                }
                Err(other) => panic!("unexpected error at {offset}: {other}"),
            }
        }
        results
    };

    let res_a = run_seq(inst_a, mem_inputs);
    let res_b = run_seq(inst_b, mem_inputs);
    let res_c = run_seq(inst_c, mem_inputs);
    assert_eq!(res_a, res_b);
    assert_eq!(res_a, res_c);
    let tripped_at = match res_a.last().unwrap() {
        Err((offset, FailureKind::Trap)) => *offset,
        other => panic!("expected memory cap trap, got {other:?}"),
    };

    // Contrast: the unrefreshed aged instance still holding its 8 MiB leak
    // trips strictly earlier than the refreshed/restored instances.
    let res_unrefreshed = run_seq(aged, mem_inputs);
    let aged_tripped_at = match res_unrefreshed.last().unwrap() {
        Err((offset, FailureKind::Trap)) => *offset,
        other => panic!("expected unrefreshed aged instance to trap, got {other:?}"),
    };
    assert!(
        aged_tripped_at < tripped_at,
        "unrefreshed aged instance should trip earlier ({aged_tripped_at} < {tripped_at})"
    );

    // 2. Fuel cap: escalating deterministic work trips OutOfFuel at the exact
    //    same input offset on fresh, aged-then-refreshed, and restored instances.
    let fuel_limits = Limits {
        fuel_per_call: 200_000,
        ..Limits::default()
    };
    let fuel_a = restore(&rt1, fuel_limits, &base_snap);
    let mut fuel_aged = restore(&rt1, fuel_limits, &base_snap);
    for i in 0..50u64 {
        fuel_aged.step(input(200 + i, b"burn:500")).unwrap();
    }
    let fuel_b = restore(&rt1, fuel_limits, &fuel_aged.snapshot().unwrap());
    let fuel_c = restore(&rt2, fuel_limits, &base_snap);

    let fuel_inputs: &[&[u8]] = &[
        b"burn:100",
        b"burn:1000",
        b"burn:5000",
        b"burn:50000",
        b"burn:200000",
    ];
    let fa = run_seq(fuel_a, fuel_inputs);
    let fb = run_seq(fuel_b, fuel_inputs);
    let fc = run_seq(fuel_c, fuel_inputs);
    assert_eq!(fa, fb);
    assert_eq!(fa, fc);
    assert!(
        matches!(fa.last(), Some(Err((_, FailureKind::OutOfFuel)))),
        "expected OutOfFuel, got {fa:?}"
    );
}
