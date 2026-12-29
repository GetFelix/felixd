//! What the host does with each result the 0.2 contract allows or forbids,
//! using the `faulty` fixture.

mod common;

use common::{STREAM, input, outputs, payloads};
use felixd_core::output::{EffectId, OutputHeader};
use felixd_runtime::{
    Effects, Emit, FailureKind, Input, Limits, LoadError, Outcome, Output, Request, Response,
    RunsUnder, Runtime, Stepped, Workload, WorkloadError,
};

fn load(limits: Limits) -> Workload {
    Runtime::new()
        .unwrap()
        .load(&felixd_testkit::workload("faulty"), limits)
        .unwrap()
}

fn failure<T: std::fmt::Debug>(result: Result<T, WorkloadError>) -> felixd_runtime::Failure {
    match result {
        Err(WorkloadError::Failed(f)) => f,
        Err(other) => panic!("expected a failure, got {other}"),
        Ok(out) => panic!("expected a failure, got {out:?}"),
    }
}

#[test]
fn a_rejection_leaves_the_workload_running() {
    let mut wl = load(Limits::default());
    assert_eq!(
        wl.step(input(0, b"reject:42")).unwrap(),
        Stepped::Rejected {
            code: 42,
            detail: "asked to reject".to_owned()
        }
    );
    assert!(wl.failure().is_none());
    assert_eq!(payloads(&mut wl, b"hi").unwrap(), [b"hi".to_vec()]);
}

#[test]
fn poison_fails_the_workload_as_poison() {
    let mut wl = load(Limits::default());
    let failed = failure(wl.step(input(0, b"poison")));
    assert_eq!(failed.kind, FailureKind::Poison);
    assert_eq!(failed.message, "poison: asked to poison");
    assert_eq!(failure(wl.step(input(1, b"hi"))), failed);
}

#[test]
fn an_output_carries_its_name_and_key() {
    let mut wl = load(Limits::default());
    let got = outputs(wl.step(input(0, b"named:alerts:k1:hot")).unwrap());
    assert_eq!(
        got,
        [Output {
            name: "alerts".to_owned(),
            key: Some(b"k1".to_vec()),
            payload: b"hot".to_vec(),
        }]
    );
    let got = outputs(wl.step(input(1, b"named:out::cold")).unwrap());
    assert_eq!(got, [Output::unnamed(b"cold".to_vec())]);
}

#[test]
fn an_invalid_output_name_breaks_the_contract() {
    for name in ["Upper", "", "a.b", &"x".repeat(65)] {
        let mut wl = load(Limits::default());
        let step = format!("named:{name}::p");
        let failed = failure(wl.step(input(0, step.as_bytes())));
        assert_eq!(failed.kind, FailureKind::Contract, "{name:?}");
    }
    let mut wl = load(Limits::default());
    let name = "a".repeat(64);
    let step = format!("named:{name}::p");
    assert_eq!(
        outputs(wl.step(input(0, step.as_bytes())).unwrap())[0].name,
        name
    );
}

#[test]
fn an_effect_request_the_spec_does_not_bind_breaks_the_contract() {
    let mut wl = load(Limits::default());
    let failed = failure(wl.step(input(0, b"request")));
    assert_eq!(failed.kind, FailureKind::Contract);
    assert!(
        failed
            .message
            .contains("requests a felixd:http/fetch@0.1.0 effect, which the spec does not bind"),
        "{}",
        failed.message
    );
}

fn bound(kinds: &[&str], credentials: &[&str]) -> Effects {
    Effects {
        kinds: kinds.iter().map(|k| (*k).to_owned()).collect(),
        credentials: credentials.iter().map(|c| (*c).to_owned()).collect(),
        max_outstanding: None,
    }
}

#[test]
fn a_bound_effect_request_is_an_output() {
    let mut wl = load(Limits::default());
    wl.set_effects(bound(&["felixd:http/fetch@0.1.0"], &["gh-token"]));
    let stepped = wl
        .step(input(0, b"request:felixd:http/fetch@0.1.0:gh-token:GET /"))
        .unwrap();
    assert_eq!(
        stepped,
        Stepped::Outputs(vec![Emit::Request(Request {
            kind: "felixd:http/fetch@0.1.0".to_owned(),
            credential: Some("gh-token".to_owned()),
            body: b"GET /".to_vec(),
            held: false,
            target: None,
            key: None,
        })])
    );
    let stepped = wl.step(input(1, b"request")).unwrap();
    assert!(
        matches!(&stepped, Stepped::Outputs(o) if matches!(&o[..], [Emit::Request(r)] if r.credential.is_none())),
        "{stepped:?}"
    );
}

/// Contract 0.4: a request names what it acts on and the key its target
/// deduplicates on.
#[test]
fn a_request_names_its_target_and_key() {
    let mut wl = load(Limits::default());
    wl.set_effects(bound(&["felixd:http/fetch@0.1.0"], &[]));
    let stepped = wl
        .step(input(
            0,
            b"addressed:felixd:http/fetch@0.1.0:vm/7f3c:vm-7f3c-start-12:GET /",
        ))
        .unwrap();
    assert_eq!(
        stepped,
        Stepped::Outputs(vec![Emit::Request(Request {
            kind: "felixd:http/fetch@0.1.0".to_owned(),
            credential: None,
            body: b"GET /".to_vec(),
            held: false,
            target: Some("vm/7f3c".to_owned()),
            key: Some("vm-7f3c-start-12".to_owned()),
        })])
    );
}

#[test]
fn a_request_outside_what_the_spec_binds_breaks_the_contract() {
    let cases: [(&[u8], &str); 6] = [
        (
            b"request:felixd:http/fetch@0.1.0:other:",
            "names the credential other, which the spec does not bind",
        ),
        (
            b"request:felixd:http/fetch@0.2.0::",
            "requests a felixd:http/fetch@0.2.0 effect, which the spec does not bind",
        ),
        (
            b"request:felixd:http/fetch::",
            "an effect kind is a versioned interface",
        ),
        (
            b"request:felixd:http/fetch@0.1.0:Not-Valid:",
            "a credential name is 1 to 64 characters",
        ),
        (
            b"addressed:felixd:http/fetch@0.1.0:vm 7f3c::",
            "an effect request's target is 1 to 255 bytes",
        ),
        (
            b"addressed:felixd:http/fetch@0.1.0::caf\xc3\xa9:",
            "an effect request's key is 1 to 255 bytes",
        ),
    ];
    for (step, want) in cases {
        let mut wl = load(Limits::default());
        wl.set_effects(bound(&["felixd:http/fetch@0.1.0"], &["gh-token"]));
        let failed = failure(wl.step(input(0, step)));
        assert_eq!(failed.kind, FailureKind::Contract);
        assert!(
            failed.message.contains(want),
            "{want:?} not in {}",
            failed.message
        );
    }
}

#[test]
fn a_spec_change_that_drops_a_binding_fails_the_next_request() {
    let mut wl = load(Limits::default());
    let fetch = b"request:felixd:http/fetch@0.1.0::GET /";
    wl.run_under(&RunsUnder {
        limits: Limits::default(),
        effects: bound(&["felixd:http/fetch@0.1.0"], &[]),
    });
    assert!(matches!(wl.step(input(0, fetch)), Ok(Stepped::Outputs(_))));
    wl.run_under(&RunsUnder::default());
    assert!(wl.effects().is_empty());
    assert_eq!(
        failure(wl.step(input(1, fetch))).kind,
        FailureKind::Contract
    );
}

#[test]
fn the_guest_is_given_each_outcome_of_a_response() {
    let mut wl = load(Limits::default());
    let request = EffectId {
        header: OutputHeader {
            input_offset: 41,
            index: 2,
        },
        epoch: 7,
    };
    let cases = [
        (Outcome::Ok(vec![1, 0xff]), "ok:01ff"),
        (
            Outcome::Error {
                code: 503,
                detail: "unavailable".to_owned(),
            },
            "error:503:unavailable",
        ),
        (Outcome::Timeout, "timeout"),
        (Outcome::Unknown, "unknown"),
        (Outcome::Backpressure, "backpressure"),
        // A held request's answer is read as backpressure (#71).
        (Outcome::Held, "backpressure"),
    ];
    for (offset, (outcome, want)) in cases.into_iter().enumerate() {
        let response = Response { request, outcome };
        let given = Input {
            // Not passed when the input is a response.
            payload: b"poison",
            response: Some(&response),
            ..input(offset as u64, b"")
        };
        let got = outputs(wl.step(given).unwrap());
        assert_eq!(
            String::from_utf8(got[0].payload.clone()).unwrap(),
            format!("response:41:2:7:{want}")
        );
    }
}

#[test]
fn the_guest_sees_the_metadata_it_is_given() {
    let mut wl = load(Limits::default());
    let meta = Input {
        stream: "sensors",
        incarnation: 0,
        offset: 17,
        step_offset: 17,
        timestamp_micros: 1_700_000_000_000_001,
        key: Some(b"\x01\xff"),
        payload: b"meta",
        publisher: None,
        response: None,
        asker: None,
    };
    let got = outputs(wl.step(meta).unwrap());
    assert_eq!(
        got[0].payload,
        b"sensors 0 17 1700000000000001 01ff 6d657461"
    );
    let got = outputs(wl.step(input(3, b"meta")).unwrap());
    assert_eq!(
        String::from_utf8(got[0].payload.clone()).unwrap(),
        format!("{STREAM} 0 3 3000 - 6d657461")
    );
}

#[test]
fn a_0_3_guest_sees_the_publisher() {
    let mut wl = load(Limits::default());
    let mut given = input(0, b"publisher");
    given.publisher = Some("p:alice");
    assert_eq!(outputs(wl.step(given).unwrap())[0].payload, b"p:alice");
    // None is none, and not an empty name.
    assert_eq!(payloads(&mut wl, b"publisher").unwrap(), [b"-".to_vec()]);
    let mut empty = input(1, b"publisher");
    empty.publisher = Some("");
    assert_eq!(outputs(wl.step(empty).unwrap())[0].payload, b"");
}

#[test]
fn a_0_2_guest_runs_and_never_sees_the_publisher() {
    // The counter is built against contract 0.2.
    let component = felixd_testkit::workload("counter");
    let run = |publisher| {
        let mut wl = Runtime::new()
            .unwrap()
            .load(&component, Limits::default())
            .unwrap();
        let mut given = input(0, b"x");
        given.publisher = publisher;
        let first = wl.step(given).unwrap();
        (first, wl.snapshot().unwrap(), wl.inspect().unwrap())
    };
    let with = run(Some("p:alice"));
    assert_eq!(with, run(None));
    assert_eq!(
        outputs(with.0),
        [Output::unnamed(1u64.to_be_bytes().to_vec())]
    );
}

#[test]
fn a_snapshot_of_many_chunks_restores_identically() {
    let mut original = load(Limits::default());
    for step in ["chunks:5", "touch:1", "touch:3", "touch:3"] {
        original.step(input(0, step.as_bytes())).unwrap();
    }
    let chunks = original.snapshot().unwrap();
    assert_eq!(chunks.len(), 5);
    let inspect = original.inspect().unwrap();
    assert_eq!(inspect, r#"{"chunks":[0,1,0,2,0]}"#);
    // Taking a snapshot does not change the state.
    assert_eq!(original.snapshot().unwrap(), chunks);

    let mut restored = load(Limits::default());
    let refs: Vec<&[u8]> = chunks.iter().map(Vec::as_slice).collect();
    restored.restore(&refs).unwrap();
    assert_eq!(restored.inspect().unwrap(), inspect);
    for wl in [&mut original, &mut restored] {
        wl.step(input(1, b"touch:4")).unwrap();
    }
    assert_eq!(restored.snapshot().unwrap(), original.snapshot().unwrap());
    // Only the touched chunk changed.
    let after = original.snapshot().unwrap();
    let changed: Vec<usize> = (0..5).filter(|&i| after[i] != chunks[i]).collect();
    assert_eq!(changed, [4]);
}

#[test]
fn a_chunk_over_4_mib_breaks_the_contract() {
    let mut wl = load(Limits::default());
    wl.step(input(0, b"big-chunk")).unwrap();
    let failed = failure(wl.snapshot());
    assert_eq!(failed.kind, FailureKind::Contract);
    assert!(failed.message.contains("4194304"), "{}", failed.message);
}

#[test]
fn more_than_65536_chunks_break_the_contract() {
    let mut wl = load(Limits::default());
    wl.step(input(0, b"chunks:65536")).unwrap();
    assert_eq!(wl.snapshot().unwrap().len(), 65_536);
    wl.step(input(1, b"chunks:65537")).unwrap();
    assert_eq!(failure(wl.snapshot()).kind, FailureKind::Contract);
}

#[test]
fn a_snapshot_runs_under_snapshot_fuel_not_step_fuel() {
    // Each chunk call fits in the step fuel, all of them together do not.
    let limits = Limits {
        fuel_per_call: 2_000_000,
        snapshot_fuel: 200_000_000,
        ..Limits::default()
    };
    let mut wl = load(limits);
    wl.step(input(0, b"chunks:20000")).unwrap();
    let chunks = wl.snapshot().unwrap();
    let refs: Vec<&[u8]> = chunks.iter().map(Vec::as_slice).collect();
    load(limits).restore(&refs).unwrap();

    let tight = Limits {
        snapshot_fuel: 2_000_000,
        ..limits
    };
    let mut wl = load(tight);
    wl.step(input(0, b"chunks:20000")).unwrap();
    assert!(matches!(
        wl.snapshot(),
        Err(WorkloadError::SnapshotOutOfFuel)
    ));
    assert_eq!(
        failure(load(tight).restore(&refs)).kind,
        FailureKind::OutOfFuel
    );
}

#[test]
fn a_contract_01_workload_is_refused() {
    let err = Runtime::new()
        .unwrap()
        .load(&felixd_testkit::contract_01_component(), Limits::default())
        .err()
        .expect("refused");
    assert!(matches!(err, LoadError::Contract01), "{err}");
    assert!(err.to_string().contains("felixd:workload@0.1.0"), "{err}");
}

#[test]
fn a_snapshot_that_runs_out_of_fuel_does_not_fail_the_workload() {
    let limits = Limits {
        fuel_per_call: 2_000_000,
        snapshot_fuel: 2_000_000,
        ..Limits::default()
    };
    let mut wl = load(limits);
    wl.step(input(0, b"chunks:20000")).unwrap();
    assert!(matches!(
        wl.snapshot(),
        Err(WorkloadError::SnapshotOutOfFuel)
    ));
    assert!(wl.failure().is_none());
}

/// The requests a workload asks for at its spec's bound on outstanding
/// requests are held; a response to a request frees its place, and a held
/// request's own answer frees none (#71).
#[test]
fn a_request_asked_for_at_the_bound_is_held() {
    let mut wl = load(Limits::default());
    wl.set_effects(Effects {
        max_outstanding: Some(2),
        ..bound(&["felixd:http/fetch@0.1.0"], &[])
    });
    let ask = b"request:felixd:http/fetch@0.1.0::GET /";
    let held = |stepped: Stepped| match stepped {
        Stepped::Outputs(outputs) => match &outputs[..] {
            [Emit::Request(request)] => request.held,
            other => panic!("{other:?}"),
        },
        other => panic!("{other:?}"),
    };
    assert!(!held(wl.step(input(0, ask)).unwrap()));
    assert!(!held(wl.step(input(1, ask)).unwrap()));
    assert_eq!(wl.outstanding(), 2);
    assert!(held(wl.step(input(2, ask)).unwrap()));
    assert_eq!(wl.outstanding(), 2);
    let answer = |outcome| Response {
        request: EffectId {
            header: OutputHeader {
                input_offset: 0,
                index: 0,
            },
            epoch: 1,
        },
        outcome,
    };
    let held_answer = answer(Outcome::Held);
    wl.step(Input {
        response: Some(&held_answer),
        ..input(3, b"")
    })
    .unwrap();
    assert_eq!(wl.outstanding(), 2);
    let timeout = answer(Outcome::Timeout);
    wl.step(Input {
        response: Some(&timeout),
        ..input(4, b"")
    })
    .unwrap();
    assert_eq!(wl.outstanding(), 1);
    assert!(!held(wl.step(input(5, ask)).unwrap()));
    assert_eq!(wl.outstanding(), 2);
    // A restore carries the count on, as a snapshot recorded it.
    let mut restored = load(Limits::default());
    restored.set_effects(wl.effects().clone());
    let chunks = wl.snapshot().unwrap();
    let chunks: Vec<&[u8]> = chunks.iter().map(Vec::as_slice).collect();
    restored.restore(&chunks).unwrap();
    restored.set_outstanding(wl.outstanding());
    assert!(held(restored.step(input(6, ask)).unwrap()));
    // With no bound, nothing is held.
    wl.set_effects(bound(&["felixd:http/fetch@0.1.0"], &[]));
    assert!(!held(wl.step(input(7, ask)).unwrap()));
    assert_eq!(wl.outstanding(), 3);
}
