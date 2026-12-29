use super::*;
use crate::class::ErrorClass;

fn header(input_offset: u64, index: u32) -> OutputHeader {
    OutputHeader {
        input_offset,
        index,
    }
}

/// A replay where inputs 0..n each produce one output, `[i]`, and input 2
/// produces a second one.
fn replay(n: u64) -> Vec<Expected> {
    let mut expected = Vec::new();
    for i in 0..n {
        expected.push(Expected::output(header(i, 0), vec![i as u8]));
        if i == 2 {
            expected.push(Expected::output(header(2, 1), vec![99]));
        }
    }
    expected
}

fn record(input: u64, index: u32, epoch: u64, payload: &[u8]) -> Vec<u8> {
    output::encode(header(input, index), epoch, payload)
}

fn encode(e: &Expected, epoch: u64) -> Vec<u8> {
    match &e.produced {
        Produced::Output { name, key, payload } => {
            let addressed = output::Addressed {
                name,
                key: key.as_deref(),
                payload,
            };
            output::encode_addressed(e.header, epoch, addressed).unwrap()
        }
        Produced::Rejection { code, detail } => output::encode_rejection(
            e.header.input_offset,
            epoch,
            output::Rejected {
                code: *code,
                detail,
            },
        ),
        Produced::Request { .. } => e.produced.encode(e.header, epoch).unwrap(),
    }
}

/// The stream an uninterrupted owner at epoch 1 would write.
fn clean(expected: &[Expected]) -> Vec<Vec<u8>> {
    expected.iter().map(|e| encode(e, 1)).collect()
}

fn run(expected: &[Expected], records: &[Vec<u8>], complete: bool) -> Vec<Finding> {
    let records: Vec<(u64, &[u8])> = records
        .iter()
        .enumerate()
        .map(|(i, r)| (i as u64, r.as_slice()))
        .collect();
    check(expected, &records, complete)
}

#[test]
fn a_clean_stream_has_no_findings() {
    let expected = replay(5);
    assert_eq!(run(&expected, &clean(&expected), true), []);
}

#[test]
fn an_owner_change_is_not_a_finding() {
    let expected = replay(5);
    let mut records = clean(&expected);
    for r in &mut records[3..] {
        let (w, p) = output::decode(r).unwrap().output().unwrap();
        *r = output::encode(w.header, 2, p.payload);
    }
    assert_eq!(run(&expected, &records, true), []);
}

#[test]
fn claims_between_outputs_are_not_findings() {
    let expected = replay(5);
    let mut records = vec![output::encode_claim(1, "")];
    records.extend(clean(&expected[..3]));
    records.push(output::encode_claim(2, ""));
    records.push(output::encode_claim(3, ""));
    records.extend(expected[3..].iter().map(|e| encode(e, 3)));
    records.push(output::encode_claim(4, ""));
    assert_eq!(run(&expected, &records, true), []);
}

#[test]
fn an_output_below_a_claims_epoch_is_a_regression() {
    let expected = replay(2);
    let records = vec![
        record(0, 0, 1, &[0]),
        output::encode_claim(2, ""),
        record(1, 0, 1, &[1]),
    ];
    assert_eq!(
        run(&expected, &records, true),
        [Finding::EpochRegression {
            offset: 2,
            epoch: 1,
            previous: 2
        }]
    );
}

#[test]
fn a_missing_output_is_a_gap() {
    let expected = replay(5);
    let mut records = clean(&expected);
    records.remove(3);
    assert_eq!(
        run(&expected, &records, true),
        [Finding::Gap {
            header: header(2, 1)
        }]
    );
}

#[test]
fn a_repeated_output_is_a_duplicate() {
    let expected = replay(5);
    let mut records = clean(&expected);
    records.insert(2, records[1].clone());
    assert_eq!(
        run(&expected, &records, true),
        [Finding::Duplicate {
            offset: 2,
            header: header(1, 0),
            first: 1
        }]
    );
}

#[test]
fn outputs_written_out_of_order_are_found() {
    let expected = replay(5);
    let mut records = clean(&expected);
    records.swap(0, 1);
    assert_eq!(
        run(&expected, &records, true),
        [Finding::OutOfOrder {
            offset: 1,
            header: header(0, 0),
            after: header(1, 0)
        }]
    );
}

#[test]
fn a_lower_epoch_after_a_higher_one_is_a_regression() {
    let expected = replay(3);
    let records = vec![
        record(0, 0, 2, &[0]),
        record(1, 0, 1, &[1]),
        record(2, 0, 2, &[2]),
        record(2, 1, 2, &[99]),
    ];
    assert_eq!(
        run(&expected, &records, true),
        [Finding::EpochRegression {
            offset: 1,
            epoch: 1,
            previous: 2
        }]
    );
}

#[test]
fn a_payload_unlike_the_replay_differs() {
    let expected = replay(2);
    let records = vec![record(0, 0, 1, &[0]), record(1, 0, 1, &[7])];
    assert_eq!(
        run(&expected, &records, true),
        [Finding::Differs {
            offset: 1,
            header: header(1, 0)
        }]
    );
}

#[test]
fn an_output_the_replay_did_not_produce_is_unexpected() {
    let expected = replay(2);
    let mut records = clean(&expected);
    records.push(record(0, 5, 1, &[0]));
    assert_eq!(
        run(&expected, &records, true),
        [Finding::Unexpected {
            offset: 2,
            header: header(0, 5)
        }]
    );
}

#[test]
fn garbage_is_undecodable() {
    let expected = replay(1);
    let records = vec![clean(&expected)[0].clone(), b"x".to_vec()];
    let findings = run(&expected, &records, true);
    assert!(
        matches!(findings[..], [Finding::Undecodable { offset: 1, .. }]),
        "{findings:?}"
    );
}

#[test]
fn a_short_stream_is_behind_only_when_it_should_be_complete() {
    let expected = replay(5);
    let records = clean(&expected)[..4].to_vec();
    assert_eq!(run(&expected, &records, false), []);
    assert_eq!(
        run(&expected, &records, true),
        [Finding::Behind {
            missing: 2,
            first: header(3, 0)
        }]
    );
    assert_eq!(
        run(&expected, &[], true),
        [Finding::Behind {
            missing: 6,
            first: header(0, 0)
        }]
    );
}

#[test]
fn findings_read_as_sentences() {
    let finding = Finding::Duplicate {
        offset: 9,
        header: header(4, 0),
        first: 4,
    };
    assert_eq!(
        finding.to_string(),
        "duplicate at offset 9: input 4 output 0 is already at offset 4"
    );
}

fn snap(input_offset: u64, output_tail: u64) -> Vec<u8> {
    snapshot::encode(
        SnapshotHeader {
            input_offset,
            output_tail,
            outstanding: 0,
            alarm: None,
        },
        1,
        b"state",
    )
}

#[test]
fn a_snapshot_tail_must_split_the_stream_at_its_input() {
    // Inputs 0, 1, 3 and 4 have one output each; offset 2 is a gap.
    let records: Vec<Vec<u8>> = [0, 1, 3, 4]
        .iter()
        .map(|&i| record(i, 0, 1, &[0]))
        .collect();
    let on_stream: Vec<(u64, &[u8])> = [0, 1, 3, 4]
        .iter()
        .zip(&records)
        .map(|(&o, r)| (o, r.as_slice()))
        .collect();
    let good = [snap(1, 2), snap(1, 3), snap(2, 3), snap(4, 5), snap(0, 1)];
    let bad = [snap(1, 4), snap(3, 3), snap(4, 3), snap(0, 0)];
    let snapshots: Vec<(u64, &[u8])> = good
        .iter()
        .enumerate()
        .map(|(i, s)| (i as u64, s.as_slice()))
        .collect();
    assert_eq!(check_snapshots(&snapshots, &on_stream, 5), vec![]);
    for (i, s) in bad.iter().enumerate() {
        let found = check_snapshots(&[(i as u64, s.as_slice())], &on_stream, 5);
        assert!(
            matches!(found.as_slice(), [Finding::SnapshotTail { .. }]),
            "snapshot {i}: {found:?}"
        );
    }
}

#[test]
fn a_snapshot_tail_past_the_stream_is_a_finding() {
    let r = record(0, 0, 1, &[0]);
    let found = check_snapshots(&[(0, &snap(0, 2))], &[(0, &r)], 1);
    assert_eq!(
        found,
        vec![Finding::SnapshotTail {
            offset: 0,
            header: SnapshotHeader {
                input_offset: 0,
                output_tail: 2,
                outstanding: 0,
                alarm: None,
            },
            from: 1,
            to: 1,
        }]
    );
}

#[test]
fn claims_do_not_move_a_snapshots_bounds() {
    // Outputs of inputs 0 and 1 at offsets 0 and 2, with claims at 1 and 3.
    let records = [
        record(0, 0, 1, &[0]),
        output::encode_claim(2, ""),
        record(1, 0, 2, &[1]),
        output::encode_claim(3, ""),
    ];
    let on_stream: Vec<(u64, &[u8])> = records
        .iter()
        .enumerate()
        .map(|(i, r)| (i as u64, r.as_slice()))
        .collect();
    for (s, ok) in [(snap(0, 1), true), (snap(0, 2), true), (snap(0, 3), false)] {
        let found = check_snapshots(&[(0, &s)], &on_stream, 4);
        assert_eq!(found.is_empty(), ok, "{found:?}");
    }
    for tail in [3, 4] {
        assert_eq!(check_snapshots(&[(0, &snap(1, tail))], &on_stream, 4), []);
    }
}

/// `replay(5)`, but the workload rejects input 3.
fn with_rejection() -> Vec<Expected> {
    let mut expected = replay(5);
    let at = expected
        .iter()
        .position(|e| e.header == header(3, 0))
        .unwrap();
    expected[at] = Expected::rejection(3, 22, b"bad".to_vec());
    expected
}

#[test]
fn a_rejection_is_checked_like_an_output() {
    let expected = with_rejection();
    let records = clean(&expected);
    assert_eq!(run(&expected, &records, true), []);
    // Missing, repeated and differing rejections are found like outputs.
    let mut missing = records.clone();
    missing.remove(4);
    assert_eq!(
        run(&expected, &missing, true),
        [Finding::Gap {
            header: header(3, 0)
        }]
    );
    let mut twice = records.clone();
    twice.insert(5, records[4].clone());
    assert!(matches!(
        run(&expected, &twice, true).as_slice(),
        [Finding::Duplicate { offset: 5, .. }]
    ));
    let mut other = records.clone();
    other[4] = encode(&Expected::rejection(3, 23, b"bad".to_vec()), 1);
    assert_eq!(
        run(&expected, &other, true),
        [Finding::Differs {
            offset: 4,
            header: header(3, 0)
        }]
    );
}

fn request(credential: Option<&str>) -> Produced {
    Produced::Request {
        kind: "felixd:http/fetch@0.1.0".to_owned(),
        credential: credential.map(str::to_owned),
        body: b"GET /".to_vec(),
        held: false,
        target: None,
        key: None,
    }
}

#[test]
fn a_request_is_checked_like_an_output() {
    let mut expected = replay(5);
    let at = expected
        .iter()
        .position(|e| e.header == header(3, 0))
        .unwrap();
    expected[at].produced = request(None);
    let records = clean(&expected);
    assert_eq!(run(&expected, &records, true), []);
    let mut missing = records.clone();
    missing.remove(4);
    assert_eq!(
        run(&expected, &missing, true),
        [Finding::Gap {
            header: header(3, 0)
        }]
    );
    for differs in [request(Some("k")), Produced::unnamed(b"GET /".to_vec())] {
        let mut other = records.clone();
        other[4] = differs.encode(header(3, 0), 1).unwrap();
        assert_eq!(
            run(&expected, &other, true),
            [Finding::Differs {
                offset: 4,
                header: header(3, 0)
            }]
        );
    }
}

#[test]
fn an_output_where_the_replay_rejects_differs() {
    let expected = with_rejection();
    let mut records = clean(&expected);
    records[4] = record(3, 0, 1, &[3]);
    assert_eq!(
        run(&expected, &records, true),
        [Finding::Differs {
            offset: 4,
            header: header(3, 0)
        }]
    );
}

#[test]
fn a_rejection_where_the_replay_outputs_differs() {
    let expected = replay(5);
    let mut records = clean(&expected);
    records[4] = encode(&Expected::rejection(3, 22, b"bad".to_vec()), 1);
    assert_eq!(
        run(&expected, &records, true),
        [Finding::Differs {
            offset: 4,
            header: header(3, 0)
        }]
    );
}

#[test]
fn an_output_of_another_name_differs() {
    let expected = replay(2);
    let mut records = clean(&expected);
    let addressed = output::Addressed {
        name: "other",
        key: None,
        payload: &[1],
    };
    records[1] = output::encode_addressed(header(1, 0), 1, addressed).unwrap();
    assert_eq!(
        run(&expected, &records, true),
        [Finding::Differs {
            offset: 1,
            header: header(1, 0)
        }]
    );
}

#[test]
fn a_rejection_moves_a_snapshots_bounds_like_an_output() {
    // Input 0 is rejected at offset 0; input 1 has an output at offset 1.
    let records = [
        output::encode_rejection(
            0,
            1,
            output::Rejected {
                code: 1,
                detail: b"",
            },
        ),
        record(1, 0, 1, &[1]),
    ];
    let on_stream: Vec<(u64, &[u8])> = records
        .iter()
        .enumerate()
        .map(|(i, r)| (i as u64, r.as_slice()))
        .collect();
    assert_eq!(check_snapshots(&[(0, &snap(0, 1))], &on_stream, 2), []);
    assert!(!check_snapshots(&[(0, &snap(0, 0))], &on_stream, 2).is_empty());
}

#[test]
fn manifests_are_checked_and_chunks_are_not_snapshots() {
    let r = record(0, 0, 1, &[0]);
    let chunk = snapshot::encode_chunk(1, &snapshot::sha256(b"s"), b"s");
    let manifest = |output_tail| {
        snapshot::encode_manifest(&snapshot::Manifest {
            taken: snapshot::Taken {
                header: SnapshotHeader {
                    input_offset: 0,
                    output_tail,
                    outstanding: 0,
                    alarm: None,
                },
                epoch: 1,
            },
            chunks: vec![],
            abi: None,
            addresses: Vec::new(),
        })
    };
    let good = manifest(1);
    let snapshots = [(0, chunk.as_slice()), (1, good.as_slice())];
    assert_eq!(check_snapshots(&snapshots, &[(0, &r)], 1), []);
    let bad = manifest(2);
    assert!(matches!(
        check_snapshots(&[(0, &chunk), (1, &bad)], &[(0, &r)], 1).as_slice(),
        [Finding::SnapshotTail { offset: 1, .. }]
    ));
}

#[test]
fn each_input_runs_under_the_spec_of_the_claim_before_it() {
    let at = |input: u64, epoch: u64| output::encode(header(input, 0), epoch, b"x");
    let records = [
        output::encode_claim(1, ""),
        at(0, 1),
        output::encode_claim_under(2, 10, 10, "a"),
        at(1, 2),
        at(2, 2),
        // A claim under the same spec changes nothing.
        output::encode_claim_under(3, 10, 10, "b"),
        at(3, 3),
        // Two changes with no output between: the later one runs from 4.
        output::encode_claim_under(4, 11, 11, "a"),
        output::encode_claim_under(5, 12, 12, "b"),
        at(4, 5),
    ];
    assert_eq!(
        specs_applied(records.iter().map(Vec::as_slice), |_| true),
        [(1, 10), (4, 12)]
    );
    assert_eq!(
        specs_claimed(records.iter().map(Vec::as_slice)),
        [10, 11, 12]
    );
}

#[test]
fn a_refused_claim_does_not_displace_the_spec_before_it() {
    let records = [
        output::encode_claim_under(1, 10, 10, "a"),
        // Refused by its owner, which stepped nothing.
        output::encode_claim_under(2, 11, 11, "b"),
    ];
    assert_eq!(
        specs_applied(records.iter().map(Vec::as_slice), |spec| spec != 11),
        [(0, 10)]
    );
}

#[test]
fn a_claim_under_an_older_spec_than_one_claimed_is_passed_over() {
    let at = |input: u64, epoch: u64| output::encode(header(input, 0), epoch, b"x");
    let records = [
        output::encode_claim_under(1, 10, 10, "a"),
        at(0, 1),
        output::encode_claim_under(2, 12, 12, "a"),
        at(1, 2),
        // A node with a stale view claimed under 11 and refused it.
        output::encode_claim_under(3, 11, 11, "b"),
    ];
    assert_eq!(
        specs_applied(records.iter().map(Vec::as_slice), |_| true),
        [(0, 10), (1, 12)]
    );
}

#[test]
fn a_claim_below_a_refused_claims_floor_is_passed_over() {
    let at = |input: u64, epoch: u64| output::encode(header(input, 0), epoch, b"x");
    let records = [
        output::encode_claim_under(1, 10, 10, "a"),
        at(0, 1),
        // Refused after claiming, which still raises the floor to 13.
        output::encode_claim_under(2, 13, 13, "b"),
        // Below that floor, so its owner refused it too.
        output::encode_claim_under(3, 12, 13, "c"),
        at(1, 3),
    ];
    assert_eq!(
        specs_applied(records.iter().map(Vec::as_slice), |spec| spec != 13),
        [(0, 10)]
    );
}

/// rA's claim and outputs, then rB, a new module its owner refused after
/// claiming. Every input is judged under rA, whatever the cache now says.
#[test]
fn a_refused_new_module_never_decides_what_a_check_runs() {
    use crate::spec::{Limits, WorkloadSpec, WorkloadState};
    let spec = |module: &str, fuel: u64| WorkloadSpec {
        reads_output: Default::default(),
        start_from: None,
        names: Default::default(),
        settings: Default::default(),
        owner: None,
        on: Default::default(),
        labels: Default::default(),
        render: false,
        module: module.into(),
        inputs: vec!["in".into()],
        output: "wl.wl.out".into(),
        snapshot_every: 1000,
        snapshot_every_ms: None,
        snapshot_every_fuel: None,
        keep_snapshots: None,
        archive_every: None,
        keep_archive: None,
        restart_intensity: None,
        change: None,
        upgrades: Vec::new(),
        state: WorkloadState::Running,
        group: None,
        limits: Limits {
            fuel_per_call: fuel,
            ..Limits::default()
        },
        failure: None,
        effects: Default::default(),
        skips: Default::default(),
        reads: 0,
        abi: None,
        record: None,
        view: None,
        answers: None,
    };
    let (a, b) = (spec("aa", 100), spec("bb", 1));
    let claimed = HashMap::from([(0, a.clone()), (1, b.clone())]);
    let records = [
        output::encode_claim_under(1, 0, 0, "x"),
        output::encode(header(0, 0), 1, b"x"),
        output::encode_claim_under(2, 1, 1, "y"),
    ];
    let cached = WorkloadSpec {
        record: Some(1),
        ..b.clone()
    };
    let (lineage, limits) = judged_under(&cached, &claimed, records.iter().map(Vec::as_slice));
    assert_eq!(lineage.module, "aa");
    assert_eq!(limits, [(0, a.runs_under())]);
}

/// A needs-operator record for r0 is the stream's first record, then r1
/// claims and writes. The check runs r1's module and limits, not the cache's
/// r2, which changed the input and was refused.
#[test]
fn a_needs_operator_record_before_the_first_claim_is_passed_over() {
    use crate::class::OperatorReason;
    use crate::spec::{Limits, WorkloadSpec, WorkloadState};
    let spec = |input: &str, fuel: u64| WorkloadSpec {
        reads_output: Default::default(),
        start_from: None,
        names: Default::default(),
        settings: Default::default(),
        owner: None,
        on: Default::default(),
        labels: Default::default(),
        render: false,
        module: "aa".into(),
        inputs: vec![input.into()],
        output: "wl.wl.out".into(),
        snapshot_every: 1000,
        snapshot_every_ms: None,
        snapshot_every_fuel: None,
        keep_snapshots: None,
        archive_every: None,
        keep_archive: None,
        restart_intensity: None,
        change: None,
        upgrades: Vec::new(),
        state: WorkloadState::Running,
        group: None,
        limits: Limits {
            fuel_per_call: fuel,
            ..Limits::default()
        },
        failure: None,
        effects: Default::default(),
        skips: Default::default(),
        reads: 0,
        abi: None,
        record: None,
        view: None,
        answers: None,
    };
    let (r1, r2) = (spec("in", 100), spec("other", 1));
    let claimed = HashMap::from([(1, r1.clone())]);
    let records = [
        output::encode_needs_operator(0, 0, OperatorReason::ModuleMissing, "gone"),
        output::encode_claim_under(1, 1, 1, "x"),
        output::encode(header(0, 0), 1, b"x"),
    ];
    let cached = WorkloadSpec {
        record: Some(2),
        ..r2
    };
    let (lineage, limits) = judged_under(&cached, &claimed, records.iter().map(Vec::as_slice));
    assert_eq!(lineage.inputs, ["in"]);
    assert_eq!(limits, [(0, r1.runs_under())]);
}

/// A degraded record is the stream's first record, because its holder never
/// got its claim on. r1 then claims and writes. The check runs r1's module,
/// not the cache's r2.
#[test]
fn a_degraded_record_before_the_first_claim_is_passed_over() {
    use crate::spec::{WorkloadSpec, WorkloadState};
    let spec = |input: &str| WorkloadSpec {
        reads_output: Default::default(),
        start_from: None,
        names: Default::default(),
        settings: Default::default(),
        owner: None,
        on: Default::default(),
        labels: Default::default(),
        render: false,
        module: "aa".into(),
        inputs: vec![input.into()],
        output: "wl.wl.out".into(),
        snapshot_every: 1000,
        snapshot_every_ms: None,
        snapshot_every_fuel: None,
        keep_snapshots: None,
        archive_every: None,
        keep_archive: None,
        restart_intensity: None,
        change: None,
        upgrades: Vec::new(),
        state: WorkloadState::Running,
        group: None,
        limits: Default::default(),
        failure: None,
        effects: Default::default(),
        skips: Default::default(),
        reads: 0,
        abi: None,
        record: None,
        view: None,
        answers: None,
    };
    let claimed = HashMap::from([(1, spec("in"))]);
    let records = [
        output::encode_degraded(0, 1, ErrorClass::Transient, "node-a", "gone"),
        output::encode_claim_under(1, 1, 1, "x"),
        output::encode(header(0, 0), 1, b"x"),
    ];
    let cached = WorkloadSpec {
        record: Some(2),
        ..spec("other")
    };
    let (lineage, _) = judged_under(&cached, &claimed, records.iter().map(Vec::as_slice));
    assert_eq!(lineage.inputs, ["in"]);
}

/// Unlike a needs-operator record, a degraded one says nothing about which
/// specs are refused, so a claim below its spec record still runs.
#[test]
fn a_degraded_record_does_not_raise_the_floor() {
    let records = [
        output::encode_claim_under(1, 10, 10, "a"),
        output::encode(header(0, 0), 1, b"x"),
        output::encode_degraded(2, 13, ErrorClass::Transient, "node-a", "gone"),
        output::encode_claim_under(3, 12, 12, "c"),
        output::encode(header(1, 0), 3, b"x"),
    ];
    assert_eq!(
        specs_applied(records.iter().map(Vec::as_slice), |_| true),
        [(0, 10), (1, 12)]
    );
}

#[test]
fn a_degraded_record_between_outputs_is_not_a_finding() {
    let expected = replay(5);
    let mut records = vec![output::encode_claim(1, "")];
    records.extend(clean(&expected[..3]));
    records.push(output::encode_degraded(
        1,
        0,
        ErrorClass::Transient,
        "node-a",
        "lost the broker",
    ));
    records.push(output::encode_claim(2, ""));
    records.extend(expected[3..].iter().map(|e| encode(e, 2)));
    assert_eq!(run(&expected, &records, true), []);
    // Its epoch is checked like any record's.
    records[4] = output::encode_degraded(5, 0, ErrorClass::Transient, "node-a", "x");
    assert!(
        run(&expected, &records, true)
            .iter()
            .any(|f| matches!(f, Finding::EpochRegression { .. }))
    );
}

/// A needs-operator record for r13 raises the floor like a claim: a stale
/// owner of r12 that claims after it refuses its spec.
#[test]
fn a_needs_operator_record_raises_the_floor() {
    use crate::class::OperatorReason;
    let records = [
        output::encode_claim_under(1, 10, 10, "a"),
        output::encode(header(0, 0), 1, b"x"),
        output::encode_needs_operator(2, 13, OperatorReason::ModuleMissing, "gone"),
        output::encode_claim_under(3, 12, 13, "c"),
        output::encode(header(1, 0), 3, b"x"),
    ];
    assert_eq!(
        specs_applied(records.iter().map(Vec::as_slice), |_| true),
        [(0, 10)]
    );
}

fn stage(id: &str, input: &str) -> (String, Vec<String>) {
    (id.to_owned(), vec![input.to_owned()])
}

#[test]
fn a_pipeline_is_checked_upstream_first() {
    let workloads = [
        stage("c", "wl.b.out"),
        stage("a", "in"),
        stage("other", "in"),
        stage("b", "wl.a.out"),
    ];
    assert_eq!(upstream_first(&workloads), ["a", "b", "c", "other"]);
}

#[test]
fn an_upstream_not_being_checked_changes_nothing() {
    let workloads = [stage("c", "wl.b.out"), stage("a", "in")];
    assert_eq!(upstream_first(&workloads), ["c", "a"]);
}

#[test]
fn a_cycle_still_checks_each_workload_once() {
    let workloads = [stage("a", "wl.b.out"), stage("b", "wl.a.out")];
    assert_eq!(upstream_first(&workloads), ["b", "a"]);
}

#[test]
fn a_join_is_checked_after_each_of_its_upstreams() {
    let workloads = [
        (
            "join".to_owned(),
            vec!["wl.b.out".to_owned(), "wl.a.out".to_owned()],
        ),
        stage("b", "in"),
        stage("a", "in"),
    ];
    assert_eq!(upstream_first(&workloads), ["b", "a", "join"]);
}

fn entry(input: u16, offset: u64) -> merge::Entry {
    merge::Entry {
        input,
        offset,
        timestamp_micros: 0,
    }
}

/// Encodes merge records in order, each carrying on from the one before.
fn merge_log(epoch: u64, entries: &[(u16, u64)]) -> Vec<Vec<u8>> {
    let mut next = vec![0, 0];
    let mut log = vec![merge::encode_claim(epoch, &next, "a")];
    for &(input, offset) in entries {
        log.push(merge::encode_entry(epoch, entry(input, offset), &mut next));
    }
    log
}

fn at(log: &[Vec<u8>]) -> Vec<(u64, &[u8])> {
    (0..).zip(log.iter().map(Vec::as_slice)).collect()
}

/// Two inputs whose records' append times are all 0, as `entry` gives.
fn inputs() -> Vec<InputRecords<'static>> {
    let at = |offsets: &[u64]| offsets.iter().map(|&o| (o, 0)).collect();
    vec![("orders", at(&[0, 1, 2])), ("payments", at(&[1, 3]))]
}

#[test]
fn a_merge_log_of_every_record_once_in_input_order_passes() {
    let log = merge_log(1, &[(0, 0), (1, 1), (0, 1), (1, 3), (0, 2)]);
    assert_eq!(check_merge(&at(&log), &inputs(), true), []);
}

#[test]
fn a_merge_log_still_catching_up_is_only_behind_when_complete() {
    let log = merge_log(1, &[(0, 0), (1, 1)]);
    assert_eq!(check_merge(&at(&log), &inputs(), false), []);
    assert_eq!(
        check_merge(&at(&log), &inputs(), true),
        [
            Finding::MergeBehind {
                input: "orders".into(),
                missing: 2,
                first: 1
            },
            Finding::MergeBehind {
                input: "payments".into(),
                missing: 1,
                first: 3
            },
        ]
    );
}

#[test]
fn a_record_merged_twice_skipped_or_missing_is_a_finding() {
    let order = |offset, input: &str, named, expected| Finding::MergeOrder {
        offset,
        input: input.into(),
        named,
        expected,
    };
    let twice = merge_log(1, &[(0, 0), (0, 0), (0, 1), (0, 2)]);
    assert_eq!(
        check_merge(&at(&twice), &inputs(), false),
        [order(2, "orders", 0, Some(1))]
    );
    let skipped = merge_log(1, &[(0, 0), (0, 2)]);
    assert_eq!(
        check_merge(&at(&skipped), &inputs(), false),
        [order(2, "orders", 2, Some(1))]
    );
    let missing = merge_log(1, &[(1, 2)]);
    assert_eq!(
        check_merge(&at(&missing), &inputs(), false),
        [order(1, "payments", 2, Some(1))]
    );
    // A record carrying another cursor than the entries before it leave.
    let mut wrong = merge_log(1, &[(0, 0)]);
    wrong.push(merge::encode_claim(1, &[0, 0], "b"));
    assert_eq!(
        check_merge(&at(&wrong), &inputs(), false),
        [Finding::MergeCursor { offset: 2 }]
    );
}

#[test]
fn a_merge_log_epoch_regression_and_junk_are_findings() {
    let mut log = merge_log(2, &[(0, 0)]);
    log.push(merge::encode_entry(1, entry(0, 1), &mut [1, 0]));
    log.push(b"junk".to_vec());
    let found = check_merge(&at(&log), &inputs(), false);
    assert_eq!(
        found[0],
        Finding::MergeEpochRegression {
            offset: 2,
            epoch: 1,
            previous: 2
        }
    );
    // Epoch 1's entry also follows epoch 2's claim, not its own.
    assert_eq!(
        found[1],
        Finding::MergeUnclaimed {
            offset: 2,
            epoch: 1
        }
    );
    assert!(matches!(
        found[2],
        Finding::UndecodableMerge { offset: 3, .. }
    ));
    assert_eq!(found.len(), 3, "{found:?}");
}

#[test]
fn an_entry_with_another_append_time_than_its_record_is_a_finding() {
    let log = merge_log(1, &[(0, 0), (0, 1)]);
    let mut stamped = inputs();
    stamped[0].1[1].1 = 77;
    assert_eq!(
        check_merge(&at(&log), &stamped, false),
        [Finding::MergeTimestamp {
            offset: 2,
            input: "orders".into(),
            named: 1,
            recorded: 0,
            found: 77
        }]
    );
}

#[test]
fn entries_must_follow_their_epochs_claim() {
    let mut log = merge_log(1, &[(0, 0)]);
    // Epoch 2 merges without having claimed the log.
    log.push(merge::encode_entry(2, entry(0, 1), &mut [1, 0]));
    assert_eq!(
        check_merge(&at(&log), &inputs(), false),
        [Finding::MergeUnclaimed {
            offset: 2,
            epoch: 2
        }]
    );
    // An entry before any claim.
    let first = [
        merge::encode_entry(1, entry(0, 0), &mut [0, 0]),
        merge::encode_claim(1, &[1, 0], "a"),
    ];
    assert_eq!(
        check_merge(&at(&first), &inputs(), false)[0],
        Finding::MergeUnclaimed {
            offset: 0,
            epoch: 1
        }
    );
}

#[test]
fn an_entry_naming_an_input_the_spec_lacks_is_its_own_finding() {
    let mut log = merge_log(1, &[]);
    log.push(merge::encode_entry(1, entry(2, 0), &mut [0, 0, 0]));
    let found = check_merge(&at(&log), &inputs(), false);
    assert_eq!(
        found[0],
        Finding::MergeUnknownInput {
            offset: 1,
            input: 2
        }
    );
}

fn a_trim(step: u64, first_spec: Option<u64>) -> Vec<u8> {
    output::encode_trim(
        1,
        &crate::trim::Trim {
            snapshot: 0,
            step,
            snap_floor: 0,
            merge_floor: 0,
            input_floors: vec![step],
            first_spec,
            claimed: first_spec,
        },
    )
}

/// The stream's first claim is gone. Its trim record says what the stream
/// was written under, and so does a later claim once the head is cut.
#[test]
fn a_trim_record_names_the_spec_when_the_first_claim_is_gone() {
    let out = |input| output::encode(header(input, 0), 1, b"x");
    let from = |records: &[Vec<u8>], cut| lineage_of(records.iter().map(Vec::as_slice), cut);
    let held = [out(5), a_trim(5, Some(3)), out(6)];
    // Nothing at the head names a spec, which is only a stream with no claim
    // unless the head was cut.
    assert_eq!(from(&held, false), None);
    assert_eq!(from(&held, true), Some(3));
    // The trim record is the oldest one kept.
    assert_eq!(from(&held[1..], false), Some(3));
    // A needs-operator record ran nothing and is passed over.
    let parked =
        output::encode_needs_operator(1, 0, crate::class::OperatorReason::ModuleMissing, "");
    assert_eq!(from(&[parked, a_trim(5, Some(3))], false), Some(3));
    // A trim written before it carried a spec names none, and a claim that
    // follows a cut head does.
    let later = [
        out(5),
        a_trim(5, None),
        output::encode_claim_under(2, 4, 4, "n"),
    ];
    assert_eq!(from(&later, true), Some(4));
    assert_eq!(from(&later[1..], false), None);
    // The first claim wins while it is there.
    let whole = [output::encode_claim_under(1, 1, 1, "n"), a_trim(5, Some(1))];
    assert_eq!(from(&whole, false), Some(1));
    assert_eq!(specs_claimed(held.iter().map(Vec::as_slice)), [3]);
}

#[test]
fn a_check_judges_a_cut_stream_under_the_spec_its_trim_carries() {
    use crate::spec::{Limits, WorkloadSpec, WorkloadState};
    let spec = |module: &str, fuel: u64| WorkloadSpec {
        reads_output: Default::default(),
        start_from: None,
        names: Default::default(),
        settings: Default::default(),
        owner: None,
        on: Default::default(),
        labels: Default::default(),
        render: false,
        module: module.into(),
        inputs: vec!["in".into()],
        output: "wl.wl.out".into(),
        snapshot_every: 1000,
        snapshot_every_ms: None,
        snapshot_every_fuel: None,
        keep_snapshots: None,
        archive_every: None,
        keep_archive: None,
        restart_intensity: None,
        change: None,
        upgrades: Vec::new(),
        state: WorkloadState::Running,
        group: None,
        limits: Limits {
            fuel_per_call: fuel,
            ..Limits::default()
        },
        failure: None,
        effects: Default::default(),
        skips: Default::default(),
        reads: 0,
        abi: None,
        record: None,
        view: None,
        answers: None,
    };
    let (written, refused) = (spec("aa", 100), spec("bb", 1));
    let claimed = HashMap::from([(3, written.clone())]);
    let records = [
        output::encode(header(5, 0), 1, b"x"),
        a_trim(5, Some(3)),
        output::encode(header(6, 0), 1, b"x"),
    ];
    let (lineage, _) = judged_from(
        &refused,
        &claimed,
        lineage_of(records.iter().map(Vec::as_slice), true),
        records.iter().map(Vec::as_slice),
    );
    assert_eq!(lineage.module, "aa");
    // Without the trim's spec, the cache's would decide.
    let (lineage, _) = judged_from(&refused, &claimed, None, records.iter().map(Vec::as_slice));
    assert_eq!(lineage.module, "bb");
}

/// A trim says every input up to its step was stepped, which sets where a
/// later claim's limits begin once the outputs that showed it are gone.
#[test]
fn limits_after_a_trim_begin_past_its_step() {
    let records = [a_trim(40, None), output::encode_claim_under(2, 9, 9, "n")];
    assert_eq!(
        specs_applied(records.iter().map(Vec::as_slice), |_| true),
        [(41, 9)]
    );
}

/// A check that starts after a merge log entry sees what a check of the whole
/// log sees after it: the same findings, with the cursor and the epoch taken
/// from that entry.
#[test]
fn a_merge_log_checked_after_a_step_finds_what_the_whole_log_does() {
    let entries = [(0, 0), (1, 1), (0, 1), (1, 3), (0, 2)];
    let log = merge_log(1, &entries);
    let all = inputs();
    assert_eq!(check_merge(&at(&log), &all, true), []);
    // Resume after the entry at offset 3, which merged orders@1 and payments@1.
    let start = MergeStart::of(&log[3]).unwrap();
    assert_eq!(start.next, [2, 2]);
    let rest = &at(&log)[4..];
    let from = |inputs: &[InputRecords<'static>]| {
        inputs
            .iter()
            .zip(&start.next)
            .map(|((name, records), &next)| {
                (
                    *name,
                    records
                        .iter()
                        .copied()
                        .filter(|&(o, _)| o >= next)
                        .collect(),
                )
            })
            .collect::<Vec<InputRecords<'static>>>()
    };
    assert_eq!(check_merge_from(rest, &from(&all), true, Some(&start)), []);

    // The same planted fault is found either way: an entry that merges
    // orders@2 a second time.
    let mut bad = merge_log(1, &entries);
    bad.push(merge::encode_entry(1, entry(0, 2), &mut [3, 4]));
    let whole = check_merge(&at(&bad), &all, false);
    let after = check_merge_from(&at(&bad)[4..], &from(&all), false, Some(&start));
    assert!(!whole.is_empty());
    assert_eq!(whole, after);
    // An entry from an epoch the log never claimed is still one.
    let mut other = merge_log(1, &entries);
    other.push(merge::encode_entry(7, entry(0, 3), &mut [3, 4]));
    assert!(
        check_merge_from(&at(&other)[4..], &from(&all), false, Some(&start))
            .iter()
            .any(|f| matches!(f, Finding::MergeUnclaimed { epoch: 7, .. }))
    );
}

/// The claims below a trim are gone, so its floor is what refuses a claim of
/// an older spec that comes after it.
#[test]
fn a_trims_claimed_spec_refuses_an_older_spec_claimed_after_it() {
    let records = [
        a_trim(40, Some(3)),
        // Refused by its owner, which stepped nothing: spec 2 is below 3.
        output::encode_claim_under(2, 2, 2, "stale"),
        output::encode(header(41, 0), 2, b"x"),
    ];
    assert_eq!(
        specs_applied(records.iter().map(Vec::as_slice), |_| true),
        []
    );
}

/// A record whose epoch is below one that came before the records checked is
/// a regression, though the earlier record is not among them.
#[test]
fn an_epoch_below_the_one_before_the_records_checked_is_a_regression() {
    let expected = replay(2);
    let records = [record(0, 0, 3, &[0])];
    let at = at(&records);
    assert_eq!(check_after(&expected[..1], &at, false, None), []);
    assert_eq!(
        check_after(&expected[..1], &at, false, Some(5)),
        [Finding::EpochRegression {
            offset: 0,
            epoch: 3,
            previous: 5
        }]
    );
}

fn divergence_record(epoch: u64, spec: u64) -> Vec<u8> {
    use crate::output::{Abi, Diverged, encode_divergence};
    encode_divergence(
        epoch,
        &Diverged {
            spec,
            header: header(0, 0),
            snapshot: None,
            node: b"node-a",
            abi: Abi {
                contract: b"0.2.0",
                wasmtime: b"50.0.0",
                felixd: b"1.2.3",
            },
            expected: None,
            actual: None,
            detail: b"",
        },
    )
}

/// As for a degraded record: the first claim, not the divergence record
/// before it, names the module and input the stream was written under.
#[test]
fn a_divergence_record_before_the_first_claim_is_passed_over() {
    use crate::spec::{WorkloadSpec, WorkloadState};
    let spec = |input: &str| WorkloadSpec {
        reads_output: Default::default(),
        start_from: None,
        names: Default::default(),
        settings: Default::default(),
        owner: None,
        on: Default::default(),
        labels: Default::default(),
        render: false,
        module: "aa".into(),
        inputs: vec![input.into()],
        output: "wl.wl.out".into(),
        snapshot_every: 1000,
        snapshot_every_ms: None,
        snapshot_every_fuel: None,
        keep_snapshots: None,
        archive_every: None,
        keep_archive: None,
        restart_intensity: None,
        change: None,
        upgrades: Vec::new(),
        state: WorkloadState::Running,
        group: None,
        limits: Default::default(),
        failure: None,
        effects: Default::default(),
        skips: Default::default(),
        reads: 0,
        abi: None,
        record: None,
        view: None,
        answers: None,
    };
    let claimed = HashMap::from([(1, spec("in"))]);
    let records = [
        divergence_record(0, 1),
        output::encode_claim_under(1, 1, 1, "x"),
        output::encode(header(0, 0), 1, b"x"),
    ];
    let cached = WorkloadSpec {
        record: Some(2),
        ..spec("other")
    };
    let (lineage, _) = judged_under(&cached, &claimed, records.iter().map(Vec::as_slice));
    assert_eq!(lineage.inputs, ["in"]);
}

#[test]
fn a_divergence_record_does_not_raise_the_floor() {
    let records = [
        output::encode_claim_under(1, 10, 10, "a"),
        output::encode(header(0, 0), 1, b"x"),
        divergence_record(2, 13),
        output::encode_claim_under(3, 12, 12, "c"),
        output::encode(header(1, 0), 3, b"x"),
    ];
    assert_eq!(
        specs_applied(records.iter().map(Vec::as_slice), |_| true),
        [(0, 10), (1, 12)]
    );
}

#[test]
fn a_divergence_record_between_outputs_is_not_a_finding() {
    let expected = replay(5);
    let mut records = vec![output::encode_claim(1, "")];
    records.extend(clean(&expected[..3]));
    records.push(divergence_record(1, 0));
    records.push(output::encode_claim(2, ""));
    records.extend(expected[3..].iter().map(|e| encode(e, 2)));
    assert_eq!(run(&expected, &records, true), []);
    // Its epoch is checked like any record's.
    records[4] = divergence_record(5, 0);
    assert!(
        run(&expected, &records, true)
            .iter()
            .any(|f| matches!(f, Finding::EpochRegression { .. }))
    );
}

/// The module takes over at the offset the spec states. A claim of a later
/// spec that lists the upgrade decides it for every input, including ones an
/// earlier claim covered.
#[test]
fn the_latest_spec_that_ran_decides_the_upgrades() {
    use crate::spec::{Limits, Upgrade, WorkloadSpec, WorkloadState};
    let spec = |upgrades: Vec<Upgrade>| WorkloadSpec {
        reads_output: Default::default(),
        start_from: None,
        change: None,
        names: Default::default(),
        settings: Default::default(),
        owner: None,
        on: Default::default(),
        labels: Default::default(),
        render: false,
        module: "aa".into(),
        inputs: vec!["in".into()],
        output: "wl.wl.out".into(),
        snapshot_every: 1000,
        snapshot_every_ms: None,
        snapshot_every_fuel: None,
        keep_snapshots: None,
        archive_every: None,
        keep_archive: None,
        restart_intensity: None,
        upgrades,
        state: WorkloadState::Running,
        group: None,
        limits: Limits::default(),
        failure: None,
        effects: Default::default(),
        skips: Default::default(),
        reads: 0,
        abi: None,
        record: None,
        view: None,
        answers: None,
    };
    let upgraded = spec(vec![Upgrade {
        names: None,
        settings: None,
        at: 10,
        module: "bb".into(),
        abi: None,
        provisional: false,
        from_start: false,
    }]);
    let claimed = HashMap::from([(0, spec(Vec::new())), (1, upgraded.clone())]);
    let records = [
        output::encode_claim_under(1, 0, 0, "x"),
        output::encode(header(0, 0), 1, b"x"),
        output::encode_claim_under(2, 1, 1, "y"),
    ];
    let cached = WorkloadSpec {
        record: Some(1),
        ..upgraded.clone()
    };
    let (lineage, _) = judged_under(&cached, &claimed, records.iter().map(Vec::as_slice));
    assert_eq!(lineage.module, "aa");
    assert_eq!(lineage.upgrades, upgraded.upgrades);
    assert_eq!(lineage.module_at(9), "aa");
    assert_eq!(lineage.module_at(10), "bb");
}

#[test]
fn the_latest_spec_that_ran_decides_the_skips() {
    use crate::spec::{Limits, WorkloadSpec, WorkloadState};
    let spec = |skips: &[u64]| WorkloadSpec {
        reads_output: Default::default(),
        start_from: None,
        names: Default::default(),
        settings: Default::default(),
        owner: None,
        on: Default::default(),
        labels: Default::default(),
        render: false,
        module: "aa".into(),
        inputs: vec!["in".into()],
        output: "wl.wl.out".into(),
        snapshot_every: 1000,
        snapshot_every_ms: None,
        snapshot_every_fuel: None,
        keep_snapshots: None,
        archive_every: None,
        keep_archive: None,
        restart_intensity: None,
        change: None,
        upgrades: Vec::new(),
        state: WorkloadState::Running,
        group: None,
        limits: Limits::default(),
        failure: None,
        effects: Default::default(),
        skips: skips.iter().copied().collect(),
        reads: 0,
        abi: None,
        record: None,
        view: None,
        answers: None,
    };
    let claimed = HashMap::from([(0, spec(&[])), (1, spec(&[1]))]);
    let records = [
        output::encode_claim_under(1, 0, 0, "x"),
        output::encode(header(0, 0), 1, b"x"),
        output::encode_claim_under(2, 1, 1, "y"),
        output::encode(header(2, 0), 2, b"z"),
    ];
    let cached = WorkloadSpec {
        record: Some(1),
        ..spec(&[1])
    };
    let (lineage, _) = judged_under(&cached, &claimed, records.iter().map(Vec::as_slice));
    assert!(lineage.skips(1));
    assert!(!lineage.skips(0) && !lineage.skips(2));
}

fn placed(epoch: u64) -> Vec<u8> {
    use crate::placement::{Authority, Reason};
    PlacementRecord {
        epoch,
        authority: Authority::FirstClaim {
            reason: Reason::NoScheduler,
        },
    }
    .encode()
}

fn placements(records: &[Vec<u8>]) -> Vec<(u64, &[u8])> {
    records
        .iter()
        .enumerate()
        .map(|(i, r)| (i as u64, r.as_slice()))
        .collect()
}

#[test]
fn a_placement_record_for_each_claim_is_clean() {
    let output = [output::encode_claim(1, "a"), output::encode_claim(2, "b")];
    let placed = [placed(1), placed(2)];
    let findings = check_placements(
        &placements(&placed),
        output.iter().map(Vec::as_slice),
        false,
    );
    assert_eq!(findings, vec![]);
}

#[test]
fn a_claim_with_no_placement_record_is_not_a_finding() {
    let output = [output::encode_claim(1, "a"), output::encode_claim(2, "b")];
    let placed = [placed(2)];
    let findings = check_placements(
        &placements(&placed),
        output.iter().map(Vec::as_slice),
        false,
    );
    assert_eq!(findings, vec![]);
}

#[test]
fn a_placement_record_whose_epoch_names_no_claim_is_found() {
    let output = [output::encode_claim(1, "a"), output::encode_claim(3, "b")];
    let placed = [placed(1), placed(2), b"nope".to_vec(), placed(3)];
    let findings = check_placements(
        &placements(&placed),
        output.iter().map(Vec::as_slice),
        false,
    );
    assert_eq!(findings.len(), 2);
    assert_eq!(
        findings[0],
        Finding::PlacementUnclaimed {
            offset: 1,
            epoch: 2
        }
    );
    assert!(matches!(
        findings[1],
        Finding::UndecodablePlacement { offset: 2, .. }
    ));
}

#[test]
fn a_deleted_head_that_took_the_only_claim_is_not_a_finding() {
    // One holder at epoch 5 for long enough that its claim was deleted.
    let output = [record(10, 0, 5, b"x"), record(11, 0, 5, b"y")];
    let placed = [placed(5), placed(6)];
    let cut = check_placements(&placements(&placed), output.iter().map(Vec::as_slice), true);
    assert_eq!(
        cut,
        vec![Finding::PlacementUnclaimed {
            offset: 1,
            epoch: 6
        }]
    );
}

#[test]
fn placement_records_below_a_deleted_head_are_passed_over() {
    let output = [output::encode_claim(5, "a")];
    let placed = [placed(2), placed(5), placed(6)];
    let cut = check_placements(&placements(&placed), output.iter().map(Vec::as_slice), true);
    assert_eq!(
        cut,
        vec![Finding::PlacementUnclaimed {
            offset: 2,
            epoch: 6
        }]
    );
    let whole = check_placements(
        &placements(&placed),
        output.iter().map(Vec::as_slice),
        false,
    );
    assert_eq!(whole.len(), 2);
}

#[test]
fn two_placement_records_for_one_epoch_are_clean() {
    // A retried append after a lost acknowledgement leaves both.
    let output = [output::encode_claim(1, "a")];
    let placed = [placed(1), placed(1)];
    let findings = check_placements(
        &placements(&placed),
        output.iter().map(Vec::as_slice),
        false,
    );
    assert_eq!(findings, vec![]);
}

#[test]
fn a_placement_record_from_a_newer_build_is_clean() {
    let output = [output::encode_claim(1, "a"), output::encode_claim(2, "b")];
    let placed = [
        br#"{"format": 1, "value": {"epoch": 1, "placed": "first-claim", "reason": "some-future-reason"}}"#
            .to_vec(),
        br#"{"format": 1, "value": {"epoch": 2, "placed": "group", "members": ["a"]}}"#.to_vec(),
    ];
    let findings = check_placements(
        &placements(&placed),
        output.iter().map(Vec::as_slice),
        false,
    );
    assert_eq!(findings, vec![]);
}

/// The scheduler's inputs, `sys.facts` holding its records from 4 on, as
/// after its head was deleted, and `sys.specs` all of its own.
fn facts_from_four() -> Vec<InputRecords<'static>> {
    let at = |offsets: &[u64]| offsets.iter().map(|&o| (o, 0)).collect();
    vec![(names::SPECS, at(&[0, 1])), (names::FACTS, at(&[4, 5, 6]))]
}

/// A log whose first claim starts `sys.facts` past a deleted head checks
/// clean from there; any other input started past 0 is still a finding, as
/// is a later claim that moves `sys.facts` on (#274).
#[test]
fn a_log_may_start_sys_facts_at_its_oldest_record_and_nothing_else() {
    let log = |start: [u64; 2], entries: &[(u16, u64)]| {
        let mut next = start.to_vec();
        let mut log = vec![merge::encode_claim(1, &next, "a")];
        for &(input, offset) in entries {
            log.push(merge::encode_entry(1, entry(input, offset), &mut next));
        }
        log
    };
    let entries = [(0, 0), (1, 4), (1, 5), (0, 1), (1, 6)];
    let started = log([0, 4], &entries);
    assert_eq!(check_merge(&at(&started), &facts_from_four(), true), []);

    let specs_late = log([1, 4], &[(0, 1), (1, 4), (1, 5), (1, 6)]);
    assert!(
        check_merge(&at(&specs_late), &facts_from_four(), false)
            .contains(&Finding::MergeCursor { offset: 0 })
    );

    let mut moved = log([0, 4], &[(0, 0), (1, 4)]);
    moved.push(merge::encode_claim(2, &[1, 6], "b"));
    assert!(
        check_merge(&at(&moved), &facts_from_four(), false)
            .contains(&Finding::MergeCursor { offset: 3 })
    );
}
