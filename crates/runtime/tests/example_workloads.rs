//! Runs the example workloads through the host: `step` must give the same
//! outputs on every run, and a restored snapshot must carry on identically.

mod common;

use common::input;
use felixd_core::names;
use felixd_runtime::{Emit, Input, Limits, Output, Runtime, Stepped, Workload};

fn load(name: &str) -> Workload {
    Runtime::new()
        .unwrap()
        .load(&felixd_testkit::workload(name), Limits::default())
        .unwrap()
}

fn window_record(ts: u64, value: i64) -> Vec<u8> {
    let mut r = ts.to_le_bytes().to_vec();
    r.extend(value.to_le_bytes());
    r
}

fn window_inputs() -> Vec<Vec<u8>> {
    let mut inputs: Vec<Vec<u8>> = (0..500u64)
        .map(|i| window_record(i * 1_300, (i as i64 * 37) % 101 - 50))
        .collect();
    inputs.push(vec![1, 2, 3]);
    inputs
}

#[derive(Debug, PartialEq)]
struct Run {
    stepped: Vec<Stepped>,
    snapshot: Vec<Vec<u8>>,
    inspect: String,
}

fn run_all(name: &str, inputs: &[Vec<u8>]) -> Run {
    let mut wl = load(name);
    let stepped = (0..)
        .zip(inputs)
        .map(|(offset, i)| wl.step(input(offset, i)).unwrap())
        .collect();
    Run {
        stepped,
        snapshot: wl.snapshot().unwrap(),
        inspect: wl.inspect().unwrap(),
    }
}

fn out(payload: &[u8]) -> Emit {
    Output::unnamed(payload.to_vec()).into()
}

#[test]
fn counter_outputs_the_running_total() {
    let inputs: Vec<Vec<u8>> = (0..5).map(|i| vec![i]).collect();
    let run = run_all("counter", &inputs);
    let want: Vec<Stepped> = (1..=5u64)
        .map(|n| Stepped::Outputs(vec![out(&n.to_be_bytes())]))
        .collect();
    assert_eq!(run.stepped, want);
    assert_eq!(run.snapshot, [5u64.to_be_bytes()]);
    assert_eq!(run.inspect, r#"{"count":5}"#);
}

#[test]
fn counter_gives_the_same_outputs_every_run() {
    let inputs: Vec<Vec<u8>> = (0..200u8).map(|i| vec![i]).collect();
    assert_eq!(run_all("counter", &inputs), run_all("counter", &inputs));
}

#[test]
fn window_emits_a_summary_when_a_window_closes() {
    let mut wl = load("window");
    let none = Stepped::Outputs(Vec::new());
    assert_eq!(wl.step(input(0, &window_record(1_000, 5))).unwrap(), none);
    assert_eq!(wl.step(input(1, &window_record(9_999, -3))).unwrap(), none);
    let closed = wl.step(input(2, &window_record(10_000, 7))).unwrap();
    assert_eq!(
        closed,
        Stepped::Outputs(vec![out(
            br#"{"window_start":0,"count":2,"sum":2,"min":-3,"max":5}"#
        )])
    );
    // A late record joins the open window instead of reopening an old one.
    assert_eq!(wl.step(input(3, &window_record(2_000, 1))).unwrap(), none);
    assert_eq!(
        wl.step(input(4, &[0; 3])).unwrap(),
        Stepped::Rejected {
            code: 1,
            detail: "an input is 16 bytes, not 3".to_owned()
        }
    );
    assert_eq!(
        wl.inspect().unwrap(),
        r#"{"open":{"start":10000,"count":2,"sum":8,"min":1,"max":7},"emitted":1,"rejected":1}"#
    );
}

#[test]
fn window_gives_the_same_outputs_every_run() {
    let inputs = window_inputs();
    let first = run_all("window", &inputs);
    let outputs = |s: &Stepped| match s {
        Stepped::Outputs(o) => Some(o.len()),
        Stepped::Rejected { .. } => None,
    };
    assert!(first.stepped.iter().any(|s| outputs(s) == Some(1)));
    assert!(first.stepped.iter().any(|s| outputs(s) == Some(0)));
    assert!(first.stepped.iter().any(|s| outputs(s).is_none()));
    assert_eq!(first, run_all("window", &inputs));
}

#[test]
fn window_restored_from_a_snapshot_continues_the_same() {
    let inputs = window_inputs();
    let cut = 217;
    let mut original = load("window");
    let mut expected = Vec::new();
    let mut snapshot = Vec::new();
    for (i, payload) in inputs.iter().enumerate() {
        if i == cut {
            snapshot = original.snapshot().unwrap();
        }
        let stepped = original.step(input(i as u64, payload)).unwrap();
        if i >= cut {
            expected.push(stepped);
        }
    }
    let mut restored = load("window");
    let chunks: Vec<&[u8]> = snapshot.iter().map(Vec::as_slice).collect();
    restored.restore(&chunks).unwrap();
    let got: Vec<_> = inputs[cut..]
        .iter()
        .enumerate()
        .map(|(i, payload)| restored.step(input((cut + i) as u64, payload)).unwrap())
        .collect();
    assert_eq!(got, expected);
    assert_eq!(restored.inspect().unwrap(), original.inspect().unwrap());
}

/// Node facts and spec records as the scheduler's merged inputs: three
/// nodes, workloads coming and going, one node draining and one going
/// silent.
/// Each is `(stream, offset on it, append time, payload)`.
fn scheduler_inputs() -> Vec<(&'static str, u64, u64, Vec<u8>)> {
    use felixd_core::schedule::NodeFact;
    use felixd_core::spec::{Limits, SpecRecord, WorkloadSpec, WorkloadState};
    let fact = |node: &str, draining| NodeFact {
        claims: Default::default(),
        resources: Default::default(),
        leaves: Default::default(),
        drained: Default::default(),
        machine: None,
        reads: None,
        labels: Default::default(),
        abi: None,
        serves: Default::default(),
        node: node.into(),
        every_ms: 1000,
        max_workloads: 8,
        held: 0,
        holding: Default::default(),
        draining,
        blocked: false,
        relist: 0,
        assignments: None,
        held_at: Default::default(),
        returning: false,
    };
    let spec = |id: &str, state| {
        let spec = WorkloadSpec {
            reads_output: Default::default(),
            start_from: None,
            names: Default::default(),
            settings: Default::default(),
            owner: None,
            on: Default::default(),
            labels: Default::default(),
            render: false,
            module: "ab".repeat(32),
            inputs: vec!["in".into()],
            output: names::output_stream(id),
            snapshot_every: 10,
            snapshot_every_ms: None,
            snapshot_every_fuel: None,
            keep_snapshots: None,
            archive_every: None,
            keep_archive: None,
            restart_intensity: None,
            change: None,
            upgrades: Vec::new(),
            state,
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
        SpecRecord::new(id, spec).encode()
    };
    let mut inputs = Vec::new();
    let (mut specs, mut facts) = (0, 0);
    for i in 0..60u64 {
        let at = i * 500_000;
        let node = ["n-1", "n-2", "n-3"][(i % 3) as usize];
        // n-3 goes quiet halfway through; n-2 drains for a while.
        if node != "n-3" || i < 30 {
            let draining = node == "n-2" && (20..40).contains(&i);
            inputs.push((names::FACTS, facts, at, fact(node, draining).encode()));
            facts += 1;
        }
        if i % 4 == 1 {
            let id = format!("w{}", i % 13);
            let state = if i % 3 == 0 {
                WorkloadState::Stopped
            } else {
                WorkloadState::Running
            };
            inputs.push((names::SPECS, specs, at, spec(&id, state)));
            specs += 1;
        }
    }
    inputs.push((names::FACTS, facts, 31_000_000, b"not a fact".to_vec()));
    inputs
}

fn scheduler_input<'a>((stream, offset, at, payload): &'a (&str, u64, u64, Vec<u8>)) -> Input<'a> {
    Input {
        stream,
        incarnation: 0,
        offset: *offset,
        step_offset: *offset,
        timestamp_micros: *at,
        key: None,
        payload,
        publisher: None,
        response: None,
        asker: None,
    }
}

#[test]
fn scheduler_assigns_as_the_core_fold_does() {
    use felixd_core::schedule::{Record, Scheduler};
    let inputs = scheduler_inputs();
    let mut wl = load("scheduler");
    let mut fold = Scheduler::default();
    let mut assigned = 0;
    for (offset, record) in (0..).zip(&inputs) {
        let stepped = wl.step(scheduler_input(record)).unwrap();
        match (fold.step(record.0, record.1, record.2, &record.3), stepped) {
            (Ok(want), Stepped::Outputs(got)) => {
                let got: Vec<Record> = got
                    .iter()
                    .map(|o| {
                        let o = o.record().expect("the scheduler asks for no effects");
                        let r = Record::decode(&o.payload).unwrap();
                        assert_eq!(o.key.as_deref(), r.key().map(str::as_bytes));
                        r
                    })
                    .collect();
                assigned += got.len();
                assert_eq!(got, want, "at input {offset}");
            }
            (Err(refused), Stepped::Rejected { code, detail }) => {
                assert_eq!((code, detail), (1, refused.to_string()));
            }
            (want, got) => panic!("at input {offset}: the fold says {want:?}, the module {got:?}"),
        }
    }
    assert!(assigned > 10, "only {assigned} assignments");
    assert_eq!(wl.inspect().unwrap().as_bytes(), fold.encode());
}

#[test]
fn scheduler_restored_from_a_snapshot_continues_the_same() {
    let inputs = scheduler_inputs();
    let cut = inputs.len() / 2;
    let mut original = load("scheduler");
    let mut expected = Vec::new();
    let mut snapshot = Vec::new();
    for (i, record) in inputs.iter().enumerate() {
        if i == cut {
            snapshot = original.snapshot().unwrap();
        }
        let stepped = original.step(scheduler_input(record)).unwrap();
        if i >= cut {
            expected.push(stepped);
        }
    }
    let mut restored = load("scheduler");
    let chunks: Vec<&[u8]> = snapshot.iter().map(Vec::as_slice).collect();
    restored.restore(&chunks).unwrap();
    let got: Vec<_> = inputs[cut..]
        .iter()
        .map(|record| restored.step(scheduler_input(record)).unwrap())
        .collect();
    assert_eq!(got, expected);
    assert_eq!(restored.inspect().unwrap(), original.inspect().unwrap());
}

#[test]
fn scheduler_with_a_snapshot_it_cannot_read_fails_with_the_reason() {
    let mut wl = load("scheduler");
    wl.restore(&[b"not json"]).unwrap();
    let inputs = scheduler_inputs();
    let error = wl.step(scheduler_input(&inputs[0])).unwrap_err();
    assert!(
        error
            .to_string()
            .contains("the scheduler snapshot does not decode"),
        "{error}"
    );
}

#[test]
fn a_step_spends_the_same_fuel_on_a_restored_instance() {
    let inputs = window_inputs();
    let mut wl = load("window");
    let mut spent = Vec::new();
    for (offset, i) in (0..).zip(&inputs[..250]) {
        wl.step(input(offset, i)).unwrap();
        spent.push(wl.step_fuel());
    }
    let chunks = wl.snapshot().unwrap();
    let refs: Vec<&[u8]> = chunks.iter().map(Vec::as_slice).collect();
    let mut restored = load("window");
    restored.restore(&refs).unwrap();
    let mut fresh = load("window");
    let mut whole = Vec::new();
    for (offset, i) in (0..).zip(&inputs) {
        fresh.step(input(offset, i)).unwrap();
        whole.push(fresh.step_fuel());
    }
    for (offset, i) in (250..).zip(&inputs[250..]) {
        restored.step(input(offset, i)).unwrap();
        spent.push(restored.step_fuel());
    }
    assert_eq!(spent, whole);
    assert!(whole.iter().all(|&fuel| fuel > 0));
    // A step that closes a window and formats its summary costs more than
    // one that only adds to it, and the rejection at the end costs its own.
    let distinct: std::collections::BTreeSet<u64> = whole.iter().copied().collect();
    assert!(distinct.len() > 2, "{distinct:?}");
}

/// A `numeric` training sample of `features` and `target`.
fn sample(features: [u32; 8], target: f32) -> Vec<u8> {
    let mut payload = vec![0];
    for bits in features {
        payload.extend(bits.to_le_bytes());
    }
    payload.extend(target.to_le_bytes());
    payload
}

#[test]
fn numeric_gives_every_nan_it_computes_the_canonical_bits() {
    // The host canonicalizes NaN results, so a NaN made from zeros and
    // infinities, or from a NaN with its sign and payload bits set, comes out
    // as 0x7fc00000 on every instruction set, not the host's own default NaN
    // (#62).
    const INF: u32 = 0x7f80_0000;
    const ODD_NAN: u32 = 0xffc1_2345;
    let mut wl = load("numeric");
    let features = [0, 0, INF, ODD_NAN, INF, INF, INF, (-1.0f32).to_bits()];
    let [payload] = common::payloads(&mut wl, &sample(features, 0.0))
        .unwrap()
        .try_into()
        .unwrap();
    let f32_at = |i: usize| u32::from_le_bytes(payload[4 * i..4 * i + 4].try_into().unwrap());
    let f64_at = |i: usize| {
        let at = 48 + 8 * i;
        u64::from_le_bytes(payload[at..at + 8].try_into().unwrap())
    };
    // The prediction (0 * inf), its square root, 0 / 0, inf * 0, inf - inf.
    for probe in [0, 3, 4, 10, 11] {
        assert_eq!(f32_at(probe), 0x7fc0_0000, "f32 probe {probe}");
    }
    // inf * inf - NaN * inf, and the square root of -1.
    for probe in [1, 2] {
        assert_eq!(f64_at(probe), 0x7ff8_0000_0000_0000, "f64 probe {probe}");
    }
}

#[test]
fn numeric_carries_on_identically_from_a_restored_snapshot() {
    let inputs: Vec<Vec<u8>> = (0..100u32)
        .map(|i| {
            let x = |k: u32| ((i * 7 + k * 13) % 17) as f32 / 8.0 - 1.0;
            sample(std::array::from_fn(|k| x(k as u32).to_bits()), x(9))
        })
        .collect();
    let whole = run_all("numeric", &inputs);
    let mut first = load("numeric");
    for (offset, i) in (0..).zip(&inputs[..50]) {
        first.step(input(offset, i)).unwrap();
    }
    let chunks = first.snapshot().unwrap();
    let mut wl = load("numeric");
    let refs: Vec<&[u8]> = chunks.iter().map(Vec::as_slice).collect();
    wl.restore(&refs).unwrap();
    let rest: Vec<Stepped> = (50..)
        .zip(&inputs[50..])
        .map(|(offset, i)| wl.step(input(offset, i)).unwrap())
        .collect();
    assert_eq!(rest, whole.stepped[50..]);
    assert_eq!(wl.snapshot().unwrap(), whole.snapshot);
    assert_eq!(wl.inspect().unwrap(), whole.inspect);
}

#[test]
fn sdk_workloads_step_snapshot_restore_and_enforce_shards() {
    use felixd_core::guest_names::Given;
    use felixd_core::module;
    use felixd_core::output::{EffectId, OutputHeader};
    use felixd_core::response::{Outcome, Response};

    // Both SDK example components declare the felixd-sdk.1 snapshot layout.
    let accounts_wasm = felixd_testkit::workload("accounts");
    let customers_wasm = felixd_testkit::workload("customers");
    assert_eq!(
        module::layouts(&accounts_wasm).unwrap().unwrap().format,
        "felixd-sdk.1"
    );
    assert_eq!(
        module::layouts(&customers_wasm).unwrap().unwrap().format,
        "felixd-sdk.1"
    );

    // 1. Contract 0.5 (`accounts`) via export_service!: step -> now -> snapshot -> restore -> Balance.
    let rt = Runtime::new().unwrap();
    let mut acc = rt.load(&accounts_wasm, Limits::default()).unwrap();
    acc.set_effects(felixd_core::spec::Effects {
        kinds: std::collections::BTreeSet::from(["felixd:time/now@0.1.0".to_owned()]),
        ..Default::default()
    });
    let req = match acc
        .step(input(0, br#"{"to":"alice","call":{"Deposit":5}}"#))
        .unwrap()
    {
        Stepped::Outputs(mut outs) => match outs.remove(0) {
            Emit::Request(r) => r,
            other => panic!("expected request, got {other:?}"),
        },
        other => panic!("expected outputs, got {other:?}"),
    };
    assert_eq!(req.kind, "felixd:time/now@0.1.0");
    let resp = Response {
        request: EffectId {
            header: OutputHeader {
                input_offset: 0,
                index: 0,
            },
            epoch: 1,
        },
        outcome: Outcome::Ok(1_000_000u64.to_be_bytes().to_vec()),
    };
    let answered = acc
        .step(Input {
            response: Some(&resp),
            ..input(1, b"")
        })
        .unwrap();
    assert!(matches!(answered, Stepped::Outputs(ref o) if o.len() == 1));
    let snap = acc.snapshot().unwrap();
    let mut acc2 = rt.load(&accounts_wasm, Limits::default()).unwrap();
    let refs: Vec<&[u8]> = snap.iter().map(Vec::as_slice).collect();
    acc2.restore(&refs).unwrap();
    let bal = acc2
        .step(input(2, br#"{"to":"alice","call":"Balance"}"#))
        .unwrap();
    match bal {
        Stepped::Outputs(mut outs) => match outs.remove(0) {
            Emit::Record(o) => assert_eq!(o.payload, br#"{"ok":5}"#),
            other => panic!("expected record, got {other:?}"),
        },
        other => panic!("expected outputs, got {other:?}"),
    }

    // 2. Contract 0.8 (`customers`) via export_service!: slow service + durable sleep
    //    + snapshot/restore mid-sleep + shard enforcement before and after restore.
    let slow_kind = "test:svc/slow@0.1.0";
    let given = Given {
        names: serde_json::from_value(serde_json::json!({
            "in": {"read": "wl.wl.in"},
            "now": {"ask": {"kind": "felixd:time/now@0.1.0"}},
            "alarm": {"ask": {"kind": felixd_core::alarm::KIND}},
            "slow": {"ask": {"kind": slow_kind}},
        }))
        .unwrap(),
        settings: serde_json::from_value(serde_json::json!({
            "shard": "0",
            "shards": "4",
        }))
        .unwrap(),
    };
    let mut cust = rt
        .load_with(&customers_wasm, Limits::default(), &given)
        .unwrap();

    // Find one key owned by shard 0 and one key on another shard.
    let mut owned = None;
    let mut foreign = None;
    for i in 0..32 {
        let key = format!("cust-{i}");
        let payload = format!(r#"{{"to":"{key}","call":"Status"}}"#);
        let probe = cust
            .step(Input {
                stream: "wl.wl.in",
                ..input(0, payload.as_bytes())
            })
            .unwrap();
        match probe {
            Stepped::Outputs(_) if owned.is_none() => owned = Some(key),
            Stepped::Rejected { code: 1006, .. } if foreign.is_none() => foreign = Some(key),
            _ => {}
        }
        if owned.is_some() && foreign.is_some() {
            break;
        }
    }
    let owned = owned.expect("owned key");
    let foreign = foreign.expect("foreign key");

    // Fresh instance for clean step offsets: Process -> slow -> now -> alarm -> restore -> wake.
    let mut cust = rt
        .load_with(&customers_wasm, Limits::default(), &given)
        .unwrap();
    let call_payload =
        format!(r#"{{"to":"{owned}","call":{{"Process":{{"item":"ord-1","delay_ms":5}}}}}}"#);
    let slow_req = match cust
        .step(Input {
            stream: "wl.wl.in",
            ..input(0, call_payload.as_bytes())
        })
        .unwrap()
    {
        Stepped::Outputs(mut outs) => match outs.remove(0) {
            Emit::Request(r) => r,
            other => panic!("expected slow request, got {other:?}"),
        },
        other => panic!("expected outputs, got {other:?}"),
    };
    assert_eq!(slow_req.kind, slow_kind);
    assert_eq!(slow_req.body, format!("{owned}:ord-1").into_bytes());

    let slow_resp = Response {
        request: EffectId {
            header: OutputHeader {
                input_offset: 0,
                index: 0,
            },
            epoch: 1,
        },
        outcome: Outcome::Ok(format!("done:{owned}:ord-1").into_bytes()),
    };
    let now_req = match cust
        .step(Input {
            stream: "wl.wl.resp",
            response: Some(&slow_resp),
            ..input(1, b"")
        })
        .unwrap()
    {
        Stepped::Outputs(mut outs) => match outs.remove(0) {
            Emit::Request(r) => r,
            other => panic!("expected now request, got {other:?}"),
        },
        other => panic!("expected outputs, got {other:?}"),
    };
    assert_eq!(now_req.kind, "felixd:time/now@0.1.0");

    let now_resp = Response {
        request: EffectId {
            header: OutputHeader {
                input_offset: 1,
                index: 0,
            },
            epoch: 1,
        },
        outcome: Outcome::Ok(1_000_000u64.to_be_bytes().to_vec()),
    };
    let alarm_req = match cust
        .step(Input {
            stream: "wl.wl.resp",
            response: Some(&now_resp),
            ..input(2, b"")
        })
        .unwrap()
    {
        Stepped::Outputs(mut outs) => match outs.remove(0) {
            Emit::Request(r) => r,
            other => panic!("expected alarm request, got {other:?}"),
        },
        other => panic!("expected outputs, got {other:?}"),
    };
    assert_eq!(alarm_req.kind, felixd_core::alarm::KIND);
    assert_eq!(alarm_req.body, 1_005_000u64.to_be_bytes());

    // Snapshot mid-sleep and restore into a brand new instance.
    let snap = cust.snapshot().unwrap();
    let mut cust2 = rt
        .load_with(&customers_wasm, Limits::default(), &given)
        .unwrap();
    let refs: Vec<&[u8]> = snap.iter().map(Vec::as_slice).collect();
    cust2.restore(&refs).unwrap();

    // Alarm fires on the restored instance and produces the Receipt.
    let alarm_resp = Response {
        request: EffectId {
            header: OutputHeader {
                input_offset: 2,
                index: 0,
            },
            epoch: 1,
        },
        outcome: Outcome::Ok(1_005_000u64.to_be_bytes().to_vec()),
    };
    let done = cust2
        .step(Input {
            stream: "wl.wl.resp",
            response: Some(&alarm_resp),
            ..input(3, b"")
        })
        .unwrap();
    match done {
        Stepped::Outputs(mut outs) => match outs.remove(0) {
            Emit::Record(o) => {
                let v: serde_json::Value = serde_json::from_slice(&o.payload).unwrap();
                assert_eq!(v["ok"]["count"], 1, "{v}");
                assert_eq!(v["ok"]["result"], format!("done:{owned}:ord-1"), "{v}");
                assert_eq!(v["ok"]["woke_at"], 1_005_000, "{v}");
            }
            other => panic!("expected record, got {other:?}"),
        },
        other => panic!("expected outputs, got {other:?}"),
    }

    // Shard enforcement survives restore.
    let foreign_payload = format!(r#"{{"to":"{foreign}","call":"Status"}}"#);
    let rej = cust2
        .step(Input {
            stream: "wl.wl.in",
            ..input(4, foreign_payload.as_bytes())
        })
        .unwrap();
    assert!(
        matches!(rej, Stepped::Rejected { code: 1006, .. }),
        "{rej:?}"
    );
}
