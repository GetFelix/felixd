use super::*;
use crate::output::{self, Addressed, OutputHeader};
use crate::spec::Limits;

fn spec(id: &str) -> WorkloadSpec {
    WorkloadSpec {
        module: "ab".repeat(32),
        inputs: vec!["in".to_owned()],
        output: names::output_stream(id),
        snapshot_every: 10,
        snapshot_every_ms: None,
        keep_snapshots: None,
        restart_intensity: None,
        upgrades: Vec::new(),
        state: WorkloadState::Running,
        limits: Limits::default(),
        failure: None,
        record: None,
    }
}

fn request(id: &str) -> Request {
    Request::new(id, spec(id), 1000, 1)
}

const ALICE: &str = "p:alice";

fn decided(request: &Request) -> Decision {
    decide(&Policy::default(), 7, Some(ALICE), &request.encode())
}

fn rejected(decision: &Decision) -> Reason {
    match decision.outcome {
        Outcome::Rejected { reason, .. } => reason,
        Outcome::Accepted { .. } => panic!("accepted {decision:?}"),
    }
}

#[test]
fn a_valid_request_is_accepted_with_its_spec() {
    let decision = decided(&request("wl"));
    assert_eq!(decision.request, 7);
    assert_eq!(decision.id, "wl");
    assert_eq!(decision.accepted(), Some(&spec("wl")));
    assert_eq!(Decision::decode(&decision.encode()).unwrap(), decision);
}

#[test]
fn every_request_gets_one_decision_even_unreadable() {
    let decision = decide(&Policy::default(), 3, Some(ALICE), b"not json");
    assert_eq!(decision.request, 3);
    assert_eq!(rejected(&decision), Reason::Unreadable);
    let mut future = request("wl");
    future.format = 2;
    assert_eq!(
        rejected(&decide(
            &Policy::default(),
            0,
            Some(ALICE),
            &future.encode()
        )),
        Reason::Unreadable
    );
}

#[test]
fn the_same_request_and_policy_decide_the_same() {
    let bytes = request("wl").encode();
    let policy = Policy::default();
    assert_eq!(
        decide(&policy, 1, Some(ALICE), &bytes).encode(),
        decide(&policy, 1, Some(ALICE), &bytes).encode()
    );
}

#[test]
fn reserved_and_invalid_ids_are_rejected() {
    let mut own = request("wl");
    own.id = names::ADMISSION.to_owned();
    own.spec.output = names::output_stream(names::ADMISSION);
    assert_eq!(rejected(&decided(&own)), Reason::Reserved);
    let mut bad = request("wl");
    bad.id = "Bad Id".to_owned();
    assert_eq!(rejected(&decided(&bad)), Reason::InvalidId);
}

#[test]
fn system_streams_and_admissions_are_no_admitted_workloads_input() {
    let decisions = names::output_stream(names::ADMISSION);
    for input in [
        names::INTAKE,
        names::SPECS,
        names::FACTS,
        decisions.as_str(),
    ] {
        let mut request = request("wl");
        request.spec.inputs = vec![input.to_owned()];
        assert_eq!(
            rejected(&decided(&request)),
            Reason::InvalidInputs,
            "{input}"
        );
    }
}

#[test]
fn system_workloads_are_refused_through_intake_and_need_no_decision() {
    // One list, `names::SYSTEM`, decides both, so a system workload added to
    // it is reserved and exempt together.
    for id in names::SYSTEM {
        assert_eq!(rejected(&decided(&request(id))), Reason::Reserved, "{id}");
        assert!(!needs_decision(id, true), "{id}");
    }
    assert!(names::is_system(names::SCHEDULER));
}

#[test]
fn decisions_at_or_past_the_tail_or_at_the_end_of_offsets_are_never_read() {
    assert_eq!(decision_end(3, 10), Some(4));
    assert_eq!(decision_end(10, 10), None);
    assert_eq!(decision_end(11, 10), None);
    assert_eq!(decision_end(u64::MAX, u64::MAX), None);
}

#[test]
fn a_spec_a_submitter_may_not_write_is_rejected() {
    let mut output = request("wl");
    output.spec.output = "elsewhere".to_owned();
    let mut failed = request("wl");
    failed.spec.state = WorkloadState::Failed;
    let mut recorded = request("wl");
    recorded.spec.record = Some(3);
    let mut module = request("wl");
    module.spec.module = "../etc".to_owned();
    let mut zero = request("wl");
    zero.spec.snapshot_every = 0;
    for request in [output, failed, recorded, module, zero] {
        assert_eq!(rejected(&decided(&request)), Reason::InvalidSpec);
    }
}

#[test]
fn a_stop_is_accepted() {
    let mut stop = request("wl");
    stop.spec.state = WorkloadState::Stopped;
    assert!(decided(&stop).accepted().is_some());
}

#[test]
fn limits_over_the_policy_are_rejected() {
    let policy = Policy::default();
    let mut fuel = request("wl");
    fuel.spec.limits.fuel_per_call = policy.max_fuel_per_call + 1;
    let mut memory = request("wl");
    memory.spec.limits.max_memory_bytes = policy.max_memory_bytes + 1;
    let mut snapshot = request("wl");
    snapshot.spec.limits.snapshot_fuel = policy.max_snapshot_fuel + 1;
    let mut replicas = request("wl");
    replicas.replication_factor = 0;
    for request in [fuel, memory, snapshot, replicas] {
        assert_eq!(rejected(&decided(&request)), Reason::OverLimit);
    }
    let mut module = request("wl");
    module.module_bytes = policy.max_module_bytes + 1;
    assert_eq!(rejected(&decided(&module)), Reason::ModuleTooLarge);
}

#[test]
fn a_stricter_policy_decides_a_past_request_differently() {
    let bytes = request("wl").encode();
    let strict = Policy {
        max_fuel_per_call: 1,
        ..Policy::default()
    };
    assert!(
        decide(&Policy::default(), 0, Some(ALICE), &bytes)
            .accepted()
            .is_some()
    );
    assert!(decide(&strict, 0, Some(ALICE), &bytes).accepted().is_none());
}

fn on_stream(decision: &Decision) -> Vec<u8> {
    let header = OutputHeader {
        input_offset: decision.request,
        index: 0,
    };
    let payload = decision.encode();
    output::encode_addressed(
        header,
        1,
        Addressed {
            name: "out",
            key: Some(decision.id.as_bytes()),
            payload: &payload,
        },
    )
    .unwrap()
}

#[test]
fn only_an_accepting_decision_for_exactly_the_spec_admits() {
    let accepted = on_stream(&decided(&request("wl")));
    assert!(admits(&accepted, "wl", &spec("wl")).is_ok());
    assert!(admits(&accepted, "other", &spec("wl")).is_err());
    let mut changed = spec("wl");
    changed.limits.fuel_per_call += 1;
    assert!(admits(&accepted, "wl", &changed).is_err());
    let mut over = request("wl");
    over.spec.limits.fuel_per_call = u64::MAX;
    let refused = on_stream(&decided(&over));
    assert!(admits(&refused, "wl", &over.spec).is_err());
    assert!(admits(&output::encode_claim(1, "n"), "wl", &spec("wl")).is_err());
    assert!(admits(b"garbage", "wl", &spec("wl")).is_err());
}

#[test]
fn every_record_needs_a_decision_once_admission_runs() {
    assert!(!needs_decision("wl", false));
    // Including one written before admission's own record: the model's
    // BeforeAt twin points `workloads` back at it after a stop.
    assert!(needs_decision("wl", true));
    assert!(!needs_decision(names::ADMISSION, true));
    assert!(!needs_decision(names::SCHEDULER, true));
}

#[test]
fn a_decision_records_who_asked() {
    let accepted = decided(&request("wl"));
    assert_eq!(accepted.requester.as_deref(), Some(ALICE));
    let mut bad = request("wl");
    bad.id = "Bad Id".to_owned();
    assert_eq!(decided(&bad).requester.as_deref(), Some(ALICE));
    let unreadable = decide(&Policy::default(), 0, Some(ALICE), b"not json");
    assert_eq!(unreadable.requester.as_deref(), Some(ALICE));
    let round = Decision::decode(&accepted.encode()).unwrap();
    assert_eq!(round.requester.as_deref(), Some(ALICE));
}

#[test]
fn a_request_with_no_recorded_publisher_is_rejected() {
    let decision = decide(&Policy::default(), 7, None, &request("wl").encode());
    assert_eq!(rejected(&decision), Reason::NoRequester);
    assert_eq!(decision.id, "wl");
    assert_eq!(decision.requester, None);
    assert!(
        !decision
            .encode()
            .windows(12)
            .any(|w| w == b"\"requester\":")
    );
}

#[test]
fn nothing_in_the_payload_names_the_requester() {
    // A payload that claims another requester is read as any other unknown
    // field: ignored.
    let mut json: serde_json::Value = serde_json::from_slice(&request("wl").encode()).unwrap();
    json["requester"] = "p:mallory".into();
    let bytes = serde_json::to_vec(&json).unwrap();
    let decision = decide(&Policy::default(), 7, Some(ALICE), &bytes);
    assert_eq!(decision.requester.as_deref(), Some(ALICE));
    let policy = Policy {
        requesters: &["p:mallory"],
        ..Policy::default()
    };
    let decision = decide(&policy, 7, Some(ALICE), &bytes);
    assert_eq!(rejected(&decision), Reason::NotPermitted);
}

#[test]
fn a_policy_that_lists_requesters_admits_only_them() {
    let policy = Policy {
        requesters: &[ALICE, "p:bob"],
        ..Policy::default()
    };
    let bytes = request("wl").encode();
    assert!(
        decide(&policy, 1, Some("p:bob"), &bytes)
            .accepted()
            .is_some()
    );
    let carol = decide(&policy, 1, Some("p:carol"), &bytes);
    assert_eq!(rejected(&carol), Reason::NotPermitted);
    assert_eq!(carol.requester.as_deref(), Some("p:carol"));
    // The default policy has no list and admits any recorded requester.
    assert!(
        decide(&Policy::default(), 1, Some("p:carol"), &bytes)
            .accepted()
            .is_some()
    );
    assert_eq!(
        rejected(&decide(&policy, 1, None, &bytes)),
        Reason::NoRequester
    );
}

#[test]
fn an_empty_publisher_is_no_requester() {
    let decision = decide(&Policy::default(), 7, Some(""), &request("wl").encode());
    assert_eq!(rejected(&decision), Reason::NoRequester);
}

#[test]
fn a_reason_a_newer_build_wrote_still_reads() {
    let future = br#"{"format":1,"request":4,"id":"wl","outcome":"rejected","reason":"over_quota","detail":"x"}"#;
    let decision = Decision::decode(future).unwrap();
    assert_eq!(rejected(&decision), Reason::Unknown);
    assert_eq!(Reason::Unknown.code(), 0);
}

#[test]
fn a_decision_written_before_requesters_were_recorded_still_reads() {
    let old = br#"{"format":1,"request":4,"id":"wl","outcome":"rejected","reason":"over_limit","detail":"x"}"#;
    let decision = Decision::decode(old).unwrap();
    assert_eq!(decision.requester, None);
    assert_eq!(decision.request, 4);
}

#[test]
fn a_module_larger_than_one_write_is_accepted_up_to_the_limit() {
    let policy = Policy::default();
    assert_eq!(policy.max_module_bytes, 64 << 20);
    let mut at_limit = request("wl");
    at_limit.module_bytes = policy.max_module_bytes;
    assert!(decided(&at_limit).accepted().is_some());
    let mut empty = request("wl");
    empty.module_bytes = 0;
    assert_eq!(rejected(&decided(&empty)), Reason::ModuleTooLarge);
    let mut over = request("wl");
    over.module_bytes = policy.max_module_bytes + 1;
    let Outcome::Rejected { detail, .. } = decided(&over).outcome else {
        panic!("accepted");
    };
    assert_eq!(detail, "the module is 67108865 bytes, not 1 to 67108864");
}

#[test]
fn a_request_cannot_name_module_upgrades() {
    let mut asked = request("wl");
    asked.spec.upgrades = vec![crate::spec::Upgrade {
        at: 5,
        module: "cd".repeat(32),
    }];
    assert_eq!(rejected(&decided(&asked)), Reason::InvalidSpec);
}

/// `request(id)` reading `inputs` instead of its default input.
fn reading(id: &str, inputs: &[&str]) -> Request {
    let mut request = request(id);
    request.spec.inputs = inputs.iter().map(|s| (*s).to_owned()).collect();
    request
}

fn decided_by(policy: &Policy, request: &Request) -> Decision {
    decide(policy, 7, Some(ALICE), &request.encode())
}

#[test]
fn a_workload_may_not_read_another_workloads_streams_unless_shared() {
    for refused in [
        reading("b", &["wl.a.out"]),
        reading("b", &["in", "wl.a.snap"]),
        reading("b", &["wl.ghost"]),
    ] {
        let decision = decided(&refused);
        assert_eq!(rejected(&decision), Reason::NotReader);
        let Outcome::Rejected { detail, .. } = &decision.outcome else {
            unreachable!()
        };
        assert!(detail.contains("wl."), "{detail}");
    }
    let shared = Policy {
        shared_inputs: &["wl.a.out"],
        ..Policy::default()
    };
    assert!(
        decided_by(&shared, &reading("b", &["wl.a.out"]))
            .accepted()
            .is_some()
    );
    assert_eq!(
        rejected(&decided_by(&shared, &reading("b", &["wl.a.snap"]))),
        Reason::NotReader
    );
    assert_eq!(Reason::NotReader.code(), 12);
    assert_eq!(Reason::NotReader.to_string(), "not_reader");
    let decision = decided(&reading("b", &["wl.a.out"]));
    assert_eq!(Decision::decode(&decision.encode()).unwrap(), decision);
}

#[test]
fn a_workload_reads_its_own_streams_and_other_streams_by_default() {
    assert!(
        decided(&reading("c", &["wl.c.out", "in"]))
            .accepted()
            .is_some()
    );
}

#[test]
fn with_listed_inputs_only_other_streams_must_be_shared() {
    let policy = Policy {
        listed_inputs_only: true,
        shared_inputs: &["orders"],
        ..Policy::default()
    };
    assert_eq!(
        rejected(&decided_by(&policy, &reading("a", &["in"]))),
        Reason::NotReader
    );
    assert!(
        decided_by(&policy, &reading("a", &["orders"]))
            .accepted()
            .is_some()
    );
}

#[test]
fn a_stop_is_never_refused_for_what_it_reads() {
    let mut stop = reading("b", &["wl.a.out"]);
    stop.spec.state = WorkloadState::Stopped;
    assert!(decided(&stop).accepted().is_some());
}

#[test]
fn a_stream_named_like_a_workloads_is_read_as_that_workloads() {
    assert_eq!(workload_of_stream("wl.a.out"), Some("a"));
    assert_eq!(workload_of_stream("wl.a"), Some("a"));
    assert_eq!(workload_of_stream("orders"), None);
    assert_eq!(workload_of_stream("wlx.a.out"), None);
}
