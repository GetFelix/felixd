use super::*;

/// `spec` as admission accepts it from `owner`: owned, at the level that
/// needs.
fn owned(mut spec: WorkloadSpec, owner: &str) -> WorkloadSpec {
    spec.owner = Some(owner.to_owned());
    spec.say_reads();
    spec
}

/// A decision on a request with no history: every workload is new.
fn decide(policy: &Policy, offset: u64, publisher: Option<&str>, payload: &[u8]) -> Decision {
    one(super::decide(
        policy,
        &mut Owners::default(),
        offset,
        0,
        publisher,
        payload,
    ))
}

/// The only decision of a request without items.
fn one(mut decided: Vec<Decision>) -> Decision {
    assert_eq!(decided.len(), 1, "{decided:?}");
    decided.remove(0)
}
use crate::output::{self, Addressed, OutputHeader};
use crate::spec::Limits;

fn spec(id: &str) -> WorkloadSpec {
    WorkloadSpec {
        reads_output: Default::default(),
        start_from: None,
        names: Default::default(),
        settings: Default::default(),
        owner: None,
        on: Default::default(),
        labels: Default::default(),
        render: false,
        module: "ab".repeat(32),
        inputs: vec!["in".to_owned()],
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
    match &decision.outcome {
        Outcome::Rejected { reason, .. } => *reason,
        other => panic!("not rejected: {other:?}"),
    }
}

#[test]
fn a_valid_request_is_accepted_with_its_spec() {
    let decision = decided(&request("wl"));
    assert_eq!(decision.request, 7);
    assert_eq!(decision.id, "wl");
    assert_eq!(decision.accepted(), Some(&owned(spec("wl"), ALICE)));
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
        "sys.names.in",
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
fn admissions_decisions_are_read_only_where_the_policy_shares_them() {
    let decisions = names::output_stream(names::ADMISSION);
    let asked = |input: &str| {
        let mut request = request("controller");
        request.spec.inputs = vec!["orders".to_owned(), input.to_owned()];
        request.encode()
    };
    let shared = Policy {
        shared_inputs: &["wl.admission.out", "wl.admission.snap", "sys.intake"],
        ..Policy::default()
    };
    let decision = decide(&shared, 7, Some(ALICE), &asked(&decisions));
    assert!(matches!(decision.outcome, Outcome::Accepted { .. }));
    // Listing them shares the decisions alone: no other stream of
    // admission's, and no system stream.
    for input in ["wl.admission.snap", "wl.admission.resp", names::INTAKE] {
        let decision = decide(&shared, 7, Some(ALICE), &asked(input));
        assert_eq!(rejected(&decision), Reason::InvalidInputs, "{input}");
    }
    // An operator's workload is held to the list too.
    let operators = Policy {
        operators: &[ALICE],
        ..Policy::default()
    };
    let decision = decide(&operators, 7, Some(ALICE), &asked(&decisions));
    assert_eq!(rejected(&decision), Reason::InvalidInputs);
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
    // The name service runs only as an operator writes it (#465).
    assert!(names::is_system(names::NAME_SERVICE));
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
    let mut no_fuel = request("wl");
    no_fuel.spec.snapshot_every_fuel = Some(0);
    // Admission records the owner; a requester cannot name one (#380).
    let mut owned = request("wl");
    owned.spec.owner = Some("p:alice".to_owned());
    for request in [output, failed, recorded, module, zero, no_fuel, owned] {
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
    assert!(admits(&accepted, "wl", &owned(spec("wl"), ALICE)).is_ok());
    assert!(admits(&accepted, "other", &owned(spec("wl"), ALICE)).is_err());
    // The spec as asked, without the owner admission recorded, is not it.
    assert!(admits(&accepted, "wl", &spec("wl")).is_err());
    let mut changed = owned(spec("wl"), ALICE);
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
fn only_a_seeder_may_start_a_workload_from_another_s_state() {
    // Any requester reads a copy's spec, and with it the seed's chunks.
    let mut copy = request("copy");
    copy.spec.start_from = Some(crate::seed::Seed {
        workload: "orders".to_owned(),
        at: 7,
        module: copy.spec.module.clone(),
        chunks: vec![crate::seed::SeedChunk {
            sha256: "22".repeat(32),
            address: "33".repeat(32),
        }],
        outstanding: Vec::new(),
        alarm: None,
    });
    let bytes = copy.encode();
    let refused = decide(&Policy::default(), 1, Some(ALICE), &bytes);
    assert_eq!(rejected(&refused), Reason::NotPermitted);
    let policy = Policy {
        seeders: &["p:copier"],
        ..Policy::default()
    };
    assert_eq!(
        rejected(&decide(&policy, 1, Some(ALICE), &bytes)),
        Reason::NotPermitted
    );
    assert!(
        decide(&policy, 1, Some("p:copier"), &bytes)
            .accepted()
            .is_some()
    );
    // Its owner, who is no seeder, can still stop the copy: the stop carries
    // the start, and the projector holds it to the workload's own.
    let current = copy.spec.clone();
    copy.spec.state = WorkloadState::Stopped;
    assert!(decided(&copy).accepted().is_some());
    assert_eq!(stop_keeps_history(Some(&current), &copy.spec), Ok(()));
    let mut other = current.clone();
    if let Some(seed) = &mut other.start_from {
        seed.at = 8;
    }
    assert!(stop_keeps_history(Some(&other), &copy.spec).is_err());
    assert!(stop_keeps_history(None, &copy.spec).is_err());
}

/// The change an operator asked for waits in the spec until its holder says
/// where it starts. The owner can stop the workload meanwhile.
#[test]
fn a_stop_may_carry_the_change_the_workload_waits_on() {
    let mut asked = request("wl");
    asked.spec.change = Some(crate::spec::NextChange {
        module: "ef".repeat(32),
        settings: None,
        names: None,
    });
    assert_eq!(rejected(&decided(&asked)), Reason::InvalidSpec);
    let current = asked.spec.clone();
    asked.spec.state = WorkloadState::Stopped;
    assert!(decided(&asked).accepted().is_some());
    assert_eq!(stop_keeps_history(Some(&current), &asked.spec), Ok(()));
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
        names: None,
        settings: None,
        at: 5,
        module: "cd".repeat(32),
        abi: None,
        provisional: false,
        from_start: false,
    }];
    assert_eq!(rejected(&decided(&asked)), Reason::InvalidSpec);
}

/// An owner stops a workload an operator upgraded or skipped an input of
/// (#483): the stop carries them, so its spec keeps what the history ran
/// under. Whether they are the workload's own is the projector's to check.
#[test]
fn a_stop_may_carry_the_workloads_upgrades_and_skips() {
    let upgrade = crate::spec::Upgrade {
        names: None,
        settings: None,
        at: 5,
        module: "cd".repeat(32),
        abi: None,
        provisional: false,
        from_start: false,
    };
    let mut stop = request("wl");
    stop.spec.state = WorkloadState::Stopped;
    stop.spec.upgrades = vec![upgrade.clone()];
    stop.spec.skips.insert(3);
    assert!(decided(&stop).accepted().is_some());

    let mut current = stop.spec.clone();
    current.state = WorkloadState::Running;
    assert_eq!(stop_keeps_history(Some(&current), &stop.spec), Ok(()));
    let mut other = current.clone();
    other.skips.insert(4);
    assert!(stop_keeps_history(Some(&other), &stop.spec).is_err());
    let mut other = current.clone();
    other.upgrades.clear();
    assert!(stop_keeps_history(Some(&other), &stop.spec).is_err());
    assert!(stop_keeps_history(None, &stop.spec).is_err());
    let mut other = current.clone();
    other.change = Some(crate::spec::NextChange {
        module: "ef".repeat(32),
        settings: None,
        names: None,
    });
    assert!(stop_keeps_history(Some(&other), &stop.spec).is_err());
    // A stop with neither is recorded as it always was.
    assert_eq!(stop_keeps_history(None, &request("wl").spec), Ok(()));
}

#[test]
fn operator_labels_are_accepted_as_asked_and_checked_like_a_node_s() {
    let mut asked = request("wl");
    asked.spec.labels.insert("team".into(), "billing".into());
    let decision = decided(&asked);
    assert_eq!(decision.accepted(), Some(&owned(asked.spec.clone(), ALICE)));
    let mut bad = request("wl");
    bad.spec.labels.insert("Team".into(), "billing".into());
    assert_eq!(rejected(&decided(&bad)), Reason::InvalidSpec);
}

#[test]
fn a_request_cannot_name_skipped_inputs() {
    let mut asked = request("wl");
    asked.spec.skips.insert(5);
    assert_eq!(rejected(&decided(&asked)), Reason::InvalidSpec);
}

#[test]
fn a_group_is_checked_at_admission() {
    let mut ok = request("a");
    ok.spec.group = Some(crate::spec::Group::new(
        "g",
        ["a".to_owned(), "b".to_owned()],
    ));
    assert!(decided(&ok).accepted().is_some());
    let mut alone = request("a");
    alone.spec.group = Some(crate::spec::Group::new("g", ["a".to_owned()]));
    let mut stranger = request("c");
    stranger.spec.group = Some(crate::spec::Group::new(
        "g",
        ["a".to_owned(), "b".to_owned()],
    ));
    for request in [alone, stranger] {
        assert_eq!(rejected(&decided(&request)), Reason::InvalidSpec);
    }
}

#[test]
fn a_pinned_abi_is_kept_and_checked_at_admission() {
    let mut pinned = request("wl");
    pinned.spec.abi = Some("felixd-1/wasmtime-50.0.0/x86_64".to_owned());
    let accepted = decided(&pinned);
    assert_eq!(
        accepted.accepted().map(|spec| spec.abi.clone()),
        Some(pinned.spec.abi.clone())
    );
    for bad in ["", "two words", &"a".repeat(crate::spec::MAX_ABI_LEN + 1)] {
        let mut asked = request("wl");
        asked.spec.abi = Some(bad.to_owned());
        assert_eq!(rejected(&decided(&asked)), Reason::InvalidSpec, "{bad:?}");
    }
}

fn binding(kinds: &[&str], credentials: &[&str]) -> Request {
    let mut request = request("wl");
    request.spec.effects = crate::spec::Effects {
        kinds: kinds.iter().map(|k| (*k).to_owned()).collect(),
        credentials: credentials.iter().map(|c| (*c).to_owned()).collect(),
        max_outstanding: None,
    };
    request
}

const FETCH: &str = "felixd:http/fetch@0.1.0";

#[test]
fn the_default_policy_allows_no_effects() {
    let decision = decided(&binding(&[FETCH], &[]));
    assert_eq!(rejected(&decision), Reason::EffectNotAllowed);
    assert_eq!(Reason::EffectNotAllowed.code(), 10);
    assert_eq!(Reason::EffectNotAllowed.to_string(), "effect_not_allowed");
    let decision = decided(&binding(&[], &["github"]));
    assert_eq!(rejected(&decision), Reason::EffectNotAllowed);
    // A spec that binds nothing is untouched by the lists.
    assert!(decided(&request("wl")).accepted().is_some());
}

#[test]
fn a_policy_allows_only_the_kinds_and_credentials_it_lists() {
    let policy = Policy {
        effect_kinds: &[FETCH],
        credentials: &["github"],
        ..Policy::default()
    };
    let decide_with = |request: &Request| decide(&policy, 7, Some(ALICE), &request.encode());
    assert!(
        decide_with(&binding(&[FETCH], &["github"]))
            .accepted()
            .is_some()
    );
    let other = decide_with(&binding(&[FETCH, "felixd:mail/send@0.1.0"], &[]));
    assert_eq!(rejected(&other), Reason::EffectNotAllowed);
    let other = decide_with(&binding(&[FETCH], &["github", "stripe"]));
    assert_eq!(rejected(&other), Reason::EffectNotAllowed);
    let invalid = decide_with(&binding(&["fetch"], &[]));
    assert_eq!(rejected(&invalid), Reason::InvalidSpec);
}

#[test]
fn a_policy_allows_a_family_of_kinds_by_its_prefix() {
    let policy = Policy {
        effect_kinds: &["ninelives:app/vm-*"],
        ..Policy::default()
    };
    let decide_with = |request: &Request| decide(&policy, 7, Some(ALICE), &request.encode());
    let vm = "ninelives:app/vm-7f3c@0.1.0";
    assert!(decide_with(&binding(&[vm], &[])).accepted().is_some());
    let other = decide_with(&binding(&["ninelives:app/other@0.1.0"], &[]));
    assert_eq!(rejected(&other), Reason::EffectNotAllowed);
}

/// A name may be bound to a kind of a family too, by the same `*` (#382).
#[test]
fn a_name_may_be_bound_to_a_kind_of_a_family() {
    let policy = Policy {
        asks: &[AllowedAsk {
            kind: "ninelives:app/vm-*",
            target: None,
            credential: None,
        }],
        ..Policy::default()
    };
    let naming = |kind: &str| {
        let mut request = request("wl");
        let input = request.spec.inputs[0].clone();
        let names = serde_json::json!({
            "in": {"read": input},
            "guest": {"ask": {"kind": kind}},
        });
        request.spec.names = serde_json::from_value(names).unwrap();
        decide(&policy, 7, Some(ALICE), &request.encode())
    };
    assert!(naming("ninelives:app/vm-7f3c@0.1.0").accepted().is_some());
    let other = naming("ninelives:app/other@0.1.0");
    assert_eq!(rejected(&other), Reason::EffectNotAllowed);
}

#[test]
fn a_decision_that_dropped_the_bindings_admits_no_spec_with_them() {
    // An admission built before effects reads the request without them and
    // accepts the spec it read; agents compare the whole spec, so the spec
    // record with bindings is not run.
    let policy = Policy {
        effect_kinds: &[FETCH],
        ..Policy::default()
    };
    let bound = binding(&[FETCH], &[]);
    let mut json: serde_json::Value = serde_json::from_slice(&bound.encode()).unwrap();
    json["spec"].as_object_mut().unwrap().remove("effects");
    let old = decide(&policy, 7, Some(ALICE), &serde_json::to_vec(&json).unwrap());
    assert!(admits(&on_stream(&old), "wl", &bound.spec).is_err());
    let new = decide(&policy, 7, Some(ALICE), &bound.encode());
    assert!(admits(&on_stream(&new), "wl", &owned(bound.spec.clone(), ALICE)).is_ok());
}

#[test]
fn a_decision_says_the_level_its_module_reads() {
    let decision = decided(&request("wl"));
    assert_eq!(decision.reads, Some(node::READS));
    let admission = spec(names::ADMISSION);
    assert_eq!(decision.module_reads(&admission), Some(node::READS));
    // A decision from a module before levels were said reads as the level
    // they came in at.
    let mut old: serde_json::Value = serde_json::from_slice(&decision.encode()).unwrap();
    old.as_object_mut().unwrap().remove("reads");
    let old = Decision::decode(&serde_json::to_vec(&old).unwrap()).unwrap();
    assert_eq!(old.reads, None);
    assert_eq!(old.module_reads(&admission), Some(READS_UNSAID));
}

#[test]
fn a_decision_before_admissions_latest_upgrade_says_nothing_of_its_module() {
    let decision = decided(&request("wl"));
    let mut admission = spec(names::ADMISSION);
    admission.upgrades.push(crate::spec::Upgrade {
        names: None,
        settings: None,
        at: 7,
        module: "cd".repeat(32),
        abi: None,
        provisional: false,
        from_start: false,
    });
    // Decided at the upgrade's own input, by the new module.
    assert_eq!(decision.module_reads(&admission), Some(node::READS));
    admission.upgrades.push(crate::spec::Upgrade {
        names: None,
        settings: None,
        at: 8,
        module: "ef".repeat(32),
        abi: None,
        provisional: false,
        from_start: false,
    });
    assert_eq!(decision.module_reads(&admission), None);
}

/// A holder would stop for it, and admission cannot settle it yet.
#[test]
fn a_request_with_a_change_at_the_next_input_is_refused() {
    let mut asked = request("wl");
    asked.spec.change = Some(crate::spec::NextChange {
        module: "cd".repeat(32),
        settings: None,
        names: None,
    });
    assert_eq!(rejected(&decided(&asked)), Reason::InvalidSpec);
}

const BOB: &str = "p:bob";

/// Decides each of `requests`, by its requester, in order, as one admission
/// does, and returns the decisions.
fn in_order(policy: &Policy, owners: &mut Owners, requests: &[(&str, &Request)]) -> Vec<Decision> {
    requests
        .iter()
        .enumerate()
        .map(|(at, (requester, request))| {
            one(super::decide(
                policy,
                owners,
                at as u64,
                0,
                Some(requester),
                &request.encode(),
            ))
        })
        .collect()
}

#[test]
fn the_first_requester_owns_a_workload_and_only_it_may_change_or_stop_it() {
    let mut owners = Owners::default();
    let mut stop = request("wl");
    stop.spec.state = WorkloadState::Stopped;
    let mut more_fuel = request("wl");
    more_fuel.spec.limits.fuel_per_call += 1;
    let decisions = in_order(
        &Policy::default(),
        &mut owners,
        &[
            (ALICE, &request("wl")),
            (BOB, &stop),
            (BOB, &more_fuel),
            (ALICE, &more_fuel),
            (ALICE, &stop),
            (BOB, &request("other")),
        ],
    );
    assert_eq!(
        decisions[0].accepted().and_then(|s| s.owner.as_deref()),
        Some(ALICE)
    );
    for refused in &decisions[1..3] {
        assert_eq!(rejected(refused), Reason::NotOwner);
        let Outcome::Rejected { detail, .. } = &refused.outcome else {
            unreachable!()
        };
        assert!(detail.contains("owned by p:alice"), "{detail}");
    }
    // The owner's own change keeps it the owner.
    for accepted in &decisions[3..5] {
        assert_eq!(
            accepted.accepted().and_then(|s| s.owner.as_deref()),
            Some(ALICE)
        );
    }
    assert_eq!(owners.owner("wl"), Some(ALICE));
    assert_eq!(owners.owner("other"), Some(BOB));
    assert_eq!(Reason::NotOwner.code(), 11);
    assert_eq!(Reason::NotOwner.to_string(), "not_owner");
}

#[test]
fn an_operator_may_change_any_workload_and_the_owner_stays() {
    let policy = Policy {
        operators: &["p:ops"],
        ..Policy::default()
    };
    let mut owners = Owners::default();
    let mut stop = request("wl");
    stop.spec.state = WorkloadState::Stopped;
    let decisions = in_order(
        &policy,
        &mut owners,
        &[(ALICE, &request("wl")), ("p:ops", &stop)],
    );
    let spec = decisions[1]
        .accepted()
        .expect("an operator's stop is accepted");
    assert_eq!(spec.owner.as_deref(), Some(ALICE));
    assert_eq!(spec.state, WorkloadState::Stopped);
}

#[test]
fn a_refused_request_does_not_make_its_requester_the_owner() {
    let mut owners = Owners::default();
    let mut over = request("wl");
    over.spec.limits.fuel_per_call = u64::MAX;
    let decisions = in_order(
        &Policy::default(),
        &mut owners,
        &[(BOB, &over), (ALICE, &request("wl"))],
    );
    assert_eq!(rejected(&decisions[0]), Reason::OverLimit);
    assert_eq!(owners.owner("wl"), Some(ALICE));
}

#[test]
fn owners_round_trip_and_decide_the_same_after_a_restore() {
    let mut owners = Owners::default();
    in_order(&Policy::default(), &mut owners, &[(ALICE, &request("wl"))]);
    let mut restored = Owners::decode(&owners.encode()).unwrap();
    assert_eq!(restored, owners);
    let refused = in_order(&Policy::default(), &mut restored, &[(BOB, &request("wl"))]);
    assert_eq!(rejected(&refused[0]), Reason::NotOwner);
}

#[test]
fn a_view_is_accepted_as_asked_and_must_name_outputs() {
    let mut asked = request("wl");
    asked.spec.view = Some("entry".to_owned());
    asked.spec.say_reads();
    let decision = decided(&asked);
    assert_eq!(decision.accepted(), Some(&owned(asked.spec.clone(), ALICE)));
    let mut bad = request("wl");
    bad.spec.view = Some("Entry".to_owned());
    bad.spec.say_reads();
    assert_eq!(rejected(&decided(&bad)), Reason::InvalidSpec);
}

/// `request(id)` reading `inputs` instead of its default input.
fn reading(id: &str, inputs: &[&str]) -> Request {
    let mut request = request(id);
    request.spec.inputs = inputs.iter().map(|s| (*s).to_owned()).collect();
    request
}

fn detail(decision: &Decision) -> &str {
    match &decision.outcome {
        Outcome::Rejected { detail, .. } => detail,
        other => panic!("not rejected: {other:?}"),
    }
}

#[test]
fn a_workload_may_not_read_another_principals_workload_streams() {
    let mut owners = Owners::default();
    let decisions = in_order(
        &Policy::default(),
        &mut owners,
        &[
            (ALICE, &request("a")),
            (BOB, &reading("b", &["wl.a.out"])),
            (BOB, &reading("c", &["in", "wl.a.snap"])),
            // A workload nobody owns yet, created later by someone else, is
            // not readable either.
            (BOB, &reading("d", &["wl.ghost.out"])),
        ],
    );
    assert!(decisions[0].accepted().is_some());
    for refused in &decisions[1..] {
        assert_eq!(rejected(refused), Reason::NotReader);
    }
    assert!(detail(&decisions[1]).contains("wl.a.out"), "{decisions:?}");
    assert!(decisions[1].owned_inputs.is_empty());
    assert_eq!(Reason::NotReader.code(), 12);
    assert_eq!(Reason::NotReader.to_string(), "not_reader");
    assert_eq!(
        Decision::decode(&decisions[1].encode()).unwrap(),
        decisions[1]
    );
}

#[test]
fn a_workload_reads_its_owners_other_workloads_and_its_own_streams() {
    let mut owners = Owners::default();
    let decisions = in_order(
        &Policy::default(),
        &mut owners,
        &[
            (ALICE, &request("a")),
            (ALICE, &reading("b", &["wl.a.out", "in"])),
            (ALICE, &reading("c", &["wl.c.resp"])),
        ],
    );
    for accepted in &decisions {
        assert!(accepted.accepted().is_some(), "{accepted:?}");
    }
    // Only the input read as the owner's is for the projector to check.
    assert_eq!(decisions[1].owned_inputs, ["wl.a.out"]);
    assert!(decisions[2].owned_inputs.is_empty());
    let decoded = Decision::decode(&decisions[1].encode()).unwrap();
    assert_eq!(decoded, decisions[1]);
}

#[test]
fn a_creation_refused_for_its_inputs_still_owns_the_workload() {
    // Rebuilding the owners over history under this rule refuses a creation
    // an older policy accepted; the workload still runs on that decision, so
    // it must keep its owner, or the next request from anyone would take it.
    let mut owners = Owners::default();
    let mut stop = request("b");
    stop.spec.state = WorkloadState::Stopped;
    let decisions = in_order(
        &Policy::default(),
        &mut owners,
        &[
            (ALICE, &request("a")),
            (BOB, &reading("b", &["wl.a.out"])),
            ("p:carol", &stop),
            (BOB, &stop),
        ],
    );
    assert_eq!(rejected(&decisions[1]), Reason::NotReader);
    assert_eq!(owners.owner("b"), Some(BOB));
    assert_eq!(rejected(&decisions[2]), Reason::NotOwner);
    assert!(decisions[3].accepted().is_some());
}

#[test]
fn shared_and_operator_reads_are_not_left_to_the_projector() {
    let policy = Policy {
        shared_inputs: &["wl.a.out"],
        operators: &["p:ops"],
        ..Policy::default()
    };
    let mut owners = Owners::default();
    let decisions = in_order(
        &policy,
        &mut owners,
        &[
            (ALICE, &request("a")),
            (ALICE, &reading("b", &["wl.a.out"])),
            ("p:ops", &reading("c", &["wl.b.out"])),
        ],
    );
    assert!(decisions[1].accepted().is_some());
    assert!(decisions[1].owned_inputs.is_empty());
    assert!(decisions[2].accepted().is_some());
    assert!(decisions[2].owned_inputs.is_empty());
}

#[test]
fn a_change_reads_as_the_owner_whoever_makes_it() {
    let policy = Policy {
        operators: &["p:ops"],
        ..Policy::default()
    };
    let mut owners = Owners::default();
    let decisions = in_order(
        &policy,
        &mut owners,
        &[
            (ALICE, &request("a")),
            (BOB, &request("b")),
            // An operator changes Bob's workload to read Alice's: allowed,
            // since an operator may read anything.
            ("p:ops", &reading("b", &["wl.a.out"])),
            // Bob, the owner, cannot keep it reading Alice's output.
            (BOB, &{
                let mut more = reading("b", &["wl.a.out"]);
                more.spec.limits.fuel_per_call += 1;
                more
            }),
        ],
    );
    assert!(decisions[2].accepted().is_some());
    assert_eq!(rejected(&decisions[3]), Reason::NotReader);
}

#[test]
fn the_policy_shares_named_streams_with_every_requester() {
    let policy = Policy {
        shared_inputs: &["wl.a.out"],
        ..Policy::default()
    };
    let mut owners = Owners::default();
    let decisions = in_order(
        &policy,
        &mut owners,
        &[
            (ALICE, &request("a")),
            (BOB, &reading("b", &["wl.a.out"])),
            (BOB, &reading("c", &["wl.a.snap"])),
        ],
    );
    assert!(decisions[1].accepted().is_some());
    assert_eq!(rejected(&decisions[2]), Reason::NotReader);
}

#[test]
fn an_operators_workload_may_read_any_workload() {
    let policy = Policy {
        operators: &["p:ops"],
        ..Policy::default()
    };
    let mut owners = Owners::default();
    let decisions = in_order(
        &policy,
        &mut owners,
        &[
            (ALICE, &request("a")),
            ("p:ops", &reading("audit", &["wl.a.out"])),
        ],
    );
    assert!(decisions[1].accepted().is_some());
}

#[test]
fn with_listed_inputs_only_other_streams_must_be_shared() {
    let policy = Policy {
        listed_inputs_only: true,
        shared_inputs: &["orders"],
        ..Policy::default()
    };
    let mut owners = Owners::default();
    let decisions = in_order(
        &policy,
        &mut owners,
        &[
            (ALICE, &reading("a", &["in"])),
            (ALICE, &reading("b", &["orders"])),
            (ALICE, &reading("c", &["orders", "wl.b.out"])),
        ],
    );
    assert_eq!(rejected(&decisions[0]), Reason::NotReader);
    assert!(decisions[1].accepted().is_some());
    assert!(decisions[2].accepted().is_some());
    // Off by default: any stream that is no workload's.
    assert!(decided(&reading("x", &["in"])).accepted().is_some());
}

#[test]
fn an_owner_can_stop_a_workload_an_older_policy_let_read_more() {
    // `b` was accepted before this rule, reading Alice's output.
    let mut owners = Owners::default();
    owners.workloads.insert("a".to_owned(), ALICE.to_owned());
    owners.workloads.insert("b".to_owned(), BOB.to_owned());
    let mut stop = reading("b", &["wl.a.out"]);
    stop.spec.state = WorkloadState::Stopped;
    let decisions = in_order(
        &Policy::default(),
        &mut owners,
        &[(BOB, &stop), (BOB, &reading("b", &["wl.a.out"]))],
    );
    assert!(decisions[0].accepted().is_some(), "{decisions:?}");
    // Running it again is a request like any other.
    assert_eq!(rejected(&decisions[1]), Reason::NotReader);
}

#[test]
fn a_stream_named_like_a_workloads_is_read_as_that_workloads() {
    assert_eq!(workload_of_stream("wl.a.out"), Some("a"));
    assert_eq!(workload_of_stream("wl.a"), Some("a"));
    assert_eq!(workload_of_stream("wl.a.b.c"), Some("a"));
    assert_eq!(workload_of_stream("orders"), None);
    assert_eq!(workload_of_stream("wlx.a.out"), None);
}

/// A request may ask for a higher level than its spec's fields need, for
/// what admission cannot see, such as a module on contract 0.4 that binds
/// effects (#382). The accepted spec keeps it; a lower one is raised to what
/// the owner needs.
#[test]
fn a_requested_level_above_what_the_spec_needs_is_kept() {
    let mut asked = request("wl");
    asked.spec.reads = 10;
    let accepted = decided(&asked).accepted().unwrap().clone();
    assert_eq!(accepted.reads, 10);
    let plain = decided(&request("wl")).accepted().unwrap().clone();
    assert_eq!(plain.reads, owned(spec("wl"), ALICE).reads);
    assert!(plain.reads < 10);
}

const COPIER: &str = "p:felixd-admission";

/// A VM's create: refused for a VM that exists, and taking up the key.
fn create(asked: &Asked) -> Result<Allowed, Refusal> {
    if asked
        .request
        .body
        .get("vcpus")
        .and_then(serde_json::Value::as_u64)
        .unwrap_or(0)
        > 8
    {
        return Err(Refusal::new("over_limit", "at most 8 vcpus"));
    }
    match asked.held() {
        Some(_) => Err(Refusal::new(
            "exists",
            format!("vm {} exists", asked.request.key),
        )),
        None => Ok(Change::Put.into()),
    }
}

fn delete(_: &Asked) -> Result<Allowed, Refusal> {
    Ok(Change::Delete.into())
}

const TYPES: &[TypeRule] = &[
    TypeRule {
        kind: "ninelives:vm/create@1",
        grant: "vm.create",
        also: &[],
        check: create,
    },
    TypeRule {
        kind: "ninelives:vm/delete@1",
        grant: "vm.delete",
        also: &[],
        check: delete,
    },
];

fn typed_policy() -> Policy {
    Policy {
        types: TYPES,
        ..Policy::default()
    }
}

/// The tenant's rules as a copier puts them on `sys.intake`: Alice may
/// create VMs, through a role, and nobody may delete them.
fn copy() -> Rules {
    use crate::revocations::{Assignment, Grant};
    Rules::of(
        "t",
        "ns",
        &[Grant {
            subject: "role:vm-maker".to_owned(),
            object: "stream:t/ns.sys/ask.vm.create=.*".to_owned(),
            action: "stream.publish".to_owned(),
        }],
        &[Assignment {
            user: ALICE.to_owned(),
            role: "role:vm-maker".to_owned(),
        }],
    )
}

fn ask(owners: &mut Owners, offset: u64, who: &str, kind: &str, key: &str) -> Decision {
    let request = TypedRequest::new(kind, key, serde_json::json!({"vcpus": 2}));
    let copiers = [COPIER.to_owned()];
    let mut decided = step(
        &typed_policy(),
        owners,
        offset,
        0,
        Some(who),
        &request.encode(),
        &copiers,
    );
    assert_eq!(decided.len(), 1, "{decided:?}");
    decided.remove(0)
}

/// A copy of the rules from a copier gets no decision and is kept; the same
/// bytes from anyone else are a request that does not read.
#[test]
fn rules_are_taken_from_copiers_only() {
    let copiers = [COPIER.to_owned()];
    let mut owners = Owners::default();
    let forged = step(
        &typed_policy(),
        &mut owners,
        1,
        0,
        Some(ALICE),
        &copy().encode(),
        &copiers,
    )
    .pop()
    .expect("a forged copy is answered");
    assert_eq!(rejected(&forged), Reason::Unreadable);
    assert_eq!(owners.rules, None);
    assert_eq!(
        step(
            &typed_policy(),
            &mut owners,
            2,
            0,
            Some(COPIER),
            &copy().encode(),
            &copiers
        ),
        Vec::new()
    );
    assert_eq!(owners.rules, Some(copy()));
}

#[test]
fn a_typed_request_needs_its_types_grant_on_its_object() {
    let mut owners = Owners::default();
    // No copy yet: nobody holds anything.
    let early = ask(&mut owners, 1, ALICE, "ninelives:vm/create@1", "a1");
    assert_eq!(rejected(&early), Reason::NoGrant);
    assert_eq!(early.id, "vm/a1");

    let copiers = [COPIER.to_owned()];
    step(
        &typed_policy(),
        &mut owners,
        2,
        0,
        Some(COPIER),
        &copy().encode(),
        &copiers,
    );
    let made = ask(&mut owners, 3, ALICE, "ninelives:vm/create@1", "a1");
    assert_eq!(
        made.outcome,
        Outcome::Granted {
            kind: "ninelives:vm/create@1".to_owned(),
            key: "a1".to_owned(),
            body: serde_json::json!({"vcpus": 2}),
        }
    );
    assert_eq!((made.request, made.requester.as_deref()), (3, Some(ALICE)));
    assert_eq!(
        owners.resources["vm"]["a1"],
        Held {
            at: 3,
            by: ALICE.to_owned(),
            body: serde_json::json!({"vcpus": 2}),
        }
    );
    // Decisions read back as they were written.
    assert_eq!(Decision::decode(&made.encode()).unwrap(), made);

    // Bob holds nothing, Alice nothing to delete with.
    let bobs = ask(&mut owners, 4, "p:bob", "ninelives:vm/create@1", "b1");
    assert_eq!(rejected(&bobs), Reason::NoGrant);
    let deleted = ask(&mut owners, 5, ALICE, "ninelives:vm/delete@1", "a1");
    assert_eq!(rejected(&deleted), Reason::NoGrant);
    assert!(
        detail(&deleted).contains("stream.publish on stream:t/ns.sys/ask.vm.delete=a1"),
        "{deleted:?}"
    );
}

#[test]
fn the_types_rule_decides_against_what_admission_accepted() {
    let mut owners = Owners {
        rules: Some(copy()),
        ..Owners::default()
    };
    assert!(matches!(
        ask(&mut owners, 1, ALICE, "ninelives:vm/create@1", "a1").outcome,
        Outcome::Granted { .. }
    ));
    let again = ask(&mut owners, 2, ALICE, "ninelives:vm/create@1", "a1");
    assert_eq!(rejected(&again), Reason::Refused);
    assert_eq!(detail(&again), "vm a1 exists");
}

#[test]
fn an_unknown_type_or_a_bad_key_is_refused() {
    let mut owners = Owners {
        rules: Some(copy()),
        ..Owners::default()
    };
    let unknown = ask(&mut owners, 1, ALICE, "ninelives:vm/resize@1", "a1");
    assert_eq!(rejected(&unknown), Reason::UnknownType);
    // felixd's own admission has no types.
    let request = TypedRequest::new("ninelives:vm/create@1", "a1", serde_json::json!({}));
    let none = one(super::decide(
        &Policy::default(),
        &mut owners,
        2,
        0,
        Some(ALICE),
        &request.encode(),
    ));
    assert_eq!(rejected(&none), Reason::UnknownType);
    for key in ["", "A1", "a/1", "..", &"a".repeat(129)] {
        let bad = ask(&mut owners, 3, ALICE, "ninelives:vm/create@1", key);
        assert_eq!(rejected(&bad), Reason::InvalidId, "{key:?}");
    }
    assert!(owners.resources.is_empty());
}

#[test]
fn a_type_names_its_resource() {
    let typed = |kind: &str| TypedRequest::new(kind, "k", serde_json::json!(null));
    assert_eq!(typed("ninelives:vm/create@1").resource(), Some("vm"));
    assert_eq!(typed("acme-dns:record/put@12").resource(), Some("record"));
    for bad in [
        "vm/create@1",
        "ninelives:vm@1",
        "ninelives:vm/create",
        "ninelives:Vm/create@1",
        "ninelives:vm/create@x",
    ] {
        assert_eq!(typed(bad).resource(), None, "{bad}");
    }
}

/// Admission's state from before typed requests reads, and reads back the same.
#[test]
fn owners_from_before_typed_requests_read() {
    let old = br#"{"workloads":{"w":"p:alice"}}"#;
    let owners = Owners::decode(old).unwrap();
    assert_eq!(owners.workloads["w"], ALICE);
    assert_eq!(owners.encode(), old.to_vec());
}

/// The tenant's rules where Alice may read `in`, Bob `prices`, and the
/// group `ops` `ops`.
fn tenant_rules(alice_reads_in: bool) -> Rules {
    use crate::revocations::Grant;
    let mut grants = vec![
        Grant {
            subject: "p:bob".to_owned(),
            object: "stream:t/ns/prices".to_owned(),
            action: "stream.subscribe".to_owned(),
        },
        Grant {
            subject: "group:ops".to_owned(),
            object: "stream:t/ns/ops".to_owned(),
            action: "stream.subscribe".to_owned(),
        },
    ];
    if alice_reads_in {
        grants.push(Grant {
            subject: ALICE.to_owned(),
            object: "stream:t/ns/in".to_owned(),
            action: "stream.subscribe".to_owned(),
        });
    }
    Rules::of("t", "ns", &grants, &[])
}

/// A revocation as the copier writes it, with the rules it read after the
/// feed row: Alice no longer reads `in`.
fn revocation(seq: u64, principal: &str, revoked_at: i64) -> Revocation {
    let rules = tenant_rules(false);
    Revocation::of(
        seq,
        principal,
        revoked_at,
        &rules.grants,
        &rules.assignments,
    )
}

/// Steps `payload` from `who` at `offset`, appended at second `at`.
fn at(owners: &mut Owners, offset: u64, at: u64, who: &str, payload: &[u8]) -> Vec<Decision> {
    let copiers = [COPIER.to_owned()];
    step(
        &Policy::default(),
        owners,
        offset,
        at * 1_000_000,
        Some(who),
        payload,
        &copiers,
    )
}

fn reads(id: &str, input: &str) -> Vec<u8> {
    let mut request = request(id);
    request.spec.inputs = vec![input.to_owned()];
    request.encode()
}

/// A revocation stops each running workload of the principal whose owner
/// may no longer read an input, and nothing else.
#[test]
fn a_revocation_stops_the_workloads_that_lost_an_input() {
    let mut owners = Owners::default();
    at(&mut owners, 1, 10, COPIER, &tenant_rules(true).encode());
    for (offset, (who, id, input)) in [
        (ALICE, "a-in", "in"),
        (ALICE, "a-own", "wl.a-in.out"),
        ("p:bob", "b-prices", "prices"),
        (ALICE, "a-ops", "ops"),
    ]
    .into_iter()
    .enumerate()
    {
        let decided = at(&mut owners, 2 + offset as u64, 10, who, &reads(id, input));
        assert!(decided[0].accepted().is_some(), "{decided:?}");
    }
    // Alice loses `in`: her workload reading it stops, the one reading her
    // own output and the one reading through a group do not, nor Bob's.
    at(&mut owners, 10, 20, COPIER, &tenant_rules(false).encode());
    let stopped = at(
        &mut owners,
        11,
        20,
        COPIER,
        &revocation(7, ALICE, 20).encode(),
    );
    assert_eq!(stopped.len(), 1, "{stopped:?}");
    assert_eq!(stopped[0].id, "a-in");
    assert_eq!(
        (stopped[0].request, stopped[0].requester.as_deref()),
        (11, Some(COPIER))
    );
    match &stopped[0].outcome {
        Outcome::Stopped {
            principal,
            seq,
            detail,
        } => {
            assert_eq!((principal.as_str(), *seq), (ALICE, 7));
            assert!(detail.contains("in"), "{detail}");
        }
        other => panic!("{other:?}"),
    }
    assert_eq!(Decision::decode(&stopped[0].encode()).unwrap(), stopped[0]);
    // A stopped workload is not stopped again.
    assert!(
        at(
            &mut owners,
            12,
            21,
            COPIER,
            &revocation(8, "*", 21).encode()
        )
        .is_empty()
    );
    // The stop admits a stopped spec record of the workload, and nothing else.
    let output = output_of(&stopped[0]);
    let mut stopped_spec = spec("a-in");
    stopped_spec.state = WorkloadState::Stopped;
    assert_eq!(admits(&output, "a-in", &stopped_spec), Ok(()));
    assert!(admits(&output, "a-in", &spec("a-in")).is_err());
    assert!(admits(&output, "b-prices", &stopped_spec).is_err());
}

fn output_of(decision: &Decision) -> Vec<u8> {
    let payload = decision.encode();
    output::encode_addressed(
        OutputHeader {
            input_offset: decision.request,
            index: 0,
        },
        1,
        Addressed {
            name: "out",
            key: Some(decision.id.as_bytes()),
            payload: &payload,
        },
    )
    .unwrap()
}

/// A revocation of everyone re-checks every owner; one from anyone but a
/// copier is a request that does not read.
#[test]
fn a_revocation_of_everyone_rechecks_every_owner_and_only_copiers_revoke() {
    let mut owners = Owners::default();
    at(&mut owners, 1, 10, COPIER, &tenant_rules(true).encode());
    at(&mut owners, 2, 10, ALICE, &reads("a-in", "in"));
    at(&mut owners, 3, 10, "p:bob", &reads("b-prices", "prices"));
    at(&mut owners, 4, 20, COPIER, &tenant_rules(false).encode());
    let forged = at(&mut owners, 5, 20, ALICE, &revocation(7, "*", 20).encode());
    assert_eq!(rejected(&forged[0]), Reason::Unreadable);
    let stopped = at(&mut owners, 6, 20, COPIER, &revocation(7, "*", 20).encode());
    let ids: Vec<&str> = stopped.iter().map(|d| d.id.as_str()).collect();
    assert_eq!(ids, ["a-in"]);
}

/// A request appended before its requester's revocation and decided after it
/// gets the same check; one appended after the cutoff does not.
#[test]
fn a_request_from_before_its_requesters_revocation_is_checked() {
    let mut owners = Owners::default();
    at(&mut owners, 1, 10, COPIER, &tenant_rules(false).encode());
    at(
        &mut owners,
        2,
        30,
        COPIER,
        &revocation(7, ALICE, 20).encode(),
    );
    let late = at(&mut owners, 3, 15, ALICE, &reads("a-in", "in"));
    assert_eq!(rejected(&late[0]), Reason::NotReader);
    assert!(!owners.inputs.contains_key("a-in"));
    // Her token now is from after the cutoff, with the grants she has.
    let after = at(&mut owners, 4, 25, ALICE, &reads("a-in", "in"));
    assert!(after[0].accepted().is_some(), "{after:?}");
    // A stop is never refused for what it reads.
    let mut stop = request("a-in");
    stop.spec.state = WorkloadState::Stopped;
    let stopped = at(&mut owners, 5, 15, ALICE, &stop.encode());
    assert!(stopped[0].accepted().is_some(), "{stopped:?}");
    assert!(!owners.inputs.contains_key("a-in"));
}

/// Without a copy of the tenant's rules nothing shows a grant was taken
/// away, so a revocation stops nothing.
#[test]
fn without_a_copy_of_the_rules_a_revocation_stops_nothing() {
    let mut owners = Owners::default();
    at(&mut owners, 1, 10, ALICE, &reads("a-in", "in"));
    assert!(
        at(
            &mut owners,
            2,
            20,
            COPIER,
            &revocation(7, ALICE, 20).encode()
        )
        .is_empty()
    );
    assert_eq!(owners.cutoffs[ALICE], 20);
}

/// A revocation split over records counts once its last part is in, and a
/// part out of order starts over.
#[test]
fn a_split_revocation_counts_once_whole() {
    let mut owners = Owners::default();
    at(&mut owners, 1, 10, COPIER, &tenant_rules(true).encode());
    at(&mut owners, 2, 10, ALICE, &reads("a-in", "in"));
    at(&mut owners, 3, 20, COPIER, &tenant_rules(false).encode());
    let mut first = revocation(7, ALICE, 20);
    (first.part, first.parts) = (1, 2);
    let mut second = first.clone();
    second.part = 2;
    assert!(at(&mut owners, 4, 20, COPIER, &second.encode()).is_empty());
    assert!(at(&mut owners, 5, 20, COPIER, &first.encode()).is_empty());
    assert_eq!(at(&mut owners, 6, 20, COPIER, &second.encode()).len(), 1);
}

#[test]
fn settings_are_accepted_as_asked_at_the_level_they_need() {
    let mut asked = request("wl");
    asked.spec.settings = std::collections::BTreeMap::from([("above".to_owned(), "80".to_owned())])
        .try_into()
        .unwrap();
    let decision = decided(&asked);
    let accepted = decision.accepted().unwrap();
    assert_eq!(accepted, &owned(asked.spec.clone(), ALICE));
    assert_eq!(accepted.reads, crate::spec::SETTINGS_READS);
    assert_eq!(Decision::decode(&decision.encode()).unwrap(), decision);
}

/// Admission makes the input stream a workload names only when it is the
/// workload's own, and that one belongs to the workload's owner like its
/// other streams: nobody else's workload reads it, made or not.
#[test]
fn only_a_workloads_owner_may_name_its_own_input_stream() {
    let mut owners = Owners::default();
    let decisions = in_order(
        &Policy::default(),
        &mut owners,
        &[
            (ALICE, &reading("a", &["wl.a.in"])),
            (BOB, &reading("b", &["wl.a.in"])),
            (BOB, &reading("c", &["wl.c.in", "wl.ghost.in"])),
            // Bob cannot take the workload to get its stream either.
            (BOB, &reading("a", &["wl.a.in"])),
            (ALICE, &reading("d", &["wl.a.in"])),
        ],
    );
    assert!(decisions[0].accepted().is_some());
    assert_eq!(rejected(&decisions[1]), Reason::NotReader);
    assert_eq!(rejected(&decisions[2]), Reason::NotReader);
    assert_eq!(rejected(&decisions[3]), Reason::NotOwner);
    assert!(decisions[4].accepted().is_some());
}

#[test]
fn a_policy_allows_a_kind_a_target_and_a_credential_together() {
    let policy = Policy {
        asks: &[
            AllowedAsk {
                kind: FETCH,
                target: Some("https://models.example/v1/"),
                credential: Some("model-key"),
            },
            AllowedAsk {
                kind: FETCH,
                target: Some("https://status.example/up"),
                credential: None,
            },
        ],
        ..Policy::default()
    };
    let asking = |target: Option<&str>, credential: Option<&str>, kind: &str| {
        let mut request = request("wl");
        let input = request.spec.inputs[0].clone();
        let names = serde_json::json!({
            "in": {"read": input},
            "api": {"ask": {"kind": kind, "target": target, "credential": credential}}
        });
        request.spec.names = serde_json::from_value(names).unwrap();
        let decision = decide(&policy, 7, Some(ALICE), &request.encode());
        match decision.outcome {
            Outcome::Accepted { .. } => None,
            Outcome::Rejected { reason, .. } => Some(reason),
            other => panic!("{other:?}"),
        }
    };
    let key = Some("model-key");
    for target in [
        "https://models.example/v1/",
        "https://models.example/v1/chat",
        "https://models.example/v1/chat/",
    ] {
        assert_eq!(asking(Some(target), key, FETCH), None, "{target}");
    }
    assert_eq!(asking(Some("https://status.example/up"), None, FETCH), None);
    for (target, credential) in [
        (Some("https://models.example/v1/chat"), None),
        (Some("https://models.example/"), key),
        (Some("https://models.example/v1"), key),
        (Some("https://models.example/v1/../v2"), key),
        (Some("https://status.example/up"), key),
        (Some("https://status.example/up/"), None),
        (None, None),
    ] {
        assert_eq!(
            asking(target, credential, FETCH),
            Some(Reason::NameNotAllowed),
            "{target:?} {credential:?}"
        );
    }
    let mail = asking(None, None, "felixd:mail/send@0.1.0");
    assert_eq!(mail, Some(Reason::EffectNotAllowed));
    assert_eq!(Reason::NameNotAllowed.code(), 13);
    assert_eq!(Reason::NameNotAllowed.to_string(), "name_not_allowed");
    // The flat lists say nothing of a name.
    let listed = Policy {
        effect_kinds: &[FETCH],
        credentials: &["model-key"],
        ..Policy::default()
    };
    let mut named = request("wl");
    let json = format!(
        r#"{{"in":{{"read":"{}"}},"api":{{"ask":{{"kind":"{FETCH}"}}}}}}"#,
        named.spec.inputs[0]
    );
    named.spec.names = serde_json::from_str(&json).unwrap();
    let decision = decide(&listed, 7, Some(ALICE), &named.encode());
    assert_eq!(rejected(&decision), Reason::EffectNotAllowed);
    // Names that do not read what the spec does are no spec at all.
    named.spec.inputs = vec!["another".to_owned()];
    let decision = decide(&policy, 7, Some(ALICE), &named.encode());
    assert_eq!(rejected(&decision), Reason::InvalidSpec);
}

/// A grant given to an IdP group gives a typed request nothing: who is in
/// the group can't be told, and the refusal says so.
#[test]
fn a_typed_request_is_not_granted_through_a_group() {
    use crate::revocations::Grant;
    let mut owners = Owners::default();
    let group = Rules::of(
        "t",
        "ns",
        &[Grant {
            subject: "group:vm-makers".to_owned(),
            object: "stream:t/ns.sys/ask.vm.create=.*".to_owned(),
            action: "stream.publish".to_owned(),
        }],
        &[],
    );
    let copiers = [COPIER.to_owned()];
    step(
        &typed_policy(),
        &mut owners,
        1,
        0,
        Some(COPIER),
        &group.encode(),
        &copiers,
    );
    let asked = ask(&mut owners, 2, "p:bob", "ninelives:vm/create@1", "b1");
    assert_eq!(rejected(&asked), Reason::NoGrant);
    assert!(detail(&asked).contains("group"), "{asked:?}");
}

/// A copy from earlier in the copier's ledger than the one admission has,
/// as a holder that stalled and lost its lease hands over, is not taken.
#[test]
fn an_older_copy_does_not_put_old_rules_back() {
    let copiers = [COPIER.to_owned()];
    let mut owners = Owners::default();
    let mut newer = copy();
    newer.grants.clear();
    let mut newer = Rules::of("t", "ns", &newer.grants, &newer.assignments);
    newer.at = Some(9);
    let mut older = copy();
    older.at = Some(4);
    let mut hand = |offset: u64, rules: &Rules| {
        step(
            &typed_policy(),
            &mut owners,
            offset,
            0,
            Some(COPIER),
            &rules.encode(),
            &copiers,
        )
    };
    hand(1, &newer);
    hand(2, &older);
    assert_eq!(owners.rules.as_ref().map(|r| r.at), Some(Some(9)));
    let asked = ask(&mut owners, 3, ALICE, "ninelives:vm/create@1", "a1");
    assert_eq!(rejected(&asked), Reason::NoGrant);
    // A later one is.
    let mut later = copy();
    later.at = Some(12);
    step(
        &typed_policy(),
        &mut owners,
        4,
        0,
        Some(COPIER),
        &later.encode(),
        &copiers,
    );
    let asked = ask(&mut owners, 5, ALICE, "ninelives:vm/create@1", "a1");
    assert!(
        matches!(asked.outcome, Outcome::Granted { .. }),
        "{asked:?}"
    );
}

/// A revocation is checked against the grants it carries, read after the
/// feed row, not against an older copy of the rules that still has them.
#[test]
fn a_revocation_is_checked_against_its_own_grants() {
    let mut owners = Owners::default();
    at(&mut owners, 1, 10, COPIER, &tenant_rules(true).encode());
    at(&mut owners, 2, 10, ALICE, &reads("a-in", "in"));
    at(&mut owners, 3, 10, ALICE, &reads("a-ops", "ops"));
    // No new copy has arrived: the copy still says Alice reads `in`.
    let stopped = at(
        &mut owners,
        4,
        20,
        COPIER,
        &revocation(7, ALICE, 20).encode(),
    );
    let ids: Vec<&str> = stopped.iter().map(|d| d.id.as_str()).collect();
    assert_eq!(ids, ["a-in"], "the group's `ops` may still reach her");
}

/// `=` keeps one grant's rule off another whose name only starts the same,
/// and a policy whose grants a `.` would mix is refused.
#[test]
fn grants_are_told_apart_in_rules() {
    use crate::rules::object_matches;
    let any = format!("stream:t/ns.sys/{}", grant_object("vm.create", ".*"));
    let object = |grant: &str, key: &str| format!("stream:t/ns.sys/{}", grant_object(grant, key));
    assert!(object_matches(&object("vm.create", "web-1"), &any));
    assert!(!object_matches(
        &object("vm.create-from-backup", "web-1"),
        &any
    ));
    assert!(!object_matches(
        &object("vm.create", "x"),
        &object("vm.create", "web-.*")
    ));
    assert!(object_matches(
        &object("vm.create", "web-1"),
        &object("vm.create", "web-.*")
    ));
    // `web-*` is `web` and any number of `-`, not a prefix.
    assert!(!object_matches(
        &object("vm.create", "web-1"),
        &object("vm.create", "web-*")
    ));

    let rule = |grant: &'static str| TypeRule {
        kind: "ninelives:vm/create@1",
        grant,
        also: &[],
        check: create,
    };
    assert_eq!(overlapping_grants(TYPES), Ok(()));
    assert_eq!(
        overlapping_grants(&[rule("vm.create"), rule("vm.create-from-backup")]),
        Ok(())
    );
    assert!(overlapping_grants(&[rule("vm.create"), rule("vm-create")]).is_err());
}

/// The rules of an app: started with `items`, tried with `tried`, each in its
/// body as `{"workload": …}` or `{"type", "key", "body"}`, and `as` whom.
fn app(asked: &Asked) -> Result<Allowed, Refusal> {
    let read = |name: &str| -> Vec<Item> {
        let items = asked.request.body.get(name).and_then(|i| i.as_array());
        items
            .into_iter()
            .flatten()
            .map(|item| {
                let read = match item.get("workload") {
                    Some(request) => Item::workload(request.clone()),
                    None => Item::typed(
                        item["type"].as_str().unwrap(),
                        item["key"].as_str().unwrap(),
                        item["body"].clone(),
                    ),
                };
                match item.get("as").and_then(|who| who.as_str()) {
                    Some(who) => read.as_requester(who),
                    None => read,
                }
            })
            .collect()
    };
    Ok(Allowed {
        change: Change::Hold(serde_json::json!({"items": read("items").len()})),
        items: read("items"),
        tried: read("tried"),
    })
}

/// A VM on a network needs a grant on that network too.
fn attach(asked: &Asked) -> Result<Allowed, Refusal> {
    let network = asked.request.body["network"].as_str().unwrap();
    asked.holds("network.attach", network)?;
    Ok(Change::Put.into())
}

/// Asks for a grant it doesn't list.
fn unlisted(asked: &Asked) -> Result<Allowed, Refusal> {
    asked.holds("network.attach", "lan")?;
    Ok(Change::Put.into())
}

fn touch(_: &Asked) -> Result<Allowed, Refusal> {
    Ok(Change::Keep.into())
}

const fn rule(
    kind: &'static str,
    grant: &'static str,
    check: fn(&Asked) -> Result<Allowed, Refusal>,
) -> TypeRule {
    TypeRule {
        kind,
        grant,
        also: &[],
        check,
    }
}

const APP_POLICY_TYPES: &[TypeRule] = &[
    rule("ninelives:vm/create@1", "vm.create", create),
    rule("ninelives:vm/start@1", "vm.start", touch),
    rule("ninelives:vm/delete@1", "vm.delete", delete),
    rule("ninelives:app/start@1", "app.start", app),
    rule("ninelives:net/unlisted@1", "app.start", unlisted),
    TypeRule {
        also: &["network.attach"],
        ..rule("ninelives:net/attach@1", "app.start", attach)
    },
];

const APPS: &str = "p:apps";

/// Admission with a copy of the rules by which Alice may do everything but
/// delete a VM, on the network `lan` alone, and `apps` only start apps.
fn apps_owners() -> Owners {
    use crate::revocations::Grant;
    let grant = |who: &str, grant: &str, key: &str| Grant {
        subject: who.to_owned(),
        object: format!("stream:t/ns.sys/ask.{grant}={key}"),
        action: "stream.publish".to_owned(),
    };
    Owners {
        rules: Some(Rules::of(
            "t",
            "ns",
            &[
                grant(ALICE, "vm.create", ".*"),
                grant(ALICE, "vm.start", ".*"),
                grant(ALICE, "app.start", ".*"),
                grant(ALICE, "network.attach", "lan"),
                grant(APPS, "app.start", ".*"),
            ],
            &[],
        )),
        ..Owners::default()
    }
}

fn apps_decide(owners: &mut Owners, at: u64, who: &str, request: &TypedRequest) -> Vec<Decision> {
    let policy = Policy {
        types: APP_POLICY_TYPES,
        ..Policy::default()
    };
    super::decide(
        &policy,
        owners,
        at,
        at * 1_000_000,
        Some(who),
        &request.encode(),
    )
}

fn start(key: &str, body: serde_json::Value) -> TypedRequest {
    TypedRequest::new("ninelives:app/start@1", key, body)
}

fn vm_item(key: &str, vcpus: u32) -> serde_json::Value {
    serde_json::json!({
        "type": "ninelives:vm/create@1", "key": key, "body": {"vcpus": vcpus},
    })
}

fn word(decision: &Decision) -> Option<&str> {
    match &decision.outcome {
        Outcome::Rejected { word, .. } => word.as_deref(),
        other => panic!("not rejected: {other:?}"),
    }
}

/// An app with a workload and a VM: a decision for the app, then one for each
/// as if it had been asked for alone.
#[test]
fn a_request_with_items_is_decided_with_each_of_them() {
    let mut owners = apps_owners();
    let body = serde_json::json!({
        "items": [{"workload": request("shop-desk")}, vm_item("shop-db", 2)],
    });
    let decided = apps_decide(&mut owners, 7, ALICE, &start("shop", body.clone()));
    let ids: Vec<_> = decided.iter().map(|d| d.id.as_str()).collect();
    assert_eq!(ids, ["app/shop", "shop-desk", "vm/shop-db"]);
    assert!(
        decided
            .iter()
            .all(|d| d.request == 7 && d.requester.as_deref() == Some(ALICE))
    );
    assert_eq!(
        decided[1].accepted(),
        Some(&owned(spec("shop-desk"), ALICE))
    );
    assert_eq!(
        decided[1..],
        [
            one(apps_decide_plain(
                &mut apps_owners(),
                7,
                &request("shop-desk")
            )),
            one(apps_decide(
                &mut apps_owners(),
                7,
                ALICE,
                &TypedRequest::new(
                    "ninelives:vm/create@1",
                    "shop-db",
                    serde_json::json!({"vcpus": 2})
                ),
            )),
        ],
    );
    // What the rule keeps is its own, and what it was asked is on the log.
    assert_eq!(
        owners.resources["app"]["shop"].body,
        serde_json::json!({"items": 2})
    );
    assert!(matches!(&decided[0].outcome, Outcome::Granted { body: b, .. } if *b == body));
    assert_eq!(owners.owner("shop-desk"), Some(ALICE));
    assert!(owners.rules.is_some());
}

fn apps_decide_plain(owners: &mut Owners, at: u64, request: &Request) -> Vec<Decision> {
    super::decide(
        &Policy::default(),
        owners,
        at,
        at * 1_000_000,
        Some(ALICE),
        &request.encode(),
    )
}

/// One item refused refuses the request, names the item, and leaves nothing
/// of the others.
#[test]
fn an_item_refused_refuses_the_whole() {
    let mut bad = request("shop-desk");
    bad.replication_factor = 0;
    let cases = [
        (
            serde_json::json!({"workload": bad}),
            Reason::OverLimit,
            None,
            "workload shop-desk: ",
        ),
        (
            serde_json::json!({"workload": {"id": "shop-desk"}}),
            Reason::Unreadable,
            None,
            "workload shop-desk: ",
        ),
        (
            vm_item("shop-db", 9),
            Reason::Refused,
            Some("over_limit"),
            "ninelives:vm/create@1 shop-db: at most 8 vcpus",
        ),
        // The same VM twice: the second finds the first.
        (
            vm_item("shop-a", 1),
            Reason::Refused,
            Some("exists"),
            "ninelives:vm/create@1 shop-a: ",
        ),
        (
            vm_item("no/name", 1),
            Reason::InvalidId,
            None,
            "ninelives:vm/create@1 no/name: ",
        ),
        (
            serde_json::json!({"type": "ninelives:vm/delete@1", "key": "shop-a", "body": {}}),
            Reason::NoGrant,
            None,
            "ninelives:vm/delete@1 shop-a: p:alice does not hold vm.delete",
        ),
        (
            serde_json::json!({
                "type": "ninelives:app/start@1", "key": "in",
                "body": {"items": [vm_item("shop-c", 1)]},
            }),
            Reason::UnknownType,
            None,
            "ninelives:app/start@1 in: ",
        ),
    ];
    for (item, reason, says, begins) in cases {
        for list in ["items", "tried"] {
            let mut owners = apps_owners();
            // The app and one of its workloads were there, and are changed,
            // the workload twice.
            owners.workloads.insert("shop-w".into(), ALICE.into());
            owners.inputs.insert("shop-w".into(), vec!["old".into()]);
            let shop = Held {
                at: 3,
                by: ALICE.into(),
                body: serde_json::json!({"items": 1}),
            };
            owners.resources = [("app".into(), [("shop".into(), shop)].into())].into();
            let before = owners.clone();
            let again = Request {
                spec: WorkloadSpec {
                    inputs: vec!["new".into()],
                    ..spec("shop-w")
                },
                ..request("shop-w")
            };
            let mut body = serde_json::json!({
                "items": [
                    {"workload": request("shop-w")}, {"workload": again}, vm_item("shop-a", 1),
                ],
                "tried": [],
            });
            body[list].as_array_mut().unwrap().push(item.clone());
            let decided = one(apps_decide(&mut owners, 7, ALICE, &start("shop", body)));
            assert_eq!(rejected(&decided), reason, "{item}");
            assert_eq!(word(&decided), says, "{item}");
            assert!(detail(&decided).starts_with(begins), "{decided:?}");
            assert_eq!(decided.id, "app/shop");
            assert_eq!(owners, before, "{item}");
        }
    }
}

/// An app an older policy accepted whole, over history under one that shares
/// less: its workloads stay their owner's, as one refused by itself does.
#[test]
fn an_app_refused_for_its_inputs_leaves_its_workloads_to_its_requester() {
    let policy = Policy {
        types: APP_POLICY_TYPES,
        shared_inputs: &["orders"],
        listed_inputs_only: true,
        ..Policy::default()
    };
    let decide = |owners: &mut Owners, at: u64, who: &str, payload: &[u8]| {
        super::decide(&policy, owners, at, at * 1_000_000, Some(who), payload)
    };
    let mut owners = apps_owners();
    let body = serde_json::json!({"items": [
        {"workload": reading("shop-a", &["orders"])},
        {"workload": reading("shop-b", &["prices"])},
        vm_item("shop-db", 1),
        {"workload": reading("shop-c", &["orders"])},
    ]});
    let refused = one(decide(&mut owners, 7, ALICE, &start("shop", body).encode()));
    assert_eq!(rejected(&refused), Reason::NotReader);
    for id in ["shop-a", "shop-b", "shop-c"] {
        assert_eq!(owners.owner(id), Some(ALICE), "{id}");
        let taken = decide(&mut owners, 8, BOB, &reading(id, &["orders"]).encode());
        assert_eq!(rejected(&one(taken)), Reason::NotOwner, "{id}");
    }
    // Nothing else of it is kept, and none of them runs.
    assert!(owners.resources.is_empty() && owners.inputs.is_empty());
}

/// What is only tried is decided after the items and leaves nothing.
#[test]
fn tried_items_are_undone() {
    let mut owners = apps_owners();
    let body = serde_json::json!({
        "items": [vm_item("a", 1)], "tried": [vm_item("b", 1), {"workload": request("w")}],
    });
    let decided = apps_decide(&mut owners, 7, ALICE, &start("shop", body));
    assert_eq!(decided.len(), 2, "{decided:?}");
    let vms: Vec<_> = owners.resources["vm"].keys().collect();
    assert_eq!(vms, ["a"]);
    assert_eq!(owners.owner("w"), None);
}

#[test]
fn a_request_has_so_many_items_and_no_more() {
    let vms = |n: usize| -> Vec<_> { (0..n).map(|i| vm_item(&format!("v{i}"), 1)).collect() };
    let mut owners = apps_owners();
    let body = serde_json::json!({"items": vms(MAX_ITEMS), "tried": [vm_item("w", 1)]});
    let over = one(apps_decide(&mut owners, 7, ALICE, &start("shop", body)));
    assert_eq!(rejected(&over), Reason::OverLimit);
    let body = serde_json::json!({"items": vms(MAX_ITEMS)});
    let decided = apps_decide(&mut owners, 8, ALICE, &start("shop", body));
    assert_eq!(decided.len(), MAX_ITEMS + 1);

    let reads = |id: &str, n: usize| {
        let mut request = request(id);
        request.spec.inputs = (0..n).map(|i| format!("in-{i}")).collect();
        serde_json::json!({"workload": request})
    };
    let four = ["a", "b", "c", "d"].map(|id| reads(id, MAX_ITEM_INPUTS / 4));
    let body = serde_json::json!({"items": four, "tried": [reads("e", 1)]});
    let over = one(apps_decide(&mut owners, 9, ALICE, &start("read", body)));
    assert_eq!(rejected(&over), Reason::OverLimit);
    let body = serde_json::json!({"items": four});
    let decided = apps_decide(&mut owners, 10, ALICE, &start("read", body));
    assert_eq!(decided.len(), 5);
}

/// A program that carries out what a person was granted asks as them: their
/// grants count, not its own, and what it makes is theirs.
#[test]
fn an_item_is_decided_as_whom_its_rule_says() {
    let item = |mut item: serde_json::Value, who: &str| {
        item["as"] = serde_json::json!(who);
        item
    };
    let mut owners = apps_owners();
    let own = one(apps_decide(
        &mut owners,
        1,
        APPS,
        &start("shop", serde_json::json!({"items": [vm_item("a", 1)]})),
    ));
    assert_eq!(rejected(&own), Reason::NoGrant);
    let body = serde_json::json!({"items": [
        item(vm_item("a", 1), ALICE),
        item(serde_json::json!({"workload": request("w")}), ALICE),
    ]});
    let decided = apps_decide(&mut owners, 2, APPS, &start("shop", body.clone()));
    let who: Vec<_> = decided.iter().map(|d| d.requester.as_deref()).collect();
    assert_eq!(who, [Some(APPS), Some(ALICE), Some(ALICE)]);
    assert_eq!(owners.owner("w"), Some(ALICE));
    assert_eq!(owners.resources["vm"]["a"].by, ALICE);

    // Alice's sessions ended at 100 s. The program's request is from later,
    // but hers is not, so what she may no longer read is checked.
    let mut owners = apps_owners();
    owners.cutoffs.insert(ALICE.to_owned(), 100);
    let refused = one(apps_decide(&mut owners, 200, APPS, &start("shop", body)));
    assert_eq!(rejected(&refused), Reason::NotReader);
    let hers = serde_json::json!({"items": [{"workload": request("w")}]});
    let later = apps_decide(&mut owners, 200, ALICE, &start("shop", hers.clone()));
    assert_eq!(later.len(), 2, "{later:?}");
    let mut owners = apps_owners();
    owners.cutoffs.insert(ALICE.to_owned(), 100);
    let earlier = one(apps_decide(&mut owners, 99, ALICE, &start("shop", hers)));
    assert_eq!(rejected(&earlier), Reason::NotReader);
}

#[test]
fn a_rule_asks_for_the_further_grants_it_lists() {
    let mut owners = apps_owners();
    let mut attach = |kind: &str, network: &str| {
        let body = serde_json::json!({"network": network});
        one(apps_decide(
            &mut owners,
            1,
            ALICE,
            &TypedRequest::new(kind, "n1", body),
        ))
    };
    let on_lan = attach("ninelives:net/attach@1", "lan");
    assert!(matches!(on_lan.outcome, Outcome::Granted { .. }));
    let other = attach("ninelives:net/attach@1", "lab");
    assert_eq!(rejected(&other), Reason::NoGrant);
    assert!(
        detail(&other).contains("stream:t/ns.sys/ask.network.attach=lab"),
        "{other:?}"
    );
    // A name out of a body can't reach another object.
    let path = attach("ninelives:net/attach@1", "lab/../lan");
    assert_eq!(rejected(&path), Reason::InvalidId);
    let unlisted = attach("ninelives:net/unlisted@1", "lan");
    assert_eq!(rejected(&unlisted), Reason::NoGrant);

    let clash = [
        rule("ninelives:vm/create@1", "vm.create", create),
        TypeRule {
            also: &["vm-create"],
            ..rule("ninelives:vm/delete@1", "vm.delete", delete)
        },
    ];
    assert!(overlapping_grants(&clash).is_err());
    assert_eq!(overlapping_grants(APP_POLICY_TYPES), Ok(()));
}

/// `if` holds a request to what the person saw: any later one accepted about
/// the key refuses it, one that changed nothing admission keeps included.
#[test]
fn a_request_is_refused_if_its_key_changed_since() {
    let mut owners = apps_owners();
    let vm = |kind: &str| TypedRequest::new(kind, "a", serde_json::json!({"vcpus": 1}));
    let create = vm("ninelives:vm/create@1");
    let start = vm("ninelives:vm/start@1");
    // What admission keeps nothing of is the rule's to refuse.
    let unmade = start.clone().unless_changed_since(4);
    let unknown = one(apps_decide(&mut owners, 4, ALICE, &unmade));
    assert!(matches!(unknown.outcome, Outcome::Granted { .. }));
    assert!(owners.resources.is_empty());

    let made = one(apps_decide(&mut owners, 5, ALICE, &create));
    assert!(matches!(made.outcome, Outcome::Granted { .. }));
    let seen = start.unless_changed_since(5);
    assert!(
        String::from_utf8(seen.encode())
            .unwrap()
            .contains(r#""if":5"#)
    );
    let first = one(apps_decide(&mut owners, 6, ALICE, &seen));
    assert!(matches!(first.outcome, Outcome::Granted { .. }));
    let second = one(apps_decide(&mut owners, 7, ALICE, &seen));
    assert_eq!(rejected(&second), Reason::Refused);
    assert_eq!(word(&second), Some("changed_since"));
    assert_eq!(owners.resources["vm"]["a"].at, 6);

    // Someone who may not ask learns nothing of when it changed.
    let bobs = one(apps_decide(&mut owners, 8, "p:bob", &seen));
    assert_eq!(rejected(&bobs), Reason::NoGrant);
}

/// Workload `id`, reading `in`, with a name bound to call `target` (#457).
fn calling(id: &str, target: &str) -> Request {
    let mut spec = spec(id);
    spec.names = serde_json::from_value(serde_json::json!({
        "in": {"read": "in"},
        "desk": {"ask": {"kind": crate::calls::copies::KIND, "target": target}},
    }))
    .unwrap();
    Request::new(id, spec, 1000, 1)
}

#[test]
fn a_workload_calls_its_owners_other_workloads_and_shared_ones_only() {
    let mut owners = Owners::default();
    let decisions = in_order(
        &Policy::default(),
        &mut owners,
        &[
            (ALICE, &request("desk")),
            (ALICE, &calling("a", "desk")),
            (BOB, &calling("b", "desk")),
            (ALICE, &calling("c", "c")),
            (ALICE, &calling("d", "orders/")),
            (BOB, &calling("e", "ghost")),
        ],
    );
    assert!(decisions[1].accepted().is_some(), "{:?}", decisions[1]);
    // The projector checks the callee's recorded owner, as for an input.
    assert_eq!(decisions[1].owned_inputs, ["wl.desk.calls"]);
    for refused in &decisions[2..] {
        assert_eq!(rejected(refused), Reason::NotReader, "{refused:?}");
    }
    assert!(detail(&decisions[4]).contains("prefix"), "{decisions:?}");
    let policy = Policy {
        shared_inputs: &["wl.desk.calls"],
        ..Policy::default()
    };
    let mut owners = Owners::default();
    let decisions = in_order(
        &policy,
        &mut owners,
        &[(ALICE, &request("desk")), (BOB, &calling("b", "desk"))],
    );
    assert!(decisions[1].accepted().is_some(), "{:?}", decisions[1]);
    assert!(decisions[1].owned_inputs.is_empty());
}

#[test]
fn a_non_operator_may_call_a_prefix_it_owns_or_the_policy_shares() {
    // Alice owns orders-0 and orders-1; Alice may bind prefix "orders/",
    // and only her shards go in owned_inputs. Bob owns no orders-* shards, so
    // Bob is refused.
    let mut owners = Owners::default();
    let decisions = in_order(
        &Policy::default(),
        &mut owners,
        &[
            (ALICE, &request("orders-0")),
            (ALICE, &request("orders-1")),
            (BOB, &request("orders-2")),
            (ALICE, &calling("router-a", "orders/")),
            (BOB, &calling("router-b", "orders/")),
            (BOB, &calling("router-empty", "other/")),
        ],
    );
    assert!(decisions[3].accepted().is_some(), "{:?}", decisions[3]);
    assert_eq!(
        decisions[3].owned_inputs,
        ["wl.orders-0.calls", "wl.orders-1.calls"]
    );
    assert!(decisions[4].accepted().is_some(), "{:?}", decisions[4]);
    assert_eq!(decisions[4].owned_inputs, ["wl.orders-2.calls"]);
    assert_eq!(rejected(&decisions[5]), Reason::NotReader);
    assert!(detail(&decisions[5]).contains("prefix"), "{decisions:?}");

    // A policy listing `wl.orders-*.calls` as shared lets any principal bind
    // the prefix without owning a shard under it.
    let shared = Policy {
        shared_inputs: &["wl.orders-*.calls"],
        ..Policy::default()
    };
    let mut owners = Owners::default();
    let decisions = in_order(
        &shared,
        &mut owners,
        &[(BOB, &calling("caller", "orders/"))],
    );
    assert!(decisions[0].accepted().is_some(), "{:?}", decisions[0]);
    assert!(decisions[0].owned_inputs.is_empty());
}

/// A copier named by a role: a machine that joins again under a new
/// principal and is given the role copies once a copy from a copier
/// admission already takes says so, and not before.
#[test]
fn a_copier_named_by_a_role_outlives_its_machine() {
    use crate::revocations::Assignment;
    const NEW: &str = "p:core-1-again";
    let copiers = [COPIER.to_owned(), "role:t-admission".to_owned()];
    let with_new = |at: u64, assigned: bool| {
        let assignments = match assigned {
            true => vec![Assignment {
                user: NEW.to_owned(),
                role: "role:t-admission".to_owned(),
            }],
            false => Vec::new(),
        };
        let mut rules = Rules::of("t", "ns", &[], &assignments);
        rules.at = Some(at);
        rules
    };
    let mut owners = Owners::default();
    let put = |owners: &mut Owners, who: &str, rules: &Rules| {
        step(
            &typed_policy(),
            owners,
            1,
            0,
            Some(who),
            &rules.encode(),
            &copiers,
        )
    };
    // Before any copy says it holds the role, its copy is a request.
    let early = put(&mut owners, NEW, &with_new(1, true));
    assert_eq!(rejected(&early[0]), Reason::Unreadable);
    assert_eq!(put(&mut owners, COPIER, &with_new(2, true)), Vec::new());
    assert_eq!(put(&mut owners, NEW, &with_new(3, false)), Vec::new());
    assert_eq!(owners.rules, Some(with_new(3, false)));
    // That copy took the role away, so its next is a request again.
    let after = put(&mut owners, NEW, &with_new(4, true));
    assert_eq!(rejected(&after[0]), Reason::Unreadable);
    assert!(is_copier(&copiers, None, COPIER));
    assert!(!is_copier(&copiers, None, NEW));
}

/// With [`Policy::workload_grant`], asking for a workload needs that grant on
/// `<namespace>_<id>`, held as a type's grant is: Alice holds it on
/// `ns_web-.*` alone, nobody holds it before admission has a copy of the rules, and a workload
/// an app's item asks for needs it too. felixd's own policy asks for none.
#[test]
fn a_workload_needs_the_policys_grant_on_its_id() {
    use crate::revocations::Grant;
    let policy = Policy {
        types: APP_POLICY_TYPES,
        workload_grant: Some("workload.run"),
        ..Policy::default()
    };
    let grant = |who: &str, grant: &str, key: &str| Grant {
        subject: who.to_owned(),
        object: format!("stream:t/ns.sys/ask.{grant}={key}"),
        action: "stream.publish".to_owned(),
    };
    let rules = Rules::of(
        "t",
        "ns",
        &[
            grant(ALICE, "workload.run", "ns_web-.*"),
            grant(ALICE, "app.start", ".*"),
        ],
        &[],
    );
    let mut owners = Owners {
        rules: Some(rules),
        ..Owners::default()
    };
    let mut ask = |at: u64, who: &str, payload: Vec<u8>| {
        super::decide(&policy, &mut owners, at, 0, Some(who), &payload)
    };
    let web = one(ask(1, ALICE, request("web-1").encode()));
    assert!(web.accepted().is_some(), "{web:?}");
    for (at, who, id) in [(2, ALICE, "db"), (3, BOB, "web-2")] {
        let refused = one(ask(at, who, request(id).encode()));
        assert_eq!(rejected(&refused), Reason::NoGrant, "{who} {id}");
        assert!(
            detail(&refused).contains(&format!("ask.workload.run=ns_{id}")),
            "{refused:?}"
        );
    }
    let app = |id: &str| {
        let body = serde_json::json!({"items": [{"workload": request(id)}]});
        start("shop", body).encode()
    };
    let refused = ask(4, ALICE, app("db"));
    assert_eq!(rejected(&refused[0]), Reason::NoGrant, "{refused:?}");
    let granted = ask(5, ALICE, app("web-3"));
    assert!(granted[1].accepted().is_some(), "{granted:?}");

    // Before a copy of the rules, nobody holds it.
    let early = decide(&policy, 6, Some(ALICE), &request("web-4").encode());
    assert_eq!(rejected(&early), Reason::NoGrant);
    // Without it, the policy's other checks decide, as before.
    let plain = decide(&Policy::default(), 7, Some(BOB), &request("db").encode());
    assert!(plain.accepted().is_some());
}

/// Admission's rules in namespace `ns`, by which Alice may run anything in
/// `default` and Bob anything in `ns`.
fn one_admission() -> (Policy, Owners) {
    use crate::revocations::Grant;
    let grant = |who: &str, key: &str| Grant {
        subject: who.to_owned(),
        object: format!("stream:t/ns.sys/ask.workload.run={key}"),
        action: "stream.publish".to_owned(),
    };
    let policy = Policy {
        workload_grant: Some("workload.run"),
        namespaces: &["default"],
        unnamed: Some("default"),
        ..Policy::default()
    };
    let owners = Owners {
        rules: Some(Rules::of(
            "t",
            "ns",
            &[grant(ALICE, "default_.*"), grant(BOB, "ns_.*")],
            &[],
        )),
        ..Owners::default()
    };
    (policy, owners)
}

/// One admission decides for another namespace (NineLives' decision 0036): a
/// request that names none runs in `unnamed`, its decision says so, and its
/// owner is that namespace's, apart from a workload of the same id in
/// admission's own, which a request names by its namespace. A namespace the
/// policy doesn't list is refused, and felixd's own policy lists none.
#[test]
fn one_admission_decides_for_the_namespaces_its_policy_lists() {
    let (policy, mut owners) = one_admission();
    let mut ask = |at: u64, who: &str, request: Request| {
        one(super::decide(
            &policy,
            &mut owners,
            at,
            0,
            Some(who),
            &request.encode(),
        ))
    };
    let alices = ask(1, ALICE, request("shop"));
    assert!(alices.accepted().is_some(), "{alices:?}");
    assert_eq!(alices.namespace.as_deref(), Some("default"));
    let bobs = ask(2, BOB, request("shop").in_namespace("ns"));
    assert!(bobs.accepted().is_some(), "{bobs:?}");
    assert_eq!(bobs.namespace, None);
    // Each needs the grant where it runs.
    let crossed = ask(3, ALICE, request("other").in_namespace("ns"));
    assert_eq!(rejected(&crossed), Reason::NoGrant, "{crossed:?}");
    let elsewhere = ask(4, ALICE, request("x").in_namespace("plugin.net"));
    assert_eq!(rejected(&elsewhere), Reason::NotPermitted, "{elsewhere:?}");
    // A namespace whose name begins as another's is not reached by a grant on
    // some workloads of that one: nothing between the two is any character.
    let key = super::grant_key(None, Some("default-web-a"), "shop");
    assert!(
        !crate::rules::object_matches(&key, "default_web-.*"),
        "{key}"
    );
    let key = super::grant_key(None, Some("default"), "web-1");
    assert!(
        crate::rules::object_matches(&key, "default_web-.*"),
        "{key}"
    );
    // The two shops are two workloads, each with its own owner.
    assert_eq!(owners.owner_in(Some("default"), "shop"), Some(ALICE));
    assert_eq!(owners.owner_in(None, "shop"), Some(BOB));
    let mut stopped = spec("shop");
    stopped.state = WorkloadState::Stopped;
    let stop = Request::new("shop", stopped, 1000, 1);
    let by_bob = one(super::decide(
        &policy,
        &mut owners,
        5,
        0,
        Some(BOB),
        &stop.encode(),
    ));
    assert_eq!(rejected(&by_bob), Reason::NoGrant, "{by_bob:?}");

    let felixds = decide(
        &Policy::default(),
        6,
        Some(ALICE),
        &request("shop").in_namespace("default").encode(),
    );
    assert_eq!(rejected(&felixds), Reason::NotPermitted);
}

/// What a workload of another namespace reads is checked against that
/// namespace's workloads: Alice's in `default` may read her own there, not a
/// workload of the same id in admission's own namespace that is Bob's.
#[test]
fn a_workload_reads_its_own_namespaces_workloads() {
    let (policy, mut owners) = one_admission();
    let reading = |id: &str, input: &str| {
        let mut spec = spec(id);
        spec.inputs = vec![input.to_owned()];
        Request::new(id, spec, 1000, 1)
    };
    let decided = in_order(
        &policy,
        &mut owners,
        &[
            (ALICE, &request("orders")),
            (BOB, &request("ledger").in_namespace("ns")),
            (ALICE, &reading("totals", "wl.orders.out")),
            (ALICE, &reading("audit", "wl.ledger.out")),
        ],
    );
    assert!(decided[2].accepted().is_some(), "{:?}", decided[2]);
    assert_eq!(decided[2].owned_inputs, ["wl.orders.out"]);
    assert_eq!(rejected(&decided[3]), Reason::NotReader, "{:?}", decided[3]);
}

/// A request that names admission's own namespace runs there, known from
/// its `namespace` setting before any copy of the rules says so; without
/// either it is refused in words rather than run elsewhere, and one naming
/// no namespace still goes to `unnamed`.
#[test]
fn a_request_naming_admissions_own_namespace_runs_there() {
    let (mut policy, _) = one_admission();
    // No copy of the rules here, so no grant to check.
    policy.workload_grant = None;
    let ask = |home: Option<&str>, request: &Request| {
        let mut owners = Owners::default();
        one(super::decide_at(
            &policy,
            &mut owners,
            1,
            0,
            Some(ALICE),
            &request.encode(),
            home,
        ))
    };
    let own = ask(Some("ns"), &request("shop").in_namespace("ns"));
    assert_eq!(own.namespace, None, "{own:?}");
    let unsure = ask(None, &request("shop").in_namespace("ns"));
    assert_eq!(rejected(&unsure), Reason::NotPermitted, "{unsure:?}");
    assert!(detail(&unsure).contains("--set namespace="), "{unsure:?}");
    let listed = ask(Some("ns"), &request("shop").in_namespace("default"));
    assert_eq!(listed.namespace.as_deref(), Some("default"), "{listed:?}");
    let other = ask(Some("ns"), &request("shop").in_namespace("plugin.net"));
    assert_eq!(rejected(&other), Reason::NotPermitted, "{other:?}");
}

/// With `listed_inputs_only` on, as admission's own namespace needs it, a
/// stream that is no workload's in a namespace admission decides for is
/// read by whoever may read it there by the tenant's rules, and refused to
/// anyone else; in admission's own namespace the list alone still decides.
#[test]
fn a_listed_namespaces_own_streams_are_read_by_their_readers() {
    use crate::revocations::Grant;
    let (mut policy, mut owners) = one_admission();
    policy.listed_inputs_only = true;
    let mut rules = owners.rules.take().unwrap();
    rules.grants.push(Grant {
        subject: ALICE.to_owned(),
        object: "stream:t/default/inputs.orders".to_owned(),
        action: "stream.subscribe".to_owned(),
    });
    rules.grants.push(Grant {
        subject: BOB.to_owned(),
        object: "stream:t/ns/inputs.orders".to_owned(),
        action: "stream.subscribe".to_owned(),
    });
    owners.rules = Some(rules);
    let reading = |id: &str, input: &str| {
        let mut spec = spec(id);
        spec.inputs = vec![input.to_owned()];
        Request::new(id, spec, 1000, 1)
    };
    let decided = in_order(
        &policy,
        &mut owners,
        &[
            (ALICE, &reading("orders", "inputs.orders")),
            (ALICE, &reading("prices", "inputs.prices")),
            (BOB, &reading("ledger", "inputs.orders").in_namespace("ns")),
        ],
    );
    assert!(decided[0].accepted().is_some(), "{:?}", decided[0]);
    assert_eq!(decided[0].namespace.as_deref(), Some("default"));
    assert_eq!(rejected(&decided[1]), Reason::NotReader, "{:?}", decided[1]);
    assert!(
        detail(&decided[1]).contains("no stream.subscribe on it in default"),
        "{:?}",
        decided[1]
    );
    // Admission's own namespace: the policy's list alone, so Bob is refused
    // as before, though he may read the stream there.
    assert_eq!(rejected(&decided[2]), Reason::NotReader, "{:?}", decided[2]);
}

/// A decision for a workload in another namespace admits its spec only for
/// that namespace's node, and the spec needs the level that reads it, so a
/// node from before never runs it as its own.
#[test]
fn a_decision_admits_only_in_its_namespace() {
    let (policy, mut owners) = one_admission();
    let decided = one(super::decide(
        &policy,
        &mut owners,
        1,
        0,
        Some(ALICE),
        &request("shop").encode(),
    ));
    let spec = decided.accepted().unwrap().clone();
    assert!(spec.reads >= NAMESPACE_READS, "{}", spec.reads);
    let on_stream = output::encode_addressed(
        OutputHeader {
            input_offset: 1,
            index: 0,
        },
        1,
        Addressed {
            name: "out",
            key: Some(b"shop"),
            payload: &decided.encode(),
        },
    )
    .unwrap();
    assert!(admits_in(&on_stream, Some("default"), "shop", &spec).is_ok());
    assert!(admits(&on_stream, "shop", &spec).is_err());
    assert!(admits_in(&on_stream, Some("plugin.net"), "shop", &spec).is_err());
}

/// A principal holding the policy's operator grant on a workload, itself or
/// through a role, may change or stop it, and the owner stays. On another
/// workload, through an IdP group only, or under a policy that names no
/// such grant, it may not; and its own workloads read nothing more for it.
#[test]
fn the_operator_grant_makes_an_operator_of_the_workloads_it_is_on() {
    use crate::revocations::{Assignment, Grant};
    let grant = |subject: &str, on: &str| Grant {
        subject: subject.to_owned(),
        object: format!("stream:t/ns.sys/ask.workload.operate={on}"),
        action: "stream.publish".to_owned(),
    };
    let rules = Rules::of(
        "t",
        "ns",
        &[
            grant("role:operator", "ns_web-.*"),
            grant("p:erin", "ns_.*"),
            grant("group:admins", ".*"),
        ],
        &[Assignment {
            user: "p:carol".to_owned(),
            role: "role:operator".to_owned(),
        }],
    );
    let with = Policy {
        operator_grant: Some("workload.operate"),
        namespaces: &["default"],
        ..Policy::default()
    };
    let copiers = [COPIER.to_owned()];
    let mut owners = Owners::default();
    let mut offset = 0;
    let mut go = |policy: &Policy, owners: &mut Owners, who: &str, payload: &[u8]| {
        offset += 1;
        step(
            policy,
            owners,
            offset,
            offset * 1_000_000,
            Some(who),
            payload,
            &copiers,
        )
    };
    go(&with, &mut owners, COPIER, &rules.encode());
    for id in ["web-1", "db"] {
        assert!(
            go(&with, &mut owners, ALICE, &request(id).encode())[0]
                .accepted()
                .is_some()
        );
    }
    let stop = |id: &str| {
        let mut stop = request(id);
        stop.spec.state = WorkloadState::Stopped;
        stop.encode()
    };
    // Through the role, on the workloads the grant is on.
    let stopped = go(&with, &mut owners, "p:carol", &stop("web-1"));
    let spec = stopped[0].accepted().expect("carol operates web-1");
    assert_eq!(
        (spec.owner.as_deref(), &spec.state),
        (Some(ALICE), &WorkloadState::Stopped)
    );
    assert_eq!(owners.owner("web-1"), Some(ALICE));
    // Not on another.
    assert_eq!(
        rejected(&go(&with, &mut owners, "p:carol", &stop("db"))[0]),
        Reason::NotOwner
    );
    // Held directly, on everything.
    assert!(
        go(&with, &mut owners, "p:erin", &request("db").encode())[0]
            .accepted()
            .is_some()
    );
    assert_eq!(owners.owner("db"), Some(ALICE));
    // The grant names the namespace too: one on this namespace's workloads
    // reaches none of another's of the same id (0036).
    let there = go(
        &with,
        &mut owners,
        ALICE,
        &request("web-1").in_namespace("default").encode(),
    );
    assert!(there[0].accepted().is_some());
    let mut stop_there = request("web-1").in_namespace("default");
    stop_there.spec.state = WorkloadState::Stopped;
    assert_eq!(
        rejected(&go(&with, &mut owners, "p:erin", &stop_there.encode())[0]),
        Reason::NotOwner
    );
    // An IdP group's rule is not counted: who is in it can't be told here.
    assert_eq!(
        rejected(&go(&with, &mut owners, "p:dave", &stop("db"))[0]),
        Reason::NotOwner
    );
    // A policy that names no grant: the owner and the listed operators only.
    assert_eq!(
        rejected(&go(&Policy::default(), &mut owners, "p:erin", &stop("db"))[0]),
        Reason::NotOwner
    );
    // Its own workload reads another owner's output no more than before.
    assert_eq!(
        rejected(&go(&with, &mut owners, "p:erin", &reads("mine", "wl.db.out"))[0]),
        Reason::NotReader
    );
}

#[test]
fn a_stopped_workload_can_be_removed_and_keeps_its_owner() {
    let policy = Policy {
        operators: &["p:op"],
        ..Policy::default()
    };
    let mut owners = Owners::default();
    let decide = |owners: &mut Owners, offset: u64, who: &str, req: &Request| {
        one(super::decide(
            &policy,
            owners,
            offset,
            offset * 1_000_000,
            Some(who),
            &req.encode(),
        ))
    };
    let remove = |id: &str| {
        let mut req = request(id);
        req.spec.state = WorkloadState::Removed;
        req
    };
    let stop = |id: &str| {
        let mut req = request(id);
        req.spec.state = WorkloadState::Stopped;
        req
    };

    // Removing a workload that does not exist is refused and does not claim it.
    let missing = decide(&mut owners, 1, ALICE, &remove("ghost"));
    assert_eq!(rejected(&missing), Reason::InvalidSpec);
    assert!(detail(&missing).contains("does not exist"), "{missing:?}");
    assert_eq!(owners.owner("ghost"), None);

    // System/reserved workloads are still refused as reserved.
    let reserved = decide(&mut owners, 2, ALICE, &remove(names::ADMISSION));
    assert_eq!(rejected(&reserved), Reason::Reserved);

    // Create a running workload owned by Alice.
    assert!(
        decide(&mut owners, 3, ALICE, &request("w"))
            .accepted()
            .is_some()
    );
    assert_eq!(owners.state_in(None, "w"), Some(WorkloadState::Running));

    // A non-owner cannot remove it.
    assert_eq!(
        rejected(&decide(&mut owners, 4, "p:bob", &remove("w"))),
        Reason::NotOwner
    );

    // Removing a running workload is refused.
    let running = decide(&mut owners, 5, ALICE, &remove("w"));
    assert_eq!(rejected(&running), Reason::InvalidSpec);
    assert!(
        detail(&running).contains("stop workload w before removing it"),
        "{running:?}"
    );

    // Stop it, then check non-owner is still refused, then owner removes it.
    assert!(
        decide(&mut owners, 6, ALICE, &stop("w"))
            .accepted()
            .is_some()
    );
    assert_eq!(owners.state_in(None, "w"), Some(WorkloadState::Stopped));
    assert_eq!(
        rejected(&decide(&mut owners, 7, "p:bob", &remove("w"))),
        Reason::NotOwner
    );

    // Removal carrying existing upgrades/skips/change passes admission's check
    // (the projector checks them against the cached spec's history).
    let mut remove_with_history = remove("w");
    remove_with_history.spec.skips.insert(4);
    let removed = decide(&mut owners, 8, ALICE, &remove_with_history);
    let accepted = removed.accepted().expect("owner removes stopped workload");
    assert_eq!(accepted.state, WorkloadState::Removed);
    assert_eq!(accepted.owner.as_deref(), Some(ALICE));
    assert!(accepted.reads >= crate::spec::REMOVED_READS);
    assert_eq!(owners.owner("w"), Some(ALICE));
    assert_eq!(owners.state_in(None, "w"), Some(WorkloadState::Removed));
    assert!(!owners.inputs.contains_key("w"));

    // Removing an already-removed workload is refused.
    let again = decide(&mut owners, 9, ALICE, &remove("w"));
    assert_eq!(rejected(&again), Reason::InvalidSpec);
    assert!(detail(&again).contains("already removed"), "{again:?}");

    // Another user cannot hijack the removed workload's id.
    assert_eq!(
        rejected(&decide(&mut owners, 10, "p:bob", &request("w"))),
        Reason::NotOwner
    );

    // An operator can remove another owner's stopped workload while keeping its owner.
    assert!(
        decide(&mut owners, 11, ALICE, &request("w2"))
            .accepted()
            .is_some()
    );
    assert!(
        decide(&mut owners, 12, ALICE, &stop("w2"))
            .accepted()
            .is_some()
    );
    let by_op = decide(&mut owners, 13, "p:op", &remove("w2"));
    let accepted = by_op.accepted().expect("operator removes stopped workload");
    assert_eq!(accepted.state, WorkloadState::Removed);
    assert_eq!(accepted.owner.as_deref(), Some(ALICE));
    assert_eq!(owners.owner("w2"), Some(ALICE));
    assert_eq!(owners.state_in(None, "w2"), Some(WorkloadState::Removed));
}

#[test]
fn a_revoked_workload_can_be_removed_and_legacy_owners_still_block_running_remove() {
    let mut owners = Owners::default();
    at(&mut owners, 1, 10, COPIER, &tenant_rules(true).encode());
    assert!(
        at(&mut owners, 2, 10, ALICE, &reads("a-in", "in"))[0]
            .accepted()
            .is_some()
    );
    at(&mut owners, 3, 20, COPIER, &tenant_rules(false).encode());
    let stopped = at(
        &mut owners,
        4,
        20,
        COPIER,
        &revocation(7, ALICE, 20).encode(),
    );
    assert_eq!(stopped.len(), 1);
    assert_eq!(owners.state_in(None, "a-in"), Some(WorkloadState::Stopped));

    let mut remove = request("a-in");
    remove.spec.state = WorkloadState::Removed;
    let decided = at(&mut owners, 5, 25, ALICE, &remove.encode());
    assert_eq!(
        decided[0].accepted().map(|s| s.state),
        Some(WorkloadState::Removed)
    );

    // A snapshot from before `states` was tracked only has `workloads` + `inputs`
    // for running workloads; `state_of` falls back to `Running` so removal is refused.
    let mut legacy = Owners::default();
    legacy.workloads.insert("old".into(), ALICE.into());
    legacy.inputs.insert("old".into(), vec!["in".into()]);
    let mut remove_old = request("old");
    remove_old.spec.state = WorkloadState::Removed;
    let decided = one(super::decide(
        &Policy::default(),
        &mut legacy,
        1,
        1_000_000,
        Some(ALICE),
        &remove_old.encode(),
    ));
    assert_eq!(rejected(&decided), Reason::InvalidSpec);
    assert!(
        detail(&decided).contains("stop workload old before removing it"),
        "{decided:?}"
    );
}
