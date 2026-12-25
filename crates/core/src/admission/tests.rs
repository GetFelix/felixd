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
    super::decide(policy, &mut Owners::default(), offset, publisher, payload)
}
use crate::output::{self, Addressed, OutputHeader};
use crate::spec::Limits;

fn spec(id: &str) -> WorkloadSpec {
    WorkloadSpec {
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

const BOB: &str = "p:bob";

/// Decides each of `requests`, by its requester, in order, as one admission
/// does, and returns the decisions.
fn in_order(policy: &Policy, owners: &mut Owners, requests: &[(&str, &Request)]) -> Vec<Decision> {
    requests
        .iter()
        .enumerate()
        .map(|(at, (requester, request))| {
            super::decide(
                policy,
                owners,
                at as u64,
                Some(requester),
                &request.encode(),
            )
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
        Outcome::Accepted { .. } => panic!("accepted {decision:?}"),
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
