//! Admission at the size it promises, under the fuel `felixd init` gives it:
//! a step that runs out of fuel is poison, and admission is then down for
//! everyone at that input. No broker: the module runs in the runtime as a
//! node runs it.

use felixd_core::admission::{MAX_ITEM_INPUTS, MAX_ITEMS, Request, TypedRequest};
use felixd_core::guest_settings::GuestSettings;
use felixd_core::names;
use felixd_core::revocations::{ALL, Assignment, Grant, Revocation};
use felixd_core::rules::Rules;
use felixd_core::spec::{Limits, WorkloadSpec, WorkloadState};
use felixd_core::workload::Stepped;
use felixd_runtime::{Input, Runtime, Workload};

const COPIER: &str = "p:copier";
const FUEL: u64 = felixd_core::admission::FUEL_PER_CALL;
const WORKLOADS: usize = 1_000;
const RULES: usize = 5_000;
const GROUPS: usize = 200;
/// What one record of a copy or a revocation holds at most, as the copier
/// splits them.
const RECORD_BYTES: usize = felixd_core::rules::PART_BYTES;

fn spec(id: &str, input: &str) -> WorkloadSpec {
    WorkloadSpec {
        reads_output: Default::default(),
        change: None,
        start_from: None,
        names: Default::default(),
        settings: Default::default(),
        owner: None,
        on: Default::default(),
        labels: Default::default(),
        render: false,
        module: "ab".repeat(32),
        inputs: vec![input.to_owned()],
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

/// The tenant's rules: each of the workloads' owners reads its own stream
/// through a role, and the rest are other people's grants.
fn grants(owner_reads: bool) -> (Vec<Grant>, Vec<Assignment>) {
    let mut grants = Vec::new();
    let mut assignments = Vec::new();
    for i in 0..WORKLOADS {
        assignments.push(Assignment {
            user: format!("p:owner-{i}"),
            role: format!("role:reader-{i}"),
        });
        if owner_reads || i % 2 == 0 {
            grants.push(Grant {
                subject: format!("role:reader-{i}"),
                object: format!("stream:t/ns/in-{i}"),
                action: "stream.subscribe".to_owned(),
            });
        }
    }
    // A group's rule may reach anyone, so each is asked about every owner.
    for i in 0..GROUPS {
        grants.push(Grant {
            subject: format!("group:team-{i}"),
            object: format!("stream:t/ns/team-{i}-.*"),
            action: "stream.subscribe".to_owned(),
        });
    }
    while grants.len() < RULES {
        let n = grants.len();
        grants.push(Grant {
            subject: format!("p:someone-{n}"),
            object: format!("stream:t/ns/other-{n}"),
            action: "stream.subscribe".to_owned(),
        });
    }
    (grants, assignments)
}

struct Admission {
    workload: Workload,
    offset: u64,
    /// The most fuel any step took.
    most: u64,
}

impl Admission {
    fn new(module: &str) -> Admission {
        let settings: GuestSettings =
            serde_json::from_value(serde_json::json!({ "copiers": COPIER })).unwrap();
        let workload = Runtime::new()
            .unwrap()
            .load_with(
                &felixd_testkit::workload(module),
                Limits {
                    fuel_per_call: FUEL,
                    ..Limits::default()
                },
                &settings.into(),
            )
            .unwrap();
        Admission {
            workload,
            offset: 0,
            most: 0,
        }
    }

    fn step(&mut self, who: &str, payload: &[u8]) -> Stepped {
        self.offset += 1;
        let stepped = self
            .workload
            .step(Input {
                stream: names::INTAKE,
                incarnation: 0,
                offset: self.offset,
                step_offset: self.offset,
                timestamp_micros: 1_000_000 * 100,
                key: None,
                payload,
                publisher: Some(who),
                response: None,
                asker: None,
            })
            .unwrap_or_else(|e| panic!("step {}: {e}", self.offset));
        self.most = self.most.max(self.workload.step_fuel());
        stepped
    }
}

fn outputs(stepped: Stepped) -> usize {
    match stepped {
        Stepped::Outputs(outputs) => outputs.len(),
        Stepped::Rejected { code, detail } => panic!("rejected {code}: {detail}"),
    }
}

#[test]
fn a_revocation_of_everyone_rechecks_a_thousand_workloads_within_a_step() {
    let mut admission = Admission::new("admission");
    let (all, assignments) = grants(true);
    let mut copy = Rules::of("t", "ns", &all, &assignments);
    copy.at = Some(1);
    let parts = copy.split(RECORD_BYTES);
    for part in &parts {
        assert_eq!(outputs(admission.step(COPIER, &part.encode())), 0);
    }
    eprintln!(
        "{} parts, most fuel for the copy: {}",
        parts.len(),
        admission.most
    );
    for i in 0..WORKLOADS {
        let request = Request::new(
            &format!("wl-{i}"),
            spec(&format!("wl-{i}"), &format!("in-{i}")),
            1000,
            1,
        );
        assert_eq!(
            outputs(admission.step(&format!("p:owner-{i}"), &request.encode())),
            1
        );
    }
    eprintln!("most fuel before the revocation: {}", admission.most);
    // Half the owners lose their stream, and Felix revokes everybody.
    let (fewer, assignments) = grants(false);
    let revocation = Revocation::of(7, ALL, 200, &fewer, &assignments);
    let mut stopped = 0;
    let before = admission.most;
    admission.most = 0;
    for part in revocation.split(RECORD_BYTES) {
        stopped += outputs(admission.step(COPIER, &part.encode()));
    }
    eprintln!("most fuel for the revocation: {}", admission.most);
    admission.most = admission.most.max(before);
    assert_eq!(stopped, WORKLOADS / 2);
    // And the state still snapshots within its own allowance.
    let chunks = admission.workload.snapshot().unwrap();
    assert!(!chunks.is_empty());
    eprintln!("most fuel in one step: {} of {FUEL}", admission.most);
    assert!(
        admission.most < FUEL / 2,
        "a step took {} of {FUEL}: too close to the limit",
        admission.most
    );
}

/// The largest typed request, one with as many workloads as it may have, in
/// a tenant of a thousand of them.
#[test]
fn a_request_with_the_most_items_is_decided_within_a_step() {
    const WHO: &str = "p:maker";
    let mut admission = Admission::new("admission-types");
    let (mut all, assignments) = grants(true);
    all.push(Grant {
        subject: WHO.to_owned(),
        object: "stream:t/ns.sys/ask.thing.make=.*".to_owned(),
        action: "stream.publish".to_owned(),
    });
    let reads = MAX_ITEM_INPUTS / MAX_ITEMS;
    all.extend((0..reads).map(|i| Grant {
        subject: WHO.to_owned(),
        object: format!("stream:t/ns/in{i}-.*"),
        action: "stream.subscribe".to_owned(),
    }));
    let mut copy = Rules::of("t", "ns", &all, &assignments);
    copy.at = Some(1);
    for part in copy.split(RECORD_BYTES) {
        admission.step(COPIER, &part.encode());
    }
    let request = |id: &str| Request::new(id, spec(id, "in"), 1000, 1);
    for i in 0..WORKLOADS {
        let request = request(&format!("wl-{i}"));
        admission.step(&format!("p:owner-{i}"), &request.encode());
    }
    let bundle = |key: &str, last: &str| {
        let ids = (1..MAX_ITEMS).map(|i| format!("{key}-{i}"));
        let workloads: Vec<_> = ids
            .chain([last.to_owned()])
            .map(|id| {
                let mut request = request(&id);
                request.spec.inputs = (0..reads).map(|i| format!("in{i}-{id}")).collect();
                serde_json::to_value(request).unwrap()
            })
            .collect();
        let body = serde_json::json!({"workloads": workloads});
        TypedRequest::new("test:bundle/make@1", key, body).encode()
    };
    admission.most = 0;
    // The last is someone else's, so all the others are undone.
    assert_eq!(outputs(admission.step(WHO, &bundle("bad", "wl-7"))), 1);
    assert_eq!(
        outputs(admission.step(WHO, &bundle("good", "good-0"))),
        MAX_ITEMS + 1
    );
    eprintln!("most fuel for the items: {} of {FUEL}", admission.most);
    assert!(admission.most < FUEL / 4, "{} of {FUEL}", admission.most);

    // Once everybody was revoked, each item is held against the rules too.
    let revocation = Revocation::of(7, ALL, 200, &all, &assignments);
    for part in revocation.split(RECORD_BYTES) {
        admission.step(COPIER, &part.encode());
    }
    admission.most = 0;
    assert_eq!(
        outputs(admission.step(WHO, &bundle("late", "late-0"))),
        MAX_ITEMS + 1
    );
    // The last reads what its requester may not, so all are undone and each
    // still becomes its requester's.
    let refused = String::from_utf8(bundle("shut", "shut-0")).unwrap();
    let refused = refused.replace("in0-shut-0", "nobodys-shut-0");
    assert_eq!(outputs(admission.step(WHO, refused.as_bytes())), 1);
    eprintln!(
        "most fuel for the items of someone revoked: {} of {FUEL}",
        admission.most
    );
    assert!(admission.most < FUEL / 4, "{} of {FUEL}", admission.most);
}
