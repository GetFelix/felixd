use std::collections::BTreeMap;

use felixd_agent::ps::{Node, Position, Report, Workload};
use felixd_core::class::{ErrorClass, Failure};
use felixd_core::node::NodeInfo;
use felixd_core::status::{Degraded, State};

use super::{stages, troubled, worse};

fn workload(id: &str, state: State) -> Workload {
    Workload {
        names: Default::default(),
        owner: None,
        changing: false,
        on: Default::default(),
        labels: Default::default(),
        reads: 0,
        max_memory: None,
        id: id.into(),
        state: Some(state),
        holder: None,
        holder_draining: false,
        assigned: None,
        placed: None,
        held_at: None,
        spec_record: None,
        abi: None,
        bound: Default::default(),
        claim_spec: None,
        outputs: 0,
        last_epoch: None,
        divergence: None,
        inputs: vec![Position {
            stream: "in".into(),
            next: 0,
            tail: 0,
        }],
        steps: None,
        alarm: None,
        unread: None,
    }
}

fn node(id: &str, machine: Option<&str>) -> Node {
    Node {
        id: id.into(),
        up: true,
        info: Some(NodeInfo {
            claims: Default::default(),
            machine: machine.map(Into::into),
            resources: Default::default(),
            labels: Default::default(),
            abi: None,
            serves: Default::default(),
            reads: felixd_core::node::READS,
            version: "0.1.0".into(),
            max_workloads: 64,
            held: 0,
            draining: None,
            blocked: false,
            assignments: None,
            alarms: Default::default(),
        }),
        draining: false,
        mark: None,
        leases: 0,
        newest_assignment: None,
        reported: None,
    }
}

fn report(workloads: Vec<Workload>, nodes: Vec<Node>) -> Report {
    Report {
        workloads,
        nodes,
        scheduled: false,
        groups: Vec::new(),
    }
}

fn names(ids: &[&str]) -> Vec<String> {
    ids.iter().map(|&id| id.to_owned()).collect()
}

#[test]
fn nodes_of_one_machine_drain_together_in_the_order_named() {
    let report = report(
        Vec::new(),
        vec![
            node("a1", Some("m-a")),
            node("b1", Some("m-b")),
            node("a2", Some("m-a")),
            node("old", None),
        ],
    );
    let named = names(&["b1", "a1", "gone", "a2", "old", "b1"]);
    assert_eq!(
        stages(&named, &report),
        [
            names(&["b1"]),
            names(&["a1", "a2"]),
            names(&["gone"]),
            names(&["old"]),
        ]
    );
}

#[test]
fn a_stage_is_worse_when_a_workload_newly_fails_or_degrades() {
    let degraded = || {
        State::Degraded(Degraded {
            class: "transient".into(),
            node: "n".into(),
            detail: "the input stream closed".into(),
        })
    };
    let failed = || {
        State::Failed(Failure {
            class: ErrorClass::Poison,
            detail: "a trap".into(),
        })
    };
    let before = troubled(&report(
        vec![
            workload("ok", State::Running),
            workload("was", degraded()),
            workload("moving", State::Waiting),
        ],
        Vec::new(),
    ));
    assert_eq!(before, BTreeMap::from([("was".to_owned(), "degraded")]));
    // Still degraded, and one only waiting for its next holder: no worse.
    let same = troubled(&report(
        vec![
            workload("ok", State::Running),
            workload("was", degraded()),
            workload("moving", State::Waiting),
        ],
        Vec::new(),
    ));
    assert!(worse(&before, &same).is_empty());
    let after = troubled(&report(
        vec![
            workload("ok", failed()),
            workload("was", failed()),
            workload("moving", State::Running),
        ],
        Vec::new(),
    ));
    assert_eq!(worse(&before, &after), ["ok is failed", "was is failed"]);
}
