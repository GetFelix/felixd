use crate::assignments::{Followed, GroupPlacement, Placed};
use felixd_core::placement::{Authority, PlacementRecord, Reason};
use felixd_core::schedule::{HeldClaim, NodeFact};

use super::*;

fn record(epoch: u64, reason: Reason) -> Vec<u8> {
    PlacementRecord {
        epoch,
        authority: Authority::FirstClaim { reason },
    }
    .encode()
}

#[test]
fn two_records_for_one_epoch_read_as_the_newest() {
    // A lost acknowledgement and a retry leave both on the stream.
    let records = [
        record(3, Reason::Grace),
        record(3, Reason::Grace),
        record(2, Reason::Bound),
    ];
    let found = placed_by(records.iter().map(Vec::as_slice), 3);
    assert_eq!(
        found,
        PlacedBy::Recorded(Authority::FirstClaim {
            reason: Reason::Grace
        })
    );
}

#[test]
fn no_record_for_the_epoch_is_unknown() {
    let records = [record(2, Reason::Bound), b"nope".to_vec()];
    assert_eq!(
        placed_by(records.iter().map(Vec::as_slice), 3),
        PlacedBy::Unknown
    );
}

#[test]
fn a_record_from_a_newer_build_is_recorded_not_unknown() {
    let bytes = br#"{"format": 1, "value": {"epoch": 3, "placed": "first-claim", "reason": "some-future-reason"}}"#;
    assert_eq!(
        placed_by([bytes.as_slice()].into_iter(), 3),
        PlacedBy::Recorded(Authority::FirstClaim {
            reason: Reason::Other("some-future-reason".to_owned())
        })
    );
}

fn held(m: &str, node: Option<&str>) -> (String, Option<String>) {
    (m.to_owned(), node.map(str::to_owned))
}

#[test]
fn a_group_waits_when_nothing_is_held_and_is_together_when_all_are() {
    assert_eq!(
        group_status(&[held("x", None), held("y", None)], None),
        GroupStatus::Waiting
    );
    let all = [held("x", Some("a")), held("y", Some("b"))];
    let record = BTreeMap::from([("x".into(), "a".into()), ("y".into(), "b".into())]);
    assert_eq!(group_status(&all, Some(&record)), GroupStatus::Together);
}

#[test]
fn held_members_with_no_record_in_force_are_released_not_together() {
    let all = [held("x", Some("a")), held("y", Some("b"))];
    assert_eq!(group_status(&all, None), GroupStatus::Released);
}

#[test]
fn a_record_for_another_member_list_is_not_in_force() {
    let group = Group::new("g", ["x".to_owned(), "y".to_owned()]);
    let mut followed = Followed::default();
    followed.groups.insert(
        "g".to_owned(),
        GroupPlacement {
            members: BTreeMap::from([("x".into(), "a".into())]),
            offset: 1,
            epoch: 1,
        },
    );
    assert_eq!(followed.group_record(&group), None);
    followed
        .groups
        .get_mut("g")
        .unwrap()
        .members
        .insert("y".into(), "b".into());
    assert!(followed.group_record(&group).is_some());
}

#[test]
fn a_group_is_split_with_a_member_free_or_held_off_its_record() {
    let part = [held("x", Some("a")), held("y", None)];
    assert_eq!(group_status(&part, None), GroupStatus::Split);
    let all = [held("x", Some("a")), held("y", Some("c"))];
    let record = BTreeMap::from([("x".into(), "a".into()), ("y".into(), "b".into())]);
    assert_eq!(group_status(&all, Some(&record)), GroupStatus::Split);
}

#[test]
fn an_assignment_claim_is_behind_by_the_records_since() {
    let placed = |offset| Placed {
        node: "n".into(),
        offset,
        epoch: 1,
        returning: false,
    };
    let held = HeldAt::of(
        2,
        &PlacedBy::Recorded(Authority::Assigned {
            assignment: 10,
            scheduler_epoch: 1,
        }),
    );
    assert_eq!(
        held.assignment_lag(Some(&placed(10))),
        Some(AssignmentLag::Behind(0))
    );
    assert_eq!(
        held.assignment_lag(Some(&placed(25))),
        Some(AssignmentLag::Behind(15))
    );
    assert_eq!(held.assignment_lag(None), None);
    let ahead = HeldAt::of(
        2,
        &PlacedBy::Recorded(Authority::Assigned {
            assignment: 30,
            scheduler_epoch: 1,
        }),
    );
    assert_eq!(
        ahead.assignment_lag(Some(&placed(25))),
        Some(AssignmentLag::Ahead)
    );
    let mut newer = placed(40);
    newer.epoch = 2;
    assert_eq!(
        held.assignment_lag(Some(&newer)),
        Some(AssignmentLag::OtherEpoch)
    );
    let first = HeldAt::of(
        3,
        &PlacedBy::Recorded(Authority::FirstClaim {
            reason: Reason::Grace,
        }),
    );
    assert_eq!(first.assignment_lag(Some(&placed(25))), None);
    assert_eq!(HeldAt::of(4, &PlacedBy::Unknown).assignment, None);
}

#[test]
fn an_assignment_below_the_oldest_scheduler_record_is_trimmed() {
    let placed = Placed {
        node: "n".into(),
        offset: 25,
        epoch: 1,
        returning: false,
    };
    let held = HeldAt::of(
        2,
        &PlacedBy::Recorded(Authority::Assigned {
            assignment: 10,
            scheduler_epoch: 1,
        }),
    );
    assert!(!held.held_from(10).trimmed);
    assert_eq!(
        held.held_from(10).assignment_lag(Some(&placed)),
        Some(AssignmentLag::Behind(15))
    );
    let gone = held.held_from(11);
    assert!(gone.trimmed);
    assert_eq!(gone.assignment, Some(10));
    assert_eq!(
        gone.assignment_lag(Some(&placed)),
        Some(AssignmentLag::Trimmed)
    );
    // Trimmed says more than the epoch: the record cannot be read at all.
    let newer = Placed { epoch: 2, ..placed };
    assert_eq!(
        gone.assignment_lag(Some(&newer)),
        Some(AssignmentLag::Trimmed)
    );
    // No assignment in force, or a claim no assignment placed: no lag.
    assert_eq!(gone.assignment_lag(None), None);
    let first = HeldAt::of(
        3,
        &PlacedBy::Recorded(Authority::FirstClaim {
            reason: Reason::Grace,
        }),
    )
    .held_from(100);
    assert!(!first.trimmed);
}

fn landed(offset: u64, landed_micros: u64) -> Option<Landed> {
    Some(Landed {
        offset,
        landed_micros,
    })
}

fn fact_at(appended_micros: u64, assignments: Option<u64>) -> Reported {
    Reported {
        appended_micros,
        assignments,
        held_at: BTreeMap::new(),
    }
}

#[test]
fn a_node_reads_as_current_once_a_fact_says_it_read_past_its_newest_assignment() {
    // Even a fact appended right after the assignment counts when it says so.
    let fact = fact_at(5_000_001, Some(11));
    assert_eq!(
        reading(landed(10, 5_000_000), Some(&fact)),
        Reading::Current
    );
}

#[test]
fn a_node_lags_only_on_a_fact_appended_a_second_after_the_assignment_landed() {
    let at = landed(10, 5_000_000);
    let early = fact_at(5_000_000 + REPORT_AFTER_MICROS - 1, Some(10));
    assert_eq!(reading(at, Some(&early)), Reading::NotYetReported);
    let late = fact_at(5_000_000 + REPORT_AFTER_MICROS, Some(10));
    assert_eq!(reading(at, Some(&late)), Reading::Lagging);
    assert_eq!(reading(at, None), Reading::NotYetReported);
}

#[test]
fn a_fact_from_an_older_build_or_no_assignment_says_nothing_about_lag() {
    let old = fact_at(9_000_000, None);
    assert_eq!(reading(landed(10, 5_000_000), Some(&old)), Reading::Unknown);
    let fact = fact_at(9_000_000, Some(3));
    assert_eq!(reading(None, Some(&fact)), Reading::Unassigned);
}

#[test]
fn each_node_is_named_by_its_newest_assignment_in_the_table_or_a_group() {
    let mut followed = Followed::default();
    for (id, node, offset) in [("a", "n-1", 4), ("b", "n-1", 9), ("c", "n-2", 3)] {
        followed.table.insert(
            id.into(),
            Placed {
                node: node.into(),
                offset,
                epoch: 1,
                returning: false,
            },
        );
    }
    followed.groups.insert(
        "g".into(),
        GroupPlacement {
            members: [
                ("x".to_owned(), "n-2".to_owned()),
                ("y".to_owned(), "n-3".to_owned()),
            ]
            .into(),
            offset: 7,
            epoch: 1,
        },
    );
    let newest = newest_assignments(&followed);
    assert_eq!(
        newest,
        [
            ("n-1".to_owned(), 9),
            ("n-2".to_owned(), 7),
            ("n-3".to_owned(), 7)
        ]
        .into()
    );
}

fn node_fact(node: &str, assignments: Option<u64>, held_at: &[(&str, u64, u64)]) -> Vec<u8> {
    NodeFact {
        claims: Default::default(),
        resources: Default::default(),
        leaves: BTreeSet::new(),
        drained: Default::default(),
        machine: None,
        reads: None,
        labels: Default::default(),
        abi: None,
        serves: Default::default(),
        node: node.into(),
        every_ms: 30_000,
        max_workloads: 64,
        held: held_at.len(),
        holding: held_at.iter().map(|(id, _, _)| (*id).to_owned()).collect(),
        draining: false,
        blocked: false,
        relist: 0,
        assignments,
        held_at: held_at
            .iter()
            .map(|(id, spec, epoch)| {
                (
                    (*id).to_owned(),
                    HeldClaim {
                        spec: *spec,
                        epoch: *epoch,
                    },
                )
            })
            .collect(),
        returning: false,
    }
    .encode()
}

#[test]
fn the_newest_fact_of_each_wanted_node_is_kept() {
    let newest = node_fact("n-1", Some(20), &[("wl", 7, 3)]);
    let older = node_fact("n-1", Some(10), &[]);
    let other = node_fact("n-9", Some(1), &[]);
    let wanted: BTreeSet<String> = ["n-1".to_owned()].into();
    let mut found = HashMap::new();
    fold_facts(
        [
            (30, newest.as_slice()),
            (25, b"not a fact".as_slice()),
            (20, other.as_slice()),
            (10, older.as_slice()),
        ]
        .into_iter(),
        &wanted,
        &mut found,
    );
    assert_eq!(found.len(), 1);
    let n1 = &found["n-1"];
    assert_eq!((n1.appended_micros, n1.assignments), (30, Some(20)));
    // The holder's claim on `wl` names spec record 7 at epoch 3.
    assert_eq!(
        claim_spec(Some(&Lease::held("n-1", 3)), "wl", &found),
        Some(7)
    );
    // A claim at another epoch is not the lease's.
    assert_eq!(claim_spec(Some(&Lease::held("n-1", 4)), "wl", &found), None);
    assert_eq!(claim_spec(None, "wl", &found), None);
}

#[test]
fn live_holder_alarm_overrides_snapshot_and_falls_back_when_unheld() {
    let make_node = |id: &str, up: bool, alarms: BTreeMap<String, u64>| Node {
        id: id.to_owned(),
        up,
        info: Some(NodeInfo {
            version: "0.2.0".into(),
            max_workloads: 64,
            held: 1,
            draining: None,
            blocked: false,
            assignments: None,
            abi: None,
            serves: Default::default(),
            labels: Default::default(),
            reads: felixd_core::node::READS,
            resources: Default::default(),
            machine: None,
            claims: Default::default(),
            alarms,
        }),
        draining: false,
        mark: None,
        leases: 1,
        newest_assignment: None,
        reported: None,
    };
    let nodes = BTreeMap::from([
        (
            "n-1".to_owned(),
            make_node("n-1", true, BTreeMap::from([("wl".to_owned(), 200)])),
        ),
        (
            "n-down".to_owned(),
            make_node("n-down", false, BTreeMap::from([("wl".to_owned(), 300)])),
        ),
        (
            "n-old".to_owned(),
            make_node("n-old", true, BTreeMap::new()),
        ),
    ]);
    // Live alarm set since last snapshot (no snapshot alarm yet).
    assert_eq!(
        workload_alarm("wl", Some(&Lease::held("n-1", 2)), &nodes, None),
        Some(200)
    );
    // Live alarm updated since last snapshot overrides the older snapshot deadline.
    assert_eq!(
        workload_alarm("wl", Some(&Lease::held("n-1", 2)), &nodes, Some(100)),
        Some(200)
    );
    // Not live-held: falls back to snapshot alarm.
    assert_eq!(workload_alarm("wl", None, &nodes, Some(100)), Some(100));
    // Holder not up: falls back to snapshot alarm.
    assert_eq!(
        workload_alarm("wl", Some(&Lease::held("n-down", 2)), &nodes, Some(100)),
        Some(100)
    );
    // Holder reports no live alarm for this workload (older build or resuming):
    // falls back to snapshot alarm.
    assert_eq!(
        workload_alarm("wl", Some(&Lease::held("n-old", 2)), &nodes, Some(100)),
        Some(100)
    );
}
