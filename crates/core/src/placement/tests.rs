use super::*;

const POLICY: FirstClaimWins = FirstClaimWins {
    max_workloads: 2,
    max_delay: Duration::from_millis(800),
};

const SCHEDULED: Scheduled = Scheduled {
    fallback: POLICY,
    bound: Duration::from_secs(10),
    grace: Duration::from_secs(2),
    group_bound: Duration::from_secs(180),
};

const THIS_NODE: AssignedTo = AssignedTo::ThisNode {
    assignment: 912,
    scheduler_epoch: 3,
};

fn first(millis: u64, reason: Reason) -> Turn {
    Turn::Claim(
        Duration::from_millis(millis),
        Authority::FirstClaim { reason },
    )
}

fn assigned(to: AssignedTo, waited_secs: u64) -> Assigned {
    Assigned {
        scheduler: true,
        to,
        waited: Duration::from_secs(waited_secs),
        group: None,
    }
}

#[test]
fn a_claim_waits_a_share_of_the_delay() {
    let turn = |random| POLICY.turn("w", &Assigned::NONE, random);
    assert_eq!(turn(0.0), first(0, Reason::NoScheduler));
    assert_eq!(turn(0.5), first(400, Reason::NoScheduler));
}

#[test]
fn a_full_node_leaves_the_workload_to_others() {
    assert!(POLICY.has_room(1));
    assert!(!POLICY.has_room(2));
    assert!(!SCHEDULED.has_room(2));
}

#[test]
fn first_claim_wins_ignores_assignments() {
    let elsewhere = assigned(
        AssignedTo::Elsewhere {
            assignee: Assignee::Coming,
        },
        0,
    );
    assert_eq!(
        POLICY.turn("w", &elsewhere, 0.5),
        first(400, Reason::NoScheduler)
    );
}

#[test]
fn the_assignee_claims_at_once() {
    assert_eq!(
        SCHEDULED.turn("w", &assigned(THIS_NODE, 0), 0.9),
        Turn::Claim(
            Duration::ZERO,
            Authority::Assigned {
                assignment: 912,
                scheduler_epoch: 3
            }
        )
    );
}

#[test]
fn others_wait_for_the_assignee_up_to_the_bound() {
    let up = AssignedTo::Elsewhere {
        assignee: Assignee::Coming,
    };
    assert_eq!(
        SCHEDULED.turn("w", &assigned(up, 3), 0.5),
        Turn::Defer(Duration::from_secs(7))
    );
    assert_eq!(
        SCHEDULED.turn("w", &assigned(up, 10), 0.5),
        first(400, Reason::Bound)
    );
}

#[test]
fn an_assignment_not_yet_made_is_waited_for_only_the_grace() {
    let pending = AssignedTo::Nobody { decided: false };
    let mut waited = assigned(pending, 0);
    waited.waited = Duration::from_millis(500);
    assert_eq!(
        SCHEDULED.turn("w", &waited, 0.5),
        Turn::Defer(Duration::from_millis(1500))
    );
    assert_eq!(
        SCHEDULED.turn("w", &assigned(pending, 2), 0.5),
        first(400, Reason::Grace)
    );
}

#[test]
fn a_workload_the_scheduler_left_unassigned_is_first_claim_wins_at_once() {
    let decided = AssignedTo::Nobody { decided: true };
    assert_eq!(
        SCHEDULED.turn("w", &assigned(decided, 0), 0.5),
        first(400, Reason::Unassigned)
    );
}

#[test]
fn an_assignee_that_cannot_take_it_falls_back_at_once() {
    let down = assigned(
        AssignedTo::Elsewhere {
            assignee: Assignee::Unavailable,
        },
        0,
    );
    assert_eq!(
        SCHEDULED.turn("w", &down, 0.5),
        first(400, Reason::AssigneeUnavailable)
    );
}

#[test]
fn without_a_scheduler_it_is_first_claim_wins() {
    let mut nobody = assigned(AssignedTo::Nobody { decided: false }, 0);
    nobody.scheduler = false;
    assert_eq!(
        SCHEDULED.turn("w", &nobody, 0.5),
        first(400, Reason::NoScheduler)
    );
}

#[test]
fn the_scheduler_is_placed_by_first_claim_wins() {
    let elsewhere = assigned(
        AssignedTo::Elsewhere {
            assignee: Assignee::Coming,
        },
        0,
    );
    assert_eq!(
        SCHEDULED.turn(names::SCHEDULER, &elsewhere, 0.5),
        first(400, Reason::Scheduler)
    );
}

#[test]
fn an_assignee_whose_entry_cannot_be_read_is_recorded_as_unreadable() {
    let unread = assigned(
        AssignedTo::Elsewhere {
            assignee: Assignee::Unreadable,
        },
        0,
    );
    assert_eq!(
        SCHEDULED.turn("w", &unread, 0.5),
        first(400, Reason::Unreadable)
    );
}

#[test]
fn the_scheduler_reason_comes_before_no_scheduler() {
    assert_eq!(
        SCHEDULED.turn(names::SCHEDULER, &Assigned::NONE, 0.5),
        first(400, Reason::Scheduler)
    );
}

#[test]
fn a_placement_record_round_trips_in_the_documented_shape() {
    let assigned = PlacementRecord {
        epoch: 7,
        authority: Authority::Assigned {
            assignment: 912,
            scheduler_epoch: 3,
        },
    };
    let bytes = assigned.encode();
    assert_eq!(
        serde_json::from_slice::<serde_json::Value>(&bytes).unwrap(),
        serde_json::json!({"format": 1, "value": {
            "epoch": 7, "placed": "assigned", "assignment": 912, "scheduler_epoch": 3
        }})
    );
    assert_eq!(PlacementRecord::decode(&bytes).unwrap(), assigned);

    let first = PlacementRecord {
        epoch: 8,
        authority: Authority::FirstClaim {
            reason: Reason::AssigneeUnavailable,
        },
    };
    let bytes = first.encode();
    assert_eq!(
        serde_json::from_slice::<serde_json::Value>(&bytes).unwrap(),
        serde_json::json!({"format": 1, "value": {
            "epoch": 8, "placed": "first-claim", "reason": "assignee-unavailable"
        }})
    );
    assert_eq!(PlacementRecord::decode(&bytes).unwrap(), first);
}

#[test]
fn a_placement_record_of_another_format_is_refused() {
    let bytes =
        br#"{"format": 2, "value": {"epoch": 1, "placed": "first-claim", "reason": "grace"}}"#;
    assert!(PlacementRecord::decode(bytes).is_err());
}

#[test]
fn a_reason_from_a_newer_build_decodes_and_is_kept() {
    let bytes =
        br#"{"format": 1, "value": {"epoch": 4, "placed": "first-claim", "reason": "some-future-reason"}}"#;
    let record = PlacementRecord::decode(bytes).unwrap();
    assert_eq!(record.epoch, 4);
    assert_eq!(
        record.authority,
        Authority::FirstClaim {
            reason: Reason::Other("some-future-reason".to_owned())
        }
    );
    let again = PlacementRecord::decode(&record.encode()).unwrap();
    assert_eq!(again, record);
}

#[test]
fn an_authority_from_a_newer_build_decodes_as_unknown() {
    let bytes = br#"{"format": 1, "value": {"epoch": 4, "placed": "group", "members": ["a"]}}"#;
    let record = PlacementRecord::decode(bytes).unwrap();
    assert_eq!(record.epoch, 4);
    assert_eq!(record.authority, Authority::Unknown);
}

#[test]
fn reason_names_match_the_record() {
    for reason in [
        Reason::Scheduler,
        Reason::NoScheduler,
        Reason::Unreadable,
        Reason::Unassigned,
        Reason::AssigneeUnavailable,
        Reason::Grace,
        Reason::Bound,
    ] {
        assert_eq!(
            serde_json::to_value(&reason).unwrap(),
            serde_json::json!(reason.name())
        );
    }
}

fn grouped(placed: GroupPlaced, held_secs: u64) -> Assigned {
    Assigned {
        group: Some(GroupHold {
            placed,
            held: Duration::from_secs(held_secs),
        }),
        ..assigned(AssignedTo::Nobody { decided: true }, 0)
    }
}

const GROUP_HERE: GroupPlaced = GroupPlaced::ThisNode {
    assignment: 40,
    scheduler_epoch: 5,
};

#[test]
fn a_member_placed_here_claims_at_once_whatever_the_scheduler_does() {
    let claim = Turn::Claim(
        Duration::ZERO,
        Authority::Assigned {
            assignment: 40,
            scheduler_epoch: 5,
        },
    );
    assert_eq!(SCHEDULED.turn("w", &grouped(GROUP_HERE, 0), 0.9), claim);
    // No healthy scheduler: the record still places it.
    let mut none = grouped(GROUP_HERE, 0);
    none.scheduler = false;
    assert_eq!(SCHEDULED.turn("w", &none, 0.9), claim);
}

#[test]
fn a_member_placed_elsewhere_or_not_yet_waits_the_group_bound_then_claims_split() {
    for placed in [GroupPlaced::Elsewhere, GroupPlaced::Unplaced] {
        assert_eq!(
            SCHEDULED.turn("w", &grouped(placed, 60), 0.5),
            Turn::Defer(Duration::from_secs(120))
        );
        assert_eq!(
            SCHEDULED.turn("w", &grouped(placed, 180), 0.5),
            first(400, Reason::GroupBound)
        );
    }
}

#[test]
fn a_group_does_not_hold_the_scheduler_workload() {
    let mut a = grouped(GroupPlaced::Unplaced, 0);
    a.scheduler = true;
    assert_eq!(
        SCHEDULED.turn(names::SCHEDULER, &a, 0.5),
        first(400, Reason::Scheduler)
    );
}

fn placed_at(epoch: u64) -> Vec<u8> {
    PlacementRecord {
        epoch,
        authority: Authority::FirstClaim {
            reason: Reason::NoScheduler,
        },
    }
    .encode()
}

#[test]
fn placed_is_trimmed_to_the_first_record_of_a_kept_epoch() {
    let records = [(3, placed_at(4)), (5, placed_at(6)), (6, placed_at(7))];
    let read = || records.iter().map(|(o, r)| (*o, &r[..]));
    assert_eq!(placed_floor(read(), 4, 9), 3, "nothing is older");
    assert_eq!(placed_floor(read(), 6, 9), 5);
    assert_eq!(placed_floor(read(), 7, 9), 6, "the claim's own epoch stays");
    assert_eq!(placed_floor(read(), 8, 9), 9, "every record is older");
    assert_eq!(placed_floor([], 8, 9), 9, "nothing read");
}

#[test]
fn placed_keeps_an_older_record_after_a_kept_one_and_an_unknown_one() {
    // A retried append landed epoch 5's record after epoch 6's.
    let late = [(1, placed_at(4)), (2, placed_at(6)), (3, placed_at(5))];
    let read = late.iter().map(|(o, r)| (*o, &r[..]));
    assert_eq!(placed_floor(read, 6, 4), 2);
    let newer = codec::encode_json(PLACEMENT_FORMAT + 1, &1u64);
    let unknown = [(1, placed_at(4)), (2, newer), (3, placed_at(4))];
    let read = unknown.iter().map(|(o, r)| (*o, &r[..]));
    assert_eq!(placed_floor(read, 6, 4), 2);
}
