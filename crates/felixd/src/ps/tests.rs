use std::collections::BTreeMap;

use felixd_agent::ps::{HeldAt, Landed, Node, PlacedBy, Position, Report, Reported, Workload};
use felixd_core::class::{ErrorClass, Failure};
use felixd_core::lease::Lease;
use felixd_core::node::{Claims, Drain, NodeInfo, Resources};
use felixd_core::placement::{Authority, Reason};
use felixd_core::status::{Degraded, Diverged, Parked, State};

use super::render;

fn workload(id: &str, state: State, holder: Option<Lease>) -> Workload {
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
        holder,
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

fn node(id: &str, up: bool, draining: bool, leases: usize) -> Node {
    Node {
        id: id.into(),
        up,
        info: up.then(|| NodeInfo {
            machine: None,
            resources: Default::default(),
            labels: Default::default(),
            abi: None,
            serves: Default::default(),
            reads: felixd_core::node::READS,
            version: "0.1.0".into(),
            max_workloads: 64,
            held: leases,
            draining: draining.then_some(1),
            blocked: false,
            assignments: None,
            claims: Default::default(),
            alarms: Default::default(),
        }),
        draining,
        mark: draining.then_some(Drain {
            nonce: 1,
            returning: false,
        }),
        leases,
        newest_assignment: None,
        reported: None,
    }
}

#[test]
fn every_input_and_the_merge_log_get_a_line() {
    let mut join = workload("join", State::Running, Some(Lease::held("node-2", 5)));
    join.holder_draining = true;
    join.outputs = 40;
    join.inputs = vec![
        Position {
            stream: "a".into(),
            next: 20,
            tail: 22,
        },
        Position {
            stream: "b".into(),
            next: 18,
            tail: 18,
        },
    ];
    join.steps = Some(Position {
        stream: "wl.join.merge".into(),
        next: 38,
        tail: 41,
    });
    let report = Report {
        workloads: vec![join],
        nodes: vec![node("node-2", true, true, 1)],
        scheduled: false,
        groups: Vec::new(),
    };
    let printed = render(&report);
    let lines: Vec<&str> = printed.lines().collect();
    assert_eq!(
        lines[1].split_whitespace().collect::<Vec<_>>(),
        [
            "join",
            "running",
            "node-2",
            "(draining)",
            "5",
            "40",
            "a",
            "20",
            "22",
            "2"
        ],
        "{printed}"
    );
    assert_eq!(
        lines[2].split_whitespace().collect::<Vec<_>>(),
        ["b", "18", "18", "0"]
    );
    assert_eq!(
        lines[3].split_whitespace().collect::<Vec<_>>(),
        ["wl.join.merge", "38", "41", "3"]
    );
    assert!(
        printed.contains("node-2  yes  1       64   -      -       0.1.0    yes"),
        "{printed}"
    );
}

#[test]
fn a_parked_or_failed_workload_says_why() {
    let parked = Parked {
        reason: "module missing".into(),
        detail: "not in modules".into(),
    };
    let failed = Failure {
        class: ErrorClass::Poison,
        detail: "trap".into(),
    };
    let report = Report {
        workloads: vec![
            workload("a", State::NeedsOperator(parked), None),
            workload("b", State::Failed(failed), None),
        ],
        nodes: vec![node("n", true, false, 0)],
        scheduled: false,
        groups: Vec::new(),
    };
    let printed = render(&report);
    assert!(
        printed.contains("a: needs operator: module missing (not in modules)"),
        "{printed}"
    );
    assert!(printed.contains("b: failed (poison): trap"), "{printed}");
    assert!(!printed.contains("no node is up"), "{printed}");
}

#[test]
fn a_degraded_workload_shows_its_class_and_detail() {
    let degraded = Degraded {
        class: "transient".into(),
        node: "node-2".into(),
        detail: "the input stream closed".into(),
    };
    let report = Report {
        workloads: vec![workload("a", State::Degraded(degraded), None)],
        nodes: vec![node("n", true, false, 0)],
        scheduled: false,
        groups: Vec::new(),
    };
    let printed = render(&report);
    let row = printed.lines().nth(1).expect("a workload row");
    let cells: Vec<&str> = row.split_whitespace().take(2).collect();
    assert_eq!(cells, ["a", "degraded"], "{printed}");
    assert!(
        printed.contains("a: degraded (transient) on node-2: the input stream closed"),
        "{printed}"
    );
    // The spec stays running, so nothing says that no node will take it.
    assert!(!printed.contains("no node is up"), "{printed}");
}

/// The output the README shows for a degraded workload.
#[test]
fn a_degraded_workload_prints_as_the_readme_shows() {
    let mut counter = workload(
        "counter",
        State::Degraded(Degraded {
            class: "transient".into(),
            node: "node-2".into(),
            detail: "the input stream closed".into(),
        }),
        None,
    );
    counter.last_epoch = Some(7);
    counter.outputs = 120;
    counter.inputs = vec![Position {
        stream: "in".into(),
        next: 120,
        tail: 140,
    }];
    let report = Report {
        workloads: vec![counter],
        nodes: vec![node("n", true, false, 0)],
        scheduled: false,
        groups: Vec::new(),
    };
    let printed = render(&report);
    let shown: Vec<&str> = printed.lines().take(3).collect();
    assert_eq!(
        shown,
        [
            "WORKLOAD  STATE     HOLDER  EPOCH  OUTPUTS  INPUT  NEXT  TAIL  LAG",
            "counter   degraded  -       (7)    120      in     120   140   20",
            "counter: degraded (transient) on node-2: the input stream closed",
        ]
    );
}

#[test]
fn waiting_with_every_node_draining_says_so() {
    let report = Report {
        workloads: vec![workload("a", State::Waiting, None)],
        nodes: vec![node("n", true, true, 0), node("gone", false, false, 0)],
        scheduled: false,
        groups: Vec::new(),
    };
    let printed = render(&report);
    assert!(
        printed.contains("no node is up and not draining"),
        "{printed}"
    );
}

#[test]
fn a_pinned_workload_says_whether_a_node_up_implements_its_abi() {
    let mut served = workload("served", State::Running, Some(Lease::held("n", 1)));
    served.abi = Some("felixd-1/wasmtime-50.0.0/x86_64".into());
    let mut stranded = workload("stranded", State::Waiting, None);
    stranded.abi = Some("felixd-1/wasmtime-50.0.0/aarch64".into());
    let mut n = node("n", true, false, 1);
    if let Some(info) = &mut n.info {
        info.abi = Some("felixd-1/wasmtime-50.0.0/x86_64".into());
    }
    let report = Report {
        workloads: vec![served, stranded, workload("free", State::Waiting, None)],
        nodes: vec![n],
        scheduled: false,
        groups: Vec::new(),
    };
    let printed = render(&report);
    assert!(
        printed.contains("served: pinned to determinism ABI felixd-1/wasmtime-50.0.0/x86_64\n"),
        "{printed}"
    );
    assert!(
        printed.contains(
            "stranded: pinned to determinism ABI felixd-1/wasmtime-50.0.0/aarch64, which no \
             node that is up implements\n"
        ),
        "{printed}"
    );
    assert!(!printed.contains("free: pinned"), "{printed}");
}

#[test]
fn a_workload_names_an_effect_kind_no_node_up_performs() {
    let now = "felixd:time/now@0.1.0".to_owned();
    let fetch = "felixd:http/fetch@0.1.0".to_owned();
    let mut served = workload("served", State::Running, Some(Lease::held("n", 1)));
    served.bound = [now.clone()].into();
    let mut stranded = workload("stranded", State::Waiting, None);
    stranded.bound = [now.clone(), fetch].into();
    let mut n = node("n", true, false, 1);
    if let Some(info) = &mut n.info {
        info.serves = [now.clone()].into();
    }
    // A node that is down counts for nothing, whatever it performed.
    let mut down = node("down", false, false, 0);
    down.info = Some(NodeInfo {
        claims: Default::default(),
        machine: None,
        serves: ["felixd:http/fetch@0.1.0".to_owned()].into(),
        reads: felixd_core::node::READS,
        ..n.info.clone().unwrap()
    });
    let report = Report {
        workloads: vec![served, stranded],
        nodes: vec![n, down],
        scheduled: false,
        groups: Vec::new(),
    };
    let printed = render(&report);
    assert!(
        printed.contains(
            "stranded: binds effect kind felixd:http/fetch@0.1.0, which no node that is up \
             performs\n"
        ),
        "{printed}"
    );
    assert!(!printed.contains("served: binds"), "{printed}");
}

#[test]
fn a_mark_the_node_has_not_acknowledged_is_pending_and_an_unreadable_entry_is_up() {
    let mut old = node("old", true, true, 1);
    // An acknowledgement left from an earlier mark.
    old.info.as_mut().unwrap().draining = Some(0x5eed);
    let mut newer = node("newer", true, false, 0);
    newer.info = None;
    let report = Report {
        workloads: vec![],
        nodes: vec![old, newer],
        scheduled: false,
        groups: Vec::new(),
    };
    let printed = render(&report);
    assert!(
        printed.contains("old    yes  1       64   -      -       0.1.0    pending"),
        "{printed}"
    );
    assert!(
        printed.contains("newer  yes  0       ?    -      -       ?        no"),
        "{printed}"
    );
    assert!(
        printed.contains("pending: the node has not said"),
        "{printed}"
    );
}

#[test]
fn with_a_scheduler_each_workload_shows_its_assignment() {
    let mut placed = workload("wl", State::Running, Some(Lease::held("n-2", 3)));
    placed.assigned = Some(felixd_agent::assignments::Placed {
        node: "n-2".into(),
        offset: 912,
        epoch: 4,
        returning: false,
    });
    placed.placed = Some(PlacedBy::Recorded(Authority::Assigned {
        assignment: 912,
        scheduler_epoch: 4,
    }));
    let mut first = workload("fc", State::Running, Some(Lease::held("n-2", 2)));
    first.placed = Some(PlacedBy::Recorded(Authority::FirstClaim {
        reason: Reason::Grace,
    }));
    let mut old = workload("old", State::Running, Some(Lease::held("n-2", 5)));
    old.placed = Some(PlacedBy::Unknown);
    let unplaced = workload("new", State::Waiting, None);
    let report = Report {
        workloads: vec![placed, first, old, unplaced],
        nodes: vec![node("n-2", true, false, 1)],
        scheduled: true,
        groups: Vec::new(),
    };
    let printed = render(&report);
    let lines: Vec<Vec<&str>> = printed
        .lines()
        .take(5)
        .map(|l| l.split_whitespace().collect())
        .collect();
    assert_eq!(
        lines[0][..6],
        ["WORKLOAD", "STATE", "HOLDER", "ASSIGNED", "PLACED", "EPOCH"]
    );
    assert_eq!(
        lines[1][..6],
        ["wl", "running", "n-2", "n-2@912", "assigned@912", "3"]
    );
    assert_eq!(
        lines[2][..6],
        ["fc", "running", "n-2", "-", "first-claim:grace", "2"]
    );
    assert_eq!(
        lines[3][..6],
        ["old", "running", "n-2", "-", "unknown", "5"]
    );
    assert_eq!(lines[4][..5], ["new", "waiting", "-", "-", "-"]);
}

const EXPECTED: &str = "7692c3ad3540bb803c020b3aee66cd8887123234ea0c6e7143c0add73ff431ed";
const ACTUAL: &str = "3fc4ccfe745870e2c0d99f71f30ff0656c8dedd41cc1d7d3d376b0dbe685e2f3";

fn diverged() -> Diverged {
    Diverged {
        node: "node-2".into(),
        epoch: 7,
        input_offset: 41,
        index: 0,
        snapshot: Some(30),
        contract: "0.2.0".into(),
        wasmtime: "50.0.0".into(),
        felixd: "0.1.0".into(),
        expected: Some(EXPECTED.into()),
        actual: Some(ACTUAL.into()),
        detail: "replayed output differs from the record at offset 52 of the output stream".into(),
    }
}

/// The output the README shows for a workload that failed on a divergence.
#[test]
fn a_failed_workload_prints_where_it_diverged_as_the_readme_shows() {
    let mut counter = workload(
        "counter",
        State::Failed(Failure {
            class: ErrorClass::Poison,
            detail: "replayed output differs from the record at offset 52 of the output stream"
                .into(),
        }),
        None,
    );
    counter.last_epoch = Some(7);
    counter.outputs = 54;
    counter.inputs = vec![Position {
        stream: "in".into(),
        next: 41,
        tail: 60,
    }];
    counter.divergence = Some(diverged());
    let report = Report {
        workloads: vec![counter],
        nodes: vec![node("n", true, false, 0)],
        scheduled: false,
        groups: Vec::new(),
    };
    let printed = render(&report);
    let shown: Vec<&str> = printed.lines().take(4).collect();
    assert_eq!(
        shown,
        [
            "WORKLOAD  STATE   HOLDER  EPOCH  OUTPUTS  INPUT  NEXT  TAIL  LAG",
            "counter   failed  -       (7)    54       in     41    60    19",
            "counter: failed (poison): replayed output differs from the record at offset 52 of the output stream",
            &format!(
                "counter: diverged at input 41 output 0 on node-2 at epoch 7: the stream holds sha256 {}, the replay produced sha256 {}, started from the snapshot of input 30, contract 0.2.0, wasmtime 50.0.0, felixd 0.1.0: replayed output differs from the record at offset 52 of the output stream",
                EXPECTED, ACTUAL
            ),
        ]
    );
}

#[test]
fn a_workload_with_no_divergence_prints_no_line_for_one() {
    let report = Report {
        workloads: vec![workload("a", State::Running, None)],
        nodes: vec![node("n", true, false, 0)],
        scheduled: false,
        groups: Vec::new(),
    };
    assert!(!render(&report).contains("diverged"));
}

#[test]
fn a_placement_from_a_newer_build_is_printed_plainly() {
    use felixd_agent::ps::PlacedBy;
    assert_eq!(
        super::placed_word(
            Some(&PlacedBy::Recorded(Authority::FirstClaim {
                reason: Reason::Other("some-future-reason".to_owned())
            })),
            true
        ),
        "first-claim:some-future-reason"
    );
    assert_eq!(
        super::placed_word(Some(&PlacedBy::Recorded(Authority::Unknown)), true),
        "newer-build"
    );
}

#[test]
fn a_scheduled_report_shows_where_each_claim_is_held_and_how_far_behind() {
    let mut behind = workload("wl", State::Running, Some(Lease::held("n-2", 3)));
    behind.assigned = Some(felixd_agent::assignments::Placed {
        node: "n-2".into(),
        offset: 920,
        epoch: 4,
        returning: false,
    });
    behind.held_at = Some(HeldAt {
        epoch: 3,
        assignment: Some(912),
        scheduler_epoch: Some(4),
        trimmed: false,
    });
    let mut first = workload("fc", State::Running, Some(Lease::held("n-2", 2)));
    first.held_at = Some(HeldAt {
        epoch: 2,
        assignment: None,
        scheduler_epoch: None,
        trimmed: false,
    });
    let mut ahead = workload("ah", State::Running, Some(Lease::held("n-2", 5)));
    ahead.assigned = Some(felixd_agent::assignments::Placed {
        node: "n-2".into(),
        offset: 25,
        epoch: 4,
        returning: false,
    });
    ahead.held_at = Some(HeldAt {
        epoch: 5,
        assignment: Some(30),
        scheduler_epoch: Some(4),
        trimmed: false,
    });
    let mut other = workload("oe", State::Running, Some(Lease::held("n-2", 6)));
    other.assigned = Some(felixd_agent::assignments::Placed {
        node: "n-2".into(),
        offset: 40,
        epoch: 5,
        returning: false,
    });
    other.held_at = Some(HeldAt {
        epoch: 6,
        assignment: Some(30),
        scheduler_epoch: Some(4),
        trimmed: false,
    });
    let unreadable = workload("un", State::Running, Some(Lease::held("n-2", 7)));
    let mut gone = workload("tr", State::Running, Some(Lease::held("n-2", 8)));
    gone.assigned = Some(felixd_agent::assignments::Placed {
        node: "n-2".into(),
        offset: 920,
        epoch: 4,
        returning: false,
    });
    gone.held_at = Some(HeldAt {
        epoch: 8,
        assignment: Some(12),
        scheduler_epoch: Some(4),
        trimmed: true,
    });
    let report = Report {
        workloads: vec![
            behind,
            first,
            workload("new", State::Waiting, None),
            ahead,
            other,
            unreadable,
            gone,
        ],
        nodes: vec![node("n-2", true, false, 2)],
        scheduled: true,
        groups: Vec::new(),
    };
    let printed = render(&report);
    let lines: Vec<Vec<&str>> = printed
        .lines()
        .take(8)
        .map(|l| l.split_whitespace().collect())
        .collect();
    assert_eq!(lines[0][lines[0].len() - 2..], ["HELD_AT", "ASSIGN_LAG"]);
    assert_eq!(lines[1][lines[1].len() - 2..], ["3@912", "8"]);
    assert_eq!(lines[2][lines[2].len() - 2..], ["2", "-"]);
    assert_eq!(lines[3][lines[3].len() - 2..], ["-", "-"]);
    assert_eq!(lines[4][lines[4].len() - 2..], ["5@30", "ahead"]);
    assert_eq!(lines[5][lines[5].len() - 2..], ["6@30", "epoch"]);
    // Held, but its placement record could not be read: `?`, not `-`.
    assert_eq!(lines[6][lines[6].len() - 2..], ["?", "-"]);
    assert!(lines[6].contains(&"?"));
    // Its assignment is gone from the scheduler's output: the offset is
    // still shown, the lag says why it cannot be checked.
    assert_eq!(lines[7][lines[7].len() - 2..], ["8@12", "trimmed"]);
    assert!(printed.contains("trimmed: the assignment the claim acted on is below"));
}

fn reported(appended_micros: u64, assignments: Option<u64>) -> Option<Reported> {
    Some(Reported {
        appended_micros,
        assignments,
        held_at: BTreeMap::new(),
    })
}

#[test]
fn a_scheduled_report_shows_whether_each_node_read_its_newest_assignment() {
    let landed = Some(Landed {
        offset: 912,
        landed_micros: 10_000_000,
    });
    let mut current = node("cur", true, false, 1);
    current.newest_assignment = landed;
    current.reported = reported(10_200_000, Some(913));
    let mut lagging = node("lag", true, false, 1);
    lagging.newest_assignment = landed;
    lagging.reported = reported(11_000_000, Some(912));
    let mut soon = node("soon", true, false, 1);
    soon.newest_assignment = landed;
    soon.reported = reported(10_900_000, Some(900));
    let mut older = node("old", true, false, 1);
    older.newest_assignment = landed;
    older.reported = reported(20_000_000, None);
    let mut idle = node("idle", true, false, 0);
    idle.reported = reported(20_000_000, Some(40));
    let report = Report {
        workloads: vec![],
        nodes: vec![current, lagging, soon, older, idle],
        scheduled: true,
        groups: Vec::new(),
    };
    let printed = render(&report);
    let rows: Vec<Vec<&str>> = printed
        .lines()
        .skip_while(|l| !l.starts_with("NODE"))
        .take(6)
        .map(|l| l.split_whitespace().collect())
        .collect();
    assert_eq!(
        rows[0][8..],
        ["ASSIGNMENT", "READ_TO", "READING"],
        "{printed}"
    );
    assert_eq!(rows[1][..1], ["cur"]);
    assert_eq!(rows[1][8..], ["912", "913", "current"]);
    assert_eq!(rows[2][8..], ["912", "912", "lagging"]);
    assert_eq!(rows[3][8..], ["912", "900", "not-yet-reported"]);
    assert_eq!(rows[4][8..], ["912", "?", "unknown"]);
    assert_eq!(rows[5][8..], ["-", "40", "-"]);
    assert!(
        printed.contains("lagging: a fact the node appended"),
        "{printed}"
    );
    assert!(printed.contains("not-yet-reported: no fact"), "{printed}");
}

#[test]
fn without_a_scheduler_the_nodes_table_has_no_assignment_columns() {
    let report = Report {
        workloads: vec![],
        nodes: vec![node("n", true, false, 0)],
        scheduled: false,
        groups: Vec::new(),
    };
    let printed = render(&report);
    assert!(!printed.contains("READING"), "{printed}");
    assert!(!printed.contains("not-yet-reported"), "{printed}");
}

#[test]
fn a_claim_on_an_older_spec_record_prints_as_a_stale_spec() {
    let mut stale = workload("wl", State::Running, Some(Lease::held("n-2", 3)));
    stale.spec_record = Some(12);
    stale.claim_spec = Some(7);
    let mut fresh = workload("ok", State::Running, Some(Lease::held("n-2", 4)));
    fresh.spec_record = Some(12);
    fresh.claim_spec = Some(12);
    let report = Report {
        workloads: vec![stale, fresh],
        nodes: vec![node("n-2", true, false, 2)],
        scheduled: false,
        groups: Vec::new(),
    };
    let printed = render(&report);
    assert!(
        printed.contains("wl: running a stale spec: the claim names spec record 7, 12 is in force"),
        "{printed}"
    );
    assert!(!printed.contains("ok: running a stale spec"), "{printed}");
}

#[test]
fn a_node_up_on_an_older_record_level_is_named() {
    let mut old = node("old", true, false, 0);
    old.info.as_mut().unwrap().reads = 0;
    // Down, it reads the spec only once it is back, so it is not named.
    let mut gone = node("gone", true, false, 0);
    gone.up = false;
    gone.info.as_mut().unwrap().reads = 0;
    // One level behind, only what the newest level added is named.
    let mut last = node("last", true, false, 0);
    last.info.as_mut().unwrap().reads = 2;
    // Levels 9 and 10 add no spec field, so a node at 10 misses only what
    // the levels above it add.
    let mut ten = node("ten", true, false, 0);
    ten.info.as_mut().unwrap().reads = 10;
    let report = Report {
        workloads: Vec::new(),
        nodes: vec![old, gone, last, ten, node("new", true, false, 0)],
        scheduled: false,
        groups: Vec::new(),
    };
    let printed = render(&report);
    assert!(
        printed.contains(&format!(
            "old: reads records up to level 0, below this build's {}: a spec with \
             a removed workload, a named output of another workload, a change at the next input, a start from another workload's state, answers, an alarm, names, settings, an archive tier, a view, an owner, an upgrade from the start, a provisional upgrade, an ABI switch, rendered snapshots, node labels, a group, an ABI pin, effect bindings or skipped inputs is \
             refused until it is upgraded\n",
            felixd_core::node::READS
        )),
        "{printed}"
    );
    assert!(
        printed.contains(&format!(
            "last: reads records up to level 2, below this build's {}: a spec with \
             a removed workload, a named output of another workload, a change at the next input, a start from another workload's state, answers, an alarm, names, settings, an archive tier, a view, an owner, an upgrade from the start, a provisional upgrade, an ABI \
             switch or rendered snapshots is refused until it is upgraded\n",
            felixd_core::node::READS
        )),
        "{printed}"
    );
    assert!(!printed.contains("gone: reads"), "{printed}");
    assert!(
        printed.contains(&format!(
            "ten: reads records up to level 10, below this build's {}: a spec with \
             a removed workload, a named output of another workload, a change at the next input, a start from another workload's state, answers, an alarm, names, settings or an archive tier is refused until it is upgraded\n",
            felixd_core::node::READS
        )),
        "{printed}"
    );
    assert!(!printed.contains("new: reads"), "{printed}");
}

#[test]
fn a_workload_placed_on_labels_says_whether_a_node_up_has_them() {
    let zone_a: felixd_core::labels::Labels = [("zone".to_owned(), "a".to_owned())].into();
    let zone_b: felixd_core::labels::Labels = [("zone".to_owned(), "b".to_owned())].into();
    let mut placed = workload("placed", State::Running, Some(Lease::held("n", 1)));
    placed.on = zone_a.clone();
    let mut stranded = workload("stranded", State::Waiting, None);
    stranded.on = zone_b.clone();
    let mut n = node("n", true, false, 1);
    n.info.as_mut().unwrap().labels = zone_a;
    // A node that is down counts for nothing, whatever its labels.
    let mut down = node("down", true, false, 0);
    down.up = false;
    down.info.as_mut().unwrap().labels = zone_b;
    let report = Report {
        workloads: vec![placed, stranded, workload("free", State::Waiting, None)],
        nodes: vec![n, down],
        scheduled: false,
        groups: Vec::new(),
    };
    let printed = render(&report);
    assert!(
        printed.contains("placed: placed on nodes labelled zone=a\n"),
        "{printed}"
    );
    assert!(
        printed
            .contains("stranded: placed on nodes labelled zone=b, which no node that is up has\n"),
        "{printed}"
    );
    assert!(!printed.contains("free: placed"), "{printed}");
}

#[test]
fn a_workload_with_an_owner_names_it() {
    let mut owned = workload("billing", State::Running, Some(Lease::held("n", 1)));
    owned.owner = Some("p:alice".to_owned());
    let report = Report {
        workloads: vec![owned, workload("plain", State::Waiting, None)],
        nodes: vec![node("n", true, false, 1)],
        scheduled: false,
        groups: Vec::new(),
    };
    let printed = render(&report);
    assert!(printed.contains("billing: owned by p:alice\n"), "{printed}");
    assert!(!printed.contains("plain: owned"), "{printed}");
}

#[test]
fn a_workload_that_waits_on_a_change_says_so() {
    let mut changing = workload("billing", State::Running, Some(Lease::held("n", 1)));
    changing.changing = true;
    let report = Report {
        workloads: vec![changing, workload("plain", State::Waiting, None)],
        nodes: vec![node("n", true, false, 1)],
        scheduled: false,
        groups: Vec::new(),
    };
    let printed = render(&report);
    assert!(
        printed.contains("billing: waits on a change at its next input"),
        "{printed}"
    );
    assert!(!printed.contains("plain: waits"), "{printed}");
}

#[test]
fn a_workload_the_operator_labelled_names_its_labels_apart_from_placement() {
    let mut billing = workload("billing", State::Running, Some(Lease::held("n", 1)));
    billing.labels = [
        ("team".to_owned(), "payments".to_owned()),
        ("tier".to_owned(), "gold".to_owned()),
    ]
    .into();
    let report = Report {
        workloads: vec![billing, workload("plain", State::Waiting, None)],
        nodes: vec![node("n", true, false, 1)],
        scheduled: false,
        groups: Vec::new(),
    };
    let printed = render(&report);
    assert!(
        printed.contains("billing: labelled team=payments, tier=gold\n"),
        "{printed}"
    );
    assert!(!printed.contains("billing: placed"), "{printed}");
    assert!(!printed.contains("plain: labelled"), "{printed}");
}

#[test]
fn a_workload_whose_spec_needs_a_level_no_node_up_reads_says_so() {
    let mut read = workload("read", State::Running, Some(Lease::held("n", 1)));
    read.reads = felixd_core::node::READS;
    let mut ahead = workload("ahead", State::Waiting, None);
    ahead.reads = felixd_core::node::READS + 1;
    // A node that is down counts for nothing, whatever it reads.
    let mut down = node("down", true, false, 0);
    down.up = false;
    down.info.as_mut().unwrap().reads = felixd_core::node::READS + 1;
    let report = Report {
        workloads: vec![read, ahead],
        nodes: vec![node("n", true, false, 1), down],
        scheduled: false,
        groups: Vec::new(),
    };
    let printed = render(&report);
    assert!(
        printed.contains(&format!(
            "ahead: its spec needs record level {}, which no node that is up reads\n",
            felixd_core::node::READS + 1
        )),
        "{printed}"
    );
    assert!(!printed.contains("read: its spec"), "{printed}");
}

#[test]
fn the_nodes_table_shows_what_each_node_found_it_has() {
    let mut big = node("big", true, false, 0);
    if let Some(info) = big.info.as_mut() {
        info.resources = Resources {
            cores: Some(16),
            memory_bytes: Some(16_314_748 * 1024),
            ..Resources::default()
        };
    }
    let mut small = node("small", true, false, 0);
    if let Some(info) = small.info.as_mut() {
        info.resources = Resources {
            cores: Some(2),
            memory_bytes: Some(512 << 20),
            ..Resources::default()
        };
    }
    let old = node("old", true, false, 0);
    let down = node("down", false, false, 0);
    let report = Report {
        workloads: vec![],
        nodes: vec![big, small, old, down],
        scheduled: false,
        groups: Vec::new(),
    };
    let printed = render(&report);
    let rows: Vec<Vec<&str>> = printed
        .lines()
        .skip_while(|l| !l.starts_with("NODE"))
        .take(5)
        .map(|l| l.split_whitespace().collect())
        .collect();
    assert_eq!(rows[0][4..6], ["CORES", "MEMORY"], "{printed}");
    assert_eq!(rows[1][4..6], ["16", "15.6GiB"], "{printed}");
    assert_eq!(rows[2][4..6], ["2", "512MiB"], "{printed}");
    assert_eq!(rows[3][4..6], ["-", "-"], "{printed}");
    assert_eq!(rows[4][4..6], ["-", "-"], "{printed}");
}

#[test]
fn a_workload_whose_memory_cap_no_node_up_has_room_for_says_so() {
    const MIB: u64 = 1 << 20;
    let mut big = workload("big", State::Waiting, None);
    big.max_memory = Some(512 * MIB);
    let mut small = workload("small", State::Waiting, None);
    small.max_memory = Some(64 * MIB);
    let mut a = node("node-a", true, false, 0);
    if let Some(info) = &mut a.info {
        info.resources.memory_bytes = Some(256 * MIB);
    }
    let gone = node("node-gone", false, false, 0);
    let report = Report {
        workloads: vec![big, small],
        nodes: vec![a, gone],
        scheduled: false,
        groups: Vec::new(),
    };
    let printed = render(&report);
    assert!(
        printed.contains("big: caps its memory at 512MiB, more than any node that is up may use\n"),
        "{printed}"
    );
    assert!(!printed.contains("small: caps"), "{printed}");

    // A node from before resources says no memory, and the scheduler limits
    // it by count alone, so the cap fits there.
    let mut old = node("node-old", true, false, 0);
    if let Some(info) = &mut old.info {
        info.resources = Resources::default();
    }
    let mut report = report;
    report.nodes.push(old);
    assert!(!render(&report).contains("big: caps"));
}

#[test]
fn nodes_up_on_one_machine_are_named_as_one_failure_domain() {
    let on = |id: &str, up: bool, machine: Option<&str>| {
        let mut n = node(id, up, false, 0);
        n.up = up;
        n.info = Some(NodeInfo {
            claims: Default::default(),
            machine: machine.map(str::to_owned),
            ..node(id, true, false, 0).info.unwrap()
        });
        n
    };
    let report = Report {
        workloads: Vec::new(),
        nodes: vec![
            on("node-a", true, Some("m1")),
            on("node-b", true, Some("m2")),
            on("node-c", true, Some("m1")),
            on("node-d", false, Some("m2")),
            on("node-e", true, None),
        ],
        scheduled: false,
        groups: Vec::new(),
    };
    let printed = render(&report);
    assert!(
        printed.contains("node-a, node-c run on one machine, so they are one failure domain\n"),
        "{printed}"
    );
    // A node that is down, or says no machine, shares none.
    assert_eq!(
        printed.matches("one failure domain").count(),
        1,
        "{printed}"
    );
}

#[test]
fn a_node_that_claims_system_workloads_only_says_so_and_a_user_workload_with_no_other_does_too() {
    let core = || {
        let mut core = node("core", true, false, 1);
        core.info.as_mut().unwrap().claims = Claims::System;
        core
    };
    let report = Report {
        workloads: vec![
            workload("admission", State::Running, Some(Lease::held("core", 1))),
            workload("w", State::Waiting, None),
        ],
        nodes: vec![core()],
        scheduled: false,
        groups: Vec::new(),
    };
    let printed = render(&report);
    assert!(printed.contains("\ncore (system) "), "{printed}");
    assert!(
        printed.contains(
            "w: a user workload, and every node that is up claims system workloads only\n"
        ),
        "{printed}"
    );
    assert!(!printed.contains("admission: a user workload"), "{printed}");
    // A node that claims all, up beside it, takes it.
    let report = Report {
        nodes: vec![core(), node("n", true, false, 0)],
        ..report
    };
    let printed = render(&report);
    assert!(!printed.contains("w: a user workload"), "{printed}");
    assert!(printed.contains("\nn "), "{printed}");
}

#[test]
fn a_node_that_claims_what_is_placed_on_its_labels_says_so_and_a_workload_it_leaves_does_too() {
    let mut kept = node("kept", true, false, 1);
    let info = kept.info.as_mut().unwrap();
    info.claims = Claims::Labelled;
    info.labels
        .insert("trust".to_owned(), "tenant-a".to_owned());
    let mut placed = workload("a1", State::Running, Some(Lease::held("kept", 1)));
    placed.on.insert("trust".to_owned(), "tenant-a".to_owned());
    let report = Report {
        workloads: vec![placed, workload("w", State::Waiting, None)],
        nodes: vec![kept],
        scheduled: false,
        groups: Vec::new(),
    };
    let printed = render(&report);
    assert!(printed.contains("\nkept (labelled) "), "{printed}");
    assert!(
        printed.contains(
            "w: every node that is up claims system workloads only or only workloads placed on all its labels\n"
        ),
        "{printed}"
    );
    assert!(!printed.contains("a1: every node"), "{printed}");
}

#[test]
fn a_workload_with_a_pending_alarm_shows_its_deadline_in_text_and_json() {
    let mut armed = workload("timer", State::Running, Some(Lease::held("n-1", 2)));
    armed.alarm = Some(1_793_307_720_000_000); // 2026-10-29T21:02:00Z
    let quiet = workload("plain", State::Running, Some(Lease::held("n-1", 1)));
    let report = Report {
        workloads: vec![armed, quiet],
        nodes: vec![node("n-1", true, false, 2)],
        scheduled: false,
        groups: Vec::new(),
    };

    let printed = render(&report);
    assert!(
        printed.contains("timer: alarm due at 2026-10-29T21:02:00Z\n"),
        "{printed}"
    );
    assert!(!printed.contains("plain: alarm"), "{printed}");

    let parsed: serde_json::Value = serde_json::from_str(&super::json(&report)).unwrap();
    let workloads = parsed["workloads"].as_array().unwrap();
    assert_eq!(workloads.len(), 2);
    assert_eq!(workloads[0]["id"], "timer");
    assert_eq!(workloads[0]["alarm_due_micros"], 1_793_307_720_000_000u64);
    assert_eq!(workloads[0]["alarm_due"], "2026-10-29T21:02:00Z");
    assert_eq!(workloads[1]["id"], "plain");
    assert!(workloads[1].get("alarm_due_micros").is_none());
    assert!(workloads[1].get("alarm_due").is_none());
}
