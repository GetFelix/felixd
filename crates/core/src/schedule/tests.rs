use super::*;
use crate::spec::{Group, Limits, WorkloadSpec};

const SECOND: u64 = 1_000_000;

fn spec_record(id: &str, state: WorkloadState) -> Vec<u8> {
    grouped_record(id, state, None)
}

fn grouped_record(id: &str, state: WorkloadState, group: Option<Group>) -> Vec<u8> {
    pinned_record(id, state, group, None)
}

fn pinned_record(
    id: &str,
    state: WorkloadState,
    group: Option<Group>,
    abi: Option<&str>,
) -> Vec<u8> {
    bound_record(id, state, group, abi, &[])
}

fn bound_record(
    id: &str,
    state: WorkloadState,
    group: Option<Group>,
    abi: Option<&str>,
    kinds: &[&str],
) -> Vec<u8> {
    let effects = crate::spec::Effects {
        kinds: kinds.iter().map(|k| (*k).to_owned()).collect(),
        ..Default::default()
    };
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
        group,
        limits: Limits::default(),
        failure: None,
        effects,
        skips: Default::default(),
        reads: 0,
        abi: abi.map(str::to_owned),
        record: None,
        view: None,
        answers: None,
    };
    SpecRecord::new(id, spec).encode()
}

fn fact(node: &str) -> NodeFact {
    NodeFact {
        resources: Default::default(),
        leaves: BTreeSet::new(),
        drained: Default::default(),
        machine: None,
        reads: None,
        labels: Default::default(),
        abi: None,
        node: node.into(),
        every_ms: 2000,
        max_workloads: 2,
        held: 0,
        holding: BTreeSet::new(),
        draining: false,
        blocked: false,
        relist: 0,
        assignments: None,
        held_at: BTreeMap::new(),
        returning: false,
        serves: BTreeSet::new(),
        claims: Claims::All,
    }
}

fn holding(node: &str, ids: &[&str]) -> NodeFact {
    NodeFact {
        held: ids.len(),
        holding: ids.iter().map(|id| id.to_string()).collect(),
        ..fact(node)
    }
}

/// A scheduler fed by one sys.specs and one sys.facts offset counter.
struct Feed {
    s: Scheduler,
    specs: u64,
    facts: u64,
}

impl Feed {
    /// A scheduler that has heard from `nodes` at time 0, with its first
    /// table out of the way.
    fn hearing(nodes: &[&str]) -> Feed {
        let mut feed = Feed {
            s: Scheduler::default(),
            specs: 0,
            facts: 0,
        };
        for (i, node) in nodes.iter().enumerate() {
            let out = feed.fact(0, fact(node));
            if i > 0 {
                assert_eq!(out, vec![]);
            }
        }
        feed
    }

    fn fact(&mut self, at: u64, fact: NodeFact) -> Vec<Record> {
        self.facts += 1;
        self.s
            .step(names::FACTS, self.facts - 1, at, &fact.encode())
            .unwrap()
    }

    /// Steps `fact` every two seconds from `from` through `to`, so facts keep
    /// flowing and silence counts toward forgetting.
    fn flow(&mut self, from: u64, to: u64, fact: NodeFact) -> Vec<Record> {
        (from..=to)
            .step_by(2 * SECOND as usize)
            .flat_map(|at| self.fact(at, fact.clone()))
            .collect()
    }

    fn spec(&mut self, at: u64, id: &str, state: WorkloadState) -> Vec<Record> {
        self.specs += 1;
        self.s
            .step(names::SPECS, self.specs - 1, at, &spec_record(id, state))
            .unwrap()
    }

    fn run_in(&mut self, at: u64, id: &str, group: &Group) -> Vec<Record> {
        self.specs += 1;
        let record = grouped_record(id, WorkloadState::Running, Some(group.clone()));
        self.s
            .step(names::SPECS, self.specs - 1, at, &record)
            .unwrap()
    }

    fn pin(&mut self, at: u64, id: &str, group: Option<&Group>, abi: Option<&str>) -> Vec<Record> {
        self.specs += 1;
        let record = pinned_record(id, WorkloadState::Running, group.cloned(), abi);
        self.s
            .step(names::SPECS, self.specs - 1, at, &record)
            .unwrap()
    }

    /// Runs `id` pinned to `abi`, switching to `to` at input 10.
    fn switch(&mut self, at: u64, id: &str, abi: &str, to: &str) -> Vec<Record> {
        self.specs += 1;
        let mut record =
            SpecRecord::decode(&pinned_record(id, WorkloadState::Running, None, Some(abi)))
                .unwrap();
        record.spec.upgrades = vec![crate::spec::Upgrade {
            names: None,
            settings: None,
            at: 10,
            module: record.spec.module.clone(),
            abi: Some(to.to_owned()),
            provisional: false,
            from_start: false,
        }];
        self.s
            .step(names::SPECS, self.specs - 1, at, &record.encode())
            .unwrap()
    }

    fn bind(&mut self, at: u64, id: &str, group: Option<&Group>, kinds: &[&str]) -> Vec<Record> {
        self.specs += 1;
        let record = bound_record(id, WorkloadState::Running, group.cloned(), None, kinds);
        self.s
            .step(names::SPECS, self.specs - 1, at, &record)
            .unwrap()
    }

    fn group(&self, name: &str, members: &[(&str, &str)]) -> Record {
        Record {
            specs: self.specs,
            change: Change::Group {
                group: name.into(),
                members: members
                    .iter()
                    .map(|(m, n)| (m.to_string(), n.to_string()))
                    .collect(),
            },
        }
    }

    fn run(&mut self, at: u64, id: &str) -> Vec<Record> {
        self.spec(at, id, WorkloadState::Running)
    }

    fn assign(&self, workload: &str, node: Option<&str>) -> Record {
        Record {
            specs: self.specs,
            change: Change::Assign {
                workload: workload.into(),
                node: node.map(str::to_owned),
            },
        }
    }

    fn progress(&self) -> Record {
        Record {
            specs: self.specs,
            change: Change::Progress,
        }
    }
}

#[test]
fn the_first_step_writes_a_table() {
    let mut s = Scheduler::default();
    assert_eq!(
        s.step(names::FACTS, 0, 0, &fact("a").encode()),
        Ok(vec![Record {
            specs: 0,
            change: Change::Table {
                groups: BTreeMap::new(),
                assignments: BTreeMap::new(),
                returning: Default::default(),
            }
        }])
    );
}

#[test]
fn a_new_workload_goes_to_the_least_loaded_node() {
    let mut f = Feed::hearing(&["b", "a"]);
    let out = f.run(1, "w1");
    assert_eq!(out, vec![f.assign("w1", Some("a"))]);
    let out = f.run(2, "w2");
    assert_eq!(out, vec![f.assign("w2", Some("b"))]);
    let out = f.run(3, "w3");
    assert_eq!(out, vec![f.assign("w3", Some("a"))]);
    let out = f.run(4, "w4");
    assert_eq!(out, vec![f.assign("w4", Some("b"))]);
    // Both are full at two each. The spec record still says how far the
    // scheduler has read.
    let out = f.run(5, "w5");
    assert_eq!(out, vec![f.progress()]);
    assert_eq!(out[0].specs, 5);
    let out = f.run(6, "w2");
    assert_eq!(out, vec![f.progress()]);
    // A stop makes room, and the waiting workload gets it.
    let out = f.spec(7, "w1", WorkloadState::Stopped);
    assert_eq!(out, vec![f.assign("w1", None), f.assign("w5", Some("a"))]);
}

#[test]
fn what_a_node_holds_by_first_claim_counts_against_its_room() {
    let mut f = Feed::hearing(&["a", "b"]);
    f.fact(1, holding("a", &["x", "y"]));
    let out = f.run(2, "w1");
    assert_eq!(out, vec![f.assign("w1", Some("b"))]);
    // b holds w1, its own assignment, and z: full, with w1 counted once.
    f.fact(3, holding("b", &["w1", "z"]));
    let out = f.run(4, "w2");
    assert_eq!(out, vec![f.progress()]);
    assert!(!f.s.assignments().contains_key("w2"));
    // a lets one go and w2 gets the room.
    let out = f.fact(5, holding("a", &["x"]));
    assert_eq!(out, vec![f.assign("w2", Some("a"))]);
}

#[test]
fn a_node_over_its_room_loses_what_it_does_not_hold() {
    let mut f = Feed::hearing(&["a", "b"]);
    f.run(1, "w1");
    f.run(2, "w2");
    f.run(3, "w3");
    assert_eq!(f.s.assignments()["w1"], "a");
    assert_eq!(f.s.assignments()["w3"], "a");
    // a took another by first claim wins: w3 no longer fits, and b has room
    // for it.
    let out = f.fact(4, holding("a", &["x", "w1"]));
    assert_eq!(out, vec![f.assign("w3", Some("b"))]);
    // b fills up too: w3 has nowhere to go and is unassigned.
    let out = f.fact(5, holding("b", &["w2", "y"]));
    assert_eq!(out, vec![f.assign("w3", None)]);
    assert!(!f.s.assignments().contains_key("w3"));
}

#[test]
fn the_scheduler_never_assigns_itself() {
    let mut f = Feed::hearing(&["a"]);
    let out = f.run(1, names::SCHEDULER);
    assert_eq!(out, vec![f.progress()]);
    assert!(f.s.assignments().is_empty());
}

#[test]
fn a_silent_node_loses_its_workloads_by_fact_time() {
    let mut f = Feed::hearing(&["a", "b"]);
    f.run(1, "w");
    assert_eq!(f.s.assignments()["w"], "a");
    // A spec record from a broker whose clock is far ahead does not make
    // anyone silent: silence is measured on sys.facts alone.
    let out = f.run(60 * SECOND, "other");
    assert_eq!(out, vec![f.assign("other", Some("b"))]);
    // b keeps writing; a has been silent for three of its 2 s intervals.
    assert_eq!(f.fact(6 * SECOND, fact("b")), vec![]);
    let out = f.fact(6 * SECOND + 1, fact("b"));
    assert_eq!(out, vec![f.assign("w", Some("b"))]);
    // a coming back takes nothing off b.
    assert_eq!(f.fact(7 * SECOND, fact("a")), vec![]);
    assert_eq!(f.s.assignments()["w"], "b");
}

#[test]
fn a_draining_or_blocked_node_loses_its_workloads_at_once() {
    let mut f = Feed::hearing(&["a", "b", "c"]);
    f.run(1, "w");
    let draining = NodeFact {
        draining: true,
        ..fact("a")
    };
    assert_eq!(f.fact(2, draining), vec![f.assign("w", Some("b"))]);
    let blocked = NodeFact {
        blocked: true,
        ..fact("b")
    };
    assert_eq!(f.fact(3, blocked), vec![f.assign("w", Some("c"))]);
    // Undraining takes nothing back.
    assert_eq!(f.fact(4, fact("a")), vec![]);
}

#[test]
fn with_nowhere_to_go_an_assignment_stays() {
    let mut f = Feed::hearing(&["a"]);
    f.run(1, "w");
    let draining = NodeFact {
        draining: true,
        ..fact("a")
    };
    assert_eq!(f.fact(2, draining), vec![]);
    assert_eq!(f.s.assignments()["w"], "a");
    assert_eq!(f.fact(3, fact("c")), vec![f.assign("w", Some("c"))]);
}

#[test]
fn a_long_silent_node_is_forgotten() {
    let mut f = Feed::hearing(&["a", "b"]);
    let forget = 2 * FORGET_INTERVALS * SECOND;
    for at in (0..forget).step_by(2 * SECOND as usize) {
        f.fact(at, fact("b"));
    }
    f.fact(forget, fact("b"));
    assert!(f.s.knows("a"));
    f.fact(forget + 1, fact("b"));
    assert!(!f.s.knows("a"));
    assert!(f.s.knows("b"));
}

#[test]
fn a_gap_with_no_facts_does_not_count_toward_forgetting() {
    // No fact lands from anyone for longer than the forget window, as while
    // no scheduler is wanted. The first fact after it must not forget a
    // live node that has not written yet (#251).
    let mut f = Feed::hearing(&["a", "b"]);
    let forget = 2 * FORGET_INTERVALS * SECOND;
    let back = 3 * forget;
    f.fact(back, fact("b"));
    assert!(f.s.knows("a"));
    assert!(!f.s.takers().contains_key("a"), "silent after the gap");
    // The gap counts as its silent window. Facts flowing again for the rest
    // of the forget window do forget it.
    let rest = forget - 2 * SILENT_INTERVALS * SECOND;
    for at in (back..back + rest).step_by(2 * SECOND as usize) {
        f.fact(at, fact("b"));
    }
    assert!(f.s.knows("a"));
    f.fact(back + rest, fact("b"));
    assert!(!f.s.knows("a"));
}

#[test]
fn a_node_with_a_long_interval_does_not_turn_the_gap_pause_off() {
    // "slow" writes every 100x longer, so the gap is inside its silent
    // window but past the forget window of the others (#251).
    let mut f = Feed::hearing(&["a", "b"]);
    let slow = NodeFact {
        every_ms: 200_000,
        ..fact("slow")
    };
    f.fact(0, slow);
    let back = 3 * FORGET_INTERVALS * 2 * SECOND;
    f.fact(back, fact("b"));
    assert!(f.s.knows("a"));
    assert!(f.s.knows("slow"));
}

#[test]
fn the_whole_table_is_written_again_by_input_time() {
    let mut f = Feed::hearing(&["a"]);
    f.run(1, "w");
    assert_eq!(f.fact(TABLE_EVERY_MICROS - 1, fact("a")), vec![]);
    assert_eq!(
        f.fact(TABLE_EVERY_MICROS, fact("a")),
        vec![Record {
            specs: 1,
            change: Change::Table {
                groups: BTreeMap::new(),
                assignments: BTreeMap::from([("w".into(), "a".into())]),
                returning: Default::default(),
            }
        }]
    );
}

#[test]
fn bad_inputs_are_refused() {
    let mut s = Scheduler::default();
    assert!(matches!(
        s.step(names::SPECS, 0, 0, b"nope"),
        Err(Refused::Spec(_))
    ));
    assert!(matches!(
        s.step(names::FACTS, 0, 0, b"nope"),
        Err(Refused::Fact(_))
    ));
    assert_eq!(
        s.step("other", 0, 0, &fact("a").encode()),
        Err(Refused::Stream("other".into()))
    );
}

#[test]
fn the_same_inputs_give_the_same_outputs_and_state() {
    let run = || {
        let mut f = Feed::hearing(&["a", "b"]);
        let mut out = f.run(2, "w1");
        out.extend(f.run(3, "w2"));
        out.extend(f.fact(
            4,
            NodeFact {
                draining: true,
                ..fact("a")
            },
        ));
        out.extend(f.fact(9 * SECOND, fact("c")));
        out.extend(f.spec(9 * SECOND, "w1", WorkloadState::Stopped));
        (out, f.s)
    };
    let (first, state) = run();
    assert_eq!(run(), (first, state.clone()));
    assert_eq!(Scheduler::decode(&state.encode()), Ok(state));
}

#[test]
fn a_snapshot_missing_fields_restores_with_defaults() {
    assert_eq!(Scheduler::decode(b"{}"), Ok(Scheduler::default()));
    let s = Scheduler::decode(br#"{"nodes":{"a":{"every_ms":5}}}"#).unwrap();
    assert!(s.knows("a"));
}

#[test]
fn records_round_trip() {
    let fact = NodeFact {
        draining: true,
        ..holding("n", &["w"])
    };
    assert_eq!(NodeFact::decode(&fact.encode()), Ok(fact));
    let gone = Record {
        specs: 4,
        change: Change::Assign {
            workload: "w".into(),
            node: None,
        },
    };
    assert_eq!(
        String::from_utf8(gone.encode()).unwrap(),
        r#"{"format":1,"value":{"specs":4,"kind":"assign","workload":"w"}}"#
    );
    assert_eq!(gone.key(), Some("w"));
    assert_eq!(Record::decode(&gone.encode()), Ok(gone));
    let progress = Record {
        specs: 9,
        change: Change::Progress,
    };
    assert_eq!(progress.key(), None);
    assert_eq!(Record::decode(&progress.encode()), Ok(progress));
}

#[test]
fn a_fact_never_exceeds_its_worst_case() {
    let ids: BTreeSet<String> = (0..100)
        .map(|i| format!("{i:0>width$}", width = names::MAX_ID_LEN))
        .collect();
    let labels: Labels = (0..crate::labels::MAX_LABELS)
        .map(|i| {
            let key = format!("{i:x<width$}", width = crate::labels::MAX_LABEL_LEN);
            (key, "v".repeat(crate::labels::MAX_LABEL_LEN))
        })
        .collect();
    let fact = NodeFact {
        claims: Claims::System,
        resources: Resources {
            cores: Some(u32::MAX),
            memory_bytes: Some(u64::MAX),
            numa_nodes: Some(u32::MAX),
            accelerators: Vec::new(),
        },
        leaves: BTreeSet::new(),
        drained: Default::default(),
        machine: Some(crate::node::machine_id("boot")),
        reads: None,
        labels: labels.clone(),
        abi: Some("x".repeat(crate::spec::MAX_ABI_LEN)),
        node: "node-with-a-long-name".into(),
        every_ms: u64::MAX,
        max_workloads: 100,
        held: 100,
        held_at: ids
            .iter()
            .map(|id| {
                let claim = HeldClaim {
                    spec: u64::MAX,
                    epoch: u64::MAX,
                };
                (id.clone(), claim)
            })
            .collect(),
        holding: ids,
        draining: true,
        blocked: true,
        relist: u64::MAX,
        assignments: Some(u64::MAX),
        returning: false,
        serves: BTreeSet::from(["felixd:time/now@0.1.0".to_owned()]),
    };
    let worst = worst_fact_bytes("node-with-a-long-name", 100, &fact.serves, &labels);
    assert!(fact.encode().len() <= worst);
    assert!(worst - fact.encode().len() < 64, "the bound is tight");
}

#[test]
fn a_fact_listing_what_it_let_go_for_a_drain_stays_within_its_worst_case() {
    let ids: Vec<String> = (0..100)
        .map(|i| format!("{i:0>width$}", width = names::MAX_ID_LEN))
        .collect();
    let (held, let_go) = ids.split_at(1);
    let fact = NodeFact {
        claims: Default::default(),
        resources: Resources {
            cores: Some(u32::MAX),
            memory_bytes: Some(u64::MAX),
            numa_nodes: Some(u32::MAX),
            accelerators: Vec::new(),
        },
        leaves: BTreeSet::new(),
        drained: let_go.iter().cloned().collect(),
        machine: Some(crate::node::machine_id("boot")),
        reads: None,
        labels: Labels::new(),
        abi: Some("x".repeat(crate::spec::MAX_ABI_LEN)),
        node: "node-with-a-long-name".into(),
        every_ms: u64::MAX,
        max_workloads: 100,
        held: 100,
        held_at: held
            .iter()
            .map(|id| {
                let claim = HeldClaim {
                    spec: u64::MAX,
                    epoch: u64::MAX,
                };
                (id.clone(), claim)
            })
            .collect(),
        holding: held.iter().cloned().collect(),
        draining: true,
        blocked: true,
        relist: u64::MAX,
        assignments: Some(u64::MAX),
        returning: true,
        serves: BTreeSet::new(),
    };
    let worst = worst_fact_bytes("node-with-a-long-name", 100, &fact.serves, &Labels::new());
    assert!(fact.encode().len() <= worst);
}

#[test]
fn a_max_workloads_whose_facts_cannot_fit_is_refused() {
    // An id in `holding` and again in `held_at` with its claim.
    let per_workload = 2 * names::MAX_ID_LEN
        + 7
        + r#"{"spec":18446744073709551615,"epoch":18446744073709551615}"#.len();
    let fits = (crate::MAX_WRITE_BYTES - 1024) / per_workload;
    let serves = BTreeSet::from(["felixd:time/now@0.1.0".to_owned()]);
    assert_eq!(check_fact_fits("n", 64, &serves, &Labels::new()), Ok(()));
    assert_eq!(check_fact_fits("n", fits, &serves, &Labels::new()), Ok(()));
    assert!(check_fact_fits("n", fits * 2, &serves, &Labels::new()).is_err());
    assert!(check_fact_fits("n", usize::MAX, &serves, &Labels::new()).is_err());
}

#[test]
fn a_skip_record_assigns_nothing() {
    let mut f = Feed::hearing(&["a"]);
    let mut skip = SpecRecord::decode(&spec_record("w1", WorkloadState::Running)).unwrap();
    skip.admitted = Some(3);
    skip.skipped = true;
    f.specs += 1;
    let out = f.s.step(names::SPECS, 0, 1, &skip.encode()).unwrap();
    assert_eq!(out, vec![f.progress()]);
}

fn table(specs: u64, assignments: &[(&str, &str)]) -> Record {
    Record {
        specs,
        change: Change::Table {
            groups: BTreeMap::new(),
            assignments: assignments
                .iter()
                .map(|(w, n)| (w.to_string(), n.to_string()))
                .collect(),
            returning: Default::default(),
        },
    }
}

#[test]
fn a_spec_record_never_ticks() {
    let mut s = Scheduler::default();
    let out = s
        .step(
            names::SPECS,
            0,
            0,
            &spec_record("w", WorkloadState::Running),
        )
        .unwrap();
    assert_eq!(
        out,
        vec![Record {
            specs: 1,
            change: Change::Progress
        }]
    );
    // The first fact is the first tick.
    let out = s.step(names::FACTS, 0, 1, &fact("a").encode()).unwrap();
    assert_eq!(out, vec![table(1, &[("w", "a")])]);
    let mut f = Feed::hearing(&["a"]);
    // A spec record past a boundary does not tick; the next fact does.
    assert_eq!(
        f.run(TABLE_EVERY_MICROS + 1, "w"),
        vec![f.assign("w", Some("a"))]
    );
    assert_eq!(
        f.fact(TABLE_EVERY_MICROS + 2, fact("a")),
        vec![table(1, &[("w", "a")])]
    );
}

#[test]
fn ticks_fall_on_fixed_boundaries() {
    let mut f = Feed::hearing(&[]);
    let half = TABLE_EVERY_MICROS / 2;
    assert_eq!(f.fact(half, fact("a")), vec![table(0, &[])]);
    // Not ten minutes after that table: at the next multiple of the period.
    assert_eq!(f.fact(TABLE_EVERY_MICROS - 1, fact("a")), vec![]);
    assert_eq!(f.fact(TABLE_EVERY_MICROS, fact("a")), vec![table(0, &[])]);
    assert_eq!(f.fact(TABLE_EVERY_MICROS + half, fact("a")), vec![]);
    // Crossing several boundaries at once is one tick.
    assert_eq!(
        f.fact(5 * TABLE_EVERY_MICROS, fact("a")),
        vec![table(0, &[])]
    );
    assert_eq!(f.fact(5 * TABLE_EVERY_MICROS + 1, fact("a")), vec![]);
}

#[test]
fn a_clock_stepping_back_does_not_tick_again() {
    let mut f = Feed::hearing(&["a"]);
    assert_eq!(f.fact(TABLE_EVERY_MICROS, fact("a")), vec![table(0, &[])]);
    // A leader change on sys.facts to a broker whose clock is behind.
    assert_eq!(f.fact(TABLE_EVERY_MICROS - SECOND, fact("a")), vec![]);
    // Back past the boundary it already ticked at: still no second tick.
    assert_eq!(f.fact(TABLE_EVERY_MICROS + SECOND, fact("a")), vec![]);
    assert_eq!(
        f.fact(2 * TABLE_EVERY_MICROS, fact("a")),
        vec![table(0, &[])]
    );
}

#[test]
fn a_replay_from_a_snapshot_ticks_where_the_original_did() {
    let times = [
        0,
        TABLE_EVERY_MICROS - SECOND,
        TABLE_EVERY_MICROS + SECOND,
        TABLE_EVERY_MICROS,
        2 * TABLE_EVERY_MICROS - 1,
        2 * TABLE_EVERY_MICROS + 3,
        3 * TABLE_EVERY_MICROS,
    ];
    let outputs = |s: &mut Scheduler, from: usize| -> Vec<Vec<Record>> {
        times[from..]
            .iter()
            .enumerate()
            .map(|(i, &at)| {
                s.step(names::FACTS, (from + i) as u64, at, &fact("a").encode())
                    .unwrap()
            })
            .collect()
    };
    let mut original = Scheduler::default();
    let all = outputs(&mut original, 0);
    for cut in 1..times.len() {
        let mut first = Scheduler::default();
        for (i, &at) in times[..cut].iter().enumerate() {
            first
                .step(names::FACTS, i as u64, at, &fact("a").encode())
                .unwrap();
        }
        let mut restored = Scheduler::decode(&first.encode()).unwrap();
        assert_eq!(outputs(&mut restored, cut), all[cut..], "cut at {cut}");
    }
}

#[test]
fn a_snapshot_from_before_ticks_restores_and_ticks_at_its_next_fact() {
    // A state as the build before ticks wrote it.
    let old = br#"{"now_micros":5,"facts_micros":5,"specs":0,"table_micros":5,"nodes":{},"wanted":[],"assigned":{}}"#;
    let mut s = Scheduler::decode(old).unwrap();
    assert_eq!(
        s.step(names::FACTS, 0, 6, &fact("a").encode()).unwrap(),
        vec![table(0, &[])]
    );
    assert_eq!(
        s.step(names::FACTS, 1, 7, &fact("a").encode()).unwrap(),
        vec![]
    );
}

fn pair(name: &str, a: &str, b: &str) -> Group {
    Group::new(name, [a.to_owned(), b.to_owned()])
}

#[test]
fn a_group_is_placed_in_one_record_once_every_member_is_admitted() {
    let mut f = Feed::hearing(&["a", "b"]);
    let g = pair("g", "x", "y");
    // The first member alone places nothing, not even by itself.
    assert_eq!(f.run_in(1, "x", &g), vec![f.progress()]);
    assert!(f.s.assignments().is_empty());
    let out = f.run_in(2, "y", &g);
    assert_eq!(out, vec![f.group("g", &[("x", "a"), ("y", "b")])]);
    assert_eq!(f.s.groups()["g"]["y"], "b");
    // Members are never in the per-workload table.
    assert!(f.s.assignments().is_empty());
}

#[test]
fn a_group_that_does_not_fit_whole_is_not_placed_at_all() {
    let mut f = Feed::hearing(&["a"]);
    let g = Group::new("g", ["x".to_owned(), "y".to_owned(), "z".to_owned()]);
    f.run_in(1, "x", &g);
    f.run_in(2, "y", &g);
    // The node has room for two of the three.
    assert_eq!(f.run_in(3, "z", &g), vec![f.progress()]);
    assert!(f.s.groups().is_empty());
    // Room appears, and the whole group goes.
    let more = NodeFact {
        max_workloads: 3,
        ..fact("a")
    };
    let out = f.fact(4, more);
    assert_eq!(
        out,
        vec![f.group("g", &[("x", "a"), ("y", "a"), ("z", "a")])]
    );
}

#[test]
fn a_member_stopping_withdraws_the_groups_placement() {
    let mut f = Feed::hearing(&["a", "b"]);
    let g = pair("g", "x", "y");
    f.run_in(1, "x", &g);
    f.run_in(2, "y", &g);
    let out = f.spec(3, "y", WorkloadState::Stopped);
    assert_eq!(out, vec![f.group("g", &[])]);
    assert!(f.s.groups().is_empty());
}

#[test]
fn a_member_freed_by_a_node_death_is_placed_again_beside_the_ones_still_running() {
    let mut f = Feed::hearing(&["a", "b"]);
    let g = pair("g", "x", "y");
    f.run_in(1, "x", &g);
    f.run_in(2, "y", &g);
    f.fact(3, holding("a", &["x"]));
    f.fact(4, holding("b", &["y"]));
    // b goes silent, which does not end its lease: y stays put.
    assert_eq!(f.fact(7 * SECOND, holding("a", &["x"])), vec![]);
    // b is forgotten: y is free, x keeps running on a.
    let out = f.flow(9 * SECOND, 61 * SECOND, holding("a", &["x"]));
    assert_eq!(out, vec![f.group("g", &[("x", "a"), ("y", "a")])]);
}

#[test]
fn a_silent_node_that_comes_back_without_the_member_frees_it() {
    let mut f = Feed::hearing(&["a", "b"]);
    let g = pair("g", "x", "y");
    f.run_in(1, "x", &g);
    f.run_in(2, "y", &g);
    f.fact(3, holding("a", &["x"]));
    f.fact(4, holding("b", &["y"]));
    assert_eq!(f.fact(7 * SECOND, holding("a", &["x"])), vec![]);
    // b speaks again and holds nothing, but is draining.
    let draining = NodeFact {
        draining: true,
        ..fact("b")
    };
    let out = f.fact(7 * SECOND + 1, draining);
    assert_eq!(out, vec![f.group("g", &[("x", "a"), ("y", "a")])]);
}

#[test]
fn a_silent_node_that_comes_back_taking_work_is_held_again_when_silent() {
    let mut f = Feed::hearing(&["a", "b"]);
    let g = pair("g", "x", "y");
    f.run_in(1, "x", &g);
    f.run_in(2, "y", &g);
    f.fact(3, holding("a", &["x"]));
    f.fact(4, holding("b", &["y"]));
    assert_eq!(f.fact(7 * SECOND, holding("a", &["x"])), vec![]);
    // b speaks again without y but takes work, so the record stands, and
    // b may still claim y under it.
    assert_eq!(f.fact(7 * SECOND + 1, fact("b")), vec![]);
    // b goes silent again: y stays put until b is forgotten.
    assert_eq!(f.fact(14 * SECOND, holding("a", &["x"])), vec![]);
    assert_eq!(f.s.groups()["g"]["y"], "b");
    let out = f.flow(16 * SECOND, 68 * SECOND, holding("a", &["x"]));
    assert_eq!(out, vec![f.group("g", &[("x", "a"), ("y", "a")])]);
}

#[test]
fn the_newer_fact_wins_a_member_two_nodes_say_they_hold() {
    let mut f = Feed::hearing(&["a", "b"]);
    let slow = NodeFact {
        every_ms: 100_000,
        ..fact("c")
    };
    f.fact(0, slow.clone());
    let g = pair("g", "x", "y");
    f.run_in(1, "x", &g);
    f.run_in(2, "y", &g);
    // c held x once and writes rarely; a claimed x after it.
    f.fact(
        SECOND,
        NodeFact {
            holding: ["x".to_owned()].into(),
            held: 1,
            ..slow
        },
    );
    f.fact(2 * SECOND, holding("a", &["x"]));
    f.spec(3 * SECOND, "y", WorkloadState::Stopped);
    // a is silent and c is not, but a's fact is the newer.
    f.fact(10 * SECOND, fact("b"));
    let out = f.run_in(10 * SECOND + 1, "y", &g);
    assert_eq!(out, vec![f.group("g", &[("x", "a"), ("y", "b")])]);
}

/// The group record of #247: both members on a, then b joins.
fn both_on_a() -> Feed {
    let mut f = Feed::hearing(&["a"]);
    let g = pair("g", "x", "y");
    f.run_in(1, "x", &g);
    assert_eq!(
        f.run_in(2, "y", &g),
        vec![f.group("g", &[("x", "a"), ("y", "a")])]
    );
    assert_eq!(f.fact(3, fact("b")), vec![]);
    f
}

#[test]
fn a_group_is_not_moved_off_a_silent_node_that_holds_a_member() {
    let mut f = both_on_a();
    // a claims x and says so, then goes quiet while b keeps writing.
    f.fact(4, holding("a", &["x"]));
    assert_eq!(f.fact(7 * SECOND, fact("b")), vec![]);
    assert_eq!(f.s.groups()["g"]["y"], "a");
}

#[test]
fn a_group_is_not_moved_off_a_silent_node_whose_claim_never_reached_a_fact() {
    let mut f = both_on_a();
    // a may have claimed x under the record after its last fact.
    f.fact(4, fact("a"));
    assert_eq!(f.fact(7 * SECOND, fact("b")), vec![]);
    assert_eq!(f.s.groups()["g"]["x"], "a");
    // Once a is forgotten its leases are long gone, and the group moves whole.
    let out = f.flow(9 * SECOND, 61 * SECOND, fact("b"));
    assert_eq!(out, vec![f.group("g", &[("x", "b"), ("y", "b")])]);
}

#[test]
fn a_node_not_silent_reporting_a_member_ends_a_silent_hold() {
    let mut f = both_on_a();
    f.fact(4, holding("a", &["x"]));
    assert_eq!(f.fact(7 * SECOND, fact("b")), vec![]);
    // b runs x by first claim: a's lease on it is gone. x runs off the
    // record, so the group is split and left alone.
    assert_eq!(f.fact(7 * SECOND + 1, holding("b", &["x"])), vec![]);
    // x stops on b and a is still silent: y may still run on a.
    assert_eq!(f.fact(7 * SECOND + 2, fact("b")), vec![]);
    assert_eq!(f.s.groups()["g"]["y"], "a");
}

#[test]
fn a_group_with_no_record_is_placed_beside_the_members_still_running() {
    let mut f = Feed::hearing(&["a", "b"]);
    let g = pair("g", "x", "y");
    f.run_in(1, "x", &g);
    f.run_in(2, "y", &g);
    f.fact(3, holding("a", &["x"]));
    f.fact(4, holding("b", &["y"]));
    // y stops: the record is withdrawn while x keeps running on a.
    assert_eq!(
        f.spec(5, "y", WorkloadState::Stopped),
        vec![f.group("g", &[])]
    );
    f.fact(6, holding("b", &[]));
    // y is run again with the same group: x stays, y is placed beside it.
    let out = f.run_in(7, "y", &g);
    assert_eq!(out, vec![f.group("g", &[("x", "a"), ("y", "b")])]);
}

#[test]
fn a_split_group_is_left_alone_until_no_member_runs() {
    let mut f = Feed::hearing(&["a", "b", "c"]);
    let g = pair("g", "x", "y");
    f.run_in(1, "x", &g);
    f.run_in(2, "y", &g);
    assert_eq!(f.s.groups()["g"]["x"], "a");
    // x runs on c by first claim wins, off the record, and y runs on b.
    f.fact(3, holding("c", &["x"]));
    f.fact(4, holding("b", &["y"]));
    // b dies. y is free, but x runs off the record: no new placement.
    let out = f.fact(7 * SECOND, holding("c", &["x"]));
    assert_eq!(out, vec![]);
    assert_eq!(f.s.groups()["g"]["y"], "b");
    // x stops running, but silent b may still hold y.
    assert_eq!(f.fact(7 * SECOND + 1, fact("c")), vec![]);
    // b is forgotten: no member runs, and the group is placed whole again.
    let out = f.flow(9 * SECOND, 61 * SECOND, fact("c"));
    assert_eq!(out.len(), 1);
    assert!(matches!(&out[0].change, Change::Group { members, .. } if members.len() == 2));
}

#[test]
fn two_complete_groups_under_one_name_place_neither() {
    let mut f = Feed::hearing(&["a", "b"]);
    let g = pair("g", "x", "y");
    let other = pair("g", "z", "w");
    f.run_in(1, "x", &g);
    f.run_in(2, "y", &g);
    assert_eq!(f.s.groups().len(), 1);
    // A second group of the same name completes: neither is placed.
    f.run_in(3, "z", &other);
    let out = f.run_in(4, "w", &other);
    assert_eq!(out, vec![f.group("g", &[])]);
    assert!(f.s.groups().is_empty());
}

#[test]
fn a_member_declaring_another_group_leaves_the_first_incomplete() {
    let mut f = Feed::hearing(&["a", "b"]);
    let g = pair("g", "x", "y");
    f.run_in(1, "x", &g);
    f.run_in(2, "y", &g);
    // y now says it is in a different group: g is no longer whole.
    let out = f.run_in(3, "y", &pair("g", "y", "z"));
    assert_eq!(out, vec![f.group("g", &[])]);
}

#[test]
fn the_table_carries_the_groups() {
    let mut f = Feed::hearing(&["a", "b"]);
    let g = pair("g", "x", "y");
    f.run_in(1, "x", &g);
    f.run_in(2, "y", &g);
    let out = f.fact(TABLE_EVERY_MICROS, fact("a"));
    let [
        Record {
            change: Change::Table { groups, .. },
            ..
        },
    ] = out.as_slice()
    else {
        panic!("{out:?}");
    };
    assert_eq!(groups["g"]["x"], "a");
}

#[test]
fn a_group_is_not_moved_off_a_blocked_node_that_may_be_claiming_a_member() {
    let mut f = both_on_a();
    // a's claim of x is under way when it cannot read its drain mark: its
    // fact says blocked and does not name x yet.
    let blocked = NodeFact {
        blocked: true,
        ..fact("a")
    };
    assert_eq!(f.fact(4, blocked), vec![]);
    assert_eq!(f.s.groups()["g"]["x"], "a");
    // A draining fact is said only with no claim under way, so it frees both.
    let draining = NodeFact {
        draining: true,
        ..fact("a")
    };
    let out = f.fact(5, draining);
    assert_eq!(out, vec![f.group("g", &[("x", "b"), ("y", "b")])]);
}

fn relisting(node: &str, relist: u64) -> NodeFact {
    NodeFact {
        relist,
        ..fact(node)
    }
}

#[test]
fn a_relisting_fact_is_answered_after_every_other_output_of_its_step() {
    let mut f = Feed::hearing(&["a", "b"]);
    f.run(1, "w");
    let draining = NodeFact {
        draining: true,
        ..fact("a")
    };
    assert_eq!(f.fact(2, draining), vec![f.assign("w", Some("b"))]);
    let relisted = |node: &str, relist| Record {
        specs: 1,
        change: Change::Relisted {
            node: node.into(),
            relist,
        },
    };
    // b drains too while c relists: the move comes first, so a reader that
    // has the answer has the move.
    let draining = NodeFact {
        draining: true,
        ..fact("b")
    };
    assert_eq!(f.fact(3, draining), vec![]);
    assert_eq!(
        f.fact(4, relisting("c", 7)),
        vec![f.assign("w", Some("c")), relisted("c", 7)]
    );
    // A tick answers after its table.
    let out = f.fact(TABLE_EVERY_MICROS, relisting("c", 8));
    assert!(matches!(out[0].change, Change::Table { .. }), "{out:?}");
    assert_eq!(out[1..], [relisted("c", 8)]);
    // A draining fact, or one with no nonce, is not answered.
    let draining = NodeFact {
        draining: true,
        ..relisting("a", 9)
    };
    assert_eq!(f.fact(TABLE_EVERY_MICROS + 1, draining), vec![]);
    assert_eq!(f.fact(TABLE_EVERY_MICROS + 2, fact("a")), vec![]);
}

#[test]
fn a_fact_without_a_nonce_encodes_as_before() {
    let encoded = String::from_utf8(fact("a").encode()).unwrap();
    assert!(!encoded.contains("relist"), "{encoded}");
    let back = NodeFact::decode(&relisting("a", 5).encode()).unwrap();
    assert_eq!(back.relist, 5);
}

#[test]
fn a_fact_from_before_the_new_fields_reads_as_not_known() {
    let old = br#"{"format":1,"value":{"node":"a","every_ms":2000,"max_workloads":2,"held":1,"holding":["w1"]}}"#;
    let fact = NodeFact::decode(old).unwrap();
    assert_eq!(fact.assignments, None);
    assert!(fact.held_at.is_empty());
    assert_eq!(fact.reads, None);
    assert_eq!(fact, holding("a", &["w1"]));
}

#[test]
fn a_fact_carries_what_the_node_read_and_the_claims_it_holds() {
    let fact = NodeFact {
        assignments: Some(912),
        held_at: [("w1".to_owned(), HeldClaim { spec: 7, epoch: 3 })].into(),
        ..holding("a", &["w1"])
    };
    let bytes = fact.encode();
    let text = std::str::from_utf8(&bytes).unwrap();
    assert!(text.contains(r#""assignments":912"#), "{text}");
    assert!(
        text.contains(r#""held_at":{"w1":{"spec":7,"epoch":3}}"#),
        "{text}"
    );
    assert_eq!(NodeFact::decode(&bytes), Ok(fact));
    // A fact with neither reads as before them.
    let bare = holding("a", &["w1"]).encode();
    let text = std::str::from_utf8(&bare).unwrap();
    assert!(
        !text.contains("assignments") && !text.contains("held_at"),
        "{text}"
    );
}

impl Feed {
    fn back(&self, workload: &str, node: &str) -> Record {
        Record {
            specs: self.specs,
            change: Change::Return {
                workload: workload.into(),
                node: node.into(),
            },
        }
    }
}

/// A draining fact of `node` holding `ids`, meaning to come back.
fn leaving(node: &str, ids: &[&str]) -> NodeFact {
    NodeFact {
        draining: true,
        returning: true,
        ..holding(node, ids)
    }
}

#[test]
fn a_node_drained_to_come_back_is_sent_back_what_it_held() {
    let mut f = Feed::hearing(&["a", "b", "c"]);
    assert_eq!(f.run(1, "w"), vec![f.assign("w", Some("a"))]);
    assert_eq!(f.run(2, "v"), vec![f.assign("v", Some("b"))]);
    assert_eq!(f.fact(3, holding("a", &["w"])), vec![]);
    // It held w when it began to drain. Its draining fact says nothing of
    // w, which it let go of first, and the fact before it covers that.
    assert_eq!(f.fact(4, leaving("a", &[])), vec![f.assign("w", Some("c"))]);
    assert_eq!(f.s.to_give_back()["a"], BTreeSet::from(["w".to_owned()]));
    assert_eq!(f.fact(5, holding("c", &["w"])), vec![]);
    // Back from its upgrade: w goes back to it, and v, which it never
    // held, stays where it is.
    assert_eq!(f.fact(6, fact("a")), vec![f.back("w", "a")]);
    assert_eq!(f.s.assignments()["w"], "a");
    assert_eq!(f.s.assignments()["v"], "b");
    assert!(f.s.returning().contains("w"));
    // c lets it go; nothing changes until a holds it.
    assert_eq!(f.fact(7, fact("c")), vec![]);
    // Once a holds it, a plain assignment ends the return, so no node lets
    // it go again.
    assert_eq!(
        f.fact(8, holding("a", &["w"])),
        vec![f.assign("w", Some("a"))]
    );
    assert!(f.s.returning().is_empty());
    assert!(f.s.to_give_back().is_empty());
}

#[test]
fn a_workload_claimed_just_before_the_drain_is_sent_back_too() {
    let mut f = Feed::hearing(&["a", "b", "c"]);
    assert_eq!(f.run(1, "w"), vec![f.assign("w", Some("a"))]);
    // a claims w and is marked before any fact of it names w: its draining
    // fact says it let w go.
    let left = NodeFact {
        drained: BTreeSet::from(["w".to_owned()]),
        ..leaving("a", &[])
    };
    assert_eq!(f.fact(2, left), vec![f.assign("w", Some("b"))]);
    assert_eq!(f.s.to_give_back()["a"], BTreeSet::from(["w".to_owned()]));
    f.fact(3, holding("b", &["w"]));
    assert_eq!(f.fact(4, fact("a")), vec![f.back("w", "a")]);
}

#[test]
fn a_plain_drain_cancels_a_return() {
    let mut f = Feed::hearing(&["a", "b"]);
    f.run(1, "w");
    f.fact(2, holding("a", &["w"]));
    assert_eq!(
        f.fact(3, leaving("a", &["w"])),
        vec![f.assign("w", Some("b"))]
    );
    let plain = NodeFact {
        draining: true,
        ..fact("a")
    };
    assert_eq!(f.fact(4, plain), vec![]);
    assert!(f.s.to_give_back().is_empty());
    assert_eq!(f.fact(5, fact("a")), vec![]);
    assert_eq!(f.s.assignments()["w"], "b");
}

#[test]
fn a_return_to_a_node_that_drains_again_is_withdrawn_and_comes_later() {
    let mut f = Feed::hearing(&["a", "b"]);
    f.run(1, "w");
    f.fact(2, holding("a", &["w"]));
    f.fact(3, leaving("a", &["w"]));
    f.fact(4, holding("b", &["w"]));
    assert_eq!(f.fact(5, fact("a")), vec![f.back("w", "a")]);
    // It drains again before it claims w: the return is off, and w stays
    // with b, which still holds it.
    assert_eq!(f.fact(6, leaving("a", &[])), vec![f.assign("w", Some("b"))]);
    assert!(f.s.returning().is_empty());
    // Still meant to come back, so w goes back once it does.
    assert_eq!(f.fact(7, fact("a")), vec![f.back("w", "a")]);
}

#[test]
fn group_members_the_scheduler_and_stopped_workloads_are_not_sent_back() {
    let mut f = Feed::hearing(&["a", "b"]);
    let g = pair("g", "x", "y");
    f.run_in(1, "x", &g);
    f.run_in(2, "y", &g);
    f.run(3, "w");
    f.fact(4, holding("a", &["x", "w", names::SCHEDULER]));
    f.fact(5, leaving("a", &["x", "w", names::SCHEDULER]));
    assert_eq!(
        f.s.to_give_back()["a"],
        BTreeSet::from(["w".to_owned(), "x".to_owned()])
    );
    f.spec(6, "w", WorkloadState::Stopped);
    let out = f.fact(7, fact("a"));
    assert!(
        out.iter()
            .all(|r| !matches!(r.change, Change::Return { .. })),
        "{out:?}"
    );
    assert!(f.s.to_give_back().is_empty());
}

#[test]
fn a_node_back_with_less_room_is_sent_back_what_fits() {
    let mut f = Feed::hearing(&["a", "b"]);
    let big = |node: &str, ids: &[&str]| NodeFact {
        max_workloads: 4,
        ..holding(node, ids)
    };
    f.fact(1, big("b", &[]));
    for (at, id) in [(2, "u"), (3, "v"), (4, "w")] {
        f.run(at, id);
    }
    f.fact(5, holding("a", &["u", "v"]));
    f.fact(6, leaving("a", &["u", "v"]));
    f.fact(7, big("b", &["u", "v", "w"]));
    // a comes back with room for one.
    let small = NodeFact {
        max_workloads: 1,
        ..fact("a")
    };
    assert_eq!(f.fact(8, small.clone()), vec![f.back("u", "a")]);
    assert_eq!(
        f.s.to_give_back()["a"],
        BTreeSet::from(["u".to_owned(), "v".to_owned()])
    );
    // Room for one more, and v follows.
    let more = NodeFact {
        max_workloads: 2,
        ..holding("a", &["u"])
    };
    assert_eq!(
        f.fact(9, more),
        vec![f.assign("u", Some("a")), f.back("v", "a")]
    );
}

#[test]
fn a_table_carries_the_returns_under_way_and_a_forgotten_node_gets_nothing() {
    let mut f = Feed::hearing(&["a", "b"]);
    f.run(1, "w");
    f.fact(2, holding("a", &["w"]));
    f.fact(3, leaving("a", &["w"]));
    f.fact(4, holding("b", &["w"]));
    f.fact(5, fact("a"));
    // a has not claimed w yet when the table is due.
    let out = f.fact(TABLE_EVERY_MICROS, fact("a"));
    assert_eq!(
        out,
        vec![Record {
            specs: f.specs,
            change: Change::Table {
                assignments: BTreeMap::from([("w".into(), "a".into())]),
                returning: BTreeSet::from(["w".into()]),
                groups: BTreeMap::new(),
            }
        }]
    );
    // a drains to come back and is never heard from again.
    f.fact(TABLE_EVERY_MICROS + 1, leaving("a", &[]));
    let forget = TABLE_EVERY_MICROS + 2 * FORGET_INTERVALS * SECOND + 2 * SECOND;
    f.flow(TABLE_EVERY_MICROS + 2, forget, holding("b", &["w"]));
    assert!(!f.s.knows("a"));
    assert!(f.s.to_give_back().is_empty());
}

#[test]
fn a_fact_draining_to_come_back_reads_as_before_without_the_field() {
    let plain = NodeFact {
        draining: true,
        ..fact("a")
    };
    let text = String::from_utf8(plain.encode()).unwrap();
    assert!(!text.contains("returning"), "{text}");
    let back = NodeFact::decode(&leaving("a", &[]).encode()).unwrap();
    assert!(back.returning);
}

fn of_abi(node: &str, abi: &str) -> NodeFact {
    NodeFact {
        abi: Some(abi.to_owned()),
        ..fact(node)
    }
}

/// Nodes `a` and `b` of ABI X, `c` of ABI Y and `d` from a build that names
/// none, all heard at time 0.
fn mixed() -> Feed {
    let mut f = Feed::hearing(&[]);
    f.fact(0, of_abi("a", "X"));
    f.fact(0, of_abi("b", "X"));
    f.fact(0, of_abi("c", "Y"));
    f.fact(0, fact("d"));
    f
}

#[test]
fn a_pinned_workload_goes_only_to_a_node_of_its_abi() {
    let mut f = mixed();
    let out = f.pin(1, "w1", None, Some("Y"));
    assert_eq!(out, vec![f.assign("w1", Some("c"))]);
    let out = f.pin(2, "w2", None, Some("Y"));
    assert_eq!(out, vec![f.assign("w2", Some("c"))]);
    // c is full, and no other node implements Y.
    let out = f.pin(3, "w3", None, Some("Y"));
    assert_eq!(out, vec![f.progress()]);
    // Nobody implements Z, and a node that names no ABI is not counted.
    let out = f.pin(4, "w4", None, Some("Z"));
    assert_eq!(out, vec![f.progress()]);
    // Unpinned goes to the least loaded node of any build.
    let out = f.run(5, "w5");
    assert_eq!(out, vec![f.assign("w5", Some("a"))]);
    let out = f.pin(6, "w6", None, Some("X"));
    assert_eq!(out, vec![f.assign("w6", Some("b"))]);
}

#[test]
fn a_new_pin_moves_a_workload_off_a_node_of_another_abi() {
    let mut f = mixed();
    let out = f.run(1, "w");
    assert_eq!(out, vec![f.assign("w", Some("a"))]);
    // Pinned to the ABI it is on: it stays.
    let out = f.pin(2, "w", None, Some("X"));
    assert_eq!(out, vec![f.progress()]);
    let out = f.pin(3, "w", None, Some("Y"));
    assert_eq!(out, vec![f.assign("w", Some("c"))]);
    // To an ABI no node implements: it is assigned nowhere rather than to a
    // node that would never claim it.
    let out = f.pin(4, "w", None, Some("Z"));
    assert_eq!(out, vec![f.assign("w", None)]);
    // A node of Z joins and gets it.
    let out = f.fact(5, of_abi("e", "Z"));
    assert_eq!(out, vec![f.assign("w", Some("e"))]);
    // A pin dropped by a stop is forgotten.
    f.spec(6, "w", WorkloadState::Stopped);
    assert!(f.s.pinned.is_empty());
}

#[test]
fn a_workload_that_switches_abi_goes_to_a_node_of_either() {
    let mut f = mixed();
    // Pinned to Y, switching to X: c is of Y, but a and b of X may take it
    // too, and the least loaded does.
    let out = f.switch(1, "w", "Y", "X");
    assert_eq!(out, vec![f.assign("w", Some("a"))]);
    assert_eq!(f.s.switches.get("w"), Some(&["X".to_owned()].into()));
    // A node that cannot run where the workload is leaves it, and is
    // passed over for the others.
    let out = f.fact(
        2,
        NodeFact {
            leaves: ["w".to_owned()].into(),
            ..of_abi("a", "X")
        },
    );
    assert_eq!(out, vec![f.assign("w", Some("b"))]);
    // Pinned again with no switch, the switch is forgotten.
    f.pin(3, "w", None, Some("Y"));
    assert!(f.s.switches.is_empty());
}

#[test]
fn a_node_whose_abi_changes_loses_the_workloads_pinned_to_the_old_one() {
    let mut f = mixed();
    let out = f.pin(1, "w", None, Some("Y"));
    assert_eq!(out, vec![f.assign("w", Some("c"))]);
    // c comes back from another build.
    let out = f.fact(2, of_abi("c", "X"));
    assert_eq!(out, vec![f.assign("w", None)]);
}

#[test]
fn a_pinned_group_member_is_placed_on_a_node_of_its_abi() {
    let mut f = mixed();
    let group = Group::new("g", ["m1".to_owned(), "m2".to_owned()]);
    assert_eq!(f.pin(1, "m1", Some(&group), Some("Y")), vec![f.progress()]);
    let out = f.pin(2, "m2", Some(&group), None);
    assert_eq!(out, vec![f.group("g", &[("m1", "c"), ("m2", "a")])]);
    // Both pinned to Y, which has room for both on c.
    let mut f = mixed();
    f.pin(1, "m1", Some(&group), Some("Y"));
    let out = f.pin(2, "m2", Some(&group), Some("Y"));
    assert_eq!(out, vec![f.group("g", &[("m1", "c"), ("m2", "c")])]);
}

#[test]
fn a_scheduler_with_no_pins_snapshots_as_before() {
    let mut f = mixed();
    f.run(1, "w");
    let json = String::from_utf8(f.s.encode()).unwrap();
    assert!(!json.contains("pinned"), "{json}");
    f.pin(2, "w", None, Some("X"));
    let restored = Scheduler::decode(&f.s.encode()).unwrap();
    assert_eq!(restored, f.s);
}

#[test]
fn a_node_back_on_another_abi_gets_back_only_what_it_can_run() {
    // a drains for an upgrade on ABI X holding w, pinned to X, and v,
    // pinned to none, and comes back on a build of ABI Y (#62, #82).
    let mut f = Feed::hearing(&[]);
    f.fact(0, of_abi("a", "X"));
    f.fact(0, of_abi("b", "X"));
    assert_eq!(
        f.pin(1, "w", None, Some("X")),
        vec![f.assign("w", Some("a"))]
    );
    assert_eq!(f.run(2, "v"), vec![f.assign("v", Some("b"))]);
    f.fact(
        3,
        NodeFact {
            holding: ["w".to_owned()].into(),
            held: 1,
            ..of_abi("a", "X")
        },
    );
    f.fact(
        3,
        NodeFact {
            holding: ["v".to_owned()].into(),
            held: 1,
            ..of_abi("b", "X")
        },
    );
    // v is moved to a by hand, so a held both when it drained.
    f.fact(
        4,
        NodeFact {
            holding: ["v".to_owned(), "w".to_owned()].into(),
            held: 2,
            ..of_abi("a", "X")
        },
    );
    let out = f.fact(
        5,
        NodeFact {
            draining: true,
            returning: true,
            ..of_abi("a", "X")
        },
    );
    assert!(out.contains(&f.assign("w", Some("b"))), "{out:?}");
    f.fact(
        6,
        NodeFact {
            holding: ["v".to_owned(), "w".to_owned()].into(),
            held: 2,
            ..of_abi("b", "X")
        },
    );
    assert_eq!(f.fact(7, of_abi("a", "Y")), vec![f.back("v", "a")]);
    assert_eq!(f.s.assignments()["w"], "b");
}

const NOW: &str = "felixd:time/now@0.1.0";
const FETCH: &str = "felixd:http/fetch@0.1.0";

fn serving(node: &str, kinds: &[&str]) -> NodeFact {
    NodeFact {
        serves: kinds.iter().map(|k| (*k).to_owned()).collect(),
        ..fact(node)
    }
}

/// Node `a` performs `now`, `b` `now` and `fetch`, and `c` is from a
/// build that says nothing of effects, all heard at time 0.
fn executors() -> Feed {
    let mut f = Feed::hearing(&[]);
    f.fact(0, serving("a", &[NOW]));
    f.fact(0, serving("b", &[NOW, FETCH]));
    f.fact(0, fact("c"));
    f
}

#[test]
fn a_workload_that_binds_effects_goes_only_to_a_node_that_performs_them() {
    let mut f = executors();
    let out = f.bind(1, "w1", None, &[NOW]);
    assert_eq!(out, vec![f.assign("w1", Some("a"))]);
    let out = f.bind(2, "w2", None, &[NOW, FETCH]);
    assert_eq!(out, vec![f.assign("w2", Some("b"))]);
    let out = f.bind(3, "w3", None, &[FETCH]);
    assert_eq!(out, vec![f.assign("w3", Some("b"))]);
    // b is full, and no other node performs fetch; c, which says nothing,
    // is not counted.
    let out = f.bind(4, "w4", None, &[FETCH]);
    assert_eq!(out, vec![f.progress()]);
    // Binding nothing, it goes to the least loaded node of any build.
    let out = f.run(5, "w5");
    assert_eq!(out, vec![f.assign("w5", Some("c"))]);
}

#[test]
fn a_new_binding_moves_a_workload_off_a_node_that_lacks_a_kind() {
    let mut f = executors();
    let out = f.run(1, "w");
    assert_eq!(out, vec![f.assign("w", Some("a"))]);
    // a performs now: it stays.
    let out = f.bind(2, "w", None, &[NOW]);
    assert_eq!(out, vec![f.progress()]);
    let out = f.bind(3, "w", None, &[FETCH]);
    assert_eq!(out, vec![f.assign("w", Some("b"))]);
    // A kind no node performs: assigned nowhere rather than to a node that
    // would never claim it.
    let out = f.bind(4, "w", None, &["felixd:gpu/infer@0.1.0"]);
    assert_eq!(out, vec![f.assign("w", None)]);
    // A node that performs it joins and gets it.
    let out = f.fact(5, serving("d", &["felixd:gpu/infer@0.1.0"]));
    assert_eq!(out, vec![f.assign("w", Some("d"))]);
    // A binding dropped by a stop is forgotten.
    f.spec(6, "w", WorkloadState::Stopped);
    assert!(f.s.bound.is_empty());
}

#[test]
fn a_node_that_stops_performing_a_kind_loses_the_workloads_that_bind_it() {
    let mut f = executors();
    let out = f.bind(1, "w", None, &[FETCH]);
    assert_eq!(out, vec![f.assign("w", Some("b"))]);
    // b comes back from a build without fetch.
    let out = f.fact(2, serving("b", &[NOW]));
    assert_eq!(out, vec![f.assign("w", None)]);
}

#[test]
fn a_group_member_that_binds_effects_is_placed_on_a_node_that_performs_them() {
    let mut f = executors();
    let group = Group::new("g", ["m1".to_owned(), "m2".to_owned()]);
    assert_eq!(f.bind(1, "m1", Some(&group), &[FETCH]), vec![f.progress()]);
    let out = f.bind(2, "m2", Some(&group), &[]);
    assert_eq!(out, vec![f.group("g", &[("m1", "b"), ("m2", "a")])]);
}

#[test]
fn a_scheduler_that_has_stepped_no_binding_snapshots_as_before() {
    let mut f = executors();
    f.run(1, "w");
    let state = serde_json::to_string(&f.s).unwrap();
    assert!(!state.contains("bound"), "{state}");
    f.bind(2, "v", None, &[NOW]);
    let state = serde_json::to_string(&f.s).unwrap();
    assert!(state.contains("bound"), "{state}");
}

/// A fact of `node` with room for `room`, holding `ids`. It appends a fact
/// every tick period, so it is not silent between ticks.
fn sized(node: &str, room: usize, ids: &[&str]) -> NodeFact {
    NodeFact {
        max_workloads: room,
        every_ms: TABLE_EVERY_MICROS / 1000,
        ..holding(node, ids)
    }
}

/// A table with `returning` among its assignments.
fn table_moving(specs: u64, assignments: &[(&str, &str)], returning: &[&str]) -> Record {
    let mut t = table(specs, assignments);
    if let Change::Table { returning: r, .. } = &mut t.change {
        r.extend(returning.iter().map(|w| w.to_string()));
    }
    t
}

impl Feed {
    /// Steps `facts` just before the next tick, so no node is silent at it,
    /// then `at_tick` at the tick, and returns what the tick wrote.
    fn tick(&mut self, n: u64, facts: &[NodeFact], at_tick: NodeFact) -> Vec<Record> {
        for fact in facts {
            assert_eq!(self.fact(n * TABLE_EVERY_MICROS - 1, fact.clone()), vec![]);
        }
        self.fact(n * TABLE_EVERY_MICROS, at_tick)
    }
}

#[test]
fn a_tick_moves_running_workloads_to_an_empty_node() {
    let mut f = Feed::hearing(&[]);
    f.fact(0, sized("a", 4, &[]));
    for w in ["w1", "w2", "w3", "w4"] {
        assert_eq!(f.run(1, w), vec![f.assign(w, Some("a"))]);
    }
    // a holds three; w4 it has not claimed yet. b joins with room.
    f.fact(2, sized("a", 4, &["w1", "w2", "w3"]));
    assert_eq!(f.fact(3, sized("b", 4, &[])), vec![]);
    // At the tick the highest ids move: w4, not held, by a plain
    // assignment, and w3, held, by a return that asks a to let it go.
    let out = f.tick(1, &[sized("b", 4, &[])], sized("a", 4, &["w1", "w2", "w3"]));
    let after = [("w1", "a"), ("w2", "a"), ("w3", "b"), ("w4", "b")];
    assert_eq!(out, vec![table_moving(4, &after, &["w3"])]);
    // Two each: nothing more moves at the next tick.
    let out = f.tick(
        2,
        &[sized("b", 4, &["w4"])],
        sized("a", 4, &["w1", "w2", "w3"]),
    );
    assert_eq!(out, vec![table_moving(4, &after, &["w3"])]);
    // Once b holds w3, a plain assignment ends the move.
    assert_eq!(
        f.fact(2 * TABLE_EVERY_MICROS + 1, sized("b", 4, &["w3", "w4"])),
        vec![f.assign("w3", Some("b"))]
    );
    assert!(f.s.returning().is_empty());
}

#[test]
fn nodes_one_apart_are_left_alone() {
    let mut f = Feed::hearing(&[]);
    f.fact(0, sized("a", 4, &[]));
    for w in ["w1", "w2", "w3"] {
        f.run(1, w);
    }
    f.fact(2, sized("a", 4, &["w1", "w2", "w3"]));
    f.fact(3, sized("b", 4, &[]));
    let out = f.tick(1, &[sized("b", 4, &[])], sized("a", 4, &["w1", "w2", "w3"]));
    let after = [("w1", "a"), ("w2", "a"), ("w3", "b")];
    assert_eq!(out, vec![table_moving(3, &after, &["w3"])]);
    // a two, b one: a move would only swap them.
    f.fact(TABLE_EVERY_MICROS + 1, sized("b", 4, &["w3"]));
    let out = f.tick(2, &[sized("b", 4, &["w3"])], sized("a", 4, &["w1", "w2"]));
    assert_eq!(out, vec![table(3, &after)]);
}

#[test]
fn a_tick_moves_at_most_its_share_and_counts_moves_under_way() {
    let ids: Vec<String> = (1..=10).map(|i| format!("w{i:02}")).collect();
    let ids: Vec<&str> = ids.iter().map(String::as_str).collect();
    let mut f = Feed::hearing(&[]);
    f.fact(0, sized("a", 16, &[]));
    for w in &ids {
        f.run(1, w);
    }
    f.fact(2, sized("a", 16, &ids));
    f.fact(3, sized("b", 16, &[]));
    f.tick(1, &[sized("b", 16, &[])], sized("a", 16, &ids));
    let moving: BTreeSet<&str> = ["w07", "w08", "w09", "w10"].into();
    assert_eq!(MOVES_PER_TICK, moving.len());
    assert_eq!(
        f.s.returning()
            .iter()
            .map(String::as_str)
            .collect::<BTreeSet<_>>(),
        moving
    );
    // a has not let go of any yet. They count as b's, so the next tick
    // moves one more to make five each, not four more.
    f.tick(2, &[sized("b", 16, &[])], sized("a", 16, &ids));
    assert_eq!(f.s.returning().len(), 5);
    assert_eq!(f.s.assignments()["w06"], "b");
    assert_eq!(f.s.assignments()["w05"], "a");
}

#[test]
fn a_move_goes_only_where_the_workload_may_run() {
    let mut f = Feed::hearing(&[]);
    let of_x = |ids: &[&str]| NodeFact {
        abi: Some("x".into()),
        ..sized("a", 4, ids)
    };
    f.fact(0, of_x(&[]));
    f.run(1, "w1");
    f.run(1, "w2");
    f.pin(1, "w3", None, Some("x"));
    f.fact(2, of_x(&["w1", "w2", "w3"]));
    f.fact(3, sized("b", 4, &[]));
    // b's build implements no ABI, so w3 stays and w2 moves instead.
    f.tick(1, &[sized("b", 4, &[])], of_x(&["w1", "w2", "w3"]));
    assert_eq!(f.s.assignments()["w3"], "a");
    assert_eq!(f.s.assignments()["w2"], "b");
    assert_eq!(f.s.returning().len(), 1);
}

#[test]
fn nodes_of_different_room_are_evened_out_for_their_room() {
    let mut f = Feed::hearing(&[]);
    f.fact(0, sized("a", 2, &[]));
    f.fact(0, sized("b", 8, &[]));
    for w in ["w1", "w2", "w3", "w4"] {
        f.run(1, w);
    }
    assert_eq!(f.s.assignments()["w1"], "a");
    assert_eq!(f.s.assignments()["w2"], "b");
    assert_eq!(f.s.assignments()["w3"], "a");
    assert_eq!(f.s.assignments()["w4"], "b");
    f.fact(2, sized("a", 2, &["w1", "w3"]));
    f.fact(2, sized("b", 8, &["w2", "w4"]));
    // a is full and b a quarter full: one moves, leaving a half full and b
    // three eighths full.
    f.tick(
        1,
        &[sized("b", 8, &["w2", "w4"])],
        sized("a", 2, &["w1", "w3"]),
    );
    assert_eq!(f.s.assignments()["w3"], "b");
    assert_eq!(f.s.assignments()["w1"], "a");
    assert_eq!(f.s.returning().len(), 1);
}

#[test]
fn group_members_are_not_moved_by_a_tick() {
    let mut f = Feed::hearing(&[]);
    f.fact(0, sized("a", 4, &[]));
    let g = pair("g", "m1", "m2");
    f.run_in(1, "m1", &g);
    f.run_in(1, "m2", &g);
    f.run(1, "w1");
    f.fact(2, sized("a", 4, &["m1", "m2", "w1"]));
    f.fact(3, sized("b", 4, &[]));
    f.tick(1, &[sized("b", 4, &[])], sized("a", 4, &["m1", "m2", "w1"]));
    // Only w1 may move, and it does: a has two, b one.
    assert_eq!(f.s.assignments()["w1"], "b");
    assert_eq!(f.s.groups()["g"]["m1"], "a");
    assert_eq!(f.s.groups()["g"]["m2"], "a");
}

#[test]
fn a_workload_waiting_to_go_back_is_not_moved_by_a_tick() {
    let mut f = Feed::hearing(&[]);
    f.fact(0, sized("a", 4, &[]));
    f.fact(0, sized("c", 4, &[]));
    f.run(1, "w1");
    f.run(1, "w9");
    f.run(1, "w3");
    // c held w9; it drains meaning to come back, and w9 goes to a.
    f.fact(2, sized("a", 4, &["w1", "w3"]));
    f.fact(2, sized("c", 4, &["w9"]));
    f.fact(
        3,
        NodeFact {
            every_ms: TABLE_EVERY_MICROS / 1000,
            ..leaving("c", &[])
        },
    );
    assert_eq!(f.s.assignments()["w9"], "a");
    f.fact(4, sized("a", 4, &["w1", "w9", "w3"]));
    f.fact(5, sized("b", 4, &[]));
    f.fact(
        5,
        NodeFact {
            every_ms: TABLE_EVERY_MICROS / 1000,
            ..leaving("c", &[])
        },
    );
    // a has three and b none: w9, the highest id, stays for c, and
    // w3 moves.
    f.tick(
        1,
        &[
            sized("b", 4, &[]),
            NodeFact {
                every_ms: TABLE_EVERY_MICROS / 1000,
                ..leaving("c", &[])
            },
        ],
        sized("a", 4, &["w1", "w9", "w3"]),
    );
    assert_eq!(f.s.assignments()["w3"], "b");
    assert_eq!(f.s.assignments()["w9"], "a");
    assert_eq!(f.s.assignments()["w1"], "a");
}

fn labelled_record(id: &str, on: &[(&str, &str)]) -> Vec<u8> {
    let mut record = SpecRecord::decode(&spec_record(id, WorkloadState::Running)).unwrap();
    record.spec.on = on
        .iter()
        .map(|(k, v)| (k.to_string(), v.to_string()))
        .collect();
    record.encode()
}

/// A fact of `node` with the labels `labels`.
fn labelled(node: &str, labels: &[(&str, &str)]) -> NodeFact {
    NodeFact {
        labels: labels
            .iter()
            .map(|(k, v)| (k.to_string(), v.to_string()))
            .collect(),
        ..fact(node)
    }
}

impl Feed {
    fn place(&mut self, at: u64, id: &str, on: &[(&str, &str)]) -> Vec<Record> {
        self.specs += 1;
        self.s
            .step(names::SPECS, self.specs - 1, at, &labelled_record(id, on))
            .unwrap()
    }
}

/// Nodes `a` and `b` in zone `x`, `c` in zone `y` and `d` from a build that
/// says no labels, all heard at time 0.
fn zoned() -> Feed {
    let mut f = Feed::hearing(&[]);
    f.fact(0, labelled("a", &[("zone", "x")]));
    f.fact(0, labelled("b", &[("zone", "x"), ("disk", "ssd")]));
    f.fact(0, labelled("c", &[("zone", "y")]));
    f.fact(0, fact("d"));
    f
}

#[test]
fn a_workload_that_lists_labels_goes_only_to_a_node_that_has_them() {
    let mut f = zoned();
    let x = [("zone", "x")];
    assert_eq!(f.place(1, "w1", &x), vec![f.assign("w1", Some("a"))]);
    assert_eq!(f.place(2, "w2", &x), vec![f.assign("w2", Some("b"))]);
    let ssd = [("disk", "ssd")];
    assert_eq!(f.place(3, "w3", &ssd), vec![f.assign("w3", Some("b"))]);
    assert_eq!(f.place(4, "w4", &x), vec![f.assign("w4", Some("a"))]);
    // a and b are full: nowhere else is in zone x, and d, which says
    // nothing, is not counted.
    assert_eq!(f.place(5, "w5", &x), vec![f.progress()]);
    let y = [("zone", "y")];
    assert_eq!(f.place(6, "w6", &y), vec![f.assign("w6", Some("c"))]);
    // Listing nothing, it goes to the least loaded node of any build.
    assert_eq!(f.run(7, "w7"), vec![f.assign("w7", Some("d"))]);
}

#[test]
fn new_labels_move_a_workload_and_a_node_that_loses_one_loses_it() {
    let mut f = zoned();
    assert_eq!(f.run(1, "w"), vec![f.assign("w", Some("a"))]);
    // a is in zone x: it stays.
    assert_eq!(f.place(2, "w", &[("zone", "x")]), vec![f.progress()]);
    assert_eq!(
        f.place(3, "w", &[("zone", "y")]),
        vec![f.assign("w", Some("c"))]
    );
    // c moves to zone z, so w has nowhere to go.
    assert_eq!(
        f.fact(4, labelled("c", &[("zone", "z")])),
        vec![f.assign("w", None)]
    );
    // A node in zone y joins and gets it.
    assert_eq!(
        f.fact(5, labelled("e", &[("zone", "y")])),
        vec![f.assign("w", Some("e"))]
    );
    // Labels dropped by a stop are forgotten.
    f.spec(6, "w", WorkloadState::Stopped);
    assert!(f.s.on.is_empty());
}

#[test]
fn a_scheduler_with_no_labels_snapshots_as_before() {
    let mut f = zoned();
    f.run(1, "w");
    let state = serde_json::to_string(&f.s).unwrap();
    assert!(!state.contains(r#""on""#), "{state}");
    f.place(2, "v", &[("zone", "x")]);
    let state = serde_json::to_string(&f.s).unwrap();
    assert!(state.contains(r#""on""#), "{state}");
}

const MIB: u64 = 1 << 20;

/// A fact of `node` saying it may use `memory` bytes, with room for four.
fn with_memory(node: &str, memory: u64, ids: &[&str]) -> NodeFact {
    NodeFact {
        max_workloads: 4,
        resources: crate::node::Resources {
            cores: None,
            memory_bytes: Some(memory),
            ..Default::default()
        },
        ..holding(node, ids)
    }
}

impl Feed {
    /// Runs `id` with its memory capped at `memory` bytes.
    fn capped(&mut self, at: u64, id: &str, memory: u64) -> Vec<Record> {
        self.specs += 1;
        let mut record = SpecRecord::decode(&spec_record(id, WorkloadState::Running)).unwrap();
        record.spec.limits.max_memory_bytes = memory;
        self.s
            .step(names::SPECS, self.specs - 1, at, &record.encode())
            .unwrap()
    }
}

#[test]
fn a_node_is_given_only_what_fits_in_the_memory_it_says_it_may_use() {
    let mut f = Feed::hearing(&[]);
    f.fact(0, with_memory("a", 200 * MIB, &[]));
    f.fact(
        0,
        NodeFact {
            max_workloads: 4,
            ..fact("b")
        },
    );
    // a is the lowest id with the least load, and 128 MiB fits in it.
    assert_eq!(
        f.capped(1, "w1", 128 * MIB),
        vec![f.assign("w1", Some("a"))]
    );
    // b is less loaded.
    assert_eq!(f.run(2, "w2"), vec![f.assign("w2", Some("b"))]);
    // A tie, and 64 MiB still fits in a beside w1.
    assert_eq!(f.run(3, "w3"), vec![f.assign("w3", Some("a"))]);
    // a is no fuller than b, but has 8 MiB left: b, which says nothing of
    // its memory, takes it.
    assert_eq!(f.run(4, "w4"), vec![f.assign("w4", Some("b"))]);
    assert_eq!(f.capped(5, "w5", 8 * MIB), vec![f.assign("w5", Some("a"))]);
}

#[test]
fn a_workload_too_big_for_every_node_waits_until_one_has_the_memory() {
    let mut f = Feed::hearing(&[]);
    f.fact(0, with_memory("a", 64 * MIB, &[]));
    assert_eq!(f.capped(1, "w", 128 * MIB), vec![f.progress()]);
    assert!(!f.s.assignments().contains_key("w"));
    // Back with more memory.
    assert_eq!(
        f.fact(2, with_memory("a", 256 * MIB, &[])),
        vec![f.assign("w", Some("a"))]
    );
    // A lower cap that fits counts as soon as the spec says so.
    let mut f = Feed::hearing(&[]);
    f.fact(0, with_memory("a", 64 * MIB, &[]));
    f.capped(1, "w", 128 * MIB);
    assert_eq!(f.capped(2, "w", 32 * MIB), vec![f.assign("w", Some("a"))]);
}

#[test]
fn what_a_node_holds_counts_against_its_memory() {
    let mut f = Feed::hearing(&[]);
    f.fact(0, with_memory("a", 128 * MIB, &[]));
    f.fact(0, with_memory("b", 1024 * MIB, &[]));
    // a took x by first claim, and has 64 MiB left.
    f.run(1, "x");
    f.fact(2, with_memory("a", 128 * MIB, &["x"]));
    f.fact(2, with_memory("b", 1024 * MIB, &[]));
    assert_eq!(f.s.assignments()["x"], "a");
    assert_eq!(f.capped(3, "y", 96 * MIB), vec![f.assign("y", Some("b"))]);
}

#[test]
fn a_node_back_with_less_memory_is_sent_back_what_fits() {
    let mut f = Feed::hearing(&[]);
    f.fact(0, with_memory("a", 1024 * MIB, &[]));
    f.fact(0, with_memory("b", 1024 * MIB, &[]));
    f.capped(1, "u", 512 * MIB);
    f.capped(2, "v", 128 * MIB);
    f.fact(3, with_memory("a", 1024 * MIB, &["u", "v"]));
    let leave = NodeFact {
        draining: true,
        returning: true,
        ..with_memory("a", 1024 * MIB, &[])
    };
    f.fact(4, leave);
    f.fact(5, with_memory("b", 1024 * MIB, &["u", "v"]));
    // Back with 256 MiB: u, the lower id, does not fit, and v does.
    assert_eq!(
        f.fact(6, with_memory("a", 256 * MIB, &[])),
        vec![f.back("v", "a")]
    );
    assert!(f.s.to_give_back()["a"].contains("u"));
}

#[test]
fn a_tick_moves_nothing_to_a_node_whose_memory_it_would_not_fit_in() {
    let small = |ids: &[&str]| NodeFact {
        resources: crate::node::Resources {
            cores: None,
            memory_bytes: Some(64 * MIB),
            ..Default::default()
        },
        ..sized("b", 4, ids)
    };
    let mut f = Feed::hearing(&[]);
    f.fact(0, sized("a", 4, &[]));
    for w in ["w1", "w2", "w3", "w4"] {
        assert_eq!(f.run(1, w), vec![f.assign(w, Some("a"))]);
    }
    let all = ["w1", "w2", "w3", "w4"];
    f.fact(2, sized("a", 4, &all));
    assert_eq!(f.fact(3, small(&[])), vec![]);
    // By count two would move, but b has room for one cap of 64 MiB.
    let out = f.tick(1, &[small(&[])], sized("a", 4, &all));
    let after = [("w1", "a"), ("w2", "a"), ("w3", "a"), ("w4", "b")];
    assert_eq!(out, vec![table_moving(4, &after, &["w4"])]);
}

#[test]
fn a_scheduler_that_has_seen_no_memory_snapshots_as_before() {
    let mut f = Feed::hearing(&["a"]);
    f.run(1, "w");
    let state = serde_json::to_string(&f.s).unwrap();
    assert!(!state.contains("memory"), "{state}");
    f.capped(2, "v", 128 * MIB);
    f.fact(3, with_memory("b", 256 * MIB, &[]));
    let state = serde_json::to_string(&f.s).unwrap();
    assert!(state.contains(r#""memory":{"v":134217728}"#), "{state}");
    assert!(state.contains(r#""memory_bytes":268435456"#), "{state}");
    let back = Scheduler::decode(&f.s.encode()).unwrap();
    assert_eq!(serde_json::to_string(&back).unwrap(), state);
}

/// Feeds a fact for each node, naming the machine it says.
fn on_machines(nodes: &[(&str, Option<&str>)]) -> Feed {
    let mut f = Feed::hearing(&[]);
    for (node, machine) in nodes {
        f.fact(
            0,
            NodeFact {
                machine: machine.map(str::to_owned),
                ..fact(node)
            },
        );
    }
    f
}

#[test]
fn a_group_is_spread_over_machines_where_room_allows() {
    // `b` is as idle as `c` and comes first, but shares `a`'s machine.
    let mut f = on_machines(&[("a", Some("m1")), ("b", Some("m1")), ("c", Some("m2"))]);
    let g = pair("g", "x", "y");
    f.run_in(1, "x", &g);
    let out = f.run_in(2, "y", &g);
    assert_eq!(out, vec![f.group("g", &[("x", "a"), ("y", "c")])]);
}

#[test]
fn a_group_shares_a_machine_when_no_other_has_room() {
    // Two members and one machine with room: one failure domain is better
    // than not running.
    let mut f = on_machines(&[("a", Some("m1")), ("b", Some("m1"))]);
    let g = pair("g", "x", "y");
    f.run_in(1, "x", &g);
    let out = f.run_in(2, "y", &g);
    assert_eq!(out, vec![f.group("g", &[("x", "a"), ("y", "b")])]);
}

#[test]
fn a_member_still_running_keeps_the_rest_off_its_machine() {
    let mut f = on_machines(&[("a", Some("m1")), ("b", Some("m1")), ("c", Some("m2"))]);
    f.fact(
        0,
        NodeFact {
            machine: Some("m1".to_owned()),
            ..holding("a", &["x"])
        },
    );
    let g = pair("g", "x", "y");
    f.run_in(1, "x", &g);
    let out = f.run_in(2, "y", &g);
    assert_eq!(out, vec![f.group("g", &[("x", "a"), ("y", "c")])]);
}

#[test]
fn nodes_that_say_no_machine_share_none() {
    // A build from before machines: placed by load alone, as before.
    let mut f = on_machines(&[("a", None), ("b", None), ("c", Some("m2"))]);
    let g = pair("g", "x", "y");
    f.run_in(1, "x", &g);
    let out = f.run_in(2, "y", &g);
    assert_eq!(out, vec![f.group("g", &[("x", "a"), ("y", "b")])]);
}

/// Feeds a fact for each node, naming its machine and its `zone`, if any.
fn in_zones(nodes: &[(&str, &str, Option<&str>)]) -> Feed {
    let mut f = Feed::hearing(&[]);
    for (node, machine, zone) in nodes {
        f.fact(
            0,
            NodeFact {
                machine: Some((*machine).to_owned()),
                labels: zone
                    .map(|z| [("zone".to_owned(), z.to_owned())].into())
                    .unwrap_or_default(),
                ..fact(node)
            },
        );
    }
    f
}

#[test]
fn a_group_spread_by_a_label_takes_another_value_before_another_machine() {
    // `b` is on another machine than `a` but in the same zone; `c` is in
    // another zone.
    let nodes = [
        ("a", "m1", Some("z1")),
        ("b", "m2", Some("z1")),
        ("c", "m3", Some("z2")),
    ];
    let mut f = in_zones(&nodes);
    let g = pair("g", "x", "y").spread_by("zone");
    f.run_in(1, "x", &g);
    let out = f.run_in(2, "y", &g);
    assert_eq!(out, vec![f.group("g", &[("x", "a"), ("y", "c")])]);
    // Without the label, another machine is enough.
    let mut f = in_zones(&nodes);
    let g = pair("g", "x", "y");
    f.run_in(1, "x", &g);
    let out = f.run_in(2, "y", &g);
    assert_eq!(out, vec![f.group("g", &[("x", "a"), ("y", "b")])]);
}

#[test]
fn a_group_in_one_value_still_leaves_the_machines_it_uses() {
    // One zone has room: the members share it, on two machines.
    let mut f = in_zones(&[
        ("a", "m1", Some("z1")),
        ("b", "m1", Some("z1")),
        ("c", "m2", Some("z1")),
    ]);
    let g = pair("g", "x", "y").spread_by("zone");
    f.run_in(1, "x", &g);
    let out = f.run_in(2, "y", &g);
    assert_eq!(out, vec![f.group("g", &[("x", "a"), ("y", "c")])]);
}

#[test]
fn a_node_without_the_spread_label_shares_no_value() {
    let mut f = in_zones(&[
        ("a", "m1", Some("z1")),
        ("b", "m2", Some("z1")),
        ("c", "m3", None),
    ]);
    let g = pair("g", "x", "y").spread_by("zone");
    f.run_in(1, "x", &g);
    let out = f.run_in(2, "y", &g);
    assert_eq!(out, vec![f.group("g", &[("x", "a"), ("y", "c")])]);
}

/// A fact of `node` whose build reads record level `reads`, or names none.
fn reading(node: &str, reads: Option<u32>) -> NodeFact {
    NodeFact {
        reads,
        ..fact(node)
    }
}

impl Feed {
    /// A running spec for `id` that says it needs record level `reads`.
    fn level(&mut self, at: u64, id: &str, reads: u32) -> Vec<Record> {
        let mut record = SpecRecord::decode(&spec_record(id, WorkloadState::Running)).unwrap();
        record.spec.reads = reads;
        self.specs += 1;
        self.s
            .step(names::SPECS, self.specs - 1, at, &record.encode())
            .unwrap()
    }
}

/// Node `a` reads level 2, `b` level 3 and `c` is from a build whose facts
/// name no level, all heard at time 0.
fn levelled() -> Feed {
    let mut f = Feed::hearing(&[]);
    f.fact(0, reading("a", Some(2)));
    f.fact(0, reading("b", Some(3)));
    f.fact(0, reading("c", None));
    f
}

#[test]
fn a_spec_that_needs_a_level_goes_only_to_a_node_that_reads_it() {
    let mut f = levelled();
    // a reads 2 and is least loaded.
    assert_eq!(f.level(1, "w1", 2), vec![f.assign("w1", Some("a"))]);
    // Level 3 is past a, and b is least loaded of the rest.
    assert_eq!(f.level(2, "w2", 3), vec![f.assign("w2", Some("b"))]);
    // A node that names no level is held back from none: b and c each
    // hold one now, and c sorts after b.
    assert_eq!(f.level(3, "w3", 3), vec![f.assign("w3", Some("c"))]);
    assert_eq!(f.level(4, "w4", 3), vec![f.assign("w4", Some("b"))]);
    assert_eq!(f.level(5, "w5", 3), vec![f.assign("w5", Some("c"))]);
    // b and c are full, and a, which has room, reads below it.
    assert_eq!(f.level(6, "w6", 3), vec![f.progress()]);
    // No level goes anywhere.
    assert_eq!(f.run(7, "w7"), vec![f.assign("w7", Some("a"))]);
}

#[test]
fn a_spec_that_comes_to_need_a_higher_level_moves_off_a_node_that_reads_less() {
    let mut f = Feed::hearing(&[]);
    f.fact(0, reading("a", Some(2)));
    assert_eq!(f.level(1, "w", 2), vec![f.assign("w", Some("a"))]);
    // Past every node that is heard: assigned nowhere rather than to one
    // that never claims it.
    assert_eq!(f.level(2, "w", 3), vec![f.assign("w", None)]);
    // a comes back upgraded and gets it.
    assert_eq!(
        f.fact(3, reading("a", Some(3))),
        vec![f.assign("w", Some("a"))]
    );
    // A level dropped by a stop is forgotten.
    f.spec(4, "w", WorkloadState::Stopped);
    assert!(f.s.reads.is_empty());
}

#[test]
fn a_scheduler_with_no_levelled_specs_snapshots_as_before() {
    let mut f = levelled();
    f.run(1, "w");
    let json = String::from_utf8(f.s.encode()).unwrap();
    assert!(!json.contains(r#""reads":{"#), "{json}");
    f.level(2, "w", 2);
    let json = String::from_utf8(f.s.encode()).unwrap();
    assert!(json.contains(r#""reads":{"w":2}"#), "{json}");
    let restored = Scheduler::decode(&f.s.encode()).unwrap();
    assert_eq!(restored, f.s);
}

#[test]
fn a_workload_a_node_leaves_to_a_newer_build_moves_to_another_node() {
    let mut f = Feed::hearing(&[]);
    f.fact(0, fact("a"));
    assert_eq!(f.run(1, "w"), vec![f.assign("w", Some("a"))]);
    f.fact(2, fact("b"));
    // a met a record its build does not read on w's streams: w goes to b,
    // and a is given none of it while it says so.
    let leaving = NodeFact {
        leaves: BTreeSet::from(["w".to_owned()]),
        ..fact("a")
    };
    assert_eq!(f.fact(3, leaving.clone()), vec![f.assign("w", Some("b"))]);
    assert_eq!(f.fact(4, leaving), vec![]);
    // A workload a leaves is not one it is kept from: v still goes to a,
    // the least loaded.
    assert_eq!(f.run(5, "v"), vec![f.assign("v", Some("a"))]);
    // Both leave w: it is assigned nowhere rather than to one that never
    // claims it.
    let b_leaving = NodeFact {
        leaves: BTreeSet::from(["w".to_owned()]),
        ..fact("b")
    };
    assert_eq!(f.fact(6, b_leaving), vec![f.assign("w", None)]);
    assert_eq!(f.s.assignments().get("w"), None);
}

#[test]
fn a_fact_that_leaves_nothing_reads_as_before() {
    let json = String::from_utf8(fact("a").encode()).unwrap();
    assert!(!json.contains("leaves"), "{json}");
    let leaving = NodeFact {
        leaves: BTreeSet::from(["w".to_owned()]),
        ..fact("a")
    };
    let json = String::from_utf8(leaving.encode()).unwrap();
    assert!(json.contains(r#""leaves":["w"]"#), "{json}");
    assert_eq!(NodeFact::decode(&leaving.encode()).unwrap(), leaving);
}

/// A fact of `node` saying it claims only system workloads (#395).
fn system_only(node: &str) -> NodeFact {
    NodeFact {
        claims: Claims::System,
        ..fact(node)
    }
}

#[test]
fn a_node_that_claims_system_workloads_gets_admission_and_no_user_workload() {
    let mut f = Feed::hearing(&[]);
    f.fact(0, system_only("core"));
    assert_eq!(
        f.run(1, names::ADMISSION),
        vec![f.assign(names::ADMISSION, Some("core"))]
    );
    // It has room for one more, but not for a user workload, which waits.
    assert_eq!(f.run(2, "w"), vec![f.progress()]);
    // A node that claims all joins and gets it.
    assert_eq!(f.fact(3, fact("n")), vec![f.assign("w", Some("n"))]);
}

#[test]
fn a_node_that_starts_claiming_system_workloads_only_loses_its_user_workloads() {
    let mut f = Feed::hearing(&[]);
    f.fact(0, fact("a"));
    assert_eq!(f.run(1, "w"), vec![f.assign("w", Some("a"))]);
    f.fact(2, fact("b"));
    // a restarts with --claims system: w goes to b.
    assert_eq!(f.fact(3, system_only("a")), vec![f.assign("w", Some("b"))]);
}

#[test]
fn a_scheduler_that_heard_no_system_node_snapshots_as_before() {
    let mut f = Feed::hearing(&[]);
    f.fact(0, fact("a"));
    f.run(1, "w");
    let state = serde_json::to_string(&f.s).unwrap();
    assert!(!state.contains(r#""claims""#), "{state}");
    f.fact(2, system_only("b"));
    let state = serde_json::to_string(&f.s).unwrap();
    assert!(state.contains(r#""claims":"system""#), "{state}");
}

#[test]
fn a_node_that_claims_what_is_placed_on_its_labels_gets_only_that_tenant() {
    let mut f = Feed::hearing(&[]);
    // a is kept for tenant-a; b claims all.
    f.fact(
        0,
        NodeFact {
            claims: Claims::Labelled,
            ..labelled("a", &[("trust", "tenant-a"), ("arch", "x86_64")])
        },
    );
    f.fact(0, labelled("b", &[("arch", "x86_64")]));
    let tenant_a = [("trust", "tenant-a")];
    assert_eq!(f.place(1, "a1", &tenant_a), vec![f.assign("a1", Some("a"))]);
    // a is the less loaded, but neither a workload that lists nothing nor a
    // system workload goes there.
    assert_eq!(f.run(2, "w1"), vec![f.assign("w1", Some("b"))]);
    assert_eq!(
        f.run(3, names::ADMISSION),
        vec![f.assign(names::ADMISSION, Some("b"))]
    );
    // Another tenant's workload waits: no node has its label.
    assert_eq!(
        f.place(4, "b1", &[("trust", "tenant-b")]),
        vec![f.progress()]
    );
    let state = serde_json::to_string(&f.s).unwrap();
    assert!(state.contains(r#""claims":"labelled""#), "{state}");
}

/// A holder's word on a change is on the facts stream too. It is no node's
/// fact, and places nothing.
#[test]
fn a_change_fact_is_passed_over() {
    let fact = crate::spec::ChangeFact {
        workload: "a".to_owned(),
        record: 1,
        epoch: 1,
        found: crate::spec::ChangeFound::Ready(5),
    };
    let mut scheduler = Scheduler::default();
    let found = scheduler.step(names::FACTS, 0, 1, &fact.encode());
    assert_eq!(found, Ok(Vec::new()));
    assert_eq!(scheduler, Scheduler::default());
}

#[test]
fn a_removed_workload_is_unassigned_and_frees_its_slot() {
    let mut f = Feed::hearing(&["a"]);
    assert_eq!(f.run(1, "w1"), vec![f.assign("w1", Some("a"))]);
    assert_eq!(f.run(2, "w2"), vec![f.assign("w2", Some("a"))]);
    // Node `a` is full (max_workloads = 2), so w3 waits.
    assert_eq!(f.run(3, "w3"), vec![f.progress()]);
    // Removing w1 unassigns it and frees its slot for w3.
    let out = f.spec(4, "w1", WorkloadState::Removed);
    assert_eq!(out, vec![f.assign("w1", None), f.assign("w3", Some("a"))]);
}
