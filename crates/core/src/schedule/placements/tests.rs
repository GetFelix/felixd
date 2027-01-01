use std::collections::BTreeMap;

use super::*;

fn record(change: Change) -> Record {
    Record { specs: 0, change }
}

fn assign(workload: &str, node: Option<&str>) -> Record {
    record(Change::Assign {
        workload: workload.into(),
        node: node.map(Into::into),
    })
}

fn map(pairs: &[(&str, &str)]) -> BTreeMap<String, String> {
    pairs
        .iter()
        .map(|(a, b)| ((*a).to_owned(), (*b).to_owned()))
        .collect()
}

#[test]
fn records_fold_in_order_and_a_table_replaces_what_came_before() {
    let mut p = Placements::default();
    p.fold(&assign("a", Some("n1")));
    p.fold(&assign("b", Some("n1")));
    p.fold(&assign("b", None));
    p.fold(&record(Change::Return {
        workload: "c".into(),
        node: "n2".into(),
    }));
    p.fold(&record(Change::Progress));
    assert_eq!(p.placed(), map(&[("a", "n1"), ("c", "n2")]));
    p.fold(&record(Change::Table {
        assignments: map(&[("d", "n3")]),
        returning: Default::default(),
        groups: [("g".to_owned(), map(&[("e", "n1")]))].into(),
    }));
    assert_eq!(p.placed(), map(&[("d", "n3"), ("e", "n1")]));
    // An empty group record withdraws the group.
    p.fold(&record(Change::Group {
        group: "g".into(),
        members: BTreeMap::new(),
    }));
    assert_eq!(p.placed(), map(&[("d", "n3")]));
}

#[test]
fn moved_names_each_workload_placed_differently_and_per_node_counts() {
    let mut before = Placements::default();
    before.fold(&assign("a", Some("n1")));
    before.fold(&assign("b", Some("n1")));
    before.fold(&assign("c", Some("n2")));
    let mut after = before.clone();
    after.fold(&assign("b", Some("n2")));
    after.fold(&assign("c", None));
    after.fold(&assign("d", Some("n3")));
    let found = moved(&before, &after);
    let found: Vec<_> = found
        .iter()
        .map(|m| (m.workload.as_str(), m.from.as_deref(), m.to.as_deref()))
        .collect();
    assert_eq!(
        found,
        [
            ("b", Some("n1"), Some("n2")),
            ("c", Some("n2"), None),
            ("d", None, Some("n3")),
        ]
    );
    assert!(moved(&before, &before).is_empty());
    let counts: Vec<_> = per_node(&after).into_iter().collect();
    assert_eq!(
        counts,
        [
            ("n1".to_owned(), 1),
            ("n2".to_owned(), 1),
            ("n3".to_owned(), 1)
        ]
    );
}

#[test]
fn synthetic_node_parses_options_and_rejects_bad_specs() {
    let bare = SyntheticNode::parse("n4").unwrap();
    assert_eq!(bare.id, "n4");
    assert_eq!(bare.max_workloads, DEFAULT_SYNTHETIC_MAX_WORKLOADS);
    assert_eq!(bare.cores, None);
    assert_eq!(bare.memory_bytes, None);
    assert!(bare.labels.is_empty());

    let full = SyntheticNode::parse(
        "gpu-1:max_workloads=128,cpu=32,mem=64GiB,labels=zone=us-east;tier=gpu,abi=felixd-1/wasmtime-50.0.5/x86_64",
    )
    .unwrap();
    assert_eq!(full.id, "gpu-1");
    assert_eq!(full.max_workloads, 128);
    assert_eq!(full.cores, Some(32));
    assert_eq!(full.memory_bytes, Some(64 * 1024 * 1024 * 1024));
    assert_eq!(full.labels.get("zone").map(String::as_str), Some("us-east"));
    assert_eq!(full.labels.get("tier").map(String::as_str), Some("gpu"));
    assert_eq!(full.abi.as_deref(), Some("felixd-1/wasmtime-50.0.5/x86_64"));

    // Plain integer mem is MiB.
    let mib = SyntheticNode::parse("n5:mem=4096").unwrap();
    assert_eq!(mib.memory_bytes, Some(4096 * 1024 * 1024));

    assert!(SyntheticNode::parse("").is_err());
    assert!(SyntheticNode::parse("n5:max=0").is_err());
    assert!(SyntheticNode::parse("n5:mem=0").is_err());
    assert!(SyntheticNode::parse("n5:bogus=1").is_err());
}

fn node_input(offset: u64, ts: u64, id: &str, max_workloads: usize) -> SimInput {
    let fact = SyntheticNode {
        id: id.to_owned(),
        max_workloads,
        cores: Some(4),
        memory_bytes: Some(8 << 30),
        labels: Labels::new(),
        abi: None,
    }
    .to_fact(None, &BTreeSet::new());
    SimInput {
        stream: names::FACTS.to_owned(),
        offset,
        timestamp_micros: ts,
        payload: fact.encode(),
    }
}

fn workload_input(offset: u64, ts: u64, id: &str) -> SimInput {
    let mut rec = Scenario {
        extra_workloads: 1,
        ..Scenario::default()
    }
    .extra_spec_records(None)
    .pop()
    .unwrap();
    rec.id = id.to_owned();
    rec.spec.inputs = vec![names::input_stream(id)];
    rec.spec.output = names::output_stream(id);
    SimInput {
        stream: names::SPECS.to_owned(),
        offset,
        timestamp_micros: ts,
        payload: rec.encode(),
    }
}

#[test]
fn simulate_drop_node_evacuates_when_headroom_exists_and_flags_unplaceable_when_full() {
    // Two nodes with capacity 3 each, 4 workloads -> 2 per node as recorded.
    let mut inputs = vec![
        node_input(0, 1_000_000, "n1", 3),
        node_input(1, 1_000_000, "n2", 3),
    ];
    for i in 0..4 {
        inputs.push(workload_input(i as u64, 2_000_000, &format!("w-{i}")));
    }

    // Dropping n1 leaves n2 (capacity 3) for 4 workloads -> 3 placed, 1 unplaceable.
    let drop_one = Scenario {
        drop_nodes: BTreeSet::from(["n1".to_owned()]),
        ..Scenario::default()
    };
    let sim = simulate(&inputs, &drop_one, None).unwrap();
    assert_eq!(sim.capacity.wanted, 4);
    assert_eq!(sim.capacity.placed, 3);
    assert_eq!(sim.capacity.unplaceable.len(), 1);
    assert_eq!(sim.capacity.total_capacity, 3);
    assert_eq!(sim.capacity.total_headroom, 0);
    assert_eq!(sim.capacity.max_per_node, 3);
    assert!(sim.capacity.nodes["n1"].dropped);
    assert_eq!(sim.capacity.nodes["n1"].candidate, 0);
    assert_eq!(sim.capacity.nodes["n2"].candidate, 3);
    assert!(!sim.moved.is_empty());

    // Dropping n1 AND adding n3 (capacity 4) -> all 4 workloads placed with headroom 3.
    let drop_and_add = Scenario {
        drop_nodes: BTreeSet::from(["n1".to_owned()]),
        add_nodes: vec![SyntheticNode::parse("n3:max=4,cpu=8,mem=16GiB").unwrap()],
        ..Scenario::default()
    };
    let sim = simulate(&inputs, &drop_and_add, None).unwrap();
    assert_eq!(sim.capacity.wanted, 4);
    assert_eq!(sim.capacity.placed, 4);
    assert!(sim.capacity.unplaceable.is_empty());
    assert_eq!(sim.capacity.total_capacity, 7);
    assert_eq!(sim.capacity.total_headroom, 3);
    assert!(sim.capacity.nodes["n3"].added);
}

#[test]
fn simulate_extra_workloads_measures_capacity_headroom_and_saturation() {
    let inputs = vec![
        node_input(0, 1_000_000, "n1", 4),
        node_input(1, 1_000_000, "n2", 4),
        workload_input(0, 2_000_000, "w-0"),
        workload_input(1, 2_000_000, "w-1"),
    ];
    // Total capacity = 8, baseline = 2 workloads (6 headroom).
    // Adding 8 extra workloads -> 10 wanted, 8 placed, 2 unplaceable, 0 headroom.
    let scenario = Scenario {
        extra_workloads: 8,
        ..Scenario::default()
    };
    let sim = simulate(&inputs, &scenario, None).unwrap();
    assert_eq!(sim.capacity.wanted, 10);
    assert_eq!(sim.capacity.placed, 8);
    assert_eq!(sim.capacity.unplaceable.len(), 2);
    assert_eq!(sim.capacity.total_capacity, 8);
    assert_eq!(sim.capacity.total_headroom, 0);
    assert_eq!(sim.capacity.max_per_node, 4);
}
