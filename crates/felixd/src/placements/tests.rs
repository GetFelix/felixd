use std::collections::{BTreeMap, BTreeSet};

use felixd_agent::replay::Simulated;
use felixd_core::replay::{Initial, Start};
use felixd_core::schedule::placements::{
    CapacitySummary, Placements, Scenario, SyntheticNode, moved,
};
use felixd_core::schedule::{Change, Record};

use super::{json, render};

fn assign(p: &mut Placements, workload: &str, node: &str) {
    p.fold(&Record {
        specs: 0,
        change: Change::Assign {
            workload: workload.into(),
            node: Some(node.into()),
        },
    });
}

fn simulated(recorded: Placements, candidate: Placements, rejected: u64) -> Simulated {
    Simulated {
        from: 3,
        end: 40,
        start: Start::Initial(Initial::NoSnapshot),
        moved: moved(&recorded, &candidate),
        recorded,
        candidate,
        rejected,
        capacity: CapacitySummary::default(),
        scenario: Scenario::default(),
    }
}

#[test]
fn a_policy_that_moves_workloads_lists_them_and_the_load_on_each_node() {
    let mut recorded = Placements::default();
    assign(&mut recorded, "a", "n1");
    assign(&mut recorded, "b", "n1");
    let mut candidate = recorded.clone();
    assign(&mut candidate, "b", "n2");
    let printed = render(&simulated(recorded, candidate, 2), Some("policy.wasm"));
    assert_eq!(
        printed,
        "module policy.wasm over inputs 3 below 40: 1 of 2 workloads placed elsewhere\n\
         \x20 b: n1 -> n2\n\
         it rejected 2 inputs\n\
         NODE  RECORDED  CANDIDATE\n\
         n1           2          1\n\
         n2           0          1\n"
    );
}

#[test]
fn the_same_policy_places_everything_as_recorded() {
    let mut recorded = Placements::default();
    assign(&mut recorded, "a", "n1");
    let printed = render(&simulated(recorded.clone(), recorded, 0), None);
    assert!(
        printed.starts_with(
            "the scheduler's own module over inputs 3 below 40: all 1 workloads placed as \
             recorded\n"
        ),
        "{printed}"
    );
}

#[test]
fn scenario_and_capacity_summary_render_in_text_and_json() {
    let mut recorded = Placements::default();
    assign(&mut recorded, "w0", "n1");
    assign(&mut recorded, "w1", "n2");
    let mut candidate = Placements::default();
    assign(&mut candidate, "w0", "n3");
    assign(&mut candidate, "w1", "n2");

    let scenario = Scenario {
        drop_nodes: BTreeSet::from(["n1".to_owned()]),
        add_nodes: vec![SyntheticNode::parse("n3:max=2,cpu=4,mem=8GiB").unwrap()],
        extra_workloads: 1,
        extra_memory_bytes: Some(128 * 1024 * 1024),
    };
    let wanted: BTreeSet<String> = ["w0", "w1", "sim-extra-0"]
        .into_iter()
        .map(str::to_owned)
        .collect();
    let capacities = BTreeMap::from([("n2".to_owned(), 1), ("n3".to_owned(), 2)]);
    let capacity = CapacitySummary::compute(&recorded, &candidate, &wanted, &capacities, &scenario);
    let sim = Simulated {
        from: 0,
        end: 12,
        start: Start::Initial(Initial::NoSnapshot),
        moved: moved(&recorded, &candidate),
        recorded,
        candidate,
        rejected: 0,
        capacity,
        scenario,
    };

    let printed = render(&sim, None);
    assert!(
        printed.contains(
            "scenario: drop-node=[n1], add-node=[n3(max=2)], extra-workloads=1 (128 MiB each)\n"
        ),
        "{printed}"
    );
    assert!(
        printed.contains(
            "capacity: 2/3 placed, 1 unplaceable, 1 moved, headroom 1/3, max per node 1\n"
        ),
        "{printed}"
    );
    assert!(printed.contains("unplaceable: sim-extra-0\n"), "{printed}");
    assert!(printed.contains("[dropped]"), "{printed}");
    assert!(printed.contains("[added]"), "{printed}");

    let parsed: serde_json::Value = serde_json::from_str(&json(&sim, None)).unwrap();
    assert_eq!(parsed["capacity"]["wanted"], 3);
    assert_eq!(parsed["capacity"]["placed"], 2);
    assert_eq!(
        parsed["capacity"]["unplaceable"],
        serde_json::json!(["sim-extra-0"])
    );
    assert_eq!(parsed["capacity"]["total_capacity"], 3);
    assert_eq!(parsed["capacity"]["total_headroom"], 1);
    assert_eq!(parsed["capacity"]["max_per_node"], 1);
    assert_eq!(parsed["capacity"]["nodes"]["n1"]["dropped"], true);
    assert_eq!(parsed["capacity"]["nodes"]["n3"]["added"], true);
    assert_eq!(parsed["scenario"]["extra_workloads"], 1);
}
