use felixd_agent::replay::Simulated;
use felixd_core::replay::{Initial, Start};
use felixd_core::schedule::placements::{Placements, moved};
use felixd_core::schedule::{Change, Record};

use super::render;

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
