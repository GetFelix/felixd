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
