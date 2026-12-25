use super::*;

#[test]
fn streams_are_named_after_the_workload() {
    assert_eq!(output_stream("counter-1"), "wl.counter-1.out");
    assert_eq!(snapshot_stream("counter-1"), "wl.counter-1.snap");
    assert_eq!(merge_stream("counter-1"), "wl.counter-1.merge");
    assert!(is_output_stream("wl.counter-1.out"));
    assert_eq!(output_of("wl.counter-1.out"), Some("counter-1"));
    assert_eq!(output_of("wl.counter-1.snap"), None);
    for other in ["in", "wl.counter-1.snap", "wl..out", "wl.Up.out"] {
        assert!(!is_output_stream(other), "{other}");
    }
}

#[test]
fn ids_are_checked() {
    assert!(validate_id("a").is_ok());
    assert!(validate_id("fraud-score-7").is_ok());
    assert!(validate_id(&"a".repeat(64)).is_ok());
    for bad in [
        "",
        "Upper",
        "has.dot",
        "has space",
        "slash/",
        &"a".repeat(65),
    ] {
        assert_eq!(validate_id(bad), Err(InvalidId), "{bad:?}");
    }
}

#[test]
fn system_streams_live_in_their_own_namespace() {
    for stream in [SPECS, INTAKE, FACTS] {
        assert_eq!(namespace_of("prod", stream), "prod.sys", "{stream}");
    }
    for stream in ["in", "wl.admission.out", "wl.scheduler.out", "system"] {
        assert_eq!(namespace_of("prod", stream), "prod", "{stream}");
    }
}

#[test]
fn a_system_namespace_is_not_a_workload_namespace() {
    assert!(validate_namespace("prod").is_ok());
    assert!(validate_namespace("a.b").is_ok());
    assert!(validate_namespace("sysx").is_ok());
    for bad in ["", "prod.sys", ".sys", "a.sys.sys"] {
        assert!(validate_namespace(bad).is_err(), "{bad:?}");
    }
    // The system namespace of any workload namespace is itself refused.
    assert!(validate_namespace(&system_namespace("prod")).is_err());
}

#[test]
fn every_state_name_has_a_row_in_the_state_classes_table() {
    let design = include_str!("../../../../docs/design.md");
    let table = design
        .split("### State classes")
        .nth(1)
        .and_then(|rest| rest.split("\n### ").next())
        .expect("design.md has a State classes section");
    for name in [
        WORKLOADS, LEASES, EPOCHS, NODES, MODULES, DRAINS, SPECS, FACTS, INTAKE,
    ] {
        assert!(table.contains(&format!("`{name}`")), "no row for {name}");
    }
}

#[test]
fn a_holder_writes_the_streams_named_for_its_workload() {
    assert_eq!(
        held_streams("w7"),
        [
            output_stream("w7"),
            merge_stream("w7"),
            placed_stream("w7"),
            snapshot_stream("w7"),
            response_stream("w7"),
            archive_stream("w7"),
            calls_stream("w7"),
        ]
    );
}
