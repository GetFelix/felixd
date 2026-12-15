use super::*;

#[test]
fn node_info_round_trips() {
    let info = NodeInfo {
        abi: None,
        version: "0.0.0".into(),
        max_workloads: 4,
        held: 1,
        draining: None,
        blocked: false,
        assignments: None,
        serves: BTreeSet::new(),
    };
    assert_eq!(NodeInfo::decode(&info.encode()), Ok(info.clone()));
    // Not draining is written as before the field.
    let older = br#"{"format":1,"value":{"version":"0.0.0","max_workloads":4,"held":1}}"#;
    assert_eq!(info.encode(), older);
    let draining = NodeInfo {
        draining: Some(7),
        ..info.clone()
    };
    assert_eq!(NodeInfo::decode(&draining.encode()), Ok(draining));
    let read = NodeInfo {
        assignments: Some(912),
        ..info
    };
    let bytes = read.encode();
    assert!(String::from_utf8_lossy(&bytes).contains(r#""assignments":912"#));
    assert_eq!(NodeInfo::decode(&bytes), Ok(read));
}

#[test]
fn only_an_acknowledgement_of_this_mark_counts() {
    let info = |draining| NodeInfo {
        abi: None,
        version: "0.0.0".into(),
        max_workloads: 4,
        held: 0,
        draining,
        blocked: false,
        assignments: None,
        serves: BTreeSet::new(),
    };
    let mark = Drain {
        nonce: 9,
        returning: false,
    };
    assert!(acknowledges(Some(&info(Some(9))), Some(&mark)));
    // Left from an earlier drain.
    assert!(!acknowledges(Some(&info(Some(8))), Some(&mark)));
    assert!(!acknowledges(Some(&info(None)), Some(&mark)));
    assert!(!acknowledges(None, Some(&mark)));
    assert!(!acknowledges(Some(&info(Some(9))), None));
    assert!(!acknowledges(
        Some(&info(Some(0))),
        Some(&Drain {
            nonce: 0,
            returning: false
        })
    ));
}

#[test]
fn a_drain_mark_round_trips_and_refuses_another_format() {
    let mark = Drain {
        nonce: 3,
        returning: false,
    };
    assert_eq!(Drain::decode(&mark.encode()), Ok(mark));
    assert_eq!(
        Drain::decode(br#"{"format": 1, "value": {}}"#),
        Ok(Drain {
            nonce: 0,
            returning: false
        })
    );
    assert!(Drain::decode(br#"{"format": 2, "value": {}}"#).is_err());
}

#[test]
fn a_node_takes_work_only_with_room_undrained_and_able_to_claim() {
    let info = NodeInfo {
        abi: None,
        version: "0.0.0".into(),
        max_workloads: 2,
        held: 1,
        draining: None,
        blocked: false,
        assignments: None,
        serves: BTreeSet::new(),
    };
    assert!(info.takes_work());
    assert!(
        !NodeInfo {
            held: 2,
            ..info.clone()
        }
        .takes_work()
    );
    assert!(
        !NodeInfo {
            draining: Some(3),
            ..info.clone()
        }
        .takes_work()
    );
    let blocked = NodeInfo {
        blocked: true,
        ..info
    };
    assert!(!blocked.takes_work());
    assert_eq!(NodeInfo::decode(&blocked.encode()), Ok(blocked));
}

#[test]
fn a_node_takes_a_pinned_workload_only_of_its_abi() {
    let none = BTreeSet::new();
    let info = NodeInfo {
        abi: Some("felixd-1/wasmtime-50.0.0/x86_64".into()),
        version: "0.0.0".into(),
        max_workloads: 4,
        held: 1,
        draining: None,
        blocked: false,
        assignments: None,
        serves: BTreeSet::new(),
    };
    let bytes = info.encode();
    assert!(String::from_utf8_lossy(&bytes).contains(r#""abi":"felixd-1/wasmtime-50.0.0/x86_64""#));
    assert_eq!(NodeInfo::decode(&bytes), Ok(info.clone()));
    assert!(info.takes(None, &none));
    assert!(info.takes(Some("felixd-1/wasmtime-50.0.0/x86_64"), &none));
    assert!(!info.takes(Some("felixd-1/wasmtime-50.0.0/aarch64"), &none));
    // A build before the field takes no pinned workload.
    let older = NodeInfo {
        abi: None,
        ..info.clone()
    };
    assert!(older.takes(None, &none));
    assert!(!older.takes(Some("felixd-1/wasmtime-50.0.0/x86_64"), &none));
    // Full, it takes nothing.
    let full = NodeInfo { held: 4, ..info };
    assert!(!full.takes(None, &none));
}

#[test]
fn a_node_takes_a_workload_only_if_it_performs_every_kind_it_binds() {
    let now = "felixd:time/now@0.1.0".to_owned();
    let fetch = "felixd:http/fetch@0.1.0".to_owned();
    let info = NodeInfo {
        serves: BTreeSet::from([now.clone()]),
        version: "0.0.0".into(),
        max_workloads: 4,
        held: 1,
        draining: None,
        blocked: false,
        assignments: None,
        abi: None,
    };
    let bytes = info.encode();
    assert!(String::from_utf8_lossy(&bytes).contains(r#""serves":["felixd:time/now@0.1.0"]"#));
    assert_eq!(NodeInfo::decode(&bytes), Ok(info.clone()));
    assert!(info.takes(None, &BTreeSet::new()));
    assert!(info.takes(None, &BTreeSet::from([now.clone()])));
    assert!(!info.takes(None, &BTreeSet::from([now.clone(), fetch])));
    // A build before the field, or one that performs none, reads the same
    // and takes no workload that binds a kind.
    let older = NodeInfo {
        serves: BTreeSet::new(),
        ..info.clone()
    };
    assert!(!String::from_utf8_lossy(&older.encode()).contains("serves"));
    assert!(older.takes(None, &BTreeSet::new()));
    assert!(!older.takes(None, &BTreeSet::from([now.clone()])));
    // Full, it takes nothing.
    let full = NodeInfo { held: 4, ..info };
    assert!(!full.takes(None, &BTreeSet::from([now])));
}
