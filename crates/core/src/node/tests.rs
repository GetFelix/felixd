use super::*;

static NO_NAMES: std::sync::LazyLock<GuestNames> = std::sync::LazyLock::new(GuestNames::default);

#[test]
fn node_info_round_trips() {
    let info = NodeInfo {
        claims: Default::default(),
        alarms: Default::default(),
        machine: None,
        resources: Default::default(),
        labels: Default::default(),
        abi: None,
        version: "0.0.0".into(),
        max_workloads: 4,
        held: 1,
        draining: None,
        blocked: false,
        assignments: None,
        serves: BTreeSet::new(),
        reads: 0,
    };
    assert_eq!(NodeInfo::decode(&info.encode()), Ok(info.clone()));
    // Not draining is written as before the field.
    let older = br#"{"format":1,"value":{"version":"0.0.0","max_workloads":4,"held":1}}"#;
    assert_eq!(info.encode(), older);
    let draining = NodeInfo {
        machine: None,
        draining: Some(7),
        ..info.clone()
    };
    assert_eq!(NodeInfo::decode(&draining.encode()), Ok(draining));
    let read = NodeInfo {
        machine: None,
        assignments: Some(912),
        ..info.clone()
    };
    let bytes = read.encode();
    assert!(String::from_utf8_lossy(&bytes).contains(r#""assignments":912"#));
    assert_eq!(NodeInfo::decode(&bytes), Ok(read));
    let sized = NodeInfo {
        machine: None,
        resources: Resources {
            cores: Some(8),
            memory_bytes: None,
            ..Resources::default()
        },
        ..info.clone()
    };
    let bytes = sized.encode();
    assert!(
        String::from_utf8_lossy(&bytes).contains(r#""resources":{"cores":8}"#),
        "{}",
        String::from_utf8_lossy(&bytes)
    );
    assert_eq!(NodeInfo::decode(&bytes), Ok(sized));

    let topology = NodeInfo {
        machine: None,
        resources: Resources {
            cores: Some(64),
            memory_bytes: Some(256 << 30),
            numa_nodes: Some(2),
            accelerators: vec![Accelerator {
                kind: "gpu".into(),
                vendor: Some("10de".into()),
                device: Some("2330".into()),
                count: 8,
            }],
        },
        ..info
    };
    let bytes = topology.encode();
    let json = String::from_utf8_lossy(&bytes);
    assert!(json.contains(r#""numa_nodes":2"#), "{json}");
    assert!(
        json.contains(
            r#""accelerators":[{"kind":"gpu","vendor":"10de","device":"2330","count":8}]"#
        ),
        "{json}"
    );
    assert_eq!(NodeInfo::decode(&bytes), Ok(topology));
}

#[test]
fn only_an_acknowledgement_of_this_mark_counts() {
    let info = |draining| NodeInfo {
        claims: Default::default(),
        alarms: Default::default(),
        machine: None,
        resources: Default::default(),
        labels: Default::default(),
        abi: None,
        version: "0.0.0".into(),
        max_workloads: 4,
        held: 0,
        draining,
        blocked: false,
        assignments: None,
        serves: BTreeSet::new(),
        reads: 0,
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
        claims: Default::default(),
        alarms: Default::default(),
        machine: None,
        resources: Default::default(),
        labels: Default::default(),
        abi: None,
        version: "0.0.0".into(),
        max_workloads: 2,
        held: 1,
        draining: None,
        blocked: false,
        assignments: None,
        serves: BTreeSet::new(),
        reads: 0,
    };
    assert!(info.takes_work());
    assert!(
        !NodeInfo {
            machine: None,
            held: 2,
            ..info.clone()
        }
        .takes_work()
    );
    assert!(
        !NodeInfo {
            machine: None,
            draining: Some(3),
            ..info.clone()
        }
        .takes_work()
    );
    let blocked = NodeInfo {
        machine: None,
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
        claims: Default::default(),
        alarms: Default::default(),
        machine: None,
        resources: Default::default(),
        labels: Default::default(),
        abi: Some("felixd-1/wasmtime-50.0.0/x86_64".into()),
        version: "0.0.0".into(),
        max_workloads: 4,
        held: 1,
        draining: None,
        blocked: false,
        assignments: None,
        serves: BTreeSet::new(),
        reads: 0,
    };
    let bytes = info.encode();
    assert!(String::from_utf8_lossy(&bytes).contains(r#""abi":"felixd-1/wasmtime-50.0.0/x86_64""#));
    assert_eq!(NodeInfo::decode(&bytes), Ok(info.clone()));
    assert!(info.takes(needs(None, &none)));
    assert!(info.takes(needs(Some("felixd-1/wasmtime-50.0.0/x86_64"), &none)));
    assert!(!info.takes(needs(Some("felixd-1/wasmtime-50.0.0/aarch64"), &none)));
    // A build before the field takes no pinned workload.
    let older = NodeInfo {
        machine: None,
        abi: None,
        ..info.clone()
    };
    assert!(older.takes(needs(None, &none)));
    assert!(!older.takes(needs(Some("felixd-1/wasmtime-50.0.0/x86_64"), &none)));
    // Full, it takes nothing.
    let full = NodeInfo { held: 4, ..info };
    assert!(!full.takes(needs(None, &none)));
}

#[test]
fn a_node_takes_a_workload_only_if_it_performs_every_kind_it_binds() {
    let now = "felixd:time/now@0.1.0".to_owned();
    let fetch = "felixd:http/fetch@0.1.0".to_owned();
    let info = NodeInfo {
        claims: Default::default(),
        alarms: Default::default(),
        machine: None,
        resources: Default::default(),
        labels: Default::default(),
        serves: BTreeSet::from([now.clone()]),
        reads: 0,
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
    assert!(info.takes(needs(None, &BTreeSet::new())));
    assert!(info.takes(needs(None, &BTreeSet::from([now.clone()]))));
    assert!(!info.takes(needs(None, &BTreeSet::from([now.clone(), fetch]))));
    // A build before the field, or one that performs none, reads the same
    // and takes no workload that binds a kind.
    let older = NodeInfo {
        machine: None,
        serves: BTreeSet::new(),
        reads: 0,
        ..info.clone()
    };
    assert!(!String::from_utf8_lossy(&older.encode()).contains("serves"));
    assert!(older.takes(needs(None, &BTreeSet::new())));
    assert!(!older.takes(needs(None, &BTreeSet::from([now.clone()]))));
    // Full, it takes nothing.
    let full = NodeInfo { held: 4, ..info };
    assert!(!full.takes(needs(None, &BTreeSet::from([now]))));
}

#[test]
fn a_node_is_behind_a_level_only_if_its_entry_says_it_reads_less() {
    let at = |reads| {
        NodeInfo {
            claims: Default::default(),
            alarms: Default::default(),
            machine: None,
            resources: Default::default(),
            labels: Default::default(),
            abi: None,
            version: format!("0.{reads}.0"),
            max_workloads: 4,
            held: 0,
            draining: None,
            blocked: false,
            assignments: None,
            serves: BTreeSet::new(),
            reads,
        }
        .encode()
    };
    let (old, new) = (at(0), at(READS));
    // A level is written only when not 0, so an older entry reads as 0.
    assert!(!String::from_utf8_lossy(&old).contains("reads"));
    assert!(String::from_utf8_lossy(&new).contains(&format!(r#""reads":{READS}"#)));
    let newer_format = br#"{"format":2,"value":{}}"#.to_vec();
    let garbage = b"not json".to_vec();
    let entries = [
        ("c", new.as_slice()),
        ("b", old.as_slice()),
        ("a", garbage.as_slice()),
        ("d", newer_format.as_slice()),
    ];
    assert_eq!(
        behind(entries, 1),
        [
            ("a".to_owned(), "an unreadable entry".to_owned()),
            ("b".to_owned(), "0.0.0".to_owned()),
        ]
    );
    assert_eq!(behind([("b", old.as_slice())], 0), []);
    // Ahead of a level: one that says it reads more, or an entry of a newer
    // format. A garbled entry says nothing of its build.
    assert_eq!(
        ahead(entries, READS - 1),
        [
            ("c".to_owned(), format!("0.{READS}.0")),
            ("d".to_owned(), "a newer entry format".to_owned()),
        ]
    );
    assert_eq!(
        ahead(entries, READS),
        [("d".to_owned(), "a newer entry format".to_owned())]
    );
}

/// What a workload pinned to `abi` that binds `bound` and lists no labels
/// needs.
fn needs<'a>(abi: Option<&'a str>, bound: &'a BTreeSet<String>) -> Needs<'a> {
    static NONE: Labels = Labels::new();
    Needs {
        names: &NO_NAMES,
        id: "w",
        abi,
        upgrades: &[],
        bound,
        on: &NONE,
    }
}

#[test]
fn a_node_takes_a_workload_only_if_it_has_every_label_its_spec_lists() {
    let none = BTreeSet::new();
    let zone_a: Labels = [("zone".to_owned(), "a".to_owned())].into();
    let info = NodeInfo {
        claims: Default::default(),
        alarms: Default::default(),
        machine: None,
        resources: Default::default(),
        labels: crate::labels::of_node(&zone_a),
        version: "0.0.0".into(),
        max_workloads: 4,
        held: 1,
        draining: None,
        blocked: false,
        assignments: None,
        abi: None,
        serves: BTreeSet::new(),
        reads: READS,
    };
    let bytes = info.encode();
    assert!(String::from_utf8_lossy(&bytes).contains(r#""zone":"a""#));
    assert_eq!(NodeInfo::decode(&bytes), Ok(info.clone()));
    let on = |on: &'static Labels| Needs {
        names: &NO_NAMES,
        id: "w",
        abi: None,
        upgrades: &[],
        bound: &none,
        on,
    };
    static ZONE_A: std::sync::LazyLock<Labels> =
        std::sync::LazyLock::new(|| [("zone".to_owned(), "a".to_owned())].into());
    static ZONE_B: std::sync::LazyLock<Labels> =
        std::sync::LazyLock::new(|| [("zone".to_owned(), "b".to_owned())].into());
    assert!(info.takes(on(&ZONE_A)));
    assert!(!info.takes(on(&ZONE_B)));
    // A build before labels says none, and takes no workload that lists one.
    let older = NodeInfo {
        machine: None,
        labels: Labels::new(),
        ..info
    };
    assert!(!String::from_utf8_lossy(&older.encode()).contains("labels"));
    assert!(!older.takes(on(&ZONE_A)));
    assert!(older.takes(needs(None, &none)));
}

#[test]
fn a_machine_is_named_by_a_hash_of_its_boot_id_and_shared_ones_are_found() {
    let a = machine_id("c0714e36-d69a-4933-8b5a-c9cd7adcd530\n");
    assert_eq!(a, machine_id("c0714e36-d69a-4933-8b5a-c9cd7adcd530"));
    assert_eq!(a.len(), 32);
    assert!(!a.contains("c0714e36"));
    assert_ne!(a, machine_id("another-boot"));

    let info = |machine: Option<&str>| NodeInfo {
        claims: Default::default(),
        alarms: Default::default(),
        machine: machine.map(str::to_owned),
        version: "0.1.0".into(),
        max_workloads: 4,
        held: 0,
        draining: None,
        blocked: false,
        assignments: None,
        abi: None,
        serves: Default::default(),
        labels: Default::default(),
        reads: READS,
        resources: Default::default(),
    };
    let (one, two, other, none) = (
        info(Some("m")),
        info(Some("m")),
        info(Some("n")),
        info(None),
    );
    assert_eq!(
        sharing_a_machine([("b", &two), ("x", &other), ("a", &one), ("z", &none)]),
        vec![vec!["a".to_owned(), "b".to_owned()]]
    );
    assert!(sharing_a_machine([("a", &one), ("x", &other)]).is_empty());
}

#[test]
fn an_entry_from_before_machines_reads_as_saying_none() {
    let mut value: serde_json::Value = serde_json::from_slice(
        &NodeInfo {
            claims: Default::default(),
            alarms: Default::default(),
            machine: Some("m".into()),
            version: "0.1.0".into(),
            max_workloads: 4,
            held: 0,
            draining: None,
            blocked: false,
            assignments: None,
            abi: None,
            serves: Default::default(),
            labels: Default::default(),
            reads: READS,
            resources: Default::default(),
        }
        .encode(),
    )
    .unwrap();
    value["value"].as_object_mut().unwrap().remove("machine");
    let old = NodeInfo::decode(&serde_json::to_vec(&value).unwrap()).unwrap();
    assert_eq!(old.machine, None);
}

#[test]
fn a_node_takes_a_workload_that_switches_to_its_abi() {
    let none = BTreeSet::new();
    let info = |abi: Option<&str>| NodeInfo {
        claims: Default::default(),
        alarms: Default::default(),
        machine: None,
        resources: Default::default(),
        labels: Default::default(),
        abi: abi.map(str::to_owned),
        version: "0.0.0".into(),
        max_workloads: 4,
        held: 0,
        draining: None,
        blocked: false,
        assignments: None,
        serves: BTreeSet::new(),
        reads: READS,
    };
    let upgrades = [Upgrade {
        names: None,
        settings: None,
        at: 10,
        module: "ab".repeat(32),
        abi: Some("B".to_owned()),
        provisional: false,
        from_start: false,
    }];
    let switching = Needs {
        names: &NO_NAMES,
        id: "w",
        abi: Some("A"),
        upgrades: &upgrades,
        bound: &none,
        on: &Labels::new(),
    };
    assert!(info(Some("A")).takes(switching));
    assert!(info(Some("B")).takes(switching));
    assert!(!info(Some("C")).takes(switching));
    assert!(!info(None).takes(switching));
}

#[test]
fn a_node_that_claims_system_workloads_takes_no_user_workload() {
    let none = BTreeSet::new();
    let info = NodeInfo {
        claims: Claims::System,
        alarms: Default::default(),
        machine: None,
        resources: Default::default(),
        labels: Labels::new(),
        version: "0.0.0".into(),
        max_workloads: 4,
        held: 0,
        draining: None,
        blocked: false,
        assignments: None,
        abi: None,
        serves: BTreeSet::new(),
        reads: READS,
    };
    let bytes = info.encode();
    assert!(String::from_utf8_lossy(&bytes).contains(r#""claims":"system""#));
    assert_eq!(NodeInfo::decode(&bytes), Ok(info.clone()));
    let id = |id| Needs {
        id,
        ..needs(None, &none)
    };
    assert!(info.takes(id(names::ADMISSION)));
    assert!(info.takes(id(names::SCHEDULER)));
    assert!(!info.takes(id("w")));
    // One that claims all says nothing, as a build before it.
    let all = NodeInfo {
        claims: Claims::All,
        ..info
    };
    assert!(!String::from_utf8_lossy(&all.encode()).contains("claims"));
    assert!(all.takes(id("w")));
}

#[test]
fn a_node_that_claims_what_is_placed_on_its_labels_takes_nothing_else() {
    let none = BTreeSet::new();
    let own: Labels = [
        ("trust".to_owned(), "tenant-a".to_owned()),
        (crate::labels::ARCH.to_owned(), "x86_64".to_owned()),
    ]
    .into();
    let info = NodeInfo {
        claims: Claims::Labelled,
        alarms: Default::default(),
        machine: None,
        resources: Default::default(),
        labels: own,
        version: "0.0.0".into(),
        max_workloads: 4,
        held: 0,
        draining: None,
        blocked: false,
        assignments: None,
        abi: None,
        serves: BTreeSet::new(),
        reads: READS,
    };
    let bytes = info.encode();
    assert!(String::from_utf8_lossy(&bytes).contains(r#""claims":"labelled""#));
    assert_eq!(NodeInfo::decode(&bytes), Ok(info.clone()));
    let placed = |pairs: &[(&str, &str)]| -> Labels {
        pairs
            .iter()
            .map(|(k, v)| ((*k).to_owned(), (*v).to_owned()))
            .collect()
    };
    let on_a = placed(&[("trust", "tenant-a")]);
    let on_b = placed(&[("trust", "tenant-b")]);
    let nothing = Labels::new();
    let on = |id, on| Needs {
        id,
        on,
        ..needs(None, &none)
    };
    // Placed on its label: taken, the node's own arch label aside.
    assert!(info.takes(on("w", &on_a)));
    // Placed on another tenant's label, on no label, or a system workload
    // that lists none: left to other nodes.
    assert!(!info.takes(on("w", &on_b)));
    assert!(!info.takes(on("w", &nothing)));
    assert!(!info.takes(on(names::SCHEDULER, &nothing)));
    // And by the word the flag takes.
    assert_eq!("labelled".parse::<Claims>(), Ok(Claims::Labelled));
    assert_eq!(Claims::Labelled.name(), "labelled");
}

#[test]
fn pending_alarms_round_trip_and_are_omitted_when_empty() {
    let info = NodeInfo {
        claims: Default::default(),
        alarms: BTreeMap::from([("timer".to_owned(), 1_793_307_720_000_000)]),
        machine: None,
        resources: Default::default(),
        labels: Default::default(),
        version: "0.2.0".into(),
        max_workloads: 4,
        held: 1,
        draining: None,
        blocked: false,
        assignments: None,
        abi: None,
        serves: BTreeSet::new(),
        reads: READS,
    };
    let bytes = info.encode();
    assert!(
        String::from_utf8_lossy(&bytes).contains(r#""alarms":{"timer":1793307720000000}"#),
        "{}",
        String::from_utf8_lossy(&bytes)
    );
    assert_eq!(NodeInfo::decode(&bytes), Ok(info.clone()));
    let cleared = NodeInfo {
        alarms: BTreeMap::new(),
        ..info
    };
    assert!(!String::from_utf8_lossy(&cleared.encode()).contains("alarms"));
    let older = br#"{"format":1,"value":{"version":"0.1.0","max_workloads":4,"held":1}}"#;
    assert!(NodeInfo::decode(older).unwrap().alarms.is_empty());
}
