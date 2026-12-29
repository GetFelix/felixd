use super::*;
use crate::class::{ErrorClass, Failure};

fn spec() -> WorkloadSpec {
    WorkloadSpec {
        reads_output: Default::default(),
        start_from: None,
        names: Default::default(),
        settings: Default::default(),
        owner: None,
        on: Default::default(),
        labels: Default::default(),
        render: false,
        module: "ab".repeat(32),
        inputs: vec!["sensors".into()],
        output: "wl.temp.out".into(),
        snapshot_every: 50,
        snapshot_every_ms: None,
        snapshot_every_fuel: None,
        keep_snapshots: None,
        archive_every: None,
        keep_archive: None,
        restart_intensity: None,
        change: None,
        upgrades: Vec::new(),
        state: WorkloadState::Running,
        group: None,
        limits: Limits {
            fuel_per_call: 1000,
            max_memory_bytes: 1 << 20,
            snapshot_fuel: 5000,
        },
        failure: None,
        effects: Default::default(),
        skips: Default::default(),
        reads: 0,
        abi: None,
        record: None,
        view: None,
        answers: None,
    }
}

#[test]
fn a_spec_round_trips() {
    assert_eq!(WorkloadSpec::decode(&spec().encode()), Ok(spec()));
}

#[test]
fn the_json_form_is_fixed() {
    let json = String::from_utf8(spec().encode()).unwrap();
    assert_eq!(
        json,
        format!(
            r#"{{"format":1,"value":{{"module":"{}","input":"sensors","output":"wl.temp.out","snapshot_every":50,"state":"running","limits":{{"fuel_per_call":1000,"max_memory_bytes":1048576,"snapshot_fuel":5000}}}}}}"#,
            "ab".repeat(32)
        )
    );
}

#[test]
fn optional_fields_have_defaults() {
    let json = format!(
        r#"{{"module":"{}","input":"i","output":"o","state":"stopped"}}"#,
        "00".repeat(32)
    );
    let decoded = WorkloadSpec::decode(json.as_bytes()).unwrap();
    assert_eq!(decoded.snapshot_every, DEFAULT_SNAPSHOT_EVERY);
    assert_eq!(decoded.limits, Limits::default());
    assert_eq!(decoded.failure, None);
    assert_eq!(decoded.state, WorkloadState::Stopped);
}

#[test]
fn limits_without_snapshot_fuel_get_ten_times_the_step_default() {
    let limits: Limits =
        serde_json::from_str(r#"{"fuel_per_call":1000,"max_memory_bytes":1048576}"#).unwrap();
    assert_eq!(limits.snapshot_fuel, 500_000_000);
    assert_eq!(limits.snapshot_fuel, 10 * Limits::default().fuel_per_call);
}

#[test]
fn a_failed_spec_keeps_its_reason() {
    let failed = WorkloadSpec {
        state: WorkloadState::Failed,
        failure: Some(Failure {
            class: ErrorClass::Poison,
            detail: "out of fuel".into(),
        }),
        ..spec()
    };
    assert_eq!(WorkloadSpec::decode(&failed.encode()), Ok(failed));
}

#[test]
fn a_spec_from_before_formats_still_reads() {
    let mut legacy = serde_json::to_value(spec()).unwrap();
    legacy["state"] = "failed".into();
    legacy["failure"] = "trap".into();
    let read = WorkloadSpec::decode(&serde_json::to_vec(&legacy).unwrap()).unwrap();
    assert_eq!(
        read.failure,
        Some(Failure {
            class: ErrorClass::Poison,
            detail: "trap".into()
        })
    );
}

#[test]
fn a_build_before_formats_refuses_a_spec_instead_of_misreading_it() {
    // What an older build decodes a `workloads` value into: the fields at the
    // top, unknown ones ignored.
    #[derive(serde::Deserialize)]
    #[allow(dead_code)]
    struct Before {
        module: String,
        input: String,
        output: String,
        state: WorkloadState,
    }
    assert!(serde_json::from_slice::<Before>(&spec().encode()).is_err());
}

#[test]
fn a_spec_of_another_format_is_refused() {
    let mut value: serde_json::Value = serde_json::from_slice(&spec().encode()).unwrap();
    value["format"] = 2.into();
    assert_eq!(
        WorkloadSpec::decode(&serde_json::to_vec(&value).unwrap()),
        Err(DecodeError::UnknownVersion(2))
    );
}

#[test]
fn an_unknown_state_is_refused() {
    let json = br#"{"module":"m","input":"i","output":"o","state":"paused"}"#;
    assert!(matches!(
        WorkloadSpec::decode(json),
        Err(DecodeError::Json(_))
    ));
}

#[test]
fn only_a_new_module_or_input_conflicts_with_written_history() {
    let old = spec();
    let mut next = spec();
    next.snapshot_every = 7;
    next.limits.fuel_per_call = 1;
    assert_eq!(old.conflicts_with_history(&next), None);
    next.module = "cd".repeat(32);
    assert!(old.conflicts_with_history(&next).is_some());
    let mut next = spec();
    next.inputs = vec!["other".into()];
    assert!(old.conflicts_with_history(&next).is_some());
}

#[test]
fn dropping_a_recorded_upgrade_conflicts_with_written_history() {
    let mut old = spec();
    old.upgrades = vec![Upgrade {
        names: None,
        settings: None,
        at: 20,
        module: "cd".repeat(32),
        abi: None,
        provisional: false,
        from_start: false,
    }];
    let mut next = old.clone();
    next.upgrades.push(Upgrade {
        names: None,
        settings: None,
        at: 40,
        module: "ef".repeat(32),
        abi: None,
        provisional: false,
        from_start: false,
    });
    assert_eq!(old.conflicts_with_history(&next), None);
    next.upgrades.clear();
    assert!(old.conflicts_with_history(&next).is_some());
}

#[test]
fn a_spec_record_round_trips_and_an_unknown_format_is_refused() {
    let record = SpecRecord::new("temp", spec());
    assert_eq!(SpecRecord::decode(&record.encode()), Ok(record.clone()));
    let mut newer = record;
    newer.format = 2;
    assert_eq!(
        SpecRecord::decode(&newer.encode()),
        Err(DecodeError::UnknownVersion(2))
    );
}

#[test]
fn history_keeps_one_workloads_records_in_order() {
    let mut second = spec();
    second.limits.fuel_per_call = 7;
    let records = [
        (0, SpecRecord::new("temp", spec()).encode()),
        (1, SpecRecord::new("other", second.clone()).encode()),
        (2, SpecRecord::new("temp", second.clone()).encode()),
    ];
    let history = History::read("temp", records.iter().map(|(o, r)| (*o, r.as_slice()))).unwrap();
    assert_eq!(history.latest(), Some(&(2, second.clone())));
    assert_eq!(history.at(0), Some(&spec()));
    assert_eq!(history.at(1), None);
    let bad = [(0, b"{".to_vec())];
    assert!(History::read("temp", bad.iter().map(|(o, r)| (*o, r.as_slice()))).is_err());
}

#[test]
fn a_cache_value_matches_its_record_whatever_its_state() {
    let record = spec();
    let mut cached = WorkloadSpec {
        record: Some(4),
        ..spec()
    };
    assert!(cached.matches_record(&record));
    cached.state = WorkloadState::Failed;
    cached.failure = Some(Failure {
        class: ErrorClass::Poison,
        detail: "trap".into(),
    });
    assert!(cached.matches_record(&record));
    cached.limits.fuel_per_call = 1;
    assert!(!cached.matches_record(&record));
    let stopped = WorkloadSpec {
        state: WorkloadState::Stopped,
        ..spec()
    };
    assert!(!stopped.matches_record(&record));
}

#[test]
fn the_cache_only_moves_to_a_later_record() {
    assert!(moves_forward(None, 0));
    assert!(moves_forward(Some(3), 4));
    assert!(!moves_forward(Some(4), 4));
    assert!(!moves_forward(Some(9), 2));
}

fn joined() -> WorkloadSpec {
    WorkloadSpec {
        inputs: vec!["orders".into(), "payments".into()],
        ..spec()
    }
}

#[test]
fn several_inputs_are_written_as_inputs_and_round_trip() {
    let json = String::from_utf8(joined().encode()).unwrap();
    assert!(
        json.contains(r#""inputs":["orders","payments"],"output""#),
        "{json}"
    );
    assert!(!json.contains(r#""input":"#), "{json}");
    assert_eq!(WorkloadSpec::decode(json.as_bytes()), Ok(joined()));
    assert!(joined().merged());
    assert!(!spec().merged());
}

#[test]
fn a_build_that_reads_one_input_refuses_several() {
    #[derive(serde::Deserialize)]
    #[allow(dead_code)]
    struct OneInput {
        module: String,
        input: String,
    }
    let value: serde_json::Value = serde_json::from_slice(&joined().encode()).unwrap();
    assert!(serde_json::from_value::<OneInput>(value["value"].clone()).is_err());
}

#[test]
fn a_spec_names_one_input_or_several_distinct_ones() {
    let with = |inputs: &str| {
        let json = format!(
            r#"{{"module":"{}",{inputs},"output":"o","state":"running"}}"#,
            "00".repeat(32)
        );
        WorkloadSpec::decode(json.as_bytes())
    };
    assert!(with(r#""input":"a""#).is_ok());
    assert!(with(r#""inputs":["a","b"]"#).is_ok());
    for bad in [
        r#""x":1"#,
        r#""input":"a","inputs":["b","c"]"#,
        r#""inputs":["a"]"#,
        r#""inputs":[]"#,
        r#""inputs":["a","a"]"#,
    ] {
        assert!(with(bad).is_err(), "{bad}");
    }
    let many: Vec<String> = (0..=crate::merge::MAX_INPUTS)
        .map(|i| i.to_string())
        .collect();
    assert_eq!(
        validate_inputs("w", &many),
        Err(InvalidInputs::Count(crate::merge::MAX_INPUTS + 1))
    );
}

/// `sys.facts` is trimmed below the scheduler's floor, so no other workload
/// may read a system stream, whether it is submitted through admission or not.
#[test]
fn only_a_system_workload_reads_a_system_stream() {
    let facts = vec!["wl.a.out".to_owned(), names::FACTS.to_owned()];
    assert_eq!(
        validate_inputs("orders", &facts),
        Err(InvalidInputs::System(names::FACTS.to_owned()))
    );
    assert_eq!(validate_inputs(names::SCHEDULER, &facts), Ok(()));
    assert_eq!(
        validate_inputs(names::ADMISSION, &[names::INTAKE.to_owned()]),
        Ok(())
    );
    assert_eq!(validate_inputs("orders", &["wl.a.out".to_owned()]), Ok(()));
}

/// The name service reads its own requests and no other system stream; no
/// other workload reads them (#465).
#[test]
fn a_system_program_reads_only_its_own_requests() {
    let requests = names::system_input(names::NAME_SERVICE);
    assert_eq!(requests, "sys.names.in");
    assert_eq!(
        validate_inputs(names::NAME_SERVICE, std::slice::from_ref(&requests)),
        Ok(())
    );
    for other in [names::INTAKE, names::SPECS, names::FACTS, "sys.other.in"] {
        assert_eq!(
            validate_inputs(names::NAME_SERVICE, &[other.to_owned()]),
            Err(InvalidInputs::System(other.to_owned())),
            "{other}"
        );
    }
    for id in ["orders", "names-2"] {
        assert_eq!(
            validate_inputs(id, std::slice::from_ref(&requests)),
            Err(InvalidInputs::System(requests.clone())),
            "{id}"
        );
        assert_eq!(
            validate_inputs(id, &[names::system_input(id)]),
            Err(InvalidInputs::System(names::system_input(id))),
            "{id} has no requests stream of its own"
        );
    }
}

#[test]
fn reordering_the_inputs_conflicts_with_written_history() {
    let mut next = joined();
    next.inputs.reverse();
    assert!(joined().conflicts_with_history(&next).is_some());
}

#[test]
fn history_passes_over_skip_records() {
    let mut skip = SpecRecord::new("temp", spec());
    skip.admitted = Some(4);
    skip.skipped = true;
    let encoded = skip.encode();
    assert_eq!(SpecRecord::decode(&encoded).unwrap(), skip);
    let records = [(0, encoded)];
    let history = History::read("temp", records.iter().map(|(o, r)| (*o, r.as_slice()))).unwrap();
    assert_eq!(history.latest(), None);
    // A record that is not a skip encodes as before.
    let plain = SpecRecord::new("temp", spec()).encode();
    assert!(!String::from_utf8(plain).unwrap().contains("skipped"));
}

fn upgraded(at: &[u64]) -> WorkloadSpec {
    WorkloadSpec {
        upgrades: at
            .iter()
            .map(|&at| Upgrade {
                names: None,
                settings: None,
                at,
                module: format!("{at:02x}").repeat(32),
                abi: None,
                provisional: false,
                from_start: false,
            })
            .collect(),
        ..spec()
    }
}

#[test]
fn a_spec_without_upgrades_is_written_as_before() {
    let json = String::from_utf8(spec().encode()).unwrap();
    assert!(!json.contains("upgrades"), "{json}");
    let spec = upgraded(&[10, 20]);
    assert_eq!(WorkloadSpec::decode(&spec.encode()), Ok(spec));
}

#[test]
fn a_spec_without_a_fuel_trigger_is_written_as_before() {
    let json = String::from_utf8(spec().encode()).unwrap();
    assert!(!json.contains("snapshot_every_fuel"), "{json}");
    let fuel = WorkloadSpec {
        snapshot_every_fuel: Some(5_000_000),
        ..spec()
    };
    assert_eq!(WorkloadSpec::decode(&fuel.encode()), Ok(fuel));
}

#[test]
fn upgrades_must_ascend() {
    let json = upgraded(&[9, 4]).encode();
    assert!(WorkloadSpec::decode(&json).is_err());
}

/// Builds below the level refuse a spec with either.
#[test]
fn an_upgrade_at_the_first_input_or_at_anothers_needs_the_level_of_a_change() {
    for at in [&[0][..], &[5, 5], &[5, 9, 9]] {
        let spec = upgraded(at);
        assert_eq!(WorkloadSpec::decode(&spec.encode()), Ok(spec.clone()));
        assert_eq!(spec.reads_needed().unwrap().0, CHANGE_READS, "{at:?}");
    }
    assert_eq!(upgraded(&[5, 9]).reads_needed(), None);
}

/// Of several upgrades at one input the last runs it, on the state of what ran
/// the input before.
#[test]
fn the_last_of_several_upgrades_at_one_input_counts() {
    let mut spec = upgraded(&[5, 5, 9]);
    spec.upgrades[1].module = "cd".repeat(32);
    assert_eq!(spec.module_at(4), spec.module);
    assert_eq!(spec.module_at(5), "cd".repeat(32));
    let ahead = spec.upgrades_after(Some(3));
    assert_eq!(ahead, [&spec.upgrades[1], &spec.upgrades[2]]);
    assert_eq!(spec.upgrades_after(Some(5)), [&spec.upgrades[2]]);
    // The last changed only the module, and what the first set still holds.
    spec.upgrades[0].settings = Some(given(&[("above", "90")]));
    assert_eq!(spec.settings_at(5).get("above"), Some("90"));
    assert_eq!(spec.gives_at(5), (true, false));
    assert_eq!(spec.gives_at(9), (false, false));
    // At the first input there is no state before, so it starts as it is.
    let first = upgraded(&[0, 7]);
    assert_eq!(first.module_at(0), first.upgrades[0].module);
    assert_eq!(first.upgrades_after(None), [&first.upgrades[1]]);
    // Both stay on record.
    let kept = upgraded(&[5]);
    assert_eq!(kept.conflicts_with_history(&upgraded(&[5, 5])), None);
    assert!(upgraded(&[5, 5]).conflicts_with_history(&kept).is_some());
    let conflict = upgraded(&[5, 5]).upgrade_conflict(&kept, Some(5));
    assert!(conflict.unwrap().contains("has already run"));
}

#[test]
fn a_change_at_the_next_input_is_in_the_spec_until_it_is_settled() {
    let plain = spec();
    assert!(
        !String::from_utf8(plain.encode())
            .unwrap()
            .contains("change")
    );
    let mut spec = upgraded(&[5]);
    spec.settings = given(&[("above", "80")]);
    let change = NextChange {
        module: "cd".repeat(32),
        settings: Some(given(&[("above", "90")])),
        names: None,
    };
    spec.change = Some(change.clone());
    assert_eq!(WorkloadSpec::decode(&spec.encode()), Ok(spec.clone()));
    assert_eq!(spec.reads_needed().unwrap().0, CHANGE_READS);
    // It names the module, so a clean-up keeps it, and runs nothing of it yet.
    assert!(spec.modules().any(|m| m == change.module));
    assert!(!spec.modules_run().any(|m| m == change.module));
    assert_eq!(spec.settings_at(u64::MAX).get("above"), Some("80"));
    assert_eq!(spec.given_next(&change).settings.get("above"), Some("90"));
    // Asking for one, and taking it back, is not history.
    let without = WorkloadSpec {
        change: None,
        ..spec.clone()
    };
    assert_eq!(without.conflicts_with_history(&spec), None);
    assert_eq!(spec.conflicts_with_history(&without), None);
}

#[test]
fn a_change_fact_says_where_or_why_not() {
    for found in [
        ChangeFound::Ready(0),
        ChangeFound::Refused("above is a number".to_owned()),
    ] {
        let fact = ChangeFact {
            workload: "wl".to_owned(),
            record: 7,
            epoch: 3,
            found,
        };
        assert_eq!(ChangeFact::decode(&fact.encode()), Ok(fact));
    }
    // A module's own words are cut, and never in the middle of a letter.
    let long = ChangeFact {
        workload: "wl".to_owned(),
        record: 7,
        epoch: 3,
        found: ChangeFound::Refused("ä".repeat(MAX_CHANGE_WHY)),
    };
    let ChangeFound::Refused(why) = ChangeFact::decode(&long.encode()).unwrap().found else {
        panic!("it was refused");
    };
    assert_eq!(why, "ä".repeat(MAX_CHANGE_WHY / 2));
}

#[test]
fn an_input_runs_the_module_of_the_last_upgrade_at_or_below_it() {
    let spec = upgraded(&[10, 20]);
    assert_eq!(spec.module_at(0), spec.module);
    assert_eq!(spec.module_at(9), spec.module);
    assert_eq!(spec.module_at(10), spec.upgrades[0].module);
    assert_eq!(spec.module_at(19), spec.upgrades[0].module);
    assert_eq!(spec.module_at(20), spec.upgrades[1].module);
    assert_eq!(spec.upgrades_after(None).len(), 2);
    assert_eq!(spec.upgrades_after(Some(9)).len(), 2);
    assert_eq!(spec.upgrades_after(Some(10)).len(), 1);
    assert_eq!(spec.upgrades_after(Some(20)).len(), 0);
}

#[test]
fn a_new_upgrade_must_start_after_what_has_run() {
    let previous = upgraded(&[10]);
    assert_eq!(
        upgraded(&[10, 20]).upgrade_conflict(&previous, Some(15)),
        None
    );
    assert!(
        upgraded(&[10, 20])
            .upgrade_conflict(&previous, Some(20))
            .is_some()
    );
    assert!(upgraded(&[]).upgrade_conflict(&previous, None).is_some());
    assert!(upgraded(&[11]).upgrade_conflict(&previous, None).is_some());
    // Nothing new: the same upgrades pass whatever has run since.
    assert_eq!(previous.upgrade_conflict(&previous, Some(99)), None);
}

fn group(name: &str, members: &[&str]) -> Group {
    Group::new(name, members.iter().map(|m| m.to_string()))
}

#[test]
fn a_group_round_trips_and_is_absent_when_unset() {
    let mut with = spec();
    with.group = Some(group("pair", &["b", "a"]));
    assert_eq!(WorkloadSpec::decode(&with.encode()), Ok(with.clone()));
    assert_eq!(with.group.as_ref().unwrap().members, ["a", "b"]);
    assert!(
        !String::from_utf8(spec().encode())
            .unwrap()
            .contains("group")
    );
}

#[test]
fn a_group_is_two_or_more_sorted_members_one_of_them_the_workload() {
    assert_eq!(validate_group("a", &group("g", &["a", "b"])), Ok(()));
    assert_eq!(
        validate_group("a", &group("g", &["a"])),
        Err(InvalidGroup::Count(1))
    );
    let many: Vec<String> = (0..=MAX_GROUP_MEMBERS).map(|i| format!("w{i}")).collect();
    assert_eq!(
        validate_group("w0", &Group::new("g", many)),
        Err(InvalidGroup::Count(MAX_GROUP_MEMBERS + 1))
    );
    let unsorted = Group {
        name: "g".into(),
        members: vec!["b".into(), "a".into()],
        spread: None,
    };
    assert_eq!(validate_group("a", &unsorted), Err(InvalidGroup::Unsorted));
    let twice = Group {
        name: "g".into(),
        members: vec!["a".into(), "a".into()],
        spread: None,
    };
    assert_eq!(validate_group("a", &twice), Err(InvalidGroup::Unsorted));
    assert_eq!(
        validate_group("c", &group("g", &["a", "b"])),
        Err(InvalidGroup::NotAMember("c".into()))
    );
    assert!(matches!(
        validate_group("a", &group("bad name", &["a", "b"])),
        Err(InvalidGroup::Name(_))
    ));
    assert_eq!(
        validate_group("a", &group("g", &["a", "b"]).spread_by("Zone")),
        Err(InvalidGroup::Spread("Zone".into()))
    );
    assert_eq!(
        validate_group("a", &group("g", &["a", "b"]).spread_by("topology/zone")),
        Ok(())
    );
    assert!(matches!(
        validate_group("a", &group("g", &["a", "b/c"])),
        Err(InvalidGroup::Member(_))
    ));
    assert_eq!(
        validate_group("a", &group("g", &["a", names::SCHEDULER])),
        Err(InvalidGroup::System(names::SCHEDULER.into()))
    );
}

#[test]
fn effects_are_written_only_when_bound_and_read_in_one_order() {
    let mut bound = spec();
    bound.effects = Effects {
        kinds: ["felixd:mail/send@0.1.0", "felixd:http/fetch@0.1.0"]
            .map(str::to_owned)
            .into(),
        credentials: ["github".to_owned()].into(),
        max_outstanding: None,
    };
    let json = String::from_utf8(bound.encode()).unwrap();
    assert!(
        json.contains(r#""effects":{"kinds":["felixd:http/fetch@0.1.0","felixd:mail/send@0.1.0"],"credentials":["github"]}"#),
        "{json}"
    );
    assert_eq!(WorkloadSpec::decode(json.as_bytes()), Ok(bound.clone()));
    assert_eq!(bound.runs_under().effects, bound.effects);
    // Responses are merged in, so binding the first effect is history; a
    // spec that binds some may change which, like limits.
    assert!(spec().conflicts_with_history(&bound).is_some());
    assert!(bound.conflicts_with_history(&spec()).is_some());
    let mut fewer = bound.clone();
    fewer.effects.kinds.pop_first();
    assert_eq!(bound.conflicts_with_history(&fewer), None);
    assert!(bound.merged());
    assert_eq!(bound.sources(), ["sensors", "wl.temp.resp"]);
    assert_eq!(spec().sources(), ["sensors"]);
}

#[test]
fn effects_are_checked_by_name() {
    let mut effects = Effects::default();
    assert!(effects.validate().is_ok());
    effects.kinds.insert("http".to_owned());
    assert!(effects.validate().is_err());
    effects.kinds = ["felixd:http/fetch@0.1.0".to_owned()].into();
    effects.credentials.insert("Not A Name".to_owned());
    assert!(effects.validate().is_err());
}

#[test]
fn a_bound_on_outstanding_requests_is_at_least_1_and_needs_an_effect() {
    let mut effects = Effects {
        max_outstanding: Some(1),
        ..Effects::default()
    };
    let mut nothing = spec();
    nothing.effects = effects.clone();
    assert!(nothing.bindings_problem().unwrap().contains("outstanding"));
    effects.kinds = ["felixd:http/fetch@0.1.0".to_owned()].into();
    assert_eq!(effects.validate(), Ok(()));
    effects.max_outstanding = Some(0);
    assert_eq!(
        effects.validate(),
        Err(crate::output::InvalidRequest::Bound)
    );
    effects.max_outstanding = Some(3);
    let mut bound = spec();
    bound.effects = effects;
    let json = String::from_utf8(bound.encode()).unwrap();
    assert!(json.contains(r#""max_outstanding":3"#), "{json}");
    assert_eq!(WorkloadSpec::decode(json.as_bytes()), Ok(bound.clone()));
    // A spec without one writes nothing for it, as before it existed.
    bound.effects.max_outstanding = None;
    let json = String::from_utf8(bound.encode()).unwrap();
    assert!(!json.contains("max_outstanding"), "{json}");
}

#[test]
fn a_skip_is_history_and_is_written_only_when_there_is_one() {
    let old = spec();
    let json = serde_json::to_string(&old).unwrap();
    assert!(!json.contains("skips"), "{json}");
    let mut next = old.clone();
    next.skips.insert(41);
    assert!(next.skips(41) && !next.skips(40));
    let json = serde_json::to_string(&next).unwrap();
    assert!(json.contains(r#""skips":[41]"#), "{json}");
    assert_eq!(serde_json::from_str::<WorkloadSpec>(&json).unwrap(), next);
    assert_eq!(old.conflicts_with_history(&next), None);
    let mut more = next.clone();
    more.skips.insert(50);
    assert_eq!(next.conflicts_with_history(&more), None);
    assert_eq!(
        more.conflicts_with_history(&old).as_deref(),
        Some("it drops a skipped input")
    );
}

#[test]
fn a_pinned_spec_runs_only_on_its_abi() {
    let mut pinned = spec();
    assert!(pinned.runs_on("felixd-1/wasmtime-50.0.0/x86_64"));
    pinned.abi = Some("felixd-1/wasmtime-50.0.0/x86_64".to_owned());
    assert!(pinned.runs_on("felixd-1/wasmtime-50.0.0/x86_64"));
    assert!(!pinned.runs_on("felixd-1/wasmtime-50.0.0/aarch64"));
    assert!(!pinned.runs_on("felixd-2/wasmtime-50.0.0/x86_64"));
    let json = String::from_utf8(pinned.encode()).unwrap();
    assert!(
        json.contains(r#""abi":"felixd-1/wasmtime-50.0.0/x86_64""#),
        "{json}"
    );
    assert_eq!(WorkloadSpec::decode(&pinned.encode()), Ok(pinned.clone()));
    // Moving to another build is a spec change like a new limit.
    let mut moved = pinned.clone();
    moved.abi = Some("felixd-2/wasmtime-51.0.0/x86_64".to_owned());
    assert_eq!(pinned.conflicts_with_history(&moved), None);
    moved.abi = None;
    assert_eq!(pinned.conflicts_with_history(&moved), None);
}

#[test]
fn an_abi_is_short_printable_and_has_no_spaces() {
    assert_eq!(validate_abi("felixd-1/wasmtime-50.0.0/x86_64"), Ok(()));
    assert_eq!(validate_abi(""), Err(InvalidAbi::Length(0)));
    assert_eq!(
        validate_abi(&"a".repeat(MAX_ABI_LEN + 1)),
        Err(InvalidAbi::Length(MAX_ABI_LEN + 1))
    );
    assert!(matches!(
        validate_abi("a b"),
        Err(InvalidAbi::Characters(_))
    ));
    assert!(matches!(validate_abi("é"), Err(InvalidAbi::Characters(_))));
}

#[test]
fn a_spec_is_served_by_a_node_that_performs_every_kind_it_binds() {
    let mut spec = spec();
    let serves: BTreeSet<String> = ["felixd:time/now@0.1.0".to_owned()].into();
    assert!(
        spec.served_by(&BTreeSet::new()),
        "binding nothing, it runs anywhere"
    );
    spec.effects.kinds = serves.clone();
    assert!(spec.served_by(&serves));
    assert!(!spec.served_by(&BTreeSet::new()));
    spec.effects.kinds.insert("felixd:http/fetch@0.1.0".into());
    assert!(!spec.served_by(&serves));
}

#[test]
fn a_spec_needs_level_1_only_for_what_an_older_build_misses() {
    let plain = spec();
    assert_eq!(plain.reads_needed(), None);
    type Set = fn(&mut WorkloadSpec);
    let cases: [(Set, &str); 4] = [
        (
            |s| s.group = Some(Group::new("g", ["a".to_owned(), "b".to_owned()])),
            "a group",
        ),
        (
            |s| s.abi = Some("felixd-1/wasmtime-50.0.0/x86_64".into()),
            "an ABI pin",
        ),
        (
            |s| {
                s.effects.kinds.insert("felixd:time/now@0.1.0".into());
            },
            "effect bindings",
        ),
        (
            |s| {
                s.skips.insert(4);
            },
            "skipped inputs",
        ),
    ];
    for (set, field) in cases {
        let mut needs = spec();
        set(&mut needs);
        assert_eq!(needs.reads_needed(), Some((1, field)));
    }
}

#[test]
fn a_spec_that_lists_labels_needs_level_2_and_reads_as_before_without() {
    let mut on = spec();
    on.on.insert("zone".into(), "a".into());
    assert_eq!(on.reads_needed(), Some((2, "node labels")));
    // Labels outrank anything else that needs a lower level.
    on.skips.insert(4);
    assert_eq!(on.reads_needed(), Some((2, "node labels")));
    let json = serde_json::to_string(&on).unwrap();
    assert!(json.contains(r#""on":{"zone":"a"}"#), "{json}");
    assert!(!serde_json::to_string(&spec()).unwrap().contains(r#""on""#));
    let zone_a = [("zone".to_owned(), "a".to_owned())].into();
    let zone_b = [("zone".to_owned(), "b".to_owned())].into();
    assert!(on.placed_on(&zone_a));
    assert!(!on.placed_on(&zone_b));
    assert!(spec().placed_on(&Labels::new()));
}

#[test]
fn operator_labels_need_no_record_level_and_place_nothing() {
    let mut labelled = spec();
    labelled.labels.insert("team".into(), "billing".into());
    // An older node reads past them and runs the workload the same way.
    assert_eq!(labelled.reads_needed(), None);
    assert!(labelled.placed_on(&Labels::new()));
    let json = serde_json::to_string(&labelled).unwrap();
    assert!(json.contains(r#""labels":{"team":"billing"}"#), "{json}");
    assert_eq!(WorkloadSpec::decode(json.as_bytes()).unwrap(), labelled);
    // A spec without them encodes as it did before the field.
    assert!(!serde_json::to_string(&spec()).unwrap().contains("labels"));
}

#[test]
fn a_spec_that_renders_its_snapshots_needs_level_3_and_says_so_only_then() {
    let mut render = spec();
    render.render = true;
    render.on.insert("zone".into(), "a".into());
    assert_eq!(render.reads_needed(), Some((3, "rendered snapshots")));
    let json = serde_json::to_string(&render).unwrap();
    assert!(json.contains(r#""render":true"#), "{json}");
    assert!(!serde_json::to_string(&spec()).unwrap().contains("render"));
    let old: WorkloadSpec = serde_json::from_str(&serde_json::to_string(&spec()).unwrap()).unwrap();
    assert!(!old.render);
}

#[test]
fn a_group_says_its_spread_only_when_it_has_one() {
    let plain = serde_json::to_value(Group::new("g", ["a".to_owned(), "b".to_owned()])).unwrap();
    assert_eq!(
        plain,
        serde_json::json!({"name": "g", "members": ["a", "b"]})
    );
    let spread = Group::new("g", ["a".to_owned(), "b".to_owned()]).spread_by("zone");
    let json = serde_json::to_value(&spread).unwrap();
    assert_eq!(json["spread"], "zone");
    // A group from a build before spreads reads as spread over nothing.
    let old: Group = serde_json::from_value(plain).unwrap();
    assert_eq!(old.spread, None);
    assert_eq!(serde_json::from_value::<Group>(json).unwrap(), spread);
}

#[test]
fn a_spec_says_the_level_it_needs_and_only_a_node_that_reads_it_runs_it() {
    let mut plain = spec();
    plain.say_reads();
    assert_eq!(plain.reads, 0);
    assert!(plain.read_by(0));
    assert!(!serde_json::to_string(&plain).unwrap().contains("reads"));
    let mut on = spec();
    on.on.insert("zone".into(), "a".into());
    on.say_reads();
    assert_eq!(on.reads, 2);
    assert!(on.read_by(2) && on.read_by(3));
    assert!(!on.read_by(1));
    let json = serde_json::to_string(&on).unwrap();
    assert!(json.contains(r#""reads":2"#), "{json}");
    // Saying it again follows the fields, not what was said before.
    on.on.clear();
    on.say_reads();
    assert_eq!(on.reads, 0);
    // A spec from a build before the field needs none.
    let old: WorkloadSpec = serde_json::from_str(&serde_json::to_string(&spec()).unwrap()).unwrap();
    assert_eq!(old.reads, 0);
}

#[test]
fn an_abi_switch_pins_the_inputs_from_its_offset() {
    let (a, b) = (
        "felixd-1/wasmtime-50.0.0/x86_64",
        "felixd-2/wasmtime-50.0.0/x86_64",
    );
    let mut switched = spec();
    switched.abi = Some(a.to_owned());
    switched.upgrades = vec![
        Upgrade {
            names: None,
            settings: None,
            at: 10,
            module: switched.module.clone(),
            abi: Some(b.to_owned()),
            provisional: false,
            from_start: false,
        },
        // A later module upgrade with no ABI keeps the one in force.
        Upgrade {
            names: None,
            settings: None,
            at: 20,
            module: "cd".repeat(32),
            abi: None,
            provisional: false,
            from_start: false,
        },
    ];
    assert_eq!(switched.abi_at(9), Some(a));
    assert_eq!(switched.abi_at(10), Some(b));
    assert_eq!(switched.abi_at(25), Some(b));
    assert!(switched.runs_at(9, a) && !switched.runs_at(9, b));
    assert!(switched.runs_at(10, b) && !switched.runs_at(10, a));
    // Either ABI may hold it, for the inputs it runs.
    assert!(switched.runs_on(a) && switched.runs_on(b));
    assert!(!switched.runs_on("felixd-3/wasmtime-50.0.0/x86_64"));
    assert_eq!(switched.pins(), Some([a, b].into()));
    // A build before switches would ignore one, so it needs level 4.
    assert_eq!(switched.reads_needed(), Some((4, "an ABI switch")));
    assert_eq!(
        WorkloadSpec::decode(&switched.encode()),
        Ok(switched.clone())
    );
    let json = String::from_utf8(switched.encode()).unwrap();
    assert_eq!(json.matches(r#""abi":"#).count(), 2, "{json}");

    // A workload that starts unpinned runs anywhere until its switch.
    switched.abi = None;
    assert_eq!(switched.abi_at(9), None);
    assert!(switched.runs_at(9, "felixd-3/wasmtime-50.0.0/x86_64"));
    assert!(!switched.runs_at(10, a));
    assert_eq!(switched.pins(), None);
}

#[test]
fn a_replay_names_the_inputs_that_ran_under_another_abi() {
    let (a, b, c) = (
        "felixd-1/wasmtime-50.0.0/x86_64",
        "felixd-2/wasmtime-50.0.0/x86_64",
        "felixd-3/wasmtime-50.0.0/x86_64",
    );
    let mut switched = spec();
    switched.abi = Some(a.to_owned());
    switched.upgrades = vec![
        Upgrade {
            names: None,
            settings: None,
            at: 10,
            module: switched.module.clone(),
            abi: Some(b.to_owned()),
            provisional: false,
            from_start: false,
        },
        // A module upgrade inside B's range does not split it.
        Upgrade {
            names: None,
            settings: None,
            at: 20,
            module: "cd".repeat(32),
            abi: None,
            provisional: false,
            from_start: false,
        },
        Upgrade {
            names: None,
            settings: None,
            at: 30,
            module: "cd".repeat(32),
            abi: Some(c.to_owned()),
            provisional: false,
            from_start: false,
        },
    ];
    // Under B: A's inputs and C's are the others.
    assert_eq!(
        switched.other_abis(0, 40, b),
        vec![(0..10, a.to_owned()), (30..40, c.to_owned())]
    );
    // Under A, B's range runs through the module upgrade.
    assert_eq!(
        switched.other_abis(5, 35, a),
        vec![(10..30, b.to_owned()), (30..35, c.to_owned())]
    );
    // A range inside one ABI's inputs, or empty, names at most that one.
    assert_eq!(switched.other_abis(12, 18, b), vec![]);
    assert_eq!(switched.other_abis(12, 18, a), vec![(12..18, b.to_owned())]);
    assert_eq!(switched.other_abis(7, 7, b), vec![]);
    // An unpinned workload runs anywhere until its switch.
    switched.abi = None;
    assert_eq!(switched.other_abis(0, 15, a), vec![(10..15, b.to_owned())]);
}

#[test]
fn a_rollback_returns_to_the_module_before_the_last_one() {
    assert_eq!(spec().rolled_back().map(|(module, _)| module), None);
    let one = upgraded(&[10]);
    assert_eq!(
        one.rolled_back().map(|(module, _)| module),
        Some(spec().module.as_str())
    );
    let two = upgraded(&[10, 20]);
    assert_eq!(
        two.rolled_back().map(|(module, _)| module),
        Some(two.upgrades[0].module.as_str())
    );
    // An upgrade that only moves the ABI keeps the module it follows.
    let mut abi_only = upgraded(&[10]);
    abi_only.upgrades.push(Upgrade {
        names: None,
        settings: None,
        at: 20,
        module: abi_only.upgrades[0].module.clone(),
        abi: Some("2".to_owned()),
        provisional: false,
        from_start: false,
    });
    assert_eq!(
        abi_only.rolled_back().map(|(module, _)| module),
        Some(spec().module.as_str())
    );
    // A rollback is itself an upgrade, so rolling it back goes forward again.
    let mut back = upgraded(&[10]);
    back.upgrades.push(Upgrade {
        names: None,
        settings: None,
        at: 20,
        module: spec().module,
        abi: None,
        provisional: false,
        from_start: false,
    });
    assert_eq!(
        back.rolled_back().map(|(module, _)| module),
        Some(back.upgrades[0].module.as_str())
    );
}

#[test]
fn a_provisional_upgrade_may_be_confirmed_or_dropped_but_not_once_settled() {
    let upgrade = |at, provisional| Upgrade {
        names: None,
        settings: None,
        at,
        module: "cd".repeat(32),
        abi: None,
        provisional,
        from_start: false,
    };
    let mut written = spec();
    written.upgrades = vec![upgrade(10, false), upgrade(20, true)];
    assert_eq!(written.reads_needed(), Some((5, "a provisional upgrade")));
    assert_eq!(WorkloadSpec::decode(&written.encode()), Ok(written.clone()));

    let mut confirmed = written.clone();
    confirmed.upgrades[1].provisional = false;
    let mut dropped = written.clone();
    dropped.upgrades.pop();
    for next in [&confirmed, &dropped, &written] {
        assert_eq!(written.conflicts_with_history(next), None);
        assert_eq!(next.upgrade_conflict(&written, Some(19)), None);
    }
    // Confirmed or dropped, the upgrade is checked again against the
    // inputs that have run.
    assert!(confirmed.upgrade_conflict(&written, Some(20)).is_some());
    // A settled upgrade is history, as before.
    let mut undone = confirmed.clone();
    undone.upgrades.pop();
    assert!(confirmed.conflicts_with_history(&undone).is_some());
    assert!(undone.upgrade_conflict(&confirmed, Some(5)).is_some());
    let mut reopened = confirmed.clone();
    reopened.upgrades[1].provisional = true;
    assert!(confirmed.conflicts_with_history(&reopened).is_some());
    // The upgrade before a provisional one stays history.
    let mut earlier = written.clone();
    earlier.upgrades.remove(0);
    assert!(written.conflicts_with_history(&earlier).is_some());
}

#[test]
fn only_the_last_upgrade_may_be_provisional() {
    let mut spec = upgraded(&[10, 20]);
    spec.upgrades[0].provisional = true;
    assert!(WorkloadSpec::decode(&spec.encode()).is_err());
    spec.upgrades[0].provisional = false;
    spec.upgrades[1].provisional = true;
    assert_eq!(WorkloadSpec::decode(&spec.encode()), Ok(spec));
}

#[test]
fn an_upgrade_from_the_start_needs_level_6_and_is_written_only_when_set() {
    let mut written = spec();
    written.upgrades = vec![Upgrade {
        names: None,
        settings: None,
        at: 10,
        module: "cd".repeat(32),
        abi: None,
        provisional: false,
        from_start: true,
    }];
    assert_eq!(
        written.reads_needed(),
        Some((6, "an upgrade from the start"))
    );
    assert!(
        String::from_utf8(written.encode())
            .unwrap()
            .contains("\"from_start\":true")
    );
    assert_eq!(WorkloadSpec::decode(&written.encode()), Ok(written.clone()));
    written.upgrades[0].from_start = false;
    assert!(
        !String::from_utf8(written.encode())
            .unwrap()
            .contains("from_start")
    );
    assert_eq!(written.reads_needed(), None);
}

#[test]
fn an_owner_needs_level_7_and_is_written_only_when_set() {
    let mut written = spec();
    assert!(
        !String::from_utf8(written.encode())
            .unwrap()
            .contains("owner")
    );
    written.owner = Some("p:alice".to_owned());
    assert_eq!(written.reads_needed(), Some((7, "an owner")));
    assert!(
        String::from_utf8(written.encode())
            .unwrap()
            .contains("\"owner\":\"p:alice\"")
    );
    assert_eq!(WorkloadSpec::decode(&written.encode()), Ok(written));
}

#[test]
fn a_view_needs_level_8_and_is_written_only_when_set() {
    let mut view = spec();
    view.view = Some("entry".to_owned());
    view.owner = Some("p:alice".to_owned());
    assert_eq!(view.reads_needed(), Some((8, "a view")));
    let json = serde_json::to_string(&view).unwrap();
    assert!(json.contains(r#""view":"entry""#), "{json}");
    assert_eq!(WorkloadSpec::decode(json.as_bytes()).unwrap(), view);
    assert!(!serde_json::to_string(&spec()).unwrap().contains("view"));
}

fn given(pairs: &[(&str, &str)]) -> GuestSettings {
    let map: std::collections::BTreeMap<String, String> = pairs
        .iter()
        .map(|(k, v)| ((*k).to_owned(), (*v).to_owned()))
        .collect();
    map.try_into().unwrap()
}

/// Settings `a` from the start, `b` from input 10 with the same module, and
/// another module from 20 that names none.
fn resettled() -> WorkloadSpec {
    let mut spec = upgraded(&[10, 20]);
    spec.settings = given(&[("limit", "30")]);
    spec.upgrades[0].module = spec.module.clone();
    spec.upgrades[0].settings = Some(given(&[("limit", "40")]));
    spec
}

#[test]
fn settings_hold_from_their_input_until_others_are_named() {
    let spec = resettled();
    for (at, limit) in [(0, "30"), (9, "30"), (10, "40"), (19, "40"), (20, "40")] {
        assert_eq!(spec.settings_at(at).get("limit"), Some(limit), "input {at}");
    }
    // An upgrade can also drop every setting.
    let mut dropped = spec;
    dropped.upgrades[1].settings = Some(GuestSettings::default());
    assert!(dropped.settings_at(20).is_empty());
}

#[test]
fn a_rollback_returns_the_settings_too() {
    let mut spec = resettled();
    // The last upgrade changed the module and kept the settings.
    assert_eq!(
        spec.rolled_back(),
        Some((spec.module.as_str(), given(&[("limit", "40")]).into()))
    );
    // One that changed the settings alone goes back to the ones before.
    spec.upgrades.pop();
    assert_eq!(
        spec.rolled_back(),
        Some((spec.module.as_str(), given(&[("limit", "30")]).into()))
    );
}

#[test]
fn settings_already_run_under_are_history() {
    let before = resettled();
    let mut next = before.clone();
    next.settings = given(&[("limit", "31")]);
    assert!(
        before
            .conflicts_with_history(&next)
            .unwrap()
            .contains("settings")
    );
    let mut next = before.clone();
    next.upgrades[0].settings = Some(given(&[("limit", "41")]));
    assert!(
        before
            .conflicts_with_history(&next)
            .unwrap()
            .contains("upgrade")
    );
}

#[test]
fn settings_need_a_node_that_reads_them() {
    let mut spec = spec();
    assert_eq!(spec.reads_needed(), None);
    spec.settings = given(&[("limit", "30")]);
    assert_eq!(spec.reads_needed(), Some((SETTINGS_READS, "settings")));
    assert_eq!(
        upgraded(&[10]).reads_needed(),
        None,
        "an upgrade that names no settings is read as before"
    );
    assert_eq!(
        resettled().reads_needed(),
        Some((SETTINGS_READS, "settings"))
    );
    const { assert!(SETTINGS_READS <= crate::node::READS) };
}

#[test]
fn a_spec_without_settings_is_written_as_before() {
    let json = String::from_utf8(upgraded(&[10]).encode()).unwrap();
    assert!(!json.contains("settings"), "{json}");
    let back = WorkloadSpec::decode(&resettled().encode()).unwrap();
    assert_eq!(back, resettled());
}

const FETCH: &str = "felixd:http/fetch@0.1.0";

/// `in` reads the spec's input, and each of `asks` is bound to its target.
fn names(asks: &[(&str, &str)]) -> GuestNames {
    let mut json = serde_json::json!({"in": {"read": "sensors"}});
    for (name, target) in asks {
        json[name] = serde_json::json!({"ask": {"kind": FETCH, "target": target}});
    }
    serde_json::from_value(json).unwrap()
}

/// Names from the start, others from input 10 with the same module, and
/// another module from 20 that keeps them.
fn renamed() -> WorkloadSpec {
    let mut spec = upgraded(&[10, 20]);
    spec.names = names(&[("api", "https://old.example/")]);
    spec.upgrades[0].module = spec.module.clone();
    spec.upgrades[0].names = Some(names(&[("api", "https://new.example/")]));
    spec
}

#[test]
fn names_hold_from_their_input_and_round_trip() {
    let spec = renamed();
    assert_eq!(WorkloadSpec::decode(&spec.encode()), Ok(spec.clone()));
    for (at, target) in [(0, "old"), (9, "old"), (10, "new"), (20, "new")] {
        let asked = spec.names_at(at).resolve("api", Some("x")).unwrap();
        assert_eq!(asked.target, Some(format!("https://{target}.example/x")));
    }
    assert_eq!(spec.bindings_problem(), None);
    assert_eq!(spec.reads_needed(), Some((NAMES_READS, "names")));
    let (module, given) = spec.rolled_back().unwrap();
    assert_eq!((module, &given.names), (&*spec.module, spec.names_at(10)));
}

/// Names that ask make the workload one that reads answers, and what they
/// name is what a node has to serve.
#[test]
fn what_the_names_ask_for_is_what_the_spec_binds() {
    let mut spec = spec();
    spec.names = names(&[]);
    assert!(!spec.asks() && !spec.merged());
    spec.names = names(&[("api", "https://a.example/")]);
    assert!(spec.asks() && spec.merged());
    assert_eq!(spec.sources(), ["sensors", "wl.temp.resp"]);
    assert_eq!(spec.bound_kinds(), BTreeSet::from([FETCH.to_owned()]));
    assert!(!spec.served_by(&BTreeSet::new()));
    // A kind only a later upgrade asks for counts as well.
    let mut later = renamed();
    let clock = r#"{"in":{"read":"sensors"},"clock":{"ask":{"kind":"felixd:time/now@0.1.0"}}}"#;
    later.upgrades[1].names = Some(serde_json::from_str(clock).unwrap());
    assert_eq!(later.bound_kinds().len(), 2);
}

#[test]
fn bindings_that_do_not_hold_together_are_told() {
    let problem = |change: &dyn Fn(&mut WorkloadSpec)| {
        let mut spec = renamed();
        change(&mut spec);
        spec.bindings_problem().unwrap_or_default()
    };
    assert_eq!(problem(&|_| {}), "");
    assert!(problem(&|s| s.inputs.push("more".into())).contains("no name reads"));
    assert!(problem(&|s| s.inputs = vec!["other".into()]).contains("no name reads its input"));
    assert!(problem(&|s| s.effects.kinds = [FETCH.to_owned()].into()).contains("beside its names"));
    assert!(problem(&|s| s.upgrades[0].names = Some(names(&[]))).contains("ask for no effect"));
    let moved = r#"{"in":{"read":"elsewhere"},"api":{"ask":{"kind":"felixd:time/now@0.1.0"}}}"#;
    let moved: GuestNames = serde_json::from_str(moved).unwrap();
    assert!(problem(&|s| s.upgrades[0].names = Some(moved.clone())).contains("sensors"));
    assert_eq!(problem(&|s| s.effects.max_outstanding = Some(4)), "");
    let mut quiet = spec();
    quiet.names = names(&[]);
    quiet.effects.max_outstanding = Some(4);
    assert!(quiet.bindings_problem().is_some());
    // The first effect cannot come with an upgrade either.
    let mut first = spec();
    first.upgrades = upgraded(&[10]).upgrades;
    first.upgrades[0].names = Some(names(&[("api", "https://a.example/")]));
    assert!(first.bindings_problem().unwrap().contains("asked for none"));
    // Going over to names, the lists stay for the inputs already run.
    first.effects.kinds.insert(FETCH.into());
    assert_eq!(first.bindings_problem(), None);
}

#[test]
fn names_already_run_under_are_history() {
    let before = renamed();
    let mut next = before.clone();
    next.names = names(&[("api", "https://other.example/")]);
    assert!(
        before
            .conflicts_with_history(&next)
            .unwrap()
            .contains("names")
    );
    let mut next = before.clone();
    next.upgrades[0].names = None;
    assert!(
        before
            .conflicts_with_history(&next)
            .unwrap()
            .contains("upgrade")
    );
}

/// The alarm needs its level whether the spec binds its kind among its
/// effects or by a name (#456).
#[test]
fn an_alarm_bound_by_a_name_needs_the_alarm_level() {
    let alarm = (crate::alarm::READS, "an alarm");
    let mut effects = spec();
    effects.effects.kinds.insert(crate::alarm::KIND.to_owned());
    assert_eq!(effects.reads_needed(), Some(alarm));
    let mut named = spec();
    named.names = serde_json::from_value(serde_json::json!({
        "wake": {"ask": {"kind": crate::alarm::KIND}},
    }))
    .unwrap();
    assert_eq!(named.reads_needed(), Some(alarm));
}

/// A spec that starts from another workload's state needs the seed's level,
/// and keeps that start for good (#480).
#[test]
fn a_start_from_another_state_needs_its_level_and_stays() {
    let seed = crate::seed::Seed {
        workload: "orders".to_owned(),
        at: 7,
        module: "11".repeat(32),
        chunks: vec![crate::seed::SeedChunk {
            sha256: "22".repeat(32),
            address: "33".repeat(32),
        }],
        outstanding: Vec::new(),
        alarm: None,
    };
    let mut copy = spec();
    copy.start_from = Some(seed.clone());
    assert_eq!(
        copy.reads_needed(),
        Some((crate::seed::READS, "a start from another workload's state"))
    );
    let json = serde_json::to_string(&copy).unwrap();
    assert!(
        json.contains(r#""start_from":{"workload":"orders""#),
        "{json}"
    );
    assert_eq!(WorkloadSpec::decode(json.as_bytes()).unwrap(), copy);
    assert!(
        !serde_json::to_string(&spec())
            .unwrap()
            .contains("start_from")
    );
    let mut other = copy.clone();
    other.start_from.as_mut().unwrap().at = 8;
    assert!(copy.conflicts_with_history(&other).is_some());
    assert!(copy.conflicts_with_history(&spec()).is_some());
    assert_eq!(copy.conflicts_with_history(&copy.clone()), None);

    // Answers to the source's outstanding requests reach only a copy that
    // asks for effects.
    copy.start_from.as_mut().unwrap().outstanding = vec![crate::seed::SeedRequest {
        input_offset: 6,
        index: 0,
        epoch: 2,
    }];
    assert!(
        copy.bindings_problem()
            .is_some_and(|why| why.contains("outstanding"))
    );
    assert_eq!(copy.start_from.as_ref().unwrap().epoch_floor(), 2);
}

fn reads_alerts() -> WorkloadSpec {
    let mut spec = spec();
    spec.inputs = vec!["wl.boiler.out".to_owned(), "sensors".to_owned()];
    spec.reads_output = [("wl.boiler.out".to_owned(), "alert".to_owned())].into();
    spec
}

#[test]
fn an_input_is_read_for_the_output_the_spec_names() {
    let spec = reads_alerts();
    assert_eq!(spec.output_read("wl.boiler.out"), "alert");
    assert_eq!(spec.output_read("wl.other.out"), "out");
    assert_eq!(spec.bindings_problem(), None);
    assert_eq!(WorkloadSpec::decode(&spec.encode()), Ok(spec.clone()));
    // An older build ignores the field, so it may not run the workload.
    let (level, field) = spec.reads_needed().unwrap();
    assert_eq!(
        (level, field),
        (OUTPUT_READS, "a named output of another workload")
    );
    assert!(level <= crate::node::READS);
    // Without the field a spec reads and compares as it did before it.
    let plain = WorkloadSpec {
        reads_output: BTreeMap::new(),
        ..spec
    };
    let text = String::from_utf8(plain.encode()).unwrap();
    assert!(!text.contains("reads_output"), "{text}");
}

#[test]
fn an_output_no_input_can_hold_is_told() {
    let problem = |stream: &str, name: &str| {
        let mut spec = reads_alerts();
        spec.reads_output = [(stream.to_owned(), name.to_owned())].into();
        spec.bindings_problem().unwrap_or_default()
    };
    assert!(problem("wl.other.out", "alert").contains("not an input"));
    assert!(problem("sensors", "alert").contains("not a workload's output"));
    assert!(problem("wl.boiler.out", "Alert").contains("a-z"));
    assert!(problem("wl.boiler.out", "").contains("a-z"));
    // The one it is read for anyway has one way to be written.
    assert!(problem("wl.boiler.out", "out").contains("when none is named"));
}

#[test]
fn the_output_an_input_is_read_for_is_history() {
    let before = reads_alerts();
    let mut next = before.clone();
    assert_eq!(before.conflicts_with_history(&next), None);
    next.reads_output.clear();
    let why = before.conflicts_with_history(&next).unwrap();
    assert!(why.contains("alert of wl.boiler.out"), "{why}");
    assert!(
        next.conflicts_with_history(&before)
            .unwrap()
            .contains("output out")
    );
}

#[test]
fn a_removed_spec_round_trips_and_needs_its_level() {
    let removed = WorkloadSpec {
        state: WorkloadState::Removed,
        ..spec()
    };
    let encoded = removed.encode();
    let json = std::str::from_utf8(&encoded).unwrap();
    assert!(json.contains(r#""state":"removed""#), "{json}");
    assert_eq!(WorkloadSpec::decode(&encoded), Ok(removed.clone()));
    assert_eq!(
        removed.reads_needed(),
        Some((REMOVED_READS, "a removed workload"))
    );
    const { assert!(REMOVED_READS <= crate::node::READS) };
}
