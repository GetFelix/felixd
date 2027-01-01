use felixd_core::spec::{
    DEFAULT_SNAPSHOT_EVERY, Effects, Group, Limits, RestartIntensity, WorkloadSpec,
};

use super::Named;
use crate::admission;

fn kept() -> WorkloadSpec {
    let mut spec = admission::running("counter", "abc", vec!["in".to_owned()]);
    spec.snapshot_every = 5;
    spec.snapshot_every_ms = Some(60_000);
    spec.snapshot_every_fuel = Some(1_000_000);
    spec.keep_snapshots = Some(3);
    spec.restart_intensity = Some(RestartIntensity {
        max_takeovers: 4,
        window_ms: 10_000,
    });
    spec.limits = Limits {
        fuel_per_call: 7,
        max_memory_bytes: 8,
        snapshot_fuel: 9,
    };
    spec.group = Some(Group {
        name: "pair".to_owned(),
        members: vec!["counter".to_owned(), "other".to_owned()],
        spread: Some("zone".to_owned()),
    });
    spec.effects = Effects {
        kinds: ["felixd:http/fetch@0.1.0".to_owned()].into(),
        credentials: ["github".to_owned()].into(),
        max_outstanding: None,
    };
    spec.on = [("zone".to_owned(), "a".to_owned())].into();
    spec.labels = [("team".to_owned(), "billing".to_owned())].into();
    spec
}

#[test]
fn a_run_with_nothing_to_keep_takes_the_defaults_for_what_it_leaves_out() {
    let settings = Named::default().over(None);
    assert_eq!(settings.snapshot_every, DEFAULT_SNAPSHOT_EVERY);
    assert_eq!(settings.snapshot_every_ms, None);
    assert_eq!(settings.snapshot_every_fuel, None);
    assert_eq!(settings.keep_snapshots, None);
    assert_eq!(settings.restart_intensity, None);
    assert_eq!(settings.limits, Limits::default());
    assert_eq!(settings.group, None);
    assert!(settings.effects.is_empty());
    assert!(settings.on.is_empty());
    assert!(settings.labels.is_empty());
}

#[test]
fn an_upgrade_that_names_nothing_keeps_every_setting_of_the_spec_it_replaces() {
    let kept = kept();
    let settings = Named::default().over(Some(&kept));
    assert_eq!(settings.snapshot_every, 5);
    assert_eq!(settings.snapshot_every_ms, Some(60_000));
    assert_eq!(settings.snapshot_every_fuel, Some(1_000_000));
    assert_eq!(settings.keep_snapshots, Some(3));
    assert_eq!(settings.restart_intensity, kept.restart_intensity);
    assert_eq!(settings.limits, kept.limits);
    assert_eq!(settings.group, kept.group);
    assert_eq!(settings.effects, kept.effects);
    assert_eq!(settings.on, kept.on);
    assert_eq!(settings.labels, kept.labels);
}

#[test]
fn a_setting_named_on_an_upgrade_replaces_only_that_setting() {
    let kept = kept();
    let named = Named {
        snapshot_every: Some(50),
        fuel_per_call: Some(70),
        ..Named::default()
    };
    let settings = named.over(Some(&kept));
    assert_eq!(settings.snapshot_every, 50);
    assert_eq!(settings.snapshot_every_ms, Some(60_000));
    assert_eq!(
        settings.limits,
        Limits {
            fuel_per_call: 70,
            ..kept.limits
        }
    );
}

#[test]
fn effects_named_on_an_upgrade_replace_the_whole_set() {
    let kept = kept();
    let named = Named {
        effects: Some(Effects {
            kinds: ["felixd:mail/send@0.1.0".to_owned()].into(),
            credentials: Default::default(),
            max_outstanding: None,
        }),
        ..Named::default()
    };
    let settings = named.over(Some(&kept));
    assert_eq!(settings.effects, named.effects.unwrap());
    assert_eq!(settings.limits, kept.limits);
}

#[test]
fn labels_named_on_an_upgrade_replace_the_whole_set() {
    let kept = kept();
    let named = Named {
        on: Some([("disk".to_owned(), "ssd".to_owned())].into()),
        ..Named::default()
    };
    let settings = named.over(Some(&kept));
    assert_eq!(settings.on, named.on.unwrap());
    // An empty set named clears them.
    let cleared = Named {
        on: Some(Default::default()),
        ..Named::default()
    };
    assert!(cleared.over(Some(&kept)).on.is_empty());
}

#[test]
fn operator_labels_named_on_an_upgrade_replace_the_whole_set_and_place_nothing() {
    let kept = kept();
    let named = Named {
        labels: Some([("tier".to_owned(), "gold".to_owned())].into()),
        ..Named::default()
    };
    let settings = named.over(Some(&kept));
    assert_eq!(settings.labels, named.labels.unwrap());
    // Where the workload runs stays as it was.
    assert_eq!(settings.on, kept.on);
    let cleared = Named {
        labels: Some(Default::default()),
        ..Named::default()
    };
    assert!(cleared.over(Some(&kept)).labels.is_empty());
}

/// A module on contract 0.4 that binds effects needs record level 10, which
/// no field of its spec says (#382); one on 0.3, or one that binds none,
/// needs what its fields do.
#[test]
fn a_contract_04_module_that_binds_effects_needs_level_10() {
    let mut spec = admission::running("wl", "abc", vec!["in".to_owned()]);
    assert_eq!(super::needs_for(&spec, "0.4.0", false), None);
    spec.effects
        .kinds
        .insert("felixd:http/fetch@0.1.0".to_owned());
    let bound = spec.reads_needed();
    assert!(bound.is_some_and(|(level, _)| level < 10));
    assert_eq!(super::needs_for(&spec, "0.3.0", false), bound);
    assert_eq!(
        super::needs_for(&spec, "0.4.0", false).map(|(level, _)| level),
        Some(10)
    );
}

/// A module on contract 0.5 is one no build below the level knows, whether
/// or not its spec gives it settings, and settings need the level whatever
/// their module is on.
#[test]
fn a_contract_05_module_or_settings_need_the_settings_level() {
    use felixd_core::spec::SETTINGS_READS;
    let mut spec = admission::running("wl", "abc", vec!["in".to_owned()]);
    let level =
        |spec: &_, contract| super::needs_for(spec, contract, false).map(|(level, _)| level);
    assert_eq!(level(&spec, "0.5.0"), Some(SETTINGS_READS));
    spec.settings = std::collections::BTreeMap::from([("above".to_owned(), "80".to_owned())])
        .try_into()
        .unwrap();
    assert_eq!(level(&spec, "0.5.0"), Some(SETTINGS_READS));
    assert_eq!(spec.reads_needed(), Some((SETTINGS_READS, "settings")));
}

/// A module on contract 0.7 takes calls, which no build below the calls
/// level knows, so it needs that level with or without names; one on 0.6
/// needs only what its spec has.
#[test]
fn a_contract_07_module_needs_the_calls_level() {
    use felixd_core::spec::ANSWERS_READS;
    let spec = admission::running("wl", "abc", vec!["in".to_owned()]);
    assert_eq!(
        super::needs_for(&spec, "0.7.0", false),
        Some((ANSWERS_READS, "a module on workload contract 0.7"))
    );
    assert_eq!(super::needs_for(&spec, "0.6.0", false), None);
}

/// A module on contract 0.8 reads each step's output offset, which no build
/// below level 23 passes.
#[test]
fn a_contract_08_module_needs_its_level() {
    use felixd_core::spec::CONTRACT_08_READS;
    let spec = admission::running("wl", "abc", vec!["in".to_owned()]);
    assert_eq!(
        super::needs_for(&spec, "0.8.0", false),
        Some((CONTRACT_08_READS, "a module on workload contract 0.8"))
    );
}

/// `--max-outstanding` alone changes the bound and nothing else, so a workload
/// that went over to names keeps what its earlier inputs could ask for.
#[test]
fn a_bound_named_alone_keeps_the_effects() {
    let mut kept = crate::admission::running("wl", &"ab".repeat(32), vec!["in".to_owned()]);
    kept.effects
        .kinds
        .insert("felixd:time/now@0.1.0".to_owned());
    let named = Named {
        effects: Some(Effects {
            max_outstanding: Some(3),
            ..Effects::default()
        }),
        ..Named::default()
    };
    let resolved = named.over(Some(&kept)).effects;
    assert_eq!(resolved.kinds, kept.effects.kinds);
    assert_eq!(resolved.max_outstanding, Some(3));
}

#[test]
fn default_abi_pins_unless_a_pre_level_one_node_is_up() {
    use felixd_core::node::{NodeInfo, READS};

    let own = "felixd-1/wasmtime-50.0.0/x86_64";
    // Empty cluster (no nodes registered yet): pins by default.
    assert_eq!(
        super::default_abi_for(std::iter::empty::<(&str, &[u8])>(), own),
        Some(own.to_owned())
    );

    let modern = NodeInfo {
        version: "0.2.0".to_owned(),
        max_workloads: 4,
        held: 0,
        draining: None,
        blocked: false,
        assignments: None,
        reads: READS,
        abi: Some(own.to_owned()),
        serves: Default::default(),
        labels: Default::default(),
        resources: Default::default(),
        machine: None,
        claims: Default::default(),
        alarms: Default::default(),
    }
    .encode();
    assert_eq!(
        super::default_abi_for([("n1", modern.as_slice())], own),
        Some(own.to_owned())
    );

    let legacy = NodeInfo {
        version: "0.0.9".to_owned(),
        max_workloads: 4,
        held: 0,
        draining: None,
        blocked: false,
        assignments: None,
        reads: 0,
        abi: None,
        serves: Default::default(),
        labels: Default::default(),
        resources: Default::default(),
        machine: None,
        claims: Default::default(),
        alarms: Default::default(),
    }
    .encode();
    assert_eq!(
        super::default_abi_for([("n1", modern.as_slice()), ("old", legacy.as_slice())], own),
        None
    );
}

#[test]
fn unpinned_abi_clears_a_kept_pin() {
    let mut kept = kept();
    kept.abi = Some("felixd-1/wasmtime-50.0.0/x86_64".to_owned());
    assert_eq!(Named::default().over(Some(&kept)).abi, kept.abi);
    let cleared = Named {
        unpinned_abi: true,
        ..Named::default()
    };
    assert_eq!(cleared.over(Some(&kept)).abi, None);
}
