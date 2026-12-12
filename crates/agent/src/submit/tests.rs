use felixd_core::spec::{DEFAULT_SNAPSHOT_EVERY, Group, Limits, RestartIntensity, WorkloadSpec};

use super::Named;
use crate::admission;

fn kept() -> WorkloadSpec {
    let mut spec = admission::running("counter", "abc", vec!["in".to_owned()]);
    spec.snapshot_every = 5;
    spec.snapshot_every_ms = Some(60_000);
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
    });
    spec
}

#[test]
fn a_run_with_nothing_to_keep_takes_the_defaults_for_what_it_leaves_out() {
    let settings = Named::default().over(None);
    assert_eq!(settings.snapshot_every, DEFAULT_SNAPSHOT_EVERY);
    assert_eq!(settings.snapshot_every_ms, None);
    assert_eq!(settings.keep_snapshots, None);
    assert_eq!(settings.restart_intensity, None);
    assert_eq!(settings.limits, Limits::default());
    assert_eq!(settings.group, None);
}

#[test]
fn an_upgrade_that_names_nothing_keeps_every_setting_of_the_spec_it_replaces() {
    let kept = kept();
    let settings = Named::default().over(Some(&kept));
    assert_eq!(settings.snapshot_every, 5);
    assert_eq!(settings.snapshot_every_ms, Some(60_000));
    assert_eq!(settings.keep_snapshots, Some(3));
    assert_eq!(settings.restart_intensity, kept.restart_intensity);
    assert_eq!(settings.limits, kept.limits);
    assert_eq!(settings.group, kept.group);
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
