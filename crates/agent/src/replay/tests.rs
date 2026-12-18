use super::*;

fn trimmed(oldest: u64) -> anyhow::Error {
    Trimmed {
        stream: "wl.a.in".into(),
        requested: 0,
        oldest,
    }
    .into()
}

#[test]
fn a_target_older_than_the_oldest_kept_snapshot_names_where_replay_can_start() {
    let message = older_than_snapshots(
        trimmed(110),
        &Start::Initial(Initial::NoSnapshot),
        &[100, 120],
        40,
        0,
    )
    .to_string();
    assert_eq!(
        message,
        "felixd replay: input 40 is older than the oldest snapshot it can restore, which is of input 120, \
         and wl.a.in no longer holds the inputs before offset 110; the oldest offset replay can reach is 120"
    );
}

#[test]
fn trimmed_inputs_without_a_kept_snapshot_are_explained_as_before() {
    let message = older_than_snapshots(
        trimmed(110),
        &Start::Initial(Initial::NoSnapshot),
        &[],
        40,
        0,
    )
    .to_string();
    assert!(message.starts_with("felixd replay needs wl.a.in from offset 0"));
}

#[test]
fn a_replay_from_the_start_keeps_the_plain_explanation() {
    let message = older_than_snapshots(
        trimmed(110),
        &Start::Initial(Initial::Requested),
        &[100, 120],
        40,
        0,
    )
    .to_string();
    assert!(message.starts_with("felixd replay needs wl.a.in from offset 0"));
}

#[test]
fn any_other_error_is_left_as_it_was() {
    let message = older_than_snapshots(
        anyhow!("connection reset"),
        &Start::Initial(Initial::NoSnapshot),
        &[100, 120],
        40,
        0,
    )
    .to_string();
    assert_eq!(message, "connection reset");
}

#[test]
fn a_diff_can_start_one_input_after_the_oldest_kept_snapshot() {
    let message = older_than_snapshots(
        trimmed(110),
        &Start::Initial(Initial::NoSnapshot),
        &[100, 120],
        40,
        1,
    )
    .to_string();
    assert!(
        message.ends_with("the oldest offset replay can reach is 121"),
        "{message}"
    );
}

#[test]
fn a_snapshot_whose_next_input_is_gone_is_not_where_replay_can_start() {
    let message = older_than_snapshots(
        trimmed(110),
        &Start::Initial(Initial::NoSnapshot),
        &[100, 120],
        40,
        0,
    )
    .to_string();
    assert!(message.contains("of input 120"), "{message}");
    assert!(!message.contains("of input 100"), "{message}");
}

#[test]
fn only_fuel_per_call_and_max_memory_count_as_lowered() {
    let old = Limits {
        fuel_per_call: 100,
        max_memory_bytes: 1 << 20,
        snapshot_fuel: 50,
    };
    let same_or_more = Limits {
        fuel_per_call: 200,
        snapshot_fuel: 1,
        ..old
    };
    assert!(lowered_limits(&old, &old).is_empty());
    assert!(lowered_limits(&old, &same_or_more).is_empty());
    let less = Limits {
        fuel_per_call: 7,
        max_memory_bytes: 1 << 16,
        ..old
    };
    assert_eq!(
        lowered_limits(&old, &less),
        [
            "fuel per call 100 -> 7",
            "max memory 1048576 -> 65536 bytes"
        ]
    );
}

#[test]
fn a_plain_run_after_raised_limits_lowers_them_to_the_defaults() {
    let raised = Limits {
        fuel_per_call: Limits::default().fuel_per_call * 2,
        ..Limits::default()
    };
    let plain = crate::submit::Named::default().over(None).limits;
    assert_eq!(lowered_limits(&raised, &plain).len(), 1);
}
