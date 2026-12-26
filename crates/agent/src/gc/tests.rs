use super::*;

const A: &str = "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa";
const B: &str = "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb";
const HOUR: u64 = 3_600_000;

#[test]
fn only_module_and_chunk_keys_are_collected() {
    assert_eq!(module_of(A), Some(A));
    assert_eq!(module_of(&format!("{A}/0")), Some(A));
    assert_eq!(module_of(&format!("{A}/15")), Some(A));
    assert_eq!(module_of(RECORD), None);
    assert_eq!(module_of(&format!("{A}/")), None);
    assert_eq!(module_of(&format!("{A}/x")), None);
    assert_eq!(module_of(&A.to_uppercase()), None);
    assert_eq!(module_of(&A[1..]), None);
}

#[test]
fn a_spec_names_its_module_and_each_upgrades() {
    let mut spec: WorkloadSpec = serde_json::from_value(serde_json::json!({
        "module": A,
        "input": "in",
        "output": "wl.x.out",
        "state": "running",
    }))
    .unwrap();
    spec.upgrades
        .push(serde_json::from_value(serde_json::json!({"at": 4, "module": B})).unwrap());
    assert_eq!(named([&spec]), BTreeSet::from([A.to_owned(), B.to_owned()]));
    // One it should change to is about to be tried.
    let c = "c".repeat(64);
    spec.change = Some(serde_json::from_value(serde_json::json!({"module": c})).unwrap());
    assert!(named([&spec]).contains(&c));
}

fn unnamed(keys: &[(&str, u64)]) -> BTreeMap<String, u64> {
    keys.iter().map(|(k, v)| ((*k).to_owned(), *v)).collect()
}

#[test]
fn a_key_found_unnamed_waits_out_the_grace_period_first() {
    let found = unnamed(&[(A, 7)]);
    let first = plan(&found, &Recorded::default(), 10 * HOUR, HOUR);
    assert!(first.delete.is_empty());
    assert_eq!(
        first.record.keys[A],
        Seen {
            version: 7,
            since_ms: 10 * HOUR
        }
    );
    // Too soon: kept, with its first time.
    let soon = plan(&found, &first.record, 10 * HOUR + HOUR - 1, HOUR);
    assert!(soon.delete.is_empty());
    assert_eq!(soon.record, first.record);
    let later = plan(&found, &first.record, 11 * HOUR, HOUR);
    assert_eq!(later.delete, [(A.to_owned(), 7)]);
    assert!(later.record.keys.is_empty());
}

#[test]
fn a_key_written_again_waits_again() {
    let first = plan(&unnamed(&[(A, 7)]), &Recorded::default(), 0, HOUR);
    // Put again since, as a submit does: a new version.
    let again = plan(&unnamed(&[(A, 9)]), &first.record, 2 * HOUR, HOUR);
    assert!(again.delete.is_empty());
    assert_eq!(
        again.record.keys[A],
        Seen {
            version: 9,
            since_ms: 2 * HOUR
        }
    );
}

#[test]
fn a_key_named_again_is_dropped_from_the_record() {
    let first = plan(&unnamed(&[(A, 7), (B, 3)]), &Recorded::default(), 0, HOUR);
    // A spec names A now: it is not among the unnamed.
    let next = plan(&unnamed(&[(B, 3)]), &first.record, 2 * HOUR, HOUR);
    assert_eq!(next.delete, [(B.to_owned(), 3)]);
    assert!(next.record.keys.is_empty());
}

#[test]
fn no_grace_still_needs_a_second_run() {
    let first = plan(&unnamed(&[(A, 7)]), &Recorded::default(), 5, 0);
    assert!(first.delete.is_empty());
    let next = plan(&unnamed(&[(A, 7)]), &first.record, 6, 0);
    assert_eq!(next.delete, [(A.to_owned(), 7)]);
}
