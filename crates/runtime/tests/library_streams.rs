//! The streams of the workload library through the host: what each makes of
//! its settings and records, and that a restored one carries on as the one it
//! was taken from.

mod common;

use std::collections::{BTreeMap, HashMap};
use std::sync::{LazyLock, Mutex};

use common::{input, outputs};
use felixd_core::guest_settings::GuestSettings;
use felixd_runtime::{Compiled, Input, Limits, LoadError, Output, Runtime, Stepped, Workload};

const SECOND: u64 = 1_000_000;
/// 2026-12-25T00:00:00Z.
const DAY: u64 = 1_798_156_800 * SECOND;

fn settings(pairs: &[(&str, &str)]) -> GuestSettings {
    let map: BTreeMap<String, String> = pairs
        .iter()
        .map(|(k, v)| ((*k).to_owned(), (*v).to_owned()))
        .collect();
    map.try_into().unwrap()
}

/// Compiled once per test binary: compiling is most of what a load costs.
fn compiled(name: &str) -> (Runtime, Compiled) {
    static DONE: LazyLock<(Runtime, Mutex<HashMap<String, Compiled>>)> =
        LazyLock::new(|| (Runtime::new().unwrap(), Mutex::default()));
    let (runtime, modules) = &*DONE;
    let mut modules = modules.lock().unwrap_or_else(|e| e.into_inner());
    let compiled = modules
        .entry(name.to_owned())
        .or_insert_with(|| runtime.compile(&felixd_testkit::workload(name)).unwrap());
    (runtime.clone(), compiled.clone())
}

fn try_load(name: &str, pairs: &[(&str, &str)]) -> Result<Workload, LoadError> {
    let (runtime, compiled) = compiled(name);
    runtime.instantiate(&compiled, Limits::default(), &settings(pairs).into())
}

fn load(name: &str, pairs: &[(&str, &str)]) -> Workload {
    let wl = try_load(name, pairs).unwrap();
    assert!(wl.failure().is_none(), "{:?}", wl.failure());
    wl
}

/// What `name` says of settings it cannot use.
fn refusal(name: &str, pairs: &[(&str, &str)]) -> String {
    match try_load(name, pairs) {
        Err(LoadError::Settings(why)) => why,
        Err(other) => panic!("expected a refusal, got {other}"),
        Ok(_) => panic!("{name} took {pairs:?}"),
    }
}

/// Steps `payload`, appended `seconds` into the day.
fn at(wl: &mut Workload, seconds: u64, payload: &str) -> Stepped {
    wl.step(Input {
        timestamp_micros: DAY + seconds * SECOND,
        ..input(seconds, payload.as_bytes())
    })
    .unwrap()
}

/// Each output as `name key payload`.
fn said(stepped: Stepped) -> Vec<String> {
    outputs(stepped)
        .into_iter()
        .map(|Output { name, key, payload }| {
            format!(
                "{name} {} {}",
                key.map_or("-".to_owned(), |k| String::from_utf8(k).unwrap()),
                String::from_utf8(payload).unwrap()
            )
        })
        .collect()
}

fn rejected(stepped: Stepped) -> u32 {
    match stepped {
        Stepped::Rejected { code, .. } => code,
        Stepped::Outputs(outputs) => panic!("expected a rejection, got {outputs:?}"),
    }
}

/// Another instance under `pairs`, restored from `wl`'s snapshot.
fn resumed(name: &str, pairs: &[(&str, &str)], wl: &mut Workload) -> Workload {
    let chunks = wl.snapshot().unwrap();
    let chunks: Vec<&[u8]> = chunks.iter().map(Vec::as_slice).collect();
    let mut next = load(name, pairs);
    next.restore(&chunks).unwrap();
    assert_eq!(next.inspect().unwrap(), wl.inspect().unwrap());
    next
}

const PUMPS: &[(&str, &str)] = &[
    ("key", "/pump"),
    ("value", "/temp"),
    ("above", "80"),
    ("for", "3m"),
];

fn temp(pump: &str, temp: f64) -> String {
    format!(r#"{{"pump":"{pump}","temp":{temp}}}"#)
}

#[test]
fn an_alert_comes_once_a_reading_has_stayed_past_its_limit() {
    let mut wl = load("threshold", PUMPS);
    assert!(said(at(&mut wl, 0, &temp("a", 79.0))).is_empty());
    assert!(said(at(&mut wl, 60, &temp("a", 81.0))).is_empty());
    // Another pump's readings are its own.
    assert!(said(at(&mut wl, 100, &temp("b", 95.5))).is_empty());
    assert!(said(at(&mut wl, 239, &temp("a", 82.0))).is_empty());
    assert_eq!(
        said(at(&mut wl, 240, &temp("a", 83.5))),
        [concat!(
            r#"alert a {"key":"a","state":"alert","value":83.5,"limit":80.0,"#,
            r#""since":"2026-12-25T00:01:00.000Z","at":"2026-12-25T00:04:00.000Z"}"#
        )]
    );
    // Said once, until it is over.
    assert!(said(at(&mut wl, 300, &temp("a", 99.0))).is_empty());
    assert_eq!(
        wl.inspect().unwrap(),
        r#"{"alerting":1,"alerts":1,"past-limit":2}"#
    );
    assert_eq!(
        said(at(&mut wl, 360, &temp("a", 80.0))),
        [concat!(
            r#"alert a {"key":"a","state":"ok","value":80.0,"limit":null,"#,
            r#""since":"2026-12-25T00:01:00.000Z","at":"2026-12-25T00:06:00.000Z"}"#
        )]
    );
    // One that came back before its time was up was never an alert.
    assert!(said(at(&mut wl, 361, &temp("b", 20.0))).is_empty());
    assert_eq!(
        wl.inspect().unwrap(),
        r#"{"alerting":0,"alerts":1,"past-limit":0}"#
    );
}

#[test]
fn a_reading_can_be_too_low() {
    let mut wl = load("threshold", &[("below", "5"), ("above", "30")]);
    assert_eq!(said(at(&mut wl, 0, r#"{"value":4.9}"#)).len(), 1);
    assert_eq!(said(at(&mut wl, 1, r#"{"value":5}"#)).len(), 1);
    assert_eq!(said(at(&mut wl, 2, r#"{"value":31}"#)).len(), 1);
}

#[test]
fn records_without_the_fields_are_rejected_and_the_workload_carries_on() {
    let mut wl = load("threshold", PUMPS);
    assert_eq!(rejected(at(&mut wl, 0, "temp=3")), 1);
    assert_eq!(rejected(at(&mut wl, 1, r#"{"temp":90}"#)), 2);
    assert_eq!(rejected(at(&mut wl, 2, r#"{"pump":"a","temp":"hot"}"#)), 2);
    assert!(said(at(&mut wl, 3, &temp("a", 90.0))).is_empty());
}

#[test]
fn a_workload_holds_no_more_keys_than_its_settings_allow() {
    let mut wl = load(
        "threshold",
        &[
            ("key", "/pump"),
            ("value", "/temp"),
            ("above", "80"),
            ("max-keys", "2"),
        ],
    );
    for pump in ["a", "b"] {
        assert_eq!(said(at(&mut wl, 0, &temp(pump, 90.0))).len(), 1);
    }
    assert_eq!(rejected(at(&mut wl, 1, &temp("c", 90.0))), 3);
    // A reading within the limit takes no room.
    assert!(said(at(&mut wl, 2, &temp("c", 10.0))).is_empty());
    assert_eq!(said(at(&mut wl, 3, &temp("a", 10.0))).len(), 1);
    assert_eq!(said(at(&mut wl, 4, &temp("c", 90.0))).len(), 1);
}

#[test]
fn a_new_limit_judges_the_state_the_old_one_left() {
    let mut wl = load("threshold", PUMPS);
    said(at(&mut wl, 0, &temp("a", 85.0)));
    let raised: Vec<(&str, &str)> = PUMPS
        .iter()
        .map(|&(k, v)| (k, if k == "above" { "90" } else { v }))
        .collect();
    let mut same = resumed("threshold", PUMPS, &mut wl);
    let mut raised = resumed("threshold", &raised, &mut wl);
    assert_eq!(said(at(&mut same, 180, &temp("a", 85.0))).len(), 1);
    assert!(said(at(&mut raised, 180, &temp("a", 85.0))).is_empty());
}

#[test]
fn settings_that_make_no_sense_are_refused_with_the_reason() {
    for (name, pairs, why) in [
        ("threshold", &[][..], "set above, below or both"),
        ("threshold", &[("above", "hot")][..], "above is a number"),
        ("threshold", &[("above", "inf")], "above is a number"),
        (
            "threshold",
            &[("above", "1"), ("below", "2")],
            "every reading",
        ),
        (
            "threshold",
            &[("above", "1"), ("for", "3")],
            "length of time",
        ),
        (
            "threshold",
            &[("above", "1"), ("for", "")],
            "length of time",
        ),
        (
            "threshold",
            &[("above", "1"), ("for", "3é")],
            "length of time",
        ),
        (
            "threshold",
            &[("above", "1"), ("value", "temp")],
            "/sensor/id",
        ),
        (
            "threshold",
            &[("abvoe", "1"), ("above", "1")],
            "no such setting: abvoe",
        ),
        ("summary", &[("every", "0s")], "at least 1s"),
        ("summary", &[("max-keys", "0")], "from 1 to 2500"),
        ("latest", &[], "set key"),
        ("route", &[], "set field"),
        ("route", &[("field", "/level")], "every record is dropped"),
        (
            "route",
            &[("field", "/level"), ("routes", "error")],
            "value=output",
        ),
        (
            "route",
            &[("field", "/level"), ("routes", "a=Errors")],
            "a-z",
        ),
        (
            "route",
            &[("field", "/level"), ("routes", "a=x,a=y")],
            "two routes",
        ),
        ("dedupe", &[("within", "0s")], "at least 1s"),
        ("changes", &[("by", "0")], "more than 0"),
        ("mask", &[], "set keep, remove or hash"),
        ("mask", &[("remove", "email")], "/user/email"),
        ("mask", &[("hash", "/email")], "salt of at least 16"),
        ("validate", &[], "set schema"),
        ("validate", &[("schema", "{")], "not JSON"),
        ("validate", &[("schema", "7")], "is not a schema"),
        (
            "validate",
            &[("schema", r#"{"properties":{"id":{"pattern":"^[a-z]+$"}}}"#)],
            "/properties/id/pattern is not a keyword",
        ),
        (
            "validate",
            &[("schema", r#"{"type":"text"}"#)],
            "/type is a JSON type",
        ),
    ] {
        let said = refusal(name, pairs);
        assert!(said.contains(why), "{name} {pairs:?}: {said}");
    }
}

#[test]
fn a_module_of_an_older_contract_is_given_no_settings() {
    assert_eq!(
        try_load("counter", &[("limit", "3")]).err(),
        Some(LoadError::TakesNoSettings("0.2.0".to_owned()))
    );
    load("counter", &[]);
}

const PER_ROOM: &[(&str, &str)] = &[("key", "/room"), ("every", "10s")];

fn reading(room: &str, value: f64) -> String {
    format!(r#"{{"room":"{room}","value":{value}}}"#)
}

#[test]
fn a_summary_closes_every_key_when_its_stretch_is_over() {
    let mut wl = load("summary", PER_ROOM);
    for (seconds, room, value) in [(0, "hall", 1.0), (3, "attic", 5.0), (9, "hall", 4.0)] {
        assert!(said(at(&mut wl, seconds, &reading(room, value))).is_empty());
    }
    // The stretch is over for both rooms, whichever is heard from.
    assert_eq!(
        said(at(&mut wl, 25, &reading("hall", 7.0))),
        [
            concat!(
                r#"summary attic {"key":"attic","from":"2026-12-25T00:00:00.000Z","#,
                r#""to":"2026-12-25T00:00:10.000Z","count":1,"mean":5.0,"min":5.0,"max":5.0}"#
            ),
            concat!(
                r#"summary hall {"key":"hall","from":"2026-12-25T00:00:00.000Z","#,
                r#""to":"2026-12-25T00:00:10.000Z","count":2,"mean":2.5,"min":1.0,"max":4.0}"#
            ),
        ]
    );
    // Stretches with no records at all are not written.
    let next = said(at(&mut wl, 47, &reading("hall", 7.0)));
    assert_eq!(next.len(), 1);
    assert!(
        next[0].contains(r#""from":"2026-12-25T00:00:20.000Z""#),
        "{next:?}"
    );
    // A clock that stepped back counts in the open stretch.
    assert!(said(at(&mut wl, 12, &reading("hall", 9.0))).is_empty());
}

#[test]
fn a_new_stretch_length_starts_after_the_open_one() {
    let mut wl = load("summary", PER_ROOM);
    said(at(&mut wl, 11, &reading("hall", 1.0)));
    let mut longer = resumed("summary", &[("key", "/room"), ("every", "1m")], &mut wl);
    assert!(said(at(&mut longer, 19, &reading("hall", 2.0))).is_empty());
    let closed = said(at(&mut longer, 20, &reading("hall", 3.0)));
    assert!(closed[0].contains(r#""count":2"#), "{closed:?}");
    assert!(said(at(&mut longer, 59, &reading("hall", 3.0))).is_empty());
    assert_eq!(said(at(&mut longer, 60, &reading("hall", 3.0))).len(), 1);
}

/// Sums of numbers that have no exact binary form, restored halfway from the
/// snapshot's text: the resumed instance must output the same bytes.
#[test]
fn a_restored_summary_adds_up_to_the_same_bits() {
    let pairs = &[("key", "/room"), ("every", "1h")];
    let mut wl = load("summary", pairs);
    for n in 0..400u64 {
        let value = (n as f64 * 0.1).sin() * 1e3 / 7.0;
        said(at(&mut wl, n, &reading(&format!("r{}", n % 40), value)));
    }
    let mut other = resumed("summary", pairs, &mut wl);
    assert_eq!(other.snapshot().unwrap(), wl.snapshot().unwrap());
    for n in 400..500u64 {
        let value = (n as f64 * 0.7).cos() / 3.0;
        let record = reading(&format!("r{}", n % 40), value);
        assert_eq!(at(&mut wl, n, &record), at(&mut other, n, &record));
    }
    let last = reading("r0", 0.3);
    let closed = said(at(&mut wl, 3600, &last));
    assert_eq!(closed.len(), 40);
    assert_eq!(closed, said(at(&mut other, 3600, &last)));
}

/// The most keys the settings allow, as long as they may be, fit the default
/// fuel and memory: in the step that closes them all, a snapshot and a restore.
#[test]
fn the_most_keys_fit_the_default_limits() {
    let pairs = &[("key", "/room"), ("every", "1h"), ("max-keys", "2500")];
    let mut wl = load("summary", pairs);
    for n in 0..2_500u64 {
        let value = (n as f64).sqrt();
        said(at(&mut wl, 1, &reading(&format!("{n:0>256}"), value)));
    }
    resumed("summary", pairs, &mut wl);
    let closed = said(at(&mut wl, 3600, &reading("r", 1.0)));
    assert_eq!(closed.len(), 2_500);

    let pairs = &[
        ("key", "/room"),
        ("above", "0"),
        ("for", "1h"),
        ("max-keys", "10000"),
    ];
    let mut wl = load("threshold", pairs);
    for n in 0..10_000u64 {
        said(at(&mut wl, 1, &reading(&format!("{n:0>256}"), 1.0)));
    }
    resumed("threshold", pairs, &mut wl);
}

#[test]
fn a_snapshot_rewrites_only_the_chunks_of_the_keys_that_changed() {
    let mut wl = load("summary", &[("key", "/room"), ("every", "1h")]);
    for n in 0..500 {
        said(at(&mut wl, 1, &reading(&format!("r{n}"), 1.0)));
    }
    let before = wl.snapshot().unwrap();
    said(at(&mut wl, 2, &reading("r7", 2.0)));
    let after = wl.snapshot().unwrap();
    let changed = before.iter().zip(&after).filter(|(a, b)| a != b).count();
    assert_eq!(changed, 1);
}

#[test]
fn latest_passes_a_record_on_under_its_key() {
    let mut wl = load("latest", &[("key", "/id")]);
    let record = r#"{ "id": 7,  "at": "door" }"#;
    assert_eq!(said(at(&mut wl, 0, record)), [format!("latest 7 {record}")]);
    let mut wl = load("latest", &[("key", "/id"), ("value", "/at")]);
    assert_eq!(said(at(&mut wl, 0, record)), [r#"latest 7 "door""#]);
    assert_eq!(rejected(at(&mut wl, 1, r#"{"id":7}"#)), 2);
    assert_eq!(rejected(at(&mut wl, 2, r#"{"at":"door"}"#)), 2);
}

#[test]
fn route_sends_each_record_to_the_output_of_its_value() {
    let pairs = &[
        ("field", "/level"),
        ("routes", "error=errors, warn = warnings, 5=errors"),
    ];
    let mut wl = load("route", pairs);
    let record = r#"{"level":"error","n":1}"#;
    assert_eq!(said(at(&mut wl, 0, record)), [format!("errors - {record}")]);
    assert_eq!(
        said(at(&mut wl, 1, r#"{"level":"warn"}"#)),
        [r#"warnings - {"level":"warn"}"#]
    );
    assert_eq!(said(at(&mut wl, 2, r#"{"level":5}"#)).len(), 1);
    for dropped in [r#"{"level":"info"}"#, r#"{"n":1}"#, r#"{"level":null}"#] {
        assert!(said(at(&mut wl, 3, dropped)).is_empty(), "{dropped}");
    }
    let mut wl = load(
        "route",
        &[&pairs[..], &[("other", "rest"), ("key", "/n")]].concat(),
    );
    assert_eq!(said(at(&mut wl, 4, r#"{"n":1}"#)), [r#"rest 1 {"n":1}"#]);
}

#[test]
fn dedupe_passes_a_record_on_once_until_the_time_is_over() {
    let pairs = &[("same", "/id"), ("key", "/id"), ("within", "1m")];
    let mut wl = load("dedupe", pairs);
    let first = r#"{"id":7, "try":1}"#;
    assert_eq!(said(at(&mut wl, 0, first)), [format!("out 7 {first}")]);
    assert!(said(at(&mut wl, 1, r#"{"id":7,"try":2}"#)).is_empty());
    assert_eq!(said(at(&mut wl, 2, r#"{"id":8}"#)).len(), 1);
    // The time runs from the record that went on, not from its duplicates.
    assert!(said(at(&mut wl, 59, r#"{"id":7}"#)).is_empty());
    assert_eq!(said(at(&mut wl, 60, r#"{"id":7}"#)).len(), 1);
    assert_eq!(
        wl.inspect().unwrap(),
        r#"{"dropped":2,"forgotten-early":0,"passed":3,"remembered":2}"#
    );
    // A clock that stepped back makes nothing new.
    assert!(said(at(&mut wl, 30, r#"{"id":7}"#)).is_empty());
    assert_eq!(rejected(at(&mut wl, 61, r#"{"try":1}"#)), 2);
}

#[test]
fn dedupe_compares_whole_records_without_a_field() {
    let mut wl = load("dedupe", &[]);
    assert_eq!(said(at(&mut wl, 0, r#"{"a":1}"#)), [r#"out - {"a":1}"#]);
    assert!(said(at(&mut wl, 1, r#"{"a":1}"#)).is_empty());
    assert_eq!(said(at(&mut wl, 2, r#"{"a":2}"#)).len(), 1);
}

#[test]
fn a_full_dedupe_forgets_the_oldest_and_says_so() {
    let mut wl = load("dedupe", &[("max-keys", "2")]);
    for (seconds, record) in [(0, "1"), (1, "2"), (2, "3")] {
        assert_eq!(said(at(&mut wl, seconds, record)).len(), 1);
    }
    assert!(said(at(&mut wl, 3, "2")).is_empty());
    assert_eq!(said(at(&mut wl, 4, "1")).len(), 1);
    assert_eq!(
        wl.inspect().unwrap(),
        r#"{"dropped":1,"forgotten-early":2,"passed":4,"remembered":2}"#
    );
}

/// Restored halfway, with old records being forgotten all along: the same
/// outputs and the same snapshot as the one that never stopped.
#[test]
fn a_restored_dedupe_forgets_as_the_one_it_was_taken_from() {
    let pairs = &[("within", "20s"), ("max-keys", "30")];
    let mut wl = load("dedupe", pairs);
    let record = |n: u64| format!("{}", n * n % 57);
    for n in 0..200 {
        said(at(&mut wl, n, &record(n)));
    }
    let mut other = resumed("dedupe", pairs, &mut wl);
    for n in 200..400 {
        assert_eq!(at(&mut wl, n, &record(n)), at(&mut other, n, &record(n)));
    }
    assert_eq!(other.snapshot().unwrap(), wl.snapshot().unwrap());
}

/// As many records as the settings allow fit the default fuel and memory: in
/// a snapshot, a restore, the first step after one, and after a long silence.
#[test]
fn a_full_dedupe_fits_the_default_limits() {
    let pairs = &[("max-keys", "20000")];
    let mut wl = load("dedupe", pairs);
    for n in 0..20_000u64 {
        said(at(&mut wl, 1, &n.to_string()));
    }
    let mut other = resumed("dedupe", pairs, &mut wl);
    assert!(said(at(&mut other, 2, "1")).is_empty());
    assert_eq!(said(at(&mut other, 86_400, "1")).len(), 1);
}

#[test]
fn changes_passes_a_record_on_when_its_value_differs() {
    let pairs = &[("key", "/door"), ("value", "/state")];
    let mut wl = load("changes", pairs);
    let door = |door: &str, state: &str| format!(r#"{{"door":"{door}","state":{state}}}"#);
    let open = door("front", r#"{"open":true,"by":"a"}"#);
    assert_eq!(said(at(&mut wl, 0, &open)), [format!("out front {open}")]);
    // The same value, written another way.
    let again = door("front", r#"{ "by": "a", "open": true }"#);
    assert!(said(at(&mut wl, 1, &again)).is_empty());
    assert_eq!(said(at(&mut wl, 2, &door("back", "1"))).len(), 1);
    let mut wl = resumed("changes", pairs, &mut wl);
    assert!(said(at(&mut wl, 3, &open)).is_empty());
    assert_eq!(said(at(&mut wl, 4, &door("front", "null"))).len(), 1);
    assert_eq!(rejected(at(&mut wl, 5, r#"{"door":"front"}"#)), 2);
    assert_eq!(
        wl.inspect().unwrap(),
        r#"{"dropped":2,"keys":2,"passed":3}"#
    );
}

#[test]
fn a_small_move_is_no_change_until_it_adds_up() {
    let pairs = &[("key", "/pump"), ("value", "/temp"), ("by", "0.5")];
    let mut wl = load("changes", pairs);
    let passed: Vec<bool> = [20.0, 20.25, 20.45, 20.5, 20.25, 20.0, 19.5]
        .iter()
        .map(|t| !said(at(&mut wl, 0, &temp("a", *t))).is_empty())
        .collect();
    assert_eq!(passed, [true, false, false, true, false, true, true]);
    assert_eq!(rejected(at(&mut wl, 1, r#"{"pump":"a","temp":"hot"}"#)), 2);
    // Another way to compare starts over.
    let mut wl = resumed("changes", &pairs[..2], &mut wl);
    assert_eq!(said(at(&mut wl, 2, &temp("a", 19.5))).len(), 1);
    assert!(said(at(&mut wl, 3, &temp("a", 19.5))).is_empty());
}

const PERSON: &str = r#"{"id":4,"name":"Ada","mail":["a@x.org","b@x.org"],"trips":[{"to":"Rome","card":"1"},{"to":"Oslo","card":"2"}]}"#;

fn masked(pairs: &[(&str, &str)], record: &str) -> String {
    let mut wl = load("mask", pairs);
    said(at(&mut wl, 0, record)).remove(0)
}

#[test]
fn mask_takes_out_the_fields_it_is_given() {
    assert_eq!(
        masked(&[("remove", "/name, /mail,/trips/*/card,/none")], PERSON),
        r#"out - {"id":4,"trips":[{"to":"Rome"},{"to":"Oslo"}]}"#
    );
    // Both elements, though the first one's going moves the second.
    assert_eq!(masked(&[("remove", "/0,/1")], "[1,2,3]"), "out - [3]");
    assert_eq!(
        masked(&[("remove", "/a~1b/m~0n")], r#"{"a/b":{"m~n":1,"k":2}}"#),
        r#"out - {"a/b":{"k":2}}"#
    );
}

#[test]
fn mask_keeps_only_the_fields_it_is_given() {
    assert_eq!(
        masked(&[("keep", "/id,/trips/*/to"), ("key", "/id")], PERSON),
        r#"out 4 {"id":4,"trips":[{"to":"Rome"},{"to":"Oslo"}]}"#
    );
    assert_eq!(
        masked(&[("keep", "/trips"), ("remove", "/trips/*/card")], PERSON),
        r#"out - {"trips":[{"to":"Rome"},{"to":"Oslo"}]}"#
    );
    let mut wl = load("mask", &[("keep", "/id")]);
    assert_eq!(rejected(at(&mut wl, 0, r#""Ada""#)), 2);
}

/// A path counts the elements of a list as they came. Leaving one out must not
/// move the next one out from under a path that hides something in it.
#[test]
fn a_mask_s_places_are_the_record_s_own() {
    let salt = ("salt", "not a real salt!");
    let trips = r#"{"trips":[{"to":"Rome","card":1},{"to":"Oslo","card":2}]}"#;
    let gone = |pairs: &[(&str, &str)]| {
        let out = masked(pairs, trips);
        assert!(!out.contains(r#""card":2"#), "{pairs:?}: {out}");
        out
    };
    gone(&[("remove", "/trips/0"), ("hash", "/trips/1/card"), salt]);
    gone(&[("keep", "/trips/1/to"), ("hash", "/trips/1/card"), salt]);
    assert_eq!(
        gone(&[("keep", "/trips/1"), ("remove", "/trips/1/card")]),
        r#"out - {"trips":[{"to":"Oslo"}]}"#
    );
}

/// The digests are HMAC-SHA-256 under the salt, first 128 bits: worked out
/// with Python's `hmac`, so that others can tell a masked value from its own.
#[test]
fn mask_puts_a_digest_in_a_field_s_place() {
    let salt = ("salt", "not a real salt!");
    assert_eq!(
        masked(&[("keep", "/id"), ("hash", "/name,/id"), salt], PERSON),
        r#"out - {"id":"3b6e5538f3d49f30f4024e0dca2a0f88","name":"37ab6773b215075ddf2bbf7bf890a896"}"#
    );
    let long = "x".repeat(100);
    assert_eq!(
        masked(&[("hash", "/*"), ("salt", &long)], r#"["Ada"]"#),
        r#"out - ["b6ed3db417d496b0855a119f230fcab3"]"#
    );
}

#[test]
fn a_masked_field_is_not_written_as_the_key() {
    let salt = ("salt", "not a real salt!");
    let out = masked(&[("hash", "/name"), ("key", "/name"), salt], PERSON);
    assert!(
        out.starts_with("out 37ab6773b215075ddf2bbf7bf890a896 "),
        "{out}"
    );
    let mut wl = load("mask", &[("remove", "/name"), ("key", "/name")]);
    assert_eq!(rejected(at(&mut wl, 0, PERSON)), 2);
}

const ORDER: &str = r#"{
    "title": "Order",
    "type": "object",
    "required": ["id", "lines"],
    "additionalProperties": false,
    "properties": {
        "id": {"type": ["string", "integer"], "maxLength": 4},
        "state": {"enum": ["new", "paid", 3]},
        "lines": {
            "type": "array",
            "minItems": 1,
            "items": {
                "required": ["sku"],
                "properties": {
                    "sku": {"type": "string"},
                    "price": {"type": "number", "exclusiveMinimum": 0, "maximum": 100}
                }
            }
        }
    }
}"#;

#[test]
fn validate_passes_on_what_fits_as_it_came() {
    let mut wl = load("validate", &[("schema", ORDER), ("key", "/id")]);
    for record in [
        r#"{"id":"a1", "lines":[{"sku":"x","price":100}], "state":"new"}"#,
        r#"{"id":2.0,"lines":[{"sku":"x","more":1}],"state":3.0}"#,
    ] {
        let out = said(at(&mut wl, 0, record));
        assert!(out[0].ends_with(record), "{out:?}");
    }
}

#[test]
fn validate_rejects_the_rest_and_says_where_it_differs() {
    let mut wl = load("validate", &[("schema", ORDER)]);
    for (record, why) in [
        ("7", "the record is not of type object"),
        (r#"{"id":"a"}"#, r#"the record has no "lines""#),
        (r#"{"id":"a","lines":[]}"#, "/lines has under 1 elements"),
        (
            r#"{"id":"abcde","lines":[{"sku":"x"}]}"#,
            "/id has over 4 characters",
        ),
        (
            r#"{"id":1.5,"lines":[{"sku":"x"}]}"#,
            "/id is not of type string or integer",
        ),
        (
            r#"{"id":"a","lines":[{"sku":"x"},{"sku":"y","price":0}]}"#,
            "/lines/1/price is not above 0",
        ),
        (
            r#"{"id":"a","lines":[{"sku":"x","price":100.5}]}"#,
            "/lines/0/price is above 100",
        ),
        (
            r#"{"id":"a","lines":[{"sku":"x"}],"state":"lost"}"#,
            "/state is not one of the values allowed",
        ),
        (
            r#"{"id":"a","lines":[{"sku":"x"}],"who":1}"#,
            "/who is not allowed",
        ),
    ] {
        match at(&mut wl, 0, record) {
            Stepped::Rejected { code, detail } => assert_eq!((code, &detail[..]), (4, why)),
            other => panic!("{record}: {other:?}"),
        }
    }
    assert_eq!(rejected(at(&mut wl, 1, "{")), 1);
}
