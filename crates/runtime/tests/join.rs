//! The library's `join`, which reads two streams by name, through the host.

mod common;

use std::collections::BTreeMap;

use common::{input, outputs};
use felixd_core::guest_names::Given;
use felixd_runtime::{Input, Limits, LoadError, Runtime, Stepped, Workload};

const SALES: &str = "wl.shop.in";
const PRODUCTS: &str = "wl.products.out";

fn given(pairs: &[(&str, &str)]) -> Given {
    let settings: BTreeMap<String, String> = pairs
        .iter()
        .map(|(k, v)| ((*k).to_owned(), (*v).to_owned()))
        .collect();
    let names = serde_json::json!({"in": {"read": SALES}, "reference": {"read": PRODUCTS}});
    Given {
        names: serde_json::from_value(names).unwrap(),
        settings: settings.try_into().unwrap(),
    }
}

fn try_load(given: &Given) -> Result<Workload, LoadError> {
    let module = felixd_testkit::workload("join");
    Runtime::new()
        .unwrap()
        .load_with(&module, Limits::default(), given)
}

fn load(pairs: &[(&str, &str)]) -> Workload {
    try_load(&given(pairs)).unwrap_or_else(|e| panic!("{e}"))
}

fn step(wl: &mut Workload, stream: &str, payload: &str) -> Stepped {
    let input = Input {
        stream,
        ..input(0, payload.as_bytes())
    };
    wl.step(input).unwrap()
}

/// A sale's one output, or nothing.
fn sold(wl: &mut Workload, payload: &str) -> Option<String> {
    let mut said = outputs(step(wl, SALES, payload));
    assert!(said.len() <= 1, "{said:?}");
    said.pop().map(|output| {
        assert_eq!(output.name, "out");
        String::from_utf8(output.payload).unwrap()
    })
}

fn learn(wl: &mut Workload, payload: &str) {
    assert!(outputs(step(wl, PRODUCTS, payload)).is_empty());
}

fn rejected(stepped: Stepped) -> u32 {
    match stepped {
        Stepped::Rejected { code, .. } => code,
        Stepped::Outputs(outputs) => panic!("expected a rejection, got {outputs:?}"),
    }
}

const BY_SKU: &[(&str, &str)] = &[
    ("key", "/sku"),
    ("reference-key", "/id"),
    ("into", "product"),
    ("gone", "/deleted"),
];

#[test]
fn a_record_gets_what_was_last_said_of_its_thing() {
    let mut wl = load(BY_SKU);
    assert_eq!(
        sold(&mut wl, r#"{"sku":7,"n":1}"#).unwrap(),
        r#"{"n":1,"product":null,"sku":7}"#
    );
    learn(&mut wl, r#"{"id":"7","name":"tea"}"#);
    learn(&mut wl, r#"{"id":"8","name":"jam"}"#);
    learn(&mut wl, r#"{"id":"7","name":"green tea"}"#);
    assert_eq!(
        sold(&mut wl, r#"{"sku":7,"n":2,"product":"old"}"#).unwrap(),
        r#"{"n":2,"product":{"id":"7","name":"green tea"},"sku":7}"#
    );
    learn(&mut wl, r#"{"id":"7","deleted":true}"#);
    assert_eq!(
        sold(&mut wl, r#"{"sku":7}"#).unwrap(),
        r#"{"product":null,"sku":7}"#
    );
    assert_eq!(wl.inspect().unwrap(), r#"{"held":1,"joined":1,"missed":2}"#);
}

#[test]
fn what_nothing_is_known_of_is_dropped_or_rejected_when_the_settings_say_so() {
    let with = |missing| [BY_SKU, &[("missing", missing)]].concat();
    let mut wl = load(&with("drop"));
    assert_eq!(sold(&mut wl, r#"{"sku":7}"#), None);
    let mut wl = load(&with("reject"));
    assert_eq!(rejected(step(&mut wl, SALES, r#"{"sku":7}"#)), 5);
}

#[test]
fn records_it_cannot_use_are_rejected() {
    let mut wl = load(&[("key", "/id"), ("max-keys", "1")]);
    learn(&mut wl, r#"{"id":1}"#);
    learn(&mut wl, r#"{"id":1,"more":2}"#);
    assert_eq!(rejected(step(&mut wl, PRODUCTS, r#"{"id":2}"#)), 3);
    let large = format!(r#"{{"id":1,"text":"{}"}}"#, "x".repeat(4_096));
    assert_eq!(rejected(step(&mut wl, PRODUCTS, &large)), 6);
    // The one it had still stands.
    assert!(
        sold(&mut wl, r#"{"id":1}"#)
            .unwrap()
            .contains(r#""more":2"#)
    );
    for (record, code) in [("{", 1), ("{}", 2), ("[1]", 2)] {
        assert_eq!(rejected(step(&mut wl, SALES, record)), code, "{record}");
        assert_eq!(rejected(step(&mut wl, PRODUCTS, record)), code, "{record}");
    }
}

#[test]
fn it_reads_two_streams_by_these_names_and_no_others() {
    let refused = |names: serde_json::Value, pairs: &[(&str, &str)]| {
        let mut given = given(pairs);
        given.names = serde_json::from_value(names).unwrap();
        match try_load(&given) {
            Err(LoadError::Settings(why)) => why,
            other => panic!("expected a refusal, got {:?}", other.err()),
        }
    };
    let both = serde_json::json!({"in": {"read": "a"}, "reference": {"read": "b"}});
    for names in [
        serde_json::json!({"in": {"read": "a"}}),
        serde_json::json!({"in": {"read": "a"}, "products": {"read": "b"}}),
        serde_json::json!({"in": {"read": "a"}, "reference": {"read": "b"}, "x": {"read": "c"}}),
    ] {
        assert!(refused(names, BY_SKU).contains("named in and reference"));
    }
    for (pairs, why) in [
        (&[][..], "set key"),
        (
            &[("key", "/a"), ("missing", "skip")],
            "pass, drop or reject",
        ),
        (&[("key", "/a"), ("into", "")], "cannot be empty"),
    ] {
        let said = refused(both.clone(), pairs);
        assert!(said.contains(why), "{pairs:?}: {said}");
    }
}

/// As many reference records as the settings allow, as large as they may be:
/// they fit the default fuel and memory in a snapshot and a restore, and the
/// restored one says what the first would.
#[test]
fn the_most_it_may_hold_fits_the_default_limits() {
    let pairs = &[("key", "/id"), ("max-keys", "5000")];
    let mut wl = load(pairs);
    // Quotes, which a snapshot writes twice as long.
    let text = r#"\""#.repeat(1_900);
    for n in 0..5_000 {
        learn(&mut wl, &format!(r#"{{"id":"{n:0>256}","text":"{text}"}}"#));
    }
    let chunks = wl.snapshot().unwrap();
    let chunks: Vec<&[u8]> = chunks.iter().map(Vec::as_slice).collect();
    let mut next = load(pairs);
    next.restore(&chunks).unwrap();
    assert_eq!(next.inspect().unwrap(), wl.inspect().unwrap());
    for n in [0, 77, 4_999, 5_000] {
        let sale = format!(r#"{{"id":"{n:0>256}"}}"#);
        assert_eq!(step(&mut next, SALES, &sale), step(&mut wl, SALES, &sale));
    }
}
