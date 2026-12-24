use super::*;
use felixd_core::check::Produced;
use felixd_core::output::OutputHeader;
use felixd_core::whatif::{Decisions, Tracker};

fn out(payload: &str) -> Produced {
    Produced::unnamed(payload.as_bytes().to_vec())
}

fn at(input_offset: u64) -> OutputHeader {
    OutputHeader {
        input_offset,
        index: 0,
    }
}

#[test]
fn a_module_that_decides_the_same_says_so() {
    let recorded = Decisions::from_pairs([(at(0), out("a"))]);
    let mut tracker = Tracker::new(&recorded, 0, 0);
    tracker.stepped(0, &[out("a")]);
    let text = render(&tracker.finish(1), None);
    assert_eq!(
        text,
        "the workload's own module over inputs 0 below 1: 1 inputs, every decision as recorded\n"
    );
}

#[test]
fn changed_decisions_are_listed_both_ways() {
    let recorded = Decisions::from_pairs([
        (at(0), out("a")),
        (
            at(1),
            Produced::Rejection {
                code: 3,
                detail: b"quota".to_vec(),
            },
        ),
    ]);
    let mut tracker = Tracker::new(&recorded, 0, 0);
    tracker.stepped(0, &[out("a")]);
    tracker.stepped(1, &[out("accepted")]);
    let text = render(&tracker.finish(2), Some("next.wasm"));
    assert_eq!(
        text,
        "module next.wasm over inputs 0 below 2: 2 inputs, 1 with a changed decision; 1 changed\n\
         \x20 rejection: 1 changed\n\
         input 1 output 0: changed\n\
         \x20 recorded:  rejection 3, \"quota\"\n\
         \x20 candidate: out, \"accepted\"\n"
    );
}

#[test]
fn unanswered_requests_mark_what_follows() {
    let request = |body: &str| Produced::Request {
        kind: "felixd:time/now@0.1.0".to_owned(),
        credential: None,
        body: body.as_bytes().to_vec(),
        held: false,
        target: None,
        key: None,
    };
    let recorded = Decisions::from_pairs([(at(0), request("")), (at(1), out("a"))]);
    let mut tracker = Tracker::new(&recorded, 0, 0);
    tracker.stepped(0, &[request("x")]);
    tracker.stepped(1, &[out("b")]);
    let text = render(&tracker.finish(2), Some("next.wasm"));
    assert!(text.contains("1 requests unanswered, 0 recorded responses withheld"));
    assert!(text.contains("input 0 output 0: changed, unanswered\n"));
    assert!(text.contains("input 1 output 0: changed, after an unanswered request\n"));
}

#[test]
fn json_names_the_module_and_the_start() {
    let recorded = Decisions::from_pairs([(at(0), out("a"))]);
    let mut tracker = Tracker::new(&recorded, 0, 0);
    tracker.stepped(0, &[out("b")]);
    let start = Start::Initial(felixd_core::replay::Initial::NoSnapshot);
    let value: serde_json::Value =
        serde_json::from_str(&json(&tracker.finish(1), &start, Some("next.wasm"))).unwrap();
    assert_eq!(value["module"], "next.wasm");
    assert_eq!(value["started_from"], "the initial state");
    assert_eq!(value["changed_inputs"], 1);
}

#[test]
fn a_range_cut_short_by_the_recorded_decisions_says_so() {
    let report = WhatIf {
        from: 0,
        end: 4,
        inputs: 4,
        asked_end: Some(9),
        ..WhatIf::default()
    };
    let printed = render(&report, None);
    assert!(
        printed.contains(
            "--to asked for inputs below 9, but the recorded decisions end at 4: nothing past \
             them was compared\n"
        ),
        "{printed}"
    );
    assert_eq!(report.to_json()["asked_end"], 9);
    let whole = WhatIf {
        asked_end: None,
        ..report
    };
    assert!(!render(&whole, None).contains("--to asked"));
}
