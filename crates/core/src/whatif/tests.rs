use super::*;
use crate::output::{EffectId, encode_claim};
use crate::response::Outcome;

fn out(payload: &str) -> Produced {
    Produced::unnamed(payload.as_bytes().to_vec())
}

fn request(body: &str) -> Produced {
    Produced::Request {
        kind: "felixd:time/now@0.1.0".to_owned(),
        credential: None,
        body: body.as_bytes().to_vec(),
        held: false,
        target: None,
        key: None,
    }
}

fn at(input_offset: u64, index: u32) -> OutputHeader {
    OutputHeader {
        input_offset,
        index,
    }
}

fn response(input_offset: u64, index: u32) -> Response {
    Response {
        request: EffectId {
            header: at(input_offset, index),
            epoch: 1,
        },
        outcome: Outcome::Ok(b"t".to_vec()),
    }
}

#[test]
fn decisions_are_read_by_header_and_other_records_passed_over() {
    let claim = encode_claim(1, "node-a");
    let first = out("a").encode(at(0, 0), 1).unwrap();
    let again = out("other").encode(at(0, 0), 2).unwrap();
    let asked = request("").encode(at(1, 0), 1).unwrap();
    let late = out("z").encode(at(9, 0), 1).unwrap();
    let records = [
        (0, claim.as_slice()),
        (1, first.as_slice()),
        (2, again.as_slice()),
        (3, asked.as_slice()),
        (4, late.as_slice()),
    ];
    let decisions = Decisions::read(records, 0..5).unwrap();
    assert_eq!(decisions.end(), 2);
    assert_eq!(decisions.at(0).collect::<Vec<_>>(), [(0, &out("a"))]);
    assert_eq!(decisions.at(1).collect::<Vec<_>>(), [(0, &request(""))]);
    assert_eq!(decisions.at(9).count(), 0);
}

#[test]
fn decisions_line_up_by_index() {
    let recorded = [out("a"), out("b")];
    let same = compare(
        recorded.iter().enumerate().map(|(i, p)| (i as u32, p)),
        &recorded,
    );
    assert!(same.is_empty());

    let changes = compare(
        recorded.iter().enumerate().map(|(i, p)| (i as u32, p)),
        &[out("a"), out("B"), out("c")],
    );
    assert_eq!(changes.len(), 2);
    assert_eq!(changes[0].index, 1);
    assert_eq!(changes[0].kind(), ChangeKind::Changed);
    assert_eq!(changes[1].index, 2);
    assert_eq!(changes[1].kind(), ChangeKind::Added);

    let removed = compare(recorded.iter().enumerate().map(|(i, p)| (i as u32, p)), &[]);
    assert_eq!(
        removed.iter().map(Change::kind).collect::<Vec<_>>(),
        [ChangeKind::Removed, ChangeKind::Removed]
    );
}

#[test]
fn a_change_counts_under_the_recorded_decision() {
    let to_output = Change {
        index: 0,
        recorded: Some(Produced::Rejection {
            code: 3,
            detail: Vec::new(),
        }),
        candidate: Some(out("ok")),
        unanswered: false,
    };
    assert_eq!(to_output.label(), "rejection");
    let added = Change {
        index: 0,
        recorded: None,
        candidate: Some(request("x")),
        unanswered: true,
    };
    assert_eq!(added.label(), "request felixd:time/now@0.1.0");
}

/// The history the tracker tests share: an echo, a request answered at
/// offset 2, another echo, a request with a body answered at offset 5, and a
/// last echo.
fn history() -> Decisions {
    Decisions::from_pairs([
        (at(0, 0), out("a")),
        (at(1, 0), request("")),
        (at(2, 0), out("answer to 1")),
        (at(3, 0), out("b")),
        (at(4, 0), request("x")),
        (at(5, 0), out("answer to 4")),
        (at(6, 0), out("c")),
    ])
}

#[test]
fn the_recorded_module_matches_everything() {
    let recorded = history();
    let mut tracker = Tracker::new(&recorded, 0, 0);
    tracker.stepped(0, &[out("a")]);
    tracker.stepped(1, &[request("")]);
    assert!(tracker.admit(2, &response(1, 0)));
    tracker.stepped(2, &[out("answer to 1")]);
    tracker.stepped(3, &[out("b")]);
    tracker.stepped(4, &[request("x")]);
    assert!(tracker.admit(5, &response(4, 0)));
    tracker.stepped(5, &[out("answer to 4")]);
    tracker.stepped(6, &[out("c")]);
    let report = tracker.finish(7);
    assert_eq!(report.inputs, 7);
    assert!(report.changed.is_empty());
    assert!(report.unanswered.is_empty());
    assert!(report.withheld.is_empty());
    assert_eq!(report.total(), Tally::default());
}

#[test]
fn a_changed_request_is_unanswered_and_its_response_withheld() {
    let recorded = history();
    let mut tracker = Tracker::new(&recorded, 0, 0);
    tracker.stepped(0, &[out("A")]);
    tracker.stepped(1, &[request("")]);
    assert!(tracker.admit(2, &response(1, 0)), "the same request");
    tracker.stepped(2, &[out("answer to 1")]);
    tracker.stepped(3, &[out("B")]);
    tracker.stepped(4, &[request("X")]);
    assert!(!tracker.admit(5, &response(4, 0)), "another body");
    tracker.stepped(6, &[out("C")]);
    let report = tracker.finish(7);

    assert_eq!(report.unanswered, [at(4, 0)]);
    assert_eq!(
        report.withheld,
        [Withheld {
            merge_offset: 5,
            request: at(4, 0)
        }]
    );
    let offsets: Vec<(u64, bool)> = report
        .changed
        .iter()
        .map(|c| (c.input_offset, c.after_unanswered))
        .collect();
    // Inputs up to the changed request are exact; after it they are marked.
    assert_eq!(
        offsets,
        [(0, false), (3, false), (4, false), (5, true), (6, true)]
    );
    let request_change = &report.changed[2].changes[0];
    assert!(request_change.unanswered);
    assert_eq!(request_change.kind(), ChangeKind::Changed);
    let withheld = &report.changed[3].changes[0];
    assert_eq!(withheld.kind(), ChangeKind::Removed);
    assert_eq!(withheld.recorded, Some(out("answer to 4")));

    assert_eq!(
        report.tally["out"],
        Tally {
            changed: 3,
            added: 0,
            removed: 1
        }
    );
    assert_eq!(report.tally["request felixd:time/now@0.1.0"].changed, 1);
    assert_eq!(report.inputs, 7);
}

#[test]
fn a_request_the_stream_never_recorded_is_unanswered() {
    let recorded = history();
    let mut tracker = Tracker::new(&recorded, 0, 0);
    tracker.stepped(0, &[out("a"), request("new")]);
    tracker.stepped(1, &[request("")]);
    assert!(tracker.admit(2, &response(1, 0)));
    tracker.stepped(2, &[out("answer to 1")]);
    let report = tracker.finish(3);
    assert_eq!(report.unanswered, [at(0, 1)]);
    assert!(report.withheld.is_empty());
    assert_eq!(report.changed.len(), 1);
    assert_eq!(report.changed[0].changes[0].kind(), ChangeKind::Added);
    assert!(report.changed[0].changes[0].unanswered);
    assert!(!report.changed[0].after_unanswered);
}

#[test]
fn a_request_the_module_dropped_has_its_response_withheld() {
    let recorded = history();
    let mut tracker = Tracker::new(&recorded, 0, 0);
    tracker.stepped(0, &[out("a")]);
    tracker.stepped(1, &[]);
    assert!(!tracker.admit(2, &response(1, 0)));
    tracker.stepped(3, &[out("b")]);
    let report = tracker.finish(4);
    assert!(report.unanswered.is_empty());
    assert_eq!(report.withheld.len(), 1);
    let kinds: Vec<(u64, ChangeKind, bool)> = report
        .changed
        .iter()
        .map(|c| (c.input_offset, c.changes[0].kind(), c.after_unanswered))
        .collect();
    assert_eq!(
        kinds,
        [
            (1, ChangeKind::Removed, false),
            (2, ChangeKind::Removed, false)
        ]
    );
}

#[test]
fn responses_to_the_restored_state_s_requests_are_the_module_s_own() {
    let recorded = history();
    // Restored the snapshot of input 1: the request there was asked by the
    // recorded module, whose state the candidate carries on.
    let mut tracker = Tracker::new(&recorded, 2, 2);
    assert!(tracker.admit(2, &response(1, 0)));
    tracker.stepped(2, &[out("answer to 1")]);
    let report = tracker.finish(3);
    assert!(report.changed.is_empty());
    assert!(report.withheld.is_empty());
}

#[test]
fn inputs_before_from_are_run_but_not_compared() {
    let recorded = history();
    let mut tracker = Tracker::new(&recorded, 3, 0);
    tracker.stepped(0, &[out("A")]);
    tracker.stepped(1, &[request("changed")]);
    assert!(!tracker.admit(2, &response(1, 0)));
    tracker.stepped(3, &[out("b")]);
    tracker.stepped(6, &[out("C")]);
    let report = tracker.finish(7);
    assert_eq!(report.inputs, 2);
    assert!(report.unanswered.is_empty());
    assert!(report.withheld.is_empty());
    assert_eq!(report.changed.len(), 1);
    // A gap before `from` still marks what follows.
    assert!(report.changed[0].after_unanswered);
}

#[test]
fn bytes_show_as_text_or_hex() {
    assert_eq!(show_bytes(b""), "empty");
    assert_eq!(show_bytes(b"accepted"), "\"accepted\"");
    assert_eq!(show_bytes(&[0, 1, 2]), "000102 (3 bytes)");
    assert_eq!(
        show_bytes(&[0xff; 20]),
        "ffffffffffffffffffffffffffffffff... (20 bytes)"
    );
    let long = "x".repeat(TEXT_CHARS + 5);
    assert!(show_bytes(long.as_bytes()).ends_with("\"..."));
}

#[test]
fn decisions_show_their_address() {
    assert_eq!(show(&out("a")), "out, \"a\"");
    assert_eq!(
        show(&Produced::Output {
            name: "accepted".to_owned(),
            key: Some(b"ab".to_vec()),
            payload: b"x".to_vec(),
        }),
        "accepted, key 6162, \"x\""
    );
    assert_eq!(
        show(&Produced::Rejection {
            code: 3,
            detail: b"quota".to_vec()
        }),
        "rejection 3, \"quota\""
    );
    assert_eq!(
        show(&request("")),
        "request felixd:time/now@0.1.0, no credential, body empty"
    );
}

#[test]
fn the_report_as_json() {
    let recorded = history();
    let mut tracker = Tracker::new(&recorded, 0, 0);
    tracker.stepped(0, &[out("A")]);
    let report = tracker.finish(1);
    let json = report.to_json();
    assert_eq!(json["changed_inputs"], 1);
    assert_eq!(json["changed"], 1);
    assert_eq!(json["by_label"]["out"]["changed"], 1);
    let decision = &json["changes"][0]["decisions"][0];
    assert_eq!(decision["change"], "changed");
    assert_eq!(decision["recorded"]["payload"], "\"a\"");
    assert_eq!(decision["candidate"]["payload"], "\"A\"");
    assert_eq!(decision["candidate"]["sha256"], digest(b"A"));
}
