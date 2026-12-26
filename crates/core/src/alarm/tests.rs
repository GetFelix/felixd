use super::*;
use crate::output::EffectId;
use crate::workload::Output;

fn request(kind: &str, body: Vec<u8>) -> Emit {
    Emit::Request(Request {
        kind: kind.to_owned(),
        credential: None,
        body,
        held: false,
        target: None,
        key: None,
    })
}

fn set(due: u64) -> Emit {
    request(KIND, due.to_be_bytes().to_vec())
}

fn fired(input_offset: u64, index: u32) -> Response {
    Response {
        request: EffectId {
            header: OutputHeader {
                input_offset,
                index,
            },
            epoch: 3,
        },
        outcome: Outcome::Fired { at: 50 },
    }
}

fn at(input_offset: u64, index: u32, due: u64) -> Alarm {
    Alarm {
        request: OutputHeader {
            input_offset,
            index,
        },
        due,
    }
}

#[test]
fn a_request_sets_the_alarm_at_its_header_and_the_last_one_counts() {
    let stepped = Stepped::Outputs(vec![
        Emit::Record(Output::unnamed(b"x".to_vec())),
        set(10),
        request("felixd:time/now@0.1.0", vec![]),
        set(20),
    ]);
    assert_eq!(after(None, 7, None, &stepped), Some(at(7, 3, 20)));
}

#[test]
fn an_empty_body_clears_it_and_a_step_without_one_keeps_it() {
    let before = Some(at(1, 0, 10));
    let cleared = Stepped::Outputs(vec![request(KIND, vec![])]);
    assert_eq!(after(before, 2, None, &cleared), None);
    let other = Stepped::Outputs(vec![Emit::Record(Output::unnamed(vec![]))]);
    assert_eq!(after(before, 2, None, &other), before);
    let rejected = Stepped::Rejected {
        code: 1,
        detail: String::new(),
    };
    assert_eq!(after(before, 2, None, &rejected), before);
}

#[test]
fn a_firing_ends_the_alarm_unless_the_step_sets_another() {
    let before = Some(at(1, 0, 10));
    let firing = fired(1, 0);
    assert_eq!(
        after(before, 5, Some(&firing), &Stepped::Outputs(vec![])),
        None
    );
    assert_eq!(
        after(before, 5, Some(&firing), &Stepped::Outputs(vec![set(30)])),
        Some(at(5, 0, 30))
    );
}

/// A firing that crossed a step replacing its alarm is passed over, and so
/// is one with no alarm in force; the alarm in force's own is stepped, and
/// every other response is too.
#[test]
fn only_the_firing_of_the_alarm_in_force_is_stepped() {
    let alarm = at(4, 1, 10);
    assert!(!passes_over(Some(&alarm), Some(&fired(4, 1))));
    assert!(passes_over(Some(&alarm), Some(&fired(2, 0))));
    assert!(passes_over(None, Some(&fired(4, 1))));
    let ok = Response {
        outcome: Outcome::Ok(vec![]),
        ..fired(2, 0)
    };
    assert!(!passes_over(Some(&alarm), Some(&ok)));
    assert!(!passes_over(None, None));
}

#[test]
fn a_body_is_a_time_or_nothing_and_nothing_else_is_named() {
    let Emit::Request(mut request) = set(9) else {
        unreachable!()
    };
    assert_eq!(due_of(&request), Ok(Some(9)));
    request.body = vec![1, 2, 3];
    assert_eq!(due_of(&request), Err(Invalid::Body));
    request.body.clear();
    assert_eq!(due_of(&request), Ok(None));
    request.credential = Some("c".to_owned());
    assert_eq!(due_of(&request), Err(Invalid::Addressed));
}

#[test]
fn it_fires_by_the_clock_or_by_the_log_and_never_before_its_time() {
    assert_eq!(fires(100, 99, 0), None);
    assert_eq!(fires(100, 100, 0), Some(100));
    assert_eq!(fires(100, 40, 120), Some(120));
    assert_eq!(fires(100, 130, 120), Some(130));
}
