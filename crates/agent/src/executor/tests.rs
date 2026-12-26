use felixd_core::output::Requested;
use felixd_core::response::Outcome;

use super::*;

fn token() -> Token {
    Token {
        domain: "ns/wl".to_owned(),
        epoch: 1,
    }
}

fn id() -> EffectId {
    EffectId {
        header: Default::default(),
        epoch: 1,
    }
}

fn run(requested: &Requested<'_>) -> Outcome {
    perform(requested, &token(), &Targets::none(), &id())
}

fn requested<'a>(kind: &'a str, credential: Option<&'a str>) -> Requested<'a> {
    Requested {
        kind,
        credential,
        body: b"",
        held: false,
        target: None,
        key: None,
    }
}

#[test]
fn now_answers_with_the_time_in_microseconds() {
    let before = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_micros() as u64;
    let Outcome::Ok(result) = run(&requested(NOW, None)) else {
        panic!("not ok");
    };
    let now = u64::from_be_bytes(result.try_into().unwrap());
    assert!(now >= before, "{now} < {before}");
}

#[test]
fn a_kind_no_executor_performs_or_a_credential_now_takes_none_of_is_an_error() {
    assert!(matches!(
        run(&requested("felixd:http/fetch@0.1.0", None)),
        Outcome::Error {
            code: NOT_SERVED,
            ..
        }
    ));
    assert!(matches!(
        run(&requested(NOW, Some("gh-token"))),
        Outcome::Error {
            code: NO_CREDENTIAL,
            ..
        }
    ));
    assert_eq!(
        SERVED,
        [
            NOW,
            felixd_core::alarm::KIND,
            felixd_core::calls::copies::KIND
        ]
    );
}

#[test]
fn how_far_the_executor_has_answered_only_goes_up() {
    let answered = Answered::default();
    assert_eq!(answered.below(), 0);
    answered.reach(7);
    let seen = answered.clone();
    // A restart reads `.out` again from its head and must not lower it.
    answered.reach(3);
    assert_eq!(seen.below(), 7);
    answered.reach(9);
    assert_eq!(seen.below(), 9);
}

#[test]
fn now_a_web_get_and_a_call_are_safe_to_do_again_and_nothing_else_is() {
    assert!(retry_safe(NOW));
    assert!(retry_safe(felixd_core::web::GET));
    // A call to another workload only waits for its answer (#457).
    assert!(retry_safe(felixd_core::calls::copies::KIND));
    assert!(!retry_safe(felixd_core::web::FETCH));
    assert_eq!(RETRY_SAFE.len(), 3);
}

#[test]
fn a_result_too_large_for_one_record_is_answered_as_an_error() {
    let fits = Response {
        request: id(),
        outcome: Outcome::Ok(vec![7; 1024]),
    };
    let (record, kept) = bounded(3, fits.clone());
    assert_eq!(kept, fits);
    assert_eq!(record, response::encode(3, &fits));

    let huge = Response {
        request: id(),
        outcome: Outcome::Ok(vec![7; felixd_core::MAX_WRITE_BYTES]),
    };
    let (record, answered) = bounded(3, huge);
    assert!(record.len() <= felixd_core::MAX_WRITE_BYTES);
    assert_eq!(answered.request, id());
    match &answered.outcome {
        Outcome::Error { code, detail } => {
            assert_eq!(*code, TOO_LARGE);
            assert!(
                detail.contains("more than a response record holds"),
                "{detail}"
            );
        }
        other => panic!("answered {other:?}"),
    }
    assert_eq!(record, response::encode(3, &answered));
}

/// A get lost with its service is asked again, but not for ever: the third
/// loss in a row is answered, so one call a service always fails on can't
/// stop the workload's effects (#455).
#[test]
fn a_request_lost_with_its_service_is_answered_on_the_third_loss() {
    let lost = std::sync::Mutex::default();
    let lose = || std::io::Error::new(std::io::ErrorKind::UnexpectedEof, "gone");
    let kind = felixd_core::web::GET;
    assert!(lost_again(&lost, &id(), kind, lose()).is_err());
    assert!(lost_again(&lost, &id(), kind, lose()).is_err());
    let Ok(Outcome::Error { code, detail }) = lost_again(&lost, &id(), kind, lose()) else {
        panic!("the third loss was not answered")
    };
    assert_eq!(code, LOST_AGAIN);
    assert!(detail.contains("3 times"), "{detail}");
    // The count starts again for the next call, and is kept per request.
    assert!(lost_again(&lost, &id(), kind, lose()).is_err());
    assert_eq!(lost.lock().unwrap().len(), 1);
}
