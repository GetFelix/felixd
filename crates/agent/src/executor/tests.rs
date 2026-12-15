use felixd_core::output::Requested;
use felixd_core::response::Outcome;

use super::*;

fn requested<'a>(kind: &'a str, credential: Option<&'a str>) -> Requested<'a> {
    Requested {
        kind,
        credential,
        body: b"",
        held: false,
    }
}

#[test]
fn now_answers_with_the_time_in_microseconds() {
    let before = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_micros() as u64;
    let Outcome::Ok(result) = perform(&requested(NOW, None)) else {
        panic!("not ok");
    };
    let now = u64::from_be_bytes(result.try_into().unwrap());
    assert!(now >= before, "{now} < {before}");
}

#[test]
fn a_kind_no_executor_performs_or_a_credential_now_takes_none_of_is_an_error() {
    assert!(matches!(
        perform(&requested("felixd:http/fetch@0.1.0", None)),
        Outcome::Error {
            code: NOT_SERVED,
            ..
        }
    ));
    assert!(matches!(
        perform(&requested(NOW, Some("gh-token"))),
        Outcome::Error {
            code: NO_CREDENTIAL,
            ..
        }
    ));
    assert_eq!(SERVED, [NOW]);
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
fn now_is_safe_to_perform_again_and_nothing_else_is() {
    assert!(retry_safe(NOW));
    assert!(!retry_safe("felixd:http/fetch@0.1.0"));
    assert!(RETRY_SAFE.iter().all(|kind| SERVED.contains(kind)));
}
