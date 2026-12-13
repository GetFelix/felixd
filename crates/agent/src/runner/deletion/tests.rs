use super::*;

#[test]
fn out_is_kept_from_the_first_request_not_answered() {
    // No effects: the readers' floor stands.
    assert_eq!(unanswered_kept(40, None), 40);
    // The executor is behind the floor: `.out` is kept from where it is.
    assert_eq!(unanswered_kept(40, Some(12)), 12);
    // Before its claim lands it has answered nothing it can vouch for.
    assert_eq!(unanswered_kept(40, Some(0)), 0);
    // Ahead of the floor: the floor stands.
    assert_eq!(unanswered_kept(40, Some(55)), 40);
}
