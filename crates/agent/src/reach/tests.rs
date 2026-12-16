use super::*;

const WITHIN: Duration = Duration::from_secs(6);

fn after(start: Instant, secs: u64) -> Instant {
    start + Duration::from_secs(secs)
}

#[test]
fn a_node_whose_calls_fail_past_the_pause_is_degraded_until_one_is_answered() {
    let start = Instant::now();
    let reach = Reach::new(start);
    reach.missed();
    assert_eq!(reach.check(after(start, 5), WITHIN), None);
    assert_eq!(
        reach.check(after(start, 6), WITHIN),
        Some(Change::Degraded {
            silent: Duration::from_secs(6)
        })
    );
    // Said once.
    assert_eq!(reach.check(after(start, 9), WITHIN), None);
    reach.answered_at(after(start, 10));
    assert_eq!(
        reach.check(after(start, 11), WITHIN),
        Some(Change::Back {
            after: Duration::from_secs(5)
        })
    );
    assert_eq!(reach.check(after(start, 30), WITHIN), None);
}

#[test]
fn a_quiet_node_with_no_failed_call_is_not_degraded() {
    let start = Instant::now();
    let reach = Reach::new(start);
    assert_eq!(reach.check(after(start, 60), WITHIN), None);
}

#[test]
fn a_failed_call_between_answers_is_not_degraded() {
    let start = Instant::now();
    let reach = Reach::new(start);
    reach.answered_at(after(start, 4));
    reach.missed();
    assert_eq!(reach.check(after(start, 9), WITHIN), None);
    // An answer clears the failure, so a later quiet spell is not degraded.
    reach.answered_at(after(start, 9));
    assert_eq!(reach.check(after(start, 30), WITHIN), None);
}

#[test]
fn an_older_answer_noted_late_does_not_move_the_last_answer_back() {
    let start = Instant::now();
    let reach = Reach::new(start);
    reach.answered_at(after(start, 8));
    reach.answered_at(after(start, 2));
    reach.missed();
    assert_eq!(reach.check(after(start, 13), WITHIN), None);
    assert!(matches!(
        reach.check(after(start, 14), WITHIN),
        Some(Change::Degraded { .. })
    ));
}

#[test]
fn a_result_is_an_answer_or_a_failure() {
    let start = Instant::now();
    let reach = Reach::new(start);
    reach.note(&Err::<(), _>("no answer"));
    assert!(reach.check(after(start, 6), WITHIN).is_some());
    reach.note(&Ok::<_, ()>(false));
    assert!(matches!(
        reach.check(Instant::now() + Duration::from_secs(1), WITHIN),
        Some(Change::Back { .. })
    ));
}

#[test]
fn a_call_that_hangs_past_the_pause_counts_as_failed() {
    let start = Instant::now();
    let reach = Reach::new(start);
    let call = reach.waiting_from(after(start, 1));
    assert_eq!(reach.check(after(start, 6), WITHIN), None);
    assert!(matches!(
        reach.check(after(start, 7), WITHIN),
        Some(Change::Degraded { .. })
    ));
    drop(call);
    reach.answered_at(after(start, 8));
    assert!(matches!(
        reach.check(after(start, 8), WITHIN),
        Some(Change::Back { .. })
    ));
}

#[test]
fn a_call_waiting_while_others_are_answered_is_not_degraded() {
    let start = Instant::now();
    let reach = Reach::new(start);
    let _call = reach.waiting_from(start);
    reach.answered_at(after(start, 5));
    assert_eq!(reach.check(after(start, 10), WITHIN), None);
}
