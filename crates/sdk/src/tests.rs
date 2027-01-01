use std::collections::{BTreeMap, HashMap};

use serde::{Deserialize, Serialize};

use super::*;
use crate::test::Harness;

#[derive(Default, Serialize, Deserialize)]
struct Counter {
    count: u64,
}

#[derive(Serialize, Deserialize)]
enum Call {
    Add(u64),
    Fail,
    /// Adds after asking the time, and keeps nothing of it.
    Timed(u64),
    /// Adds after asking the time, and says it can't tell what happened
    /// when the time can't be had.
    Unsure(u64),
}

impl Service for Counter {
    type Call = Call;
    type Answer = u64;

    async fn call(&mut self, ctx: &Ctx, _key: &str, call: Call) -> Result<u64, Refused> {
        match call {
            Call::Add(n) => self.count += n,
            Call::Fail => {
                self.count += 1_000;
                return Err(Refused::new(7, "asked to fail"));
            }
            Call::Timed(n) => {
                self.count += n;
                ctx.now().await.map_err(|_| Refused::new(8, "no time"))?;
            }
            Call::Unsure(n) => {
                self.count += n;
                ctx.now()
                    .await
                    .map_err(|_| Refused::unknown("the clock's answer was lost"))?;
            }
        }
        Ok(self.count)
    }
}

fn now_is(micros: u64) -> Outcome {
    Outcome::Ok(micros.to_be_bytes().to_vec())
}

#[test]
fn each_key_has_its_own_thing_and_a_refusal_changes_nothing() {
    let mut test = Harness::<Counter>::new();
    assert_eq!(test.call("a", &Call::Add(2)), Ok(2));
    assert_eq!(test.call("b", &Call::Add(5)), Ok(5));
    assert_eq!(
        test.call("a", &Call::Fail),
        Err(Refused::new(7, "asked to fail"))
    );
    assert_eq!(test.call("a", &Call::Add(1)), Ok(3));
    assert_eq!(
        test.inspect(),
        r#"{"a":{"state":{"count":3}},"b":{"state":{"count":5}}}"#
    );
}

#[test]
fn a_record_with_no_thing_or_no_call_is_rejected() {
    let mut test = Harness::<Counter>::new();
    let record = |key: Option<&'static [u8]>, payload: &'static [u8]| Input::Record {
        key,
        payload,
        publisher: None,
        appended: 0,
    };
    let Stepped::Rejected(refused) = test.send(record(None, br#"{"Add":1}"#)) else {
        panic!("no thing named")
    };
    assert_eq!(refused.code, code::NOT_A_CALL);
    let Stepped::Rejected(refused) = test.send(record(Some(&[0xff]), br#"{"Add":1}"#)) else {
        panic!("a key that is not UTF-8")
    };
    assert_eq!(refused.code, code::NO_KEY);
    let Stepped::Rejected(refused) = test.send(record(Some(b"a"), b"{")) else {
        panic!("no call")
    };
    assert_eq!(refused.code, code::NOT_A_CALL);
    assert_eq!(
        test.send(record(Some(b"a"), br#"{"Add":1}"#)),
        Stepped::Outputs(vec![Out::Answer {
            name: "out".to_owned(),
            key: b"a".to_vec(),
            payload: br#"{"ok":1}"#.to_vec()
        }])
    );
    // A record with no key names its thing in the payload.
    test.send(record(None, br#"{"to":"a","call":{"Add":4}}"#));
    assert_eq!(test.take_answer("a"), Some(Ok(1)));
    assert_eq!(test.take_answer("a"), Some(Ok(5)));
}

/// A call that waits ends its step with its request, keeps the thing as it
/// was, and goes on from the answer; calls to the thing meanwhile wait
/// their turn.
#[test]
fn a_call_waits_for_its_answer_and_the_next_waits_its_turn() {
    let mut test = Harness::<Counter>::new();
    assert_eq!(test.start("a", &Call::Timed(2)), None);
    assert_eq!(
        test.asked(),
        [Asked {
            kind: NOW.to_owned(),
            body: Vec::new()
        }]
    );
    assert_eq!(
        test.inspect(),
        r#"{"a":{"queued":0,"state":{"count":0},"waits_for":[0]}}"#
    );
    assert_eq!(test.start("a", &Call::Timed(3)), None);
    assert_eq!(test.asked().len(), 1, "the second waits its turn");
    test.answer(now_is(10));
    assert_eq!(test.take_answer("a"), Some(Ok(2)));
    // The second began at once and asks in turn.
    assert_eq!(test.asked().len(), 1);
    test.answer(Outcome::Timeout);
    assert_eq!(test.take_answer("a"), Some(Err(Refused::new(8, "no time"))));
    assert_eq!(test.inspect(), r#"{"a":{"state":{"count":2}}}"#);
}

#[test]
fn calls_to_other_things_go_on_while_one_waits() {
    let mut test = Harness::<Counter>::new();
    test.start("a", &Call::Timed(1));
    assert_eq!(test.call("b", &Call::Add(4)), Ok(4));
    test.answer(now_is(1));
    assert_eq!(test.take_answer("a"), Some(Ok(1)));
}

#[test]
fn a_thing_keeps_at_most_its_share_of_calls_waiting() {
    let mut test = Harness::<Counter>::new();
    test.start("a", &Call::Timed(1));
    for _ in 0..MAX_QUEUED {
        assert_eq!(test.start("a", &Call::Add(1)), None);
    }
    let busy = test.start("a", &Call::Add(1)).unwrap();
    assert_eq!(busy.code, code::BUSY);
    test.answer(now_is(1));
    // Every call waiting its turn ran in the same step.
    for n in 0..=MAX_QUEUED as u64 {
        assert_eq!(test.take_answer("a"), Some(Ok(1 + n)));
    }
}

/// A call that asks for one thing per entry of a `HashMap` asks in another
/// order when it runs again.
#[derive(Default, Serialize, Deserialize)]
struct Fanout;

impl Service for Fanout {
    type Call = Vec<String>;
    type Answer = usize;

    async fn call(&mut self, ctx: &Ctx, _key: &str, names: Vec<String>) -> Result<usize, Refused> {
        let names: HashMap<String, ()> = names.into_iter().map(|n| (n, ())).collect();
        let mut answers = Vec::new();
        for name in names.keys() {
            answers.push(ctx.ask("test:echo/name@1", name.as_bytes().to_vec()));
        }
        let mut done = 0;
        for answer in answers {
            answer.await;
            done += 1;
        }
        Ok(done)
    }
}

/// The harness finds it at once: the instance restored beside the live
/// one asks in another order.
#[test]
#[should_panic(expected = "steps otherwise")]
fn the_harness_finds_a_call_that_asks_in_another_order() {
    let mut test = Harness::<Fanout>::new();
    let names: Vec<String> = (0..16).map(|n| format!("n{n}")).collect();
    test.answer_with(|_| Outcome::Ok(Vec::new()));
    for _ in 0..4 {
        test.call("t", &names).unwrap();
    }
}

/// Without the harness, the call run again for its first answer asks in
/// another order, which poisons the workload.
#[test]
fn a_call_that_asks_for_something_else_when_run_again_poisons_the_workload() {
    let mut workload = Workload::<Fanout>::default();
    let names: Vec<String> = (0..16).map(|n| format!("n{n}")).collect();
    let payload = serde_json::to_vec(&names).unwrap();
    workload.step(Input::Record {
        key: Some(b"t"),
        payload: &payload,
        publisher: None,
        appended: 0,
    });
    let Stepped::Poison(reason) = workload.step(Input::Response {
        input_offset: None,
        index: 0,
        outcome: Outcome::Ok(Vec::new()),
    }) else {
        panic!("the second run asks in another order")
    };
    assert!(
        reason.contains("asked for something else the second time"),
        "{reason}"
    );
}

#[test]
fn an_answer_that_names_another_request_poisons_the_workload() {
    let mut workload = Workload::<Counter>::default();
    workload.step(Input::Record {
        key: Some(b"a"),
        payload: br#"{"Timed":1}"#,
        publisher: None,
        appended: 0,
    });
    assert!(matches!(
        workload.step(Input::Response {
            input_offset: None,
            index: 3,
            outcome: now_is(1)
        }),
        Stepped::Poison(_)
    ));
    let mut workload = Workload::<Counter>::default();
    assert!(matches!(
        workload.step(Input::Response {
            input_offset: None,
            index: 0,
            outcome: now_is(1)
        }),
        Stepped::Poison(_)
    ));
}

#[test]
fn a_snapshot_restores_every_thing_and_every_call_in_progress() {
    let mut live = Workload::<Counter>::default();
    for n in 0..300 {
        live.step(Input::Record {
            key: Some(format!("k{n}").as_bytes()),
            payload: br#"{"Timed":3}"#,
            publisher: None,
            appended: 0,
        });
    }
    let chunks = live.snapshot();
    let mut restored = Workload::<Counter>::restore(chunks.iter().map(Vec::as_slice)).unwrap();
    assert_eq!(restored.len(), 300);
    assert_eq!(restored.inspect(), live.inspect());
    // The first request out is the first answered, in both.
    for workload in [&mut live, &mut restored] {
        let Stepped::Outputs(outs) = workload.step(Input::Response {
            input_offset: None,
            index: 0,
            outcome: now_is(5),
        }) else {
            panic!("answered")
        };
        assert_eq!(
            outs,
            [Out::Answer {
                name: "out".to_owned(),
                key: b"k0".to_vec(),
                payload: br#"{"ok":3}"#.to_vec()
            }]
        );
    }
}

/// A thing whose state a snapshot keeps in an order that differs between
/// instances.
#[derive(Default, Serialize, Deserialize)]
struct Tally {
    seen: HashMap<String, u64>,
}

impl Service for Tally {
    type Call = String;
    type Answer = usize;

    async fn call(&mut self, _ctx: &Ctx, _key: &str, word: String) -> Result<usize, Refused> {
        *self.seen.entry(word).or_default() += 1;
        Ok(self.seen.len())
    }
}

#[test]
#[should_panic(expected = "is the state deterministic")]
fn the_harness_finds_a_hash_map_in_the_state() {
    let mut test = Harness::<Tally>::new();
    for word in ["a", "b", "c", "d", "e", "f", "g", "h", "i", "j", "k", "l"] {
        test.call("t", &word.to_owned()).unwrap();
    }
}

/// The same thing with a `BTreeMap` passes.
#[derive(Default, Serialize, Deserialize)]
struct Ordered {
    seen: BTreeMap<String, u64>,
}

impl Service for Ordered {
    type Call = String;
    type Answer = usize;

    async fn call(&mut self, _ctx: &Ctx, _key: &str, word: String) -> Result<usize, Refused> {
        *self.seen.entry(word).or_default() += 1;
        Ok(self.seen.len())
    }
}

#[test]
fn an_ordered_map_passes_the_harness() {
    let mut test = Harness::<Ordered>::new();
    for word in ["a", "b", "c", "d", "e", "f", "g", "h", "i", "j", "k", "l"] {
        test.call("t", &word.to_owned()).unwrap();
    }
    assert_eq!(test.call("t", &"a".to_owned()), Ok(12));
}

/// A state postcard can write and not read back poisons the next call.
#[derive(Default, Serialize, Deserialize)]
struct Loose {
    value: Option<serde_json::Value>,
}

impl Service for Loose {
    type Call = serde_json::Value;
    type Answer = ();

    async fn call(
        &mut self,
        _ctx: &Ctx,
        _key: &str,
        value: serde_json::Value,
    ) -> Result<(), Refused> {
        self.value = Some(value);
        Ok(())
    }
}

#[test]
fn a_state_that_does_not_read_back_poisons_the_next_call() {
    let mut workload = Workload::<Loose>::default();
    let record = |payload: &'static [u8]| Input::Record {
        key: Some(b"x"),
        payload,
        publisher: None,
        appended: 0,
    };
    assert!(matches!(workload.step(record(b"1")), Stepped::Outputs(_)));
    assert!(matches!(workload.step(record(b"2")), Stepped::Poison(_)));
    let chunks = workload.snapshot();
    assert!(matches!(
        Workload::<Loose>::restore(chunks.iter().map(Vec::as_slice)),
        Err(RestoreError::Thing(_))
    ));
}

const ANA: &str = "p:ana";

#[test]
fn a_call_with_a_head_is_answered_under_its_callers_key() {
    let mut test = Harness::<Counter>::new();
    test.ask(ANA, "c1", "a", &Call::Add(2));
    assert_eq!(
        test.answer_to(ANA, "c1"),
        Some((calls::Answer::Answered, Some(2)))
    );
    // Another caller's call with the same id is its own.
    test.ask("p:bo", "c1", "a", &Call::Add(3));
    assert_eq!(
        test.answer_to("p:bo", "c1"),
        Some((calls::Answer::Answered, Some(5)))
    );
    assert_eq!(test.answer_to(ANA, "c1"), None);
    test.ask(ANA, "c2", "a", &Call::Fail);
    assert_eq!(
        test.answer_to(ANA, "c2"),
        Some((
            calls::Answer::Refused {
                code: 7,
                detail: "asked to fail".into()
            },
            None
        ))
    );
    assert_eq!(test.inspect(), r#"{"a":{"state":{"count":5}}}"#);
}

#[test]
fn the_same_call_again_starts_nothing_and_the_same_id_otherwise_is_refused() {
    let mut test = Harness::<Counter>::new();
    let head = calls::Call {
        call: calls::VERSION,
        id: "once".into(),
        what: "test:sdk/call@1".into(),
        key: Some("a".into()),
        by: test.now() + 60_000_000,
        on_behalf: None,
        as_groups: None,
        web: None,
    };
    let body = serde_json::to_vec(&Call::Add(4)).unwrap();
    test.ask_with(ANA, &head, &body);
    assert_eq!(
        test.answer_to(ANA, "once"),
        Some((calls::Answer::Answered, Some(4)))
    );
    assert_eq!(
        test.ask_with(ANA, &head, &body),
        Stepped::Outputs(Vec::new())
    );
    assert_eq!(test.answer_to(ANA, "once"), None);
    let other = serde_json::to_vec(&Call::Add(9)).unwrap();
    test.ask_with(ANA, &head, &other);
    let Some((calls::Answer::Refused { code, .. }, None)) = test.answer_to(ANA, "once") else {
        panic!("the same id with other contents was taken up")
    };
    assert_eq!(code, calls::refused::ID_REUSED);
    assert_eq!(test.inspect(), r#"{"a":{"state":{"count":4}}}"#);
}

#[test]
fn a_call_after_its_by_is_expired_and_one_too_far_off_refused() {
    let mut test = Harness::<Counter>::new();
    let mut head = calls::Call {
        call: calls::VERSION,
        id: "late".into(),
        what: "test:sdk/call@1".into(),
        key: Some("a".into()),
        by: test.now() - 1,
        on_behalf: None,
        as_groups: None,
        web: None,
    };
    let body = serde_json::to_vec(&Call::Add(1)).unwrap();
    test.ask_with(ANA, &head, &body);
    assert_eq!(
        test.answer_to(ANA, "late"),
        Some((calls::Answer::Expired, None))
    );
    head.id = "far".into();
    head.by = test.now() + u64::from(Counter::KEEP_S) * 1_000_000 + 10_000_000;
    test.ask_with(ANA, &head, &body);
    let Some((calls::Answer::Refused { code, .. }, None)) = test.answer_to(ANA, "far") else {
        panic!("a call further off than the answers are kept was taken up")
    };
    assert_eq!(code, calls::refused::BY_TOO_FAR);
    assert_eq!(test.inspect(), "{}");
}

#[test]
fn a_call_whose_own_request_was_lost_is_answered_unknown() {
    let mut test = Harness::<Counter>::new();
    test.ask(ANA, "u", "a", &Call::Unsure(5));
    assert_eq!(test.answer_to(ANA, "u"), None);
    test.answer(Outcome::Unknown);
    assert_eq!(
        test.answer_to(ANA, "u"),
        Some((
            calls::Answer::Unknown {
                detail: "the clock's answer was lost".into()
            },
            None
        ))
    );
    // Nothing of it was kept.
    assert_eq!(test.inspect(), r#"{"a":{"state":{"count":0}}}"#);
}

#[test]
fn a_call_with_no_publisher_or_thing_or_call_is_refused() {
    let mut test = Harness::<Counter>::new();
    let head = calls::Call {
        call: calls::VERSION,
        id: "x".into(),
        what: "test:sdk/call@1".into(),
        key: None,
        by: test.now() + 1_000_000,
        on_behalf: None,
        as_groups: None,
        web: None,
    };
    let record = head.encode(b"{}");
    let Stepped::Rejected(refused) = test.send(Input::Record {
        key: None,
        payload: &record,
        publisher: None,
        appended: test.now(),
    }) else {
        panic!("a call with no caller was taken up")
    };
    assert_eq!(refused.code, code::NO_CALLER);
    test.ask_with(ANA, &head, b"{}");
    assert!(matches!(
        test.answer_to(ANA, "x"),
        Some((
            calls::Answer::Refused {
                code: code::NO_KEY,
                ..
            },
            None
        ))
    ));
    let mut head = head;
    head.id = "y".into();
    head.key = Some("a".into());
    test.ask_with(ANA, &head, b"not json");
    assert!(matches!(
        test.answer_to(ANA, "y"),
        Some((
            calls::Answer::Refused {
                code: code::NOT_A_CALL,
                ..
            },
            None
        ))
    ));
    head.id = "z".into();
    // A key that isn't printable never reads as a call's head, and no thing
    // gets a key the SDK keeps for itself.
    head.key = Some("\0id/x".into());
    let stepped = test.ask_with(ANA, &head, &serde_json::to_vec(&Call::Add(1)).unwrap());
    assert!(matches!(stepped, Stepped::Rejected(_)), "{stepped:?}");
    assert_eq!(test.answer_to(ANA, "z"), None);
}

#[test]
fn ids_are_forgotten_once_their_by_has_passed() {
    let mut workload = Workload::<Counter>::default();
    let head = calls::Call {
        call: calls::VERSION,
        id: "gone".into(),
        what: "test:sdk/call@1".into(),
        key: Some("a".into()),
        by: 2_000_000,
        on_behalf: None,
        as_groups: None,
        web: None,
    };
    let body = serde_json::to_vec(&Call::Add(1)).unwrap();
    let record = head.encode(&body);
    let input = |appended| Input::Record {
        key: None,
        payload: &record,
        publisher: Some(ANA),
        appended,
    };
    workload.step(input(1_000_000));
    assert_eq!(workload.ids_kept(), 1);
    let other = |appended| Input::Record {
        key: Some(b"b"),
        payload: br#"{"Add":1}"#,
        publisher: None,
        appended,
    };
    // A sweep visits every group once in GROUPS records. Past `by` the id
    // is still kept for a while, for copies sent just before it.
    for n in 0..u64::from(GROUPS) {
        workload.step(other(3_000_000 + n));
    }
    assert_eq!(workload.ids_kept(), 1);
    for n in 0..u64::from(GROUPS) {
        workload.step(other(2_000_000 + KEEP_AFTER_BY + 1 + n));
    }
    assert_eq!(workload.ids_kept(), 0);
    assert_eq!(workload.len(), 2);
}

/// A copy of a call that was answered, appended after its `by` but sent
/// before it, is the same call: no second answer, and not `expired`.
#[test]
fn a_late_copy_of_an_answered_call_says_nothing() {
    let mut test = Harness::<Counter>::new();
    let head = calls::Call {
        call: calls::VERSION,
        id: "once".into(),
        what: "test:sdk/call@1".into(),
        key: Some("a".into()),
        by: test.now() + 1_000_000,
        on_behalf: None,
        as_groups: None,
        web: None,
    };
    let body = serde_json::to_vec(&Call::Add(1)).unwrap();
    test.ask_with(ANA, &head, &body);
    let answered = test.answer_to(ANA, "once");
    assert!(
        matches!(answered, Some((calls::Answer::Answered, _))),
        "{answered:?}"
    );
    test.advance(2_000_000);
    let record = head.encode(&body);
    let stepped = test.send(Input::Record {
        key: None,
        payload: &record,
        publisher: Some(ANA),
        appended: test.now(),
    });
    assert_eq!(stepped, Stepped::Outputs(Vec::new()));
    // Nothing more was said of it.
    assert_eq!(test.answer_to(ANA, "once"), None);
    assert_eq!(test.inspect(), r#"{"a":{"state":{"count":1}}}"#);
}

/// With two inputs the records' own times can go back. A copy of a call on
/// the slower input, appended before the call's `by` but read after a record
/// from much later, is not taken up again.
#[test]
fn a_copy_on_a_slower_input_is_not_taken_up_twice() {
    let mut workload = Workload::<Counter>::default();
    let head = calls::Call {
        call: calls::VERSION,
        id: "twice".into(),
        what: "test:sdk/call@1".into(),
        key: Some("a".into()),
        by: 2_000_000,
        on_behalf: None,
        as_groups: None,
        web: None,
    };
    let body = serde_json::to_vec(&Call::Add(1)).unwrap();
    let record = head.encode(&body);
    let copy = |appended| Input::Record {
        key: None,
        payload: &record,
        publisher: Some(ANA),
        appended,
    };
    workload.step(copy(1_000_000));
    // The faster input moves on far past `by`, and its sweeps forget the id.
    for n in 0..u64::from(GROUPS) {
        workload.step(Input::Record {
            key: Some(b"b"),
            payload: br#"{"Add":1}"#,
            publisher: None,
            appended: 2_000_000 + KEEP_AFTER_BY + 1 + n,
        });
    }
    // The copy on the slower input, appended before `by`, is judged by the
    // latest time read: too late to take up, so `a` counts one call.
    let stepped = workload.step(copy(1_500_000));
    let Stepped::Outputs(outs) = stepped else {
        panic!("{stepped:?}")
    };
    let answers: Vec<_> = outs
        .iter()
        .filter_map(|out| match out {
            Out::Answer { payload, .. } => calls::Answer::decode(payload).ok().map(|(a, _)| a),
            Out::Request(_) => None,
        })
        .collect();
    assert_eq!(answers, [calls::Answer::Expired]);
    assert!(
        workload.inspect().contains(r#""a":{"state":{"count":1}}"#),
        "{}",
        workload.inspect()
    );
}

#[test]
fn a_call_from_another_workload_is_answered_under_its_id_and_never_as_a_principal() {
    let mut test = Harness::<Counter>::new();
    let head = calls::Call {
        call: calls::VERSION,
        id: "c1".into(),
        what: "test:sdk/call@1".into(),
        key: Some("a".into()),
        by: test.now() + 60_000_000,
        on_behalf: None,
        as_groups: None,
        web: None,
    };
    let body = serde_json::to_vec(&Call::Add(3)).unwrap();
    test.ask_from_workload("desk", &head, &body);
    assert_eq!(test.answer_to("desk", "c1"), None);
    assert_eq!(
        test.answer_to_workload("desk", "c1"),
        Some((calls::Answer::Answered, Some(3)))
    );
    // A principal named like the workload is another caller, with its own ids.
    test.ask_with("desk", &head, &body);
    assert_eq!(
        test.answer_to("desk", "c1"),
        Some((calls::Answer::Answered, Some(6)))
    );
    // The same call from the workload again starts nothing.
    assert_eq!(
        test.ask_from_workload("desk", &head, &body),
        Stepped::Outputs(Vec::new())
    );
    let Stepped::Rejected(refused) = test.send(Input::Call {
        asker: "desk",
        payload: b"no head",
        appended: test.now(),
    }) else {
        panic!("a call that is no head and body was taken up")
    };
    assert_eq!(refused.code, code::NOT_A_CALL);
}

// --- Durable timers (#456) & workload-to-workload calls (#457) ---

#[derive(Default, Serialize, Deserialize)]
struct Sleeper {
    woke: Vec<u64>,
    count: u64,
}

#[derive(Serialize, Deserialize)]
enum SleepCall {
    /// Sleeps until `at` and records the actual wake time.
    Until(u64),
    /// Asks the clock and sleeps for `duration`, returning the wake time.
    For(u64),
    /// Asks `now`, sleeps until `now + delay`, then asks `now` again.
    Interleaved(u64),
    /// Sleeps twice in sequence.
    Twice(u64, u64),
    /// Schedules a timer at `at` and also asks for an effect; returns early
    /// (without awaiting the timer) when the effect finishes.
    CancelOnEffect { at: u64, refuse: bool },
    /// Waits for a `now` effect without sleeping.
    EffectOnly(u64),
}

impl Service for Sleeper {
    type Call = SleepCall;
    type Answer = Vec<u64>;

    async fn call(&mut self, ctx: &Ctx, _key: &str, call: SleepCall) -> Result<Vec<u64>, Refused> {
        match call {
            SleepCall::Until(at) => {
                let woke = ctx.sleep_until(at).await;
                self.woke.push(woke);
                Ok(vec![woke])
            }
            SleepCall::For(duration) => {
                let woke = ctx
                    .sleep(duration)
                    .await
                    .map_err(|_| Refused::new(10, "clock failed"))?;
                self.woke.push(woke);
                Ok(vec![woke])
            }
            SleepCall::Interleaved(delay) => {
                let t1 = ctx.now().await.map_err(|_| Refused::new(10, "no clock"))?;
                let t2 = ctx.sleep_until(t1 + delay).await;
                let t3 = ctx.now().await.map_err(|_| Refused::new(10, "no clock"))?;
                self.woke.push(t2);
                Ok(vec![t1, t2, t3])
            }
            SleepCall::Twice(first, second) => {
                let w1 = ctx.sleep_until(first).await;
                let w2 = ctx.sleep_until(second).await;
                self.woke.extend([w1, w2]);
                Ok(vec![w1, w2])
            }
            SleepCall::CancelOnEffect { at, refuse } => {
                // Create the timer future (arming the alarm), then await the
                // effect instead and finish without ever awaiting the timer.
                let _timer = ctx.sleep_until(at);
                let got = ctx.now().await.map_err(|_| Refused::new(10, "no clock"))?;
                if refuse {
                    return Err(Refused::new(11, "cancelled early"));
                }
                self.count += 1;
                Ok(vec![got])
            }
            SleepCall::EffectOnly(n) => {
                let t = ctx.now().await.map_err(|_| Refused::new(10, "no clock"))?;
                self.count += n;
                Ok(vec![t, self.count])
            }
        }
    }
}

#[test]
fn single_sleep_until_and_sleep_for_fire_via_alarm() {
    let mut test = Harness::<Sleeper>::new();
    let due = test.now() + 50_000;
    assert_eq!(test.start("a", &SleepCall::Until(due)), None);
    assert!(test.asked().is_empty(), "alarm is not a normal effect");
    assert_eq!(test.alarm(), Some(due));
    assert!(
        test.inspect()
            .contains(&format!(r#""sleeping_until":{due}"#))
    );

    // Advancing partway does not wake the timer.
    test.advance(20_000);
    assert_eq!(test.take_answer("a"), None);
    assert_eq!(test.alarm(), Some(due));

    // Advancing past `due` fires the alarm and clears it.
    test.advance(40_000);
    assert_eq!(test.take_answer("a"), Some(Ok(vec![due])));
    assert_eq!(test.alarm(), None);

    // `ctx.sleep(duration)` asks `now` then sleeps until `now + duration`.
    let base = test.now();
    test.answer_with(move |_| now_is(base));
    let woke = test.call("b", &SleepCall::For(12_000)).unwrap();
    assert_eq!(woke, vec![base + 12_000]);
    assert_eq!(test.alarm(), None);
}

#[test]
fn multiple_keys_multiplex_onto_one_alarm_in_deadline_order() {
    let mut test = Harness::<Sleeper>::new();
    let t0 = test.now();
    let due_a = t0 + 300_000;
    let due_b = t0 + 100_000;
    let due_c = t0 + 200_000;

    // A sleeps until +300ms -> alarm armed at +300ms.
    test.start("a", &SleepCall::Until(due_a));
    assert_eq!(test.alarm(), Some(due_a));

    // B sleeps until +100ms (earlier!) -> alarm replaced with +100ms.
    let stepped = test.send(Input::Record {
        key: Some(b"b"),
        payload: &serde_json::to_vec(&SleepCall::Until(due_b)).unwrap(),
        publisher: None,
        appended: test.now(),
    });
    assert_eq!(
        stepped,
        Stepped::Outputs(vec![Out::Request(Asked {
            kind: ALARM.to_owned(),
            body: due_b.to_be_bytes().to_vec(),
        })])
    );
    assert_eq!(test.alarm(), Some(due_b));

    // C sleeps until +200ms (later than B) -> NO alarm request emitted.
    let stepped = test.send(Input::Record {
        key: Some(b"c"),
        payload: &serde_json::to_vec(&SleepCall::Until(due_c)).unwrap(),
        publisher: None,
        appended: test.now(),
    });
    assert_eq!(stepped, Stepped::Outputs(Vec::new()));
    assert_eq!(test.alarm(), Some(due_b));

    // Advance to +150ms: B wakes at due_b, alarm re-arms for C at due_c.
    test.advance(150_000);
    assert_eq!(test.take_answer("b"), Some(Ok(vec![due_b])));
    assert_eq!(test.take_answer("c"), None);
    assert_eq!(test.take_answer("a"), None);
    assert_eq!(test.alarm(), Some(due_c));

    // Advance to +350ms: C wakes at due_c, then A wakes at due_a, alarm cleared.
    test.advance(200_000);
    assert_eq!(test.take_answer("c"), Some(Ok(vec![due_c])));
    assert_eq!(test.take_answer("a"), Some(Ok(vec![due_a])));
    assert_eq!(test.alarm(), None);
}

#[test]
fn late_firing_wakes_multiple_keys_at_once_and_rearms_remaining() {
    let mut test = Harness::<Sleeper>::new();
    let t0 = test.now();
    let d1 = t0 + 10_000;
    let d2 = t0 + 20_000;
    let d3 = t0 + 100_000;

    test.start("k1", &SleepCall::Until(d1));
    test.start("k2", &SleepCall::Until(d2));
    test.start("k3", &SleepCall::Until(d1)); // same deadline as k1!
    test.start("k4", &SleepCall::Until(d3));
    assert_eq!(test.alarm(), Some(d1));

    // Simulate a late firing after a failover at t0 + 50ms: k1, k3, and k2
    // all wake in one step with wake time = fired_at, and k4 re-arms at d3.
    let late = t0 + 50_000;
    test.fire_alarm(late);
    assert_eq!(test.take_answer("k1"), Some(Ok(vec![late])));
    assert_eq!(test.take_answer("k3"), Some(Ok(vec![late])));
    assert_eq!(test.take_answer("k2"), Some(Ok(vec![late])));
    assert_eq!(test.take_answer("k4"), None);
    assert_eq!(test.alarm(), Some(d3));

    test.fire_alarm(d3 + 5);
    assert_eq!(test.take_answer("k4"), Some(Ok(vec![d3 + 5])));
    assert_eq!(test.alarm(), None);
}

#[test]
fn sleep_and_effects_interleave_in_one_call_and_chained_sleeps_work() {
    let mut test = Harness::<Sleeper>::new();
    let t0 = test.now();

    // Interleaved: now -> sleep_until(t1 + 50_000) -> now.
    test.start("a", &SleepCall::Interleaved(50_000));
    assert_eq!(test.asked().len(), 1);
    assert_eq!(test.alarm(), None);

    test.answer(now_is(t0 + 1_000));
    assert!(test.asked().is_empty());
    assert_eq!(test.alarm(), Some(t0 + 51_000));

    test.advance(60_000);
    assert_eq!(test.alarm(), None);
    assert_eq!(test.asked().len(), 1);

    test.answer(now_is(t0 + 65_000));
    assert_eq!(
        test.take_answer("a"),
        Some(Ok(vec![t0 + 1_000, t0 + 51_000, t0 + 65_000]))
    );

    // Chained sleeps in one call all resolve across a single advance window.
    let s1 = test.now() + 10_000;
    let s2 = test.now() + 25_000;
    test.start("b", &SleepCall::Twice(s1, s2));
    test.advance(30_000);
    assert_eq!(test.take_answer("b"), Some(Ok(vec![s1, s2])));
    assert_eq!(test.alarm(), None);
}

#[test]
fn alarm_firing_while_another_key_has_an_inflight_effect_never_confuses_answers() {
    let mut test = Harness::<Sleeper>::new();
    let due = test.now() + 20_000;

    // Key "eff" emits a `now` request at output index 0 of its step.
    test.start("eff", &SleepCall::EffectOnly(7));
    assert_eq!(test.asked().len(), 1);
    assert_eq!(test.alarm(), None);

    // Key "slp" arms an alarm ALSO at output index 0 of its step!
    test.start("slp", &SleepCall::Until(due));
    assert_eq!(test.asked().len(), 1);
    assert_eq!(test.alarm(), Some(due));

    // Alarm fires BEFORE "eff"'s `now` returns — both have output index 0
    // and both carry an 8-byte Ok payload! Step-offset matching tells them
    // apart cleanly.
    test.advance(25_000);
    assert_eq!(test.take_answer("slp"), Some(Ok(vec![due])));
    assert_eq!(test.take_answer("eff"), None);
    assert_eq!(test.alarm(), None);
    assert_eq!(test.asked().len(), 1);

    // Now "eff"'s `now` returns its own distinct timestamp.
    test.answer(now_is(999));
    assert_eq!(test.take_answer("eff"), Some(Ok(vec![999, 7])));
}

#[test]
fn timers_are_cancelled_on_early_completion_or_refusal_and_alarm_is_cleared_or_replaced() {
    let mut test = Harness::<Sleeper>::new();
    let t0 = test.now();
    let early = t0 + 10_000;
    let later = t0 + 90_000;

    // "a" schedules a timer at `early` AND asks `now`; "b" sleeps until `later`.
    test.start(
        "a",
        &SleepCall::CancelOnEffect {
            at: early,
            refuse: true,
        },
    );
    test.start("b", &SleepCall::Until(later));
    assert_eq!(test.alarm(), Some(early));

    // "a"'s effect returns and "a" refuses early: "a"'s timer is cancelled and
    // the host alarm is replaced with "b"'s `later` deadline.
    test.answer(now_is(t0 + 1_000));
    assert_eq!(
        test.take_answer("a"),
        Some(Err(Refused::new(11, "cancelled early")))
    );
    assert_eq!(test.alarm(), Some(later));

    // Now "c" schedules a timer earlier than `later` and finishes ok early,
    // after "b" has already completed -> clearing the last timer emits an
    // empty-body alarm clear request!
    test.advance(100_000);
    assert_eq!(test.take_answer("b"), Some(Ok(vec![later])));
    assert_eq!(test.alarm(), None);

    let cancel_at = test.now() + 50_000;
    test.start(
        "c",
        &SleepCall::CancelOnEffect {
            at: cancel_at,
            refuse: false,
        },
    );
    assert_eq!(test.alarm(), Some(cancel_at));

    let stepped = test.answer(now_is(42));
    assert_eq!(test.take_answer("c"), Some(Ok(vec![42])));
    assert_eq!(test.alarm(), None);
    let Stepped::Outputs(outs) = stepped else {
        panic!("expected outputs, got {stepped:?}");
    };
    assert!(
        outs.iter().any(|o| matches!(
            o,
            Out::Request(Asked { kind, body }) if kind == ALARM && body.is_empty()
        )),
        "clearing the last timer must emit an empty alarm request: {outs:?}"
    );
}

#[test]
fn restore_mid_sleep_resumes_and_fires_on_standalone_workload() {
    let mut live = Workload::<Sleeper>::default();
    let payload = serde_json::to_vec(&SleepCall::Until(50_000)).unwrap();
    let Stepped::Outputs(outs) = live.step_at(
        10,
        Input::Record {
            key: Some(b"a"),
            payload: &payload,
            publisher: None,
            appended: 1_000,
        },
    ) else {
        panic!("expected alarm output");
    };
    assert_eq!(
        outs,
        [Out::Request(Asked {
            kind: ALARM.to_owned(),
            body: 50_000u64.to_be_bytes().to_vec(),
        })]
    );

    let chunks = live.snapshot();
    let mut restored = Workload::<Sleeper>::restore(chunks.iter().map(Vec::as_slice)).unwrap();
    assert_eq!(restored.alarm_due(), Some(50_000));
    assert_eq!(restored.inspect(), live.inspect());

    let firing = Input::Response {
        input_offset: Some(10),
        index: 0,
        outcome: Outcome::Ok(50_123u64.to_be_bytes().to_vec()),
    };
    assert_eq!(
        live.step_at(11, firing.clone()),
        restored.step_at(11, firing)
    );
    assert_eq!(restored.alarm_due(), None);
    assert!(restored.inspect().contains("50123"));
}

#[test]
fn timers_without_step_offset_poison_clearly() {
    let mut workload = Workload::<Sleeper>::default();
    let payload = serde_json::to_vec(&SleepCall::Until(50_000)).unwrap();
    let Stepped::Poison(reason) = workload.step(Input::Record {
        key: Some(b"a"),
        payload: &payload,
        publisher: None,
        appended: 1_000,
    }) else {
        panic!("expected poison when step_offset is missing");
    };
    assert!(reason.contains("step_at"), "{reason}");
}

#[test]
fn sleep_that_changes_deadline_on_replay_poisons_the_workload() {
    use std::sync::atomic::{AtomicU64, Ordering};
    static COUNTER: AtomicU64 = AtomicU64::new(0);

    #[derive(Default, Serialize, Deserialize)]
    struct FlakySleep;

    impl Service for FlakySleep {
        type Call = ();
        type Answer = u64;

        async fn call(&mut self, ctx: &Ctx, _key: &str, (): ()) -> Result<u64, Refused> {
            let n = COUNTER.fetch_add(1, Ordering::Relaxed);
            Ok(ctx.sleep_until(10_000 + n).await)
        }
    }

    let mut workload = Workload::<FlakySleep>::default();
    let Stepped::Outputs(_) = workload.step_at(
        0,
        Input::Record {
            key: Some(b"x"),
            payload: b"null",
            publisher: None,
            appended: 0,
        },
    ) else {
        panic!("first run schedules alarm");
    };
    let Stepped::Poison(reason) = workload.step_at(
        1,
        Input::Response {
            input_offset: Some(0),
            index: 0,
            outcome: Outcome::Ok(20_000u64.to_be_bytes().to_vec()),
        },
    ) else {
        panic!("replay with different sleep deadline must poison");
    };
    assert!(
        reason.contains("asked for something else the second time"),
        "{reason}"
    );
}

// --- Workload-to-workload calls (#457) ---

#[derive(Default, Serialize, Deserialize)]
struct Caller {
    last: Option<u64>,
}

#[derive(Serialize, Deserialize)]
enum CallerCall {
    /// Calls `desk` workload's `Counter` for `target_key` with `Call`.
    AskCounter {
        target_key: String,
        inner: Call,
        by: u64,
    },
    /// Calls `desk` twice in sequence and returns the sum of both answers.
    AskTwice { k1: String, k2: String, by: u64 },
}

fn map_call_error(err: CallError) -> Refused {
    match err {
        CallError::Refused(r) => r,
        CallError::Expired => Refused::new(201, "expired"),
        CallError::Timeout => Refused::new(202, "timeout"),
        CallError::Unknown(detail) => Refused::unknown(detail),
        CallError::Backpressure => Refused::new(203, "backpressure"),
        CallError::Error { code, detail } => Refused::new(code, detail),
        CallError::Decode(detail) => Refused::new(204, detail),
    }
}

impl Service for Caller {
    type Call = CallerCall;
    type Answer = u64;

    async fn call(&mut self, ctx: &Ctx, _key: &str, call: CallerCall) -> Result<u64, Refused> {
        match call {
            CallerCall::AskCounter {
                target_key,
                inner,
                by,
            } => {
                let got: u64 = ctx
                    .call_workload(
                        "desk",
                        "counter:account/call@1",
                        Some(&target_key),
                        &inner,
                        by,
                    )
                    .await
                    .map_err(map_call_error)?;
                self.last = Some(got);
                Ok(got)
            }
            CallerCall::AskTwice { k1, k2, by } => {
                let a: u64 = ctx
                    .call_workload(
                        "desk",
                        "counter:account/call@1",
                        Some(&k1),
                        &Call::Add(2),
                        by,
                    )
                    .await
                    .map_err(map_call_error)?;
                let b: u64 = ctx
                    .call_workload(
                        "desk",
                        "counter:account/call@1",
                        Some(&k2),
                        &Call::Add(5),
                        by,
                    )
                    .await
                    .map_err(map_call_error)?;
                self.last = Some(a + b);
                Ok(a + b)
            }
        }
    }
}

#[test]
fn workload_to_workload_round_trip_between_two_harnesses() {
    let mut asker = Harness::<Caller>::new();
    let mut callee = Harness::<Counter>::new();
    let by = callee.now() + 60_000_000;

    // 1. Answered round-trip (two sequential calls in one handler, each getting
    //    its own unique deterministic call id).
    asker.start(
        "job-1",
        &CallerCall::AskTwice {
            k1: "alice".into(),
            k2: "alice".into(),
            by,
        },
    );
    let req1 = &asker.asked()[0];
    assert_eq!(req1.kind, "desk");
    let (head1, _) = calls::Call::decode(&req1.body).unwrap();
    callee.send_call_from_workload("caller", &req1.body);
    let raw1 = callee
        .take_raw_answer_to_workload("caller", &head1.id)
        .expect("callee answered first call");
    asker.answer(Outcome::Ok(raw1));

    // Second call goes out with a DIFFERENT deterministic id!
    let req2 = &asker.asked()[0];
    let (head2, _) = calls::Call::decode(&req2.body).unwrap();
    assert_ne!(head1.id, head2.id, "sequential calls must get distinct ids");
    callee.send_call_from_workload("caller", &req2.body);
    let raw2 = callee
        .take_raw_answer_to_workload("caller", &head2.id)
        .expect("callee answered second call");
    asker.answer(Outcome::Ok(raw2));
    // First added 2 (-> 2), second added 5 (-> 7); sum = 9.
    assert_eq!(asker.take_answer("job-1"), Some(Ok(9)));

    // 2. Callee Refused propagates cleanly as CallError::Refused.
    asker.start(
        "job-refuse",
        &CallerCall::AskCounter {
            target_key: "alice".into(),
            inner: Call::Fail,
            by,
        },
    );
    let req = &asker.asked()[0];
    let (head, _) = calls::Call::decode(&req.body).unwrap();
    callee.send_call_from_workload("caller", &req.body);
    let raw = callee
        .take_raw_answer_to_workload("caller", &head.id)
        .unwrap();
    asker.answer(Outcome::Ok(raw));
    assert_eq!(
        asker.take_answer("job-refuse"),
        Some(Err(Refused::new(7, "asked to fail")))
    );

    // 3. Callee Expired propagates as CallError::Expired.
    asker.start(
        "job-expired",
        &CallerCall::AskCounter {
            target_key: "alice".into(),
            inner: Call::Add(1),
            by: callee.now() - 10,
        },
    );
    let req = &asker.asked()[0];
    let (head, _) = calls::Call::decode(&req.body).unwrap();
    callee.send_call_from_workload("caller", &req.body);
    let raw = callee
        .take_raw_answer_to_workload("caller", &head.id)
        .unwrap();
    asker.answer(Outcome::Ok(raw));
    assert_eq!(
        asker.take_answer("job-expired"),
        Some(Err(Refused::new(201, "expired")))
    );

    // 4. Callee Answer::Unknown AND platform Outcome::Unknown both surface as
    //    CallError::Unknown (and map to Refused::unknown -> Answer::Unknown!).
    asker.ask(
        ANA,
        "u1",
        "job-unknown-callee",
        &CallerCall::AskCounter {
            target_key: "alice".into(),
            inner: Call::Unsure(1),
            by,
        },
    );
    let req = &asker.asked()[0];
    let (head, _) = calls::Call::decode(&req.body).unwrap();
    callee.send_call_from_workload("caller", &req.body);
    callee.answer(Outcome::Unknown);
    let raw = callee
        .take_raw_answer_to_workload("caller", &head.id)
        .unwrap();
    asker.answer(Outcome::Ok(raw));
    assert!(matches!(
        asker.answer_to(ANA, "u1"),
        Some((calls::Answer::Unknown { .. }, None))
    ));

    asker.ask(
        ANA,
        "u2",
        "job-unknown-platform",
        &CallerCall::AskCounter {
            target_key: "alice".into(),
            inner: Call::Add(1),
            by,
        },
    );
    asker.answer(Outcome::Unknown);
    assert!(matches!(
        asker.answer_to(ANA, "u2"),
        Some((calls::Answer::Unknown { .. }, None))
    ));
}

#[test]
fn out_of_order_workload_calls_and_all_call_error_outcomes() {
    let mut asker = Harness::<Caller>::new();
    let by = asker.now() + 60_000_000;

    // Two different keys both emit a workload call at output index 0 of their
    // respective steps.
    asker.start(
        "first",
        &CallerCall::AskCounter {
            target_key: "k1".into(),
            inner: Call::Add(10),
            by,
        },
    );
    asker.start(
        "second",
        &CallerCall::AskCounter {
            target_key: "k2".into(),
            inner: Call::Add(20),
            by,
        },
    );
    assert_eq!(asker.asked().len(), 2);

    // Answer the SECOND call BEFORE the FIRST call (out of order, just like
    // felixd's executor does for workload calls!).
    asker.answer_call(1, calls::Answer::Answered, Some(&20u64));
    assert_eq!(asker.take_answer("second"), Some(Ok(20)));
    assert_eq!(asker.take_answer("first"), None);

    asker.answer_call(0, calls::Answer::Answered, Some(&10u64));
    assert_eq!(asker.take_answer("first"), Some(Ok(10)));

    // Timeout, Backpressure, executor Error, and Decode error all map cleanly.
    for (key, outcome, expected_code) in [
        ("t", Outcome::Timeout, 202),
        ("bp", Outcome::Backpressure, 203),
        (
            "err",
            Outcome::Error {
                code: calls::copies::error::UNREADABLE_ANSWER,
                detail: "gone".into(),
            },
            calls::copies::error::UNREADABLE_ANSWER,
        ),
        (
            "dec",
            Outcome::Ok(calls::Answer::Answered.encode(b"\"not a u64\"")),
            204,
        ),
    ] {
        asker.start(
            key,
            &CallerCall::AskCounter {
                target_key: "k".into(),
                inner: Call::Add(1),
                by,
            },
        );
        asker.answer(outcome);
        let err = asker.take_answer(key).unwrap().unwrap_err();
        assert_eq!(err.code, expected_code, "key {key}: {err:?}");
    }
}

// --- State version migration & eager restore validation (#498) ---

/// Version 2 of `Counter`, adding a label and migrating version 1's state.
#[derive(Default, Serialize, Deserialize)]
struct CounterV2 {
    count: u64,
    label: String,
}

impl Service for CounterV2 {
    const STATE_VERSION: u8 = 2;

    type Call = Call;
    type Answer = u64;

    fn migrate(version: u8, bytes: &[u8]) -> Option<Self> {
        match version {
            1 => {
                let old: Counter = postcard::from_bytes(bytes).ok()?;
                Some(CounterV2 {
                    count: old.count,
                    label: "migrated".to_owned(),
                })
            }
            _ => None,
        }
    }

    async fn call(&mut self, ctx: &Ctx, _key: &str, call: Call) -> Result<u64, Refused> {
        match call {
            Call::Add(n) => self.count += n,
            Call::Fail => return Err(Refused::new(7, "asked to fail")),
            Call::Timed(n) => {
                self.count += n;
                ctx.now().await.map_err(|_| Refused::new(8, "no time"))?;
                // Behavior after the wait point can change safely on upgrade.
                self.count += 100;
            }
            Call::Unsure(n) => {
                self.count += n;
                ctx.now()
                    .await
                    .map_err(|_| Refused::unknown("the clock's answer was lost"))?;
            }
        }
        Ok(self.count)
    }
}

/// Version 2 without a migration hook refuses version 1's snapshot.
#[derive(Default, Serialize, Deserialize)]
struct CounterV2NoMigrate {
    count: u64,
    label: String,
}

impl Service for CounterV2NoMigrate {
    const STATE_VERSION: u8 = 2;

    type Call = Call;
    type Answer = u64;

    async fn call(&mut self, _ctx: &Ctx, _key: &str, call: Call) -> Result<u64, Refused> {
        match call {
            Call::Add(n) => {
                self.count += n;
                Ok(self.count)
            }
            _ => Err(Refused::new(1, "unsupported")),
        }
    }
}

#[test]
fn state_version_migration_upgrades_v1_to_v2_and_rejects_unknown_or_future_versions() {
    let mut v1 = Workload::<Counter>::default();
    let record = |key: &'static [u8], payload: &'static [u8]| Input::Record {
        key: Some(key),
        payload,
        publisher: None,
        appended: 0,
    };
    assert!(matches!(
        v1.step(record(b"a", br#"{"Add":7}"#)),
        Stepped::Outputs(_)
    ));
    assert!(matches!(
        v1.step(record(b"b", br#"{"Add":3}"#)),
        Stepped::Outputs(_)
    ));
    let v1_chunks = v1.snapshot();

    // A version 2 service without a migration refuses version 1 state on restore.
    assert!(matches!(
        Workload::<CounterV2NoMigrate>::restore(v1_chunks.iter().map(Vec::as_slice)),
        Err(RestoreError::Thing(k)) if k == "a" || k == "b"
    ));

    // A version 2 service with a v1 migration restores cleanly and migrates on inspect/call.
    let mut v2 = Workload::<CounterV2>::restore(v1_chunks.iter().map(Vec::as_slice)).unwrap();
    assert_eq!(
        v2.inspect(),
        r#"{"a":{"state":{"count":7,"label":"migrated"}},"b":{"state":{"count":3,"label":"migrated"}}}"#
    );
    let Stepped::Outputs(outs) = v2.step(record(b"a", br#"{"Add":5}"#)) else {
        panic!("expected answer")
    };
    assert_eq!(
        outs,
        [Out::Answer {
            name: "out".to_owned(),
            key: b"a".to_vec(),
            payload: br#"{"ok":12}"#.to_vec()
        }]
    );

    // Once written at version 2, an older version 1 service refuses the future state version.
    let v2_chunks = v2.snapshot();
    assert_eq!(
        Workload::<Counter>::restore(v2_chunks.iter().map(Vec::as_slice)).err(),
        Some(RestoreError::Thing("a".to_owned()))
    );
    // Restoring v2 into v2 succeeds, with "a" at v2 and untouched "b" still migrating from v1.
    let v2_again = Workload::<CounterV2>::restore(v2_chunks.iter().map(Vec::as_slice)).unwrap();
    assert_eq!(
        v2_again.inspect(),
        r#"{"a":{"state":{"count":12,"label":"migrated"}},"b":{"state":{"count":3,"label":"migrated"}}}"#
    );
}

/// An upgraded service that asks for a different effect before the wait point.
#[derive(Default, Serialize, Deserialize)]
struct CounterChangedRequest {
    count: u64,
}

impl Service for CounterChangedRequest {
    type Call = Call;
    type Answer = u64;

    async fn call(&mut self, ctx: &Ctx, _key: &str, call: Call) -> Result<u64, Refused> {
        match call {
            Call::Timed(n) => {
                self.count += n;
                ctx.ask("test:other/op@1", b"changed".to_vec()).await;
            }
            Call::Add(n) => self.count += n,
            _ => return Err(Refused::new(1, "no")),
        }
        Ok(self.count)
    }
}

/// An upgraded service that no longer awaits the pending request.
#[derive(Default, Serialize, Deserialize)]
struct CounterDroppedWait {
    count: u64,
}

impl Service for CounterDroppedWait {
    type Call = Call;
    type Answer = u64;

    async fn call(&mut self, _ctx: &Ctx, _key: &str, call: Call) -> Result<u64, Refused> {
        match call {
            Call::Timed(n) | Call::Add(n) => {
                self.count += n;
                Ok(self.count)
            }
            _ => Err(Refused::new(1, "no")),
        }
    }
}

/// An upgraded service that sends an extra request before pausing.
#[derive(Default, Serialize, Deserialize)]
struct CounterExtraRequest {
    count: u64,
}

impl Service for CounterExtraRequest {
    type Call = Call;
    type Answer = u64;

    async fn call(&mut self, ctx: &Ctx, _key: &str, call: Call) -> Result<u64, Refused> {
        match call {
            Call::Timed(n) => {
                self.count += n;
                let first = ctx.ask(NOW, Vec::new());
                let second = ctx.ask("test:extra/op@1", Vec::new());
                first.await;
                second.await;
                Ok(self.count)
            }
            Call::Add(n) => {
                self.count += n;
                Ok(self.count)
            }
            _ => Err(Refused::new(1, "no")),
        }
    }
}

#[test]
fn restore_eagerly_validates_in_flight_calls_against_the_new_service() {
    let mut v1 = Workload::<Counter>::default();
    let record = |key: &'static [u8], payload: &'static [u8]| Input::Record {
        key: Some(key),
        payload,
        publisher: None,
        appended: 0,
    };
    assert!(matches!(
        v1.step(record(b"alice", br#"{"Add":5}"#)),
        Stepped::Outputs(_)
    ));
    assert!(matches!(
        v1.step(record(b"alice", br#"{"Timed":2}"#)),
        Stepped::Outputs(_)
    ));
    let chunks = v1.snapshot();

    // Changing the awaited request fails restore immediately, naming the key.
    let err = Workload::<CounterChangedRequest>::restore(chunks.iter().map(Vec::as_slice))
        .err()
        .expect("incompatible request should fail restore");
    assert!(
        matches!(
            &err,
            RestoreError::InFlight { key, reason }
                if key == "alice" && reason.contains("asked for something else")
        ),
        "{err:?}"
    );

    // Dropping the awaited request so the call finishes early fails restore immediately.
    let err = Workload::<CounterDroppedWait>::restore(chunks.iter().map(Vec::as_slice))
        .err()
        .expect("dropped wait should fail restore");
    assert!(
        matches!(&err, RestoreError::InFlight { key, .. } if key == "alice"),
        "{err:?}"
    );

    // Issuing an extra request before the wait point fails restore immediately.
    let err = Workload::<CounterExtraRequest>::restore(chunks.iter().map(Vec::as_slice))
        .err()
        .expect("extra request should fail restore");
    assert!(
        matches!(
            &err,
            RestoreError::InFlight { key, reason }
                if key == "alice" && reason.contains("same wait point")
        ),
        "{err:?}"
    );

    // Changing only code AFTER the pending wait point (plus migrating v1->v2 state)
    // succeeds on restore and completes cleanly when the answer arrives.
    let mut v2 = Workload::<CounterV2>::restore(chunks.iter().map(Vec::as_slice)).unwrap();
    let Stepped::Outputs(outs) = v2.step(Input::Response {
        input_offset: None,
        index: 0,
        outcome: now_is(99),
    }) else {
        panic!("expected answer")
    };
    assert_eq!(
        outs,
        [Out::Answer {
            name: "out".to_owned(),
            key: b"alice".to_vec(),
            // 5 (v1) + 2 (Timed) + 100 (v2 post-wait logic) = 107
            payload: br#"{"ok":107}"#.to_vec()
        }]
    );
}

#[test]
fn sharding_is_deterministic_and_rejects_misrouted_keys() {
    let s1 = shard_for_key("alice", DEFAULT_SHARDS);
    assert_eq!(s1, shard_for_key("alice", DEFAULT_SHARDS));
    assert!(s1 < DEFAULT_SHARDS);
    assert_eq!(
        shard_workload_id("customers", "alice", DEFAULT_SHARDS),
        format!("customers-{s1}")
    );

    // Settings parsing: omitted, shard-only (defaults to 16), explicit, and invalid.
    assert_eq!(ShardConfig::from_settings([]).unwrap(), None);
    assert_eq!(
        ShardConfig::from_settings([("shard", "3")]).unwrap(),
        Some(ShardConfig {
            shard: 3,
            total: DEFAULT_SHARDS
        })
    );
    assert_eq!(
        ShardConfig::from_settings([("shard", "1"), ("shards", "4"), ("extra", "ignored")])
            .unwrap(),
        Some(ShardConfig { shard: 1, total: 4 })
    );
    assert!(ShardConfig::from_settings([("shards", "4")]).is_err());
    assert!(ShardConfig::from_settings([("shard", "4"), ("shards", "4")]).is_err());
    assert!(ShardConfig::from_settings([("shard", "0"), ("shards", "0")]).is_err());
    assert!(ShardConfig::from_settings([("shard", "abc")]).is_err());

    let cfg = ShardConfig::new(0, 4).unwrap();
    let mine = (0..100)
        .map(|i| format!("cust-{i}"))
        .find(|k| cfg.owns(k))
        .expect("a key in shard 0");
    let other = (0..100)
        .map(|i| format!("cust-{i}"))
        .find(|k| !cfg.owns(k))
        .expect("a key in another shard");

    // Plain record calls and headed #457 calls both enforce shard ownership
    // across snapshot/restore cycles in the harness.
    let mut h = Harness::<Counter>::with_shard(cfg);
    assert_eq!(h.call(&mine, &Call::Add(5)), Ok(5));
    let refused = h
        .call(&other, &Call::Add(1))
        .expect_err("misrouted key is rejected");
    assert_eq!(refused.code, code::WRONG_SHARD);
    assert!(refused.detail.contains(&other), "{refused:?}");

    h.ask("p:client", "c-ok", &mine, &Call::Add(3));
    assert_eq!(
        h.answer_to("p:client", "c-ok"),
        Some((calls::Answer::Answered, Some(8)))
    );
    h.ask("p:client", "c-bad", &other, &Call::Add(1));
    let (answer, body) = h
        .answer_to("p:client", "c-bad")
        .expect("misrouted headed call gets a refusal answer");
    assert!(body.is_none());
    assert!(
        matches!(
            answer,
            calls::Answer::Refused {
                code: code::WRONG_SHARD,
                ..
            }
        ),
        "{answer:?}"
    );
    // Only the owned key was stored; the misrouted call recorded neither state nor call id.
    assert_eq!(h.workload().len(), 1);
    assert_eq!(h.workload().ids_kept(), 1);
}

#[derive(Default, Serialize, Deserialize)]
struct CustomerExample {
    processed: u64,
    last_receipt: String,
    last_woke_at: u64,
}

#[derive(Serialize, Deserialize)]
enum CustomerCall {
    Process { item: String, delay_ms: u64 },
    Status,
}

#[derive(Debug, PartialEq, Eq, Serialize, Deserialize)]
struct CustomerReceipt {
    count: u64,
    result: String,
    woke_at: u64,
}

impl Service for CustomerExample {
    type Call = CustomerCall;
    type Answer = CustomerReceipt;

    async fn call(
        &mut self,
        ctx: &Ctx,
        key: &str,
        call: CustomerCall,
    ) -> Result<CustomerReceipt, Refused> {
        match call {
            CustomerCall::Status => Ok(CustomerReceipt {
                count: self.processed,
                result: self.last_receipt.clone(),
                woke_at: self.last_woke_at,
            }),
            CustomerCall::Process { item, delay_ms } => {
                let result = match ctx.ask("slow", format!("{key}:{item}").into_bytes()).await {
                    Outcome::Ok(bytes) => String::from_utf8(bytes)
                        .map_err(|_| Refused::new(1, "non-utf8 response"))?,
                    Outcome::Unknown => return Err(Refused::unknown("slow service unknown")),
                    other => {
                        return Err(Refused::new(1, format!("slow service failed: {other:?}")));
                    }
                };
                let woke_at = ctx
                    .sleep(delay_ms.saturating_mul(1_000))
                    .await
                    .map_err(|_| Refused::new(2, "clock unavailable"))?;
                self.processed += 1;
                self.last_receipt = result.clone();
                self.last_woke_at = woke_at;
                Ok(CustomerReceipt {
                    count: self.processed,
                    result,
                    woke_at,
                })
            }
        }
    }
}

/// Issue #458 "Done when" #1: one instance per customer asks a slow service,
/// sleeps durably via `#456` alarm, and answers under the harness (verified
/// across snapshot/restore at every step).
#[test]
fn customer_asks_slow_service_sleeps_and_answers_under_harness() {
    let mut h = Harness::<CustomerExample>::new();
    let t0 = h.now();
    assert!(
        h.start(
            "alice",
            &CustomerCall::Process {
                item: "order-1".to_owned(),
                delay_ms: 5_000,
            }
        )
        .is_none()
    );
    // Step 1: waiting on the slow service.
    assert_eq!(
        h.asked(),
        [Asked {
            kind: "slow".to_owned(),
            body: b"alice:order-1".to_vec(),
        }]
    );
    assert_eq!(h.alarm(), None);

    // Step 2: slow service responds; handler now asks for `now` before sleeping.
    h.answer(Outcome::Ok(b"done:alice:order-1".to_vec()));
    assert_eq!(
        h.asked(),
        [Asked {
            kind: NOW.to_owned(),
            body: Vec::new(),
        }]
    );

    // Step 3: clock answers; handler arms a 5s durable timer.
    h.answer(now_is(t0));
    assert!(h.asked().is_empty());
    assert_eq!(h.alarm(), Some(t0 + 5_000_000));
    assert!(h.take_answer("alice").is_none());

    // Another customer's status call succeeds concurrently without disturbing alice.
    assert_eq!(
        h.call("bob", &CustomerCall::Status),
        Ok(CustomerReceipt {
            count: 0,
            result: String::new(),
            woke_at: 0,
        })
    );

    // Step 4: alarm fires; alice finishes and persists her receipt.
    h.fire_alarm(t0 + 5_000_000);
    assert_eq!(h.alarm(), None);
    assert_eq!(
        h.take_answer("alice"),
        Some(Ok(CustomerReceipt {
            count: 1,
            result: "done:alice:order-1".to_owned(),
            woke_at: t0 + 5_000_000,
        }))
    );
    assert_eq!(
        h.call("alice", &CustomerCall::Status),
        Ok(CustomerReceipt {
            count: 1,
            result: "done:alice:order-1".to_owned(),
            woke_at: t0 + 5_000_000,
        })
    );
}

#[derive(Default, Serialize, Deserialize)]
struct WhoAmI {
    seen: u64,
}

#[derive(Serialize, Deserialize)]
struct WhoCall {
    wait: bool,
}

#[derive(Debug, PartialEq, Eq, Serialize, Deserialize)]
struct WhoAnswer {
    effective: String,
    caller: String,
    on_behalf: Option<String>,
    groups: Vec<String>,
    method: Option<String>,
    seen: u64,
}

impl Service for WhoAmI {
    type Call = WhoCall;
    type Answer = WhoAnswer;

    async fn call(&mut self, ctx: &Ctx, _key: &str, call: WhoCall) -> Result<WhoAnswer, Refused> {
        if call.wait {
            let _ = ctx.now().await;
        }
        self.seen += 1;
        Ok(WhoAnswer {
            effective: ctx.effective_caller().to_owned(),
            caller: ctx.caller().to_owned(),
            on_behalf: ctx.on_behalf().map(str::to_owned),
            groups: ctx.as_groups().to_vec(),
            method: ctx.web().map(|w| w.method.clone()),
            seen: self.seen,
        })
    }
}

#[test]
fn trusted_gateway_fields_are_verified_and_survive_inflight_restore() {
    let gateways = TrustedGateways::from_settings([(GATEWAYS_SETTING, "p:web-gw")]).unwrap();
    let mut h = Harness::<WhoAmI>::new().with_gateways(gateways);
    let by = h.now() + 60_000_000;
    let body = serde_json::to_vec(&WhoCall { wait: true }).unwrap();

    // 1. Trusted gateway supplying `as`, `as_groups`, `web` succeeds and
    //    CallerInfo survives an in-flight effect + snapshot/restore.
    let gw_call = calls::Call {
        call: calls::VERSION,
        id: "gw-1".into(),
        what: "test:who/me@1".into(),
        key: Some("k1".into()),
        by,
        on_behalf: Some("p:okta|ana".into()),
        as_groups: Some(vec!["finance".into(), "ops".into()]),
        web: Some(Web {
            method: "POST".into(),
            path: "/orders".into(),
            query: None,
            headers: Vec::new(),
        }),
    };
    h.ask_with("p:web-gw", &gw_call, &body);
    assert_eq!(h.asked().len(), 1);
    h.answer(now_is(100));
    assert_eq!(
        h.answer_to("p:web-gw", "gw-1"),
        Some((
            calls::Answer::Answered,
            Some(WhoAnswer {
                effective: "p:okta|ana".into(),
                caller: calls::publisher_caller("p:web-gw"),
                on_behalf: Some("p:okta|ana".into()),
                groups: vec!["finance".into(), "ops".into()],
                method: Some("POST".into()),
                seen: 1,
            })
        ))
    );

    // 2. Untrusted publisher spoofing `as` is refused with UNTRUSTED_GATEWAY
    //    and leaves no kept id or state change.
    let spoof = calls::Call {
        id: "spoof-1".into(),
        ..gw_call.clone()
    };
    let ids_before = h.workload().ids_kept();
    h.ask_with("p:mallory", &spoof, &body);
    assert!(h.asked().is_empty());
    assert_eq!(h.workload().ids_kept(), ids_before);
    assert!(matches!(
        h.answer_to("p:mallory", "spoof-1"),
        Some((
            calls::Answer::Refused {
                code: calls::refused::UNTRUSTED_GATEWAY,
                ..
            },
            None
        ))
    ));

    // 3. Workload-to-workload call setting gateway fields is also refused.
    let wl_spoof = calls::Call {
        id: "wl-spoof".into(),
        ..gw_call.clone()
    };
    h.ask_from_workload("asker", &wl_spoof, &body);
    assert!(matches!(
        h.answer_to_workload("asker", "wl-spoof"),
        Some((
            calls::Answer::Refused {
                code: calls::refused::UNTRUSTED_GATEWAY,
                ..
            },
            None
        ))
    ));

    // 4. Plain call without gateway fields from `p:mallory` still works.
    let plain = calls::Call {
        call: calls::VERSION,
        id: "plain-1".into(),
        what: "test:who/me@1".into(),
        key: Some("k1".into()),
        by,
        on_behalf: None,
        as_groups: None,
        web: None,
    };
    let fast_body = serde_json::to_vec(&WhoCall { wait: false }).unwrap();
    h.ask_with("p:mallory", &plain, &fast_body);
    assert_eq!(
        h.answer_to("p:mallory", "plain-1"),
        Some((
            calls::Answer::Answered,
            Some(WhoAnswer {
                effective: calls::publisher_caller("p:mallory"),
                caller: calls::publisher_caller("p:mallory"),
                on_behalf: None,
                groups: Vec::new(),
                method: None,
                seen: 2,
            })
        ))
    );
}
