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
            index: 3,
            outcome: now_is(1)
        }),
        Stepped::Poison(_)
    ));
    let mut workload = Workload::<Counter>::default();
    assert!(matches!(
        workload.step(Input::Response {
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
