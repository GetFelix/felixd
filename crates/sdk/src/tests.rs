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
}

impl Service for Counter {
    type Call = Call;
    type Answer = u64;

    fn call(&mut self, _key: &str, call: Call) -> Result<u64, Refused> {
        match call {
            Call::Add(n) => self.count += n,
            Call::Fail => {
                self.count += 1_000;
                return Err(Refused::new(7, "asked to fail"));
            }
        }
        Ok(self.count)
    }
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
    assert_eq!(test.inspect(), r#"{"a":{"count":3},"b":{"count":5}}"#);
}

#[test]
fn a_record_with_no_thing_or_no_call_is_rejected() {
    let mut test = Harness::<Counter>::new();
    let Stepped::Rejected(refused) = test.send(None, br#"{"Add":1}"#) else {
        panic!("no thing named")
    };
    assert_eq!(refused.code, code::NOT_A_CALL);
    let Stepped::Rejected(refused) = test.send(Some(&[0xff]), br#"{"Add":1}"#) else {
        panic!("a key that is not UTF-8")
    };
    assert_eq!(refused.code, code::NO_KEY);
    let Stepped::Rejected(refused) = test.send(Some(b"a"), b"{") else {
        panic!("no call")
    };
    assert_eq!(refused.code, code::NOT_A_CALL);
    assert!(matches!(
        test.send(Some(b"a"), br#"{"Add":1}"#),
        Stepped::Answer { key, payload } if key == b"a" && payload == b"1"
    ));
    // A record with no key names its thing in the payload.
    assert!(matches!(
        test.send(None, br#"{"to":"a","call":{"Add":4}}"#),
        Stepped::Answer { key, payload } if key == b"a" && payload == b"5"
    ));
}

#[test]
fn a_snapshot_restores_every_thing() {
    let mut live = Workload::<Counter>::default();
    for n in 0..300 {
        live.step(Some(format!("k{n}").as_bytes()), br#"{"Add":3}"#);
    }
    let chunks = live.snapshot();
    let restored = Workload::<Counter>::restore(chunks.iter().map(Vec::as_slice)).unwrap();
    assert_eq!(restored.len(), 300);
    assert_eq!(restored.inspect(), live.inspect());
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

    fn call(&mut self, _key: &str, word: String) -> Result<usize, Refused> {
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

    fn call(&mut self, _key: &str, word: String) -> Result<usize, Refused> {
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

    fn call(&mut self, _key: &str, value: serde_json::Value) -> Result<(), Refused> {
        self.value = Some(value);
        Ok(())
    }
}

#[test]
fn a_state_that_does_not_read_back_poisons_the_next_call() {
    let mut workload = Workload::<Loose>::default();
    assert!(matches!(
        workload.step(Some(b"x"), b"1"),
        Stepped::Answer { .. }
    ));
    assert!(matches!(
        workload.step(Some(b"x"), b"2"),
        Stepped::Poison(_)
    ));
    let chunks = workload.snapshot();
    assert!(matches!(
        Workload::<Loose>::restore(chunks.iter().map(Vec::as_slice)),
        Err(RestoreError::Thing(_))
    ));
}
