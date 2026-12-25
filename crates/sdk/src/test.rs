//! A service in an ordinary `cargo test`, with no Felix and no Wasm (#458).
//!
//! A test sends calls and answers the requests they make, by hand
//! ([`Harness::answer`]) or with a function ([`Harness::answer_with`]).
//! After every step the harness takes a snapshot, restores it into a new
//! instance, and runs the next step on both: it fails if their outputs,
//! their states or their snapshots differ. So state that a snapshot loses, a
//! call that asks for something else when it runs again, or state that is
//! not deterministic, such as a `HashMap`'s order, fails the author's own
//! tests rather than a takeover in production.

use std::collections::VecDeque;

use serde::Serialize;
use serde::de::DeserializeOwned;

use crate::{Asked, Input, Out, Outcome, Refused, Service, Stepped, Workload};

type Answering = Box<dyn FnMut(&Asked) -> Outcome>;

/// Runs a service of `S` as felixd would, restoring every step into a new
/// instance and comparing.
pub struct Harness<S: Service> {
    live: Workload<S>,
    /// Restored from the snapshot after the last step.
    twin: Workload<S>,
    steps: u64,
    /// The requests that went out and have no answer yet, with their place
    /// among their step's outputs, oldest first.
    asked: VecDeque<(u32, Asked)>,
    /// The answers that went out and no test has taken yet.
    answers: Vec<(String, Vec<u8>)>,
    answering: Option<Answering>,
}

impl<S: Service> Default for Harness<S> {
    fn default() -> Harness<S> {
        Harness {
            live: Workload::default(),
            twin: Workload::default(),
            steps: 0,
            asked: VecDeque::new(),
            answers: Vec::new(),
            answering: None,
        }
    }
}

impl<S: Service> Harness<S>
where
    S::Call: Serialize,
    S::Answer: DeserializeOwned,
{
    pub fn new() -> Harness<S> {
        Harness::default()
    }

    /// Answers every request as it goes out, with what `answer` gives it.
    pub fn answer_with(&mut self, answer: impl FnMut(&Asked) -> Outcome + 'static) {
        self.answering = Some(Box::new(answer));
    }

    /// Calls the thing with `key`, answers the requests it makes with the
    /// function [`Harness::answer_with`] set, and returns its answer or why
    /// it refused. A call that waits for a request no function answers
    /// fails the test: answer it with [`Harness::answer`] after
    /// [`Harness::start`] instead.
    pub fn call(&mut self, key: &str, call: &S::Call) -> Result<S::Answer, Refused> {
        if let Some(rejected) = self.start(key, call) {
            return Err(rejected);
        }
        loop {
            if let Some(answer) = self.take_answer(key) {
                return answer;
            }
            let Some(answering) = self.answering.as_mut() else {
                panic!(
                    "the call to {key} waits for {} requests and nothing answers them",
                    self.asked.len()
                );
            };
            let Some((_, asked)) = self.asked.front() else {
                panic!("the call to {key} has no answer and waits for nothing");
            };
            let outcome = answering(asked);
            self.answer(outcome);
        }
    }

    /// Sends a call to the thing with `key` and returns at once, with the
    /// refusal if the record was rejected.
    pub fn start(&mut self, key: &str, call: &S::Call) -> Option<Refused> {
        let payload = serde_json::to_vec(call).expect("a call encodes as JSON");
        match self.send(Input::Record {
            key: Some(key.as_bytes()),
            payload: &payload,
        }) {
            Stepped::Rejected(refused) => Some(refused),
            _ => None,
        }
    }

    /// The requests that went out and have no answer yet, oldest first.
    pub fn asked(&self) -> Vec<Asked> {
        self.asked.iter().map(|(_, asked)| asked.clone()).collect()
    }

    /// Answers the oldest request that has no answer, as the executor does.
    pub fn answer(&mut self, outcome: Outcome) -> Stepped {
        let (index, _) = self
            .asked
            .pop_front()
            .expect("a request is waiting for an answer");
        self.send(Input::Response { index, outcome })
    }

    /// The answer the thing with `key` gave since it was last taken, if it
    /// has given one.
    pub fn take_answer(&mut self, key: &str) -> Option<Result<S::Answer, Refused>> {
        let at = self.answers.iter().position(|(k, _)| k == key)?;
        let (_, payload) = self.answers.remove(at);
        let value: serde_json::Value =
            serde_json::from_slice(&payload).expect("an answer reads as JSON");
        Some(match (value.get("ok"), value.get("refused")) {
            (Some(ok), _) => Ok(serde_json::from_value(ok.clone()).expect("an answer reads")),
            (_, Some(refused)) => {
                Err(serde_json::from_value(refused.clone()).expect("a refusal reads"))
            }
            _ => panic!("an answer is ok or refused: {value}"),
        })
    }

    /// Steps `input` on the live instance and on the one restored after the
    /// last step, and compares.
    pub fn send(&mut self, input: Input<'_>) -> Stepped {
        self.steps += 1;
        let live = self.live.step(input.clone());
        let twin = self.twin.step(input);
        assert_eq!(
            live, twin,
            "step {}: the instance restored from the last snapshot steps otherwise",
            self.steps
        );
        if let Stepped::Poison(reason) = &live {
            panic!("step {}: poison: {reason}", self.steps);
        }
        let snapshot = self.live.snapshot();
        assert_eq!(
            snapshot,
            self.twin.snapshot(),
            "step {}: the restored instance's snapshot differs: is the state deterministic?",
            self.steps
        );
        let restored = Workload::<S>::restore(snapshot.iter().map(Vec::as_slice))
            .unwrap_or_else(|e| panic!("step {}: the snapshot does not restore: {e}", self.steps));
        assert_eq!(
            restored.inspect(),
            self.live.inspect(),
            "step {}: the snapshot does not hold the whole state",
            self.steps
        );
        self.twin = restored;
        if let Stepped::Outputs(outs) = &live {
            for (index, out) in outs.iter().enumerate() {
                match out {
                    Out::Request(asked) => self.asked.push_back((index as u32, asked.clone())),
                    Out::Answer { key, payload } => self
                        .answers
                        .push((String::from_utf8_lossy(key).into_owned(), payload.clone())),
                }
            }
        }
        live
    }

    /// The things as JSON, by key.
    pub fn inspect(&self) -> String {
        self.live.inspect()
    }

    /// The live instance, to look at its snapshot.
    pub fn workload(&mut self) -> &mut Workload<S> {
        &mut self.live
    }
}
