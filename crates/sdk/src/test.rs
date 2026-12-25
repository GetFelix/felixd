//! A service in an ordinary `cargo test`, with no Felix and no Wasm (#458).
//!
//! After every step the harness takes a snapshot, restores it into a new
//! instance, and runs the next step on both: it fails if their answers, their
//! states or their snapshots differ. So state that a snapshot loses, or that
//! is not deterministic, such as a `HashMap`'s order, fails the author's own
//! tests rather than a takeover in production.

use serde::Serialize;
use serde::de::DeserializeOwned;

use crate::{Refused, Service, Stepped, Workload};

/// Runs a service of `S` as felixd would, restoring every step into a new
/// instance and comparing.
pub struct Harness<S: Service> {
    live: Workload<S>,
    /// Restored from the snapshot after the last step.
    twin: Workload<S>,
    steps: u64,
}

impl<S: Service> Default for Harness<S> {
    fn default() -> Harness<S> {
        Harness {
            live: Workload::default(),
            twin: Workload::default(),
            steps: 0,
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

    /// Calls the thing with `key`, and returns its answer or why it refused.
    pub fn call(&mut self, key: &str, call: &S::Call) -> Result<S::Answer, Refused> {
        let payload = serde_json::to_vec(call).expect("a call encodes as JSON");
        match self.send(Some(key.as_bytes()), &payload) {
            Stepped::Answer { payload, .. } => {
                Ok(serde_json::from_slice(&payload).expect("an answer reads as JSON"))
            }
            Stepped::Rejected(refused) => Err(refused),
            Stepped::Poison(reason) => panic!("step {}: poison: {reason}", self.steps),
        }
    }

    /// Steps an input record with `key` and `payload` as they come, as a
    /// test of what the service does with a record that is not a call.
    pub fn send(&mut self, key: Option<&[u8]>, payload: &[u8]) -> Stepped {
        self.steps += 1;
        let live = self.live.step(key, payload);
        let twin = self.twin.step(key, payload);
        assert_eq!(
            live, twin,
            "step {}: the instance restored from the last snapshot answers otherwise",
            self.steps
        );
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
