use std::sync::Mutex as StdMutex;

use felix_client::ConditionalWrite;
use serde_json::json;

use super::*;
use crate::claim::held_for_tests;

const VM: &str = "vm-qemu.vm.a";

/// A stream in memory.
#[derive(Default)]
struct Stream(StdMutex<Vec<Vec<u8>>>, StdMutex<Option<u64>>);

impl Stream {
    /// Makes the next append at `offset` fail, once.
    fn fail_at(&self, offset: usize) {
        *self.1.lock().unwrap() = Some(offset as u64);
    }
}

impl Log for Arc<Stream> {
    async fn tail(&self) -> Result<u64> {
        Ok(self.0.lock().unwrap().len() as u64)
    }

    async fn read(&self, from: u64, end: u64) -> Result<Vec<(u64, Vec<u8>)>> {
        let records = self.0.lock().unwrap();
        Ok((from..end.min(records.len() as u64))
            .map(|at| (at, records[at as usize].clone()))
            .collect())
    }

    async fn append_if(&self, payload: Vec<u8>, expected: u64) -> Result<ConditionalWrite> {
        let mut records = self.0.lock().unwrap();
        let tail = records.len() as u64;
        if tail != expected {
            return Ok(ConditionalWrite::Refused { tail });
        }
        let mut fail = self.1.lock().unwrap();
        if *fail == Some(tail) {
            *fail = None;
            anyhow::bail!("Felix is out of reach");
        }
        records.push(payload);
        Ok(ConditionalWrite::Written { offset: tail })
    }
}

#[derive(Default)]
struct Cell(StdMutex<Option<(Vec<u8>, u64)>>);

impl Entry for Arc<Cell> {
    fn key(&self) -> &str {
        VM
    }

    async fn get(&self) -> Result<Option<(Vec<u8>, u64)>> {
        Ok(self.0.lock().unwrap().clone())
    }

    async fn put_if(&self, value: Vec<u8>, read: Option<u64>) -> Result<bool> {
        let mut cell = self.0.lock().unwrap();
        if cell.as_ref().map(|(_, v)| *v) != read {
            return Ok(false);
        }
        let next = read.unwrap_or(0) + 1;
        *cell = Some((value, next));
        Ok(true)
    }
}

impl Cell {
    fn observed(&self) -> Option<observed::Observed> {
        self.0
            .lock()
            .unwrap()
            .as_ref()
            .map(|(b, _)| observed::Observed::decode(b).unwrap())
    }
}

#[derive(Default)]
struct Sink;

impl Events for Sink {
    async fn publish(&self, _: &str, _: Vec<u8>) -> Result<u64> {
        Ok(0)
    }
}

/// A plugin whose resource is on once a `start` was done, and which starts
/// it whenever the desired entry is set and it is off.
#[derive(Default)]
struct Toy {
    on: StdMutex<bool>,
    /// What `act` answers; `Done` by default.
    verdict: StdMutex<Option<Verdict>>,
    acted: StdMutex<Vec<(String, u64, u64, String)>>,
    probed: StdMutex<Vec<String>>,
    /// What `probe` finds.
    happened: StdMutex<bool>,
    /// Answers `Settled` when it is on, and a wait otherwise.
    settled: StdMutex<bool>,
    /// Probes that fail before one answers, as when the target is out of
    /// reach for a while.
    unreachable: StdMutex<u32>,
    /// Whether `act` fails without an answer.
    act_fails: StdMutex<bool>,
}

impl Plugin for Toy {
    type Seen = bool;

    async fn see(&self, _: &str) -> Result<bool> {
        Ok(*self.on.lock().unwrap())
    }

    fn status(&self, seen: &bool) -> serde_json::Value {
        json!({"on": seen})
    }

    fn next(
        &self,
        _: &str,
        desired: Option<&Desired>,
        seen: &bool,
        claim: &State,
        _: u64,
        placed: bool,
    ) -> Next {
        if !placed {
            return match seen {
                true => Next::Step("stop".to_owned()),
                false => Next::Release,
            };
        }
        if *claim != State::Held {
            return Next::Wait;
        }
        match desired {
            Some(Desired::Deleted { .. }) if *seen => Next::Step("stop".to_owned()),
            // That nothing is taken below `acted_on` is left to the loop.
            Some(Desired::Set { .. }) if !seen => Next::Step("start".to_owned()),
            Some(Desired::Set { .. }) if *self.settled.lock().unwrap() => Next::Settled,
            Some(Desired::Set { .. }) => Next::WaitFor(Duration::from_secs(30)),
            _ => Next::Wait,
        }
    }

    fn destructive(&self, step: &str) -> bool {
        step == "stop"
    }

    async fn act(
        &self,
        resource: &str,
        step: &str,
        desired: Option<&Desired>,
        version: u64,
        epoch: u64,
        key: &ActionKey,
    ) -> Result<Verdict> {
        if let Some(Desired::Set { version: given, .. }) = desired {
            assert_eq!(*given, version, "the step acts on the entry next saw");
        }
        self.acted
            .lock()
            .unwrap()
            .push((step.to_owned(), version, epoch, key.to_string()));
        let verdict = self.verdict.lock().unwrap().unwrap_or(Verdict::Done);
        if verdict == Verdict::Done {
            *self.on.lock().unwrap() = step == "start";
        }
        assert_eq!(resource, VM);
        if *self.act_fails.lock().unwrap() {
            anyhow::bail!("the connection to the target broke");
        }
        Ok(verdict)
    }

    async fn probe(&self, _: &Intent, key: &ActionKey) -> Result<Verdict> {
        self.probed.lock().unwrap().push(key.to_string());
        let mut unreachable = self.unreachable.lock().unwrap();
        if *unreachable > 0 {
            *unreachable -= 1;
            anyhow::bail!("the target is out of reach");
        }
        Ok(if *self.happened.lock().unwrap() {
            Verdict::Done
        } else {
            Verdict::Failed
        })
    }
}

/// The desired cache, as a second read finds it, or a view's answer in
/// place of it.
#[derive(Default)]
struct Source(
    StdMutex<Option<(u64, Vec<u8>)>>,
    StdMutex<Option<desired::Found>>,
);

impl desired::Source for Arc<Source> {
    async fn get(&self, _: &str) -> Result<desired::Found> {
        if let Some(found) = self.1.lock().unwrap().clone() {
            return Ok(found);
        }
        Ok(self
            .0
            .lock()
            .unwrap()
            .clone()
            .map_or(desired::Found::Absent, |(version, value)| {
                desired::Found::Set { version, value }
            }))
    }
}

struct Setup {
    source: Arc<Source>,
    stream: Arc<Stream>,
    cell: Arc<Cell>,
    plugin: Arc<Toy>,
    state: watch::Sender<State>,
}

impl Setup {
    fn new() -> Setup {
        Setup {
            source: Arc::default(),
            stream: Arc::default(),
            cell: Arc::default(),
            plugin: Arc::default(),
            state: watch::channel(State::Held).0,
        }
    }

    async fn resource(&self) -> Resource<Toy, Arc<Stream>, Arc<Cell>, Sink, Arc<Source>> {
        let host = held_for_tests("h1.vm-qemu", 1, true);
        let (log, _) = ActionLog::open(self.stream.clone(), &host, "h1")
            .await
            .unwrap();
        Resource::new(
            self.plugin.clone(),
            self.source.clone(),
            Arc::new(Mutex::new(log)),
            self.cell.clone(),
            Arc::new(Reporter {
                host: "h1".to_owned(),
                events: Sink,
            }),
            held_for_tests(VM, 7, true),
            self.state.subscribe(),
        )
        .await
        .unwrap()
    }

    fn records(&self) -> Vec<crate::actions::Record> {
        self.stream
            .0
            .lock()
            .unwrap()
            .iter()
            .map(|b| crate::actions::Record::decode(b).unwrap())
            .collect()
    }
}

fn set(version: u64) -> Option<Desired> {
    Some(Desired::Set {
        version,
        value: Vec::new(),
    })
}

#[tokio::test]
async fn a_step_is_written_as_an_intent_taken_under_its_key_and_its_outcome_written() {
    let setup = Setup::new();
    let mut vm = setup.resource().await;
    // Nothing desired yet: it reports what it sees, and waits.
    assert_eq!(vm.round().await.unwrap(), Round::Waited(None));
    assert_eq!(setup.cell.observed().unwrap().acted_on, 0);
    vm.desired = set(3);
    assert_eq!(
        vm.round().await.unwrap(),
        Round::Took {
            step: "start".to_owned(),
            verdict: Verdict::Done
        }
    );
    let acted = setup.plugin.acted.lock().unwrap().clone();
    assert_eq!(acted.len(), 1);
    let (step, version, epoch, key) = &acted[0];
    assert_eq!((step.as_str(), *version, *epoch), ("start", 3, 7));
    use crate::actions::Record;
    let records = setup.records();
    let Some(intent_at) = records.iter().position(|r| matches!(r, Record::Intent(_))) else {
        panic!("{records:?}")
    };
    assert_eq!(key, &format!("{VM}/3/start/{intent_at}"));
    assert!(matches!(
        records.last(),
        Some(Record::Outcome(o)) if o.intent == intent_at as u64 && o.result == Verdict::Done
    ));
    // The next round reports it at the version acted on, and takes nothing.
    assert_eq!(
        vm.round().await.unwrap(),
        Round::Waited(Some(Duration::from_secs(30)))
    );
    let observed = setup.cell.observed().unwrap();
    assert_eq!(
        (observed.acted_on, observed.status),
        (3, json!({"on": true}))
    );
}

#[tokio::test]
async fn nothing_is_taken_or_reported_unless_the_claim_is_held() {
    let setup = Setup::new();
    let mut vm = setup.resource().await;
    vm.desired = set(3);
    for state in [State::InDoubt, State::Lost] {
        setup.state.send_replace(state);
        assert_eq!(vm.round().await.unwrap(), Round::Waited(None));
    }
    assert!(setup.plugin.acted.lock().unwrap().is_empty());
    assert!(setup.cell.observed().is_none());
    assert!(
        setup
            .records()
            .iter()
            .all(|r| !matches!(r, crate::actions::Record::Intent(_)))
    );
}

#[tokio::test]
async fn a_failed_step_moves_nothing_on() {
    let setup = Setup::new();
    *setup.plugin.verdict.lock().unwrap() = Some(Verdict::Failed);
    let mut vm = setup.resource().await;
    vm.desired = set(3);
    let round = vm.round().await.unwrap();
    assert_eq!(
        round,
        Round::Took {
            step: "start".to_owned(),
            verdict: Verdict::Failed
        }
    );
    assert_eq!(vm.acted_on, 0);
}

#[tokio::test]
async fn an_intent_left_open_is_probed_by_its_key_not_taken_again() {
    let setup = Setup::new();
    // A driver wrote the intent and was lost before its outcome.
    let lost_intent = {
        let host = held_for_tests("h1.vm-qemu", 1, true);
        let (mut log, _) = ActionLog::open(setup.stream.clone(), &host, "h1")
            .await
            .unwrap();
        log.intent(Intent {
            resource: VM.to_owned(),
            epoch: 6,
            desired_version: 3,
            step: "start".to_owned(),
        })
        .await
        .unwrap()
    };
    *setup.plugin.happened.lock().unwrap() = true;
    *setup.plugin.on.lock().unwrap() = true;
    let mut vm = setup.resource().await;
    vm.desired = set(3);
    assert_eq!(
        vm.round().await.unwrap(),
        Round::Waited(Some(Duration::from_secs(30)))
    );
    assert_eq!(
        *setup.plugin.probed.lock().unwrap(),
        [format!("{VM}/3/start/{lost_intent}")]
    );
    assert!(setup.plugin.acted.lock().unwrap().is_empty());
    // Found done, so its version counts as acted on.
    assert_eq!(vm.acted_on, 3);
    assert!(setup.records().iter().any(|r| matches!(
        r,
        crate::actions::Record::Outcome(o) if o.intent == lost_intent && o.result == Verdict::Done
    )));
}

#[tokio::test]
async fn a_restart_starts_from_the_observed_floor() {
    let setup = Setup::new();
    let mut vm = setup.resource().await;
    vm.desired = set(5);
    vm.round().await.unwrap();
    vm.round().await.unwrap();
    assert_eq!(setup.cell.observed().unwrap().acted_on, 5);
    // The driver restarts, and the cache it reads is behind.
    *setup.plugin.on.lock().unwrap() = false;
    let mut again = setup.resource().await;
    assert_eq!(again.acted_on, 5);
    again.desired = set(4);
    assert_eq!(again.round().await.unwrap(), Round::Waited(None));
    assert_eq!(setup.plugin.acted.lock().unwrap().len(), 1);
}

#[tokio::test]
async fn a_resource_taken_off_the_index_is_stopped_then_finished() {
    let setup = Setup::new();
    // Moved to another host: its entry is still there.
    *setup.source.0.lock().unwrap() = Some((3, Vec::new()));
    let mut vm = setup.resource().await;
    vm.desired = set(3);
    vm.round().await.unwrap();
    assert!(*setup.plugin.on.lock().unwrap());
    vm.placed = false;
    assert_eq!(
        vm.round().await.unwrap(),
        Round::Took {
            step: "stop".to_owned(),
            verdict: Verdict::Done
        }
    );
    assert_eq!(vm.round().await.unwrap(), Round::Finished);
    // Not while the claim is in doubt: nothing was reported or released.
    setup.state.send_replace(State::InDoubt);
    assert_eq!(vm.round().await.unwrap(), Round::Waited(None));
}

#[test]
fn a_new_index_says_what_to_claim_and_what_to_let_go() {
    let set = |ids: &[&str]| ids.iter().map(|id| id.to_string()).collect();
    let (claim, release) = changes(&set(&["a", "b"]), &set(&["b", "c", "d"]));
    assert_eq!(claim, ["c", "d"]);
    assert_eq!(release, ["a"]);
    let (claim, release) = changes(&set(&["a"]), &set(&["a"]));
    assert!(claim.is_empty() && release.is_empty());
}

#[tokio::test]
async fn a_destructive_step_waits_for_a_second_read_that_agrees() {
    let setup = Setup::new();
    *setup.source.0.lock().unwrap() = Some((3, Vec::new()));
    let mut vm = setup.resource().await;
    vm.desired = set(3);
    vm.round().await.unwrap();
    assert!(*setup.plugin.on.lock().unwrap());
    // A cache that is behind says the entry is gone; it is not.
    vm.desired = Some(Desired::Deleted { version: None });
    assert_eq!(
        vm.round().await.unwrap(),
        Round::Waited(Some(Duration::from_secs(30)))
    );
    assert!(*setup.plugin.on.lock().unwrap(), "nothing was stopped");
    assert_eq!(vm.desired, set(3));
    // Deleted for real: the second read agrees, and the step is taken.
    *setup.source.0.lock().unwrap() = None;
    vm.desired = Some(Desired::Deleted { version: None });
    assert_eq!(
        vm.round().await.unwrap(),
        Round::Took {
            step: "stop".to_owned(),
            verdict: Verdict::Done
        }
    );
}

#[tokio::test]
async fn a_second_read_older_than_the_entry_takes_nothing() {
    let setup = Setup::new();
    let mut vm = setup.resource().await;
    vm.desired = set(5);
    vm.round().await.unwrap();
    // The second read comes from a replica behind the first.
    *setup.source.0.lock().unwrap() = Some((4, Vec::new()));
    vm.desired = Some(Desired::Deleted { version: None });
    assert_eq!(vm.round().await.unwrap(), Round::Waited(None));
    assert!(*setup.plugin.on.lock().unwrap());
}

/// A view that is behind can say a key was deleted by an output older than
/// what was handed out: the delete is real, and was overtaken.
#[tokio::test]
async fn a_views_delete_older_than_the_entry_takes_nothing() {
    let setup = Setup::new();
    let mut vm = setup.resource().await;
    vm.desired = set(9);
    vm.round().await.unwrap();
    *setup.source.1.lock().unwrap() = Some(desired::Found::Deleted { version: 5 });
    vm.desired = Some(Desired::Deleted { version: Some(5) });
    assert_eq!(vm.round().await.unwrap(), Round::Waited(None));
    assert!(*setup.plugin.on.lock().unwrap(), "nothing was stopped");
    // Nor a view with no entry the controller's output bears out.
    *setup.source.1.lock().unwrap() = Some(desired::Found::NotYet);
    vm.desired = Some(Desired::Deleted { version: Some(12) });
    assert_eq!(vm.round().await.unwrap(), Round::Waited(None));
    assert!(*setup.plugin.on.lock().unwrap(), "nothing was stopped");
    // A later delete is taken, and counts as acted on.
    *setup.source.1.lock().unwrap() = Some(desired::Found::Deleted { version: 12 });
    vm.desired = Some(Desired::Deleted { version: Some(12) });
    assert_eq!(
        vm.round().await.unwrap(),
        Round::Took {
            step: "stop".to_owned(),
            verdict: Verdict::Done
        }
    );
    assert_eq!(vm.acted_on, 12);
}

#[tokio::test]
async fn a_new_version_that_asks_for_nothing_new_counts_as_acted_on() {
    let setup = Setup::new();
    let mut vm = setup.resource().await;
    vm.desired = set(3);
    vm.round().await.unwrap();
    *setup.plugin.settled.lock().unwrap() = true;
    // The controllers write the entry again. Nothing is to be done, and they
    // see that the driver knows.
    vm.desired = set(8);
    assert_eq!(vm.round().await.unwrap(), Round::Waited(None));
    assert_eq!(setup.cell.observed().unwrap().acted_on, 8);
    assert_eq!(setup.plugin.acted.lock().unwrap().len(), 1);
    // Not while it waits for something.
    *setup.plugin.settled.lock().unwrap() = false;
    vm.desired = set(9);
    vm.round().await.unwrap();
    assert_eq!(setup.cell.observed().unwrap().acted_on, 8);
}

#[tokio::test]
async fn a_claim_gone_while_the_intent_was_written_takes_nothing() {
    let setup = Setup::new();
    let mut vm = setup.resource().await;
    vm.round().await.unwrap();
    vm.desired = set(3);
    // The log is held by another resource's append.
    let log = vm.log.clone();
    let held = log.lock().await;
    let losing = async {
        tokio::task::yield_now().await;
        setup.state.send_replace(State::InDoubt);
        drop(held);
    };
    let (round, ()) = tokio::join!(vm.round(), losing);
    assert_eq!(
        round.unwrap(),
        Round::Took {
            step: "start".to_owned(),
            verdict: Verdict::Failed
        }
    );
    assert!(setup.plugin.acted.lock().unwrap().is_empty());
    assert_eq!(vm.acted_on, 0);
}

#[tokio::test]
async fn an_outcome_that_could_not_be_written_is_settled_by_the_next_round() {
    let setup = Setup::new();
    let mut vm = setup.resource().await;
    vm.desired = set(3);
    vm.round().await.unwrap();
    *setup.plugin.on.lock().unwrap() = false;
    // The intent lands and its outcome's append fails.
    let tail = setup.records().len();
    setup.stream.fail_at(tail + 1);
    assert!(vm.round().await.is_err());
    assert_eq!(setup.plugin.acted.lock().unwrap().len(), 2);
    *setup.plugin.happened.lock().unwrap() = true;
    vm.round().await.unwrap();
    assert_eq!(
        *setup.plugin.probed.lock().unwrap(),
        [format!("{VM}/3/start/{tail}")]
    );
    assert_eq!(setup.plugin.acted.lock().unwrap().len(), 2);
}

/// An intent of a resource the host no longer runs, such as a VM that moved
/// away, is settled by the host, so a checkpoint can pass it; one of a
/// resource it runs is left to that resource's loop.
#[tokio::test]
async fn the_host_settles_the_intents_of_resources_it_does_not_run() {
    let setup = Setup::new();
    let host = held_for_tests("h1.vm-qemu", 1, true);
    let (mut log, _) = ActionLog::open(setup.stream.clone(), &host, "h1")
        .await
        .unwrap();
    let gone = "vm-qemu.vm.gone";
    let moved = log
        .intent(Intent {
            resource: gone.to_owned(),
            epoch: 4,
            desired_version: 2,
            step: "stop".to_owned(),
        })
        .await
        .unwrap();
    let ours = log
        .intent(Intent {
            resource: VM.to_owned(),
            epoch: 6,
            desired_version: 3,
            step: "start".to_owned(),
        })
        .await
        .unwrap();
    *setup.plugin.happened.lock().unwrap() = true;
    let log = Mutex::new(log);
    let settled = settle_others(setup.plugin.as_ref(), &log, |resource| resource == VM)
        .await
        .unwrap();
    assert_eq!(settled, 1);
    assert_eq!(
        *setup.plugin.probed.lock().unwrap(),
        [format!("{gone}/2/stop/{moved}")]
    );
    let mut log = log.into_inner();
    let open: Vec<u64> = log.open_intents().map(|(at, _)| at).collect();
    assert_eq!(open, [ours]);
    // A checkpoint now stops only at the intent still open.
    log.checkpoint().await.unwrap();
    assert!(setup.records().iter().any(|r| matches!(
        r,
        crate::actions::Record::Checkpoint { next, .. } if *next == ours
    )));
}

/// A probe that fails after a restart leaves the intent open, and no new
/// step, under a new key the target could not tell from the first, is taken
/// until a later probe answers (#448).
#[tokio::test]
async fn an_intent_whose_probe_fails_stays_open_and_blocks_a_new_step() {
    let setup = Setup::new();
    let lost_intent = {
        let host = held_for_tests("h1.vm-qemu", 1, true);
        let (mut log, _) = ActionLog::open(setup.stream.clone(), &host, "h1")
            .await
            .unwrap();
        log.intent(Intent {
            resource: VM.to_owned(),
            epoch: 6,
            desired_version: 3,
            step: "start".to_owned(),
        })
        .await
        .unwrap()
    };
    *setup.plugin.unreachable.lock().unwrap() = 1;
    let mut vm = setup.resource().await;
    vm.desired = set(3);
    assert_eq!(vm.round().await.unwrap(), Round::Waited(None));
    assert!(setup.plugin.acted.lock().unwrap().is_empty());
    assert!(!setup.records().iter().any(|r| matches!(
        r,
        crate::actions::Record::Outcome(o) if o.intent == lost_intent
    )));
    // The target answers: the step did not happen, so it is taken now.
    assert_eq!(
        vm.round().await.unwrap(),
        Round::Took {
            step: "start".to_owned(),
            verdict: Verdict::Done
        }
    );
    let key = format!("{VM}/3/start/{lost_intent}");
    assert_eq!(*setup.plugin.probed.lock().unwrap(), [key.clone(), key]);
    assert!(setup.records().iter().any(|r| matches!(
        r,
        crate::actions::Record::Outcome(o) if o.intent == lost_intent && o.result == Verdict::Failed
    )));
    assert_eq!(setup.plugin.acted.lock().unwrap().len(), 1);
}

/// A step that fails with no answer from the target leaves its intent open,
/// and the next round probes it rather than taking it again.
#[tokio::test]
async fn a_step_without_an_answer_is_probed_not_taken_again() {
    let setup = Setup::new();
    *setup.plugin.act_fails.lock().unwrap() = true;
    let mut vm = setup.resource().await;
    vm.desired = set(3);
    assert_eq!(vm.round().await.unwrap(), Round::Waited(None));
    assert_eq!(setup.plugin.acted.lock().unwrap().len(), 1);
    assert!(
        !setup
            .records()
            .iter()
            .any(|r| matches!(r, crate::actions::Record::Outcome(_)))
    );
    // It happened after all.
    *setup.plugin.act_fails.lock().unwrap() = false;
    *setup.plugin.happened.lock().unwrap() = true;
    *setup.plugin.on.lock().unwrap() = true;
    vm.round().await.unwrap();
    assert_eq!(setup.plugin.acted.lock().unwrap().len(), 1);
    assert_eq!(setup.plugin.probed.lock().unwrap().len(), 1);
    assert_eq!(vm.acted_on, 3);
}

/// Another resource's intent whose probe fails stays open for the next call.
#[tokio::test]
async fn settling_another_resources_intent_waits_for_an_answer() {
    let setup = Setup::new();
    let host = held_for_tests("h1.vm-qemu", 1, true);
    let (mut log, _) = ActionLog::open(setup.stream.clone(), &host, "h1")
        .await
        .unwrap();
    let moved = log
        .intent(Intent {
            resource: "vm-qemu.vm.gone".to_owned(),
            epoch: 4,
            desired_version: 2,
            step: "stop".to_owned(),
        })
        .await
        .unwrap();
    *setup.plugin.unreachable.lock().unwrap() = 1;
    let log = Mutex::new(log);
    assert_eq!(
        settle_others(setup.plugin.as_ref(), &log, |_| false)
            .await
            .unwrap(),
        0
    );
    let open: Vec<u64> = log.lock().await.open_intents().map(|(at, _)| at).collect();
    assert_eq!(open, [moved]);
    assert_eq!(
        settle_others(setup.plugin.as_ref(), &log, |_| false)
            .await
            .unwrap(),
        1
    );
    assert_eq!(log.lock().await.open_intents().count(), 0);
}
