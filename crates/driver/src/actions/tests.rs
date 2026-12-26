use std::sync::Mutex;

use super::*;
use crate::claim::held_for_tests;

/// A stream in memory. Its first offsets hold nothing, as a new Felix
/// stream's first entries are its leader's.
#[derive(Default)]
struct Fake {
    first: u64,
    records: Mutex<Vec<(u64, Vec<u8>)>>,
    /// Lands before the next append, as another driver's record would.
    racer: Mutex<Option<Vec<u8>>>,
    /// The next append lands, and its answer is lost.
    lose_answer: Mutex<bool>,
    /// Before the next append, a new leader takes this many offsets.
    gap: Mutex<u64>,
    /// Retention removed everything below this.
    trimmed: Mutex<u64>,
    /// How many times it was read.
    reads: Mutex<u64>,
}

impl Fake {
    fn new(first: u64) -> Fake {
        Fake {
            first,
            ..Fake::default()
        }
    }

    fn tail_now(&self) -> u64 {
        let records = self.records.lock().unwrap();
        let next = records.last().map_or(self.first, |(at, _)| at + 1);
        next.max(self.first)
    }

    fn push(&self, payload: Vec<u8>) -> u64 {
        let at = self.tail_now();
        self.records.lock().unwrap().push((at, payload));
        at
    }

    /// Takes `n` offsets that hold no record.
    fn skip(&self, n: u64) {
        let at = self.tail_now();
        // An empty record stands for the offsets; reads leave it out.
        self.records.lock().unwrap().push((at + n - 1, Vec::new()));
    }

    fn decoded(&self) -> Vec<Record> {
        self.records
            .lock()
            .unwrap()
            .iter()
            .filter(|(_, bytes)| !bytes.is_empty())
            .map(|(_, bytes)| Record::decode(bytes).unwrap())
            .collect()
    }
}

impl Log for &Fake {
    async fn tail(&self) -> Result<u64> {
        Ok(self.tail_now())
    }

    async fn read(&self, from: u64, end: u64) -> Result<Vec<(u64, Vec<u8>)>> {
        *self.reads.lock().unwrap() += 1;
        let oldest = *self.trimmed.lock().unwrap();
        if from < oldest {
            return Err(Trimmed { oldest }.into());
        }
        Ok(self
            .records
            .lock()
            .unwrap()
            .iter()
            .filter(|(at, bytes)| (from..end).contains(at) && !bytes.is_empty())
            .cloned()
            .collect())
    }

    async fn append_if(&self, payload: Vec<u8>, expected: u64) -> Result<ConditionalWrite> {
        if let Some(racer) = self.racer.lock().unwrap().take() {
            self.push(racer);
        }
        let gap = std::mem::take(&mut *self.gap.lock().unwrap());
        if gap > 0 {
            self.skip(gap);
        }
        let tail = self.tail_now();
        if tail != expected {
            return Ok(ConditionalWrite::Refused { tail });
        }
        let offset = self.push(payload);
        if std::mem::take(&mut *self.lose_answer.lock().unwrap()) {
            bail!("the answer was lost");
        }
        Ok(ConditionalWrite::Written { offset })
    }
}

fn intent(resource: &str, step: &str) -> Intent {
    Intent {
        resource: resource.to_owned(),
        epoch: 4,
        desired_version: 17,
        step: step.to_owned(),
    }
}

fn host(epoch: u64) -> Claim {
    held_for_tests("h1.vm-qemu", epoch, true)
}

#[test]
fn records_round_trip_and_a_key_ends_with_its_intent() {
    for record in [
        Record::Claim {
            epoch: 3,
            owner: "host-a".to_owned(),
        },
        Record::Intent(intent("vm-qemu.vm.a", "start")),
        Record::Outcome(Outcome {
            intent: 9,
            result: Verdict::Unknown,
            detail: String::new(),
        }),
        Record::Checkpoint {
            next: 12,
            epoch: 3,
            owner: "host-a".to_owned(),
        },
    ] {
        assert_eq!(Record::decode(&record.encode()).unwrap(), record);
    }
    let json = String::from_utf8(
        Record::Checkpoint {
            next: 1,
            epoch: 2,
            owner: "h".to_owned(),
        }
        .encode(),
    )
    .unwrap();
    assert_eq!(
        json,
        r#"{"format":1,"kind":"checkpoint","next":1,"epoch":2,"owner":"h"}"#
    );
    assert!(
        Record::decode(br#"{"format":2,"kind":"checkpoint","next":1,"epoch":2,"owner":"h"}"#)
            .is_err()
    );
    assert_eq!(
        intent("vm-qemu.vm.a", "start").key(9).to_string(),
        "vm-qemu.vm.a/17/start/9"
    );
    assert_eq!(stream("h1.dc2", "vm-qemu"), "drv.h1.dc2.vm-qemu.actions");
    assert_eq!(log_of("h1.vm-qemu"), "drv.h1.vm-qemu.actions");
}

#[tokio::test]
async fn a_host_claim_without_a_token_cannot_open_the_log() {
    let fake = Fake::new(0);
    let tokenless = held_for_tests("h1.vm-qemu", 1, false);
    assert!(ActionLog::open(&fake, &tokenless, "host-a").await.is_err());
    assert!(fake.decoded().is_empty());
}

#[tokio::test]
async fn opening_finds_the_intents_with_no_outcome_since_the_last_checkpoint() {
    let fake = Fake::new(3);
    let (mut first, open) = ActionLog::open(&fake, &host(1), "host-a").await.unwrap();
    assert!(open.is_empty());
    let done = first.intent(intent("vm-qemu.vm.a", "start")).await.unwrap();
    first.outcome(done, Verdict::Done, "").await.unwrap();
    let before = first.intent(intent("vm-qemu.vm.b", "start")).await.unwrap();
    first.outcome(before, Verdict::Done, "").await.unwrap();
    first.checkpoint().await.unwrap();
    let pending = first.intent(intent("vm-qemu.vm.c", "grow")).await.unwrap();
    let (_second, open) = ActionLog::open(&fake, &host(2), "host-b").await.unwrap();
    assert_eq!(open, vec![(pending, intent("vm-qemu.vm.c", "grow"))]);
    assert!(matches!(
        fake.decoded().last(),
        Some(Record::Claim { epoch: 2, .. })
    ));
}

#[tokio::test]
async fn a_driver_whose_log_a_later_claim_opened_is_fenced_and_cannot_take_it_back() {
    let fake = Fake::new(0);
    let (mut stale, _) = ActionLog::open(&fake, &host(1), "host-a").await.unwrap();
    let (mut current, _) = ActionLog::open(&fake, &host(2), "host-b").await.unwrap();
    let refused = stale.intent(intent("vm-qemu.vm.a", "start")).await;
    assert!(refused.unwrap_err().is::<Fenced>());
    // Opening again under its old claim is refused, naming the newer epoch.
    let reopened = ActionLog::open(&fake, &host(1), "host-a").await;
    let superseded = reopened.err().unwrap();
    let superseded = superseded.downcast_ref::<Superseded>().unwrap();
    assert_eq!((superseded.epoch, superseded.owner.as_str()), (2, "host-b"));
    // So is the same epoch from another owner.
    assert!(ActionLog::open(&fake, &host(2), "host-c").await.is_err());
    current
        .intent(intent("vm-qemu.vm.a", "start"))
        .await
        .unwrap();
}

#[tokio::test]
async fn the_epoch_in_a_checkpoint_counts_when_the_claim_is_before_it() {
    let fake = Fake::new(0);
    let (mut log, _) = ActionLog::open(&fake, &host(5), "host-a").await.unwrap();
    log.checkpoint().await.unwrap();
    // The claim record is now before the checkpoint, out of the read.
    let reopened = ActionLog::open(&fake, &host(4), "host-z").await;
    assert_eq!(
        reopened
            .err()
            .unwrap()
            .downcast_ref::<Superseded>()
            .unwrap()
            .epoch,
        5
    );
    // The same holder reopens, as after a restart under the same claim.
    ActionLog::open(&fake, &host(5), "host-a").await.unwrap();
}

#[tokio::test]
async fn an_append_whose_answer_was_lost_is_found_not_fenced_and_not_written_twice() {
    let fake = Fake::new(0);
    let (mut log, _) = ActionLog::open(&fake, &host(1), "host-a").await.unwrap();
    *fake.lose_answer.lock().unwrap() = true;
    let start = intent("vm-qemu.vm.a", "start");
    assert!(log.intent(start.clone()).await.is_err());
    // The same intent again gives the offset where the first one landed.
    let at = log.intent(start.clone()).await.unwrap();
    let intents = fake
        .decoded()
        .into_iter()
        .filter(|r| matches!(r, Record::Intent(_)))
        .count();
    assert_eq!(intents, 1);
    // Another record after a lost answer lands after it, and the lost
    // intent counts as open.
    *fake.lose_answer.lock().unwrap() = true;
    let grow = intent("vm-qemu.vm.b", "grow");
    assert!(log.intent(grow.clone()).await.is_err());
    log.outcome(at, Verdict::Done, "").await.unwrap();
    let open: Vec<_> = log.open_intents().map(|(_, i)| i.clone()).collect();
    assert_eq!(open, vec![grow]);
}

#[tokio::test]
async fn an_open_intent_sent_again_keeps_its_offset() {
    let fake = Fake::new(0);
    let (mut log, _) = ActionLog::open(&fake, &host(1), "host-a").await.unwrap();
    *fake.lose_answer.lock().unwrap() = true;
    let start = intent("vm-qemu.vm.a", "start");
    assert!(log.intent(start.clone()).await.is_err());
    // Another resource's record finds the lost one before its retry does.
    let other = log.intent(intent("vm-qemu.vm.b", "start")).await.unwrap();
    let at = log.intent(start.clone()).await.unwrap();
    assert_eq!((at, other), (1, 2));
    // Once it has its outcome, the same step is a new attempt.
    log.outcome(at, Verdict::Failed, "").await.unwrap();
    let again = log.intent(start.clone()).await.unwrap();
    assert_eq!(again, 4);
    // A later claim is noticed though the retry appends nothing.
    ActionLog::open(&fake, &host(2), "host-b").await.unwrap();
    assert!(log.intent(start).await.unwrap_err().is::<Fenced>());
}

#[tokio::test]
async fn offsets_a_new_leader_takes_are_passed_over_not_taken_for_another_driver() {
    let fake = Fake::new(0);
    let (mut log, _) = ActionLog::open(&fake, &host(1), "host-a").await.unwrap();
    *fake.gap.lock().unwrap() = 2;
    let at = log.intent(intent("vm-qemu.vm.a", "start")).await.unwrap();
    assert_eq!(at, 3);
    assert_eq!(log.tail(), 4);
}

#[tokio::test]
async fn a_record_this_build_cannot_read_stops_opening() {
    let fake = Fake::new(0);
    fake.push(br#"{"format":2,"kind":"intent"}"#.to_vec());
    let refused = ActionLog::open(&fake, &host(1), "host-a").await;
    let error = format!("{:#}", refused.err().unwrap());
    assert!(error.contains("record at 0"), "{error}");
}

#[tokio::test]
async fn a_checkpoint_stops_at_the_oldest_open_intent() {
    let fake = Fake::new(0);
    let (mut log, _) = ActionLog::open(&fake, &host(1), "host-a").await.unwrap();
    let open = log.intent(intent("vm-qemu.vm.a", "start")).await.unwrap();
    let done = log.intent(intent("vm-qemu.vm.b", "start")).await.unwrap();
    log.outcome(done, Verdict::Done, "").await.unwrap();
    log.checkpoint().await.unwrap();
    assert!(matches!(
        fake.decoded().last(),
        Some(Record::Checkpoint { next, epoch: 1, .. }) if *next == open
    ));
    let (_, found) = ActionLog::open(&fake, &host(2), "host-b").await.unwrap();
    assert_eq!(found, vec![(open, intent("vm-qemu.vm.a", "start"))]);
}

#[tokio::test]
async fn opening_reads_what_landed_meanwhile_before_its_claim() {
    let fake = Fake::new(0);
    *fake.racer.lock().unwrap() = Some(Record::Intent(intent("vm-qemu.vm.a", "stop")).encode());
    let (log, open) = ActionLog::open(&fake, &host(2), "host-b").await.unwrap();
    assert_eq!(open, vec![(0, intent("vm-qemu.vm.a", "stop"))]);
    assert_eq!(log.tail(), 2);
}

#[tokio::test]
async fn the_last_checkpoint_is_found_however_far_back_and_past_a_trimmed_head() {
    let fake = Fake::new(0);
    let (mut log, _) = ActionLog::open(&fake, &host(1), "host-a").await.unwrap();
    let old = log.intent(intent("vm-qemu.vm.a", "start")).await.unwrap();
    log.checkpoint().await.unwrap();
    for _ in 0..(2 * LOOK_BACK) {
        let at = log.intent(intent("vm-qemu.vm.b", "probe")).await.unwrap();
        log.outcome(at, Verdict::Done, "").await.unwrap();
    }
    let (_, open) = ActionLog::open(&fake, &host(2), "host-b").await.unwrap();
    assert_eq!(open, vec![(old, intent("vm-qemu.vm.a", "start"))]);
    // With the head and the checkpoint gone, it reads from the oldest held.
    *fake.trimmed.lock().unwrap() = 10;
    let (_, open) = ActionLog::open(&fake, &host(3), "host-c").await.unwrap();
    assert!(open.is_empty(), "{open:?}");
}

#[tokio::test]
async fn a_shard_formed_again_a_million_offsets_on_opens_with_few_reads() {
    let fake = Fake::new(0);
    let (mut log, _) = ActionLog::open(&fake, &host(1), "host-a").await.unwrap();
    let old = log.intent(intent("vm-qemu.vm.a", "start")).await.unwrap();
    for _ in 0..8 {
        fake.skip(1 << 20);
    }
    *fake.reads.lock().unwrap() = 0;
    let (_, open) = ActionLog::open(&fake, &host(2), "host-b").await.unwrap();
    assert_eq!(open, vec![(old, intent("vm-qemu.vm.a", "start"))]);
    let reads = *fake.reads.lock().unwrap();
    assert!(reads < 100, "{reads}");
}
