use std::sync::Mutex;

use super::*;

/// A stream in memory. Its first offsets hold nothing, as a new Felix
/// stream's first entries are its leader's. Before the next append, `racer`
/// lands first, as another driver's would.
struct Fake {
    first: u64,
    records: Mutex<Vec<(u64, Vec<u8>)>>,
    racer: Mutex<Option<Vec<u8>>>,
}

impl Fake {
    fn new(first: u64) -> Fake {
        Fake {
            first,
            records: Mutex::new(Vec::new()),
            racer: Mutex::new(None),
        }
    }

    fn tail_now(&self) -> u64 {
        self.records
            .lock()
            .unwrap()
            .last()
            .map_or(self.first, |(at, _)| at + 1)
    }

    fn push(&self, payload: Vec<u8>) -> u64 {
        let at = self.tail_now();
        self.records.lock().unwrap().push((at, payload));
        at
    }

    fn decoded(&self) -> Vec<Record> {
        self.records
            .lock()
            .unwrap()
            .iter()
            .map(|(_, bytes)| Record::decode(bytes).unwrap())
            .collect()
    }
}

impl Log for &Fake {
    async fn tail(&self) -> Result<u64> {
        Ok(self.tail_now())
    }

    async fn read(&self, from: u64, end: u64) -> Result<Vec<(u64, Vec<u8>)>> {
        Ok(self
            .records
            .lock()
            .unwrap()
            .iter()
            .filter(|(at, _)| (from..end).contains(at))
            .cloned()
            .collect())
    }

    async fn append_if(&self, payload: Vec<u8>, expected: u64) -> Result<ConditionalWrite> {
        if let Some(racer) = self.racer.lock().unwrap().take() {
            self.push(racer);
        }
        let tail = self.tail_now();
        if tail != expected {
            return Ok(ConditionalWrite::Refused { tail });
        }
        Ok(ConditionalWrite::Written {
            offset: self.push(payload),
        })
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
        Record::Checkpoint { next: 12 },
    ] {
        assert_eq!(Record::decode(&record.encode()).unwrap(), record);
    }
    let json = String::from_utf8(Record::Checkpoint { next: 1 }.encode()).unwrap();
    assert_eq!(json, r#"{"format":1,"kind":"checkpoint","next":1}"#);
    assert!(Record::decode(br#"{"format":2,"kind":"checkpoint","next":1}"#).is_err());
    assert_eq!(
        intent("vm-qemu.vm.a", "start").key(9).to_string(),
        "vm-qemu.vm.a/17/start/9"
    );
    assert_eq!(stream("h1.dc2", "vm-qemu"), "drv.h1.dc2.vm-qemu.actions");
}

#[tokio::test]
async fn opening_finds_the_intents_with_no_outcome_since_the_last_checkpoint() {
    let fake = Fake::new(3);
    let (mut first, open) = ActionLog::open(&fake, 1, "host-a").await.unwrap();
    assert!(open.is_empty());
    let done = first.intent(intent("vm-qemu.vm.a", "start")).await.unwrap();
    first.outcome(done, Verdict::Done, "").await.unwrap();
    let before = first.intent(intent("vm-qemu.vm.b", "start")).await.unwrap();
    first.outcome(before, Verdict::Done, "").await.unwrap();
    first.checkpoint(first.tail()).await.unwrap();
    let pending = first.intent(intent("vm-qemu.vm.c", "grow")).await.unwrap();
    // The next driver finds only the intent after the checkpoint with no
    // outcome.
    let (_second, open) = ActionLog::open(&fake, 2, "host-b").await.unwrap();
    assert_eq!(open, vec![(pending, intent("vm-qemu.vm.c", "grow"))]);
    assert!(matches!(
        fake.decoded().last(),
        Some(Record::Claim { epoch: 2, .. })
    ));
}

#[tokio::test]
async fn a_driver_whose_log_another_opened_is_fenced() {
    let fake = Fake::new(0);
    let (mut stale, _) = ActionLog::open(&fake, 1, "host-a").await.unwrap();
    let (mut current, _) = ActionLog::open(&fake, 2, "host-b").await.unwrap();
    let refused = stale.intent(intent("vm-qemu.vm.a", "start")).await;
    assert!(refused.unwrap_err().is::<Fenced>());
    current
        .intent(intent("vm-qemu.vm.a", "start"))
        .await
        .unwrap();
}

#[tokio::test]
async fn opening_reads_what_landed_meanwhile_before_its_claim() {
    let fake = Fake::new(0);
    // A stale driver's intent lands between the read and the claim.
    *fake.racer.lock().unwrap() = Some(Record::Intent(intent("vm-qemu.vm.a", "stop")).encode());
    let (log, open) = ActionLog::open(&fake, 2, "host-b").await.unwrap();
    assert_eq!(open, vec![(0, intent("vm-qemu.vm.a", "stop"))]);
    assert_eq!(log.tail(), 2);
}

#[tokio::test]
async fn the_last_checkpoint_is_found_however_far_back() {
    let fake = Fake::new(0);
    let (mut log, _) = ActionLog::open(&fake, 1, "host-a").await.unwrap();
    let old = log.intent(intent("vm-qemu.vm.a", "start")).await.unwrap();
    log.checkpoint(old).await.unwrap();
    for _ in 0..(2 * LOOK_BACK) {
        let at = log.intent(intent("vm-qemu.vm.b", "probe")).await.unwrap();
        log.outcome(at, Verdict::Done, "").await.unwrap();
    }
    let (_, open) = ActionLog::open(&fake, 2, "host-b").await.unwrap();
    // The checkpoint says to read from the old intent, which is still open.
    assert_eq!(open, vec![(old, intent("vm-qemu.vm.a", "start"))]);
}
