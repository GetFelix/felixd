use std::collections::BTreeMap;
use std::sync::Mutex;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};

use bytes::Bytes;
use felixd_core::output::{Addressed, OutputHeader, encode_addressed, encode_claim};
use felixd_core::schedule::HeldClaim;
use felixd_core::spec::Group;

use super::*;

fn out(offset: u64, record: &Record) -> Vec<u8> {
    let payload = record.encode();
    let header = OutputHeader {
        input_offset: offset,
        index: 0,
    };
    let addressed = Addressed {
        name: "out",
        key: record.key().map(str::as_bytes),
        payload: &payload,
    };
    encode_addressed(header, 1, addressed).unwrap()
}

fn assign(specs: u64, workload: &str, node: Option<&str>) -> Record {
    Record {
        specs,
        change: Change::Assign {
            workload: workload.into(),
            node: node.map(str::to_owned),
        },
    }
}

fn table(specs: u64, pairs: &[(&str, &str)]) -> Record {
    let assignments: BTreeMap<String, String> = pairs
        .iter()
        .map(|(w, n)| (w.to_string(), n.to_string()))
        .collect();
    Record {
        specs,
        change: Change::Table {
            assignments,
            groups: Default::default(),
            returning: Default::default(),
        },
    }
}

fn placed(node: &str, offset: u64) -> Placed {
    Placed {
        node: node.into(),
        offset,
        epoch: 1,
        returning: false,
    }
}

#[test]
fn the_latest_change_per_workload_is_in_force_and_a_table_replaces_all() {
    let mut f = Followed::default();
    let records = [
        encode_claim(1, "n-1"),
        out(0, &assign(1, "a", Some("n-1"))),
        out(1, &assign(2, "b", Some("n-2"))),
        b"not a record".to_vec(),
        out(2, &assign(3, "a", Some("n-3"))),
        out(3, &assign(3, "b", None)),
    ];
    for (offset, record) in (10..).zip(&records) {
        f.fold(offset, record);
    }
    assert_eq!(
        f.table,
        HashMap::from([("a".to_owned(), placed("n-3", 14))])
    );
    assert_eq!(f.specs, 3);
    f.fold(20, &out(4, &table(5, &[("c", "n-1")])));
    assert_eq!(
        f.table,
        HashMap::from([("c".to_owned(), placed("n-1", 20))])
    );
    f.fold(
        21,
        &out(
            5,
            &Record {
                specs: 6,
                change: Change::Progress,
            },
        ),
    );
    assert_eq!(f.specs, 6);
}

/// A stream in memory that serves seven records a page and fails every
/// third call, like a broker that drops answers.
struct Memory {
    records: Vec<StreamRecord>,
    calls: AtomicUsize,
    pages: AtomicUsize,
    lowest_read: AtomicUsize,
}

impl Memory {
    fn new(payloads: Vec<Vec<u8>>) -> Memory {
        let records = (0..)
            .zip(payloads)
            .map(|(offset, payload)| StreamRecord {
                offset,
                payload: Bytes::from(payload),
                publisher: None,
                timestamp_micros: 0,
                headers: None,
            })
            .collect();
        Memory {
            records,
            calls: AtomicUsize::new(0),
            pages: AtomicUsize::new(0),
            lowest_read: AtomicUsize::new(usize::MAX),
        }
    }

    fn flaky(&self) -> Result<()> {
        if self.calls.fetch_add(1, Ordering::SeqCst) % 3 == 2 {
            anyhow::bail!("dropped");
        }
        Ok(())
    }

    fn range(&self, from: u64, end: u64) -> Vec<StreamRecord> {
        self.lowest_read.fetch_min(from as usize, Ordering::SeqCst);
        self.records[from as usize..end as usize].to_vec()
    }
}

impl Source for Memory {
    async fn tail(&self) -> Result<u64> {
        self.flaky()?;
        Ok(self.records.len() as u64)
    }

    async fn back(&self, from: u64, end: u64) -> Result<(Vec<StreamRecord>, bool)> {
        self.flaky()?;
        Ok((self.range(from, end), from == 0))
    }

    async fn page(&self, from: u64, end: u64) -> Result<(Vec<StreamRecord>, u64)> {
        self.flaky()?;
        self.pages.fetch_add(1, Ordering::SeqCst);
        let to = (from + 7).min(end);
        Ok((self.range(from, to), to))
    }
}

#[tokio::test]
async fn a_reader_starts_at_the_latest_table_and_never_reads_a_page_twice() {
    // 2000 assignments, a table at 1500, then 600 more.
    let mut payloads: Vec<Vec<u8>> = (0..1500)
        .map(|i| out(i, &assign(i, &format!("w{}", i % 50), Some("old"))))
        .collect();
    payloads.push(out(1500, &table(1500, &[("w1", "n-1"), ("w2", "n-2")])));
    for i in 1501..2100 {
        payloads.push(out(i, &assign(i, &format!("x{i}"), Some("n-3"))));
    }
    let memory = Memory::new(payloads);
    let mut f = Followed::default();
    let mut tries = 0;
    loop {
        tries += 1;
        assert!(tries < 1000, "never caught up");
        if read_new(&memory, &mut f, |_| {}).await.is_ok() {
            break;
        }
    }
    let lowest = memory.lowest_read.load(Ordering::SeqCst) as u64;
    assert!(
        (1500 - BACK_WINDOW..=1500).contains(&lowest),
        "read back to {lowest}"
    );
    // Each page is read once however many reads failed: (2100 - 1500) / 7.
    assert_eq!(memory.pages.load(Ordering::SeqCst), 600 / 7 + 1);
    assert_eq!(f.table.len(), 2 + 599);
    assert_eq!(f.table["w1"], placed("n-1", 1500));
    assert_eq!(f.table["x2099"], placed("n-3", 2099));
    assert_eq!(f.specs, 2099);
}

fn group(specs: u64, node: &str) -> Record {
    Record {
        specs,
        change: Change::Group {
            group: "g".into(),
            members: BTreeMap::from([("m1".into(), node.into()), ("m2".into(), node.into())]),
        },
    }
}

/// A node restarts behind a backlog many pages long that places a group and
/// a workload on it, then moves both. It must not act on the first records
/// before reading the later ones (#248).
#[tokio::test]
async fn a_restarted_reader_shows_nothing_until_it_reaches_the_tail() {
    let mut payloads = vec![out(0, &table(0, &[]))];
    let filler = |payloads: &mut Vec<Vec<u8>>, n: u64| {
        for _ in 0..n {
            let i = payloads.len() as u64;
            payloads.push(out(i, &assign(i, &format!("f{i}"), Some("n-3"))));
        }
    };
    filler(&mut payloads, 30);
    payloads.push(out(31, &group(31, "n-1")));
    payloads.push(out(32, &assign(32, "w", Some("n-1"))));
    filler(&mut payloads, 30);
    payloads.push(out(63, &group(63, "n-2")));
    payloads.push(out(64, &assign(64, "w", Some("n-2"))));
    filler(&mut payloads, 30);
    let tail = payloads.len() as u64;
    let memory = Memory::new(payloads);
    let g = Group {
        name: "g".into(),
        members: vec!["m1".into(), "m2".into()],
        spread: None,
    };
    let mut f = Followed::default();
    let mut views = Vec::new();
    let mut tries = 0;
    while read_new(&memory, &mut f, |now| views.push(now.clone()))
        .await
        .is_err()
    {
        tries += 1;
        assert!(tries < 100, "never caught up");
    }
    assert!(tries > 0, "the read never failed part way");
    assert_eq!(views.len(), 1, "a view before the tail was shown");
    let view = &views[0];
    assert_eq!(view.next, Some(tail));
    assert_eq!(view.group_placed("m1", &g), Some(placed("n-2", 63)));
    assert_eq!(view.table["w"], placed("n-2", 64));
    // Nothing new: nothing to show.
    while read_new(&memory, &mut f, |now| views.push(now.clone()))
        .await
        .is_err()
    {}
    assert_eq!(views.len(), 1);
}

/// A stream that grows by 30 records at every tail read and drops every
/// third call. A reader that takes a new tail on each retry never catches up.
struct Growing {
    records: Mutex<Vec<StreamRecord>>,
    calls: AtomicUsize,
}

impl Growing {
    fn record(offset: u64) -> StreamRecord {
        StreamRecord {
            offset,
            payload: Bytes::from(out(offset, &assign(offset, "w", Some("n")))),
            publisher: None,
            timestamp_micros: 0,
            headers: None,
        }
    }

    fn flaky(&self) -> Result<()> {
        if self.calls.fetch_add(1, Ordering::SeqCst) % 3 == 2 {
            anyhow::bail!("dropped");
        }
        Ok(())
    }
}

impl Source for Growing {
    async fn tail(&self) -> Result<u64> {
        self.flaky()?;
        let mut records = self.records.lock().unwrap();
        for _ in 0..30 {
            let offset = records.len() as u64;
            records.push(Growing::record(offset));
        }
        Ok(records.len() as u64)
    }

    async fn back(&self, from: u64, end: u64) -> Result<(Vec<StreamRecord>, bool)> {
        self.flaky()?;
        let records = self.records.lock().unwrap();
        Ok((records[from as usize..end as usize].to_vec(), from == 0))
    }

    async fn page(&self, from: u64, end: u64) -> Result<(Vec<StreamRecord>, u64)> {
        self.flaky()?;
        let records = self.records.lock().unwrap();
        let to = (from + 7).min(end);
        Ok((records[from as usize..to as usize].to_vec(), to))
    }
}

#[tokio::test]
async fn a_reader_publishes_even_when_the_log_grows_between_failed_reads() {
    let source = Growing {
        records: Mutex::new(Vec::new()),
        calls: AtomicUsize::new(0),
    };
    let mut f = Followed::default();
    let mut views = 0;
    let mut tries = 0;
    while views == 0 {
        tries += 1;
        assert!(tries < 200, "the reader never reached a tail");
        let _ = read_new(&source, &mut f, |_| views += 1).await;
    }
    assert_eq!(f.table["w"].node, "n");
}

/// A read that folds pages, fails, and then finds the rest of the log
/// trimmed away still shows what it folded.
struct Trimming {
    records: Vec<StreamRecord>,
    calls: AtomicUsize,
    trimmed: AtomicBool,
}

impl Source for Trimming {
    async fn tail(&self) -> Result<u64> {
        Ok(self.records.len() as u64)
    }

    async fn back(&self, from: u64, end: u64) -> Result<(Vec<StreamRecord>, bool)> {
        Ok((
            self.records[from as usize..end as usize].to_vec(),
            from == 0,
        ))
    }

    async fn page(&self, from: u64, end: u64) -> Result<(Vec<StreamRecord>, u64)> {
        let call = self.calls.fetch_add(1, Ordering::SeqCst);
        if call == 2 {
            anyhow::bail!("dropped");
        }
        if self.trimmed.load(Ordering::SeqCst) {
            return Err(Trimmed {
                stream: "out".into(),
                requested: from,
                oldest: end,
            }
            .into());
        }
        let to = (from + 7).min(end);
        Ok((self.records[from as usize..to as usize].to_vec(), to))
    }
}

#[tokio::test]
async fn a_trim_past_the_tail_after_folding_still_shows_the_view() {
    let mut payloads = vec![out(0, &table(0, &[("w", "n-1")]))];
    for i in 1..40 {
        payloads.push(out(i, &assign(i, &format!("x{i}"), Some("n-2"))));
    }
    let tail = payloads.len() as u64;
    let records = (0..)
        .zip(payloads)
        .map(|(offset, payload)| StreamRecord {
            offset,
            payload: Bytes::from(payload),
            publisher: None,
            timestamp_micros: 0,
            headers: None,
        })
        .collect();
    let source = Trimming {
        records,
        calls: AtomicUsize::new(0),
        trimmed: AtomicBool::new(false),
    };
    let mut f = Followed::default();
    let mut views = Vec::new();
    assert!(
        read_new(&source, &mut f, |now| views.push(now.clone()))
            .await
            .is_err()
    );
    assert!(views.is_empty());
    source.trimmed.store(true, Ordering::SeqCst);
    read_new(&source, &mut f, |now| views.push(now.clone()))
        .await
        .unwrap();
    assert_eq!(views.len(), 1);
    assert_eq!(views[0].next, Some(tail));
    assert_eq!(views[0].table["w"], placed("n-1", 0));
    assert_eq!(views[0].table["x1"], placed("n-2", 1));
}

#[tokio::test]
async fn without_a_table_a_reader_starts_at_the_beginning() {
    let payloads = (0..10)
        .map(|i| out(i, &assign(i, "w", Some("n"))))
        .collect();
    let memory = Memory::new(payloads);
    let mut f = Followed::default();
    let mut tries = 0;
    while read_new(&memory, &mut f, |_| {}).await.is_err() {
        tries += 1;
        assert!(tries < 100, "never caught up");
    }
    assert_eq!(f.table["w"], placed("n", 9));
}

#[test]
fn a_fact_is_written_when_it_changes_or_the_interval_passes() {
    let fact = NodeFact {
        claims: Default::default(),
        resources: Default::default(),
        leaves: Default::default(),
        drained: Default::default(),
        machine: None,
        reads: None,
        labels: Default::default(),
        abi: None,
        serves: Default::default(),
        node: "n".into(),
        every_ms: 1000,
        max_workloads: 4,
        held: 0,
        holding: Default::default(),
        draining: false,
        blocked: false,
        relist: 0,
        assignments: None,
        held_at: Default::default(),
        returning: false,
    };
    let every = Duration::from_secs(60);
    assert!(due(None, &fact, every));
    let last = (fact.clone(), Instant::now());
    assert!(!due(Some(&last), &fact, every));
    let held = NodeFact {
        held: 1,
        ..fact.clone()
    };
    assert!(due(Some(&last), &held, every));
    assert!(due(Some(&last), &fact, Duration::ZERO));
    // Reading further into the scheduler's output is not a change, so an
    // assignment does not make the node append a fact.
    let read = NodeFact {
        assignments: Some(912),
        ..fact.clone()
    };
    assert!(!due(Some(&last), &read, every));
    let claimed = NodeFact {
        held_at: [("w".to_owned(), HeldClaim { spec: 7, epoch: 3 })].into(),
        ..read
    };
    assert!(due(Some(&last), &claimed, every));
}

#[test]
fn how_far_the_node_has_read_only_grows() {
    let a = Assignments::new();
    assert_eq!(a.read_to(), None);
    a.read_up_to(0);
    assert_eq!(a.read_to(), Some(0));
    a.read_up_to(912);
    a.read_up_to(40);
    assert_eq!(a.read_to(), Some(912), "a restarted read from a table");
}

#[test]
fn only_a_running_scheduler_whose_holder_renews_is_healthy() {
    let timing = LeaseTiming {
        ttl: Duration::from_millis(3000),
    };
    let a = Assignments::new();
    assert!(!a.healthy(&timing, 10_000));
    a.set_holder(Some(13_000));
    assert!(!a.healthy(&timing, 10_000), "the spec does not say it runs");
    a.set_scheduler(true);
    assert!(a.healthy(&timing, 10_000));
    // Not expired, but a renewal is overdue: the holder may be dead.
    assert!(a.healthy(&timing, 11_600));
    assert!(!a.healthy(&timing, 12_100));
    assert!(!a.healthy(&timing, 14_000));
    a.set_holder(None);
    assert!(!a.healthy(&timing, 10_000));
    a.set_holder(Some(0));
    assert!(
        !a.healthy(&timing, 10_000),
        "a lease that never expires is not renewed"
    );
}

#[tokio::test]
async fn a_change_wakes_whoever_waits_on_it() {
    let a = Assignments::new();
    let mut changes = a.changes();
    a.set_scheduler(true);
    changes.changed().await.unwrap();
    a.set_scheduler(true);
    assert!(!changes.has_changed().unwrap());
    a.set_holder(Some(5));
    assert!(changes.has_changed().unwrap());
    assert_eq!(a.get("w"), (None, 0));
}

#[test]
fn a_group_record_places_its_members_and_a_changed_member_list_places_nobody() {
    let mut f = Followed::default();
    let group = Group::new("g", ["x".to_owned(), "y".to_owned()]);
    let record = Record {
        specs: 1,
        change: Change::Group {
            group: "g".into(),
            members: BTreeMap::from([("x".into(), "a".into()), ("y".into(), "b".into())]),
        },
    };
    f.fold(3, &out(0, &record));
    assert_eq!(f.group_placed("y", &group).unwrap().node, "b");
    assert_eq!(f.group_placed("y", &group).unwrap().offset, 3);
    let other = Group::new("g", ["x".to_owned(), "z".to_owned()]);
    assert_eq!(f.group_placed("x", &other), None);
    let withdrawn = Record {
        specs: 2,
        change: Change::Group {
            group: "g".into(),
            members: BTreeMap::new(),
        },
    };
    f.fold(4, &out(1, &withdrawn));
    assert_eq!(f.group_placed("x", &group), None);
}

#[test]
fn a_node_sees_a_group_complete_only_when_every_member_declares_it() {
    let a = Assignments::new();
    let group = Group::new("g", ["x".to_owned(), "y".to_owned()]);
    a.set_declared("x", Some(group.clone()));
    assert!(!a.complete(&group));
    a.set_declared("y", Some(group.clone()));
    assert!(a.complete(&group));
    a.set_declared("y", None);
    assert!(!a.complete(&group));
}

#[test]
fn a_node_holding_a_group_member_writes_facts_through_a_scheduler_stop() {
    assert!(writes_facts(true, 0));
    assert!(writes_facts(false, 1));
    assert!(!writes_facts(false, 0));
}

#[test]
fn a_return_is_followed_until_a_later_record_about_the_workload() {
    let mut f = Followed::default();
    let back = Record {
        specs: 1,
        change: Change::Return {
            workload: "w".into(),
            node: "n-1".into(),
        },
    };
    f.fold(10, &out(0, &back));
    let returning = Placed {
        returning: true,
        ..placed("n-1", 10)
    };
    assert_eq!(f.table["w"], returning);
    // Once n-1 holds it, a plain assignment ends the return.
    f.fold(11, &out(1, &assign(1, "w", Some("n-1"))));
    assert_eq!(f.table["w"], placed("n-1", 11));
    // A table names the returns still under way.
    let mut with_return = table(2, &[("w", "n-1"), ("v", "n-2")]);
    if let Change::Table { returning, .. } = &mut with_return.change {
        returning.insert("w".into());
    }
    f.fold(12, &out(2, &with_return));
    assert!(f.table["w"].returning);
    assert!(!f.table["v"].returning);
}
