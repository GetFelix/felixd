use std::collections::VecDeque;

use super::*;

/// A feed served page by page, with the rules and appends kept.
#[derive(Default)]
struct Fake {
    pages: VecDeque<Page>,
    /// The `since` of each page read.
    read_from: Vec<u64>,
    appended: Vec<Revocation>,
    /// The records appended to the rules stream.
    rules_appended: Vec<Rules>,
    /// The records handed to admission on `sys.intake`.
    forwarded: Vec<Vec<u8>>,
    /// Admission names no copiers, so nothing is handed to it.
    not_forwarding: bool,
    /// The grants `rules` answers, one per subject; one for `p:bob` unless
    /// set.
    subjects: Option<Vec<String>>,
    /// Refuse the next append, as when another copier got there first.
    refuse: bool,
}

impl Ends for Fake {
    async fn page(&mut self, since: u64) -> Result<Page> {
        self.read_from.push(since);
        Ok(self.pages.pop_front().unwrap_or(Page {
            items: Vec::new(),
            next_seq: since,
        }))
    }

    async fn rules(&mut self) -> Result<(Vec<Grant>, Vec<Assignment>)> {
        let subjects = self
            .subjects
            .clone()
            .unwrap_or_else(|| vec!["p:bob".to_owned()]);
        Ok((
            subjects
                .into_iter()
                .map(|subject| Grant {
                    subject,
                    object: "stream:t/ns/in".to_owned(),
                    action: "stream.subscribe".to_owned(),
                })
                .collect(),
            Vec::new(),
        ))
    }

    async fn append(&mut self, record: Vec<u8>, tail: u64) -> Result<Option<u64>> {
        if std::mem::take(&mut self.refuse) {
            return Ok(None);
        }
        assert_eq!(tail, self.appended.len() as u64, "appends at the tail");
        self.appended.push(Revocation::decode(&record).unwrap());
        Ok(Some(tail))
    }

    async fn forward(&mut self, record: Vec<u8>) -> Result<()> {
        self.forwarded.push(record);
        Ok(())
    }

    fn forwarding(&self) -> bool {
        !self.not_forwarding
    }

    async fn append_rules(&mut self, record: Vec<u8>, tail: u64) -> Result<Option<u64>> {
        if std::mem::take(&mut self.refuse) {
            return Ok(None);
        }
        assert_eq!(
            tail,
            self.rules_appended.len() as u64,
            "appends at the tail"
        );
        self.rules_appended.push(Rules::decode(&record).unwrap());
        Ok(Some(tail))
    }
}

fn row(seq: u64, tenant: &str, principal: &str) -> Row {
    Row {
        seq,
        tenant_id: tenant.to_owned(),
        principal_id: principal.to_owned(),
        revoked_at: 100,
    }
}

fn copier() -> Copier {
    Copier {
        feed: Feed::Tenant,
        since: 0,
        tail: 0,
    }
}

/// A page of only other tenants' rows comes back empty while `next_seq`
/// moves on; the copier reads on and copies this tenant's row after it.
#[tokio::test]
async fn a_page_of_other_tenants_rows_is_not_the_end_of_the_feed() {
    let mut fake = Fake {
        pages: VecDeque::from([
            Page {
                items: vec![row(0, "other", "p:x"), row(1, "other", "p:y")],
                next_seq: 2,
            },
            Page {
                items: vec![row(2, "t", "p:bob")],
                next_seq: 3,
            },
        ]),
        ..Fake::default()
    };
    let mut copier = copier();
    copier.walk(&mut fake, "t").await.unwrap();
    assert_eq!(fake.appended.len(), 1);
    assert_eq!(fake.appended[0].principal, "p:bob");
    assert_eq!(fake.appended[0].seq, 2);
    assert_eq!(fake.appended[0].grants.len(), 1);
    // It read on from each page's end, and stopped once nothing moved.
    assert_eq!(fake.read_from, [0, 2, 3]);
    assert_eq!((copier.since, copier.tail), (3, 1));
}

/// A refused append stops the walk where the last landed one left it, so a
/// new start reads what landed and copies nothing twice.
#[tokio::test]
async fn a_refused_append_leaves_the_copier_after_the_last_landed_row() {
    let mut fake = Fake {
        pages: VecDeque::from([Page {
            items: vec![row(4, "t", "p:a"), row(5, "t", "p:b")],
            next_seq: 6,
        }]),
        ..Fake::default()
    };
    let mut copier = copier();
    copier.since = 4;
    // The first lands; the second is refused.
    struct Second(Fake);
    impl Ends for Second {
        async fn page(&mut self, since: u64) -> Result<Page> {
            self.0.page(since).await
        }
        async fn rules(&mut self) -> Result<(Vec<Grant>, Vec<Assignment>)> {
            self.0.rules().await
        }
        async fn append(&mut self, record: Vec<u8>, tail: u64) -> Result<Option<u64>> {
            if !self.0.appended.is_empty() {
                self.0.refuse = true;
            }
            self.0.append(record, tail).await
        }
        async fn append_rules(&mut self, record: Vec<u8>, tail: u64) -> Result<Option<u64>> {
            self.0.append_rules(record, tail).await
        }
        async fn forward(&mut self, record: Vec<u8>) -> Result<()> {
            self.0.forward(record).await
        }
        fn forwarding(&self) -> bool {
            self.0.forwarding()
        }
    }
    let mut second = Second(std::mem::take(&mut fake));
    assert!(copier.walk(&mut second, "t").await.is_err());
    assert_eq!(second.0.appended.len(), 1);
    assert_eq!((copier.since, copier.tail), (5, 1));
}

/// A copier goes on after the last record's row, and copies the row again
/// when a holder before it stopped within the row's records.
#[test]
fn a_set_of_records_cut_short_is_copied_again() {
    let mut last = Revocation::of(7, "p:bob", 100, &[], &[]);
    assert_eq!(after(None), 0);
    assert_eq!(after(Some(&last)), 8);
    (last.part, last.parts) = (2, 3);
    assert_eq!(after(Some(&last)), 7);
    last.part = 3;
    assert_eq!(after(Some(&last)), 8);
}

/// Past the feed's end, as after Felix's metadata is restored, Felix answers
/// from the start of the feed and `next_seq` goes down. The copier takes it as
/// given: it copies the rows it is given and reads on from there, rather
/// than waiting for the feed to pass where it was.
#[tokio::test]
async fn a_feed_that_goes_back_is_followed_from_where_it_now_ends() {
    let mut fake = Fake {
        pages: VecDeque::from([
            // Asked from 50, Felix answers from its start.
            Page {
                items: vec![row(0, "other", "p:x")],
                next_seq: 1,
            },
            Page {
                items: vec![row(1, "t", "p:bob")],
                next_seq: 2,
            },
        ]),
        ..Fake::default()
    };
    let mut first = copier();
    first.since = 50;
    first.walk(&mut fake, "t").await.unwrap();
    assert_eq!(fake.appended.len(), 1);
    assert_eq!(fake.appended[0].seq, 1);
    assert_eq!(fake.read_from, [50, 1, 2]);
    assert_eq!(first.since, 2);

    // An empty feed after the restore: the copier waits at its start.
    let mut empty = Fake {
        pages: VecDeque::from([Page {
            items: Vec::new(),
            next_seq: 0,
        }]),
        ..Fake::default()
    };
    let mut restarted = copier();
    restarted.since = 7;
    restarted.walk(&mut empty, "t").await.unwrap();
    assert_eq!(empty.read_from, [7, 0]);
    assert_eq!(restarted.since, 0);
}

/// The rules are copied when they change, not on every poll, and a copy too
/// large for one record goes as its parts, each at the tail.
#[tokio::test]
async fn the_rules_are_copied_when_they_change() {
    let mut fake = Fake::default();
    let mut rules = RulesCopier {
        last: None,
        forwarded: None,
        tail: 0,
    };
    assert!(rules.sync(&mut fake, "t", "ns").await.unwrap());
    assert!(!rules.sync(&mut fake, "t", "ns").await.unwrap());
    assert_eq!(fake.rules_appended.len(), 1);
    assert_eq!(fake.rules_appended[0].tenant, "t");
    // The ledger first, then admission, told where the copy landed.
    assert_eq!(fake.forwarded, [handed(&fake.rules_appended[0], 0)]);

    fake.subjects = Some(
        (0..60_000)
            .map(|i| format!("p:someone-with-a-long-name-{i}"))
            .collect(),
    );
    assert!(rules.sync(&mut fake, "t", "ns").await.unwrap());
    let parts = &fake.rules_appended[1..];
    assert!(parts.len() > 1, "{}", parts.len());
    assert!(
        parts
            .iter()
            .all(|p| p.hash == parts[0].hash && p.parts as usize == parts.len())
    );
    assert_eq!(rules.tail, fake.rules_appended.len() as u64);
    assert!(!rules.sync(&mut fake, "t", "ns").await.unwrap());

    // A refused append leaves the copy to be written again whole, and hands
    // admission nothing: a holder that lost the ledger to another can't put
    // its copy before the other's.
    let handed_before = fake.forwarded.len();
    fake.subjects = None;
    fake.refuse = true;
    assert!(rules.sync(&mut fake, "t", "ns").await.is_err());
    assert_eq!(rules.last, None);
    assert_eq!(fake.forwarded.len(), handed_before);
}

/// The record admission is handed for `record`, which landed at `at`.
fn handed(record: &Rules, at: u64) -> Vec<u8> {
    let mut record = record.clone();
    record.at = Some(at);
    record.encode()
}

/// While admission names no copiers nothing is handed to it; once it does,
/// the current copy is, though the ledger already has it, and only once.
#[tokio::test]
async fn the_current_copy_is_handed_to_admission_once_it_takes_copies() {
    let mut fake = Fake {
        not_forwarding: true,
        ..Fake::default()
    };
    let mut rules = RulesCopier {
        last: None,
        forwarded: None,
        tail: 0,
    };
    assert!(rules.sync(&mut fake, "t", "ns").await.unwrap());
    assert!(fake.forwarded.is_empty());
    fake.not_forwarding = false;
    assert!(!rules.sync(&mut fake, "t", "ns").await.unwrap());
    assert_eq!(fake.forwarded, [handed(&fake.rules_appended[0], 0)]);
    assert_eq!(fake.rules_appended.len(), 1, "the ledger has it once");
    assert!(!rules.sync(&mut fake, "t", "ns").await.unwrap());
    assert_eq!(fake.forwarded.len(), 1);
}
