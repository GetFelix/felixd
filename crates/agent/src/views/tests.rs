use std::collections::BTreeMap;

use felixd_core::output::{self, Addressed, OutputHeader};

use super::*;

/// A cache and an output stream in memory.
#[derive(Default)]
struct Fake {
    cache: BTreeMap<String, (Vec<u8>, u64)>,
    stream: Vec<Vec<u8>>,
    /// Before the next conditional write, another holder writes this.
    race: Option<(String, Vec<u8>)>,
    /// The oldest offset the stream still holds.
    oldest: u64,
    /// The most records a read gives, all it is asked for when zero.
    page: u64,
    /// Offsets with no record.
    hole: std::ops::Range<u64>,
}

impl Store for Fake {
    async fn get(&mut self, key: &str) -> Result<Option<(Vec<u8>, u64)>> {
        Ok(self.cache.get(key).cloned())
    }

    async fn put_if(&mut self, key: &str, value: Vec<u8>, version: Option<u64>) -> Result<bool> {
        if let Some((raced, written)) = self.race.take() {
            let next = self.cache.get(&raced).map_or(1, |(_, v)| v + 1);
            self.cache.insert(raced, (written, next));
        }
        if self.cache.get(key).map(|(_, v)| *v) != version {
            return Ok(false);
        }
        let next = version.map_or(1, |v| v + 1);
        self.cache.insert(key.to_owned(), (value, next));
        Ok(true)
    }

    async fn tail(&mut self) -> Result<u64> {
        Ok(self.stream.len() as u64)
    }

    async fn read(&mut self, from: u64, end: u64) -> Result<Page> {
        if from < self.oldest {
            let trimmed = Trimmed {
                stream: "wl.names.out".to_owned(),
                requested: from,
                oldest: self.oldest,
            };
            return past_the_trim(trimmed.into(), from);
        }
        // As Felix does, a read among offsets with no record gives where the
        // next one is.
        if self.hole.contains(&from) {
            return Ok((Vec::new(), end.min(self.hole.end)));
        }
        let end = match self.page {
            0 => end,
            page => end.min(from + page),
        };
        let records = (from..end)
            .map(|offset| (offset, self.stream[offset as usize].clone()))
            .collect();
        Ok((records, end))
    }
}

fn entry(name: &str, key: &str, payload: &str) -> Vec<u8> {
    output::encode_addressed(
        OutputHeader {
            input_offset: 0,
            index: 0,
        },
        1,
        Addressed {
            name,
            key: Some(key.as_bytes()),
            payload: payload.as_bytes(),
        },
    )
    .unwrap()
}

fn value(fake: &Fake, key: &str) -> Option<Value> {
    fake.cache
        .get(&views::entry_key("names", "entry", key))
        .map(|(bytes, _)| Entry::decode(bytes).unwrap().value)
}

async fn caught_up(fake: &mut Fake) {
    while !pass(fake, "names", "entry").await.unwrap() {}
}

#[tokio::test]
async fn the_latest_output_of_each_key_is_kept_and_an_empty_one_deletes() {
    let mut fake = Fake {
        stream: vec![
            output::encode_claim(1, "n1"),
            entry("entry", "/svc/orders", "a"),
            entry("out", "/svc/orders", "not the view's"),
            entry("entry", "/svc/prices", "b"),
            entry("entry", "/svc/orders", "c"),
            entry("entry", "/svc/prices", ""),
        ],
        ..Fake::default()
    };
    caught_up(&mut fake).await;
    assert_eq!(
        value(&fake, "/svc/orders"),
        Some(Value::Payload(b"c".to_vec()))
    );
    assert_eq!(value(&fake, "/svc/prices"), Some(Value::Deleted));
    let cursor = &fake.cache[&views::cursor_key("names", "entry")].0;
    assert_eq!(Cursor::decode(cursor).unwrap().next, 6);
    // Nothing else is written: no entry for another name's output.
    assert_eq!(fake.cache.len(), 3);
}

#[tokio::test]
async fn folding_again_from_an_older_cursor_changes_nothing() {
    let mut fake = Fake {
        stream: vec![
            entry("entry", "k", "old"),
            entry("entry", "k", "new"),
            entry("entry", "gone", "x"),
            entry("entry", "gone", ""),
        ],
        ..Fake::default()
    };
    caught_up(&mut fake).await;
    let folded = fake.cache.clone();
    // A holder that read the cursor before any of this folds it all again.
    fake.cache.remove(&views::cursor_key("names", "entry"));
    caught_up(&mut fake).await;
    for key in ["k", "gone"] {
        let key = views::entry_key("names", "entry", key);
        assert_eq!(fake.cache[&key].0, folded[&key].0, "{key}");
    }
    assert_eq!(value(&fake, "k"), Some(Value::Payload(b"new".to_vec())));
    assert_eq!(value(&fake, "gone"), Some(Value::Deleted));
}

#[tokio::test]
async fn a_later_entry_another_holder_wrote_first_is_kept() {
    let mut fake = Fake {
        stream: vec![entry("entry", "k", "mine")],
        race: Some((
            views::entry_key("names", "entry", "k"),
            Entry {
                at: 7,
                value: Value::Payload(b"theirs".to_vec()),
            }
            .encode(),
        )),
        ..Fake::default()
    };
    caught_up(&mut fake).await;
    assert_eq!(value(&fake, "k"), Some(Value::Payload(b"theirs".to_vec())));
}

#[tokio::test]
async fn a_cursor_another_holder_moved_is_read_again() {
    let mut fake = Fake {
        stream: (0..303u64)
            .map(|i| entry("entry", &format!("k{}", i % 5), &i.to_string()))
            .collect(),
        race: Some((
            views::cursor_key("names", "entry"),
            Cursor { next: 2 }.encode(),
        )),
        ..Fake::default()
    };
    // The first pass loses the cursor to the other holder's write.
    assert!(!pass(&mut fake, "names", "entry").await.unwrap());
    caught_up(&mut fake).await;
    let cursor = &fake.cache[&views::cursor_key("names", "entry")].0;
    assert_eq!(Cursor::decode(cursor).unwrap().next, 303);
    let last = 302;
    assert_eq!(
        value(&fake, &format!("k{}", last % 5)),
        Some(Value::Payload(last.to_string().into_bytes()))
    );
}

/// Felix ends a page early when its records are large. The view goes on from
/// where the page ended, not from where it was asked to.
#[tokio::test]
async fn a_page_cut_short_skips_nothing() {
    let mut fake = Fake {
        stream: (0..5)
            .map(|i| entry("entry", &format!("k{i}"), "x"))
            .collect(),
        page: 2,
        ..Fake::default()
    };
    assert!(!pass(&mut fake, "names", "entry").await.unwrap());
    caught_up(&mut fake).await;
    for i in 0..5 {
        assert!(value(&fake, &format!("k{i}")).is_some(), "k{i}");
    }
}

#[tokio::test]
async fn offsets_with_no_record_are_passed_over_at_once() {
    let mut fake = Fake {
        stream: vec![entry("entry", "k", "x"); 5001],
        hole: 1..5000,
        page: 1,
        ..Fake::default()
    };
    // The record before them, the offsets, and the one after.
    assert!(!pass(&mut fake, "names", "entry").await.unwrap());
    assert!(!pass(&mut fake, "names", "entry").await.unwrap());
    assert!(pass(&mut fake, "names", "entry").await.unwrap());
}

/// A view asked for once the head of the output stream is trimmed starts at
/// what is left, rather than failing on the trimmed part for good.
#[tokio::test]
async fn a_view_of_a_trimmed_stream_starts_at_its_head() {
    let mut fake = Fake {
        stream: vec![
            entry("entry", "a", "1"),
            entry("entry", "b", "2"),
            entry("entry", "a", "3"),
        ],
        oldest: 2,
        ..Fake::default()
    };
    caught_up(&mut fake).await;
    assert_eq!(value(&fake, "a"), Some(Value::Payload(b"3".to_vec())));
    assert_eq!(value(&fake, "b"), None);
    assert!(past_the_trim(anyhow::anyhow!("away"), 0).is_err());
}

/// A spec that comes to name other outputs folds those from the start, and
/// leaves the view before as it was.
#[tokio::test]
async fn another_name_is_another_view() {
    let mut fake = Fake {
        stream: vec![entry("price", "eur", "1"), entry("entry", "eur", "2")],
        ..Fake::default()
    };
    caught_up(&mut fake).await;
    while !pass(&mut fake, "names", "price").await.unwrap() {}
    assert_eq!(value(&fake, "eur"), Some(Value::Payload(b"2".to_vec())));
    let (price, _) = &fake.cache[&views::entry_key("names", "price", "eur")];
    assert_eq!(
        Entry::decode(price).unwrap().value,
        Value::Payload(b"1".to_vec())
    );
}
