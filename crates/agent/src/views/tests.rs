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

    async fn read(&mut self, from: u64, end: u64) -> Result<Vec<(u64, Vec<u8>)>> {
        Ok((from..end)
            .map(|offset| (offset, self.stream[offset as usize].clone()))
            .collect())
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
        .get(&views::entry_key("names", key))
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
    let cursor = &fake.cache[&views::cursor_key("names")].0;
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
    fake.cache.remove(&views::cursor_key("names"));
    caught_up(&mut fake).await;
    for key in ["k", "gone"] {
        let key = views::entry_key("names", key);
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
            views::entry_key("names", "k"),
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
        stream: (0..(PAGE + 3))
            .map(|i| entry("entry", &format!("k{}", i % 5), &i.to_string()))
            .collect(),
        race: Some((views::cursor_key("names"), Cursor { next: 2 }.encode())),
        ..Fake::default()
    };
    // The first pass loses the cursor to the other holder's write.
    assert!(!pass(&mut fake, "names", "entry").await.unwrap());
    caught_up(&mut fake).await;
    let cursor = &fake.cache[&views::cursor_key("names")].0;
    assert_eq!(Cursor::decode(cursor).unwrap().next, PAGE + 3);
    let last = PAGE + 2;
    assert_eq!(
        value(&fake, &format!("k{}", last % 5)),
        Some(Value::Payload(last.to_string().into_bytes()))
    );
}
