//! Adds to each record what a slower stream last said of the same thing; see
//! README.md.

use std::cell::RefCell;
use std::collections::BTreeMap;

use serde::{Deserialize, Serialize};
use stream_kit::{
    BUCKETS, Given, Rejected, Value, bucket_of, code, json, key_of, output_key, parse, write,
};

wit_bindgen::generate!({
    path: "../../wit/0.6",
    world: "workload",
});

use exports::felixd::workload::settings::{self, Binding, Name, Setting};
use exports::felixd::workload::state;
use exports::felixd::workload::step::{
    self, Addressed, ErrorCode, Input, InputBody, Output, StepError,
};

#[used]
#[unsafe(link_section = "felixd.snapshot")]
static SNAPSHOT_LAYOUT: [u8; 19] = *br#"{"format":"join.1"}"#;

/// The stream whose records go on.
const IN: &str = "in";
/// The stream that is held by key.
const REFERENCE: &str = "reference";

/// Codes of its own, after [`code`]'s.
const NOTHING_KNOWN: u32 = 5;
const TOO_LARGE: u32 = 6;

/// The largest reference record held, as compact JSON. With the most keys it
/// bounds the state, and a snapshot's chunk with it.
const MAX_HELD_BYTES: usize = 4 << 10;

enum Missing {
    Pass,
    Drop,
    Reject,
}

struct Settings {
    key: String,
    reference_key: String,
    /// The field a record gets.
    into: String,
    missing: Missing,
    /// Where a reference record says that its thing is gone.
    gone: String,
    max_keys: usize,
}

impl Settings {
    fn read(mut given: Given) -> Result<Settings, String> {
        let key = given.field("key", "")?;
        if key.is_empty() {
            return Err("set key to where a record names its thing, such as /sku".to_owned());
        }
        let settings = Settings {
            reference_key: given.field("reference-key", &key)?,
            key,
            into: given.text("into", REFERENCE),
            missing: match given.text("missing", "pass").as_str() {
                "pass" => Missing::Pass,
                "drop" => Missing::Drop,
                "reject" => Missing::Reject,
                other => return Err(format!("missing is pass, drop or reject, not {other:?}")),
            },
            gone: given.field("gone", "")?,
            max_keys: given.count("max-keys", 1_000, (1, 5_000))? as usize,
        };
        given.end()?;
        match settings.reference_key.is_empty() || settings.into.is_empty() {
            true => Err("reference-key and into cannot be empty".to_owned()),
            false => Ok(settings),
        }
    }
}

#[derive(Default, Serialize, Deserialize)]
struct Totals {
    joined: u64,
    missed: u64,
}

#[derive(Default)]
struct Held {
    one: Totals,
    /// The newest reference record of each key, as compact JSON: text takes a
    /// fraction of the room that a parsed value does.
    by_key: BTreeMap<String, String>,
    /// What the chunks of a restore under way held.
    restored: Vec<(String, String)>,
}

/// A snapshot is one chunk of [`Totals`] and [`BUCKETS`] chunks of keys, each
/// key always in the same one, so that it rewrites only what changed. Each
/// key and its record follow their lengths, four bytes little-endian: as
/// JSON the records would be escaped and read back, at more than a snapshot
/// may cost.
impl Held {
    fn chunks(&self) -> Vec<Vec<u8>> {
        let mut buckets: [Vec<&str>; BUCKETS] = Default::default();
        for (key, text) in &self.by_key {
            buckets[bucket_of(key)].extend([key.as_str(), text]);
        }
        let mut chunks = vec![write(&self.one)];
        chunks.extend(buckets.iter().map(|held| {
            let bytes = held.iter().map(|text| 4 + text.len()).sum();
            let mut chunk = Vec::with_capacity(bytes);
            for text in held {
                chunk.extend((text.len() as u32).to_le_bytes());
                chunk.extend_from_slice(text.as_bytes());
            }
            chunk
        }));
        chunks
    }

    /// Takes chunk `index` into a fresh state. As in [`stream_kit::Keyed`],
    /// the keys are put in place with the last one.
    fn restore(&mut self, index: u32, chunk: &[u8]) {
        if index == 0 {
            self.one = stream_kit::read(chunk).expect("the first chunk is this layout's");
            return;
        }
        let mut left = chunk;
        while !left.is_empty() {
            let (key, text) = (text(&mut left), text(&mut left));
            self.restored.push((key, text));
        }
        if index as usize == BUCKETS {
            self.by_key = std::mem::take(&mut self.restored).into_iter().collect();
        }
    }
}

/// The next text of a chunk.
fn text(left: &mut &[u8]) -> String {
    let taken = left.split_first_chunk().and_then(|(length, rest)| {
        let (text, rest) = rest.split_at_checked(u32::from_le_bytes(*length) as usize)?;
        *left = rest;
        String::from_utf8(text.to_vec()).ok()
    });
    taken.expect("a chunk of keys is this layout's")
}

thread_local! {
    static SETTINGS: RefCell<Option<Settings>> = const { RefCell::new(None) };
    static STATE: RefCell<Held> = RefCell::default();
    /// The chunks of the snapshot under way.
    static CHUNKS: RefCell<Vec<Vec<u8>>> = const { RefCell::new(Vec::new()) };
}

struct Join;

fn learn(settings: &Settings, held: &mut Held, payload: &[u8]) -> Result<Vec<Output>, Rejected> {
    let record = parse(payload)?;
    let key = key_of(&record, &settings.reference_key)?;
    if !settings.gone.is_empty() && record.pointer(&settings.gone) == Some(&Value::Bool(true)) {
        held.by_key.remove(&key);
        return Ok(Vec::new());
    }
    let text = record.to_string();
    if text.len() > MAX_HELD_BYTES {
        return Err((
            TOO_LARGE,
            format!(
                "a reference record of {} bytes, over {MAX_HELD_BYTES}",
                text.len()
            ),
        ));
    }
    if !held.by_key.contains_key(&key) && held.by_key.len() >= settings.max_keys {
        return Err((
            code::TOO_MANY_KEYS,
            format!("{} reference records are held already", settings.max_keys),
        ));
    }
    held.by_key.insert(key, text);
    Ok(Vec::new())
}

fn join(settings: &Settings, held: &mut Held, payload: &[u8]) -> Result<Vec<Output>, Rejected> {
    let mut record = parse(payload)?;
    let key = key_of(&record, &settings.key)?;
    let output_key = output_key(&record, &settings.key)?;
    let Some(fields) = record.as_object_mut() else {
        return Err((code::NO_FIELD, "not an object".to_owned()));
    };
    let known = match held.by_key.get(&key) {
        Some(text) => {
            held.one.joined += 1;
            parse(text.as_bytes()).expect("it was written as JSON")
        }
        None => {
            match settings.missing {
                Missing::Pass => {}
                Missing::Drop => {
                    held.one.missed += 1;
                    return Ok(Vec::new());
                }
                Missing::Reject => {
                    return Err((NOTHING_KNOWN, "no reference record has its key".to_owned()));
                }
            }
            held.one.missed += 1;
            Value::Null
        }
    };
    fields.insert(settings.into.clone(), known);
    Ok(vec![Output::Record(Addressed {
        name: "out".to_owned(),
        key: output_key,
        payload: write(&record),
    })])
}

impl settings::Guest for Join {
    fn configure(names: Vec<Name>, settings: Vec<Setting>) -> Result<(), String> {
        let read = |wanted: &str| {
            names
                .iter()
                .any(|name| name.name == wanted && name.use_ == Binding::Read)
        };
        if names.len() != 2 || !read(IN) || !read(REFERENCE) {
            return Err(format!("it reads two streams, named {IN} and {REFERENCE}"));
        }
        let given = Given::new(settings.into_iter().map(|s| (s.name, s.value)));
        let given = Settings::read(given)?;
        SETTINGS.set(Some(given));
        Ok(())
    }
}

impl step::Guest for Join {
    fn step(input: Input) -> Result<Vec<Output>, StepError> {
        let InputBody::Record(record) = input.body else {
            return Err(StepError::Poison("join asks for no effects".to_owned()));
        };
        SETTINGS.with_borrow(|settings| {
            let settings = settings.as_ref().expect("the host configures first");
            STATE.with_borrow_mut(|held| {
                let take = match record.name.as_str() {
                    REFERENCE => learn,
                    _ => join,
                };
                take(settings, held, &record.payload)
                    .map_err(|(code, detail)| StepError::Reject(ErrorCode { code, detail }))
            })
        })
    }
}

impl state::Guest for Join {
    fn snapshot() -> u32 {
        let chunks = STATE.with_borrow(Held::chunks);
        let count = chunks.len() as u32;
        CHUNKS.set(chunks);
        count
    }

    fn snapshot_chunk(index: u32) -> Vec<u8> {
        CHUNKS.with_borrow_mut(|chunks| std::mem::take(&mut chunks[index as usize]))
    }

    fn restore(_chunks: u32) {
        STATE.take();
    }

    fn restore_chunk(index: u32, chunk: Vec<u8>) {
        STATE.with_borrow_mut(|held| held.restore(index, &chunk));
    }

    fn inspect() -> String {
        STATE.with_borrow(|held| {
            json!({
                "held": held.by_key.len(),
                "joined": held.one.joined,
                "missed": held.one.missed,
            })
            .to_string()
        })
    }
}

export!(Join);
