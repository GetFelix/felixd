//! Passes a record on when what it says of its thing has changed; see README.md.

use std::cell::RefCell;

use serde::{Deserialize, Serialize};
use stream_kit::{
    Bits, Given, Keyed, Rejected, Value, code, digest, json, key_of, number_of, output_key, parse,
    write,
};

wit_bindgen::generate!({
    path: "../../wit/0.5",
    world: "workload",
});

use exports::felixd::workload::settings::{self, Setting};
use exports::felixd::workload::state;
use exports::felixd::workload::step::{
    self, Addressed, ErrorCode, Input, InputBody, Output, StepError,
};

#[used]
#[unsafe(link_section = "felixd.snapshot")]
static SNAPSHOT_LAYOUT: [u8; 22] = *br#"{"format":"changes.1"}"#;

struct Settings {
    key: String,
    value: String,
    /// How far a number must have moved. Without it any difference counts.
    by: Option<f64>,
    max_keys: usize,
}

impl Settings {
    fn read(mut given: Given) -> Result<Settings, String> {
        let settings = Settings {
            key: given.field("key", "")?,
            value: given.field("value", "")?,
            by: given.number("by")?,
            max_keys: given.count("max-keys", 1_000, (1, 10_000))? as usize,
        };
        given.end()?;
        match settings.by {
            Some(by) if by <= 0.0 => Err("by is more than 0".to_owned()),
            _ => Ok(settings),
        }
    }

    fn said(&self, record: &Value) -> Result<Said, Rejected> {
        if self.by.is_some() {
            return Ok(Said::Number(Bits(number_of(record, &self.value)?)));
        }
        let value = record
            .pointer(&self.value)
            .ok_or_else(|| (code::NO_FIELD, format!("nothing at {}", self.value)))?;
        Ok(Said::Digest(digest(&write(value))))
    }

    fn changed(&self, was: &Said, is: &Said) -> bool {
        match (self.by, was, is) {
            (Some(by), Said::Number(was), Said::Number(is)) => (is.0 - was.0).abs() >= by,
            (None, Said::Digest(was), Said::Digest(is)) => was != is,
            // The settings changed in between.
            _ => true,
        }
    }
}

/// What the last record passed on for a key said.
#[derive(Serialize, Deserialize)]
enum Said {
    Number(Bits),
    Digest(String),
}

#[derive(Default, Serialize, Deserialize)]
struct Totals {
    passed: u64,
    dropped: u64,
}

thread_local! {
    static SETTINGS: RefCell<Option<Settings>> = const { RefCell::new(None) };
    static STATE: RefCell<Keyed<Totals, Said>> = RefCell::default();
    /// The chunks of the snapshot under way.
    static CHUNKS: RefCell<Vec<Vec<u8>>> = const { RefCell::new(Vec::new()) };
}

struct Changes;

fn take(
    settings: &Settings,
    state: &mut Keyed<Totals, Said>,
    payload: Vec<u8>,
) -> Result<Vec<Output>, Rejected> {
    let record = parse(&payload)?;
    let key = key_of(&record, &settings.key)?;
    let said = settings.said(&record)?;
    match state.by_key.get(&key) {
        Some(was) if !settings.changed(was, &said) => {
            state.one.dropped += 1;
            return Ok(Vec::new());
        }
        None if state.by_key.len() >= settings.max_keys => {
            return Err((
                code::TOO_MANY_KEYS,
                format!("{} keys are held already", settings.max_keys),
            ));
        }
        _ => {}
    }
    state.by_key.insert(key, said);
    state.one.passed += 1;
    Ok(vec![Output::Record(Addressed {
        name: "out".to_owned(),
        key: output_key(&record, &settings.key)?,
        payload,
    })])
}

impl settings::Guest for Changes {
    fn configure(settings: Vec<Setting>) -> Result<(), String> {
        let given = Given::new(settings.into_iter().map(|s| (s.name, s.value)));
        let given = Settings::read(given)?;
        SETTINGS.set(Some(given));
        Ok(())
    }
}

impl step::Guest for Changes {
    fn step(input: Input) -> Result<Vec<Output>, StepError> {
        let InputBody::Record(record) = input.body else {
            return Err(StepError::Poison("changes asks for no effects".to_owned()));
        };
        SETTINGS.with_borrow(|settings| {
            let settings = settings.as_ref().expect("the host configures first");
            STATE.with_borrow_mut(|state| {
                take(settings, state, record.payload)
                    .map_err(|(code, detail)| StepError::Reject(ErrorCode { code, detail }))
            })
        })
    }
}

impl state::Guest for Changes {
    fn snapshot() -> u32 {
        let chunks = STATE.with_borrow(|state| state.chunks());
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
        STATE.with_borrow_mut(|state| state.restore(index, &chunk));
    }

    fn inspect() -> String {
        STATE.with_borrow(|state| {
            json!({
                "keys": state.by_key.len(),
                "passed": state.one.passed,
                "dropped": state.one.dropped,
            })
            .to_string()
        })
    }
}

export!(Changes);
