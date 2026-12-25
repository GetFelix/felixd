//! Passes a record on once and drops the ones like it for a while; see README.md.

use std::cell::RefCell;
use std::collections::BTreeSet;

use serde::{Deserialize, Serialize};
use stream_kit::{Given, Keyed, Rejected, digest, json, key_of, output_key, parse};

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
static SNAPSHOT_LAYOUT: [u8; 21] = *br#"{"format":"dedupe.1"}"#;

struct Settings {
    same: String,
    key: String,
    /// How long after a record one like it is a duplicate.
    within: u64,
    max_keys: usize,
}

impl Settings {
    fn read(mut given: Given) -> Result<Settings, String> {
        let settings = Settings {
            same: given.field("same", "")?,
            key: given.field("key", "")?,
            within: given.duration("within", "1h")?,
            max_keys: given.count("max-keys", 10_000, (1, 20_000))? as usize,
        };
        given.end()?;
        match settings.within {
            0 => Err("within is at least 1s".to_owned()),
            _ => Ok(settings),
        }
    }
}

#[derive(Default, Serialize, Deserialize)]
struct Totals {
    passed: u64,
    dropped: u64,
    /// Records forgotten before their time, to make room for newer ones.
    forgotten_early: u64,
}

/// The records passed on within the time, by digest, with when each came.
#[derive(Default)]
struct Seen {
    kept: Keyed<Totals, u64>,
    /// The same, oldest first. It is not in the snapshot: the first step
    /// after a restore builds it.
    by_age: BTreeSet<(u64, String)>,
}

/// How many old records one step forgets at most, so that the first record
/// after a long silence does not pay for all of them.
const FORGOTTEN_AT_ONCE: usize = 64;

impl Seen {
    fn forget_oldest(&mut self) {
        if let Some((_, id)) = self.by_age.pop_first() {
            self.kept.by_key.remove(&id);
        }
    }

    /// Whether the record `id` at `at` is the first within the time.
    fn first(&mut self, settings: &Settings, at: u64, id: String) -> bool {
        if self.by_age.len() != self.kept.by_key.len() {
            let ages = self.kept.by_key.iter().map(|(id, at)| (*at, id.clone()));
            self.by_age = ages.collect();
        }
        let over = |since: u64| at.saturating_sub(since) >= settings.within;
        for _ in 0..FORGOTTEN_AT_ONCE {
            match self.by_age.first() {
                Some((since, _)) if over(*since) => self.forget_oldest(),
                _ => break,
            }
        }
        match self.kept.by_key.get(&id) {
            Some(since) if !over(*since) => return false,
            Some(since) => {
                let old = (*since, id.clone());
                self.by_age.remove(&old);
            }
            None => {
                while self.by_age.len() >= settings.max_keys {
                    if self.by_age.first().is_some_and(|(since, _)| !over(*since)) {
                        self.kept.one.forgotten_early += 1;
                    }
                    self.forget_oldest();
                }
            }
        }
        self.kept.by_key.insert(id.clone(), at);
        self.by_age.insert((at, id));
        true
    }
}

thread_local! {
    static SETTINGS: RefCell<Option<Settings>> = const { RefCell::new(None) };
    static STATE: RefCell<Seen> = RefCell::default();
    /// The chunks of the snapshot under way.
    static CHUNKS: RefCell<Vec<Vec<u8>>> = const { RefCell::new(Vec::new()) };
}

struct Dedupe;

fn take(
    settings: &Settings,
    seen: &mut Seen,
    at: u64,
    payload: Vec<u8>,
) -> Result<Vec<Output>, Rejected> {
    let record = parse(&payload)?;
    let id = match settings.same.as_str() {
        "" => digest(&payload),
        field => digest(key_of(&record, field)?.as_bytes()),
    };
    let key = output_key(&record, &settings.key)?;
    if !seen.first(settings, at, id) {
        seen.kept.one.dropped += 1;
        return Ok(Vec::new());
    }
    seen.kept.one.passed += 1;
    Ok(vec![Output::Record(Addressed {
        name: "out".to_owned(),
        key,
        payload,
    })])
}

impl settings::Guest for Dedupe {
    fn configure(settings: Vec<Setting>) -> Result<(), String> {
        let given = Given::new(settings.into_iter().map(|s| (s.name, s.value)));
        let given = Settings::read(given)?;
        SETTINGS.set(Some(given));
        Ok(())
    }
}

impl step::Guest for Dedupe {
    fn step(input: Input) -> Result<Vec<Output>, StepError> {
        let InputBody::Record(record) = input.body else {
            return Err(StepError::Poison("dedupe asks for no effects".to_owned()));
        };
        SETTINGS.with_borrow(|settings| {
            let settings = settings.as_ref().expect("the host configures first");
            STATE.with_borrow_mut(|state| {
                take(settings, state, input.timestamp_micros, record.payload)
                    .map_err(|(code, detail)| StepError::Reject(ErrorCode { code, detail }))
            })
        })
    }
}

impl state::Guest for Dedupe {
    fn snapshot() -> u32 {
        let chunks = STATE.with_borrow(|state| state.kept.chunks());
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
        STATE.with_borrow_mut(|state| state.kept.restore(index, &chunk));
    }

    fn inspect() -> String {
        STATE.with_borrow(|state| {
            json!({
                "passed": state.kept.one.passed,
                "dropped": state.kept.one.dropped,
                "remembered": state.kept.by_key.len(),
                "forgotten-early": state.kept.one.forgotten_early,
            })
            .to_string()
        })
    }
}

export!(Dedupe);
