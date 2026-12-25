//! Says when a reading goes over or under a limit and stays there, and when
//! it is back; see README.md.

use std::cell::RefCell;

use serde::{Deserialize, Serialize};
use stream_kit::{Given, Keyed, Rejected, code, json, key_of, number_of, parse, time, write};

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
static SNAPSHOT_LAYOUT: [u8; 24] = *br#"{"format":"threshold.1"}"#;

struct Limits {
    value: String,
    key: String,
    above: Option<f64>,
    below: Option<f64>,
    /// How long a reading stays past a limit before it is an alert.
    hold: u64,
    max_keys: usize,
}

impl Limits {
    fn read(mut given: Given) -> Result<Limits, String> {
        let limits = Limits {
            value: given.field("value", "/value")?,
            key: given.field("key", "")?,
            above: given.number("above")?,
            below: given.number("below")?,
            hold: given.duration("for", "0s")?,
            max_keys: given.count("max-keys", 1_000, (1, 10_000))? as usize,
        };
        given.end()?;
        match (limits.above, limits.below) {
            (None, None) => Err("set above, below or both".to_owned()),
            (Some(above), Some(below)) if above < below => Err(format!(
                "every reading is an alert: above is {above} and below is {below}"
            )),
            _ => Ok(limits),
        }
    }

    /// The limit `value` is past, if it is past one.
    fn past(&self, value: f64) -> Option<f64> {
        let above = self.above.filter(|limit| value > *limit);
        above.or(self.below.filter(|limit| value < *limit))
    }
}

/// A key whose last reading was past a limit. One that is not takes no room.
#[derive(Serialize, Deserialize)]
struct Past {
    /// When the first reading of this stretch was appended.
    since: u64,
    alerted: bool,
}

#[derive(Default, Serialize, Deserialize)]
struct Totals {
    alerts: u64,
}

thread_local! {
    static LIMITS: RefCell<Option<Limits>> = const { RefCell::new(None) };
    static STATE: RefCell<Keyed<Totals, Past>> = RefCell::default();
    /// The chunks of the snapshot under way.
    static CHUNKS: RefCell<Vec<Vec<u8>>> = const { RefCell::new(Vec::new()) };
}

struct Threshold;

/// What is written when a key goes past a limit for long enough, `alert`,
/// and when it is back, `ok`.
#[derive(Serialize)]
struct Alert<'a> {
    key: &'a str,
    state: &'a str,
    value: f64,
    limit: Option<f64>,
    since: String,
    at: String,
}

fn alert(key: &str, state: &str, value: f64, limit: Option<f64>, since: u64, at: u64) -> Output {
    let alert = Alert {
        key,
        state,
        value,
        limit,
        since: time(since),
        at: time(at),
    };
    Output::Record(Addressed {
        name: "alert".to_owned(),
        key: Some(key.as_bytes().to_vec()),
        payload: write(&alert),
    })
}

fn take(
    limits: &Limits,
    state: &mut Keyed<Totals, Past>,
    at: u64,
    payload: &[u8],
) -> Result<Vec<Output>, Rejected> {
    let record = parse(payload)?;
    let key = key_of(&record, &limits.key)?;
    let value = number_of(&record, &limits.value)?;
    let Some(limit) = limits.past(value) else {
        return Ok(match state.by_key.remove(&key) {
            Some(past) if past.alerted => {
                vec![alert(&key, "ok", value, None, past.since, at)]
            }
            _ => Vec::new(),
        });
    };
    if !state.by_key.contains_key(&key) && state.by_key.len() >= limits.max_keys {
        return Err((
            code::TOO_MANY_KEYS,
            format!("{} keys are past their limit already", limits.max_keys),
        ));
    }
    let past = state.by_key.entry(key.clone()).or_insert(Past {
        since: at,
        alerted: false,
    });
    if past.alerted || at.saturating_sub(past.since) < limits.hold {
        return Ok(Vec::new());
    }
    past.alerted = true;
    state.one.alerts += 1;
    Ok(vec![alert(
        &key,
        "alert",
        value,
        Some(limit),
        past.since,
        at,
    )])
}

impl settings::Guest for Threshold {
    fn configure(settings: Vec<Setting>) -> Result<(), String> {
        let given = Given::new(settings.into_iter().map(|s| (s.name, s.value)));
        let limits = Limits::read(given)?;
        LIMITS.set(Some(limits));
        Ok(())
    }
}

impl step::Guest for Threshold {
    fn step(input: Input) -> Result<Vec<Output>, StepError> {
        let InputBody::Record(record) = input.body else {
            return Err(StepError::Poison(
                "threshold asks for no effects".to_owned(),
            ));
        };
        LIMITS.with_borrow(|limits| {
            let limits = limits.as_ref().expect("the host configures first");
            STATE.with_borrow_mut(|state| {
                take(limits, state, input.timestamp_micros, &record.payload)
                    .map_err(|(code, detail)| StepError::Reject(ErrorCode { code, detail }))
            })
        })
    }
}

impl state::Guest for Threshold {
    fn snapshot() -> u32 {
        let chunks = STATE.with_borrow(Keyed::chunks);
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
            let alerting = state.by_key.values().filter(|past| past.alerted).count();
            json!({
                "alerting": alerting,
                "past-limit": state.by_key.len(),
                "alerts": state.one.alerts,
            })
            .to_string()
        })
    }
}

export!(Threshold);
