//! The count, mean, least and most of a number, per key and stretch of time;
//! see README.md.

use std::cell::RefCell;

use serde::{Deserialize, Serialize};
use stream_kit::{Bits, Given, Keyed, Rejected, code, json, key_of, number_of, parse, time, write};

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
static SNAPSHOT_LAYOUT: [u8; 22] = *br#"{"format":"summary.1"}"#;

struct Plan {
    value: String,
    key: String,
    every: u64,
    max_keys: usize,
}

impl Plan {
    fn read(mut given: Given) -> Result<Plan, String> {
        let plan = Plan {
            value: given.field("value", "/value")?,
            key: given.field("key", "")?,
            every: given.duration("every", "1m")?,
            max_keys: given.count("max-keys", 1_000, (1, 2_500))? as usize,
        };
        given.end()?;
        if plan.every == 0 {
            return Err("every is at least 1s".to_owned());
        }
        Ok(plan)
    }
}

/// The stretch being counted, from `from` up to `to`. It keeps its own end,
/// so one opened under an older `every` closes when it was going to.
#[derive(Default, Serialize, Deserialize)]
struct Open {
    from: u64,
    to: u64,
    closed: u64,
}

#[derive(Serialize, Deserialize)]
struct Seen {
    count: u64,
    sum: Bits,
    min: Bits,
    max: Bits,
}

thread_local! {
    static PLAN: RefCell<Option<Plan>> = const { RefCell::new(None) };
    static STATE: RefCell<Keyed<Open, Seen>> = RefCell::default();
    /// The chunks of the snapshot under way.
    static CHUNKS: RefCell<Vec<Vec<u8>>> = const { RefCell::new(Vec::new()) };
}

struct Summary;

/// One key's stretch, as it is written.
#[derive(Serialize)]
struct Closed<'a> {
    key: &'a str,
    from: &'a str,
    to: &'a str,
    count: u64,
    mean: f64,
    min: f64,
    max: f64,
}

/// Every key's summary of the stretch `state` has open, by key.
fn close(state: &Keyed<Open, Seen>) -> Vec<Output> {
    let (from, to) = (time(state.one.from), time(state.one.to));
    let summary = |(key, seen): (&String, &Seen)| {
        let closed = Closed {
            key,
            from: &from,
            to: &to,
            count: seen.count,
            mean: seen.sum.0 / seen.count as f64,
            min: seen.min.0,
            max: seen.max.0,
        };
        Output::Record(Addressed {
            name: "summary".to_owned(),
            key: Some(key.as_bytes().to_vec()),
            payload: write(&closed),
        })
    };
    state.by_key.iter().map(summary).collect()
}

fn take(
    plan: &Plan,
    state: &mut Keyed<Open, Seen>,
    at: u64,
    payload: &[u8],
) -> Result<Vec<Output>, Rejected> {
    let record = parse(payload)?;
    let key = key_of(&record, &plan.key)?;
    let value = number_of(&record, &plan.value)?;
    let mut closed = Vec::new();
    // A record appended before the open stretch, as after a broker's clock
    // steps back, counts in it: that one is not written yet.
    if at >= state.one.to {
        closed = close(state);
        state.by_key.clear();
        state.one.closed += u64::from(!closed.is_empty());
        state.one.from = at - at % plan.every;
        state.one.to = state.one.from + plan.every;
    }
    // Only while a stretch is open: the first record of one always fits.
    if !state.by_key.contains_key(&key) && state.by_key.len() >= plan.max_keys {
        return Err((
            code::TOO_MANY_KEYS,
            format!("{} keys are counted already", plan.max_keys),
        ));
    }
    let seen = state.by_key.entry(key).or_insert(Seen {
        count: 0,
        sum: Bits(0.0),
        min: Bits(value),
        max: Bits(value),
    });
    seen.count += 1;
    seen.sum.0 += value;
    seen.min.0 = seen.min.0.min(value);
    seen.max.0 = seen.max.0.max(value);
    Ok(closed)
}

impl settings::Guest for Summary {
    fn configure(settings: Vec<Setting>) -> Result<(), String> {
        let given = Given::new(settings.into_iter().map(|s| (s.name, s.value)));
        let plan = Plan::read(given)?;
        PLAN.set(Some(plan));
        Ok(())
    }
}

impl step::Guest for Summary {
    fn step(input: Input) -> Result<Vec<Output>, StepError> {
        let InputBody::Record(record) = input.body else {
            return Err(StepError::Poison("summary asks for no effects".to_owned()));
        };
        PLAN.with_borrow(|plan| {
            let plan = plan.as_ref().expect("the host configures first");
            STATE.with_borrow_mut(|state| {
                take(plan, state, input.timestamp_micros, &record.payload)
                    .map_err(|(code, detail)| StepError::Reject(ErrorCode { code, detail }))
            })
        })
    }
}

impl state::Guest for Summary {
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
            json!({
                "from": time(state.one.from),
                "to": time(state.one.to),
                "keys": state.by_key.len(),
                "closed": state.one.closed,
            })
            .to_string()
        })
    }
}

export!(Summary);
