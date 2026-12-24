//! Turns each input `key=value` into an output named `entry`, keyed by
//! `key`, whose payload is `value`; see README.md. It keeps no state.

wit_bindgen::generate!({
    path: "../../wit/0.2",
    world: "workload",
});

use exports::felixd::workload::state;
use exports::felixd::workload::step::{self, Addressed, Input, InputBody, Output, StepError};

#[used]
#[unsafe(link_section = "felixd.snapshot")]
static SNAPSHOT_LAYOUT: [u8; 29] = *br#"{"format":"keyed","reads":[]}"#;

struct Keyed;

impl step::Guest for Keyed {
    fn step(input: Input) -> Result<Vec<Output>, StepError> {
        let InputBody::Record(record) = input.body else {
            return Ok(Vec::new());
        };
        let Some(split) = record.payload.iter().position(|&b| b == b'=') else {
            return Ok(Vec::new());
        };
        Ok(vec![Output::Record(Addressed {
            name: "entry".to_string(),
            key: Some(record.payload[..split].to_vec()),
            payload: record.payload[split + 1..].to_vec(),
        })])
    }
}

impl state::Guest for Keyed {
    fn snapshot() -> u32 {
        1
    }

    fn snapshot_chunk(_index: u32) -> Vec<u8> {
        Vec::new()
    }

    fn restore(_chunks: u32) {}

    fn restore_chunk(_index: u32, _chunk: Vec<u8>) {}

    fn inspect() -> String {
        "{}".to_string()
    }
}

export!(Keyed);
