//! Keeps the newest record of each key where a client can look it up; see
//! README.md. It holds no state: felixd's view does.

use std::cell::RefCell;

use stream_kit::{Given, Rejected, code, key_of, parse};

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
static SNAPSHOT_LAYOUT: [u8; 21] = *br#"{"format":"latest.1"}"#;

struct Fields {
    key: String,
    value: String,
}

impl Fields {
    fn read(mut given: Given) -> Result<Fields, String> {
        let fields = Fields {
            key: given.field("key", "")?,
            value: given.field("value", "")?,
        };
        given.end()?;
        if fields.key.is_empty() {
            return Err("set key to where a record says what it is about, such as /id".to_owned());
        }
        Ok(fields)
    }
}

thread_local! {
    static FIELDS: RefCell<Option<Fields>> = const { RefCell::new(None) };
}

struct Latest;

fn take(fields: &Fields, payload: Vec<u8>) -> Result<Output, Rejected> {
    let record = parse(&payload)?;
    let key = key_of(&record, &fields.key)?;
    // The whole record goes on as it came, byte for byte.
    let payload = if fields.value.is_empty() {
        payload
    } else {
        record
            .pointer(&fields.value)
            .ok_or_else(|| (code::NO_FIELD, format!("nothing at {}", fields.value)))?
            .to_string()
            .into_bytes()
    };
    Ok(Output::Record(Addressed {
        name: "latest".to_owned(),
        key: Some(key.into_bytes()),
        payload,
    }))
}

impl settings::Guest for Latest {
    fn configure(settings: Vec<Setting>) -> Result<(), String> {
        let given = Given::new(settings.into_iter().map(|s| (s.name, s.value)));
        let fields = Fields::read(given)?;
        FIELDS.set(Some(fields));
        Ok(())
    }
}

impl step::Guest for Latest {
    fn step(input: Input) -> Result<Vec<Output>, StepError> {
        let InputBody::Record(record) = input.body else {
            return Err(StepError::Poison("latest asks for no effects".to_owned()));
        };
        FIELDS.with_borrow(|fields| {
            let fields = fields.as_ref().expect("the host configures first");
            take(fields, record.payload)
                .map(|output| vec![output])
                .map_err(|(code, detail)| StepError::Reject(ErrorCode { code, detail }))
        })
    }
}

impl state::Guest for Latest {
    fn snapshot() -> u32 {
        0
    }

    fn snapshot_chunk(_index: u32) -> Vec<u8> {
        unreachable!("a snapshot has no chunks")
    }

    fn restore(_chunks: u32) {}

    fn restore_chunk(_index: u32, _chunk: Vec<u8>) {}

    fn inspect() -> String {
        "{}".to_owned()
    }
}

export!(Latest);
