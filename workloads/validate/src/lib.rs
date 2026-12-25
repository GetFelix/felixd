//! Passes on the records that have the shape its settings give, and rejects the
//! rest with the reason; see README.md. It holds no state.

use std::cell::RefCell;

use stream_kit::{Given, Rejected, code, output_key, parse};

mod shape;

use shape::Shape;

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
static SNAPSHOT_LAYOUT: [u8; 23] = *br#"{"format":"validate.1"}"#;

struct Settings {
    schema: Shape,
    key: String,
}

impl Settings {
    fn read(mut given: Given) -> Result<Settings, String> {
        let schema = given.text("schema", "");
        if schema.trim().is_empty() {
            return Err("set schema to what a record looks like, as JSON Schema".to_owned());
        }
        let settings = Settings {
            schema: Shape::read(&schema).map_err(|why| format!("schema: {why}"))?,
            key: given.field("key", "")?,
        };
        given.end()?;
        Ok(settings)
    }
}

thread_local! {
    static SETTINGS: RefCell<Option<Settings>> = const { RefCell::new(None) };
}

struct Validate;

fn take(settings: &Settings, payload: Vec<u8>) -> Result<Vec<Output>, Rejected> {
    let record = parse(&payload)?;
    settings
        .schema
        .check(&record)
        .map_err(|why| (code::NOT_VALID, why))?;
    Ok(vec![Output::Record(Addressed {
        name: "out".to_owned(),
        key: output_key(&record, &settings.key)?,
        payload,
    })])
}

impl settings::Guest for Validate {
    fn configure(settings: Vec<Setting>) -> Result<(), String> {
        let given = Given::new(settings.into_iter().map(|s| (s.name, s.value)));
        let given = Settings::read(given)?;
        SETTINGS.set(Some(given));
        Ok(())
    }
}

impl step::Guest for Validate {
    fn step(input: Input) -> Result<Vec<Output>, StepError> {
        let InputBody::Record(record) = input.body else {
            return Err(StepError::Poison("validate asks for no effects".to_owned()));
        };
        SETTINGS.with_borrow(|settings| {
            let settings = settings.as_ref().expect("the host configures first");
            take(settings, record.payload)
                .map_err(|(code, detail)| StepError::Reject(ErrorCode { code, detail }))
        })
    }
}

impl state::Guest for Validate {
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

export!(Validate);
