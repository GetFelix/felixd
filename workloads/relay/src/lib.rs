//! Passes records on to a service and writes down what it answers, going by
//! its own names for both: see the README.

use std::cell::Cell;

wit_bindgen::generate!({
    path: "../../wit/0.6",
    world: "workload",
});

use exports::felixd::workload::settings::{self, Binding, Name, Setting};
use exports::felixd::workload::state;
use exports::felixd::workload::step::{
    self, Addressed, EffectRequest, Input, InputBody, Outcome, Output, StepError,
};

/// The name of the service it asks unless a record says another.
const SERVICE: &str = "service";

thread_local! {
    /// How many answers it has had.
    static ANSWERS: Cell<u64> = const { Cell::new(0) };
}

struct Relay;

impl settings::Guest for Relay {
    fn configure(names: Vec<Name>, settings: Vec<Setting>) -> Result<(), String> {
        if let Some(setting) = settings.first() {
            return Err(format!("no such setting: {}", setting.name));
        }
        match names.iter().find(|name| name.name == SERVICE) {
            Some(name) if name.use_ == Binding::Ask => Ok(()),
            Some(_) => Err(format!("{SERVICE} is a stream, and this asks it")),
            None => Err(format!("it needs a name {SERVICE} to ask")),
        }
    }
}

impl step::Guest for Relay {
    fn step(input: Input) -> Result<Vec<Output>, StepError> {
        let output = match input.body {
            InputBody::Record(record) => match asked(&record.payload) {
                Some((name, path, body)) => Output::Request(EffectRequest {
                    name: name.to_owned(),
                    path: path.map(str::to_owned),
                    key: record.key.and_then(|key| String::from_utf8(key).ok()),
                    body: body.as_bytes().to_vec(),
                }),
                None => written("read", Some(record.name), record.payload),
            },
            InputBody::Response(response) => {
                ANSWERS.set(ANSWERS.get() + 1);
                let (key, payload) = match response.outcome {
                    Outcome::Ok(result) => ("ok", result),
                    Outcome::Error(error) => ("error", error.detail.into_bytes()),
                    Outcome::Timeout => ("timeout", Vec::new()),
                    Outcome::Unknown => ("unknown", Vec::new()),
                    Outcome::Backpressure => ("backpressure", Vec::new()),
                };
                written("answer", Some(key.to_owned()), payload)
            }
        };
        Ok(vec![output])
    }
}

/// The name, path and body `payload` asks for, if it asks.
fn asked(payload: &[u8]) -> Option<(&str, Option<&str>, &str)> {
    let mut words = std::str::from_utf8(payload).ok()?.splitn(3, ' ');
    let name = match words.next()?.split_once('@') {
        Some(("ask", name)) => name,
        None if payload.starts_with(b"ask ") => SERVICE,
        _ => return None,
    };
    let path = words.next()?;
    Some((
        name,
        Some(path).filter(|path| *path != "-"),
        words.next().unwrap_or_default(),
    ))
}

fn written(name: &str, key: Option<String>, payload: Vec<u8>) -> Output {
    Output::Record(Addressed {
        name: name.to_owned(),
        key: key.map(String::into_bytes),
        payload,
    })
}

impl state::Guest for Relay {
    fn snapshot() -> u32 {
        1
    }

    fn snapshot_chunk(_index: u32) -> Vec<u8> {
        ANSWERS.get().to_le_bytes().to_vec()
    }

    fn restore(_chunks: u32) {}

    fn restore_chunk(_index: u32, chunk: Vec<u8>) {
        ANSWERS.set(u64::from_le_bytes(
            chunk.try_into().expect("a count is 8 bytes"),
        ));
    }

    fn inspect() -> String {
        format!(r#"{{"answers":{}}}"#, ANSWERS.get())
    }
}

export!(Relay);
