//! Posts each record it reads to a webhook, as JSON, and writes down what
//! came of it: see the README.

use std::cell::{Cell, RefCell};

wit_bindgen::generate!({
    path: "../../wit/0.6",
    world: "workload",
});

use exports::felixd::workload::settings::{self, Binding, Name, Setting};
use exports::felixd::workload::state;
use exports::felixd::workload::step::{
    self, Addressed, EffectRequest, Input, InputBody, Outcome, Output, StepError,
};
use felixd_core::web;

/// The name it posts under, which the spec binds to `felixd:http/fetch` on
/// the webhook's address, with its credential.
const HOOK: &str = "hook";

thread_local! {
    /// The JSON field the record's text goes in.
    static FIELD: RefCell<String> = RefCell::new("text".to_owned());
    /// How many posts the webhook took, and how many it did not.
    static SENT: Cell<u64> = const { Cell::new(0) };
    static FAILED: Cell<u64> = const { Cell::new(0) };
}

struct Alert;

impl settings::Guest for Alert {
    fn configure(names: Vec<Name>, settings: Vec<Setting>) -> Result<(), String> {
        for setting in settings {
            match setting.name.as_str() {
                "field" if !setting.value.is_empty() => FIELD.set(setting.value),
                "field" => return Err("field is the JSON field the text goes in".to_owned()),
                other => return Err(format!("no such setting: {other}")),
            }
        }
        match names.iter().find(|name| name.name == HOOK) {
            Some(name) if name.use_ == Binding::Ask => Ok(()),
            Some(_) => Err(format!("{HOOK} is a stream, and this posts to it")),
            None => Err(format!("it needs a name {HOOK} to post to")),
        }
    }
}

impl step::Guest for Alert {
    fn step(input: Input) -> Result<Vec<Output>, StepError> {
        match input.body {
            InputBody::Record(record) => {
                let text = String::from_utf8_lossy(&record.payload);
                let json = FIELD.with_borrow(|field| serde_json::json!({ field: text }));
                let head = web::Head {
                    method: "POST".to_owned(),
                    headers: vec![("content-type".to_owned(), "application/json".to_owned())],
                    ..web::Head::default()
                };
                Ok(vec![Output::Request(EffectRequest {
                    name: HOOK.to_owned(),
                    path: None,
                    // The same for every attempt at this alert, so a post asked
                    // again after `unknown` shares the webhook's idempotency key.
                    key: Some(format!("alert-{}", input.offset)),
                    body: web::encode(&head, json.to_string().as_bytes()),
                })])
            }
            InputBody::Response(response) => {
                let (name, said) = match response.outcome {
                    Outcome::Ok(result) => match web::decode::<web::Answered>(&result) {
                        Ok((answered, _)) if (200..300).contains(&answered.status) => {
                            ("sent", answered.status.to_string())
                        }
                        Ok((answered, _)) => ("failed", format!("status {}", answered.status)),
                        Err(error) => ("failed", error),
                    },
                    Outcome::Error(error) => {
                        ("failed", format!("error {}: {}", error.code, error.detail))
                    }
                    Outcome::Timeout => ("failed", "nothing was sent".to_owned()),
                    // The webhook may have taken it.
                    Outcome::Unknown => ("unknown", "it may have been sent".to_owned()),
                    Outcome::Backpressure => ("failed", "too many posts at once".to_owned()),
                };
                let count = if name == "sent" { &SENT } else { &FAILED };
                count.with(|c| c.set(c.get() + 1));
                Ok(vec![Output::Record(Addressed {
                    name: name.to_owned(),
                    key: Some(
                        format!(
                            "{}:{}",
                            response.request.input_offset, response.request.index
                        )
                        .into_bytes(),
                    ),
                    payload: said.into_bytes(),
                })])
            }
        }
    }
}

impl state::Guest for Alert {
    fn snapshot() -> u32 {
        1
    }

    fn snapshot_chunk(_index: u32) -> Vec<u8> {
        let mut chunk = SENT.get().to_le_bytes().to_vec();
        chunk.extend(FAILED.get().to_le_bytes());
        chunk
    }

    fn restore(_chunks: u32) {}

    fn restore_chunk(_index: u32, chunk: Vec<u8>) {
        let (sent, failed) = chunk.split_at(8);
        SENT.set(u64::from_le_bytes(sent.try_into().expect("8 bytes")));
        FAILED.set(u64::from_le_bytes(failed.try_into().expect("8 bytes")));
    }

    fn inspect() -> String {
        format!(r#"{{"sent":{},"failed":{}}}"#, SENT.get(), FAILED.get())
    }
}

export!(Alert);
