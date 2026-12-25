//! Sends each record to the output its settings name for the value of one
//! field, and drops the rest; see README.md. It holds no state.

use std::cell::RefCell;
use std::collections::BTreeMap;

use stream_kit::{Given, Rejected, Value, key_of, parse};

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
static SNAPSHOT_LAYOUT: [u8; 20] = *br#"{"format":"route.1"}"#;

struct Routes {
    field: String,
    key: String,
    by_value: BTreeMap<String, String>,
    other: Option<String>,
}

impl Routes {
    fn read(mut given: Given) -> Result<Routes, String> {
        let field = given.field("field", "")?;
        if field.is_empty() {
            return Err("set field to the one that decides, such as /level".to_owned());
        }
        let mut by_value = BTreeMap::new();
        for route in given.text("routes", "").split(',') {
            let route = route.trim();
            if route.is_empty() {
                continue;
            }
            let (value, output) = route
                .rsplit_once('=')
                .ok_or_else(|| format!("a route is value=output, not {route:?}"))?;
            let (value, output) = (value.trim(), output_name(output.trim())?);
            if by_value.insert(value.to_owned(), output).is_some() {
                return Err(format!("{value:?} has two routes"));
            }
        }
        let other = given.text("other", "");
        let routes = Routes {
            field,
            key: given.field("key", "")?,
            by_value,
            other: match other.trim() {
                "" => None,
                name => Some(output_name(name)?),
            },
        };
        given.end()?;
        if routes.by_value.is_empty() && routes.other.is_none() {
            return Err("set routes, such as error=errors, or every record is dropped".to_owned());
        }
        Ok(routes)
    }

    /// The output for `record`, or `None` to drop it. A record without the
    /// field is one of the rest.
    fn output(&self, record: &Value) -> Option<&String> {
        let value = match record.pointer(&self.field) {
            Some(Value::String(text)) => Some(text.clone()),
            Some(found @ (Value::Number(_) | Value::Bool(_))) => Some(found.to_string()),
            _ => None,
        };
        value
            .and_then(|value| self.by_value.get(&value))
            .or(self.other.as_ref())
    }
}

/// An output's name, which the host fails a step for when it is not one.
fn output_name(name: &str) -> Result<String, String> {
    let ok = (1..=64).contains(&name.len())
        && name
            .bytes()
            .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'-');
    if ok {
        Ok(name.to_owned())
    } else {
        Err(format!(
            "an output is named with 1 to 64 of a-z, 0-9 and '-', not {name:?}"
        ))
    }
}

thread_local! {
    static ROUTES: RefCell<Option<Routes>> = const { RefCell::new(None) };
}

struct Route;

fn take(routes: &Routes, payload: Vec<u8>) -> Result<Vec<Output>, Rejected> {
    let record = parse(&payload)?;
    let Some(name) = routes.output(&record) else {
        return Ok(Vec::new());
    };
    let key = match routes.key.as_str() {
        "" => None,
        field => Some(key_of(&record, field)?.into_bytes()),
    };
    Ok(vec![Output::Record(Addressed {
        name: name.clone(),
        key,
        payload,
    })])
}

impl settings::Guest for Route {
    fn configure(settings: Vec<Setting>) -> Result<(), String> {
        let given = Given::new(settings.into_iter().map(|s| (s.name, s.value)));
        let routes = Routes::read(given)?;
        ROUTES.set(Some(routes));
        Ok(())
    }
}

impl step::Guest for Route {
    fn step(input: Input) -> Result<Vec<Output>, StepError> {
        let InputBody::Record(record) = input.body else {
            return Err(StepError::Poison("route asks for no effects".to_owned()));
        };
        ROUTES.with_borrow(|routes| {
            let routes = routes.as_ref().expect("the host configures first");
            take(routes, record.payload)
                .map_err(|(code, detail)| StepError::Reject(ErrorCode { code, detail }))
        })
    }
}

impl state::Guest for Route {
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

export!(Route);
