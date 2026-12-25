//! Takes fields out of a record, or puts a digest in their place, before others
//! read it; see README.md. It holds no state.

use std::cell::RefCell;

use stream_kit::{Given, Rejected, Value, code, keyed_digest, output_key, parse, write};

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
static SNAPSHOT_LAYOUT: [u8; 19] = *br#"{"format":"mask.1"}"#;

/// The parts of a field's place. `*` is every element of a list and every
/// field of an object.
type Path = Vec<String>;

struct Settings {
    /// When it is not empty, all a record keeps besides what is hashed.
    keep: Vec<Path>,
    remove: Vec<Path>,
    hash: Vec<Path>,
    salt: String,
    key: String,
}

/// A salt that is short can be guessed along with what it hides.
const LEAST_SALT: usize = 16;

impl Settings {
    fn read(mut given: Given) -> Result<Settings, String> {
        let settings = Settings {
            keep: paths("keep", &given.text("keep", ""))?,
            remove: paths("remove", &given.text("remove", ""))?,
            hash: paths("hash", &given.text("hash", ""))?,
            salt: given.text("salt", ""),
            key: given.field("key", "")?,
        };
        given.end()?;
        if settings.keep.is_empty() && settings.remove.is_empty() && settings.hash.is_empty() {
            return Err("set keep, remove or hash, or nothing is masked".to_owned());
        }
        if !settings.hash.is_empty() && settings.salt.len() < LEAST_SALT {
            return Err(format!(
                "hash needs a salt of at least {LEAST_SALT} characters, or a digest of an address \
                 or a phone number is found by trying them all"
            ));
        }
        Ok(settings)
    }

    fn mask(&self, record: Value) -> Option<Value> {
        let kept = match self.keep.is_empty() {
            true => record,
            false => {
                let kept: Vec<&[String]> =
                    self.keep.iter().chain(&self.hash).map(|p| &p[..]).collect();
                at(record, &kept, false, &Some)?
            }
        };
        let left = at(kept, &slices(&self.remove), true, &|_| None)?;
        at(left, &slices(&self.hash), true, &|value| {
            let text = match value {
                Value::String(text) => text.into_bytes(),
                other => write(&other),
            };
            Some(Value::String(keyed_digest(self.salt.as_bytes(), &text)))
        })
    }
}

fn slices(paths: &[Path]) -> Vec<&[String]> {
    paths.iter().map(Vec::as_slice).collect()
}

fn paths(name: &str, text: &str) -> Result<Vec<Path>, String> {
    let listed = text.split(',').map(str::trim).filter(|p| !p.is_empty());
    listed
        .map(|path| match path.strip_prefix('/') {
            Some(parts) => Ok(parts
                .split('/')
                .map(|part| part.replace("~1", "/").replace("~0", "~"))
                .collect()),
            None => Err(format!(
                "{name} lists where fields are, such as /user/email, not {path:?}"
            )),
        })
        .collect()
}

/// `value` with what is at the end of each path replaced by what `end` makes
/// of it, or left out for `None`. `others` says whether what no path leads
/// to stays. All paths are walked at once, so that taking out one element of
/// a list does not move another one under a path.
fn at(
    value: Value,
    paths: &[&[String]],
    others: bool,
    end: &dyn Fn(Value) -> Option<Value>,
) -> Option<Value> {
    if paths.iter().any(|path| path.is_empty()) {
        return end(value);
    }
    let below = |name: &str, value: Value| {
        let paths: Vec<&[String]> = paths
            .iter()
            .filter(|path| path[0] == "*" || path[0] == name)
            .map(|path| &path[1..])
            .collect();
        match paths.is_empty() {
            true => others.then_some(value),
            false => at(value, &paths, others, end),
        }
    };
    match value {
        Value::Object(fields) => Some(Value::Object(
            fields
                .into_iter()
                .filter_map(|(name, value)| below(&name, value).map(|value| (name, value)))
                .collect(),
        )),
        Value::Array(list) => Some(Value::Array(
            list.into_iter()
                .enumerate()
                .filter_map(|(n, value)| below(&n.to_string(), value))
                .collect(),
        )),
        plain => others.then_some(plain),
    }
}

thread_local! {
    static SETTINGS: RefCell<Option<Settings>> = const { RefCell::new(None) };
}

struct Mask;

fn take(settings: &Settings, payload: Vec<u8>) -> Result<Vec<Output>, Rejected> {
    let masked = settings
        .mask(parse(&payload)?)
        .ok_or_else(|| (code::NO_FIELD, "no fields to keep".to_owned()))?;
    Ok(vec![Output::Record(Addressed {
        name: "out".to_owned(),
        // From what is left, so that a masked field is not written as a key.
        key: output_key(&masked, &settings.key)?,
        payload: write(&masked),
    })])
}

impl settings::Guest for Mask {
    fn configure(settings: Vec<Setting>) -> Result<(), String> {
        let given = Given::new(settings.into_iter().map(|s| (s.name, s.value)));
        let given = Settings::read(given)?;
        SETTINGS.set(Some(given));
        Ok(())
    }
}

impl step::Guest for Mask {
    fn step(input: Input) -> Result<Vec<Output>, StepError> {
        let InputBody::Record(record) = input.body else {
            return Err(StepError::Poison("mask asks for no effects".to_owned()));
        };
        SETTINGS.with_borrow(|settings| {
            let settings = settings.as_ref().expect("the host configures first");
            take(settings, record.payload)
                .map_err(|(code, detail)| StepError::Reject(ErrorCode { code, detail }))
        })
    }
}

impl state::Guest for Mask {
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

export!(Mask);
