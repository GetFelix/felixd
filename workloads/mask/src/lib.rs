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
        let keep = match self.keep.is_empty() {
            true => vec![&[][..]],
            false => slices(&self.keep),
        };
        let below = Below {
            keep,
            remove: slices(&self.remove),
            hash: slices(&self.hash),
        };
        below.of(record, self.salt.as_bytes())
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

/// The paths that lead on from one place in the record. All are walked in one
/// pass over the record as it came: in a second pass an element of a list that
/// was left out would have moved the others under one another's paths, and a
/// field that was to be hidden would go on.
struct Below<'a> {
    keep: Vec<&'a [String]>,
    remove: Vec<&'a [String]>,
    hash: Vec<&'a [String]>,
}

impl Below<'_> {
    /// What is left of `value` here, if anything.
    fn of(&self, value: Value, salt: &[u8]) -> Option<Value> {
        let ends = |paths: &[&[String]]| paths.iter().any(|path| path.is_empty());
        if ends(&self.remove) {
            return None;
        }
        if ends(&self.hash) {
            // What was to be removed is not in the digest either.
            let left = Below {
                keep: vec![&[]],
                remove: self.remove.clone(),
                hash: Vec::new(),
            };
            let text = match left.of(value, salt)? {
                Value::String(text) => text.into_bytes(),
                other => write(&other),
            };
            return Some(Value::String(keyed_digest(salt, &text)));
        }
        let all = ends(&self.keep);
        let next = |name: &str, value: Value| {
            let below = Below {
                keep: match all {
                    true => vec![&[][..]],
                    false => through(&self.keep, name),
                },
                remove: through(&self.remove, name),
                hash: through(&self.hash, name),
            };
            match below.keep.is_empty() && below.hash.is_empty() {
                true => None,
                false => below.of(value, salt),
            }
        };
        match value {
            Value::Object(fields) => Some(Value::Object(
                fields
                    .into_iter()
                    .filter_map(|(name, value)| next(&name, value).map(|value| (name, value)))
                    .collect(),
            )),
            Value::Array(list) => Some(Value::Array(
                list.into_iter()
                    .enumerate()
                    .filter_map(|(n, value)| next(&n.to_string(), value))
                    .collect(),
            )),
            plain => all.then_some(plain),
        }
    }
}

/// Those of `paths` that lead through `name`, from there on.
fn through<'a>(paths: &[&'a [String]], name: &str) -> Vec<&'a [String]> {
    paths
        .iter()
        .filter_map(|path| {
            let (first, rest) = path.split_first()?;
            (first == "*" || first == name).then_some(rest)
        })
        .collect()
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
