//! What the streams of the workload library share: reading their settings,
//! finding a field in a JSON record, and keeping state by key so that a
//! snapshot rewrites only what changed.

use std::collections::BTreeMap;

use serde::de::DeserializeOwned;
use serde::{Deserialize, Serialize};
pub use serde_json::{Value, json};
use sha2::{Digest, Sha256};

/// The rejection codes the library's streams share.
pub mod code {
    /// The record is not JSON.
    pub const NOT_JSON: u32 = 1;
    /// The record has nothing usable at a field the settings name.
    pub const NO_FIELD: u32 = 2;
    /// The record's key is new and the workload holds as many as it may.
    pub const TOO_MANY_KEYS: u32 = 3;
    /// The record is not of the shape the settings give.
    pub const NOT_VALID: u32 = 4;
}

/// Why a record was rejected: its code and what to tell a person.
pub type Rejected = (u32, String);

/// The settings a workload was given, taken one by one. [`Given::end`] then
/// refuses any it does not know, so a misspelled name is never ignored.
pub struct Given(BTreeMap<String, String>);

impl Given {
    pub fn new(settings: impl IntoIterator<Item = (String, String)>) -> Given {
        Given(settings.into_iter().collect())
    }

    /// The text of `name`, or `default`.
    pub fn text(&mut self, name: &str, default: &str) -> String {
        self.0.remove(name).unwrap_or_else(|| default.to_owned())
    }

    /// A finite number.
    pub fn number(&mut self, name: &str) -> Result<Option<f64>, String> {
        let Some(text) = self.0.remove(name) else {
            return Ok(None);
        };
        match text.trim().parse::<f64>() {
            Ok(number) if number.is_finite() => Ok(Some(number)),
            _ => Err(format!("{name} is a number, not {text:?}")),
        }
    }

    /// A whole number from `least` to `most`, or `default`.
    pub fn count(
        &mut self,
        name: &str,
        default: u32,
        (least, most): (u32, u32),
    ) -> Result<u32, String> {
        let Some(text) = self.0.remove(name) else {
            return Ok(default);
        };
        match text.trim().parse() {
            Ok(count) if (least..=most).contains(&count) => Ok(count),
            _ => Err(format!(
                "{name} is a whole number from {least} to {most}, not {text:?}"
            )),
        }
    }

    /// A length of time in microseconds, written as a whole number and `s`,
    /// `m`, `h` or `d`, such as `90s`; or `default`, written the same way.
    pub fn duration(&mut self, name: &str, default: &str) -> Result<u64, String> {
        let text = self.text(name, default);
        duration(text.trim()).ok_or_else(|| {
            format!("{name} is a length of time such as 90s, 5m, 2h or 1d, not {text:?}")
        })
    }

    /// Where a field is in a record, or `default`: a JSON pointer such as
    /// `/sensor/id`, or empty for the whole record.
    pub fn field(&mut self, name: &str, default: &str) -> Result<String, String> {
        let text = self.text(name, default);
        if text.is_empty() || text.starts_with('/') {
            Ok(text)
        } else {
            Err(format!(
                "{name} says where a field is, such as /sensor/id, not {text:?}"
            ))
        }
    }

    /// Refuses the settings nothing took.
    pub fn end(self) -> Result<(), String> {
        if self.0.is_empty() {
            return Ok(());
        }
        let names: Vec<&str> = self.0.keys().map(String::as_str).collect();
        Err(format!("no such setting: {}", names.join(", ")))
    }
}

fn duration(text: &str) -> Option<u64> {
    let unit = text.chars().next_back()?;
    let seconds: u64 = match unit {
        's' => 1,
        'm' => 60,
        'h' => 60 * 60,
        'd' => 24 * 60 * 60,
        _ => return None,
    };
    text[..text.len() - 1]
        .parse::<u32>()
        .ok()
        .map(|n| u64::from(n) * seconds * 1_000_000)
}

/// The record `payload` as JSON.
pub fn parse(payload: &[u8]) -> Result<Value, Rejected> {
    serde_json::from_slice(payload).map_err(|e| (code::NOT_JSON, format!("not JSON: {e}")))
}

/// `value` as JSON, for an output or a snapshot.
pub fn write(value: &impl Serialize) -> Vec<u8> {
    serde_json::to_vec(value).expect("it has no key that is not text")
}

/// What [`write`] wrote.
pub fn read<T: DeserializeOwned>(chunk: &[u8]) -> Option<T> {
    serde_json::from_slice(chunk).ok()
}

/// The longest key a record may have. A longer one is more likely the wrong
/// field than a name.
pub const MAX_KEY_BYTES: usize = 256;

/// The name at `field`, for a record that says which thing it is about: a
/// string, or a number or a boolean as JSON writes it. An empty `field`
/// makes every record about one thing, `all`.
pub fn key_of(record: &Value, field: &str) -> Result<String, Rejected> {
    if field.is_empty() {
        return Ok("all".to_owned());
    }
    let key = match record.pointer(field) {
        Some(Value::String(text)) => text.clone(),
        Some(found @ (Value::Number(_) | Value::Bool(_))) => found.to_string(),
        _ => return Err((code::NO_FIELD, format!("no name at {field}"))),
    };
    if key.is_empty() || key.len() > MAX_KEY_BYTES {
        return Err((
            code::NO_FIELD,
            format!("the name at {field} is not 1 to {MAX_KEY_BYTES} bytes"),
        ));
    }
    Ok(key)
}

/// The key an output is written under: the record's name at `field`, or none
/// when the settings name no field.
pub fn output_key(record: &Value, field: &str) -> Result<Option<Vec<u8>>, Rejected> {
    match field {
        "" => Ok(None),
        field => Ok(Some(key_of(record, field)?.into_bytes())),
    }
}

/// The number at `field`.
pub fn number_of(record: &Value, field: &str) -> Result<f64, Rejected> {
    record
        .pointer(field)
        .and_then(Value::as_f64)
        .ok_or_else(|| (code::NO_FIELD, format!("no number at {field:?}")))
}

/// A number in a snapshot, kept as its bits: text would have to be read back
/// to the very same ones, or a resumed workload would add up to other sums
/// than the one it follows, and reading text that exactly is slow.
#[derive(Clone, Copy, Serialize, Deserialize)]
#[serde(from = "u64", into = "u64")]
pub struct Bits(pub f64);

impl From<u64> for Bits {
    fn from(bits: u64) -> Bits {
        Bits(f64::from_bits(bits))
    }
}

impl From<Bits> for u64 {
    fn from(number: Bits) -> u64 {
        number.0.to_bits()
    }
}

/// How many chunks [`Keyed`] spreads its keys over. It is part of the
/// snapshot layout.
pub const BUCKETS: usize = 32;

/// State by key. Its snapshot is one chunk for `T`, what there is one of,
/// and [`BUCKETS`] chunks of keys, each key always in the same one. The host
/// writes no chunk the last snapshot already has, so a snapshot costs what
/// changed since, not what is held.
pub struct Keyed<T, V> {
    pub one: T,
    pub by_key: BTreeMap<String, V>,
    /// What the chunks of a restore under way held.
    restored: Vec<(String, V)>,
}

impl<T: Default, V> Default for Keyed<T, V> {
    fn default() -> Self {
        Keyed {
            one: T::default(),
            by_key: BTreeMap::new(),
            restored: Vec::new(),
        }
    }
}

impl<T: Serialize + DeserializeOwned, V: Serialize + DeserializeOwned> Keyed<T, V> {
    /// The snapshot's chunks.
    pub fn chunks(&self) -> Vec<Vec<u8>> {
        let mut buckets: [Vec<(&str, &V)>; BUCKETS] = Default::default();
        for (key, value) in &self.by_key {
            buckets[bucket_of(key)].push((key, value));
        }
        let mut chunks = Vec::with_capacity(1 + BUCKETS);
        chunks.push(write(&self.one));
        chunks.extend(buckets.iter().map(|held| match held.is_empty() {
            true => Vec::new(),
            false => write(held),
        }));
        chunks
    }

    /// Takes chunk `index` of a snapshot into a fresh state. The keys are put
    /// in place with the last chunk, all at once: one at a time, thousands of
    /// long names that begin alike cost more to compare than a restore may.
    pub fn restore(&mut self, index: u32, chunk: &[u8]) {
        if index == 0 {
            self.one = serde_json::from_slice(chunk).expect("the first chunk is this layout's");
        } else if !chunk.is_empty() {
            let held: Vec<(String, V)> =
                serde_json::from_slice(chunk).expect("a chunk of keys is this layout's");
            self.restored.extend(held);
        }
        if index as usize == BUCKETS {
            self.by_key = std::mem::take(&mut self.restored).into_iter().collect();
        }
    }
}

/// The first 128 bits of the SHA-256 of `bytes`, in hex: a name of one length
/// for something of any.
pub fn digest(bytes: &[u8]) -> String {
    hex(&Sha256::digest(bytes))
}

/// The first 128 bits of the HMAC-SHA-256 of `bytes` under `secret`, in hex.
pub fn keyed_digest(secret: &[u8], bytes: &[u8]) -> String {
    const BLOCK: usize = 64;
    let mut key = [0u8; BLOCK];
    match secret.len() {
        0..=BLOCK => key[..secret.len()].copy_from_slice(secret),
        _ => key[..32].copy_from_slice(&Sha256::digest(secret)),
    }
    let inner = Sha256::new()
        .chain_update(key.map(|byte| byte ^ 0x36))
        .chain_update(bytes)
        .finalize();
    let outer = Sha256::new()
        .chain_update(key.map(|byte| byte ^ 0x5c))
        .chain_update(inner)
        .finalize();
    hex(&outer)
}

fn hex(hash: &[u8]) -> String {
    hash[..16]
        .iter()
        .map(|byte| format!("{byte:02x}"))
        .collect()
}

/// Which of the [`BUCKETS`] chunks `key` is in: FNV-1a, which depends on
/// nothing but the key.
pub fn bucket_of(key: &str) -> usize {
    let hash = key.bytes().fold(0xcbf2_9ce4_8422_2325_u64, |hash, byte| {
        (hash ^ u64::from(byte)).wrapping_mul(0x0100_0000_01b3)
    });
    (hash % BUCKETS as u64) as usize
}

/// `micros` since the Unix epoch as RFC 3339 in UTC, to the millisecond.
pub fn time(micros: u64) -> String {
    let millis = micros / 1000;
    let (days, of_day) = (millis / 86_400_000, millis % 86_400_000);
    // Civil date from days, by Howard Hinnant's algorithm.
    let z = days + 719_468;
    let era = z / 146_097;
    let doe = z % 146_097;
    let yoe = (doe - doe / 1460 + doe / 36_524 - doe / 146_096) / 365;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let day = doy - (153 * mp + 2) / 5 + 1;
    let month = if mp < 10 { mp + 3 } else { mp - 9 };
    let year = yoe + era * 400 + u64::from(month <= 2);
    format!(
        "{year:04}-{month:02}-{day:02}T{:02}:{:02}:{:02}.{:03}Z",
        of_day / 3_600_000,
        of_day / 60_000 % 60,
        of_day / 1000 % 60,
        of_day % 1000
    )
}
