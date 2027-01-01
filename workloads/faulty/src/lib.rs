//! A test fixture that misbehaves on request, to check what the host does.
//! The input's payload picks the behaviour; anything else is echoed under
//! the name `out`.
//!
//! - `spin`: loops forever.
//! - `trap`: panics, which traps.
//! - `recurse`: recurses until the Wasm stack overflows, the one trap that
//!   can depend on the host.
//! - `grow`: allocates 64 MiB.
//! - `huge`: outputs one 17 MiB record, more than Felix takes in one frame.
//! - `trap-snapshot`: outputs nothing, and every later `snapshot` traps.
//! - `split:<bytes>`: outputs each byte after the colon as its own record, so
//!   one step writes a batch of several.
//! - `reject:<code>`: rejects the input with that code.
//! - `poison`: returns `poison`.
//! - `request`: returns an effect request of kind `felixd:http/fetch@0.1.0`
//!   with no credential and an empty body.
//! - `request:<kind>:<credential>:<body>`: returns an effect request of that
//!   kind, naming that credential (none when it is empty). Neither is
//!   checked here.
//! - `addressed:<kind>:<target>:<key>:<body>`: as `request` with no
//!   credential, naming that target and key (none when empty).
//! - `named:<name>:<key>:<payload>`: one output with that name and key, no
//!   key when it is empty. The name is not checked here.
//! - `meta`: outputs the input's metadata as text: stream, incarnation,
//!   offset, timestamp, key in hex (`-` for none) and payload in hex.
//! - `publisher`: outputs the input's publisher as text, `-` for none.
//! - `chunks:<n>`: the state becomes `n` counters, each its own snapshot
//!   chunk, so a snapshot has `n` chunks.
//! - `touch:<i>`: adds one to counter `i`, changing only its chunk, and
//!   outputs the counter's new value in decimal.
//! - `wide:<n>`: as `chunks:<n>`, with each chunk padded to 3 MiB, so a
//!   snapshot of three or more chunks takes several writes.
//! - `big-chunk`: outputs nothing, and every later snapshot has one chunk
//!   larger than the host allows.
//! - `leak:<mib>`: retains `<mib>` MiB in un-snapshotted heap memory and
//!   outputs the input offset as decimal text, simulating instance-age memory
//!   growth cleared only by continuing from a fresh restored instance (#62).
//! - `burn:<n>`: runs `<n>` deterministic arithmetic iterations and outputs
//!   the result as decimal text, for testing exact `fuel_per_call` boundaries.
//!
//! An effect response is answered with one output under `out`, as text:
//! `response:<input offset>:<index>:<epoch>:` and then `ok:<result in hex>`,
//! `error:<code>:<detail>`, `timeout`, `unknown` or `backpressure`.

use std::cell::{Cell, RefCell};

wit_bindgen::generate!({
    path: "../../wit/0.4",
    world: "workload",
});

use exports::felixd::workload::state;
use exports::felixd::workload::step::{
    self, Addressed, EffectRequest, EffectResponse, ErrorCode, Input, InputBody, Outcome, Output,
    StepError,
};

#[cfg(feature = "declared")]
const LAYOUT: &[u8; 30] = br#"{"format":"faulty","reads":[]}"#;
#[cfg(feature = "declared")]
#[used]
#[unsafe(link_section = "felixd.snapshot")]
static SNAPSHOT_LAYOUT: [u8; LAYOUT.len()] = *LAYOUT;

thread_local! {
    static TRAP_SNAPSHOT: Cell<bool> = const { Cell::new(false) };
    static BIG_CHUNK: Cell<bool> = const { Cell::new(false) };
    static WIDE: Cell<bool> = const { Cell::new(false) };
    static COUNTERS: RefCell<Vec<u32>> = const { RefCell::new(Vec::new()) };
    static LEAKED: RefCell<Vec<Vec<u8>>> = const { RefCell::new(Vec::new()) };
}

/// The size of a chunk after `wide`.
const WIDE_BYTES: usize = 3 << 20;

struct Faulty;

/// Calls itself `n` times, keeping its state in Wasm locals so the Wasm
/// stack, not the stack in linear memory, overflows first. The result mixes
/// in each level, so the compiler cannot turn the recursion into a loop.
#[inline(never)]
fn deep(n: u64) -> u64 {
    if n == u64::MAX {
        return 0;
    }
    deep(n.wrapping_add(1)).rotate_left(1) ^ n
}

fn answered(response: &EffectResponse) -> Vec<u8> {
    let id = &response.request;
    let outcome = match &response.outcome {
        Outcome::Ok(result) => format!("ok:{}", hex(result)),
        Outcome::Error(error) => format!("error:{}:{}", error.code, error.detail),
        Outcome::Timeout => "timeout".to_string(),
        Outcome::Unknown => "unknown".to_string(),
        Outcome::Backpressure => "backpressure".to_string(),
    };
    format!(
        "response:{}:{}:{}:{outcome}",
        id.input_offset, id.index, id.epoch
    )
    .into_bytes()
}

fn out(payload: Vec<u8>) -> Output {
    named("out", None, payload)
}

fn named(name: &str, key: Option<Vec<u8>>, payload: Vec<u8>) -> Output {
    Output::Record(Addressed {
        name: name.to_string(),
        key,
        payload,
    })
}

fn hex(bytes: &[u8]) -> String {
    bytes.iter().map(|b| format!("{b:02x}")).collect()
}

fn number(bytes: &[u8]) -> u32 {
    std::str::from_utf8(bytes)
        .ok()
        .and_then(|s| s.parse().ok())
        .expect("a decimal number")
}

impl step::Guest for Faulty {
    fn step(input: Input) -> Result<Vec<Output>, StepError> {
        let record = match &input.body {
            InputBody::Record(record) => record,
            InputBody::Response(response) => return Ok(vec![out(answered(response))]),
        };
        let payload = record.payload.as_slice();
        let outputs = match payload {
            b"spin" => loop {
                std::hint::spin_loop();
            },
            b"trap" => panic!("asked to trap"),
            b"recurse" => vec![out(deep(input.offset).to_be_bytes().to_vec())],
            b"grow" => {
                let mut big = vec![0u8; 64 << 20];
                big[0] = 1;
                vec![out(vec![std::hint::black_box(big)[0]])]
            }
            b"huge" => vec![out(vec![7u8; 17 << 20])],
            b"trap-snapshot" => {
                TRAP_SNAPSHOT.set(true);
                Vec::new()
            }
            b"big-chunk" => {
                BIG_CHUNK.set(true);
                Vec::new()
            }
            b"poison" => return Err(StepError::Poison("asked to poison".to_string())),
            b"request" => vec![Output::Request(EffectRequest {
                kind: "felixd:http/fetch@0.1.0".to_string(),
                credential: None,
                target: None,
                key: None,
                body: Vec::new(),
            })],
            b"publisher" => vec![out(record
                .publisher
                .as_deref()
                .unwrap_or("-")
                .as_bytes()
                .to_vec())],
            b"meta" => {
                let key = record.key.as_deref().map_or("-".to_string(), hex);
                let text = format!(
                    "{} {} {} {} {key} {}",
                    input.source.stream,
                    input.source.incarnation,
                    input.offset,
                    input.timestamp_micros,
                    hex(payload)
                );
                vec![out(text.into_bytes())]
            }
            _ => {
                if let Some(bytes) = payload.strip_prefix(b"split:") {
                    bytes.iter().map(|&b| out(vec![b])).collect()
                } else if let Some(code) = payload.strip_prefix(b"reject:") {
                    return Err(StepError::Reject(ErrorCode {
                        code: number(code),
                        detail: "asked to reject".to_string(),
                    }));
                } else if let Some(rest) = payload.strip_prefix(b"request:") {
                    // A kind holds ':' once, so it is the first two parts.
                    let mut parts = rest.splitn(4, |&b| b == b':');
                    let namespace = String::from_utf8_lossy(parts.next().unwrap_or_default());
                    let path = String::from_utf8_lossy(parts.next().unwrap_or_default());
                    let credential = parts.next().unwrap_or_default();
                    let body = parts.next().unwrap_or_default();
                    vec![Output::Request(EffectRequest {
                        kind: format!("{namespace}:{path}"),
                        credential: (!credential.is_empty())
                            .then(|| String::from_utf8_lossy(credential).into_owned()),
                        target: None,
                        key: None,
                        body: body.to_vec(),
                    })]
                } else if let Some(rest) = payload.strip_prefix(b"addressed:") {
                    let mut parts = rest.splitn(5, |&b| b == b':');
                    let mut next =
                        || String::from_utf8_lossy(parts.next().unwrap_or_default()).into_owned();
                    let namespace = next();
                    let path = next();
                    let target = Some(next()).filter(|t| !t.is_empty());
                    let key = Some(next()).filter(|k| !k.is_empty());
                    vec![Output::Request(EffectRequest {
                        kind: format!("{namespace}:{path}"),
                        credential: None,
                        target,
                        key,
                        body: parts.next().unwrap_or_default().to_vec(),
                    })]
                } else if let Some(rest) = payload.strip_prefix(b"named:") {
                    let mut parts = rest.splitn(3, |&b| b == b':');
                    let name = String::from_utf8_lossy(parts.next().unwrap_or_default());
                    let key = parts.next().unwrap_or_default();
                    let body = parts.next().unwrap_or_default();
                    let key = (!key.is_empty()).then(|| key.to_vec());
                    vec![named(&name, key, body.to_vec())]
                } else if let Some(n) = payload.strip_prefix(b"wide:") {
                    WIDE.set(true);
                    COUNTERS.with_borrow_mut(|c| c.resize(number(n) as usize, 0));
                    Vec::new()
                } else if let Some(n) = payload.strip_prefix(b"chunks:") {
                    COUNTERS.with_borrow_mut(|c| c.resize(number(n) as usize, 0));
                    Vec::new()
                } else if let Some(i) = payload.strip_prefix(b"touch:") {
                    let value = COUNTERS.with_borrow_mut(|c| {
                        let counter = &mut c[number(i) as usize];
                        *counter += 1;
                        *counter
                    });
                    vec![out(value.to_string().into_bytes())]
                } else if let Some(mib) = payload.strip_prefix(b"leak:") {
                    let bytes = (number(mib) as usize) << 20;
                    let mut buf = vec![0u8; bytes];
                    if let Some(first) = buf.first_mut() {
                        *first = 1;
                    }
                    LEAKED.with_borrow_mut(|leaked| leaked.push(std::hint::black_box(buf)));
                    vec![out(input.offset.to_string().into_bytes())]
                } else if let Some(iters) = payload.strip_prefix(b"burn:") {
                    let mut acc = input.offset.wrapping_add(1);
                    for i in 0..number(iters) {
                        acc = std::hint::black_box(acc.wrapping_mul(6364136223846793005))
                            .wrapping_add(u64::from(i));
                    }
                    vec![out(acc.to_string().into_bytes())]
                } else {
                    vec![out(payload.to_vec())]
                }
            }
        };
        Ok(outputs)
    }
}

impl state::Guest for Faulty {
    fn snapshot() -> u32 {
        assert!(!TRAP_SNAPSHOT.get(), "asked to trap in snapshot");
        if BIG_CHUNK.get() {
            return 1;
        }
        COUNTERS.with_borrow(|c| c.len() as u32)
    }

    fn snapshot_chunk(index: u32) -> Vec<u8> {
        if BIG_CHUNK.get() {
            return vec![0; (4 << 20) + 1];
        }
        let counter = COUNTERS.with_borrow(|c| c[index as usize]);
        let mut chunk = index.to_be_bytes().to_vec();
        chunk.extend(counter.to_be_bytes());
        if WIDE.get() {
            chunk.resize(WIDE_BYTES, index as u8);
        }
        chunk
    }

    fn restore(chunks: u32) {
        COUNTERS.set(vec![0; chunks as usize]);
    }

    fn restore_chunk(index: u32, chunk: Vec<u8>) {
        WIDE.set(chunk.len() == WIDE_BYTES);
        let bytes: [u8; 8] = chunk[..8]
            .try_into()
            .expect("a chunk is eight bytes or more");
        assert_eq!(
            bytes[..4],
            index.to_be_bytes(),
            "chunk {index} is out of place"
        );
        let counter = u32::from_be_bytes(bytes[4..].try_into().unwrap());
        COUNTERS.with_borrow_mut(|c| c[index as usize] = counter);
    }

    fn inspect() -> String {
        COUNTERS.with_borrow(|c| {
            let list: Vec<String> = c.iter().map(u32::to_string).collect();
            format!("{{\"chunks\":[{}]}}", list.join(","))
        })
    }
}

export!(Faulty);
