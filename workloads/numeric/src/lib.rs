//! Floating point arithmetic for the cross instruction set replay (#62). See
//! README.md for the inputs.
//!
//! Most probes are operations that compile to one Wasm instruction each:
//! arithmetic, `sqrt` to `f32.sqrt`, `round_ties_even` to `f32.nearest`,
//! `ceil` to `f32.ceil`, the conversions between `f32` and `f64`, and `as` to
//! the saturating conversion to an integer. So what runs is the instruction,
//! whose NaN results the host canonicalizes, not a library routine that
//! might avoid a NaN. `min` and `max` ignore a NaN operand by Rust's rules.

use std::cell::RefCell;

wit_bindgen::generate!({
    path: "../../wit/0.2",
    world: "workload",
});

use exports::felixd::workload::state;
use exports::felixd::workload::step::{
    self, Addressed, ErrorCode, Input, InputBody, Output, StepError,
};

/// The rejection code for an input this fixture does not take.
const MALFORMED: u32 = 1;
const FEATURES: usize = 8;
const RATE: f32 = 0.01;
const PAGE: usize = 64 << 10;
const STATE_LEN: usize = 4 * FEATURES + 4 + 8 + 8;

#[derive(Default)]
struct State {
    weights: [f32; FEATURES],
    bias: f32,
    /// The sum of squared errors, in `f64`.
    loss: f64,
    steps: u64,
    /// Pages kept by `2` inputs. Not in the snapshot: it only grows memory.
    kept: Vec<Vec<u8>>,
}

thread_local! {
    static STATE: RefCell<State> = RefCell::new(State::default());
}

fn reject(detail: String) -> StepError {
    StepError::Reject(ErrorCode {
        code: MALFORMED,
        detail,
    })
}

fn f32_at(bytes: &[u8], i: usize) -> f32 {
    f32::from_le_bytes(bytes[4 * i..4 * i + 4].try_into().expect("four bytes"))
}

fn u32_of(body: &[u8]) -> Result<u32, StepError> {
    let bytes: [u8; 4] = body
        .try_into()
        .map_err(|_| reject(format!("a count is 4 bytes, not {}", body.len())))?;
    Ok(u32::from_le_bytes(bytes))
}

fn train(state: &mut State, body: &[u8]) -> Result<Vec<u8>, StepError> {
    if body.len() != 4 * (FEATURES + 1) {
        return Err(reject(format!(
            "a sample is {} bytes, not {}",
            4 * (FEATURES + 1),
            body.len()
        )));
    }
    let x: [f32; FEATURES] = std::array::from_fn(|i| f32_at(body, i));
    let target = f32_at(body, FEATURES);
    let mut y = state.bias;
    for (w, x) in state.weights.iter().zip(&x) {
        y += w * x;
    }
    let h = y.tanh();
    let err = target - h;
    for (w, x) in state.weights.iter_mut().zip(&x) {
        *w += RATE * err * x;
    }
    state.bias += RATE * err;
    state.loss += f64::from(err) * f64::from(err);
    state.steps += 1;

    let wide = f64::from(x[2]) * 1e300;
    let mut out = Vec::new();
    for v in [
        y,
        h,
        err,
        y.sqrt(),
        x[0] / x[1],
        x[0].min(x[1]),
        x[2].max(-0.0),
        y.round_ties_even(),
        x[3].ceil(),
        (state.loss * 1e-30) as f32,
        x[4] * 0.0,
        x[5] - x[6],
    ] {
        out.extend(v.to_bits().to_le_bytes());
    }
    for v in [
        state.loss.max(f64::from(x[6])),
        wide * wide - f64::from(x[3]) * wide,
        f64::from(x[7]).sqrt(),
    ] {
        out.extend(v.to_bits().to_le_bytes());
    }
    out.extend((x[7] as i32).to_le_bytes());
    Ok(out)
}

fn burn(count: u32) -> Vec<u8> {
    let mut v = 1.0f32;
    for i in 0..count {
        v = (v * v + i as f32).sqrt() / 1.5;
    }
    v.to_bits().to_le_bytes().to_vec()
}

fn grow(state: &mut State, count: u32) -> Vec<u8> {
    for _ in 0..count {
        state.kept.push(vec![0xa5; PAGE]);
    }
    ((state.kept.len() * PAGE) as u64).to_le_bytes().to_vec()
}

struct Numeric;

impl step::Guest for Numeric {
    fn step(input: Input) -> Result<Vec<Output>, StepError> {
        let InputBody::Record(record) = input.body else {
            return Err(StepError::Poison(
                "numeric takes no effect responses".to_string(),
            ));
        };
        let payload = record.payload;
        let Some((&tag, body)) = payload.split_first() else {
            return Err(reject("an input has at least a tag byte".to_string()));
        };
        let out = STATE.with_borrow_mut(|state| match tag {
            0 => train(state, body),
            1 => Ok(burn(u32_of(body)?)),
            2 => Ok(grow(state, u32_of(body)?)),
            _ => Err(reject(format!("no input has tag {tag}"))),
        })?;
        Ok(vec![Output::Record(Addressed {
            name: "out".to_string(),
            key: None,
            payload: out,
        })])
    }
}

impl state::Guest for Numeric {
    fn snapshot() -> u32 {
        1
    }

    fn snapshot_chunk(_index: u32) -> Vec<u8> {
        STATE.with_borrow(|state| {
            let mut out = Vec::with_capacity(STATE_LEN);
            for w in state.weights {
                out.extend(w.to_bits().to_le_bytes());
            }
            out.extend(state.bias.to_bits().to_le_bytes());
            out.extend(state.loss.to_bits().to_le_bytes());
            out.extend(state.steps.to_le_bytes());
            out
        })
    }

    fn restore(chunks: u32) {
        assert_eq!(chunks, 1, "numeric state is one chunk");
    }

    fn restore_chunk(_index: u32, chunk: Vec<u8>) {
        assert_eq!(chunk.len(), STATE_LEN, "numeric state is {STATE_LEN} bytes");
        STATE.with_borrow_mut(|state| {
            state.weights = std::array::from_fn(|i| f32_at(&chunk, i));
            state.bias = f32_at(&chunk, FEATURES);
            let at = 4 * FEATURES + 4;
            state.loss = f64::from_bits(u64::from_le_bytes(
                chunk[at..at + 8].try_into().expect("eight bytes"),
            ));
            state.steps = u64::from_le_bytes(chunk[at + 8..].try_into().expect("eight bytes"));
        });
    }

    fn inspect() -> String {
        STATE.with_borrow(|state| {
            let weights: Vec<String> = state
                .weights
                .iter()
                .map(|w| format!("\"{:08x}\"", w.to_bits()))
                .collect();
            format!(
                "{{\"steps\":{},\"bias\":\"{:08x}\",\"loss\":\"{:016x}\",\"weights\":[{}]}}",
                state.steps,
                state.bias.to_bits(),
                state.loss.to_bits(),
                weights.join(",")
            )
        })
    }
}

export!(Numeric);
