//! Inputs for the runtime tests.

// Each test binary uses only some of these.
#![allow(dead_code)]

use felixd_runtime::{Emit, Input, Output, Stepped, Workload, WorkloadError};

pub(crate) const STREAM: &str = "in";

/// The input at `offset` with `payload`, stamped `offset * 1000`.
pub(crate) fn input(offset: u64, payload: &[u8]) -> Input<'_> {
    Input {
        stream: STREAM,
        incarnation: 0,
        offset,
        step_offset: offset,
        timestamp_micros: offset * 1000,
        key: None,
        payload,
        publisher: None,
        response: None,
        asker: None,
    }
}

/// Steps `payload` at offset 0 and returns the outputs' payloads, panicking
/// on a rejection.
pub(crate) fn payloads(wl: &mut Workload, payload: &[u8]) -> Result<Vec<Vec<u8>>, WorkloadError> {
    match wl.step(input(0, payload))? {
        Stepped::Outputs(outputs) => Ok(outputs.into_iter().map(|o| record(o).payload).collect()),
        Stepped::Rejected { code, detail } => panic!("rejected with {code}: {detail}"),
    }
}

pub(crate) fn outputs(stepped: Stepped) -> Vec<Output> {
    match stepped {
        Stepped::Outputs(outputs) => outputs.into_iter().map(record).collect(),
        Stepped::Rejected { code, detail } => panic!("rejected with {code}: {detail}"),
    }
}

/// The record `emit` holds, panicking on a request.
pub(crate) fn record(emit: Emit) -> Output {
    match emit {
        Emit::Record(output) => output,
        Emit::Request(request) => panic!("asked for a {} effect", request.kind),
    }
}
