//! The scheduler: reads spec records from `sys.specs` and node facts from
//! `sys.facts`, and outputs an assignment each time where a workload should
//! run changes. The logic is `felixd_core::schedule::Scheduler`; this is the
//! component around it.

use std::cell::RefCell;

use felixd_core::schedule::{Record, Scheduler};

wit_bindgen::generate!({
    path: "../../wit/0.2",
    world: "workload",
});

use exports::felixd::workload::state;
use exports::felixd::workload::step::{
    self, Addressed, ErrorCode, Input, InputBody, Output, StepError,
};

/// The rejection code for an input the scheduler cannot read.
const UNREADABLE: u32 = 1;
/// Snapshot chunks are at most this long, well under the host's limit.
const CHUNK: usize = 1 << 20;

thread_local! {
    static STATE: RefCell<Scheduler> = RefCell::new(Scheduler::default());
    /// The snapshot being taken, or the chunks of the one being restored.
    static CHUNKS: RefCell<Vec<u8>> = const { RefCell::new(Vec::new()) };
    /// How many chunks the restore under way has.
    static RESTORING: std::cell::Cell<u32> = const { std::cell::Cell::new(0) };
    /// Why the last restore failed. Every step then poisons the workload
    /// with it, rather than a trap in `restore-chunk` that says nothing.
    static BROKEN: RefCell<Option<String>> = const { RefCell::new(None) };
}

struct Component;

impl step::Guest for Component {
    fn step(input: Input) -> Result<Vec<Output>, StepError> {
        if let Some(reason) = BROKEN.with_borrow(Clone::clone) {
            return Err(StepError::Poison(reason));
        }
        let InputBody::Record(record) = input.body else {
            return Err(StepError::Poison(
                "the scheduler takes no effect responses".to_string(),
            ));
        };
        let changed = STATE.with_borrow_mut(|s| {
            s.step(
                &input.source.stream,
                input.offset,
                input.timestamp_micros,
                &record.payload,
            )
        });
        let changed = changed.map_err(|refused| {
            StepError::Reject(ErrorCode {
                code: UNREADABLE,
                detail: refused.to_string(),
            })
        })?;
        Ok(changed
            .into_iter()
            .map(policy)
            .map(|r| {
                Output::Record(Addressed {
                    name: "out".to_string(),
                    key: r.key().map(|k| k.as_bytes().to_vec()),
                    payload: r.encode(),
                })
            })
            .collect())
    }
}

/// The records as the scheduler gives them.
#[cfg(not(feature = "renamed-nodes"))]
fn policy(record: Record) -> Record {
    record
}

/// Every node renamed, so each assignment differs from the scheduler's.
#[cfg(feature = "renamed-nodes")]
fn policy(mut record: Record) -> Record {
    use felixd_core::schedule::Change;
    let rename = |node: &mut String| *node = format!("moved-{node}");
    match &mut record.change {
        Change::Assign {
            node: Some(node), ..
        }
        | Change::Return { node, .. } => rename(node),
        Change::Group { members, .. } => members.values_mut().for_each(rename),
        Change::Table {
            assignments,
            groups,
            ..
        } => {
            assignments.values_mut().for_each(rename);
            groups
                .values_mut()
                .flat_map(|members| members.values_mut())
                .for_each(rename);
        }
        Change::Assign { node: None, .. } | Change::Progress | Change::Relisted { .. } => {}
    }
    record
}

impl state::Guest for Component {
    fn snapshot() -> u32 {
        let bytes = STATE.with_borrow(Scheduler::encode);
        let chunks = bytes.len().div_ceil(CHUNK).max(1);
        CHUNKS.set(bytes);
        u32::try_from(chunks).expect("the scheduler state fits in u32 chunks")
    }

    fn snapshot_chunk(index: u32) -> Vec<u8> {
        let start = index as usize * CHUNK;
        CHUNKS.with_borrow(|bytes| {
            bytes[start.min(bytes.len())..(start + CHUNK).min(bytes.len())].to_vec()
        })
    }

    fn restore(chunks: u32) {
        CHUNKS.set(Vec::new());
        RESTORING.set(chunks);
    }

    fn restore_chunk(index: u32, chunk: Vec<u8>) {
        CHUNKS.with_borrow_mut(|bytes| bytes.extend(chunk));
        if index + 1 == RESTORING.get() {
            let bytes = CHUNKS.take();
            match Scheduler::decode(&bytes) {
                Ok(state) => STATE.set(state),
                Err(error) => BROKEN.set(Some(format!(
                    "the scheduler snapshot does not decode: {error}"
                ))),
            }
        }
    }

    fn inspect() -> String {
        String::from_utf8(STATE.with_borrow(Scheduler::encode)).expect("JSON is UTF-8")
    }
}

export!(Component);
