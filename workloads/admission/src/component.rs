// The admission component around `felixd_core::admission::decide`, shared by
// `admission`, `admission-strict` and `admission-requesters`, which differ only
// in `policy()`.

wit_bindgen::generate!({
    path: "../../wit/0.3",
    world: "workload",
});

use exports::felixd::workload::state;
use exports::felixd::workload::step::{self, Addressed, Input, InputBody, Output, StepError};
use felixd_core::admission::decide;

// Admission keeps no state, and says so, so `felixd run --upgrade-at` can
// switch its module: a module that keeps no state takes over from any other
// (`felixd_core::module::STATELESS_LAYOUT`). The `before-inputs` variant,
// which stands in for admission as 0.1.1 shipped it in tests, declares
// nothing.
#[cfg(not(feature = "before-inputs"))]
#[used]
#[unsafe(link_section = "felixd.snapshot")]
static SNAPSHOT_LAYOUT: [u8; 40] = *br#"{"format":"felixd.stateless","reads":[]}"#;

struct Component;

impl step::Guest for Component {
    /// One decision per request, a rejection included, so every request is
    /// answered on the output stream.
    fn step(input: Input) -> Result<Vec<Output>, StepError> {
        let InputBody::Record(record) = input.body else {
            return Err(StepError::Poison(
                "admission takes no effect responses".to_string(),
            ));
        };
        // The publisher is what the broker authenticated. Nothing inside the
        // payload says who asked.
        let decision = decide(
            &policy(),
            input.offset,
            record.publisher.as_deref(),
            &record.payload,
        );
        let key = (!decision.id.is_empty()).then(|| decision.id.as_bytes().to_vec());
        Ok(vec![Output::Record(Addressed {
            name: "out".to_string(),
            key,
            payload: decision.encode(),
        })])
    }
}

// Admission keeps no state: a decision depends on its request and the policy
// alone, so a snapshot is empty and any replay can start anywhere.
impl state::Guest for Component {
    fn snapshot() -> u32 {
        1
    }

    fn snapshot_chunk(_index: u32) -> Vec<u8> {
        Vec::new()
    }

    fn restore(_chunks: u32) {}

    fn restore_chunk(_index: u32, _chunk: Vec<u8>) {}

    fn inspect() -> String {
        "{}".to_string()
    }
}

export!(Component);
