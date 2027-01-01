//! Answers each call with its body in upper case; see README.md.

use std::cell::RefCell;

use felixd_core::calls::{self, Answer, Call, GATEWAYS_SETTING, TrustedGateways};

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
static SNAPSHOT_LAYOUT: [u8; 25] = *br#"{"format":"echo-calls.1"}"#;

/// How long answers are kept, as the test's spec says.
const KEEP_S: u32 = 600;

thread_local! {
    static GATEWAYS: RefCell<TrustedGateways> = const { RefCell::new(TrustedGateways::empty()) };
}

struct Echo;

impl settings::Guest for Echo {
    fn configure(settings: Vec<Setting>) -> Result<(), String> {
        for setting in &settings {
            if setting.name != GATEWAYS_SETTING {
                return Err(format!("unknown setting: {}", setting.name));
            }
        }
        let trusted = TrustedGateways::from_settings(
            settings.iter().map(|s| (s.name.as_str(), s.value.as_str())),
        )?;
        GATEWAYS.set(trusted);
        Ok(())
    }
}

impl step::Guest for Echo {
    fn step(input: Input) -> Result<Vec<Output>, StepError> {
        let InputBody::Record(record) = input.body else {
            return Err(StepError::Poison(
                "echo-calls asks for no effects".to_owned(),
            ));
        };
        let reject = |detail: String| {
            StepError::Reject(ErrorCode {
                code: calls::refused::MALFORMED,
                detail,
            })
        };
        let publisher = record
            .publisher
            .ok_or_else(|| reject("a call with no publisher has no caller".to_owned()))?;
        let (call, body) = Call::decode(&record.payload).map_err(|e| reject(e.to_string()))?;
        let caller = calls::publisher_caller(&publisher);
        let (answer, body) =
            match GATEWAYS.with_borrow(|gw| call.verify_gateway(Some(&publisher), &caller, gw)) {
                Err(refused) => (refused, Vec::new()),
                Ok(info) => match call.take_up(input.timestamp_micros, KEEP_S) {
                    Ok(()) if call.what == "test:echo/caller@1" => (
                        Answer::Answered,
                        info.effective_caller().as_bytes().to_vec(),
                    ),
                    Ok(()) => (Answer::Answered, body.to_ascii_uppercase()),
                    Err(answer) => (answer, Vec::new()),
                },
            };
        Ok(vec![Output::Record(Addressed {
            name: calls::ANSWER.to_owned(),
            key: Some(calls::answer_key(&caller, &call.id).into_bytes()),
            payload: answer.encode(&body),
        })])
    }
}

impl state::Guest for Echo {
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

export!(Echo);
