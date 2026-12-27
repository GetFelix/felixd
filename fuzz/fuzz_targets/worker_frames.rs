//! The reader a holder runs over a worker's frames (#379), and the one a
//! worker runs over the agent's. Whatever the bytes, it must not panic, and
//! a frame it accepts must encode back to the same bytes: a worker cannot
//! get bytes past the agent that the agent did not read.
#![no_main]

use std::collections::BTreeMap;

use felixd_core::guest_names::{Ask, Binding, Bound, GuestNames};
use felixd_core::spec::{Effects, Limits, RunsUnder};
use felixd_core::worker::{
    self, Answer, HEADER_BYTES, Header, InFlight, Kind, SnapshotPull, StepCheck,
};
use libfuzzer_sys::fuzz_target;

fuzz_target!(|data: &[u8]| {
    let Some(head) = data.get(..HEADER_BYTES) else {
        return;
    };
    let Ok(header) = Header::read(head.try_into().expect("13 bytes")) else {
        return;
    };
    let body = data[HEADER_BYTES..].to_vec();
    if body.len() != header.body {
        return;
    }
    if header.kind.is_call() {
        if let Ok(call) = worker::decode_call(&header, body) {
            let again = worker::encode_call(header.call, &call).expect("a decoded call encodes");
            assert_eq!(again, data);
        }
        return;
    }
    // As the agent: the frame answers whichever call it may answer.
    let Some(&call) = [
        Kind::Hello,
        Kind::Compile,
        Kind::Instantiate,
        Kind::Step,
        Kind::Snapshot,
        Kind::NextChunk,
        Kind::Inspect,
    ]
    .iter()
    .find(|c| c.answers().contains(&header.kind)) else {
        return;
    };
    let mut in_flight = InFlight::new();
    in_flight.sent(header.call, call);
    assert_eq!(in_flight.admit(&header), Ok(call));
    let Ok(answer) = worker::decode_answer(&header, body) else {
        return;
    };
    let again = worker::encode_answer(header.call, &answer).expect("a decoded answer encodes");
    assert_eq!(again, data);
    let _ = worker::check_answer(call, &answer);
    let _ = worker::check_ready(&answer, "abi", "build");
    if let Answer::Stepped(step) = &answer {
        let under = RunsUnder {
            limits: Limits::default(),
            effects: Effects {
                kinds: ["felixd:http/fetch@0.1.0".to_owned()].into(),
                credentials: ["billing".to_owned()].into(),
                max_outstanding: Some(2),
            },
        };
        for names in [GuestNames::default(), one_name()] {
            for outstanding in [0, 1, 2, u64::MAX] {
                for answers_outstanding in [false, true] {
                    let _ = worker::check_stepped(
                        step,
                        StepCheck {
                            under: &under,
                            names: &names,
                            outstanding,
                            answers_outstanding,
                        },
                    );
                }
            }
        }
        let _ = worker::record_bytes(&step.stepped);
    }
    if call == Kind::NextChunk {
        let _ = SnapshotPull::new().next(&answer);
    }
});

/// A name that covers what lies below its target, so a request's target is
/// read as well (#454).
fn one_name() -> GuestNames {
    let ask = Ask {
        kind: "felixd:http/fetch@0.1.0".to_owned(),
        target: Some("https://billing.example/v1/".to_owned()),
        credential: Some("billing".to_owned()),
    };
    let binding = Binding {
        to: Bound::Ask(ask),
        from: None,
    };
    GuestNames::try_from(BTreeMap::from([("service".to_owned(), binding)])).expect("a valid name")
}
