use std::collections::{BTreeMap, BTreeSet};

use super::*;
use crate::output::{Addressed, EffectId, OutputHeader, Rejected};
use crate::response::Outcome;

const MODULE: &str = "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef";
const KIND: &str = "felixd:http/fetch@0.1.0";

fn under() -> RunsUnder {
    RunsUnder {
        limits: Limits {
            fuel_per_call: 1_000,
            max_memory_bytes: 1 << 20,
            snapshot_fuel: 5_000,
        },
        effects: Effects {
            kinds: BTreeSet::from([KIND.to_owned(), "felixd:mail/send@1.0.0".to_owned()]),
            credentials: BTreeSet::from(["billing".to_owned(), "mail".to_owned()]),
            max_outstanding: Some(2),
        },
    }
}

fn input() -> Input {
    Input {
        stream: "orders".to_owned(),
        incarnation: 3,
        offset: 41,
        step_offset: 99,
        timestamp_micros: 1_700_000_000_000_000,
        key: Some(b"k".to_vec()),
        payload: b"payload".to_vec(),
        publisher: Some("tenant-a".to_owned()),
        response: None,
        asker: Some("desk".to_owned()),
    }
}

fn response() -> Response {
    Response {
        request: EffectId {
            header: OutputHeader {
                input_offset: 7,
                index: 1,
            },
            epoch: 4,
        },
        outcome: Outcome::Error {
            code: 9,
            detail: "no".to_owned(),
        },
    }
}

fn record(name: &str, key: Option<&[u8]>, payload: &[u8]) -> Emit {
    Emit::Record(Output {
        name: name.to_owned(),
        key: key.map(<[u8]>::to_vec),
        payload: payload.to_vec(),
    })
}

fn request(credential: Option<&str>, held: bool) -> Emit {
    Emit::Request(Request {
        kind: KIND.to_owned(),
        credential: credential.map(str::to_owned),
        body: b"{}".to_vec(),
        held,
        target: None,
        key: None,
    })
}

fn given(pairs: &[(&str, &str)]) -> GuestSettings {
    let map: BTreeMap<String, String> = pairs
        .iter()
        .map(|(k, v)| ((*k).to_owned(), (*v).to_owned()))
        .collect();
    map.try_into().unwrap()
}

fn calls() -> Vec<Call> {
    let mut responding = input();
    responding.key = None;
    responding.publisher = None;
    responding.payload = Vec::new();
    responding.response = Some(response());
    vec![
        Call::Hello {
            abi: "felixd-1/wasmtime-50.0.5/x86_64".to_owned(),
            build: "0.2.0-preview.2+e9d2442".to_owned(),
            threads: 4,
        },
        Call::Compile {
            module: MODULE.to_owned(),
            bytes: b"\0asm\x0d\0\x01\0".to_vec(),
        },
        Call::Instantiate {
            given: Given {
                settings: given(&[("limit", "30"), ("value", "/temp °C"), ("zero", "")]),
                names: named(),
            },
            instance: 1,
            module: MODULE.to_owned(),
            under: under(),
        },
        Call::Instantiate {
            given: Default::default(),
            instance: 2,
            module: MODULE.to_owned(),
            under: RunsUnder {
                limits: Limits::default(),
                effects: Effects::default(),
            },
        },
        Call::RunUnder {
            instance: 1,
            under: under(),
        },
        Call::Restore {
            instance: 1,
            chunks: 2,
        },
        Call::RestoreChunk(vec![7; 100]),
        Call::RestoreChunk(Vec::new()),
        Call::Step {
            instance: 1,
            input: input(),
        },
        Call::Step {
            instance: 1,
            input: responding,
        },
        Call::Snapshot { instance: 1 },
        Call::NextChunk { instance: 1 },
        Call::Inspect { instance: 1 },
        Call::SetOutstanding {
            instance: 1,
            count: 3,
        },
        Call::Drop { instance: 1 },
    ]
}

fn answers() -> Vec<Answer> {
    vec![
        Answer::Ready {
            abi: "felixd-1/wasmtime-50.0.5/x86_64".to_owned(),
            build: "0.2.0-preview.2+e9d2442".to_owned(),
            sandbox: Sandbox {
                no_new_privs: true,
                seccomp: true,
                landlock: false,
            },
        },
        Answer::Compiled {
            contract: "0.3.0".to_owned(),
        },
        Answer::Instantiated,
        Answer::NotLoaded(LoadError::Invalid("bad magic".to_owned())),
        Answer::NotLoaded(LoadError::TooMuchCode(CodeError::Module("eof".to_owned()))),
        Answer::NotLoaded(LoadError::TooMuchCode(CodeError::Bytes(9 << 20))),
        Answer::NotLoaded(LoadError::TooMuchCode(CodeError::Functions(100_001))),
        Answer::NotLoaded(LoadError::TooMuchCode(CodeError::Locals(3))),
        Answer::NotLoaded(LoadError::TooMuchCode(CodeError::Nesting(4))),
        Answer::NotLoaded(LoadError::Imports(vec![
            "wasi:clocks".to_owned(),
            "x".to_owned(),
        ])),
        Answer::NotLoaded(LoadError::Contract01),
        Answer::NotLoaded(LoadError::UnknownContract(vec!["0.9".to_owned()])),
        Answer::NotLoaded(LoadError::NotAWorkload(Vec::new())),
        Answer::NotLoaded(LoadError::Instantiate("no".to_owned())),
        Answer::NotLoaded(LoadError::Settings("no limit".to_owned())),
        Answer::NotLoaded(LoadError::TakesNoSettings("0.4.0".to_owned())),
        Answer::NotLoaded(LoadError::CompileTimeout(30_000)),
        Answer::Stepped(StepAnswer {
            stepped: Stepped::Outputs(vec![
                record("out", None, b"a"),
                record("audit", Some(b"key"), b""),
                request(Some("billing"), false),
                request(None, true),
                Emit::Request(Request {
                    target: Some("vm/7f3c".to_owned()),
                    key: Some("vm-7f3c-start-12".to_owned()),
                    ..match request(None, false) {
                        Emit::Request(r) => r,
                        Emit::Record(_) => unreachable!(),
                    }
                }),
            ]),
            step_fuel: 900,
            outstanding: 2,
        }),
        Answer::Stepped(StepAnswer {
            stepped: Stepped::Outputs(Vec::new()),
            step_fuel: 0,
            outstanding: 0,
        }),
        Answer::Stepped(StepAnswer {
            stepped: Stepped::Rejected {
                code: 400,
                detail: "too big".to_owned(),
            },
            step_fuel: 12,
            outstanding: 1,
        }),
        Answer::TooMuchOutput {
            bytes: MAX_WRITE_BYTES as u64 + 1,
            step_fuel: 5,
            outstanding: 1,
        },
        Answer::Failed(WorkloadError::Failed(Failure {
            kind: FailureKind::StackOverflow,
            message: "stack overflow".to_owned(),
        })),
        Answer::Failed(WorkloadError::SnapshotOutOfFuel),
        Answer::Chunk(vec![1; 1000]),
        Answer::ChunksDone,
        Answer::Inspected("{\"count\":3}".to_owned()),
        Answer::Done,
    ]
}

fn header(frame: &[u8]) -> Header {
    Header::read(frame[..HEADER_BYTES].try_into().unwrap()).unwrap()
}

#[test]
fn every_call_round_trips() {
    for (n, call) in calls().into_iter().enumerate() {
        let frame = encode_call(n as u64, &call).unwrap();
        let h = header(&frame);
        assert_eq!(
            (h.call, h.kind, h.body),
            (n as u64, call.kind(), frame.len() - HEADER_BYTES)
        );
        let decoded = decode_call(&h, frame[HEADER_BYTES..].to_vec()).unwrap();
        assert_eq!(decoded, call);
    }
}

#[test]
fn every_answer_round_trips() {
    for (n, answer) in answers().into_iter().enumerate() {
        let frame = encode_answer(n as u64, &answer).unwrap();
        let h = header(&frame);
        assert_eq!((h.call, h.kind), (n as u64, answer.kind()));
        let decoded = decode_answer(&h, frame[HEADER_BYTES..].to_vec()).unwrap();
        assert_eq!(decoded, answer);
    }
}

#[test]
fn each_side_refuses_the_others_frames() {
    let call = encode_call(1, &Call::Snapshot { instance: 1 }).unwrap();
    let h = header(&call);
    assert_eq!(
        decode_answer(&h, call[HEADER_BYTES..].to_vec()),
        Err(FrameError::WrongWay(Kind::Snapshot))
    );
    assert_eq!(
        InFlight::new().admit(&h),
        Err(FrameError::WrongWay(Kind::Snapshot))
    );
    let answer = encode_answer(1, &Answer::Done).unwrap();
    let h = header(&answer);
    assert_eq!(
        decode_call(&h, Vec::new()),
        Err(FrameError::WrongWay(Kind::Done))
    );
}

fn raw_header(len: u32, call: u64, kind: u8) -> [u8; HEADER_BYTES] {
    let mut h = [0; HEADER_BYTES];
    h[0..4].copy_from_slice(&len.to_be_bytes());
    h[4..12].copy_from_slice(&call.to_be_bytes());
    h[12] = kind;
    h
}

#[test]
fn a_header_is_refused_before_its_body_is_read() {
    assert_eq!(
        Header::read(&raw_header(8, 1, 138)),
        Err(FrameError::Short(8))
    );
    assert_eq!(
        Header::read(&raw_header(9, 1, 0)),
        Err(FrameError::UnknownKind(0))
    );
    assert_eq!(
        Header::read(&raw_header(9, 1, 200)),
        Err(FrameError::UnknownKind(200))
    );
    // A chunk of one byte more than a snapshot chunk may hold.
    let len = (9 + MAX_CHUNK_BYTES + 1) as u32;
    assert_eq!(
        Header::read(&raw_header(len, 1, Kind::Chunk as u8)),
        Err(FrameError::TooLong {
            kind: Kind::Chunk,
            len: MAX_CHUNK_BYTES + 1,
            max: MAX_CHUNK_BYTES
        })
    );
    // A whole chunk is fine, and so is the largest stepped frame.
    assert!(
        Header::read(&raw_header(
            (9 + MAX_CHUNK_BYTES) as u32,
            1,
            Kind::Chunk as u8
        ))
        .is_ok()
    );
    let stepped = (9 + Kind::Stepped.max_body()) as u32;
    assert!(Header::read(&raw_header(stepped, 1, Kind::Stepped as u8)).is_ok());
    assert!(matches!(
        Header::read(&raw_header(stepped + 1, 1, Kind::Stepped as u8)),
        Err(FrameError::TooLong { .. })
    ));
    // The largest length of all is refused, whatever the kind.
    for kind in KINDS {
        assert!(matches!(
            Header::read(&raw_header(u32::MAX, 1, kind as u8)),
            Err(FrameError::TooLong { .. })
        ));
    }
    // Small kinds are bounded small.
    assert!(matches!(
        Header::read(&raw_header(9 + 1, 1, Kind::Done as u8)),
        Err(FrameError::TooLong { .. })
    ));
    assert!(matches!(
        Header::read(&raw_header(9 + 1024, 1, Kind::Ready as u8)),
        Err(FrameError::TooLong { .. })
    ));
}

#[test]
fn encoding_refuses_what_the_other_side_would() {
    let chunk = Answer::Chunk(vec![0; MAX_CHUNK_BYTES + 1]);
    assert!(matches!(
        encode_answer(1, &chunk),
        Err(FrameError::TooLong { .. })
    ));
    assert!(encode_answer(1, &Answer::Chunk(vec![0; MAX_CHUNK_BYTES])).is_ok());
    let compile = Call::Compile {
        module: "ABC".to_owned(),
        bytes: Vec::new(),
    };
    assert!(matches!(
        encode_call(1, &compile),
        Err(FrameError::Invalid(_))
    ));
    let hello = Call::Hello {
        abi: "has space".to_owned(),
        build: "b".to_owned(),
        threads: 1,
    };
    assert!(matches!(
        encode_call(1, &hello),
        Err(FrameError::Invalid(_))
    ));
    let bad_name = Answer::Stepped(StepAnswer {
        stepped: Stepped::Outputs(vec![record("Bad Name", None, b"")]),
        step_fuel: 0,
        outstanding: 0,
    });
    assert!(matches!(
        encode_answer(1, &bad_name),
        Err(FrameError::Invalid(_))
    ));
}

#[test]
fn only_a_call_in_flight_is_answered_and_only_once() {
    let mut in_flight = InFlight::new();
    in_flight.sent(5, Kind::Step);
    in_flight.sent(6, Kind::NextChunk);
    in_flight.sent(7, Kind::Restore);
    in_flight.sent(7, Kind::RestoreChunk);
    assert_eq!(in_flight.len(), 3);
    let h = |call, kind| Header {
        call,
        kind,
        body: 0,
    };
    assert_eq!(
        in_flight.admit(&h(4, Kind::Done)),
        Err(FrameError::NotInFlight(4))
    );
    assert_eq!(
        in_flight.admit(&h(5, Kind::Chunk)),
        Err(FrameError::WrongAnswer {
            call: Kind::Step,
            answer: Kind::Chunk
        })
    );
    // A refused answer leaves the call in flight; the agent kills the
    // worker anyway.
    assert_eq!(in_flight.admit(&h(5, Kind::Stepped)), Ok(Kind::Step));
    assert_eq!(
        in_flight.admit(&h(5, Kind::Stepped)),
        Err(FrameError::NotInFlight(5))
    );
    assert_eq!(
        in_flight.admit(&h(6, Kind::Done)),
        Err(FrameError::WrongAnswer {
            call: Kind::NextChunk,
            answer: Kind::Done
        })
    );
    assert_eq!(
        in_flight.admit(&h(6, Kind::ChunksDone)),
        Ok(Kind::NextChunk)
    );
    assert_eq!(in_flight.admit(&h(7, Kind::Failed)), Ok(Kind::Restore));
    assert!(in_flight.is_empty());
}

/// A worker takes only the settings a spec may hold, in their one order, so
/// what it hands a guest is what every other holder does.
#[test]
fn settings_out_of_order_or_out_of_bounds_are_refused() {
    let call = |settings: GuestSettings| Call::Instantiate {
        instance: 1,
        module: MODULE.to_owned(),
        under: RunsUnder::default(),
        given: settings.into(),
    };
    let body = |settings| encode_call(1, &call(settings)).unwrap()[HEADER_BYTES..].to_vec();
    let decode = |body: &[u8]| {
        let h = Header {
            call: 1,
            kind: Kind::Instantiate,
            body: body.len(),
        };
        decode_call(&h, body.to_vec())
    };
    let two = body(given(&[("a", "1"), ("b", "2")]));
    assert!(decode(&two).is_ok());
    let at = |name: u8| {
        two.windows(2)
            .rposition(|w| w == [1, name])
            .expect("the name follows its length")
            + 1
    };
    let mut swapped = two.clone();
    swapped[at(b'a')] = b'c';
    assert!(matches!(decode(&swapped), Err(FrameError::Invalid(_))));
    let mut twice = two.clone();
    twice[at(b'b')] = b'a';
    assert!(matches!(decode(&twice), Err(FrameError::Invalid(_))));
    let mut misnamed = two.clone();
    misnamed[at(b'b')] = b'~';
    assert!(matches!(decode(&misnamed), Err(FrameError::Invalid(_))));
}

#[test]
fn every_call_kind_has_its_answers() {
    for kind in KINDS {
        let answers = kind.answers();
        if kind.is_call() && kind != Kind::RestoreChunk {
            assert!(!answers.is_empty(), "{kind:?}");
        } else {
            assert!(answers.is_empty(), "{kind:?}");
        }
        assert!(answers.iter().all(|a| !a.is_call()), "{kind:?}");
        assert_eq!(Kind::from_u8(kind as u8), Some(kind));
    }
}

#[test]
fn only_a_snapshot_runs_out_of_snapshot_fuel() {
    let out = Answer::Failed(WorkloadError::SnapshotOutOfFuel);
    assert_eq!(check_answer(Kind::Snapshot, &out), Ok(()));
    for call in [Kind::Step, Kind::Restore, Kind::Inspect] {
        assert!(check_answer(call, &out).is_err(), "{call:?}");
    }
    let failed = Answer::Failed(WorkloadError::Failed(Failure {
        kind: FailureKind::OutOfFuel,
        message: "all fuel consumed".to_owned(),
    }));
    assert_eq!(check_answer(Kind::Restore, &failed), Ok(()));
}

#[test]
fn too_much_output_must_be_too_much() {
    let at = |bytes| Answer::TooMuchOutput {
        bytes,
        step_fuel: 0,
        outstanding: 0,
    };
    assert!(check_answer(Kind::Step, &at(MAX_WRITE_BYTES as u64)).is_err());
    assert_eq!(
        check_answer(Kind::Step, &at(MAX_WRITE_BYTES as u64 + 1)),
        Ok(())
    );
}

#[test]
fn ready_must_be_this_build() {
    let ready = |abi: &str, build: &str| Answer::Ready {
        abi: abi.to_owned(),
        build: build.to_owned(),
        sandbox: Sandbox {
            no_new_privs: true,
            seccomp: false,
            landlock: false,
        },
    };
    assert_eq!(
        check_ready(&ready("a", "b"), "a", "b").map(|s| s.no_new_privs),
        Ok(true)
    );
    assert!(check_ready(&ready("a2", "b"), "a", "b").is_err());
    assert!(check_ready(&ready("a", "b2"), "a", "b").is_err());
    assert!(check_ready(&Answer::Done, "a", "b").is_err());
}

#[test]
fn another_protocol_is_refused() {
    let mut frame = encode_answer(1, &answers()[0]).unwrap();
    frame[HEADER_BYTES..HEADER_BYTES + 2].copy_from_slice(&(PROTOCOL + 1).to_be_bytes());
    let h = header(&frame);
    assert!(matches!(
        decode_answer(&h, frame[HEADER_BYTES..].to_vec()),
        Err(FrameError::Invalid(_))
    ));
}

fn stepped(outputs: Vec<Emit>, step_fuel: u64, outstanding: u64) -> StepAnswer {
    StepAnswer {
        stepped: Stepped::Outputs(outputs),
        step_fuel,
        outstanding,
    }
}

fn check(
    answer: &StepAnswer,
    outstanding: u64,
    answers_outstanding: bool,
) -> Result<u64, FrameError> {
    check_stepped(
        answer,
        StepCheck {
            names: &GuestNames::default(),
            under: &under(),
            outstanding,
            answers_outstanding,
        },
    )
}

#[test]
fn a_step_is_checked_as_the_runtime_checks_a_guest() {
    // Two requests under a bound of two: the first is outstanding, the
    // second held.
    let ok = stepped(
        vec![
            record("out", None, b""),
            request(Some("billing"), false),
            request(None, true),
        ],
        1_000,
        2,
    );
    assert_eq!(check(&ok, 1, false), Ok(2));
    // A response that answers an outstanding request makes room for one.
    let both = stepped(vec![request(None, false), request(None, false)], 1, 2);
    assert_eq!(check(&both, 1, true), Ok(2));
    // Fuel over the call's.
    assert!(check(&stepped(Vec::new(), 1_001, 0), 0, false).is_err());
    // An unbound kind.
    let unbound = Emit::Request(Request {
        kind: "felixd:other/thing@0.1.0".to_owned(),
        credential: None,
        body: Vec::new(),
        held: false,
        target: None,
        key: None,
    });
    assert!(check(&stepped(vec![unbound], 1, 1), 0, false).is_err());
    // An unbound credential.
    assert!(
        check(
            &stepped(vec![request(Some("other"), false)], 1, 1),
            0,
            false
        )
        .is_err()
    );
    // Held when the bound is not reached, or not held when it is.
    assert!(check(&stepped(vec![request(None, true)], 1, 0), 0, false).is_err());
    assert!(check(&stepped(vec![request(None, false)], 1, 3), 2, false).is_err());
    // A count that disagrees with the agent's.
    assert!(check(&stepped(vec![request(None, false)], 1, 0), 0, false).is_err());
    assert!(check(&stepped(Vec::new(), 1, 5), 4, true).is_err());
    // A rejection keeps the count, less a response it answers.
    let rejected = StepAnswer {
        stepped: Stepped::Rejected {
            code: 1,
            detail: String::new(),
        },
        step_fuel: 1,
        outstanding: 1,
    };
    assert_eq!(check(&rejected, 2, true), Ok(1));
    assert!(check(&rejected, 2, false).is_err());
}

#[test]
fn the_check_agrees_with_hold() {
    // Whatever the bound and the count, marking a step's requests with the
    // runtime's `hold` gives an answer the check accepts with the same
    // count.
    for bound in [None, Some(1), Some(2), Some(5)] {
        for before in 0..6 {
            for requests in 0..5 {
                let mut out = Stepped::Outputs(vec![request(None, false); requests]);
                let after = crate::workload::hold(&mut out, before, bound);
                let mut under = under();
                under.effects.max_outstanding = bound;
                let answer = StepAnswer {
                    stepped: out,
                    step_fuel: 0,
                    outstanding: after,
                };
                let checked = check_stepped(
                    &answer,
                    StepCheck {
                        names: &GuestNames::default(),
                        under: &under,
                        outstanding: before,
                        answers_outstanding: false,
                    },
                );
                assert_eq!(checked, Ok(after), "{bound:?} {before} {requests}");
            }
        }
    }
}

#[test]
fn record_bytes_is_what_the_records_take() {
    let header = OutputHeader {
        input_offset: 1,
        index: 0,
    };
    let outputs = vec![
        record("out", None, b"abc"),
        record("a-longer-name", Some(b"some key"), &[0; 300]),
        request(Some("billing"), false),
        request(None, true),
    ];
    let mut total = 0;
    for output in &outputs {
        let bytes = match output {
            Emit::Record(o) => crate::output::encode_addressed(
                header,
                9,
                Addressed {
                    name: &o.name,
                    key: o.key.as_deref(),
                    payload: &o.payload,
                },
            )
            .unwrap(),
            Emit::Request(r) => crate::output::encode_request(
                header,
                9,
                Requested {
                    kind: &r.kind,
                    credential: r.credential.as_deref(),
                    body: &r.body,
                    held: r.held,
                    target: None,
                    key: None,
                },
            )
            .unwrap(),
        };
        total += bytes.len() as u64;
    }
    assert_eq!(record_bytes(&Stepped::Outputs(outputs)), total);
    let rejected = Stepped::Rejected {
        code: 3,
        detail: "why".to_owned(),
    };
    let record = crate::output::encode_rejection(
        1,
        9,
        Rejected {
            code: 3,
            detail: b"why",
        },
    );
    assert_eq!(record_bytes(&rejected), record.len() as u64);
}

#[test]
fn any_step_whose_records_fit_fits_its_frame() {
    // Each output takes fewer bytes in a frame than in its record, so the
    // frame holds the records' bytes plus the step's fixed fields.
    let fixed = 1 + 8 + 8 + 4;
    let cases = [
        Stepped::Outputs(vec![record("out", None, b"")]),
        Stepped::Outputs(vec![record("x", Some(b""), b""); 1000]),
        Stepped::Outputs(vec![request(None, false); 1000]),
        Stepped::Outputs(vec![
            request(Some("billing"), true),
            record("out", Some(b"k"), b"p"),
        ]),
        Stepped::Rejected {
            code: 0,
            detail: String::new(),
        },
    ];
    for stepped in cases {
        let body = encode_answer(
            0,
            &Answer::Stepped(StepAnswer {
                stepped: stepped.clone(),
                step_fuel: 0,
                outstanding: 0,
            }),
        )
        .unwrap()
        .len()
            - HEADER_BYTES;
        assert!(body as u64 <= fixed + record_bytes(&stepped), "{stepped:?}");
    }
    assert!(Kind::Stepped.max_body() >= MAX_WRITE_BYTES + fixed as usize);
}

#[test]
fn a_snapshot_is_pulled_no_further_than_its_bound() {
    let mut pull = SnapshotPull::new();
    let chunk = Answer::Chunk(Vec::new());
    for n in 0..MAX_CHUNKS {
        assert_eq!(pull.next(&chunk), Ok(Some(n)));
    }
    assert_eq!(pull.chunks(), MAX_CHUNKS);
    assert_eq!(
        pull.next(&chunk),
        Err(FrameError::Body(DecodeError::TooManyChunks(MAX_CHUNKS + 1)))
    );
    assert_eq!(pull.next(&Answer::ChunksDone), Ok(None));
    assert!(SnapshotPull::new().next(&Answer::Done).is_err());
}

#[test]
fn bodies_are_decoded_strictly() {
    let refuse = |kind: Kind, body: &[u8]| {
        let h = Header {
            call: 1,
            kind,
            body: body.len(),
        };
        if kind.is_call() {
            decode_call(&h, body.to_vec()).map(|_| ())
        } else {
            decode_answer(&h, body.to_vec()).map(|_| ())
        }
    };
    // Bytes after the last field.
    assert!(refuse(Kind::Snapshot, &[0; 9]).is_err());
    assert!(refuse(Kind::TooMuchOutput, &[0xff; 25]).is_err());
    // A field past the end.
    assert!(refuse(Kind::SetOutstanding, &[0; 15]).is_err());
    // A flag that is not 0 or 1, unknown sandbox bits, an unknown tag.
    let mut ready = encode_answer(1, &answers()[0]).unwrap()[HEADER_BYTES..].to_vec();
    ready[2] = 0b1000;
    assert!(refuse(Kind::Ready, &ready).is_err());
    assert!(refuse(Kind::Failed, &[2]).is_err());
    assert!(refuse(Kind::Failed, &[0, 6]).is_err());
    assert!(refuse(Kind::NotLoaded, &[11]).is_err());
    assert!(refuse(Kind::Stepped, &[2; 17]).is_err());
    // Text that is not UTF-8.
    assert!(refuse(Kind::Inspected, &[0xff]).is_err());
    assert!(refuse(Kind::Failed, &[0, 1, 0xc3]).is_err());
    // A restore of more chunks than a snapshot has.
    let mut restore = 1u64.to_be_bytes().to_vec();
    restore.extend((MAX_CHUNKS + 1).to_be_bytes());
    assert!(refuse(Kind::Restore, &restore).is_err());
    // A body of another length than its header says.
    let h = Header {
        call: 1,
        kind: Kind::Chunk,
        body: 3,
    };
    assert!(decode_answer(&h, vec![0; 2]).is_err());
}

#[test]
fn effects_must_be_canonical() {
    let frame = encode_call(
        1,
        &Call::RunUnder {
            instance: 1,
            under: under(),
        },
    )
    .unwrap();
    let body = frame[HEADER_BYTES..].to_vec();
    // The two kinds, swapped, are refused: an encoding has one form.
    let first = body
        .windows(KIND.len())
        .position(|w| w == KIND.as_bytes())
        .unwrap();
    let mail = "felixd:mail/send@1.0.0";
    let second = body
        .windows(mail.len())
        .position(|w| w == mail.as_bytes())
        .unwrap();
    assert!(first < second, "kinds are encoded in order");
    let mut swapped = body[..first - 1].to_vec();
    swapped.push(mail.len() as u8);
    swapped.extend(mail.as_bytes());
    swapped.push(KIND.len() as u8);
    swapped.extend(KIND.as_bytes());
    swapped.extend(&body[second + mail.len()..]);
    assert_eq!(swapped.len(), body.len());
    let h = Header {
        call: 1,
        kind: Kind::RunUnder,
        body: swapped.len(),
    };
    assert!(decode_call(&h, swapped).is_err());
}

/// A small generator, so the sweep below runs the same on every machine.
struct XorShift(u64);

impl XorShift {
    fn next(&mut self) -> u64 {
        self.0 ^= self.0 << 13;
        self.0 ^= self.0 >> 7;
        self.0 ^= self.0 << 17;
        self.0
    }

    fn below(&mut self, n: usize) -> usize {
        (self.next() % n as u64) as usize
    }
}

/// Reads `frame` as the agent or a worker would: the header, then the body
/// only if the header passed. Returns the frame it re-encodes to, if every
/// step accepted it.
fn read(frame: &[u8]) -> Option<Vec<u8>> {
    let head: &[u8; HEADER_BYTES] = frame.get(..HEADER_BYTES)?.try_into().ok()?;
    let h = Header::read(head).ok()?;
    let body = frame[HEADER_BYTES..].to_vec();
    if body.len() != h.body {
        return None;
    }
    if h.kind.is_call() {
        let call = decode_call(&h, body).ok()?;
        assert_eq!(call.kind(), h.kind);
        Some(encode_call(h.call, &call).expect("a decoded call encodes"))
    } else {
        let answer = decode_answer(&h, body).ok()?;
        assert_eq!(answer.kind(), h.kind);
        Some(encode_answer(h.call, &answer).expect("a decoded answer encodes"))
    }
}

#[test]
fn mutated_frames_are_refused_or_read_back_exactly() {
    // Every frame this build writes, mutated many ways: no input panics,
    // and whatever is accepted is a frame in its one encoding, so a worker
    // cannot smuggle bytes the agent did not read. `cargo fuzz` runs the
    // same reader for longer.
    let mut frames: Vec<Vec<u8>> = calls()
        .iter()
        .enumerate()
        .map(|(n, c)| encode_call(n as u64, c).unwrap())
        .collect();
    frames.extend(
        answers()
            .iter()
            .enumerate()
            .map(|(n, a)| encode_answer(n as u64, a).unwrap()),
    );
    let mut rng = XorShift(0x9e37_79b9_7f4a_7c15);
    let mut accepted = 0;
    for _ in 0..200_000 {
        let mut frame = frames[rng.below(frames.len())].clone();
        for _ in 0..=rng.below(3) {
            if frame.is_empty() {
                break;
            }
            match rng.below(5) {
                0 => {
                    let at = rng.below(frame.len());
                    frame[at] ^= 1 << rng.below(8);
                }
                1 => {
                    let at = rng.below(frame.len());
                    frame[at] = rng.next() as u8;
                }
                2 => frame.truncate(rng.below(frame.len() + 1)),
                3 => {
                    let extra = rng.below(8);
                    frame.extend((0..extra).map(|_| rng.next() as u8));
                }
                _ => {
                    // Make the length agree with a body of another size.
                    if frame.len() >= 4 {
                        let len = (frame.len() as u32).saturating_sub(4);
                        frame[0..4].copy_from_slice(&len.to_be_bytes());
                    }
                }
            }
        }
        if let Some(again) = read(&frame) {
            assert_eq!(again, frame, "accepted a frame that reads back differently");
            accepted += 1;
        }
    }
    assert!(accepted > 0, "the sweep never produced a valid frame");
}

#[test]
fn every_frame_this_build_writes_is_read_back_exactly() {
    for (n, call) in calls().iter().enumerate() {
        let frame = encode_call(n as u64, call).unwrap();
        assert_eq!(read(&frame), Some(frame));
    }
    for (n, answer) in answers().iter().enumerate() {
        let frame = encode_answer(n as u64, answer).unwrap();
        assert_eq!(read(&frame), Some(frame));
    }
}

fn spec(owner: Option<&str>, inputs: &[&str]) -> crate::spec::WorkloadSpec {
    use crate::spec::{WorkloadSpec, WorkloadState};
    WorkloadSpec {
        reads_output: Default::default(),
        start_from: None,
        names: Default::default(),
        settings: Default::default(),
        owner: owner.map(str::to_owned),
        on: Default::default(),
        labels: Default::default(),
        render: false,
        module: MODULE.to_owned(),
        inputs: inputs.iter().map(|i| (*i).to_owned()).collect(),
        output: "wl.a.out".to_owned(),
        snapshot_every: 10,
        snapshot_every_ms: None,
        snapshot_every_fuel: None,
        keep_snapshots: None,
        archive_every: None,
        keep_archive: None,
        restart_intensity: None,
        change: None,
        upgrades: Vec::new(),
        state: WorkloadState::Running,
        group: None,
        limits: Limits::default(),
        failure: None,
        effects: Default::default(),
        skips: Default::default(),
        reads: 0,
        abi: None,
        record: None,
        view: None,
        answers: None,
    }
}

#[test]
fn a_key_separates_whatever_admission_grants_apart() {
    let base = Key::of("a", &spec(Some("billing"), &["orders"]), MODULE);
    // Another workload of the same owner, module, effects and inputs shares.
    assert_eq!(
        Key::of("b", &spec(Some("billing"), &["orders"]), MODULE),
        base
    );
    // Any difference separates.
    assert_ne!(
        Key::of("a", &spec(Some("other"), &["orders"]), MODULE),
        base
    );
    assert_ne!(
        Key::of("a", &spec(Some("billing"), &["payments"]), MODULE),
        base
    );
    assert_ne!(
        Key::of("a", &spec(Some("billing"), &["orders"]), &"1".repeat(64)),
        base
    );
    let mut bound = spec(Some("billing"), &["orders"]);
    bound.effects.kinds.insert(KIND.to_owned());
    assert_ne!(Key::of("a", &bound, MODULE), base);
    let mut credential = spec(Some("billing"), &["orders"]);
    credential.effects.credentials.insert("billing".to_owned());
    assert_ne!(Key::of("a", &credential, MODULE), base);
    // A workload with no owner shares with nothing else, and never with an
    // owner of the same name.
    let unowned = Key::of("billing", &spec(None, &["orders"]), MODULE);
    assert_eq!(unowned.principal, Principal::Unowned("billing".to_owned()));
    assert_ne!(unowned, base);
    assert_ne!(Key::of("b", &spec(None, &["orders"]), MODULE), unowned);
}

/// A sandbox names the measures it lacks, in a fixed order.
#[test]
fn a_sandbox_names_what_it_lacks() {
    assert_eq!(
        Sandbox::default().missing(),
        ["no_new_privs", "seccomp", "landlock"]
    );
    let whole = Sandbox {
        no_new_privs: true,
        seccomp: true,
        landlock: true,
    };
    assert!(whole.missing().is_empty());
    let no_landlock = Sandbox {
        landlock: false,
        ..whole
    };
    assert_eq!(no_landlock.missing(), ["landlock"]);
}

/// A step's answer of empty outputs, `count` of them, as a worker would
/// frame it: a few bytes each, which decode to far more.
fn empty_outputs(count: u32) -> Vec<u8> {
    let mut body = vec![0];
    body.extend(0u64.to_be_bytes());
    body.extend(0u64.to_be_bytes());
    body.extend(count.to_be_bytes());
    for _ in 0..count {
        // An output named "o", with no key and an empty payload.
        body.extend([0, 1, b'o', 0]);
        body.extend(0u32.to_be_bytes());
    }
    let mut frame = Vec::new();
    // The length counts the call id and the kind with the body.
    frame.extend((body.len() as u32 + 9).to_be_bytes());
    frame.extend(7u64.to_be_bytes());
    frame.push(Kind::Stepped as u8);
    frame.extend(body);
    frame
}

/// A frame of empty outputs is refused once their records would take more
/// than one write, which bounds what it decodes to; one under that is read.
#[test]
fn a_step_answer_is_refused_past_one_writes_worth_of_records() {
    // Each empty output named "o" is a 25-byte record.
    let fits = (MAX_WRITE_BYTES / 25) as u32;
    for (count, ok) in [(fits, true), (fits + 1, false), (1_000_000, false)] {
        let frame = empty_outputs(count);
        let header = header(&frame);
        let decoded = decode_answer(&header, frame[HEADER_BYTES..].to_vec());
        assert_eq!(decoded.is_ok(), ok, "{count} outputs: {decoded:?}");
    }
}

/// A decoded step whose records take more than one write breaks the
/// protocol, rather than reaching the runner as poison.
#[test]
fn a_step_over_one_write_does_not_pass_the_check() {
    let over = stepped(vec![record("out", None, &vec![0; MAX_WRITE_BYTES])], 0, 0);
    let error = check(&over, 0, false).unwrap_err();
    assert!(error.to_string().contains("one write"), "{error}");
}

/// A refused module's names are cut to [`MAX_NAMES`] when encoded, and a
/// frame with more is refused.
#[test]
fn a_list_of_names_is_bounded() {
    let names: Vec<String> = (0..MAX_NAMES + 5).map(|n| format!("import-{n}")).collect();
    let frame = encode_answer(3, &Answer::NotLoaded(LoadError::Imports(names.clone()))).unwrap();
    let decoded = decode_answer(&header(&frame), frame[HEADER_BYTES..].to_vec()).unwrap();
    assert_eq!(
        decoded,
        Answer::NotLoaded(LoadError::Imports(names[..MAX_NAMES].to_vec()))
    );
    // The same frame with its count raised past the bound.
    let mut over = frame.clone();
    let count = HEADER_BYTES + 1;
    over[count..count + 4].copy_from_slice(&(MAX_NAMES as u32 + 1).to_be_bytes());
    let error = decode_answer(&header(&over), over[HEADER_BYTES..].to_vec()).unwrap_err();
    assert!(error.to_string().contains("names"), "{error}");
}

/// Writes a frame of every call and answer the tests know, and a step of
/// many empty outputs, to the directory `FELIXD_FUZZ_SEEDS` names: the
/// fuzz target's seeds, in `fuzz/seeds/worker_frames`. Run it by hand
/// after the frames change.
#[test]
#[ignore = "writes the fuzz target's seeds"]
fn write_fuzz_seeds() {
    let dir = std::path::PathBuf::from(std::env::var("FELIXD_FUZZ_SEEDS").unwrap());
    std::fs::create_dir_all(&dir).unwrap();
    let mut frames: Vec<Vec<u8>> = calls()
        .iter()
        .map(|call| encode_call(1, call).unwrap())
        .collect();
    frames.extend(
        answers()
            .iter()
            .map(|answer| encode_answer(1, answer).unwrap()),
    );
    frames.push(empty_outputs(1_000));
    for (n, frame) in frames.iter().enumerate() {
        std::fs::write(dir.join(format!("{n:03}-{:?}", header(frame).kind)), frame).unwrap();
    }
}

fn named() -> GuestNames {
    serde_json::from_str(
        r#"{
            "in": {"read": "orders"},
            "model": {"ask": {"kind": "felixd:http/fetch@0.1.0",
                              "target": "https://models.example/v1/",
                              "credential": "billing"}},
            "status": {"ask": {"kind": "felixd:http/fetch@0.1.0"}}
        }"#,
    )
    .unwrap()
}

/// What a step of a workload with names asked for is held to them, not to the
/// lists a spec without names has: a worker whose guest broke out cannot send
/// one name's credential to another's target.
#[test]
fn a_named_step_asks_only_for_what_a_name_is_bound_to() {
    let names = named();
    let asked = |target: Option<&str>, credential: Option<&str>| {
        let answer = StepAnswer {
            stepped: Stepped::Outputs(vec![Emit::Request(Request {
                kind: KIND.to_owned(),
                credential: credential.map(str::to_owned),
                body: Vec::new(),
                held: false,
                target: target.map(str::to_owned),
                key: None,
            })]),
            step_fuel: 0,
            outstanding: 1,
        };
        let under = RunsUnder::default();
        check_stepped(
            &answer,
            StepCheck {
                under: &under,
                names: &names,
                outstanding: 0,
                answers_outstanding: false,
            },
        )
    };
    let chat = Some("https://models.example/v1/chat");
    assert_eq!(asked(chat, Some("billing")), Ok(1));
    assert_eq!(asked(None, None), Ok(1));
    for (target, credential) in [
        (chat, None),
        (None, Some("billing")),
        (Some("https://models.example/v1/../v2"), Some("billing")),
        (Some("https://other.example/v1/chat"), Some("billing")),
    ] {
        assert!(asked(target, credential).is_err(), "{target:?}");
    }
}

/// Workloads that may ask for the same things in another pairing share no
/// worker.
#[test]
fn a_key_tells_which_credential_goes_where() {
    let spec = |one: &str, two: &str| -> crate::spec::WorkloadSpec {
        serde_json::from_str(&format!(
            r#"{{"module": "{MODULE}", "input": "in", "output": "wl.a.out", "state": "running",
                "names": {{
                  "in": {{"read": "in"}},
                  "x": {{"ask": {{"kind": "{KIND}", "target": "https://x.example/", "credential": "{one}"}}}},
                  "y": {{"ask": {{"kind": "{KIND}", "target": "https://y.example/", "credential": "{two}"}}}}
                }}}}"#
        ))
        .unwrap()
    };
    let key = |spec| Key::of("a", &spec, MODULE);
    assert_eq!(key(spec("p", "q")), key(spec("p", "q")));
    assert_ne!(key(spec("p", "q")), key(spec("q", "p")));
}
