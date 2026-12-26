use super::*;

fn id() -> EffectId {
    EffectId {
        header: OutputHeader {
            input_offset: 41,
            index: 2,
        },
        epoch: 7,
    }
}

fn every_outcome() -> Vec<Outcome> {
    vec![
        Outcome::Ok(b"200 OK".to_vec()),
        Outcome::Ok(Vec::new()),
        Outcome::Error {
            code: 503,
            detail: "unavailable".to_owned(),
        },
        Outcome::Timeout,
        Outcome::Unknown,
        Outcome::Backpressure,
        Outcome::Held,
        Outcome::Fired {
            at: 1_700_000_000_000_000,
        },
    ]
}

#[test]
fn every_outcome_round_trips() {
    for outcome in every_outcome() {
        let response = Response {
            request: id(),
            outcome,
        };
        let record = encode(9, &response);
        let decoded = decode(&record).unwrap();
        assert_eq!(decoded.epoch(), 9);
        assert_eq!(decoded.response(), Some(&response));
    }
}

#[test]
fn the_layout_is_fixed() {
    let record = encode(
        9,
        &Response {
            request: id(),
            outcome: Outcome::Error {
                code: 1,
                detail: "x".to_owned(),
            },
        },
    );
    let mut want = vec![1, 0];
    want.extend(9u64.to_be_bytes());
    want.extend(41u64.to_be_bytes());
    want.extend(2u32.to_be_bytes());
    want.extend(7u64.to_be_bytes());
    want.push(1);
    want.extend(1u32.to_be_bytes());
    want.push(b'x');
    assert_eq!(record, want);
}

#[test]
fn an_unknown_version_kind_or_outcome_is_refused() {
    let good = encode(
        1,
        &Response {
            request: id(),
            outcome: Outcome::Timeout,
        },
    );
    let mut version = good.clone();
    version[0] = 2;
    assert_eq!(decode(&version), Err(DecodeError::UnknownVersion(2)));
    let mut kind = good.clone();
    kind[1] = 4;
    assert_eq!(decode(&kind), Err(DecodeError::UnknownKind(4)));
    let mut outcome = good.clone();
    *outcome.last_mut().unwrap() = 7;
    assert_eq!(decode(&outcome), Err(DecodeError::InvalidResponse));
    let mut trailing = good.clone();
    trailing.push(0);
    assert_eq!(decode(&trailing), Err(DecodeError::TrailingBytes(1)));
    assert!(matches!(
        decode(&good[..good.len() - 1]),
        Err(DecodeError::Truncated { .. })
    ));
}

#[test]
fn an_error_detail_must_be_utf8() {
    let mut record = encode(
        1,
        &Response {
            request: id(),
            outcome: Outcome::Error {
                code: 1,
                detail: "".to_owned(),
            },
        },
    );
    record.push(0xff);
    assert_eq!(decode(&record), Err(DecodeError::InvalidResponse));
}

#[test]
fn a_claim_round_trips_and_answers_nothing() {
    let claim = encode_claim(4, "node-1");
    let mut want = vec![1, 1];
    want.extend(4u64.to_be_bytes());
    want.extend(b"node-1");
    assert_eq!(claim, want);
    let decoded = decode(&claim).unwrap();
    assert_eq!(
        decoded,
        Record::Claim {
            epoch: 4,
            node: "node-1".to_owned()
        }
    );
    assert_eq!(decoded.epoch(), 4);
    assert_eq!(decoded.response(), None);
}

#[test]
fn a_start_round_trips_and_answers_nothing() {
    let started = encode_started(5, &id());
    let mut want = vec![1, 2];
    want.extend(5u64.to_be_bytes());
    want.extend(41u64.to_be_bytes());
    want.extend(2u32.to_be_bytes());
    want.extend(7u64.to_be_bytes());
    let decoded = decode(&started).unwrap();
    assert_eq!(
        decoded,
        Record::Started {
            epoch: 5,
            request: id(),
            service: None,
        }
    );
    assert_eq!(decoded.response(), None);
    assert_eq!(started, want);
    let mut longer = started.clone();
    longer.push(0);
    assert_eq!(decode(&longer), Err(DecodeError::TrailingBytes(1)));
}

#[test]
fn a_held_answer_is_one_byte_and_answers_no_outstanding_request() {
    let record = encode(
        9,
        &Response {
            request: id(),
            outcome: Outcome::Held,
        },
    );
    assert_eq!(record.last(), Some(&5));
    assert_eq!(record.len(), 2 + 8 + 8 + 4 + 8 + 1);
    assert!(!Outcome::Held.answers_outstanding());
    for outcome in every_outcome() {
        assert_eq!(
            outcome.answers_outstanding(),
            !matches!(outcome, Outcome::Held | Outcome::Fired { .. })
        );
    }
}

#[test]
fn a_firing_is_its_time_and_answers_no_outstanding_request() {
    let record = encode(
        9,
        &Response {
            request: id(),
            outcome: Outcome::Fired { at: 7 },
        },
    );
    assert_eq!(&record[record.len() - 9..], &[6, 0, 0, 0, 0, 0, 0, 0, 7]);
    assert!(!Outcome::Fired { at: 7 }.answers_outstanding());
}

fn request_at(input_offset: u64) -> EffectId {
    EffectId {
        header: OutputHeader {
            input_offset,
            index: 0,
        },
        epoch: 1,
    }
}

fn answer(input_offset: u64) -> Vec<u8> {
    encode(
        1,
        &Response {
            request: request_at(input_offset),
            outcome: Outcome::Unknown,
        },
    )
}

#[test]
fn the_head_goes_up_to_the_first_record_about_a_request_out_still_keeps() {
    let kept = OutputHeader {
        input_offset: 5,
        index: 0,
    };
    let records = [
        (10, encode_claim(1, "node-a")),
        (11, encode_started(1, &request_at(2))),
        (12, answer(2)),
        (13, encode_started(1, &request_at(5))),
        (14, answer(3)),
        (15, answer(5)),
    ];
    let read = || records.iter().map(|(o, r)| (*o, &r[..]));
    assert_eq!(
        floor(read(), kept, 16),
        13,
        "the start of a kept request stays"
    );
    let all_gone = OutputHeader {
        input_offset: 6,
        index: 0,
    };
    assert_eq!(
        floor(read(), all_gone, 16),
        16,
        "every request is gone from .out"
    );
    assert_eq!(floor(read().take(3), kept, 13), 13, "the page ends first");
}

#[test]
fn a_record_this_build_cannot_read_stays_with_all_after_it() {
    let kept = OutputHeader {
        input_offset: 9,
        index: 0,
    };
    let unknown = vec![VERSION + 1, 0];
    let records = [(0, answer(1)), (1, unknown), (2, answer(2))];
    let read = records.iter().map(|(o, r)| (*o, &r[..]));
    assert_eq!(floor(read, kept, 3), 1);
}

#[test]
fn an_answer_to_a_seeds_request_goes_whatever_its_header() {
    let kept = OutputHeader {
        input_offset: 9,
        index: 0,
    };
    // A copy's seed carried a request the source asked at 40 (#480), whose
    // answer is written at epoch 0.
    let seeded = encode(
        0,
        &Response {
            request: EffectId {
                header: OutputHeader {
                    input_offset: 40,
                    index: 0,
                },
                epoch: 3,
            },
            outcome: Outcome::Unknown,
        },
    );
    let records = [(0, seeded), (1, answer(2)), (2, answer(10))];
    let read = records.iter().map(|(o, r)| (*o, &r[..]));
    assert_eq!(floor(read, kept, 3), 2);
}

#[test]
fn a_start_at_a_service_names_its_kind_and_deadline() {
    let kind = "test:svc/act@0.1.0";
    let started = encode_started_at_service(5, &id(), kind, 1_766_000_000_000_000, None);
    assert_eq!(&started[..2], [1, 3]);
    assert_eq!(
        decode(&started),
        Ok(Record::Started {
            epoch: 5,
            request: id(),
            service: Some(ServiceStart {
                kind: kind.to_owned(),
                deadline: 1_766_000_000_000_000,
                key: None,
            }),
        })
    );
    // With the key the request names.
    let keyed = encode_started_at_service(5, &id(), kind, 9, Some("vm-7f3c-start-12"));
    assert_eq!(
        decode(&keyed),
        Ok(Record::Started {
            epoch: 5,
            request: id(),
            service: Some(ServiceStart {
                kind: kind.to_owned(),
                deadline: 9,
                key: Some("vm-7f3c-start-12".to_owned()),
            }),
        })
    );
    // A kind that breaks the rules, a key that does, or a kind cut short is
    // refused.
    let mut bad = encode_started_at_service(5, &id(), "not a kind", 9, None);
    assert_eq!(decode(&bad), Err(DecodeError::InvalidRequest));
    bad = encode_started_at_service(5, &id(), kind, 9, Some("a key"));
    assert_eq!(decode(&bad), Err(DecodeError::InvalidRequest));
    bad = encode_started_at_service(5, &id(), kind, 9, None);
    bad.truncate(bad.len() - 1);
    assert!(decode(&bad).is_err());
    assert!(decode(&started[..30]).is_err());
}
