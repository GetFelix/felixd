use super::*;

fn perform() -> Perform {
    Perform {
        kind: "ninelives:bmc/power@0.1.0".to_owned(),
        credential: Some("bmc-rack3".to_owned()),
        tenant: "acme".to_owned(),
        domain: "ops/power".to_owned(),
        epoch: 7,
        key: "ops/power/12:0:7".to_owned(),
        target: Some("bmc/rack3-u12".to_owned()),
        deadline: 1_766_000_000_000_000,
        body: b"{\"on\":true}".to_vec(),
        answer_by: None,
    }
}

#[test]
fn calls_read_back_as_written() {
    let calls = [
        Call::Fence {
            tenant: "t".to_owned(),
            domain: "ops/power".to_owned(),
            epoch: 3,
        },
        Call::Perform(perform()),
        Call::Settle {
            tenant: "acme".to_owned(),
            domain: "ops/power".to_owned(),
            key: "ops/power/12:0:7".to_owned(),
            deadline: 9,
        },
        Call::Perform(Perform {
            credential: None,
            target: None,
            body: Vec::new(),
            ..perform()
        }),
        Call::Kinds,
    ];
    for call in calls {
        assert_eq!(Call::decode(&call.encode()), Ok(call));
    }
    // A perform that says how long the agent waits has a tag of its own,
    // which an older service refuses rather than misread.
    let waits = Call::Perform(Perform {
        answer_by: Some(600_000_000),
        ..perform()
    });
    let encoded = waits.encode();
    assert_eq!(encoded[1], PERFORM_BY);
    assert_eq!(Call::decode(&encoded), Ok(waits));
}

#[test]
fn replies_read_back_as_written() {
    let replies = [
        Reply::Raised,
        Reply::Ok(b"on".to_vec()),
        Reply::Ok(Vec::new()),
        Reply::Error {
            code: 9,
            detail: "no such machine".to_owned(),
        },
        Reply::Fenced { at: 8 },
        Reply::NotStarted,
        Reply::Unknown,
        Reply::Kinds(Vec::new()),
        Reply::Kinds(vec![
            "ninelives:app/vm-1@0.1.0".to_owned(),
            "ninelives:app/vm-2@0.1.0".to_owned(),
        ]),
    ];
    for reply in replies {
        assert_eq!(Reply::decode(&reply.encode()), Ok(reply));
    }
}

#[test]
fn another_version_or_a_bad_message_is_refused() {
    let mut call = Call::Fence {
        tenant: "t".to_owned(),
        domain: "ops/power".to_owned(),
        epoch: 3,
    }
    .encode();
    call[0] = 2;
    assert_eq!(Call::decode(&call), Err(DecodeError::UnknownVersion(2)));
    assert_eq!(
        Call::decode(&[VERSION, 9]),
        Err(DecodeError::UnknownKind(9))
    );
    let mut fence = Call::Fence {
        tenant: "t".to_owned(),
        domain: "d".to_owned(),
        epoch: 3,
    }
    .encode();
    fence.push(0);
    assert_eq!(Call::decode(&fence), Err(DecodeError::TrailingBytes(1)));
    assert_eq!(
        Reply::decode(&[VERSION, ERROR, 0, 0, 0, 1, 0xff]),
        Err(DecodeError::InvalidResponse)
    );
    assert!(Call::decode(&[VERSION]).is_err());
}

#[test]
fn a_frame_carries_its_length_and_no_more_than_the_cap() {
    let framed = frame(b"abc");
    assert_eq!(framed, [0, 0, 0, 3, b'a', b'b', b'c']);
    assert_eq!(frame_len([0, 0, 0, 3]), Some(3));
    assert_eq!(frame_len((MAX_FRAME as u32).to_be_bytes()), Some(MAX_FRAME));
    assert_eq!(frame_len((MAX_FRAME as u32 + 1).to_be_bytes()), None);
}

#[test]
fn a_list_of_more_kinds_than_a_family_may_have_is_refused() {
    let many = Reply::Kinds((0..=MAX_KINDS).map(|n| format!("k:f/{n}@1")).collect());
    assert_eq!(
        Reply::decode(&many.encode()),
        Err(DecodeError::InvalidResponse)
    );
}
