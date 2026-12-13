use super::*;

fn letter() -> DeadLetter {
    DeadLetter {
        step: 41,
        source: "orders".to_owned(),
        source_offset: 17,
        payload: b"poison".to_vec(),
    }
}

#[test]
fn a_dead_letter_round_trips() {
    let record = encode(&letter()).unwrap();
    assert_eq!(decode(&record), Ok(letter()));
}

#[test]
fn the_layout_is_fixed() {
    let mut want = vec![1];
    want.extend(41u64.to_be_bytes());
    want.extend(17u64.to_be_bytes());
    want.extend(6u16.to_be_bytes());
    want.extend(b"orders");
    want.extend(b"poison");
    assert_eq!(encode(&letter()).unwrap(), want);
}

#[test]
fn another_version_or_a_bad_source_is_refused() {
    let mut record = encode(&letter()).unwrap();
    record[0] = 2;
    assert_eq!(decode(&record), Err(DecodeError::UnknownVersion(2)));
    let mut record = encode(&letter()).unwrap();
    record[19] = 0xff;
    assert_eq!(decode(&record), Err(DecodeError::InvalidDeadLetter));
    let long = DeadLetter {
        source: "s".repeat(70_000),
        ..letter()
    };
    assert_eq!(encode(&long), Err(DecodeError::InvalidDeadLetter));
}
