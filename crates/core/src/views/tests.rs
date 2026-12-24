use super::*;
use crate::output::{Addressed, OutputHeader};

fn output(name: &str, key: Option<&[u8]>, payload: &[u8]) -> Vec<u8> {
    output::encode_addressed(
        OutputHeader {
            input_offset: 3,
            index: 0,
        },
        1,
        Addressed { name, key, payload },
    )
    .expect("a valid name")
}

#[test]
fn an_entry_and_a_cursor_round_trip() {
    for entry in [
        Entry {
            at: 7,
            value: Value::Payload(b"{\"stream\":\"orders\"}".to_vec()),
        },
        Entry {
            at: 8,
            value: Value::Payload(Vec::new()),
        },
        Entry {
            at: u64::MAX,
            value: Value::Deleted,
        },
        Entry {
            at: 3,
            value: Value::Elsewhere,
        },
    ] {
        assert_eq!(Entry::decode(&entry.encode()), Ok(entry));
    }
    let cursor = Cursor { next: 42 };
    assert_eq!(Cursor::decode(&cursor.encode()), Ok(cursor));
    assert!(Entry::decode(&[1, 0, 0]).is_err());
    assert!(Entry::decode(&[2, 0, 0, 0, 0, 0, 0, 0, 0, 1]).is_err());
    let mut deleted = Entry {
        at: 1,
        value: Value::Deleted,
    }
    .encode();
    deleted.push(0);
    assert!(Entry::decode(&deleted).is_err());
    assert!(Cursor::decode(&[1, 0]).is_err());
}

#[test]
fn only_keyed_outputs_of_the_views_name_fold() {
    assert_eq!(
        fold("entry", 9, &output("entry", Some(b"/svc/orders"), b"x")),
        Folded::Entry {
            key: "/svc/orders".to_owned(),
            entry: Entry {
                at: 9,
                value: Value::Payload(b"x".to_vec()),
            },
        }
    );
    // An empty payload deletes the key.
    assert_eq!(
        fold("entry", 10, &output("entry", Some(b"/svc/orders"), b"")),
        Folded::Entry {
            key: "/svc/orders".to_owned(),
            entry: Entry {
                at: 10,
                value: Value::Deleted,
            },
        }
    );
    assert_eq!(
        fold("entry", 9, &output("out", Some(b"k"), b"x")),
        Folded::Nothing
    );
    assert_eq!(
        fold("entry", 9, &output("entry", None, b"x")),
        Folded::Nothing
    );
    assert_eq!(
        fold("entry", 9, &output("entry", Some(&[0xff, 0xfe]), b"x")),
        Folded::NotText
    );
    let longest = vec![b'k'; MAX_KEY_BYTES];
    assert!(matches!(
        fold("entry", 9, &output("entry", Some(&longest), b"x")),
        Folded::Entry { .. }
    ));
    let longer = vec![b'k'; MAX_KEY_BYTES + 1];
    assert_eq!(
        fold("entry", 9, &output("entry", Some(&longer), b"x")),
        Folded::KeyTooLong
    );
    assert_eq!(
        fold("entry", 9, &output::encode_claim(1, "n")),
        Folded::Nothing
    );
    assert_eq!(fold("entry", 9, b"not a record"), Folded::Nothing);
}

#[test]
fn only_a_later_output_replaces_an_entry() {
    let at_5 = Entry {
        at: 5,
        value: Value::Deleted,
    }
    .encode();
    assert!(replaces(None, 0));
    assert!(replaces(Some(&at_5), 6));
    assert!(!replaces(Some(&at_5), 5));
    assert!(!replaces(Some(&at_5), 4));
    assert!(replaces(Some(b"something else"), 0));
}

#[test]
fn keys_of_one_view_share_a_prefix_no_cursor_has() {
    let prefix = prefix("names", "entry");
    assert_eq!(
        entry_key("names", "entry", "/svc/orders"),
        "names/entry//svc/orders"
    );
    assert!(entry_key("names", "entry", "").starts_with(&prefix));
    assert!(!cursor_key("names", "entry").starts_with(&prefix));
    assert!(!entry_key("names-2", "entry", "x").starts_with(&prefix));
    // Outputs of another name are another view.
    assert!(!entry_key("names", "entry-2", "x").starts_with(&prefix));
    assert_ne!(cursor_key("names", "entry"), cursor_key("names", "entry-2"));
}
