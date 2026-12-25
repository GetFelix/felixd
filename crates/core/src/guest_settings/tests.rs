use std::collections::BTreeMap;

use super::*;

fn settings(pairs: &[(&str, &str)]) -> GuestSettings {
    let map: BTreeMap<String, String> = pairs
        .iter()
        .map(|(k, v)| ((*k).to_owned(), (*v).to_owned()))
        .collect();
    map.try_into().unwrap()
}

#[test]
fn written_as_a_plain_object_and_read_back() {
    let found = settings(&[("limit", "30"), ("key", "/sensor")]);
    let json = serde_json::to_string(&found).unwrap();
    assert_eq!(json, r#"{"key":"/sensor","limit":"30"}"#);
    assert_eq!(serde_json::from_str::<GuestSettings>(&json).unwrap(), found);
}

#[test]
fn what_does_not_fit_is_refused_when_read() {
    let many: BTreeMap<String, String> = (0..=MAX_SETTINGS)
        .map(|n| (format!("s{n}"), String::new()))
        .collect();
    for (json, why) in [
        (r#"{"Limit":"30"}"#.to_owned(), "name"),
        (r#"{"":"30"}"#.to_owned(), "name"),
        (serde_json::to_string(&many).unwrap(), "at most 64"),
        (
            serde_json::to_string(&BTreeMap::from([("a", "x".repeat(MAX_VALUE_BYTES + 1))]))
                .unwrap(),
            "at most 4096 bytes",
        ),
        (
            serde_json::to_string(
                &(0..9)
                    .map(|n| (format!("s{n}"), "x".repeat(MAX_VALUE_BYTES)))
                    .collect::<BTreeMap<_, _>>(),
            )
            .unwrap(),
            "together",
        ),
    ] {
        let error = serde_json::from_str::<GuestSettings>(&json).unwrap_err();
        assert!(error.to_string().contains(why), "{error}");
    }
}

#[test]
fn a_change_keeps_what_it_does_not_name() {
    let before = settings(&[("limit", "30"), ("hold", "60"), ("field", "value")]);
    let after = before
        .changed(&Change {
            set: settings(&[("limit", "40")]),
            unset: vec!["hold".to_owned()],
        })
        .unwrap();
    assert_eq!(after, settings(&[("limit", "40"), ("field", "value")]));
    assert_eq!(
        before.changed(&Change {
            unset: vec!["holt".to_owned()],
            ..Change::default()
        }),
        Err(InvalidSettings::Absent("holt".to_owned()))
    );
}

#[test]
fn parse_takes_everything_after_the_first_equals() {
    assert_eq!(
        parse("match=a=b").unwrap(),
        ("match".to_owned(), "a=b".to_owned())
    );
    assert_eq!(parse("note=").unwrap(), ("note".to_owned(), String::new()));
    assert!(matches!(parse("limit"), Err(InvalidSettings::Form(_))));
    assert!(matches!(parse("Limit=3"), Err(InvalidSettings::Name(_))));
}
