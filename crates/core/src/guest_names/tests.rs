use super::*;

const FETCH: &str = "felixd:http/fetch@0.1.0";

fn names(json: &str) -> Result<GuestNames, String> {
    serde_json::from_str(json).map_err(|e| e.to_string())
}

fn desk() -> GuestNames {
    names(
        r#"{
            "in": {"read": "orders", "from": "/app/desk/in"},
            "model": {"ask": {"kind": "felixd:http/fetch@0.1.0",
                              "target": "https://models.example/v1/",
                              "credential": "model-key"}},
            "status": {"ask": {"kind": "felixd:http/fetch@0.1.0",
                               "target": "https://status.example/up"}},
            "clock": {"ask": {"kind": "felixd:time/now@0.1.0"}}
        }"#,
    )
    .unwrap()
}

fn resolved(kind: &str, target: Option<&str>, credential: Option<&str>) -> Resolved {
    Resolved {
        kind: kind.to_owned(),
        target: target.map(str::to_owned),
        credential: credential.map(str::to_owned),
    }
}

#[test]
fn a_name_comes_to_its_own_target_and_credential() {
    let names = desk();
    assert_eq!(
        names.resolve("model", Some("chat")),
        Ok(resolved(
            FETCH,
            Some("https://models.example/v1/chat"),
            Some("model-key")
        ))
    );
    assert_eq!(
        names.resolve("status", None),
        Ok(resolved(FETCH, Some("https://status.example/up"), None))
    );
    assert_eq!(
        names.resolve("clock", None),
        Ok(resolved("felixd:time/now@0.1.0", None, None))
    );
    assert_eq!(names.reading("orders"), Some("in"));
    assert_eq!(names.reading("in"), None);
    assert_eq!(names.reads().collect::<Vec<_>>(), ["orders"]);
    assert_eq!(names.kinds().len(), 2);
    assert_eq!(
        names.credentials().into_iter().collect::<Vec<_>>(),
        ["model-key"]
    );
}

#[test]
fn what_the_names_do_not_cover_is_a_breach() {
    let names = desk();
    assert_eq!(
        names.resolve("other", None),
        Err(NameError::Unknown("other".to_owned()))
    );
    assert_eq!(
        names.resolve("in", None),
        Err(NameError::Reads("in".to_owned()))
    );
    assert_eq!(
        names.resolve("status", Some("x")),
        Err(NameError::Exact("status".to_owned(), "x".to_owned()))
    );
    assert_eq!(
        names.resolve("model", None),
        Err(NameError::NoPath("model".to_owned()))
    );
    assert!(names.resolve("clock", Some("x")).is_err());
    let long = "x".repeat(1 << 20);
    let error = names.resolve(&long, None).unwrap_err().to_string();
    assert!(error.len() < 200, "{}", error.len());
}

#[test]
fn a_path_stays_below_its_target() {
    let names = desk();
    for good in ["chat", "a/b", "a..b", "...", "%2ea", "a%20b", "a;b"] {
        assert!(names.resolve("model", Some(good)).is_ok(), "{good:?}");
    }
    let long = "x".repeat(255);
    for bad in [
        "",
        "/",
        "/etc",
        "a//b",
        "a/",
        ".",
        "..",
        "../admin",
        "a/../../b",
        "a/./b",
        "%2e%2e/admin",
        "%2E./admin",
        ".%2e/admin",
        "a/%2e%2e",
        "a%2f..%2fb",
        "a\\..\\b",
        "..%5cadmin",
        "a?b=c",
        "a#b",
        "a\\b",
        "a%2fb",
        "a%5Cb",
        "a%25b",
        "%252e%252e/admin",
        "%25252e./admin",
        "a%252f../b",
        "..;/admin",
        "a/..;x=1/b",
        "..%3b/admin",
        "a b",
        "a\nb",
        "é",
        long.as_str(),
    ] {
        assert!(
            matches!(names.resolve("model", Some(bad)), Err(NameError::Path(..))),
            "{bad:?}"
        );
    }
}

/// A holder takes from a worker only what some name comes to, whole: a
/// credential with another target is not one of them.
#[test]
fn only_what_a_name_comes_to_is_allowed() {
    let names = desk();
    let key = Some("model-key");
    let allow = |target, credential| names.allow(FETCH, target, credential);
    assert!(allow(Some("https://models.example/v1/chat"), key));
    assert!(allow(Some("https://status.example/up"), None));
    assert!(names.allow("felixd:time/now@0.1.0", None, None));
    for (target, credential) in [
        (Some("https://status.example/up"), key),
        (Some("https://models.example/v1/chat"), None),
        (Some("https://models.example/v1/"), key),
        (Some("https://models.example/v1/../admin"), key),
        (Some("https://models.example/v2/chat"), key),
        (Some("https://evil.example/"), key),
        (None, key),
    ] {
        assert!(!allow(target, credential), "{target:?} {credential:?}");
    }
    assert!(!names.allow("felixd:mail/send@1.0.0", None, None));
}

#[test]
fn a_binding_is_one_thing_and_says_what_it_covers() {
    let ask = |target: &str| {
        format!(r#"{{"a": {{"ask": {{"kind": "{FETCH}", "target": "{target}"}}}}}}"#)
    };
    for good in [
        "https://a.example/",
        "vm/",
        "vm/db",
        "https://a.example",
        "https://a.example/v1/",
    ] {
        assert!(names(&ask(good)).is_ok(), "{good:?}");
    }
    for bad in [
        "/",
        "https://",
        "https:/",
        "https:///",
        "//",
        "a//",
        "",
        "a b",
        "../",
        "https://a.example/../",
    ] {
        assert!(names(&ask(bad)).is_err(), "{bad:?}");
    }
    for bad in [
        r#"{"a": {}}"#,
        r#"{"a": {"read": "s", "ask": {"kind": "felixd:time/now@0.1.0"}}}"#,
        r#"{"a": {"read": ""}}"#,
        r#"{"a": {"read": "s"}, "b": {"read": "s"}}"#,
        r#"{"A": {"read": "s"}}"#,
        r#"{"a": {"write": "s"}}"#,
        r#"{"a": {"ask": {"kind": "time"}}}"#,
        r#"{"a": {"ask": {"kind": "felixd:time/now@0.1.0", "credential": "A key"}}}"#,
        r#"{"a": {"ask": {"kind": "felixd:time/now@0.1.0", "secret": "x"}}}"#,
        r#"{"a": {"read": "s", "from": "relative"}}"#,
        r#"{"a": {"read": "s", "from": "/a b"}}"#,
    ] {
        assert!(names(bad).is_err(), "{bad}");
    }
}

#[test]
fn names_are_bounded_and_read_back_as_written() {
    let read = |n: usize, stream: usize| -> Result<GuestNames, InvalidNames> {
        (0..n)
            .map(|n| {
                let to = Bound::Read(format!("{n:0>stream$}"));
                (format!("n{n}"), Binding { to, from: None })
            })
            .collect::<BTreeMap<_, _>>()
            .try_into()
    };
    assert!(read(MAX_NAMES, 10).is_ok());
    assert_eq!(read(MAX_NAMES + 1, 10), Err(InvalidNames::Count(65)));
    assert!(matches!(read(64, 600), Err(InvalidNames::Bytes(_))));
    let text = serde_json::to_string(&desk()).unwrap();
    assert_eq!(names(&text).unwrap(), desk());
    assert!(text.starts_with(r#"{"clock":{"ask":{"kind":"felixd:time/now@0.1.0"}},"in":{"read":"orders","from":"/app/desk/in"}"#), "{text}");
}
