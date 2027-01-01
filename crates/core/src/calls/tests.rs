use super::*;

fn call() -> Call {
    Call {
        call: VERSION,
        id: "01JG7".into(),
        what: "receipts:desk/file@1".into(),
        key: Some("ana".into()),
        by: 1_798_190_400_000_000,
        on_behalf: None,
        as_groups: None,
        web: None,
    }
}

#[test]
fn a_call_reads_back_with_its_body() {
    let record = call().encode(b"{\"amount\":12}");
    let (read, body) = Call::decode(&record).unwrap();
    assert_eq!(read, call());
    assert_eq!(body, b"{\"amount\":12}");
    let head = std::str::from_utf8(&record[4..record.len() - 13]).unwrap();
    assert_eq!(
        head,
        r#"{"call":1,"id":"01JG7","what":"receipts:desk/file@1","key":"ana","by":1798190400000000}"#
    );
    let mut gateway = call();
    gateway.on_behalf = Some("ana@example".into());
    assert!(String::from_utf8_lossy(&gateway.encode(b"")).contains(r#""as":"ana@example""#));
}

#[test]
fn a_malformed_call_is_refused() {
    let mut bad = call();
    bad.call = 2;
    assert_eq!(bad.validate(), Err(InvalidCall::Version(2)));
    for id in ["", "a b", &"x".repeat(MAX_ID + 1)] {
        let mut bad = call();
        bad.id = id.to_owned();
        assert_eq!(bad.validate(), Err(InvalidCall::Id), "{id:?}");
    }
    let mut bad = call();
    bad.what = String::new();
    assert_eq!(bad.validate(), Err(InvalidCall::What));
    let mut bad = call();
    bad.key = Some("a\nb".into());
    assert_eq!(bad.validate(), Err(InvalidCall::Key));
    assert!(Call::decode(b"\0\0\0\x02{}").is_err());
    assert!(
        Call::decode(&crate::web::encode(
            &serde_json::json!({"call": 1, "id": "a", "what": "w", "by": 1, "extra": 1}),
            b""
        ))
        .is_err()
    );
}

#[test]
fn a_call_is_taken_up_only_before_its_by_and_within_the_keep() {
    let c = call();
    let second = 1_000_000;
    assert_eq!(c.take_up(c.by, 600), Ok(()));
    assert_eq!(c.take_up(c.by - 600 * second, 600), Ok(()));
    assert_eq!(c.take_up(c.by + 1, 600), Err(Answer::Expired));
    let Err(Answer::Refused { code, .. }) = c.take_up(c.by - 601 * second, 600) else {
        panic!()
    };
    assert_eq!(code, refused::BY_TOO_FAR);
}

#[test]
fn answers_read_back_and_name_their_outcome() {
    for (answer, json) in [
        (Answer::Answered, r#"{"outcome":"answered"}"#),
        (Answer::Expired, r#"{"outcome":"expired"}"#),
        (
            Answer::Unknown {
                detail: "the payment".into(),
            },
            r#"{"outcome":"unknown","detail":"the payment"}"#,
        ),
        (
            Answer::Refused {
                code: refused::ID_REUSED,
                detail: "x".into(),
            },
            r#"{"outcome":"refused","code":1,"detail":"x"}"#,
        ),
    ] {
        let payload = answer.encode(b"ok");
        assert_eq!(&payload[4..payload.len() - 2], json.as_bytes());
        assert_eq!(
            Answer::decode(&payload).unwrap(),
            (answer, b"ok".as_slice())
        );
    }
}

#[test]
fn a_caller_is_one_segment_of_its_answers_keys() {
    assert_eq!(publisher_caller("p:dev"), "p/p:dev");
    assert_eq!(publisher_caller("a/b%c"), "p/a%2Fb%25c");
    assert_eq!(workload_caller("orders-3"), "w/orders-3");
    let caller = publisher_caller("p:dev");
    assert_eq!(answer_key(&caller, "01JG7"), "p/p:dev/01JG7");
    assert_eq!(answers_prefix("desk", &caller), "desk/answer/p/p:dev/");
    assert_eq!(
        crate::views::entry_key("desk", ANSWER, &answer_key(&caller, "01JG7")),
        "desk/answer/p/p:dev/01JG7"
    );
    // One caller's prefix is never another's.
    assert!(
        !answers_prefix("desk", &publisher_caller("a/b"))
            .starts_with(&answers_prefix("desk", &publisher_caller("a")))
    );
}

#[test]
fn answers_are_kept_a_second_to_a_day() {
    assert!(Answers { keep_s: 600 }.validate().is_ok());
    assert_eq!(Answers { keep_s: 600 }.ttl_ms(), 600_000);
    assert_eq!(Answers { keep_s: 0 }.validate(), Err(InvalidCall::Keep(0)));
    assert!(
        Answers {
            keep_s: MAX_KEEP_S + 1
        }
        .validate()
        .is_err()
    );
}

#[test]
fn a_gateways_call_reads_with_its_person_groups_and_web_request() {
    let record = crate::web::encode(
        &serde_json::json!({
            "call": 1, "id": "01JG", "what": "receipts:desk/file@1", "key": "ana",
            "by": 1798190400000000u64, "as": "p:okta|ana", "as_groups": ["accounting"],
            "web": {"method": "POST", "path": "/api/receipts", "query": "draft=1",
                    "headers": [["content-type", "application/json"]]}
        }),
        b"{}",
    );
    let (call, _) = Call::decode(&record).unwrap();
    assert_eq!(call.on_behalf.as_deref(), Some("p:okta|ana"));
    assert_eq!(call.as_groups, Some(vec!["accounting".to_owned()]));
    let web = call.web.unwrap();
    assert_eq!(
        (web.method.as_str(), web.path.as_str()),
        ("POST", "/api/receipts")
    );
    assert_eq!(web.query.as_deref(), Some("draft=1"));
    assert_eq!(
        web.headers,
        [("content-type".to_owned(), "application/json".to_owned())]
    );
}

#[test]
fn trusted_gateways_parse_from_settings_and_enforce_gateway_fields() {
    let empty = TrustedGateways::from_settings([("other", "x")]).unwrap();
    assert!(empty.is_empty());
    assert!(
        TrustedGateways::from_settings([(GATEWAYS_SETTING, "")])
            .unwrap()
            .is_empty()
    );
    assert!(TrustedGateways::from_settings([(GATEWAYS_SETTING, "p:gw1,,p:gw2")]).is_err());
    assert!(TrustedGateways::from_settings([(GATEWAYS_SETTING, "p:gw 1")]).is_err());

    let trusted =
        TrustedGateways::from_settings([(GATEWAYS_SETTING, "p:gw-web, p:gw-api")]).unwrap();
    assert!(trusted.is_trusted("p:gw-web"));
    assert!(trusted.is_trusted("p:gw-api"));
    assert!(!trusted.is_trusted("p:alice"));

    // Plain call (no gateway fields) succeeds from any publisher or workload.
    let plain = call();
    let info = plain
        .verify_gateway(Some("p:alice"), "p/p:alice", &trusted)
        .unwrap();
    assert_eq!(info.effective_caller(), "p/p:alice");
    assert_eq!(info.on_behalf, None);
    assert!(info.as_groups.is_empty());
    assert_eq!(info.web, None);

    // Gateway fields (`as`, `as_groups`, `web`) are accepted from a trusted gateway
    // and refused from untrusted publishers or workload-to-workload calls.
    let mut with_as = call();
    with_as.on_behalf = Some("p:okta|ana".into());
    with_as.as_groups = Some(vec!["accounting".into()]);
    with_as.web = Some(Web {
        method: "POST".into(),
        path: "/api/items".into(),
        query: None,
        headers: Vec::new(),
    });
    let verified = with_as
        .verify_gateway(Some("p:gw-web"), "p/p:gw-web", &trusted)
        .unwrap();
    assert_eq!(verified.effective_caller(), "p:okta|ana");
    assert_eq!(verified.as_groups, ["accounting"]);
    assert_eq!(verified.web.as_ref().unwrap().method, "POST");

    for (who, caller) in [(Some("p:alice"), "p/p:alice"), (None, "w/asker")] {
        let err = with_as.verify_gateway(who, caller, &trusted).unwrap_err();
        assert!(
            matches!(
                err,
                Answer::Refused {
                    code: refused::UNTRUSTED_GATEWAY,
                    ..
                }
            ),
            "{err:?}"
        );
    }

    // Even `web` alone or `as_groups` alone is refused from an untrusted publisher.
    let mut web_only = call();
    web_only.web = Some(Web {
        method: "GET".into(),
        path: "/".into(),
        query: None,
        headers: Vec::new(),
    });
    assert!(matches!(
        web_only.verify_gateway(Some("p:alice"), "p/p:alice", &trusted),
        Err(Answer::Refused {
            code: refused::UNTRUSTED_GATEWAY,
            ..
        })
    ));
    let mut groups_only = call();
    groups_only.as_groups = Some(vec!["admin".into()]);
    assert!(matches!(
        groups_only.verify_gateway(Some("p:alice"), "p/p:alice", &trusted),
        Err(Answer::Refused {
            code: refused::UNTRUSTED_GATEWAY,
            ..
        })
    ));
}
