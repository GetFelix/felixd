use super::*;

#[test]
fn a_request_reads_back_as_it_was_written() {
    let head = Head {
        method: "POST".into(),
        query: Some("stream=false".into()),
        headers: vec![("content-type".into(), "application/json".into())],
        want: vec!["x-request-id".into()],
        within_ms: Some(20_000),
        max_bytes: Some(1 << 20),
    };
    let body = encode(&head, b"{\"a\":1}");
    let (read, bytes): (Head, _) = decode(&body).unwrap();
    assert_eq!(read, head);
    assert_eq!(bytes, b"{\"a\":1}");
}

#[test]
fn a_head_names_only_what_it_sets() {
    let body = encode(
        &Head {
            method: "GET".into(),
            ..Head::default()
        },
        b"",
    );
    assert_eq!(&body[4..], br#"{"method":"GET"}"#);
}

#[test]
fn a_short_or_unknown_head_is_refused() {
    assert!(decode::<Head>(b"\0\0").is_err());
    assert!(decode::<Head>(b"\0\0\0\x10{}").is_err());
    assert!(decode::<Head>(&encode(&serde_json::json!({"method": "GET", "x": 1}), b"")).is_err());
    let mut huge = ((MAX_HEAD + 1) as u32).to_be_bytes().to_vec();
    huge.resize(4 + MAX_HEAD + 1, b' ');
    assert!(decode::<Head>(&huge).unwrap_err().contains("over"));
}

#[test]
fn each_kind_takes_its_own_methods() {
    assert_eq!(methods(GET), ["GET", "HEAD"]);
    assert!(methods(FETCH).contains(&"POST"));
    assert!(!methods(FETCH).contains(&"GET"));
    assert!(methods("felixd:time/now@0.1.0").is_empty());
}
