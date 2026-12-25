use std::io::{Read, Write};
use std::net::TcpListener;
use std::sync::mpsc;
use std::thread;

use felixd_core::service::{Perform, Reply};
use felixd_core::web::{self, Answered, Head};
use rustls::pki_types::{CertificateDer, PrivateKeyDer};
use rustls::{RootCertStore, ServerConfig, ServerConnection, StreamOwned};

use super::*;
use crate::config::{Credential, Limits};

fn testdata(name: &str) -> String {
    format!(
        "{}/../agent/src/tls/testdata/{name}",
        env!("CARGO_MANIFEST_DIR")
    )
}

fn config() -> Config {
    Config {
        limits: Limits::default(),
        private: Vec::new(),
        plain: Vec::new(),
        slow: Default::default(),
        cluster: Vec::new(),
        ca_file: None,
        credential: Default::default(),
    }
}

/// A service that trusts the test CA and may call loopback, where every
/// plain test server listens.
fn http(config: Config) -> Http {
    let mut roots = RootCertStore::empty();
    roots
        .add(CertificateDer::from_pem_file(testdata("ca.pem")).unwrap())
        .unwrap();
    let tls = ClientConfig::builder_with_provider(Arc::new(
        rustls::crypto::aws_lc_rs::default_provider(),
    ))
    .with_safe_default_protocol_versions()
    .unwrap()
    .with_root_certificates(roots)
    .with_no_client_auth();
    let mut http = Http::with_tls(config, Arc::new(tls));
    http.client.loopback = true;
    http
}

/// The plain test server's base, which the configuration lists as plain.
fn plain(config: &mut Config, base: &str) {
    config.plain.push(base.to_owned());
}

/// What a test server saw: the request's head and body.
struct Seen {
    head: String,
    body: Vec<u8>,
}

fn read_request<S: Read>(stream: &mut S) -> Option<Seen> {
    let mut buffer = Vec::new();
    let mut chunk = [0; 4096];
    let end = loop {
        if let Some(at) = buffer.windows(4).position(|w| w == b"\r\n\r\n") {
            break at;
        }
        let n = stream.read(&mut chunk).ok()?;
        if n == 0 {
            return None;
        }
        buffer.extend_from_slice(&chunk[..n]);
    };
    let head = String::from_utf8_lossy(&buffer[..end]).into_owned();
    let length = head
        .lines()
        .find_map(|l| l.strip_prefix("content-length: "))
        .map_or(0, |v| v.parse().unwrap());
    let mut body = buffer[end + 4..].to_vec();
    while body.len() < length {
        let n = stream.read(&mut chunk).ok()?;
        body.extend_from_slice(&chunk[..n]);
    }
    Some(Seen { head, body })
}

/// A plain server that answers one request with `answer`, or, with `None`,
/// waits `hang` and closes without one. Its base URL and what it saw.
fn server(answer: Option<Vec<u8>>, hang: Duration) -> (String, mpsc::Receiver<Seen>) {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let base = format!(
        "http://127.0.0.1:{}/",
        listener.local_addr().unwrap().port()
    );
    let (send, seen) = mpsc::channel();
    thread::spawn(move || {
        let (mut stream, _) = listener.accept().unwrap();
        if let Some(request) = read_request(&mut stream) {
            let _ = send.send(request);
        }
        match answer {
            Some(answer) => {
                let _ = stream.write_all(&answer);
            }
            None => thread::sleep(hang),
        }
    });
    (base, seen)
}

/// A TLS server with the test CA's certificate for 127.0.0.1.
fn tls_server(answer: Vec<u8>) -> (String, mpsc::Receiver<Seen>) {
    tls_server_ending(answer, true)
}

/// As [`tls_server`], ending with close_notify or with the connection simply
/// closed.
fn tls_server_ending(answer: Vec<u8>, notify: bool) -> (String, mpsc::Receiver<Seen>) {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let base = format!(
        "https://127.0.0.1:{}/",
        listener.local_addr().unwrap().port()
    );
    let config = ServerConfig::builder_with_provider(Arc::new(
        rustls::crypto::aws_lc_rs::default_provider(),
    ))
    .with_safe_default_protocol_versions()
    .unwrap()
    .with_no_client_auth()
    .with_single_cert(
        vec![CertificateDer::from_pem_file(testdata("server.pem")).unwrap()],
        PrivateKeyDer::from_pem_file(testdata("server.key")).unwrap(),
    )
    .unwrap();
    let (send, seen) = mpsc::channel();
    thread::spawn(move || {
        let (tcp, _) = listener.accept().unwrap();
        let connection = ServerConnection::new(Arc::new(config)).unwrap();
        let mut stream = StreamOwned::new(connection, tcp);
        if let Some(request) = read_request(&mut stream) {
            let _ = send.send(request);
            let _ = stream.write_all(&answer);
            if notify {
                stream.conn.send_close_notify();
            }
            let _ = stream.flush();
        }
    });
    (base, seen)
}

fn call(kind: &str, target: &str, head: Head, body: &[u8]) -> Perform {
    Perform {
        kind: kind.to_owned(),
        credential: None,
        tenant: "acme".to_owned(),
        domain: "default/alerts".to_owned(),
        epoch: 3,
        key: "default/alerts/12:0:3".to_owned(),
        target: Some(target.to_owned()),
        deadline: felixd_service::now_micros() + 5_000_000,
        body: web::encode(&head, body),
        answer_by: None,
    }
}

/// Calls `target` on a service whose configuration lists it as plain.
fn call_plain(config: Config, c: &Perform) -> Reply {
    let mut config = config;
    plain(&mut config, c.target.as_deref().unwrap());
    http(config).call(c)
}

fn get() -> Head {
    Head {
        method: "GET".into(),
        ..Head::default()
    }
}

fn post() -> Head {
    Head {
        method: "POST".into(),
        headers: vec![("content-type".into(), "application/json".into())],
        ..Head::default()
    }
}

fn answered(reply: Reply) -> (Answered, Vec<u8>) {
    match reply {
        Reply::Ok(body) => {
            let (head, bytes) = web::decode::<Answered>(&body).unwrap();
            (head, bytes.to_vec())
        }
        other => panic!("answered {other:?}"),
    }
}

fn code(reply: Reply) -> (u32, String) {
    match reply {
        Reply::Error { code, detail } => (code, detail),
        other => panic!("answered {other:?}"),
    }
}

const OK: &[u8] = b"HTTP/1.1 200 OK\r\ncontent-type: text/plain\r\nset-cookie: s=1\r\nx-request-id: r7\r\nx-other: o\r\ncontent-length: 5\r\n\r\nhello";

#[test]
fn a_get_is_answered_with_the_status_the_kept_headers_and_the_body() {
    let (base, seen) = server(Some(OK.to_vec()), Duration::ZERO);
    let mut head = get();
    head.query = Some("q=1".into());
    head.want = vec!["X-Request-Id".into(), "set-cookie".into()];
    let c = call(web::GET, &format!("{base}v1/items"), head, b"");
    let (answer, body) = answered(call_plain(config(), &c));
    assert_eq!(answer.status, 200);
    assert_eq!(
        answer.headers,
        [
            ("content-type".to_owned(), "text/plain".to_owned()),
            ("x-request-id".to_owned(), "r7".to_owned())
        ],
        "set-cookie is never kept, and nothing nobody asked for"
    );
    assert_eq!(body, b"hello");
    let seen = seen.recv().unwrap();
    assert!(
        seen.head.starts_with("GET /v1/items?q=1 HTTP/1.1\r\n"),
        "{}",
        seen.head
    );
    assert!(
        seen.head
            .contains(&format!("host: {}\r\n", &base[7..base.len() - 1]))
    );
    let key = request::idempotency_key(&c);
    assert!(seen.head.contains(&format!("idempotency-key: {key}")));
    assert_eq!(key.len(), 64);
    assert!(!seen.head.contains("default/alerts"), "the key stays home");
    assert!(!seen.head.contains("content-length"), "{}", seen.head);
}

#[test]
fn a_fetch_sends_its_body_and_a_redirect_is_an_answer() {
    let (base, seen) = server(
        Some(
            b"HTTP/1.1 302 Found\r\nlocation: https://elsewhere.example/\r\ncontent-length: 0\r\n\r\n"
                .to_vec(),
        ),
        Duration::ZERO,
    );
    let c = call(web::FETCH, &format!("{base}hook"), post(), b"{\"a\":1}");
    let (answer, body) = answered(call_plain(config(), &c));
    assert_eq!(answer.status, 302);
    assert_eq!(
        answer.headers,
        [(
            "location".to_owned(),
            "https://elsewhere.example/".to_owned()
        )]
    );
    assert!(body.is_empty());
    let seen = seen.recv().unwrap();
    assert!(seen.head.starts_with("POST /hook HTTP/1.1"));
    assert!(seen.head.contains("content-length: 7"));
    assert!(seen.head.contains("content-type: application/json"));
    assert_eq!(seen.body, b"{\"a\":1}");
}

#[test]
fn a_chunked_answer_is_put_together_and_a_compressed_one_passed_on_as_it_came() {
    let (base, _) = server(
        Some(b"HTTP/1.1 103 Early Hints\r\nlink: </a>\r\n\r\nHTTP/1.1 200 OK\r\ntransfer-encoding: chunked\r\ncontent-encoding: gzip\r\n\r\n3\r\nabc\r\n2;x=y\r\nde\r\n0\r\nx-t: 1\r\n\r\n".to_vec()),
        Duration::ZERO,
    );
    let (answer, body) = answered(call_plain(config(), &call(web::GET, &base, get(), b"")));
    assert_eq!(answer.status, 200);
    assert_eq!(body, b"abcde");
    assert_eq!(
        answer.headers,
        [("content-encoding".to_owned(), "gzip".to_owned())]
    );
}

#[test]
fn a_request_is_refused_for_its_method_its_headers_or_a_body_on_a_get() {
    let mut config = config();
    plain(&mut config, "http://127.0.0.1/");
    let h = http(config);
    let target = "http://127.0.0.1/x";
    let refused = |c: Perform| code(h.call(&c)).0;
    assert_eq!(
        refused(call(web::GET, target, post(), b"")),
        web::NOT_ALLOWED
    );
    assert_eq!(
        refused(call(web::FETCH, target, get(), b"")),
        web::NOT_ALLOWED
    );
    assert_eq!(
        refused(call(web::GET, target, get(), b"x")),
        web::NOT_ALLOWED
    );
    for header in [
        "Host",
        "cookie",
        "Proxy-Authorization",
        "idempotency-key",
        "transfer-encoding",
        "authorization",
        "X-HTTP-Method-Override",
        "x-http-method",
        "x-method-override",
    ] {
        let mut head = post();
        head.headers.push((header.into(), "value".into()));
        assert_eq!(
            refused(call(web::FETCH, target, head, b"")),
            web::NOT_ALLOWED,
            "{header}"
        );
    }
    let mut head = post();
    head.headers.push(("x-a".into(), "a\r\nhost: evil".into()));
    assert_eq!(
        refused(call(web::FETCH, target, head, b"")),
        web::NOT_ALLOWED
    );
    let mut c = call(web::GET, target, get(), b"");
    c.target = None;
    assert_eq!(refused(c), web::NOT_ALLOWED);
    let mut c = call(web::GET, target, get(), b"");
    c.body = b"\0\0\0\x09not json!".to_vec();
    assert_eq!(refused(c.clone()), web::MALFORMED);
    c.kind = "felixd:time/now@0.1.0".into();
    assert_eq!(refused(c), web::NOT_ALLOWED);
}

#[test]
fn https_is_required_unless_the_target_is_listed_as_plain() {
    let h = http(config());
    let (code, detail) = code(h.call(&call(web::GET, "http://127.0.0.1:9/x", get(), b"")));
    assert_eq!(code, web::NOT_ALLOWED, "{detail}");
}

#[test]
fn private_link_local_and_cluster_addresses_are_refused() {
    let mut config = config();
    for target in [
        "http://10.0.0.7/",
        "http://169.254.169.254/",
        "http://192.168.1.4/",
        "http://127.0.0.1/",
    ] {
        plain(&mut config, target);
    }
    config.private = vec![
        "http://169.254.169.254/".into(),
        "http://192.168.1.4/".into(),
    ];
    config.cluster = vec!["192.168.1.0/24".into()];
    let mut h = http(config);
    h.client.loopback = false;
    for (target, why) in [
        ("http://10.0.0.7/a", "private"),
        ("http://169.254.169.254/latest/meta-data/", "link-local"),
        ("http://192.168.1.4/", "cluster"),
        ("http://127.0.0.1/", "loopback"),
    ] {
        let (code, detail) = code(h.call(&call(web::GET, target, get(), b"")));
        assert_eq!(code, web::ADDRESS, "{target}: {detail}");
        assert!(detail.contains(why), "{target}: {detail}");
    }
}

#[test]
fn no_connection_is_an_error_since_nothing_was_sent() {
    let port = TcpListener::bind("127.0.0.1:0")
        .unwrap()
        .local_addr()
        .unwrap()
        .port();
    let c = call(
        web::FETCH,
        &format!("http://127.0.0.1:{port}/"),
        post(),
        b"",
    );
    assert_eq!(code(call_plain(config(), &c)).0, web::CONNECT);
}

#[test]
fn a_connection_lost_after_the_request_is_incomplete_for_a_get_and_unknown_for_a_fetch() {
    let (base, _) = server(None, Duration::ZERO);
    let (code, _) = code(call_plain(config(), &call(web::GET, &base, get(), b"")));
    assert_eq!(code, web::INCOMPLETE);
    let (base, seen) = server(None, Duration::ZERO);
    assert_eq!(
        call_plain(config(), &call(web::FETCH, &base, post(), b"x")),
        Reply::Unknown
    );
    assert_eq!(seen.recv().unwrap().body, b"x");
}

#[test]
fn time_up_after_the_request_is_incomplete_for_a_get_and_unknown_for_a_fetch() {
    let mut head = get();
    head.within_ms = Some(300);
    let (base, _) = server(None, Duration::from_secs(3));
    let began = Instant::now();
    let reply = call_plain(config(), &call(web::GET, &base, head, b""));
    assert_eq!(code(reply).0, web::INCOMPLETE);
    assert!(began.elapsed() < Duration::from_secs(2));
    let mut head = post();
    head.within_ms = Some(300);
    let (base, _) = server(None, Duration::from_secs(3));
    assert_eq!(
        call_plain(config(), &call(web::FETCH, &base, head, b"")),
        Reply::Unknown
    );
}

#[test]
fn an_answer_over_the_bound_is_too_large_and_a_fetch_says_its_status() {
    let mut head = post();
    head.max_bytes = Some(3);
    let (base, _) = server(Some(OK.to_vec()), Duration::ZERO);
    let (code, detail) = code(call_plain(config(), &call(web::FETCH, &base, head, b"")));
    assert_eq!(code, web::TOO_LARGE);
    assert!(detail.contains("status 200"), "{detail}");
    let mut config = config();
    config.limits.answer_bytes = 4;
    let (base, _) = server(
        Some(b"HTTP/1.1 200 OK\r\n\r\nmore than four".to_vec()),
        Duration::ZERO,
    );
    let reply = call_plain(config, &call(web::GET, &base, get(), b""));
    assert_eq!(self::code(reply).0, web::TOO_LARGE);
}

fn secret_file(secret: &str) -> std::path::PathBuf {
    let path = std::env::temp_dir().join(format!(
        "felixd-http-secret-{}-{}",
        std::process::id(),
        felixd_service::now_micros()
    ));
    std::fs::write(&path, format!("{secret}\n")).unwrap();
    path
}

fn with_credential(target: &str, secret: &str) -> Config {
    let mut config = config();
    config.credential.insert(
        "model-key".into(),
        Credential {
            file: secret_file(secret),
            header: "authorization".into(),
            prefix: "Bearer ".into(),
            targets: vec![target.to_owned()],
            tenants: vec!["acme".into()],
        },
    );
    config
}

#[test]
fn a_credential_goes_over_tls_in_its_header_to_its_targets_only() {
    let (base, seen) = tls_server(b"HTTP/1.1 200 OK\r\ncontent-length: 2\r\n\r\nok".to_vec());
    let h = http(with_credential(&base, "s3cr3t-token"));
    let mut c = call(web::FETCH, &format!("{base}v1/chat"), post(), b"{}");
    c.credential = Some("model-key".into());
    let (answer, body) = answered(h.call(&c));
    assert_eq!((answer.status, body.as_slice()), (200, b"ok".as_slice()));
    let seen = seen.recv().unwrap();
    assert!(
        seen.head.contains("authorization: Bearer s3cr3t-token\r\n"),
        "{}",
        seen.head
    );

    // Another target, another tenant or an unknown name: refused before
    // anything is sent, and the detail holds no secret.
    let mut other = c.clone();
    other.target = Some("https://127.0.0.1:1/elsewhere".into());
    let (code, detail) = code(h.call(&other));
    assert_eq!(code, web::CREDENTIAL);
    assert!(!detail.contains("s3cr3t"), "{detail}");
    let mut other = c.clone();
    other.tenant = "globex".into();
    assert_eq!(self::code(h.call(&other)).0, web::CREDENTIAL);
    let mut other = c.clone();
    other.credential = Some("nope".into());
    assert_eq!(self::code(h.call(&other)).0, web::CREDENTIAL);
}

#[test]
fn an_answer_that_holds_the_secret_is_refused_and_nothing_of_it_kept() {
    let (base, _) = tls_server(
        b"HTTP/1.1 400 Bad Request\r\ncontent-length: 33\r\n\r\nyou sent Bearer s3cr3t-token oops"
            .to_vec(),
    );
    let h = http(with_credential(&base, "s3cr3t-token"));
    let mut c = call(web::FETCH, &format!("{base}v1/chat"), post(), b"{}");
    c.credential = Some("model-key".into());
    let (code, detail) = code(h.call(&c));
    assert_eq!(code, web::CREDENTIAL_IN_ANSWER);
    assert!(!detail.contains("s3cr3t"), "{detail}");
}

#[test]
fn a_certificate_the_service_does_not_trust_is_a_tls_error() {
    let (base, _) = tls_server(OK.to_vec());
    let mut h = Http::new(config()).unwrap();
    h.client.loopback = true;
    let (code, _) = code(h.call(&call(web::GET, &base, get(), b"")));
    assert_eq!(code, web::TLS);
}

#[test]
fn a_configuration_that_would_send_a_secret_in_the_clear_is_refused() {
    let config = with_credential("http://127.0.0.1/", "x");
    let error = config.check().unwrap_err().to_string();
    assert!(error.contains("in the clear"), "{error}");
    let mut config = with_credential("https://a.example/", "x");
    config.credential.get_mut("model-key").unwrap().header = "host".into();
    assert!(config.check().is_err());
    assert!(Config::read(std::path::Path::new("/nonexistent")).is_err());
    let parsed: Config = serde_json::from_str(
        r#"{"credential": {"k": {"file": "/run/k", "header": "x-api-key",
              "targets": ["https://api.example/"], "tenants": ["default"]}},
            "private": ["https://nas.home.example/"], "cluster": ["10.0.0.0/24"],
            "limits": {"calls": 4}}"#,
    )
    .unwrap();
    parsed.check().unwrap();
    assert_eq!(parsed.limits.calls, 4);
    assert_eq!(parsed.limits.per_target, 8);
    assert!(serde_json::from_str::<Config>(r#"{"proxy": "x"}"#).is_err());
}

#[test]
fn calls_wait_for_a_free_place_until_their_start_deadline() {
    let slots = Slots::new(2, 1);
    let a = slots.take("a:443", Instant::now()).unwrap();
    assert!(
        slots
            .take("a:443", Instant::now() + Duration::from_millis(50))
            .is_none(),
        "one at a time to a place"
    );
    let b = slots.take("b:443", Instant::now()).unwrap();
    assert!(
        slots.take("c:443", Instant::now()).is_none(),
        "two at a time"
    );
    drop(b);
    let c = slots.take("c:443", Instant::now());
    assert!(c.is_some());
    let shared = Slots {
        state: slots.state.clone(),
        calls: 2,
        per_target: 1,
    };
    let waiter = thread::spawn(move || {
        shared
            .take("a:443", Instant::now() + Duration::from_secs(5))
            .is_some()
    });
    thread::sleep(Duration::from_millis(50));
    drop(a);
    assert!(waiter.join().unwrap());
}

#[test]
fn the_service_serves_the_agent_over_its_socket() {
    use tokio::io::AsyncWriteExt;

    let (base, _) = server(Some(OK.to_vec()), Duration::ZERO);
    let dir = std::env::temp_dir().join(format!("felixd-http-{}", felixd_service::now_micros()));
    std::fs::create_dir_all(&dir).unwrap();
    let socket = dir.join("http.sock");
    let mut config = config();
    plain(&mut config, &base);
    let service = Arc::new(http(config));
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()
        .unwrap();
    let reply = runtime.block_on(async {
        let listener = tokio::net::UnixListener::bind(&socket).unwrap();
        let uid = rustix::process::getuid().as_raw();
        tokio::spawn(felixd_service::serve(listener, uid, service));
        let mut stream = tokio::net::UnixStream::connect(&socket).await.unwrap();
        let c = felixd_core::service::Call::Perform(call(web::GET, &base, get(), b""));
        stream
            .write_all(&felixd_core::service::frame(&c.encode()))
            .await
            .unwrap();
        let message = felixd_service::read_frame(&mut stream).await.unwrap();
        Reply::decode(&message).unwrap()
    });
    assert_eq!(answered(reply).1, b"hello");
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn a_credential_never_reaches_a_path_out_of_its_targets() {
    let (base, _) = tls_server(OK.to_vec());
    let h = http(with_credential(&format!("{base}v1/"), "s3cr3t-token"));
    for escape in [
        "v1/../admin",
        "v1/%2e%2e/admin",
        "v1/..;/admin",
        "v1/..%2fadmin",
        "v1/%2E%2E/admin",
    ] {
        let mut c = call(web::FETCH, &format!("{base}{escape}"), post(), b"{}");
        c.credential = Some("model-key".into());
        let (code, detail) = code(h.call(&c));
        assert_eq!(code, web::CREDENTIAL, "{escape}: {detail}");
    }
    // The same rule decides `plain` and `private`.
    let mut config = config();
    plain(&mut config, "http://127.0.0.1/v1/");
    let h = http(config);
    for escape in ["v1/../x", "v1/..;/x", "v1/%2e%2e/x"] {
        let reply = h.call(&call(
            web::GET,
            &format!("http://127.0.0.1/{escape}"),
            get(),
            b"",
        ));
        assert_eq!(code(reply).0, web::NOT_ALLOWED, "{escape}");
    }
}

#[test]
fn a_refused_credential_says_the_same_whatever_the_reason() {
    let (base, _) = tls_server(OK.to_vec());
    let h = http(with_credential(&base, "s3cr3t-token"));
    let mut unknown = call(web::GET, &base, get(), b"");
    unknown.credential = Some("nope".into());
    let mut other_tenant = unknown.clone();
    other_tenant.credential = Some("model-key".into());
    other_tenant.tenant = "globex".into();
    let a = code(h.call(&unknown)).1.replace("nope", "X");
    let b = code(h.call(&other_tenant)).1.replace("model-key", "X");
    assert_eq!(a, b);
}

#[test]
fn a_slow_server_is_given_up_on_before_the_agent_stops_waiting() {
    let (base, _) = server(None, Duration::from_secs(10));
    let mut c = call(web::GET, &base, get(), b"");
    // The agent waits until the deadline and FINISH; put that a second and
    // the margin from now.
    let finish = felixd_core::service::FINISH.as_micros() as u64;
    let margin = REPLY_MARGIN.as_micros() as u64;
    c.deadline = felixd_service::now_micros() + 1_000_000 + margin - finish;
    let began = Instant::now();
    let reply = call_plain(config(), &c);
    assert_eq!(code(reply).0, web::INCOMPLETE);
    assert!(
        began.elapsed() < Duration::from_secs(3),
        "{:?}",
        began.elapsed()
    );
}

#[test]
fn a_chunk_size_a_server_makes_up_loses_the_call_and_panics_nothing() {
    for size in ["ffffffffffffffff", "fffffffffffffffe", "+3", "0x3", ""] {
        let answer = format!(
            "HTTP/1.1 200 OK\r\ntransfer-encoding: chunked\r\n\r\n3\r\nabc\r\n{size}\r\nx\r\n0\r\n\r\n"
        );
        let (base, _) = server(Some(answer.into_bytes()), Duration::ZERO);
        let reply = call_plain(config(), &call(web::GET, &base, get(), b""));
        let (code, detail) = code(reply);
        assert!(
            code == web::INCOMPLETE || code == web::TOO_LARGE,
            "{size:?}: {code} {detail}"
        );
    }
}

#[test]
fn two_content_lengths_that_differ_lose_the_call() {
    let (base, _) = server(
        Some(b"HTTP/1.1 200 OK\r\ncontent-length: 2\r\ncontent-length: 5\r\n\r\nhello".to_vec()),
        Duration::ZERO,
    );
    assert_eq!(
        code(call_plain(config(), &call(web::GET, &base, get(), b""))).0,
        web::INCOMPLETE
    );
}

#[test]
fn an_answer_cut_without_close_notify_is_not_whole() {
    let (base, _) = tls_server_ending(b"HTTP/1.1 200 OK\r\n\r\npart of it".to_vec(), false);
    let reply = http(config()).call(&call(web::GET, &base, get(), b""));
    assert_eq!(code(reply).0, web::INCOMPLETE);
    let (base, _) = tls_server_ending(b"HTTP/1.1 200 OK\r\n\r\nall of it".to_vec(), true);
    let (_, body) = answered(http(config()).call(&call(web::GET, &base, get(), b"")));
    assert_eq!(body, b"all of it");
}

#[test]
fn kept_headers_stop_short_of_a_head_the_guest_cannot_read() {
    let big = "v".repeat(8000);
    let mut answer = String::from("HTTP/1.1 200 OK\r\n");
    let mut want = Vec::new();
    // Under the 64 KiB an answer's head may take, over what a kept head may.
    for i in 0..7 {
        answer.push_str(&format!("x-big-{i}: {big}\r\n"));
        want.push(format!("x-big-{i}"));
    }
    answer.push_str("content-length: 0\r\n\r\n");
    let (base, _) = server(Some(answer.into_bytes()), Duration::ZERO);
    let mut head = get();
    head.want = want;
    let reply = call_plain(config(), &call(web::GET, &base, head, b""));
    let Reply::Ok(body) = reply else {
        panic!("{reply:?}")
    };
    assert!(body.len() <= web::MAX_HEAD + 4, "{}", body.len());
    let (answer, _) = web::decode::<Answered>(&body).unwrap();
    assert!(!answer.headers.is_empty() && answer.headers.len() < 7);
}

#[test]
fn a_configuration_cannot_take_answers_larger_than_a_response_holds() {
    let mut config = config();
    config.limits.answer_bytes = config::MAX_ANSWER_BYTES + 1;
    assert!(
        config
            .check()
            .unwrap_err()
            .to_string()
            .contains("answer_bytes")
    );
    config.limits.answer_bytes = config::MAX_ANSWER_BYTES;
    config.check().unwrap();
}

/// A plain server that answers `OK` a while after the request.
fn answering_after(delay: Duration) -> (String, mpsc::Receiver<Seen>) {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let base = format!(
        "http://127.0.0.1:{}/",
        listener.local_addr().unwrap().port()
    );
    let (send, seen) = mpsc::channel();
    thread::spawn(move || {
        let (mut stream, _) = listener.accept().unwrap();
        if let Some(request) = read_request(&mut stream) {
            let _ = send.send(request);
        }
        thread::sleep(delay);
        let _ = stream.write_all(OK);
    });
    (base, seen)
}

#[test]
fn a_slow_target_takes_its_own_time_and_never_more_than_the_agent_waits() {
    let mut fast = config();
    fast.limits.call_ms = 300;
    let (base, _) = answering_after(Duration::from_secs(1));
    let (first, _) = code(call_plain(fast.clone(), &call(web::GET, &base, get(), b"")));
    assert_eq!(first, web::INCOMPLETE);

    let mut slow = fast.clone();
    let (base, _) = answering_after(Duration::from_secs(1));
    slow.slow.insert(base.clone(), 3_000);
    assert!(matches!(
        call_plain(slow.clone(), &call(web::GET, &base, get(), b"")),
        Reply::Ok(_)
    ));

    // The agent says it stops waiting soon: the service ends the call so
    // its answer is heard, however long the target may take.
    let (base, _) = answering_after(Duration::from_secs(1));
    let mut slow = fast;
    slow.slow.insert(base.clone(), 3_000);
    let mut soon = call(web::GET, &base, get(), b"");
    soon.answer_by = Some(felixd_service::now_micros() + 5_400_000);
    let began = Instant::now();
    assert_eq!(code(call_plain(slow, &soon)).0, web::INCOMPLETE);
    assert!(began.elapsed() < Duration::from_millis(900));
}

#[test]
fn a_slow_target_takes_at_most_ten_minutes() {
    let mut config = config();
    config
        .slow
        .insert("https://models.example/v1/".to_owned(), 600_000);
    config.check().unwrap();
    config
        .slow
        .insert("https://models.example/v1/".to_owned(), 600_001);
    assert!(config.check().is_err());
    let mut config = self::config();
    config.slow.insert("not a target".to_owned(), 1_000);
    assert!(config.check().is_err());
}
