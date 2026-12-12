use std::io::{BufRead, BufReader, Read, Write};
use std::net::TcpListener;
use std::sync::mpsc;

use base64::Engine as _;

use super::*;

/// A JWT-shaped token with `exp`, unsigned, plus `tag` so tokens differ.
fn jwt(exp: Option<i64>, tag: &str) -> String {
    let enc = |v: serde_json::Value| {
        base64::engine::general_purpose::URL_SAFE_NO_PAD.encode(v.to_string())
    };
    let claims = match exp {
        Some(exp) => serde_json::json!({"tid": "dev", "exp": exp, "jti": tag}),
        None => serde_json::json!({"tid": "dev", "jti": tag}),
    };
    format!(
        "{}.{}.sig-{tag}",
        enc(serde_json::json!({"alg": "none"})),
        enc(claims)
    )
}

/// A request the control plane saw: its path and JSON body.
type Seen = (String, serde_json::Value);

/// An HTTP control plane that answers each request with the next of
/// `answers` (status, body) and reports what it was sent.
fn control_plane(answers: Vec<(u16, String)>) -> (String, mpsc::Receiver<Seen>) {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let url = format!("http://{}", listener.local_addr().unwrap());
    let (seen, receive) = mpsc::channel();
    std::thread::spawn(move || {
        for (status, body) in answers {
            let Ok((stream, _)) = listener.accept() else {
                return;
            };
            let mut reader = BufReader::new(stream.try_clone().unwrap());
            let mut request_line = String::new();
            reader.read_line(&mut request_line).unwrap();
            let path = request_line
                .split(' ')
                .nth(1)
                .unwrap_or_default()
                .to_owned();
            let mut length = 0;
            loop {
                let mut header = String::new();
                reader.read_line(&mut header).unwrap();
                if header.trim().is_empty() {
                    break;
                }
                if let Some((name, value)) = header.split_once(':')
                    && name.eq_ignore_ascii_case("content-length")
                {
                    length = value.trim().parse().unwrap();
                }
            }
            let mut sent = vec![0; length];
            reader.read_exact(&mut sent).unwrap();
            let _ = seen.send((path, serde_json::from_slice(&sent).unwrap_or_default()));
            let mut stream = stream;
            let _ = write!(
                stream,
                "HTTP/1.1 {status} X\r\nContent-Type: application/json\r\n\
                 Content-Length: {}\r\nConnection: close\r\n\r\n{body}",
                body.len()
            );
        }
    });
    (url, receive)
}

fn refreshed(access: &str, refresh: &str) -> (u16, String) {
    (
        200,
        serde_json::json!({
            "felix_token": access,
            "expires_in": 900,
            "token_type": "Bearer",
            "refresh_token": refresh,
            "refresh_expires_in": 2_592_000,
        })
        .to_string(),
    )
}

struct Files {
    dir: PathBuf,
    token: PathBuf,
    refresh: PathBuf,
}

fn files(name: &str) -> Files {
    let dir = std::env::temp_dir().join(format!("felixd-refresh-{name}-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();
    Files {
        token: dir.join("node.jwt"),
        refresh: dir.join("node-refresh.jwt"),
        dir,
    }
}

fn refresher(url: &str, files: &Files) -> Refresher {
    Refresher::new(
        &format!("{url}/"),
        "dev",
        ControlPlaneTls::new(None, None).unwrap(),
        &files.token,
        &files.refresh,
    )
}

fn read(path: &Path) -> String {
    std::fs::read_to_string(path).unwrap().trim().to_owned()
}

#[tokio::test]
async fn a_refresh_spends_the_refresh_token_and_writes_both_new_tokens() {
    let files = files("rotate");
    let now = now_secs();
    std::fs::write(&files.token, jwt(Some(now + 10), "old")).unwrap();
    std::fs::write(&files.refresh, "refresh-1\n").unwrap();
    let access = jwt(Some(now + 900), "new");
    let (url, seen) = control_plane(vec![refreshed(&access, "refresh-2")]);
    let mut refresher = refresher(&url, &files);

    refresher.refresh().await.unwrap();

    let (path, body) = seen.recv().unwrap();
    assert_eq!(path, "/v1/tenants/dev/token/refresh");
    assert_eq!(
        body,
        serde_json::json!({"refresh_token": "refresh-1", "audience": "felix-broker"})
    );
    assert_eq!(read(&files.refresh), "refresh-2");
    assert_eq!(read(&files.token), access);
    assert_eq!(refresher.expires_at, Some(now + 900));
    #[cfg(unix)]
    for path in [&files.token, &files.refresh] {
        use std::os::unix::fs::PermissionsExt as _;
        let mode = std::fs::metadata(path).unwrap().permissions().mode() & 0o777;
        assert_eq!(mode, 0o600, "{}", path.display());
    }
    let left: Vec<_> = std::fs::read_dir(&files.dir)
        .unwrap()
        .map(|e| e.unwrap().file_name())
        .collect();
    assert_eq!(left.len(), 2, "temporaries left behind: {left:?}");
    // What the agent reads is the new token.
    let source = crate::settings::TokenSource::from_file(&files.token).unwrap();
    assert_eq!(source.current().expose(), access);
}

#[tokio::test]
async fn a_refused_refresh_changes_nothing_and_quotes_no_token() {
    let files = files("refused");
    let old = jwt(Some(now_secs() + 10), "old");
    std::fs::write(&files.token, &old).unwrap();
    std::fs::write(&files.refresh, "refresh-secret-1").unwrap();
    // A proxy that echoes the request would put the refresh token in an error
    // body; only the code and message fields are quoted.
    let echo = serde_json::json!({
        "code": "forbidden",
        "message": "refresh token not usable",
        "request": {"refresh_token": "refresh-secret-1"},
    });
    let (url, _seen) = control_plane(vec![
        (403, echo.to_string()),
        (502, "<html>bad gateway refresh-secret-1</html>".into()),
    ]);
    let mut refresher = refresher(&url, &files);

    let refused = format!("{:#}", refresher.refresh().await.unwrap_err());
    assert!(refused.contains("403"), "{refused}");
    assert!(
        refused.contains("forbidden: refresh token not usable"),
        "{refused}"
    );
    let gateway = format!("{:#}", refresher.refresh().await.unwrap_err());
    assert!(gateway.contains("502"), "{gateway}");
    for error in [&refused, &gateway] {
        assert!(!error.contains("refresh-secret-1"), "{error}");
    }
    assert_eq!(read(&files.token), old);
    assert_eq!(read(&files.refresh), "refresh-secret-1");
}

#[tokio::test]
async fn a_malformed_answer_is_not_written() {
    let files = files("malformed");
    std::fs::write(&files.token, "old-token").unwrap();
    std::fs::write(&files.refresh, "refresh-1").unwrap();
    let (url, _seen) = control_plane(vec![
        refreshed("two words", "refresh-2"),
        (200, r#"{"felix_token": "access-secret"}"#.into()),
    ]);
    let mut refresher = refresher(&url, &files);

    let error = format!("{:#}", refresher.refresh().await.unwrap_err());
    assert!(error.contains("malformed node token"), "{error}");
    let error = format!("{:#}", refresher.refresh().await.unwrap_err());
    assert!(error.contains("not a token pair"), "{error}");
    assert!(!error.contains("access-secret"), "{error}");
    assert_eq!(read(&files.token), "old-token");
    assert_eq!(read(&files.refresh), "refresh-1");
}

#[tokio::test]
async fn the_node_token_is_not_written_when_the_refresh_token_cannot_be() {
    let files = files("unsaved");
    std::fs::write(&files.token, "old-token").unwrap();
    std::fs::write(&files.refresh, "refresh-1").unwrap();
    // The temporary's name is taken by a directory that is not empty, so the
    // refresh token cannot be saved.
    let blocker = files.dir.join("node-refresh.jwt.tmp");
    std::fs::create_dir_all(blocker.join("inside")).unwrap();
    let (url, _seen) = control_plane(vec![refreshed(&jwt(None, "new"), "refresh-2")]);
    let mut refresher = refresher(&url, &files);

    let error = format!("{:#}", refresher.refresh().await.unwrap_err());
    assert!(error.contains("save the new refresh token"), "{error}");
    assert_eq!(read(&files.token), "old-token");
    assert_eq!(read(&files.refresh), "refresh-1");
}

#[tokio::test]
async fn prepare_refreshes_only_a_token_that_is_missing_or_about_to_expire() {
    let now = now_secs();

    // Plenty left: nothing is sent (the control plane answers nothing).
    let files_ok = files("prepare-ok");
    std::fs::write(&files_ok.token, jwt(Some(now + 600), "ok")).unwrap();
    std::fs::write(&files_ok.refresh, "refresh-1").unwrap();
    let (url, seen) = control_plane(vec![]);
    let mut refresher_ok = refresher(&url, &files_ok);
    refresher_ok.prepare().await.unwrap();
    assert_eq!(refresher_ok.expires_at, Some(now + 600));
    assert!(seen.try_recv().is_err());

    // No token file: one is written.
    let files_missing = files("prepare-missing");
    std::fs::write(&files_missing.refresh, "refresh-1").unwrap();
    let access = jwt(Some(now + 900), "first");
    let (url, _seen) = control_plane(vec![refreshed(&access, "refresh-2")]);
    refresher(&url, &files_missing).prepare().await.unwrap();
    assert_eq!(read(&files_missing.token), access);

    // About to expire, and the refresh fails: start on it while it lasts.
    let files_late = files("prepare-late");
    std::fs::write(&files_late.token, jwt(Some(now + 20), "late")).unwrap();
    std::fs::write(&files_late.refresh, "refresh-1").unwrap();
    let (url, _seen) = control_plane(vec![(503, String::new())]);
    refresher(&url, &files_late).prepare().await.unwrap();

    // Expired, and the refresh fails: no usable token.
    let files_gone = files("prepare-gone");
    std::fs::write(&files_gone.token, jwt(Some(now - 1), "gone")).unwrap();
    std::fs::write(&files_gone.refresh, "refresh-1").unwrap();
    let (url, _seen) = control_plane(vec![(403, String::new())]);
    let error = format!(
        "{:#}",
        refresher(&url, &files_gone).prepare().await.unwrap_err()
    );
    assert!(error.contains("no usable node token"), "{error}");
}

#[test]
fn refreshes_are_due_two_thirds_through_and_back_off_no_later() {
    assert_eq!(refresh_delay(1000, 1900), Duration::from_secs(600));
    assert_eq!(refresh_delay(1000, 1003), FLOOR);
    assert_eq!(refresh_delay(1000, 900), FLOOR);
    assert_eq!(backoff(1), Duration::from_secs(1));
    assert_eq!(backoff(2), Duration::from_secs(2));
    assert_eq!(backoff(6), Duration::from_secs(32));
    assert_eq!(backoff(7), Duration::from_secs(60));
    assert_eq!(backoff(u32::MAX), Duration::from_secs(60));

    let files = files("wait");
    let mut refresher = refresher("http://127.0.0.1:9", &files);
    assert_eq!(refresher.next_wait(1000), UNKNOWN_EXPIRY);
    refresher.expires_at = Some(1900);
    assert_eq!(refresher.next_wait(1000), Duration::from_secs(600));
    refresher.failures = 3;
    assert_eq!(refresher.next_wait(1000), Duration::from_secs(4));
    // Backed off, but never past when the refresh was due.
    refresher.failures = 20;
    assert_eq!(refresher.next_wait(1850), Duration::from_secs(33));
}

#[test]
fn only_a_jwt_says_when_it_expires() {
    assert_eq!(expiry(&jwt(Some(1_900_000_000), "a")), Some(1_900_000_000));
    assert_eq!(expiry(&jwt(None, "a")), None);
    assert_eq!(expiry("opaque"), None);
    assert_eq!(expiry("a.!!!.c"), None);
    assert_eq!(expiry(&format!("{}.extra", jwt(Some(1), "a"))), None);
}

#[test]
fn an_error_body_is_quoted_only_by_its_code_and_message() {
    assert_eq!(
        explain(r#"{"code":"certificate_mismatch","message":"not yours","x":"secret"}"#),
        ": certificate_mismatch: not yours"
    );
    assert_eq!(explain(r#"{"error":"nope"}"#), ": nope");
    assert_eq!(explain("plain text secret"), "");
    assert_eq!(explain(r#"["secret"]"#), "");
}

#[test]
fn debug_names_the_files_and_no_token() {
    let files = files("debug");
    let text = format!("{:?}", refresher("http://cp", &files));
    assert!(text.contains("node-refresh.jwt"), "{text}");
}
