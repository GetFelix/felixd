use std::io::{Read, Write};
use std::net::TcpListener;
use std::path::{Path, PathBuf};
use std::sync::Arc;

use rustls::pki_types::pem::PemObject;
use rustls::pki_types::{CertificateDer, PrivateKeyDer};
use rustls::server::WebPkiClientVerifier;

use super::*;

fn testdata(name: &str) -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("src/tls/testdata")
        .join(name)
}

/// A directory of its own, removed when dropped.
struct Dir(PathBuf);

impl Dir {
    fn new(name: &str) -> Dir {
        let dir = std::env::temp_dir().join(format!("felixd-tls-{name}-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        Dir(dir)
    }

    fn path(&self, name: &str) -> PathBuf {
        self.0.join(name)
    }

    /// Copies a test certificate and key in as `client.pem` and `client.key`.
    fn install(&self, which: &str) {
        std::fs::copy(testdata(&format!("{which}.pem")), self.path("client.pem")).unwrap();
        std::fs::copy(testdata(&format!("{which}.key")), self.path("client.key")).unwrap();
    }

    fn cert(&self) -> ClientCert {
        ClientCert::from_files(self.path("client.pem"), self.path("client.key")).unwrap()
    }
}

impl Drop for Dir {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

fn leaf(name: &str) -> CertificateDer<'static> {
    CertificateDer::from_pem_file(testdata(name)).unwrap()
}

fn presented(cert: &ClientCert) -> CertificateDer<'static> {
    cert.resolve(&[], &[]).unwrap().cert[0].clone()
}

#[test]
fn a_certificate_and_its_key_are_read_from_pem_files() {
    let dir = Dir::new("read");
    dir.install("client-a");
    let cert = dir.cert();
    assert!(cert.has_certs());
    assert_eq!(presented(&cert), leaf("client-a.pem"));
}

#[test]
fn startup_fails_on_a_missing_file_an_empty_chain_or_a_key_that_does_not_match() {
    let dir = Dir::new("startup");
    dir.install("client-a");
    let missing = ClientCert::from_files(dir.path("nope.pem"), dir.path("client.key"));
    assert!(format!("{:#}", missing.unwrap_err()).contains("nope.pem"));

    std::fs::write(dir.path("empty.pem"), "").unwrap();
    let empty = ClientCert::from_files(dir.path("empty.pem"), dir.path("client.key"));
    assert!(
        format!("{:#}", empty.unwrap_err()).contains("holds no certificates"),
        "an empty chain is refused"
    );

    let other = ClientCert::from_files(dir.path("client.pem"), testdata("client-b.key"));
    let err = format!("{:#}", other.unwrap_err());
    assert!(err.contains("client-b.key"), "{err}");
}

#[test]
fn a_renewed_certificate_is_presented_without_a_restart() {
    let dir = Dir::new("renew");
    dir.install("client-a");
    let cert = dir.cert();
    dir.install("client-b");
    assert_eq!(presented(&cert), leaf("client-b.pem"));
}

#[test]
fn a_rotation_caught_between_its_two_writes_keeps_the_last_good_pair() {
    let dir = Dir::new("half");
    dir.install("client-a");
    let cert = dir.cert();
    // The new certificate is in place; its key is not yet.
    std::fs::copy(testdata("client-b.pem"), dir.path("client.pem")).unwrap();
    assert_eq!(presented(&cert), leaf("client-a.pem"));
    // Now it is.
    std::fs::copy(testdata("client-b.key"), dir.path("client.key")).unwrap();
    assert_eq!(presented(&cert), leaf("client-b.pem"));
}

#[test]
fn a_file_that_is_gone_or_empty_keeps_the_last_good_pair() {
    let dir = Dir::new("gone");
    dir.install("client-a");
    let cert = dir.cert();
    std::fs::remove_file(dir.path("client.key")).unwrap();
    assert_eq!(presented(&cert), leaf("client-a.pem"));
    std::fs::write(dir.path("client.key"), "").unwrap();
    assert_eq!(presented(&cert), leaf("client-a.pem"));
}

#[test]
fn debug_names_the_files_and_nothing_in_them() {
    let dir = Dir::new("debug");
    dir.install("client-a");
    let cert = dir.cert();
    let key = std::fs::read_to_string(dir.path("client.key")).unwrap();
    let body = key.lines().nth(1).unwrap();
    for shown in [
        format!("{cert:?}"),
        format!(
            "{:?}",
            ControlPlaneTls::new(None, Some(cert.clone())).unwrap()
        ),
    ] {
        assert!(shown.contains("client.key"), "{shown}");
        assert!(!shown.contains(body), "{shown}");
    }
}

fn server_identity() -> (Vec<CertificateDer<'static>>, PrivateKeyDer<'static>) {
    let chain = CertificateDer::pem_file_iter(testdata("server.pem"))
        .unwrap()
        .collect::<Result<Vec<_>, _>>()
        .unwrap();
    let key = PrivateKeyDer::from_pem_file(testdata("server.key")).unwrap();
    (chain, key)
}

/// A server config that requires a client certificate from the test CA.
fn server_tls(alpn: &[u8]) -> rustls::ServerConfig {
    let provider = Arc::new(provider());
    let mut roots = rustls::RootCertStore::empty();
    roots.add(leaf("ca.pem")).unwrap();
    let verifier = WebPkiClientVerifier::builder_with_provider(Arc::new(roots), provider.clone())
        .build()
        .unwrap();
    let (chain, key) = server_identity();
    let mut tls = rustls::ServerConfig::builder_with_provider(provider)
        .with_protocol_versions(&[&rustls::version::TLS13])
        .unwrap()
        .with_client_cert_verifier(verifier)
        .with_single_cert(chain, key)
        .unwrap();
    tls.alpn_protocols = vec![alpn.to_vec()];
    tls
}

/// Accepts one QUIC connection and answers with the certificate the client
/// presented.
async fn quic_peer_certificate(
    endpoint: &quinn::Endpoint,
    client: quinn::ClientConfig,
    server_addr: std::net::SocketAddr,
    server: &quinn::Endpoint,
) -> CertificateDer<'static> {
    let accept = async {
        let connection = server.accept().await.unwrap().await.unwrap();
        let identity = connection.peer_identity().unwrap();
        let chain = identity.downcast::<Vec<CertificateDer<'static>>>().unwrap();
        connection.close(0u32.into(), b"done");
        chain[0].clone()
    };
    let connect = async {
        let connection = endpoint
            .connect_with(client, server_addr, "localhost")
            .unwrap()
            .await
            .unwrap();
        assert_eq!(
            connection
                .handshake_data()
                .unwrap()
                .downcast::<quinn::crypto::rustls::HandshakeData>()
                .unwrap()
                .protocol
                .as_deref(),
            Some(felix_wire::CLIENT_ALPN),
            "felixd offers felix/1"
        );
        connection
    };
    let (presented, connection) = tokio::join!(accept, connect);
    connection.closed().await;
    presented
}

#[tokio::test]
async fn the_brokers_are_shown_the_certificate_on_disk_at_each_handshake() {
    let dir = Dir::new("quic");
    dir.install("client-a");
    let cert = dir.cert();

    let server_tls = server_tls(felix_wire::CLIENT_ALPN);
    let server_config = quinn::ServerConfig::with_crypto(Arc::new(
        quinn::crypto::rustls::QuicServerConfig::try_from(server_tls).unwrap(),
    ));
    let server = quinn::Endpoint::server(server_config, "127.0.0.1:0".parse().unwrap()).unwrap();
    let server_addr = server.local_addr().unwrap();
    let endpoint = quinn::Endpoint::client("127.0.0.1:0".parse().unwrap()).unwrap();

    let client = broker_quic_config(Some(&testdata("ca.pem")), Some(&cert)).unwrap();
    let first = quic_peer_certificate(&endpoint, client.clone(), server_addr, &server).await;
    assert_eq!(first, leaf("client-a.pem"));

    // A renewal in place: the same client config presents the new one.
    dir.install("client-b");
    let second = quic_peer_certificate(&endpoint, client, server_addr, &server).await;
    assert_eq!(second, leaf("client-b.pem"));
}

#[tokio::test]
async fn without_a_certificate_a_broker_that_requires_one_refuses_felixd() {
    let server_tls = server_tls(felix_wire::CLIENT_ALPN);
    let server_config = quinn::ServerConfig::with_crypto(Arc::new(
        quinn::crypto::rustls::QuicServerConfig::try_from(server_tls).unwrap(),
    ));
    let server = quinn::Endpoint::server(server_config, "127.0.0.1:0".parse().unwrap()).unwrap();
    let server_addr = server.local_addr().unwrap();
    let endpoint = quinn::Endpoint::client("127.0.0.1:0".parse().unwrap()).unwrap();

    let client = broker_quic_config(Some(&testdata("ca.pem")), None).unwrap();
    let accept = async {
        let incoming = server.accept().await.unwrap();
        incoming.await.map(|_| ())
    };
    let connect = async {
        let connecting = endpoint
            .connect_with(client, server_addr, "localhost")
            .unwrap();
        // TLS 1.3 finishes the client's side before the server reads the
        // missing certificate, so the refusal may arrive as a close.
        if let Ok(connection) = connecting.await {
            connection.closed().await;
        }
    };
    let (accepted, ()) = tokio::time::timeout(std::time::Duration::from_secs(10), async {
        tokio::join!(accept, connect)
    })
    .await
    .unwrap();
    assert!(accepted.is_err(), "the server refused the handshake");
}

/// Serves `count` HTTPS requests on a thread, requiring a client certificate
/// from the test CA, and returns the certificate shown with each.
fn https_server(
    count: usize,
) -> (
    String,
    std::thread::JoinHandle<Vec<CertificateDer<'static>>>,
) {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let url = format!(
        "https://localhost:{}",
        listener.local_addr().unwrap().port()
    );
    let config = Arc::new(server_tls(b"http/1.1"));
    let handle = std::thread::spawn(move || {
        let mut seen = Vec::new();
        while seen.len() < count {
            let (tcp, _) = listener.accept().unwrap();
            let mut tls = rustls::StreamOwned::new(
                rustls::ServerConnection::new(config.clone()).unwrap(),
                tcp,
            );
            // Serve requests on this connection until the client closes it.
            loop {
                let mut request = Vec::new();
                let mut byte = [0u8; 1];
                let done = loop {
                    match tls.read(&mut byte) {
                        Ok(0) | Err(_) => break true,
                        Ok(_) => request.push(byte[0]),
                    }
                    if request.ends_with(b"\r\n\r\n") {
                        break false;
                    }
                };
                if done {
                    break;
                }
                let shown = tls.conn.peer_certificates().unwrap()[0]
                    .clone()
                    .into_owned();
                seen.push(shown);
                let body = b"{}";
                write!(
                    tls,
                    "HTTP/1.1 200 OK\r\ncontent-length: {}\r\n\r\n",
                    body.len()
                )
                .unwrap();
                tls.write_all(body).unwrap();
                tls.flush().unwrap();
                if seen.len() == count {
                    break;
                }
            }
        }
        seen
    });
    (url, handle)
}

fn get(agent: &ureq::Agent, url: &str) {
    let response = agent.get(url).call().unwrap();
    assert_eq!(response.status().as_u16(), 200);
}

#[test]
fn the_control_plane_is_checked_against_its_ca_and_shown_the_certificate_on_disk() {
    let dir = Dir::new("https");
    dir.install("client-a");
    let tls = ControlPlaneTls::new(Some(&testdata("ca.pem")), Some(dir.cert())).unwrap();

    let (url, server) = https_server(3);
    let first = tls.agent().unwrap();
    get(&first, &url);
    // Unchanged files: the same agent, so its connection is reused.
    get(&tls.agent().unwrap(), &url);
    dir.install("client-b");
    get(&tls.agent().unwrap(), &url);
    let seen = server.join().unwrap();
    assert_eq!(
        seen,
        vec![
            leaf("client-a.pem"),
            leaf("client-a.pem"),
            leaf("client-b.pem")
        ]
    );
}

#[test]
fn a_control_plane_from_another_ca_is_refused() {
    let tls = ControlPlaneTls::new(Some(&testdata("other-ca.pem")), None).unwrap();
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let url = format!(
        "https://localhost:{}",
        listener.local_addr().unwrap().port()
    );
    let config = Arc::new(server_tls(b"http/1.1"));
    let server = std::thread::spawn(move || {
        let (tcp, _) = listener.accept().unwrap();
        let mut tls = rustls::StreamOwned::new(rustls::ServerConnection::new(config).unwrap(), tcp);
        let _ = tls.read(&mut [0u8; 1]);
    });
    let err = tls.agent().unwrap().get(&url).call().unwrap_err();
    assert!(
        matches!(
            err,
            ureq::Error::Tls(_) | ureq::Error::Rustls(_) | ureq::Error::Io(_)
        ),
        "{err:?}"
    );
    server.join().unwrap();
}

#[test]
fn a_control_plane_ca_file_without_certificates_is_refused_at_startup() {
    let dir = Dir::new("noca");
    std::fs::write(dir.path("ca.pem"), "not a certificate\n").unwrap();
    let err = ControlPlaneTls::new(Some(&dir.path("ca.pem")), None).unwrap_err();
    assert!(
        format!("{err:#}").contains("holds no certificates"),
        "{err:#}"
    );
}
