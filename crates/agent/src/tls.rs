//! The TLS side of felixd's two connections: QUIC to the brokers and HTTPS to
//! the control plane.
//!
//! A client certificate is read from two PEM files, the chain (leaf first) and
//! its key. They are read again whenever a connection asks for the certificate,
//! so a certificate renewed in place is presented by the next handshake without
//! a restart, as a rotated token file is used by the next request. A read that
//! fails, or finds a key that does not match the certificate (a rotation caught
//! between its two writes), keeps the last good pair and is tried again on the
//! next handshake. The files must be readable and match when felixd starts.
//!
//! A connection that is already open keeps the certificate it was opened with.
//! A broker connection is never resumed from a TLS session made with an older
//! certificate: resumption skips the certificate, so the broker would go on
//! seeing the old one.

use std::fmt;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};

use anyhow::{Context, Result, ensure};
use rustls::NamedGroup;
use rustls::SignatureScheme;
use rustls::client::{
    ClientSessionMemoryCache, ClientSessionStore, ResolvesClientCert, Resumption,
    Tls12ClientSessionValue, Tls13ClientSessionValue,
};
use rustls::crypto::CryptoProvider;
use rustls::pki_types::ServerName;
use rustls::pki_types::pem::PemObject;
use rustls::pki_types::{CertificateDer, PrivateKeyDer};
use rustls::sign::CertifiedKey;
use rustls_platform_verifier::BuilderVerifierExt;

/// A client certificate and key, read from PEM files and read again on use.
///
/// `Debug` names the files and nothing in them.
#[derive(Clone)]
pub struct ClientCert(Arc<Files>);

struct Files {
    cert: PathBuf,
    key: PathBuf,
    last: Mutex<Arc<Loaded>>,
}

/// One good read of the pair.
struct Loaded {
    cert_pem: Vec<u8>,
    key_pem: Vec<u8>,
    certified: Arc<CertifiedKey>,
}

impl ClientCert {
    /// The chain in `cert` and the key in `key`. Both must be readable now and
    /// the key must belong to the chain's first certificate.
    pub fn from_files(cert: impl Into<PathBuf>, key: impl Into<PathBuf>) -> Result<ClientCert> {
        let (cert, key) = (cert.into(), key.into());
        let (cert_pem, key_pem) = read_pair(&cert, &key)?;
        let loaded = load(&cert, &key, cert_pem, key_pem)?;
        Ok(ClientCert(Arc::new(Files {
            cert,
            key,
            last: Mutex::new(Arc::new(loaded)),
        })))
    }

    /// The pair to present now: the files as they are, or the last good pair
    /// if they cannot be read or do not match.
    fn current(&self) -> Arc<Loaded> {
        let files = &*self.0;
        let mut last = files.last.lock().unwrap_or_else(|e| e.into_inner());
        let read = read_pair(&files.cert, &files.key).and_then(|(cert_pem, key_pem)| {
            if cert_pem == last.cert_pem && key_pem == last.key_pem {
                return Ok(None);
            }
            load(&files.cert, &files.key, cert_pem, key_pem).map(Some)
        });
        match read {
            Ok(None) => {}
            Ok(Some(loaded)) => {
                tracing::info!(
                    cert = %files.cert.display(),
                    "client certificate changed on disk, presenting the new one"
                );
                *last = Arc::new(loaded);
            }
            // The error names the files and the failure, never their content.
            Err(e) => tracing::warn!(
                cert = %files.cert.display(),
                key = %files.key.display(),
                "client certificate not read, keeping the last one: {e:#}"
            ),
        }
        last.clone()
    }
}

impl fmt::Debug for ClientCert {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ClientCert")
            .field("cert", &self.0.cert)
            .field("key", &self.0.key)
            .finish()
    }
}

impl ResolvesClientCert for ClientCert {
    fn resolve(
        &self,
        _root_hint_subjects: &[&[u8]],
        _sigschemes: &[SignatureScheme],
    ) -> Option<Arc<CertifiedKey>> {
        // Presented whatever the server hints, as rustls does with a fixed
        // certificate: a refusal from the server says more than none sent.
        Some(self.current().certified.clone())
    }

    fn has_certs(&self) -> bool {
        true
    }
}

fn read_pair(cert: &Path, key: &Path) -> Result<(Vec<u8>, Vec<u8>)> {
    let cert_pem = std::fs::read(cert).with_context(|| format!("read {}", cert.display()))?;
    let key_pem = std::fs::read(key).with_context(|| format!("read {}", key.display()))?;
    Ok((cert_pem, key_pem))
}

fn load(cert: &Path, key: &Path, cert_pem: Vec<u8>, key_pem: Vec<u8>) -> Result<Loaded> {
    let chain = CertificateDer::pem_slice_iter(&cert_pem)
        .collect::<Result<Vec<_>, _>>()
        .with_context(|| format!("read certificates from {}", cert.display()))?;
    ensure!(
        !chain.is_empty(),
        "{} holds no certificates",
        cert.display()
    );
    let private = PrivateKeyDer::from_pem_slice(&key_pem)
        .with_context(|| format!("read a private key from {}", key.display()))?;
    let certified = CertifiedKey::from_der(chain, private, &provider()).with_context(|| {
        format!(
            "use the key in {} with the certificate in {}",
            key.display(),
            cert.display()
        )
    })?;
    Ok(Loaded {
        cert_pem,
        key_pem,
        certified: Arc::new(certified),
    })
}

/// The provider felix-client builds its TLS with.
fn provider() -> CryptoProvider {
    rustls::crypto::aws_lc_rs::default_provider()
}

/// The QUIC client config for the brokers, trusting `ca_file` (or the platform
/// store) and presenting `cert` when given.
///
/// Without a certificate this is felix-client's own config. felix-client takes
/// only a fixed identity, so with one felixd builds the same config itself with
/// a resolver that reads the files again: TLS 1.3 on felix-client's provider,
/// early data, and the `felix/1` ALPN.
pub fn broker_quic_config(
    ca_file: Option<&Path>,
    cert: Option<&ClientCert>,
) -> Result<quinn::ClientConfig> {
    let roots = match ca_file {
        Some(path) => Some(Arc::new(felix_client::root_store_from_pem_file(path)?)),
        None => None,
    };
    let Some(cert) = cert else {
        return felix_client::quic_client_config(roots, true);
    };
    let builder = rustls::ClientConfig::builder_with_provider(Arc::new(provider()))
        .with_protocol_versions(&[&rustls::version::TLS13])
        .context("TLS 1.3")?;
    let builder = match roots {
        Some(roots) => builder.with_root_certificates(roots),
        None => builder
            .with_platform_verifier()
            .context("the platform trust store")?,
    };
    let mut tls = builder.with_client_cert_resolver(Arc::new(cert.clone()));
    tls.resumption = Resumption::store(Arc::new(Tickets::new(cert.clone())));
    tls.enable_early_data = true;
    tls.alpn_protocols = vec![felix_wire::CLIENT_ALPN.to_vec()];
    let crypto =
        quinn::crypto::rustls::QuicClientConfig::try_from(tls).context("QUIC client TLS config")?;
    Ok(quinn::ClientConfig::new(Arc::new(crypto)))
}

/// As many sessions as rustls keeps by default.
const SESSIONS: usize = 256;

/// The TLS sessions felixd may resume, kept only while the certificate they
/// were made with is still the one on disk. A resumed handshake shows the
/// server no certificate, so without this a renewal would reach a broker only
/// once its old tickets ran out.
struct Tickets {
    cert: ClientCert,
    held: Mutex<Held>,
}

struct Held {
    made_with: Arc<Loaded>,
    sessions: Arc<ClientSessionMemoryCache>,
}

impl Tickets {
    fn new(cert: ClientCert) -> Tickets {
        let made_with = cert.current();
        Tickets {
            cert,
            held: Mutex::new(Held {
                made_with,
                sessions: Arc::new(ClientSessionMemoryCache::new(SESSIONS)),
            }),
        }
    }

    /// The sessions as they are, with no check of the files.
    fn sessions(&self) -> Arc<ClientSessionMemoryCache> {
        let held = self.held.lock().unwrap_or_else(|e| e.into_inner());
        held.sessions.clone()
    }

    /// The sessions, first dropped if the certificate on disk changed since
    /// they were made.
    fn sessions_for_current(&self) -> Arc<ClientSessionMemoryCache> {
        let now = self.cert.current();
        let mut held = self.held.lock().unwrap_or_else(|e| e.into_inner());
        if !Arc::ptr_eq(&held.made_with, &now) {
            *held = Held {
                made_with: now,
                sessions: Arc::new(ClientSessionMemoryCache::new(SESSIONS)),
            };
        }
        held.sessions.clone()
    }
}

impl fmt::Debug for Tickets {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Tickets").field("cert", &self.cert).finish()
    }
}

impl ClientSessionStore for Tickets {
    fn set_kx_hint(&self, server_name: ServerName<'static>, group: NamedGroup) {
        self.sessions().set_kx_hint(server_name, group);
    }

    fn kx_hint(&self, server_name: &ServerName<'_>) -> Option<NamedGroup> {
        self.sessions().kx_hint(server_name)
    }

    fn set_tls12_session(&self, server_name: ServerName<'static>, value: Tls12ClientSessionValue) {
        self.sessions().set_tls12_session(server_name, value);
    }

    fn tls12_session(&self, server_name: &ServerName<'_>) -> Option<Tls12ClientSessionValue> {
        // Only TLS 1.3 is offered; checked all the same.
        self.sessions_for_current().tls12_session(server_name)
    }

    fn remove_tls12_session(&self, server_name: &ServerName<'static>) {
        self.sessions().remove_tls12_session(server_name);
    }

    /// A ticket is stored with no check: one from a handshake made before a
    /// renewal lands in sessions that the next take drops.
    fn insert_tls13_ticket(
        &self,
        server_name: ServerName<'static>,
        value: Tls13ClientSessionValue,
    ) {
        self.sessions().insert_tls13_ticket(server_name, value);
    }

    fn take_tls13_ticket(
        &self,
        server_name: &ServerName<'static>,
    ) -> Option<Tls13ClientSessionValue> {
        self.sessions_for_current().take_tls13_ticket(server_name)
    }
}

/// How felixd checks an `https` control plane and what it presents to it.
///
/// The trust roots are read once, when this is built, as the brokers' are. The
/// client certificate is read again on each call; an HTTP agent is kept while
/// it stays the same, so calls in a row reuse a connection.
#[derive(Clone, Default)]
pub struct ControlPlaneTls {
    roots: Option<Arc<Vec<ureq::tls::Certificate<'static>>>>,
    cert: Option<ClientCert>,
    agent: Arc<Mutex<Option<Built>>>,
}

/// The agent last built, and the certificate it was built with.
struct Built {
    cert: Option<Arc<Loaded>>,
    agent: ureq::Agent,
}

impl ControlPlaneTls {
    /// Trust only the CA certificates in `ca_file`, or Mozilla's roots without
    /// one, and present `cert` when the control plane asks for a certificate.
    pub fn new(ca_file: Option<&Path>, cert: Option<ClientCert>) -> Result<ControlPlaneTls> {
        let roots = ca_file.map(read_roots).transpose()?.map(Arc::new);
        Ok(ControlPlaneTls {
            roots,
            cert,
            agent: Arc::default(),
        })
    }

    /// The HTTP agent to call the control plane with now.
    pub(crate) fn agent(&self) -> Result<ureq::Agent> {
        if self.roots.is_none() && self.cert.is_none() {
            return Ok(default_agent().clone());
        }
        let loaded = self.cert.as_ref().map(ClientCert::current);
        let mut slot = self.agent.lock().unwrap_or_else(|e| e.into_inner());
        if let Some(built) = &*slot {
            let same = match (&built.cert, &loaded) {
                (Some(then), Some(now)) => Arc::ptr_eq(then, now),
                (None, None) => true,
                _ => false,
            };
            if same {
                return Ok(built.agent.clone());
            }
        }
        let mut tls = ureq::tls::TlsConfig::builder();
        if let Some(roots) = &self.roots {
            tls = tls.root_certs(ureq::tls::RootCerts::Specific(roots.clone()));
        }
        if let Some(loaded) = &loaded {
            tls = tls.client_cert(Some(ureq_client_cert(loaded)?));
        }
        let agent: ureq::Agent = config_builder().tls_config(tls.build()).build().into();
        *slot = Some(Built {
            cert: loaded,
            agent: agent.clone(),
        });
        Ok(agent)
    }
}

impl fmt::Debug for ControlPlaneTls {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ControlPlaneTls")
            .field("roots", &self.roots.as_ref().map(|r| r.len()))
            .field("cert", &self.cert)
            .finish()
    }
}

fn read_roots(path: &Path) -> Result<Vec<ureq::tls::Certificate<'static>>> {
    let pem = std::fs::read(path).with_context(|| format!("read {}", path.display()))?;
    let mut roots = Vec::new();
    for item in ureq::tls::parse_pem(&pem) {
        if let ureq::tls::PemItem::Certificate(cert) =
            item.with_context(|| format!("read certificates from {}", path.display()))?
        {
            roots.push(cert);
        }
    }
    ensure!(
        !roots.is_empty(),
        "{} holds no certificates",
        path.display()
    );
    Ok(roots)
}

fn ureq_client_cert(loaded: &Loaded) -> Result<ureq::tls::ClientCert> {
    let chain = loaded
        .certified
        .cert
        .iter()
        .map(|der| ureq::tls::Certificate::from_der(der.as_ref()).to_owned())
        .collect::<Vec<_>>();
    let key = ureq::tls::PrivateKey::from_pem(&loaded.key_pem).context("the client key")?;
    Ok(ureq::tls::ClientCert::new_with_certs(&chain, key))
}

fn config_builder() -> ureq::config::ConfigBuilder<ureq::typestate::AgentScope> {
    ureq::Agent::config_builder().http_status_as_error(false)
}

/// The agent for a control plane with no TLS settings of felixd's own, shared
/// by the whole process.
fn default_agent() -> &'static ureq::Agent {
    static AGENT: std::sync::OnceLock<ureq::Agent> = std::sync::OnceLock::new();
    AGENT.get_or_init(|| config_builder().build().into())
}

#[cfg(test)]
mod tests;
