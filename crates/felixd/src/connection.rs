use std::path::PathBuf;

use anyhow::Result;
use clap::Args;
use felix_client::Seed;
use felixd_agent::refresh::Refresher;
use felixd_agent::settings::{Settings, TokenSource};
use felixd_agent::tls::{ClientCert, ControlPlaneTls};

/// How to reach Felix. The environment variables are the ones `felixctl` reads.
#[derive(Args)]
pub(crate) struct Connection {
    /// Broker addresses, `host:port` or `ip:port`. One is enough; the rest are
    /// discovered. A name is resolved again when no known broker answers.
    #[arg(long, env = "FELIX_BROKERS", value_delimiter = ',', required = true)]
    brokers: Vec<Seed>,
    /// The name on the brokers' certificate.
    #[arg(long, env = "FELIX_SERVER_NAME", default_value = "localhost")]
    server_name: String,
    #[arg(long, env = "FELIX_AUTH_TENANT")]
    tenant: String,
    #[arg(long, env = "FELIX_NAMESPACE", default_value = "default")]
    namespace: String,
    /// File holding the token for the brokers. Read again as it is used, so a
    /// rotated token is picked up without a restart.
    #[arg(long, env = "FELIX_AUTH_TOKEN_FILE")]
    token_file: PathBuf,
    /// Trust the brokers' certificate from this PEM file.
    #[arg(long, env = "FELIX_CA_FILE")]
    ca_file: Option<PathBuf>,
    /// PEM certificate chain, leaf first, to present to the brokers. A broker
    /// that binds tokens to certificates refuses felixd's token without it.
    /// Read again at each new connection, so a renewed certificate is used
    /// without a restart.
    #[arg(long, env = "FELIX_CLIENT_CERT_FILE", requires = "client_key_file")]
    client_cert_file: Option<PathBuf>,
    /// PEM private key for `--client-cert-file`.
    #[arg(long, env = "FELIX_CLIENT_KEY_FILE", requires = "client_cert_file")]
    client_key_file: Option<PathBuf>,
    #[arg(long, env = "FELIX_CONTROLPLANE_URL")]
    controlplane_url: String,
    /// Trust an `https` control plane's certificate from this PEM file, and
    /// nothing else. Without it, Mozilla's roots.
    #[arg(long, env = "FELIX_CONTROLPLANE_CA")]
    controlplane_ca_file: Option<PathBuf>,
    /// PEM certificate chain to present to the control plane. Read again on
    /// each call.
    #[arg(
        long,
        env = "FELIX_CONTROLPLANE_CLIENT_CERT",
        requires = "controlplane_client_key_file"
    )]
    controlplane_client_cert_file: Option<PathBuf>,
    /// PEM private key for `--controlplane-client-cert-file`.
    #[arg(
        long,
        env = "FELIX_CONTROLPLANE_CLIENT_KEY",
        requires = "controlplane_client_cert_file"
    )]
    controlplane_client_key_file: Option<PathBuf>,
    /// File holding the token for the control plane. Needed by `run`. Read
    /// again on each call.
    #[arg(long, env = "FELIX_CONTROLPLANE_TOKEN_FILE")]
    controlplane_token_file: Option<PathBuf>,
}

impl Connection {
    #[cfg(test)]
    pub(crate) fn brokers(&self) -> &[Seed] {
        &self.brokers
    }

    pub(crate) fn settings(&self) -> Result<Settings> {
        felixd_core::names::validate_namespace(&self.namespace)?;
        Ok(Settings {
            brokers: self.brokers.clone(),
            server_name: self.server_name.clone(),
            tenant: self.tenant.clone(),
            namespace: self.namespace.clone(),
            token: TokenSource::from_file(&self.token_file)?,
            ca_file: self.ca_file.clone(),
            client_cert: client_cert(&self.client_cert_file, &self.client_key_file)?,
            controlplane_url: self.controlplane_url.clone(),
            controlplane_tls: ControlPlaneTls::new(
                self.controlplane_ca_file.as_deref(),
                client_cert(
                    &self.controlplane_client_cert_file,
                    &self.controlplane_client_key_file,
                )?,
            )?,
            controlplane_token: self
                .controlplane_token_file
                .as_ref()
                .map(TokenSource::from_file)
                .transpose()?,
        })
    }
}

impl Connection {
    /// Keeps `--token-file` current from the refresh token in `refresh_file`,
    /// through the control plane and its TLS settings.
    pub(crate) fn refresher(&self, refresh_file: PathBuf) -> Result<Refresher> {
        let tls = ControlPlaneTls::new(
            self.controlplane_ca_file.as_deref(),
            client_cert(
                &self.controlplane_client_cert_file,
                &self.controlplane_client_key_file,
            )?,
        )?;
        Ok(Refresher::new(
            &self.controlplane_url,
            &self.tenant,
            tls,
            &self.token_file,
            refresh_file,
        ))
    }
}

/// Clap requires both or neither, so one alone does not get here.
fn client_cert(cert: &Option<PathBuf>, key: &Option<PathBuf>) -> Result<Option<ClientCert>> {
    match (cert, key) {
        (Some(cert), Some(key)) => Ok(Some(ClientCert::from_files(cert, key)?)),
        _ => Ok(None),
    }
}
