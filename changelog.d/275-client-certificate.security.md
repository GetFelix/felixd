- felixd presents a client certificate to the brokers (`FELIX_CLIENT_CERT_FILE`,
  `FELIX_CLIENT_KEY_FILE`) and to the control plane (`FELIX_CONTROLPLANE_CLIENT_CERT`,
  `FELIX_CONTROLPLANE_CLIENT_KEY`), and trusts an `https` control plane from `FELIX_CONTROLPLANE_CA`
  (#275). The names are `felixctl`'s. With a broker that binds tokens to certificates, a copied node
  token is useless without the machine's key. The files are read again for each new connection, so a
  renewed certificate is used without a restart, and a broker session made with an older certificate
  is not resumed. A renewal caught between its two files keeps the previous pair.
