- felixd builds on the Felix 0.8.0-preview.4 release (`felix-client` and `felix-wire`
  from crates.io), and the compose stacks default to the 0.8.0-preview.4 broker,
  control plane and felixctl images. A 0.8 client and a 0.7 broker refuse each other,
  and preview.4 changed the 0.8 event frame, so run felixd with 0.8.0-preview.4 brokers.
