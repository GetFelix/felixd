- felixd builds on the Felix 0.8.0-preview.3 release (`felix-client` and `felix-wire`
  from crates.io) instead of a commit on Felix main, and the compose stacks default to
  the 0.8.0-preview.3 broker, control plane and felixctl images. A 0.8 client and a
  0.7 broker refuse each other, so run felixd with 0.8 brokers.
