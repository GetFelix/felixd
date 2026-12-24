# felixd-driver

The pieces a driver process takes from felixd: a driver carries out what the
log asks for on one host, such as running a VM, and is not a Wasm workload
([docs/driver-workloads.md](../../docs/driver-workloads.md)). It links this
crate with its own Felix client. So far: claims, a lease per resource or per
host fenced by an epoch; the action log, where a driver records what it
meant to do and what came of it; observed state, each resource's entry in
`observed` and an event on its host's stream for each change; desired
state, each resource's entry in `desired` followed by version; and the
reconcile loop around a plugin's step function, one resource at a time.

A plugin's tests can build a claim with `Claim::for_tests` by turning on the
`test-util` feature in its `[dev-dependencies]` only.
