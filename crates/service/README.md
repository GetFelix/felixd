# felixd-service

The server side of an executor service: a process that performs one effect
kind, or a few, for the felixd agent on its node, under its own user and
with only that kind's credentials (GetFelix/felixd#382, NineLives decisions
0013 and 0015).

The agent reaches the service over a Unix socket. The service answers only
connections from the agent's user, refuses a call past its deadline without
starting it, and hands the rest to a [`Target`] that keeps the highest epoch
per fence domain and checks it in one step with the action.

A holder that lost a call asks the service to settle it once the call's
deadline has passed. A `Target` that keeps the keys it started, with their
outcomes, for at least the agent's limit (`--executor-service-limit-ms`)
answers `Settled::NeverStarted` for a key it never started, and the request
is answered `timeout`, or `Settled::Finished` with what came of it. By
default `Target::settle` cannot tell, and the request is answered `unknown`.
The lost holder may have called another node's service, so a target says
`NeverStarted` only from keys that every node's service shares, and refuses
from then on any call with the key that was due by the same deadline. A later
one is the workload asking again and may start.

Keep the epochs with what is acted on, not in the service. Every node runs
its own service, and a new holder fences the one on its own node, so a
holder that was frozen elsewhere is refused only if both services share the
epochs.

```rust,ignore
use felixd_service::{serve, Target};

let listener = tokio::net::UnixListener::bind("/run/felixd/bmc.sock")?;
serve(listener, agent_uid, std::sync::Arc::new(MyBmc::open()?)).await?;
```

The calls and replies are `felixd_core::service`.
