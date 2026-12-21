- A proposal for running Wasm workloads in worker processes that hold no credentials (#379):
  one sandboxed worker per owner and admitted grant set on a node, talking to the agent over one Unix socket, while
  the agent keeps every token, lease and the executor
  ([docs/proposals/379-credential-free-workers.md](docs/proposals/379-credential-free-workers.md)).
