- `felixd agent --workers on` runs Wasm in a worker process, `felixd worker`, started
  from the agent's own binary with an empty environment, that holds no token, key or
  connection to Felix. The agent checks every answer it sends back. Not sandboxed yet;
  the default stays `off` (#379).
