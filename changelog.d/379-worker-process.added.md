- `felixd agent --workers on` runs Wasm in a worker process, `felixd worker`, started
  from the agent's own binary with an empty environment, that holds no token, key or
  connection to Felix. The agent checks every answer it sends back. Not sandboxed yet,
  and one worker serves every workload on the node; the default stays `off` (#379).
