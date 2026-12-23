- With `--workers on`, two workloads share a worker process only when they have the same
  owner, or are the same workload when they have none, and the same module, effect kinds,
  credential names and inputs. The worker holds no broker token, key or connection to Felix,
  so a module that escapes Wasm finds none of the node's credentials in its process. It still
  runs as the agent's user, with what that user can reach, until the sandbox in a later step.
  `felixd_workers` reports how many worker processes a node runs (#379).
