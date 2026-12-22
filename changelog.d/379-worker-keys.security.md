- With `--workers on`, two workloads share a worker process only when they have the same
  owner, or are the same workload when they have none, and the same module, effect kinds,
  credential names and inputs. A module that escapes its sandbox reaches only copies of
  itself. `felixd_workers` reports how many worker processes a node runs (#379).
