- On Felix 0.8, an agent no longer stops a workload after trimming its output or
  snapshot stream. Past a shard's offset-rule marker a Felix trim record takes no
  offset, so the next record lands where the trim did; the agent assumed one past
  it, failed the workload with "ends at N, before the N+1 already written" after an
  output trim, and retried a snapshot write forever after a snapshot trim. The agent
  now expects the next record at the trim's offset, and on a shard before the marker
  the refused write finds no record there and moves on.
