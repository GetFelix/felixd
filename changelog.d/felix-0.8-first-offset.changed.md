- felixd builds on Felix 0.8.0. On a per-shard Raft cluster a new stream's first
  record can land past offset 0, so offsets in `felixd replay --from/--to`,
  `--upgrade-at` and `felixd check` output start wherever Felix put the first record.
