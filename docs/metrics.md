# Metrics

A node serves Prometheus text when it is started with `--metrics-bind`:

```bash
felixd agent --metrics-bind 127.0.0.1:9464 ...    # or FELIXD_METRICS_BIND
curl -s 127.0.0.1:9464/metrics
```

`/live` answers `ok` for a probe. If the address cannot be bound the agent
exits at start. At most 64 connections are served at once, and a client has
5 seconds to send its request and to take the reply. Nothing is served and nothing is counted
unless the flag is given. When it is, the counters are atomics that are read
only when a scrape arrives, and nothing in felixd reads them back, so they
cannot change what a node does. The endpoint is plain HTTP with no
authentication, and it names workloads and streams. Keep it on a network only
Prometheus and operators reach.

Each node reports itself. There is no cluster-wide series: sum or compare
across scrape targets, and use `felixd ps` for the view from the log, which
agrees with every node. The names follow Felix's: the `felixd_` prefix,
`_total` on counters, `_seconds` for time.

```yaml
scrape_configs:
  - job_name: felixd
    static_configs:
      - targets: ['node-1:9464', 'node-2:9464', 'node-3:9464']
```

## Per node

| Metric | Type | Meaning |
|---|---|---|
| `felixd_node_info{node,version}` | gauge | always 1 |
| `felixd_node_draining` | gauge | 1 while the node is marked draining and claims nothing |
| `felixd_workers` | gauge | worker processes the node runs Wasm in, one per owner, module, effects and inputs (#379); 0 with `--workers off` |
| `felixd_worker_restarts_total{reason}` | counter | worker processes lost and replaced, by `reason`: `crash` (it ended), `hang` (a call missed its deadline and it was killed) or `protocol` (an answer broke the protocol) |
| `felixd_worker_bytes_total{direction}` | counter | bytes of frames between the node and its workers, `sent` or `received` |
| `felixd_revocations_followed` | gauge | on the node holding admission's lease only: 1 while it copies the tenant's revocations from Felix, 0 when it could not read the feed or append (#394). At 0 the log says why |
| `felixd_node_degraded` | gauge | 1 while the node can't reach Felix: a call to Felix failed, or a read of its drain mark is still waiting, and no call was answered for two thirds of the lease TTL. The leases it holds are paused by then. Back to 0 at the next answer |
| `felixd_node_degraded_total` | counter | times the node found it couldn't reach Felix |
| `felixd_leases_held` | gauge | workloads the node holds the lease of and runs |
| `felixd_lease_claims_total{result}` | counter | `won`, `contended` (another node's lease was there) or `error` |
| `felixd_lease_handoffs_total{reason}` | counter | leases the node let go of for another to take: `drained`, `lost` when it was not renewed in time or was taken, `degraded` when the workload stayed stuck on an error, `returned` when it went back to a node drained with `--return`, `newer` when one of its streams holds a record of a version or kind this build does not know and a node whose build reads more is up, or `abi` when its next input runs under another determinism ABI than this build's, on either side of a switch its spec records |
| `felixd_holds_total{token}` | counter | leases the node started holding, by the token its writes to the workload's streams use: `lease` for a token minted for the lease (#74), `node` for the node's own |
| `felixd_needs_operator_total{reason}` | counter | workloads the node stopped for an operator, by the reason code `ps` shows, as `module_refused`, `module_missing`, `spec_unrecorded`, `spec_conflict`, `spec_stale`, `restore_fuel`, `input_unreadable`, `input_behind`, `history_trimmed`, `spec_unadmitted`, `restart_intensity`, `snapshot_abi`, `worker_protocol` |
| `felixd_degraded_total{class}` | counter | workloads the node released after they stayed stuck on an error for `--stuck-after-ms`, by the error's class: `transient`, `needs_operator` or `poison`. `poison` counts a step released after a stack overflow, to be tried once more (#98) |
| `felixd_divergences_total` | counter | divergence records the node wrote: replays that differed from the output stream, just before the workload failed as poison |
| `felixd_workload_failures_total` | counter | workloads the node marked failed |
| `felixd_snapshots_total{result}` | counter | `written`, or `skipped` when a snapshot ran out of `snapshot_fuel` |
| `felixd_snapshot_duration_seconds` | histogram | taking and writing a snapshot, all workloads |
| `felixd_resume_duration_seconds` | histogram | from a holder's claim landing on the output stream to the end of its replay: restoring the snapshot and stepping again every input the stream shows an earlier holder stepped, 10 ms to 10 min. A resume with nothing to replay is the claim and the restore |
| `felixd_replayed_steps_total` | counter | steps holders on the node ran again to resume. They count in `felixd_steps_total` too |
| `felixd_token_refreshes_total{result}` | counter | node token refreshes: `ok` or `failed`. Stays 0 without `--refresh-token-file` |
| `felixd_token_expiry_seconds` | gauge | seconds until the node token expires, negative once it has. Only with `--refresh-token-file` and a token that says when it expires |
| `felixd_effects_total{kind,outcome}` | counter | responses the node's executors appended to effect requests (#71), by outcome (`ok`, `error`, `timeout`, `unknown`, `backpressure`, `held`: a request held at the spec's bound, answered without being performed, `fired`: a workload's alarm, #456) and kind: each kind this build serves by name, such as `felixd:time/now@0.1.0`, and every other kind together as `other`. An `unknown` for a request a lost executor started is counted when the executor reads the request again |
| `felixd_effect_duration_seconds{kind}` | histogram | from when the executor began an effect, after its start on the response stream for a kind that writes one, to its response, 1 ms to 2 min: performing it and writing the answer. An `unknown` is not timed. For `felixd:time/alarm@0.1.0` it is how late the alarm fired, from the time it asked for to its firing (#456) |

## Per workload

Labelled `workload`. Counters keep their value after the node stops holding
the workload, and gauges go to 0, so a rate over a handoff shows the old
holder going quiet and the new one starting.

| Metric | Type | Meaning |
|---|---|---|
| `felixd_workload_held` | gauge | 1 while this node holds the lease |
| `felixd_steps_total` | counter | inputs stepped on this node |
| `felixd_step_duration_seconds` | histogram | time in the workload's `step` call, 0.1 ms to 5 s |
| `felixd_output_records_total` | counter | output records this node appended |
| `felixd_output_refused_total{result}` | counter | appends the output stream refused because its tail had moved. `reconciled`: the holder read the stream and found its own earlier write (a lost answer) or a race, and carried on. `fenced`: it found a later holder's records and stopped. A few `reconciled` are normal; any `fenced` means a holder was superseded |
| `felixd_merge_log_appends_total` | counter | entries appended to the merge log of a workload with several inputs |
| `felixd_workload_restarts_total` | counter | times its run was restarted after an error talking to Felix |
| `felixd_workload_snapshot_bytes` | gauge | size of its last snapshot, chunks together |
| `felixd_workload_resume_seconds` | gauge | how long its last resume on this node took, as `felixd_resume_duration_seconds` times it. Absent until it has resumed here |
| `felixd_input_lag_records{input}` | gauge | records on the input past the next one the workload steps |
| `felixd_effect_responses_total` | counter | responses this node's executor appended to the workload's effect requests |
| `felixd_effect_queue_records` | gauge | the executor's queue: records on the workload's output stream past the next one its executor here reads, outputs and requests alike |

Input lag is the input's tail, read every 5 seconds while the node holds the
workload, minus the next offset the workload steps. It is at most 5 seconds
stale and shows nothing until the first read. It counts records on the
stream, claims included when the input is another workload's output, as
`felixd ps` does. It is not shown for a workload the node does not hold, and it is dropped after three failed reads in a row. Reads are spread over 5 to 6 seconds.

The executor's queue is read the same way, from the tail of the workload's
output stream, only for a workload whose spec binds effects. The executor
reads every record of that stream, since a request is one of them, so the
queue is in records rather than requests. It is not shown for the workloads
reported together as `_other`.

## Cardinality

A node keeps series for the workloads it has held or claimed, at most
`--metrics-max-workloads` of them (default 100). Past that, a workload it no
longer holds is dropped to make room, and its counters start over if it
comes back. Each costs about 27 series,
mostly the step histogram, and one more per input, so the default is a few
thousand series per node at most. Past the limit a node reports all further
workloads together as `workload="_other"`, summed, with no input lag or
snapshot size, only while every named workload is held. Raise
the limit if Prometheus can take it, or look at the workloads that matter by
name with `felixd ps`. Nothing else is labelled by a name: the other labels
(`result`, `reason`, `outcome`, `le`) have fixed values, `kind` has one per
kind this build serves and `other`, never a kind a spec names, and `input` is
bounded by the workload's inputs.

## OpenTelemetry

felixd does not push OTLP. An OpenTelemetry Collector scrapes the endpoint
with its Prometheus receiver and exports it from there; the metric names and
labels above are what it sees. Traces are not built (see
[design.md](design.md#operating-a-cluster)).

## Questions the metrics answer

- *Is a workload keeping up?* `felixd_input_lag_records` falling or flat near
  0, and `rate(felixd_steps_total[1m])` against the input rate.
- *Is a step slow?* `histogram_quantile(0.99, rate(felixd_step_duration_seconds_bucket[5m]))`.
- *How long does a takeover take?* `histogram_quantile(0.99, rate(felixd_resume_duration_seconds_bucket[1h]))`,
  then `topk(5, felixd_workload_resume_seconds)` for the workloads behind it. A long resume with
  many `felixd_replayed_steps_total` means snapshots are too far apart; one with few means the
  restore is slow.
- *Is a workload moving between nodes?* `rate(felixd_lease_claims_total{result="won"}[10m])`
  above 0 with no drain, or `felixd_lease_handoffs_total{reason="lost"}`:
  leases are not renewed in time, which is a slow node or broker.
- *Did a stale holder try to write?* `felixd_output_refused_total`.
- *Is something stuck?* `felixd_needs_operator_total` by reason, or
  `felixd_degraded_total` for a workload a node gave up on, then
  `felixd ps` for the workload.
- *Are effects answered, and how fast?*
  `rate(felixd_effects_total[5m])` by `outcome`, where `unknown` means an
  executor was lost after it started a request of a kind not safe to perform again, and
  `histogram_quantile(0.99, rate(felixd_effect_duration_seconds_bucket[5m]))`.
  `felixd_effect_queue_records` growing means the executor falls behind the
  workload.
- *Did a replay differ from the stream?* `felixd_divergences_total`, then
  `felixd ps` for the workload, which shows where.
- *Is a drain finished?* `felixd_node_draining` is 1 and `felixd_leases_held`
  is 0.
- *Can a node reach Felix?* `felixd_node_degraded` is 1 while it can't. Its
  workloads are paused, and `ps`, which reads Felix, can't say so. One node
  at 1 is that node's network; every node at 1 is Felix.
