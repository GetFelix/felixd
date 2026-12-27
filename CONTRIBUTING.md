# Contributing

[docs/design.md](docs/design.md) describes what is being built and why. Questions, ideas and design debate go in [Discussions](https://github.com/GetFelix/felixd/discussions). Issues are for work with a clear "done when".

## Code

- Write the simplest thing that meets the milestone. Don't add abstractions it doesn't need yet.
- Felix is the only backend. A feature that needs a database, a queue or a coordinator process of ours is out of scope.
- Write the rules once. Record formats, key and stream names, lease rules and the resume fold live in `core/`, which does no I/O.
- Correctness never rests on the lease alone. Output is fenced with `publish_if`; a test that freezes a node must still pass.
- Workloads stay deterministic. The host gives a workload nothing outside its input records. Every example workload is checked with `felixd replay --diff` in CI.
- Rust only. Format with `cargo fmt`, lint with `cargo clippy -D warnings`, and pin dependency versions.

## Build and test

```
cargo fmt --all --check
cargo clippy --workspace --all-targets --all-features -- -D warnings
cargo test --workspace --lib --bins        # unit
cargo test --workspace --test '*'          # integration
```

CI runs the same three as the jobs `lint`, `unit` and `integration`. The integration tests run in
shares side by side (`scripts/integration-shard.sh`), once as they are in three and once with Wasm in
worker processes in four, and `integration` passes when all seven do. They include the three-node failover test for 30 s;
the `Soak` workflow runs it nightly for 10 minutes. The restart test in `integration` needs a Felix
broker; the README says how to start one. Without `FELIX_BROKERS` set those tests skip, and CI sets
`FELIXD_REQUIRE_FELIX` so a missing broker fails instead. The restart tests crash the agent at chosen
points with `FELIXD_FAULTS`, described in `crates/agent/src/faults.rs`. Only the tests' build of the
binary reads it: the `faults` feature is turned on by a dev-dependency, and `scripts/check-no-faults.sh`
(run in `unit`) fails if a normal build still carries it.

The `cluster` job runs `tests/cluster.rs` against three brokers with three-replica `Quorum` streams, and
kills the broker that leads a workload's output stream. To run it locally:

```
docker compose -f tests/felix/cluster.yaml up -d --wait broker-1 broker-2 broker-3
docker compose -f tests/felix/cluster.yaml run --rm felix-fleet
tests/felix/credentials.sh /tmp/felix cluster
export FELIX_BROKERS=127.0.0.1:5100,127.0.0.1:5200,127.0.0.1:5300 \
  FELIX_OPERATOR_TOKEN_FILE=/tmp/felix/operator.jwt FELIXD_CLUSTER=$PWD/tests/felix/cluster.yaml
cargo test -p felixd --test cluster --test fence
```

plus the other `FELIX_*` variables the README lists. With Podman, set `COMPOSE` and `FELIXD_COMPOSE` to
`podman compose`. The test leaves the killed broker running again at the end.

The `fuzz` job runs `fuzz/`, the reader the agent runs over a worker process's frames, under libFuzzer
for two minutes. It is a crate of its own with a pinned nightly toolchain, since cargo-fuzz needs one. To
run it locally, for as long as you like:

```
cargo install cargo-fuzz --version =0.13.2 --locked
cd fuzz && mkdir -p corpus && cargo fuzz run worker_frames corpus seeds/worker_frames -- -max_total_time=600 -max_len=9437184
```

`seeds/worker_frames` holds a frame of every call and answer. After the frames change, write them again
with `FELIXD_FUZZ_SEEDS=$PWD/fuzz/seeds/worker_frames cargo test -p felixd-core --lib write_fuzz_seeds -- --ignored`.

## Running the scale test

The `Scale` workflow measures how many workloads one Felix cluster carries. It starts three Felix brokers and three
felixd agents on the runner, creates N counter workloads, and reports how long that took, how much memory the
brokers use, and how long recovery takes when an agent and then a broker is killed. It runs by hand, and every
night at 1000 workloads (below).

```
gh workflow run scale.yml -R GetFelix/felixd -f counts=1000,10000
```

Or use "Run workflow" on the Scale page of the Actions tab. `counts` lists the sizes to measure, smallest
first, each on a fresh cluster. `build_secs` bounds creating and starting the workloads, `failover_secs` bounds the first output and
each failover, and the job gives up after `timeout_minutes`. A count can carry a lease TTL in seconds, as
`1000:30`. The default counts are `100,500,1000,10000`. A run took up to about 90 minutes on 0.6.2 and
0.7.0-preview.2; the limits allow 4 hours at most for the default counts. If the smallest count never gets all
workloads running, the run stops there (a broken cluster or harness).

`election` is `off` by default. Set it to `on` to run the brokers with `FELIX_INTERNAL_ELECTION=true`, so replicas
elect a new leader themselves when the control plane cannot. Before any workload starts, `felix-fleet` then also
finalizes `stream_incarnations`, `cache_incarnations`, `joint_fence` and `replica_election`, in that order, and the run
stops if the control plane refuses one. It needs a Felix image that has replica election, such as a nightly after
GetFelix/felix#1823; compare its failover columns with a run that has `election` off.

`cp_down` (needs `election` on) replaces the broker kill with one made while the control plane is down. After the agent failover it pauses
the control plane (paused, not stopped, because its catalog is in memory), waits 30 s for the brokers to notice,
and kills the broker leading the most shards. The summary then has: **CP-down failover** (time until every
workload answers), **CP-down leaders moved** (time until brokers had stood for election on every shard the dead
broker led, read from their logs because the control plane cannot be asked), **CP-down restart** (the broker
started again, control plane still paused) and **CP back** (the control plane resumed). The JSON has
`cp_down_failover`, `cp_down_after_restart` and `cp_back`; `cp_back.elections_after` counts elections after the
resume, which would be churn, and `cp_back.led` is the control plane's view of who leads. A column reads `no`
when the phase did not finish within `failover_secs`. Runs without `cp_down` are unchanged.

When the run ends, its summary page shows one row per count, and the `scale-results` artifact holds
`scale-<N>-ttl<T>.json` (for example `scale-1000-ttl10.json`) with every figure (including the lease census while
the workloads started, and memory at each phase), plus the end of each container's log. The columns:

- **Streams**: shards created for the namespace (two per workload, plus the shared ones).
- **Create**: time for N `felixd run` calls, 16 at a time.
- **All running**: time from the first call until every workload's lease is held by an agent.
- **First output**: time for every workload to answer one input.
- **Agent failover**: time from killing the agent holding the most workloads until every workload has answered
  an input published right after the kill.
- **Broker failover**: the same, killing a broker. The brokers lead equal numbers of shards, and ties go to the
  highest name. **Leaders moved** is when the control plane had no shard left on it.
- **Broker memory** and **Control plane memory**: the largest broker and the control plane in the running
  phase. [docs/design.md](docs/design.md#scale) reports peaks over all phases instead, so its figures are
  higher.

A cell reads `no` when the figure was not measured or did not happen, such as a failover after the count never
settled. A green job does not mean every count settled: a phase that fails or times out is recorded as a note in
`scale-<N>-ttl<T>.json` and shown as `no`, so the next count still runs. "All running" can be a few seconds off at
1000 workloads, because it comes from polling a lease census that is slow to read at that size.

`Scale nightly` (`scale-nightly.yml`) runs this workflow every night at 14:07 UTC with `counts=1000`,
`build_secs=1500` and `felix_image_tag=nightly`, so the brokers and control plane are the ones built from Felix
main while felixd keeps the felix-client in `.felix-version`. A run whose 1000 workloads never all start fails. A
failed or timed-out scheduled run opens or comments on an issue labelled `felix-nightly-scale`, and the next green
one closes it; dispatched runs report nothing. Green only means all 1000 started: check the failover columns in the
summary too. `felix_image_tag` is also a dispatch input of `Scale`, to measure any Felix image tag by hand.

The measurements and what they showed are in [docs/design.md](docs/design.md#scale). The harness is
`crates/felixd/tests/scale.rs`; it skips unless `FELIXD_SCALE_COUNT` is set, so `cargo test` does not run it.

## Comments and docs

- Only comment where the code is unclear, such as a constraint the code can't show.
- Write docs in plain sentences, and update them, including the README's status table, in the same pull request as the behaviour they describe.

## Pull requests

- CI must pass before merge. Merges are squash only.
- Record anything a user or an operator would notice as a fragment in `changelog.d/`
  (`<name>.<section>.md`, see [changelog.d/README.md](changelog.d/README.md)). Never edit
  `CHANGELOG.md` directly: fragments are merged into it at release time, so pull requests
  don't conflict on the changelog.
- No AI attribution in commits or pull request descriptions.
- List design calls under "Review notes", and Felix gaps you hit under "Felix gaps found", with the issue each one is filed as.
