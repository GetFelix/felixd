# Example workloads

The examples and test fixtures that run on felixd. `counter` and `window`, below, implement
workload contract 0.2, the `workload` world in [`../wit/0.2/workload.wit`](../wit/0.2/workload.wit),
described in [`../docs/contract.md`](../docs/contract.md). Both write every output under the name
`out` with no key, and snapshot their state as one chunk. `scheduler` is on 0.2 too. They stay on 0.2
on purpose: felixd runs both contract versions, and these never need the publisher. `admission` and
the `faulty` fixture are built against 0.3 ([`../wit/0.3/workload.wit`](../wit/0.3/workload.wit)),
which adds the publisher of each input record. The eight below that take settings
are on 0.5 ([`../wit/0.5/workload.wit`](../wit/0.5/workload.wit)), and `relay`, `join` and
`alert` are on 0.6 ([`../wit/0.6/workload.wit`](../wit/0.6/workload.wit)), which has them go by names.

| Workload | What it does |
|---|---|
| `counter` | Counts its input records. Each step outputs the new total as eight big-endian bytes. |
| `window` | Groups `(timestamp_ms, value)` records into ten second windows. The record that opens a later window closes the open one and outputs its count, sum, min and max as JSON. Every other step outputs nothing. A record that is not 16 bytes is rejected with code 1. |

Eight take their settings from the spec (`felixd run --set name=value`) and read JSON records, so each
serves many workloads as it is. They share `stream-kit`, which reads settings, finds a field in a
record and keeps state by key. They are tested in `crates/runtime/tests/library_streams.rs`, and
`threshold` on a broker in `crates/felixd/tests/settings.rs`.
[Releases](https://github.com/GetFelix/felixd/releases) carry them as `<name>.wasm`, ready for
`felixd run`; a module is named by its sha256, listed in the release's `SHA256SUMS`.

| Workload | What it does |
|---|---|
| [`threshold`](threshold/README.md) | Says when a number goes past a limit and stays there, and when it is back. |
| [`summary`](summary/README.md) | The count, mean, least and most of a number for each key and stretch of time. |
| [`latest`](latest/README.md) | Keeps the newest record of each key where one lookup finds it. |
| [`route`](route/README.md) | Sends each record to an output named for the value of one field, and drops the rest. |
| [`dedupe`](dedupe/README.md) | Passes a record on once and drops the ones like it for a while. |
| [`changes`](changes/README.md) | Passes a record on when what it says of its thing has changed. |
| [`mask`](mask/README.md) | Takes fields out of a record, or puts a digest in their place, before others read it. |
| [`validate`](validate/README.md) | Passes on the records of the shape it is given, and rejects the rest with the reason. |

[`relay`](relay/README.md) passes records on to a service and writes down what it answers, going by
its own names for both, which the spec binds (`felixd run --names`). It is tested in
`crates/runtime/tests/names.rs` and on a broker in `crates/felixd/tests/names.rs`.

[`join`](join/README.md) is a ninth, on 0.6 because it reads two streams and goes by their names: it adds
to each record what a slower stream last said of the same thing. It is tested in
`crates/runtime/tests/join.rs`.

[`alert`](alert/README.md) posts each record it reads to a webhook through `felixd-http` (#455),
and writes down what came of each post. It is tested on a broker in `crates/felixd/tests/alert.rs`.

`accounts` is written with [`felixd-sdk`](../crates/sdk) (#458), on 0.5: an account per key, each
with its own balance, that takes deposits and withdrawals one call at a time and waits for the
executor's time on each. It is the SDK's
example, tested in the SDK's harness and on a broker in `crates/felixd/tests/sdk.rs`, where
`felixd call` calls it too (`--answers-keep-s`, #457).

`scheduler` is the placement scheduler, which felixd runs as an ordinary workload. It reads spec
records and node facts and writes assignments; see [scheduler/README.md](scheduler/README.md).

`admission` decides requests on `sys.intake`, one decision each, accepting the spec or rejecting it
with a reason code; see [admission/README.md](admission/README.md). `admission-strict` is the same
component under a stricter policy, which the tests replay against admission's recorded requests,
and `admission-requesters` lets only two named principals ask.

`counter` declares its snapshot layout in a `felixd.snapshot` custom section, and has cargo features
that build the variants the upgrade-check tests replay against it: an identical module that
reads the old layout, a changed one, one that declares a layout it cannot restore, and one that
declares an unrelated layout. See [counter/README.md](counter/README.md).

They are a separate cargo workspace because they build for `wasm32-unknown-unknown`. The tests in
`felixd-runtime` build them on demand with `felixd-testkit` and run them in wasmtime:

```
cargo test -p felixd-runtime --test example_workloads
```

`faulty` is a test fixture, not an example. Its input picks what it does: loop, trap, allocate too
much, output a record too large to write, trap in `snapshot`, reject the input, return `poison`,
return an effect request, output under a given name and key, output its input's metadata, keep its
state in many snapshot chunks and change one of them, or return a chunk over the 4 MiB limit. The
list is at the top of `faulty/src/lib.rs`. Anything else it echoes under `out`.

`numeric` is a test fixture on 0.2 for the cross instruction set replay (#62): it trains a tiny model
in floating point and outputs the raw bits of its results, NaNs included. See
[numeric/README.md](numeric/README.md).

`felixd-testkit` also has a small component of the old contract, 0.1, which the host must refuse.
