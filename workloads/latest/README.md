# latest

Keeps the newest record of each key where one lookup finds it. It reads JSON records and is on
[contract 0.5](../../docs/contract.md#settings).

```
felixd run --id doors --input wl.doors.in --view latest --set key=/id latest.wasm
```

| Setting | Means | Left out |
|---|---|---|
| `key` | Where a record says which thing it is about, as a JSON pointer such as `/id` | Needed |
| `value` | The part of the record to keep, such as `/state` | The whole record, byte for byte |

Each record becomes an output named `latest` under its key. With `--view latest` the holder keeps the
newest of each key in the cache `views`, at `doors/latest/<key>`
([records.md](../../docs/records.md)). The workload itself keeps no state.

A record that is not JSON is rejected with code 1, and one without a usable name, or with nothing at `value`, with code 2. The
workload carries on after either.
