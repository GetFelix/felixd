# changes

Passes a record on when what it says of its thing has changed, and drops it when it says the same
again. It reads JSON records and is on [contract 0.5](../../docs/contract.md#settings).

```
felixd run --id doors --input wl.doors.in --set key=/door --set value=/state changes.wasm
```

| Setting | Means | Left out |
|---|---|---|
| `key` | Where a record says which thing it is about, as a JSON pointer such as `/door` | Every record is about one thing |
| `value` | The part that decides, such as `/state` | The whole record |
| `by` | How far a number must have moved since the last record that went on, such as `0.5` | Any difference counts |
| `max-keys` | How many things to follow, 1 to 10000 | 1000 |

A record goes on byte for byte as the output `out`, under its key when there is one. The first one of
each key always does. Values are compared as JSON, so spaces and the order of fields make no
difference. With `by`, small moves add up: 20.0, 20.3, 20.6 at `by=0.5` passes the first and the last.

A record that is not JSON is rejected with code 1, one without a usable name or value with code 2, and
one with a new key when `max-keys` are held with code 3. The workload carries on after any of them.
