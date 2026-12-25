# summary

The count, mean, least and most of a number, for each key and stretch of time. It reads JSON records
and is on [contract 0.5](../../docs/contract.md#settings).

```
felixd run --id rooms --input wl.rooms.in --view summary \
  --set value=/temp --set key=/room --set every=5m summary.wasm
```

| Setting | Means | Left out |
|---|---|---|
| `value` | Where the number is, as a JSON pointer | `/value` |
| `key` | Where a record says which thing it is about, such as `/room` | One thing, `all` |
| `every` | The length of a stretch: `10s`, `5m`, `1h`, `1d` | `1m` |
| `max-keys` | The most things counted in one stretch, up to 2,500 | 1,000 |

## Outputs

Each is named `summary`, under the thing's key:

```json
{"key":"hall","from":"2026-12-25T00:00:00.000Z","to":"2026-12-25T00:00:10.000Z","count":2,"mean":2.5,"min":1.0,"max":4.0}
```

A stretch starts at a multiple of `every` since 1970 and goes by when the broker appended each
record. The first record after its end closes it, for every key at once, so nothing is written for the
last stretch until another record arrives. A stretch with no records is not written. After a change of
`every`, the open one still closes when it was going to.

A record that is not JSON is rejected with code 1, and one without a usable name or number with code 2. The
workload carries on after either.
A new thing when `max-keys` are counted already is rejected
with code 3 until the next stretch.

2,500 keys of the longest names close within the default `--fuel`.
