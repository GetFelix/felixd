# dedupe

Passes a record on the first time and drops the ones like it for a while, for a sender that may send
the same thing twice. It reads JSON records and is on
[contract 0.5](../../docs/contract.md#settings).

```
felixd run --id orders --input wl.orders.in --set same=/id --set within=1d dedupe.wasm
```

| Setting | Means | Left out |
|---|---|---|
| `same` | Where a record says which one it is, as a JSON pointer such as `/id`. Two records with the same value there are the same | The whole record, byte for byte |
| `within` | How long after a record one like it is dropped, such as `90s`, `5m`, `2h` or `1d` | `1h` |
| `max-keys` | How many records to remember, 1 to 20000 | 10000 |
| `key` | Where a record says which thing it is about, to write it under that key | No key |

A record goes on byte for byte as the output `out`, which is what a next stage reads. The time runs
from the record that went on, by the broker's append times: duplicates do not make it longer.

**When it remembers as many as it may, it forgets the oldest**, so a duplicate of that one goes on. It
drops no record it has not seen. The state that `felixd replay` shows counts these as
`forgotten-early`; when that is not 0, raise `max-keys` or shorten `within`.

A record that is not JSON is rejected with code 1, and one with no name at `same` or `key` with code
2. The workload carries on after either.
