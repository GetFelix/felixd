# route

Sends each record to an output named for the value of one field, and drops the rest. It reads JSON
records and is on [contract 0.5](../../docs/contract.md#settings).

```
felixd run --id logs --input wl.logs.in \
  --set field=/level --set routes=error=errors,warn=warnings route.wasm
```

| Setting | Means | Left out |
|---|---|---|
| `field` | Where the deciding value is, as a JSON pointer such as `/level` | Needed |
| `routes` | `value=output` pairs, separated by commas. An output's name is 1 to 64 of a-z, 0-9 and `-` | None |
| `other` | The output for every record no route takes, one without the field included | They are dropped |
| `key` | Where a record says which thing it is about, to write it under that key | No key |

A record goes on byte for byte. The value may be text, a number or a boolean, written in `routes` as
JSON writes it without quotes. A workload that reads this one gets the output named `out` only, so
route to `out` what the next stage should read.

A record that is not JSON is rejected with code 1, and one that is routed and has no name at `key` with
code 2. The workload carries on after either.
