# threshold

Says when a number goes past a limit and stays there, and when it is back. It reads JSON records and
is on [contract 0.5](../../docs/contract.md#settings).

```
felixd run --id boiler --input wl.boiler.in --view alert \
  --set value=/temp --set above=80 --set for=3m threshold.wasm
```

| Setting | Means | Left out |
|---|---|---|
| `value` | Where the number is, as a JSON pointer such as `/temp` or `/reading/0` | `/value` |
| `key` | Where a record says which thing it is about, such as `/pump`. Each is judged on its own | One thing, `all` |
| `above` | A number over this is past the limit | No upper limit |
| `below` | A number under this is past the limit | No lower limit |
| `for` | How long it stays past before it is an alert: `90s`, `5m`, `2h`, `1d` | `0s`, at once |
| `max-keys` | The most things that may be past their limit at once, up to 10,000 | 1,000 |

At least one of `above` and `below` is needed.

## Outputs

Each is named `alert`, under the thing's key:

```json
{"key":"a","state":"alert","value":83.5,"limit":80.0,"since":"2026-12-25T00:01:00.000Z","at":"2026-12-25T00:04:00.000Z"}
{"key":"a","state":"ok","value":80.0,"limit":null,"since":"2026-12-25T00:01:00.000Z","at":"2026-12-25T00:06:00.000Z"}
```

An alert is said once, and then `ok` once when a number within the limits arrives. `since` is when
the first number past the limit was appended. With `--view alert`, the newest of each key is one
lookup away.

A workload steps only when a record arrives. So an alert with `for` comes with the first record that
is past the limit after that long, and a sensor that falls silent raises none.

A record that is not JSON is rejected with code 1, and one without a usable name or number with code 2. The
workload carries on after either.
A thing newly past its limit when `max-keys` are already is
rejected with code 3.
