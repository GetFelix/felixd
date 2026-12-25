# join

Adds to each record what a slower stream last said of the same thing: the product to a sale, the room
to a reading. It reads JSON records and is on [contract 0.6](../../docs/contract.md), since it tells
its two streams apart by name.

```
cat > names.json <<'END'
{"in": {"read": "wl.shop.in"}, "reference": {"read": "wl.products.out"}}
END
felixd run --id sold --names names.json \
  --set key=/sku --set reference-key=/id --set into=product join.wasm
```

| Name | What it is |
|---|---|
| `in` | The stream whose records go on |
| `reference` | The stream that is held, the newest record of each thing |

| Setting | Means | Left out |
|---|---|---|
| `key` | Where a record of `in` says which thing it is about, as a JSON pointer such as `/sku` | Needed |
| `reference-key` | The same in a record of `reference` | As `key` |
| `into` | The field a record gets, which holds the whole reference record. One that is there already is replaced | `reference` |
| `missing` | What becomes of a record when nothing is known of its thing: `pass` with the field `null`, `drop`, or `reject` | `pass` |
| `gone` | Where a reference record says `true` when its thing is gone, such as `/deleted`. It is then forgotten | A thing stays until it is replaced |
| `max-keys` | How many things to hold, 1 to 5000 | 1000 |

The joined record is the output `out`, under its key. It is written anew: without spaces, its fields in
the order of their names, and a number of more digits than a double holds rounded.

**A record gets what was known when it was read.** The holder decides the order in which the two
streams are read and writes it down ([several inputs](../../docs/contract.md#several-inputs)), so a
takeover and a replay join the same pairs. It does not wait: a product that is published after its
first sale, or at the same moment, may come too late for it.

| Code | Rejected |
|---|---|
| 1 | A record that is not JSON |
| 2 | One with no name at its key, or one of `in` that is not an object |
| 3 | A reference record of a new thing when `max-keys` are held |
| 5 | A record when nothing is known of its thing, with `missing=reject` |
| 6 | A reference record over 4 KiB |

The workload carries on after any of them. To add only some fields of a large reference record, put
[`mask`](../mask/README.md) in front of that stream.
