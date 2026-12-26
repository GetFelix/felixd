# mask

Takes fields out of a record, or puts a digest in their place, before others read it. It reads JSON
records and is on [contract 0.5](../../docs/contract.md#settings).

```
felixd run --id visits --input wl.visits.in \
  --set keep=/page,/at --set hash=/user/email --set salt=6f1c0a5be2d94c7788a3 mask.wasm
```

| Setting | Means | Left out |
|---|---|---|
| `keep` | The only fields that go on, besides the hashed ones | All of them |
| `remove` | Fields to take out | None |
| `hash` | Fields to put a digest in place of | None |
| `salt` | At least 16 characters that nobody could guess. Needed with `hash` | None |
| `key` | Where a record says which thing it is about, to write it under that key. It is read from the masked record | No key |

The first three are lists of JSON pointers, separated by commas. `*` in one is every element of a list
or every field of an object: `/people/*/email`. One of the three is needed.

**Prefer `keep`.** A field somebody adds to the records later stays out with `keep`, and goes on with
`remove`.

The digest is the first 128 bits of the HMAC-SHA-256 of the value under the salt, in hex. The same
value always gives the same digest, so records about one person can still be counted and joined.
**That is not anonymous.** Whoever can read the workload's settings has the salt, and can test a guess
at a value. So can whoever reads the input, which holds the records as they came: give others the
output `out` and not the input.

A masked record is written anew: without spaces, its fields in the order of their names, and a number
of more digits than a double holds rounded. One that is not JSON is rejected with code 1, and one with
nothing to keep or no name at `key` with code 2. The workload carries on after either.
