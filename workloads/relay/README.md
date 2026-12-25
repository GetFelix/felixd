# relay

An example of a workload that goes by names (contract 0.6, #454). It never
sees which stream it reads or which service it asks: the spec binds its names,
so the same module runs against a test service and the real one.

It needs a name `service` that it may ask, reads every stream it is given a
name for, and takes no settings.

- A record `ask <path> <body>` becomes a request to `service` with that path,
  or none when the path is `-`, and the record's key as its key.
- A record `ask@<name> <path> <body>` asks another of its names. One that the
  spec does not have fails the workload, as it would any other.
- Any other record is written out under `read`, keyed by the workload's own
  name for the stream it came from.
- An answer is written out under `answer`: the result, or what went wrong.

```sh
cat > names.json <<'JSON'
{
  "in": {"read": "orders"},
  "service": {"ask": {"kind": "felixd:http/fetch@0.1.0",
                      "target": "https://orders.example/v1/",
                      "credential": "orders-key"}}
}
JSON
felixd run --id relay --names names.json relay.wasm
```

It exists for felixd's tests and as the shortest thing to read before writing
one.
