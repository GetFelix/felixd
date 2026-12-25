# validate

Passes on the records that look as they should, and rejects the rest with the reason. It reads JSON
records and is on [contract 0.5](../../docs/contract.md#settings).

```
felixd run --id orders --input wl.orders.in --set schema="$(cat order.json)" validate.wasm
```

| Setting | Means | Left out |
|---|---|---|
| `schema` | What a record looks like, as [JSON Schema](https://json-schema.org), up to 4 KiB | Needed |
| `key` | Where a record says which thing it is about, to write it under that key | No key |

```json
{
  "type": "object",
  "required": ["id", "lines"],
  "properties": {
    "id": {"type": "string", "maxLength": 36},
    "lines": {"type": "array", "minItems": 1, "items": {"required": ["sku"]}}
  }
}
```

It checks `type`, `enum`, `const`, `minimum`, `maximum`, `exclusiveMinimum`, `exclusiveMaximum`,
`minLength`, `maxLength`, `minItems`, `maxItems`, `minProperties`, `maxProperties`, `required`,
`properties`, `additionalProperties` and `items`, as JSON Schema 2020-12 defines them. Keywords that
only describe, such as `title`, are passed over. **Any other keyword, `pattern` and `$ref` among
them, is refused when the workload starts**, so a schema never checks less than it says.

A record that fits goes on byte for byte as the output `out`. One that does not is rejected with code
4 and the first difference, such as `/lines/0 has no "sku"`: the place and what was wanted, never the
value. One that is not JSON is rejected with code 1, and one with no name at `key` with code 2. The
workload carries on after any of them.
