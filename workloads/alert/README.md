# alert

Posts each record it reads to a webhook as JSON, through `felixd-http`
(`felixd:http/fetch@0.1.0`, #455), and writes down what came of it. It goes
by names (contract 0.6, #454): `hook` is the webhook, which the spec binds with
the webhook's address and the credential the post carries, and every other
name it is given is a stream it reads, such as the alerts of `threshold`.

- A record becomes a `POST` of `{"text": "<the record>"}`, with the input's
  offset in its idempotency key, so a post asked again after `unknown` is the
  same post to the webhook.
- A 2xx answer is written under `sent` with the status, any other answer or
  failure under `failed` with what happened, and `unknown`, which says the
  webhook may have taken it, under `unknown`.
- A post that failed is not tried again: the alert is then on this workload's
  output only.
- The setting `field` names the JSON field the text goes in, `text` unless
  set (Slack and Mattermost read `text`).

```sh
cat > names.json <<'JSON'
{
  "in": {"read": "wl.cpu-alarm.out"},
  "hook": {"ask": {"kind": "felixd:http/fetch@0.1.0",
                   "target": "https://hooks.slack.com/services/T000/B000/XXXX",
                   "credential": "slack-hook"}}
}
JSON
felixd run --id cpu-alert --names names.json alert.wasm
```

The node that holds it runs `felixd-http` with `slack-hook` among its
credentials, for that target: see `docs/operating.md`, "Web calls". A webhook
whose secret is in its address, as Slack's is, has that address in the spec
and on the log; one that takes a header keeps the secret in `felixd-http`'s
credential file only.
