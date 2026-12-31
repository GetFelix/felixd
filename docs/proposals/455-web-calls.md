# Proposal: calling the web (#455)

Status: accepted, 2026-12-25; steps 1 to 4 built (see "As built" at the end). It
needs names in a spec ([#454](454-names-in-a-spec.md)): a workload may call only
what a name in its spec is bound to.

## The problem

A workload can't call anything outside the cluster. The contract names
`felixd:http/fetch@0.1.0` as its example of an effect kind and nothing
performs it. Alerts, webhooks, model calls and most library workloads wait
for it.

It is also the first kind that can carry data out of the cluster, and the
first whose target knows nothing of leases, epochs or tenants. So most of
this is about what it refuses.

## Proposal

1. **A service, not the agent.** `felixd-http`, a new binary built on
   `felixd-service`, runs on a node under its own user and serves the kinds
   below on a Unix socket (`--executor-service`, #382). It holds the
   credentials. The agent never opens a connection to the outside.

2. **Two kinds.**

   | Kind | Methods | If the service or the holder is lost |
   |---|---|---|
   | `felixd:http/get@0.1.0` | `GET`, `HEAD` | performed again by the next holder, as `felixd:time/now` is |
   | `felixd:http/fetch@0.1.0` | `POST`, `PUT`, `PATCH`, `DELETE` | answered `unknown`, since the server may have acted |

   With two kinds the executor needs only the kind to know what it may
   repeat, and a spec that binds `get` says that a workload reads from a host
   and never writes to it.

3. **The request.** The name's target is a URL prefix such as
   `https://models.example/v1/`, and the request's path is what follows it.
   The body is a head and the bytes to send: a 4-byte length, that many bytes
   of JSON, then the rest as they are.

   ```json
   {"method": "POST", "query": "stream=false",
    "headers": [["content-type", "application/json"]],
    "want": ["x-request-id"], "within_ms": 20000, "max_bytes": 1048576}
   ```

   A guest can't set `host`, `content-length`, `connection` and the other
   hop-by-hop headers, `cookie`, `proxy-*`, `idempotency-key`, or the header
   the name's credential goes in. A request that tries is answered `error`.

4. **The answer.** `ok` for any status, since the exchange happened: a head
   `{"status": 200, "headers": [...]}` in the same form, then the body. The
   headers are `content-type`, `content-encoding`, `etag`, `last-modified`,
   `location` and `retry-after`, plus those the request wants. `set-cookie` is
   never among them. An answer is a record that stays on the log, so a header
   nobody asked for doesn't go there.

5. **Failures.** The outcome says whether something may have happened.

   | What happened | `get` | `fetch` |
   |---|---|---|
   | Refused by the service, or no connection was made | `error`, with a code | `error`, with a code |
   | Not started by the deadline | `timeout` | `timeout` |
   | Connection lost or time up after the request was sent | `error` `incomplete` | `unknown` |
   | Answer larger than `max_bytes` | `error` `too_large` | `error` `too_large`, whose detail has the status |

   Codes: 16 `not_allowed` (target, method or header), 17 `credential`, 18
   `address`, 19 `connect`, 20 `tls`, 21 `incomplete`, 22 `too_large`, 23
   `credential_in_answer`. 1 to 15 stay the executor's.

6. **What a workload asks for again.** The service sends
   `Idempotency-Key`: the SHA-256, in hex, of the tenant and the call's key.
   The key itself holds the namespace and the workload's id, which a stranger
   has no business knowing. A workload that wants `unknown` to be safe names
   its own request key, asks again, and relies on the server honouring the
   header. The service can't make a server do that, and says so in its docs.

   The kinds are not fenced. A holder that was frozen can't start a request
   after it lost its lease, since the start is a fenced write to Felix. One it
   had already started can reach the service up to its deadline.

7. **Credentials.** One entry per credential in the service's configuration:

   ```toml
   [credential.model-key]
   file    = "/run/credentials/felixd-http/model-key"
   header  = "authorization"
   prefix  = "Bearer "
   targets = ["https://models.example/v1/"]
   tenants = ["default"]
   ```

   A credential is sent to its `targets` and for its `tenants`, whatever the
   spec says. This is the check that stops a person who may bind the name of a
   credential from sending it to a host of their own. Files are read when a
   call needs them, so a rotated secret needs no restart.

   A request that names no credential goes out without one, and a target that
   needs one answers 401 like anywhere else.

8. **A secret doesn't come back.** Some servers echo what they were sent. If
   an answer holds the credential's bytes, in a header or in the body, the
   answer is `error` `credential_in_answer` and nothing of it is recorded.
   Masking the bytes would record an answer the server never gave. An answer
   that holds the secret in another encoding isn't caught.

9. **Addresses.** The service resolves the host itself, checks every address
   it gets, and connects to the one it checked, so a name can't change between
   the check and the call. It refuses loopback, link-local (the cloud metadata
   address among them), private, unique-local, multicast and unspecified
   ranges, and IPv4 addresses written as IPv6. It ignores proxy variables.

   A home or an office has servers on private addresses that a workload
   should be able to call. `private = ["https://nas.home.example/"]` in the
   configuration allows private and unique-local addresses for those targets.
   Loopback, link-local and the addresses the cluster itself uses
   (`cluster = [...]`) stay refused.

   Redirects are not followed. A 3xx is an answer with its `location`, and a
   workload that wants to follow it needs a name that covers the place.

10. **TLS.** `https` is required unless `plain = [...]` lists the target, and
    a credential is never sent in the clear. Roots are the system's, plus
    `ca_file` for a private one. No switch turns verification off.

11. **Bounds.** The service's configuration has the ceilings: 60 s for a call,
    8 MiB for a request, 4 MiB for an answer, 32 calls at a time and 8 to one
    target. A request may ask for less. Compressed answers are passed on as
    they came, so nothing expands in the service.

12. **What it logs.** Host, method, status, sizes and time. No path, query,
    header or body, since each can hold something private. They are on the
    workload's streams, for whoever may read those.

## Larger answers

An answer over the ceiling is refused in the first version. When the chunk
store (#77) takes other writers, an answer can go there and the record can
hold its hash. That changes nothing above, since the kind's version is in its
name.

## Alternatives

- **One kind, with the method deciding what may be repeated.** The executor
  would have to read each kind's body.
- **Bounds and the credential's header in the spec's binding.** The issue had
  them there. The header belongs to the secret, the ceilings belong to the
  machine, and a request can lower them, so the binding needs neither.
- **A proxy outside felixd.** It could hold the rules, and it would not know
  the workload, the request's key or whether it had started.
- **Following redirects within the same host.** Safe enough, and it hides from
  the log that it happened.

## Not in this proposal

- Web requests coming in: a gateway turns those into requests to a workload
  (#457).
- Streaming an answer, WebSockets, gRPC.
- A cache.

## Order of work

After names in a spec:

1. `felixd-http` with both kinds, addresses, bounds and failures, against a
   test server in the tests. `ureq` and `rustls`, which the workspace has,
   are enough: `ureq` takes a resolver of our own.
2. Credentials, their targets, and the check on what comes back.
3. `felixd:http/get` among the kinds the executor may perform again.
4. An example that posts an alert, and the page in the docs.

Tests that say it is done: a call with a credential leaves its bytes in no
record, log line or metric; a call to a host no name covers never reaches the
service; one to the metadata address is refused when the spec allows it; the
holder is killed between a `fetch` and its answer, and the server saw one
request; `felixd replay` runs with the network off.

## As built

Steps 1 to 4, in the `felixd-http` crate and the `alert` example, with the formats and codes in
`felixd_core::web`. Where it differs from the text above:

- **The configuration is JSON**, as felixd's other files are, and the
  workspace has no TOML reader. Fields as in point 7, under `credential`.
- **HTTP is spoken by the service**, over `httparse` and `rustls`, not `ureq`:
  `ureq` expands gzip answers whenever the workspace builds it with gzip, which
  point 11 rules out, and connecting to a checked address is simpler without it.
  A connection carries one call and is closed.
- **More is refused**: a guest can't set `authorization`, `expect`, `te`,
  `trailer`, `upgrade`, `forwarded` or `via` either, since a secret in a
  request is on the log and a credential is the way to send one. A `get` with a
  body is refused. A host with one refused address is refused, even if another
  is allowed. Reserved ranges (carrier NAT, documentation, benchmarks,
  `240.0.0.0/4`, broadcast), NAT64, 6to4 and Teredo are refused with the
  ranges listed in point 9, and the IPv6 metadata address `fd00:ec2::254`
  stays refused when `private` lists its target.
- **Code 24, `malformed`**: a body that is not a head and bytes.
- **A lost `get`**: when the connection to the service is lost after the call
  was sent, the executor starts again rather than answer `unknown`, so the call
  is performed again, as after a lost holder.
- **Waiting for a place**: a call over `calls` or `per_target` waits until its
  start deadline and is then answered `timeout`. A resolve that runs out of
  time keeps its place until its thread ends.
- **Targets are checked as names are**: a credential's `targets`, `private`
  and `plain` cover a target by `guest_names::within`, so a dot segment, in
  any encoding, never takes a credential out of its targets.
- **The service answers before the agent stops waiting**: a call ends 5 s
  before its start deadline plus `FINISH` (`felixd_core::service`, one number
  for both), and a `get` lost with its service three times in a row is
  answered `error` 21 rather than asked again for ever.
- **Answers that can't be trusted whole are lost**: a body read to the close
  over TLS without close_notify, a chunk size that isn't hex digits or
  overflows, two content-lengths that differ. `answer_bytes` is at most what a
  response record holds, and kept headers stop short of a head the guest can
  decode.
- **More refused**: `168.63.129.16` (Azure's host agent), IPv4-translated
  addresses (`::ffff:0:a.b.c.d`), and `x-http-method-override`,
  `x-http-method` and `x-method-override`, since a binding for `get` alone
  mustn't write. A refused credential says the same whatever the reason.

- **Step 4** is the `alert` example workload, with broker tests against an
  in-test service covering 200, 503, lost connections, replay with no service,
  and holder failover between a `fetch` and its answer (at-most-once delivery
  with `unknown`).
