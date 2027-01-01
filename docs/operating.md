# Operating felixd

How to run felixd for real: what to start, how to configure it, who may do what, how long to
make the lease TTL, what to watch, and what a failover does and does not promise. For how it
works inside, see [design.md](design.md). For a first run on one machine, see the
[README](../README.md#try-it).

## What runs where

felixd runs programs, called workloads, across a cluster. A workload is a WebAssembly module that
reads records from Felix streams and writes records back, and felixd moves it to another node
when its node fails. felixd keeps all of its state in [Felix](https://docs.getfelix.dev/) and
nothing on its own disk that matters, so a node can lose its disk and rejoin. A cluster is:

- **Felix**: brokers and a control plane. Use three brokers and replication factor 3
  (`Quorum`) to survive a broker failure. One broker is fine for trying things out.
- **One `felixd agent` per machine.** Each agent claims workloads, runs them and writes their
  output to Felix. Several agents on one machine are not independent failure domains: an agent
  warns when it finds another node up on its machine, and `felixd ps` names them (#82).
- **The `felixd` command line**, run from anywhere that can reach Felix, to submit workloads
  (`run`), set up a namespace (`init`), look at the cluster (`ps`, `check`, `replay`) and move
work (`drain`, `undrain`).

Each workload is held by one node at a time through a lease: an entry in a Felix cache that names
the node allowed to run the workload, with an expiry and an epoch (a number that grows each time
the workload changes hands). A node that stops renewing its lease loses the workload, and the
epoch lets Felix refuse writes from the old holder (the fence). Every so often a node also saves
the workload's state as a snapshot, so a new holder replays only the inputs since the last one
instead of starting over. When a node takes a workload it first writes a claim record on the
workload's output stream.

The agents never talk to each other. They find out about each other, and about the work to be
done, by reading Felix.

## Before you start

- A Felix cluster of the release felixd is built on. `.felix-version` in the repository names it,
  and the container image and the compose files use it. The [Felix docs](https://docs.getfelix.dev/)
  cover installing brokers and a control plane.
- A tenant for felixd. `felixd init` creates the namespace (`default` unless you set
  `FELIX_NAMESPACE`). Felix's docs also cover creating a tenant and getting tokens for a principal.
- For a three-broker cluster, the Felix features failover needs, finalized once by a Felix
  operator: `generation_start`, `majority_ack`, `lease_free_reads` and `fenced_caches`.
  `deploy/compose.yaml` shows the calls in its `felix-fleet` service.
- For admission (see [Who may do what](#who-may-do-what)), brokers that record who published each
  record: `FELIX_RECORD_PUBLISHERS=true` on a single broker, or the `publisher_principal` feature
  in a cluster. Finalizing it is one-way and older brokers then refuse to open the data, so take a
  backup and read [Felix's upgrades page](https://docs.getfelix.dev/deployment/upgrades/) first.
  Without it admission rejects every request as `no_requester`.
- Felix will not reuse the name of a deleted stream or cache until `stream_incarnations` and
  `cache_incarnations` are finalized (a new cluster does this when its first broker registers;
  brokers need `FELIX_NODE_ID`). Until then, create a workload under a new `--id` instead of
  reusing one.
- A token for each role below, in a file.

## Run a node

Set up roles and admission first ([Who may do what](#who-may-do-what)); an agent needs a node
token. Install a release binary ([README](../README.md#install)) or build the container image:

```
docker build -f deploy/felixd.Dockerfile -t localhost/felixd:local .
```

The image holds the `felixd` binary and the example workloads, and runs as user 65532. Start
one agent per machine and give each a unique `--node-id`. Every command needs the connection
settings in [Configuration](#configuration), at least the brokers, the tenant, a token file and the
control plane URL; here they are environment variables:

```
export FELIX_BROKERS=felix-1.example.com:5000 FELIX_AUTH_TENANT=acme \
  FELIX_SERVER_NAME=felix-1.example.com FELIX_CA_FILE=/etc/felixd/ca.pem \
  FELIX_AUTH_TOKEN_FILE=/etc/felixd/node.jwt FELIX_CONTROLPLANE_URL=http://felix-controlplane:8443
felixd agent --node-id node-1 --lease-ttl-ms 10000
```

`FELIX_SERVER_NAME` must be a name on the brokers' certificate. It defaults to `localhost`, so
set it (and `FELIX_CA_FILE` for a private CA) when you reach the brokers by another name or an IP.

An agent runs until it is stopped. On SIGINT (Ctrl-C) or SIGTERM, which `docker stop` and
`systemctl stop` send, it stops its workloads and deletes its leases, so other nodes take over
at once. A SIGKILL, or a supervisor timeout that ends in one, skips that, and the leases wait
out the TTL. [Drain](#upgrade-or-retire-a-node) the node first if you want its workloads moved
before the process goes.

If the agent exits, restart it. A restarted agent does not adopt the leases it held before,
which keeps a crashed process and its replacement with the same `--node-id` from both running a
workload; it waits for the old leases to expire. Two live nodes must still not share an id.

## Configuration

Every command reads the same connection settings, as flags or environment variables. The brokers,
the tenant, the broker token file and the control plane URL are required by every command, even
those that never call the control plane.

| Variable | Flag | Meaning |
|---|---|---|
| `FELIX_BROKERS` | `--brokers` | Broker addresses, `host:port` or `ip:port`, comma separated. One is enough; the rest are discovered |
| `FELIX_SERVER_NAME` | `--server-name` | The name on the brokers' certificate (`localhost`) |
| `FELIX_AUTH_TENANT` | `--tenant` | The Felix tenant |
| `FELIX_NAMESPACE` | `--namespace` | The namespace for felixd's streams and caches (`default`) |
| `FELIX_AUTH_TOKEN_FILE` | `--token-file` | File holding the broker token |
| `FELIX_CA_FILE` | `--ca-file` | PEM file to trust for the brokers' certificate. The platform roots are used when left out |
| `FELIX_CLIENT_CERT_FILE` | `--client-cert-file` | PEM certificate chain, leaf first, to present to the brokers. Needed when the brokers require a client certificate, and with `FELIX_TLS_CLIENT_CERT_BIND_SUBJECT=true` it must be issued to the token's subject. Set both or neither |
| `FELIX_CLIENT_KEY_FILE` | `--client-key-file` | PEM private key for that certificate |
| `FELIX_CONTROLPLANE_URL` | `--controlplane-url` | The control plane, such as `http://felix-controlplane:8443` |
| `FELIX_CONTROLPLANE_CA` | `--controlplane-ca-file` | PEM file to trust for an `https` control plane, and nothing else. Mozilla's roots are used when left out. `FELIX_CA_FILE` does not apply to the control plane |
| `FELIX_CONTROLPLANE_CLIENT_CERT` | `--controlplane-client-cert-file` | PEM certificate chain to present to the control plane, for one with a client CA. Set both or neither |
| `FELIX_CONTROLPLANE_CLIENT_KEY` | `--controlplane-client-key-file` | PEM private key for that certificate |
| `FELIX_CONTROLPLANE_TOKEN_FILE` | `--controlplane-token-file` | File holding the control plane token. Needed by whatever creates streams and caches: `init`, `drain`, `run` without admission, and the agent that runs admission. `run` through admission, `undrain`, `ps`, `check`, `replay` and other agents do not need it |

Tokens are read from files only, never from arguments or the environment, and are read again each
time they are used. Replace the file in place to rotate a token; an agent keeps its leases. A file
caught empty or half written keeps the previous token. felixd never writes a token to a log.

Client certificates work the same way. The variable names are `felixctl`'s. The files must be readable,
and the key must match the certificate, when felixd starts. After that they are read again for each new
connection, so a certificate renewed in place is presented without a restart; connections already open
keep the one they were opened with, and felixd does not resume a broker's TLS session made with an
older certificate. A read that fails, or finds a key that does not match the certificate (a renewal
caught between writing the two files), keeps the previous pair and logs the file names, never the
contents.

`RUST_LOG` sets the log level (`felixd=info,felixd_agent=info` by default).

The agent's own flags, all optional:

| Flag | Default | Meaning |
|---|---|---|
| `--node-id` (`FELIXD_NODE_ID`) | host name and process id | This node's name in leases, `ps` and metrics. Must be unique and should be stable |
| `--lease-ttl-ms` | 10000 (at least 2000) | How long a lease lives without renewal. Use the same value on every node. See [sizing](#sizing) |
| `--max-workloads` | 64 | The most workloads this node holds. A full node claims nothing more |
| `--claim-delay-ms` | 1000 | The longest random wait before claiming a free workload, so the first node to see it does not take everything |
| `--stuck-after-ms` | 60000, or the TTL if longer | How long a held workload may keep failing on a transient error, with no progress, before the node records it as degraded and releases it. At least the TTL; 0 turns it off |
| `--degraded-backoff-ms` | 120000 | How long a node leaves a workload alone after releasing it as degraded, so another node gets a turn |
| `--assignment-bound-ms`, `--assignment-grace-ms`, `--facts-every-ms` | 15000, 2000, three TTLs | Only matter while a [scheduler](design.md#placement) runs, except that a node with a group member appends facts every `--facts-every-ms` and fences after ten of them without one landing |
| `--group-bound-ms` | 180000 | How long a member of a [group](design.md#incremental-by-default-a-group-all-or-nothing) waits for its group's placement before it is claimed anywhere and the group runs split. Keep it above three fact intervals plus a placement round, or a node death splits the group |
| `--metrics-bind` (`FELIXD_METRICS_BIND`) | off | Serve Prometheus metrics, such as `127.0.0.1:9464` |
| `--metrics-max-workloads` | 100 | Workloads that get their own metric series |
| `--admission-token-file` (`FELIXD_ADMISSION_TOKEN_FILE`) | the node's own token | Broker token of admission's credential, for a node that runs admission |
| `--admission-for` (`FELIXD_ADMISSION_FOR`) | none | Other namespaces whose specs this node writes while it holds admission, where one admission decides for several ([One admission for several namespaces](#one-admission-for-several-namespaces)) |
| `--admission-namespace` (`FELIXD_ADMISSION_NAMESPACE`) | this namespace | The namespace whose admission decides this one's workloads; `felixd run` takes it too |
| `--refresh-token-file` (`FELIXD_REFRESH_TOKEN_FILE`) | off | Refresh token for the node token. With it the agent [refreshes its own token](#refreshing-the-node-token) |
| `--workers` (`FELIXD_WORKERS`) | `off` | Where Wasm runs. `on` runs it in worker processes, `felixd worker`, which the agent starts from its own binary with an empty environment and which hold no token, key or connection to Felix; each sandboxes itself as far as the platform allows ([Worker processes](#worker-processes)). Two workloads share a worker only with the same owner (or, with none, the same workload), module, effect kinds, credential names and inputs. `required` does the same and refuses to start, and refuses any worker, unless the worker applies `no_new_privs`, seccomp and Landlock |
| `--executor-service KIND=SOCKET` | none | An effect kind this node performs through a local executor service listening on the Unix socket. Repeat for several. The node then says it performs the kind. Run each service under its own user with only its kinds' credentials; it answers only the agent's user ([executor services](design.md#effects)) |
| `--executor-services-of PREFIX=SOCKET` | none | A family of kinds whose service says which it performs now, such as `ninelives:app/vm-=/run/ninelives/guest.sock` (#382). The node performs the kinds under the prefix that the service last named, in its facts and its `nodes` entry. A workload whose kind appears is claimed, and one whose kind goes is let go, as in a drain; a request of a kind it no longer performs waits for the next holder, never answered that no executor performs it. A service that goes away keeps its list for 10 s. A prefix holds the `/` and is no prefix of another or of an `--executor-service` kind. Repeat for several |
| `--executor-service-limit-ms` (`FELIXD_EXECUTOR_SERVICE_LIMIT_MS`) | `30000` | How long an executor service may wait before it starts a call. Past it, the service does not start the call and the request is answered `timeout` |
| `--executor-service-finish-ms` (`FELIXD_EXECUTOR_SERVICE_FINISH_MS`) | `30000` | How long the executor waits for a service's reply past the call's start deadline, 30000 to 600000, for a service whose calls take minutes, such as `felixd-http` with `slow` targets. Above 30000 each call tells the service when the agent stops waiting, which a service built with an older `felixd-service` refuses, so the request is lost with it: upgrade the node's services first |
| `--worker-ns-per-fuel` (`FELIXD_WORKER_NS_PER_FUEL`) | `25` | With workers on, the bound on nanoseconds per unit of fuel a call's deadline assumes. A call that may spend F fuel (`fuel_per_call` for a step, `snapshot_fuel` for a snapshot or restore) is given 4 × F × this, and at least 5 s; a compile gets 120 s. A call that waits behind others in the same worker is given the time they may take as well. A worker that misses a deadline is killed. Raise it on a slow or overloaded machine whose workloads are released for hanging |

`felixd <command> --help` lists everything, including the limits `run` stores in a spec.

### Refreshing the node token

A Felix node token lives 900 s by default. Give the agent the refresh token that came with it, in
`--refresh-token-file`, and it keeps `--token-file` current itself, so nothing else on the machine has
to. Two thirds of the way through the token's remaining life it posts the refresh token to the control
plane's `/v1/tenants/{tenant}/token/refresh` for a broker-audience token, presenting the control plane
client certificate if one is set (Felix binds a refresh to the certificate the chain was issued to).
A refresh token is single use, so the new one is written back over the old first, then the new node
token over the token file. Both writes go through a temporary file and a rename, with mode 0600, so
either file holds the old token or the new one. felixd must be able to write both files and create
files in their directories.

At startup the agent refreshes first if the token file is missing or the token has less than 30 s
left, so a machine can be provisioned with only a refresh token. If that refresh fails and the token
still has time left, the agent starts on it; with no usable token it exits 1. A failed refresh is
retried after 1 s, doubling to 60 s, but never later than the next refresh was due, and the refresh
token file is read again each time, so a chain replaced by hand is picked up. Failures are logged with
the HTTP status and Felix's error code, never a token. Only `felixd agent` refreshes: a one-shot
command never spends the chain.

With metrics on, `felixd_token_expiry_seconds` says how long the node token has left. Alert well
before it reaches 0: a revoked or spent refresh token (HTTP 403) does not recover until the file is
replaced.

### Worker processes

With `--workers on` or `required` ([#379](proposals/379-credential-free-workers.md)), each
worker puts itself in a sandbox on Linux before it reads anything from the agent, and says in
its first answer what it applied. The agent starts one worker when it starts, logs what the
machine gives, and with `required` refuses to start without all of it.

- **`no_new_privs`.**
- **Landlock**: a ruleset that handles every filesystem and network right the kernel knows and
  grants none, and, from Linux 6.12, keeps signals and abstract sockets inside the worker. A
  kernel with Landlock but without the newer rights still counts.
- **seccomp**: filters that kill the worker on any system call outside a short list (reading
  and writing its channel, memory, threads, signals, time and randomness, and the anonymous
  files wasmtime keeps memory images in). `clone` is allowed only for a thread in the worker's
  own namespaces, `tgkill` only within the worker, `prctl` only to name a thread and `fcntl`
  only to seal a memory image. `clone3` fails with `ENOSYS`, so the C library falls back to
  `clone`, and every open fails with `EACCES`, as Landlock would make it.
- The worker also asks for `SIGKILL` when the agent ends and raises its own `oom_score_adj` to
  500. The agent, and `check` and `replay` with workers, make themselves undumpable, so a worker
  that got past its filter could not read their memory through `/proc`.

A platform that runs felixd's workers under a seccomp program of its own has to let a worker
make these calls once, at start: `prctl` with `PR_SET_PDEATHSIG`, `PR_SET_NO_NEW_PRIVS` and
`PR_SET_NAME`; `openat` and `write` on `/proc/self/oom_score_adj` (a refusal is ignored);
`landlock_create_ruleset`, `landlock_restrict_self`; and `seccomp` with
`SECCOMP_SET_MODE_FILTER` and `SECCOMP_FILTER_FLAG_TSYNC`, three times.

`felixd check` and `felixd replay` take `--workers` too, and run each module they replay in a
worker of its own key, with the same reports as in process. `on` says nothing when a machine
gives only part of the sandbox; `required` refuses to run there.

A call has a deadline of 4 × its fuel × `--worker-ns-per-fuel`, and at least 5 s; a compile has
120 s on the agent side and a 30 s per-module compile ceiling inside both worker processes and
in-process (`--workers off`) compilation (#381). A worker that misses a deadline, crashes or breaks
the protocol is killed and replaced; in-process compilation refuses a module past the ceiling with
a `CompileTimeout` load error. Hard per-compile memory caps live at the worker cgroup v2 boundary
(`--workers on`, #379).

`Runtime::new` disables every Wasmtime proposal first and enables only WebAssembly 2.0 (floats,
mutable globals, sign extension, saturating float-to-int, multi-value, bulk memory, reference
types, fixed-width SIMD) and the component model so untrusted modules cannot reach unneeded
compiler surfaces; toggling proposals changes which modules load, not what a loaded module
outputs, so `DETERMINISM_REVISION` stays unchanged. Any Wasmtime security advisory affecting those
enabled features requires a new felixd release within the NineLives S9 patch deadline.

Its workloads resume in place; a step that takes its worker down twice in a row is handled as a host
trap, three missed deadlines in a row release the workload as `degraded`, and a broken protocol
stops it for an operator ([When a workload needs you](#when-a-workload-needs-you)).

### Web calls

`felixd-http` performs `felixd:http/get@0.1.0` (`GET`, `HEAD`) and `felixd:http/fetch@0.1.0`
(`POST`, `PUT`, `PATCH`, `DELETE`) for the agent on its node
([#455](proposals/455-web-calls.md)). Run it under a user of its own, the only one that can read
the credentials' files, and point the agent at it:

```sh
felixd-http --config /etc/felixd-http.json --socket /run/felixd-http/http.sock --agent-uid 990
felixd agent ... \
  --executor-service felixd:http/get@0.1.0=/run/felixd-http/http.sock \
  --executor-service felixd:http/fetch@0.1.0=/run/felixd-http/http.sock
```

A workload may call only what a name in its spec is bound to ([#454](proposals/454-names-in-a-spec.md)).
The configuration is JSON; every field may be left out:

```json
{
  "limits": {"call_ms": 60000, "request_bytes": 8388608, "answer_bytes": 4194304,
             "calls": 32, "per_target": 8},
  "credential": {
    "model-key": {"file": "/run/credentials/felixd-http/model-key", "header": "authorization",
                  "prefix": "Bearer ", "targets": ["https://models.example/v1/"],
                  "tenants": ["default"]}
  },
  "private": ["https://nas.home.example/"],
  "plain": ["http://printer.home.example/"],
  "cluster": ["10.0.0.0/24"],
  "ca_file": "/etc/felixd-http/home-ca.pem"
}
```

- **Credentials.** A credential is sent to its `targets` and for its `tenants`, whatever a spec
  binds, and only over TLS. A target counts as one of them as a name's binding does: the same, or
  below one that ends in `/` with no dot segment or encoded separator on the way; `private` and
  `plain` are read the same way. A refusal says the same whatever its reason. Its file is read at each call, so a rotated secret needs no restart;
  a trailing line end is dropped. An answer that holds the secret's bytes is answered `error` 23
  and nothing of it is recorded; the secret in another encoding isn't caught.
- **Addresses.** The service resolves a host itself and connects only to an address it checked.
  It refuses loopback, link-local (the cloud metadata address among them), private, unique-local,
  multicast, unspecified and reserved addresses, IPv4 written as IPv6, and `cluster`. A host with
  one refused address is refused, since a name that answers with a public and a private address
  is one a stranger can point inside. Azure's host agent (`168.63.129.16`) and the IPv6 metadata
  address are refused too. `private` allows private and unique-local addresses for the
  targets it lists. Each address gets its share of the time to connect. Proxy variables are ignored and redirects are answers, with their `location`.
- **TLS.** `https` unless `plain` lists the target. An answer read to the connection's close is
  whole only with TLS's close_notify; without it, it is lost. Roots are the system's and `ca_file`'s; no
  switch turns verification off.
- **Bounds.** A request may lower `call_ms` (`within_ms`) and `answer_bytes` (`max_bytes`) and
  never raise them. `slow` gives some targets a longer ceiling, up to ten minutes, such as a model
  that answers at length: `"slow": {"https://models.example/v1/": 600000}`. Those calls end when
  the agent stops waiting too, so run the agent with `--executor-service-finish-ms` as long. A workload's
  calls go one at a time, so its other calls wait behind a slow one: give slow targets a workload of
  their own. `answer_bytes` is at most what a response record holds. A call also ends
  5 s before the agent stops waiting for it, its start deadline and 30 s, so a slow server is
  answered rather than asked again. A call waits for a place among `calls` and `per_target` until its start
  deadline (`--executor-service-limit-ms`), and is answered `timeout` if none frees.
- **Logs.** Host, method, status, bytes sent and time. No path, query, header or body.

What a request is answered:

| What happened | `get` | `fetch` |
|---|---|---|
| The server answered, any status | `ok`: a head with the status and the kept headers, then the body | the same |
| Refused before anything was sent | `error` 16 to 20 or 24 | the same |
| Time ran out before anything was sent | `timeout` | `timeout` |
| Connection lost or time up after the request was sent | `error` 21 | `unknown` |
| The answer is over the bound | `error` 22 | `error` 22, whose detail has the status |
| The answer holds the credential | `error` 23 | `error` 23 |
| The service was lost with the call | performed again, and `error` 21 the third time in a row | `unknown` |

Codes: 16 not allowed (target, method, header, or a `get` with a body), 17 credential, 18
address, 19 no connection, 20 TLS, 21 incomplete, 22 too large, 23 credential in the answer, 24 a
body that is not a head and bytes. The service sends `Idempotency-Key`, the SHA-256 of the tenant
and the request's key in hex; a workload that wants `unknown` to be safe names its own key, asks
again, and relies on the server honouring the header.

#### Posting an alert

The [`alert`](../workloads/alert/README.md) example posts each record it reads to a webhook, such
as the alerts of a `threshold` workload, and writes down what came of each post. Bind its `hook`
to the webhook with a credential `felixd-http` holds for that address:

```sh
cat > /etc/felixd-http.json <<'JSON'
{"credential": {"ops-hook": {"file": "/run/credentials/felixd-http/ops-hook",
                             "header": "authorization", "prefix": "Bearer ",
                             "targets": ["https://alerts.example/hooks/ops"]}}}
JSON
cat > names.json <<'JSON'
{"in":   {"read": "wl.cpu-alarm.out"},
 "hook": {"ask": {"kind": "felixd:http/fetch@0.1.0",
                  "target": "https://alerts.example/hooks/ops",
                  "credential": "ops-hook"}}}
JSON
felixd run --id cpu-alert --names names.json alert.wasm
```

Each post is `{"text": "<the record>"}` (`--set field=NAME` for another field) with a key from the
input's place, so the same alert asked again is the same post to a webhook that honours
`Idempotency-Key`. A 2xx answer is written under `sent`, anything else under `failed` with what
happened, and `unknown` under `unknown`: the webhook may have taken it. A replay reads the recorded
answers and needs no service.

### Starting from another workload's state

A new workload can start where another one is (#480), as a copy to try something on:

```sh
felixd seed orders --at 4812               # the state after step 4812, printed as JSON
felixd run --id orders-try --input orders-try-in --start-from orders@4812 orders.wasm
```

`--start-from` takes the seed itself, so `felixd seed` is only for seeing one or putting it in a
request. The step is an offset on the source's input, or on its merge log when it has one. The copy
runs the module the source ran at that step, with its own settings, names and inputs; it gets none
of the source's credentials. Its holder, `felixd check` and `felixd replay` start it from the seed,
kept in cache `chunks`, so the source can be trimmed or deleted afterwards. Taking a seed needs read
on the source's snapshots and inputs and the namespace's chunk secret. The calls the source was
waiting on at that step are answered `unknown` in the copy, once, as a call whose executor was lost
is: the copy never performs them, and the source still gets its own answers. Such a copy must bind
effects, and taking its seed needs read on the source's output stream. Every node needs record
level 18. Admission takes `start_from` only from the requesters its policy names in `seeders`,
since any requester reads a copy's spec; an operator's `felixd run` needs none. Where admission
runs, `felixd run --start-from` asks it, and admission's projector answers the seed's calls
`unknown` before it records the copy's spec, as a run without admission does. In a copy, a
firing of the alarm it started with names the source's step and index 4294967295, which no
request of the copy's own can have.

### Calls and answers

A workload that takes calls (#457) is run with `--answers-keep-s SECONDS`, which keeps each
answer it writes, an output named `answer`, in cache `views` for that long. Call it with:

```sh
felixd call desk receipts:desk/file@1 --key ana --body '{"amount": 12}'
```

It publishes a call to the workload's first input, waits for the answer kept under its own
principal, and sends the same call again every 5 s (`--again-secs`) until the call's time is up
(`--within-secs`, 30 by default). It prints the call's id and `by` first. The body goes to
stdout. It exits 0 when the call was answered, 2 when the workload refused it, 3 when it came after
its time and nothing was done, 4 when it was taken up and may or may not have happened, and 1 when
nothing came back: the workload may still have taken it. `--id ID --by BY`, as printed, asks for
that call again byte for byte; with `--id` alone an answered call is read and nothing is sent. A
call with the same id and another `by` is another call, which a workload that keeps ids refuses.

The caller is the principal the broker records for the token, so a client reads only answers to
its own calls by key; a grant on `views` lets it read the rest of the cache too. An answer too
large for a cache value is read from the workload's output stream, which needs `stream.subscribe`
on it.

### Calls between workloads

A workload on contract 0.6 or 0.7 calls another with a name bound to it:

```json
"desk": {"ask": {"kind": "felixd:workload/call@0.1.0", "target": "receipts-desk"}}
```

A request under that name has a call as its body, a head and a body as `felixd call` sends, and
its `ok` answer is the callee's answer, a head and a body. Nothing waits in a step:

1. The request is on the asker's output stream, as every request is.
2. The callee's holder follows the output of every workload whose spec binds it, and copies each
   call to it to the callee's calls stream, `wl.<id>.calls`, with the asker's id. The callee takes
   calls (`--answers-keep-s`), and the calls stream is merged into its input, so it is given the
   call as contract 0.7's `call` input with `asker` set. Only the asker's holder can have written
   the request, so that is who asked. A module below contract 0.7 passes such an input over.
3. The callee answers as any call, under the key `w/<asker>/<id>`.
4. The asker's executor reads the answer where the callee's holder keeps it, in cache `views`, and
   gives it to the asker as the request's answer. Calls are waited on beside the other requests.

When `by` and 5 s more have passed with no answer, the asker is answered `timeout` if the call is
not on the callee's calls stream and a later record there was appended after `by`, so no copy of
it can be taken up, and `unknown` otherwise. A call whose `by` has passed is never copied.
Waiting is safe to do again: a new holder of the asker waits again, and a new holder of the
callee copies on from where the last claim and copies reached. A replay of either reads its own
streams only.

Admission lets a workload call one of its owner's own, or another's whose calls stream the policy
lists as shared (`wl.<id>.calls` in its shared inputs), and refuses a call to every workload under
a prefix but for an operator. The calls stream is one more stream a holder writes, so on a
namespace set up before this, run `felixd init` again so lease tokens cover it.

### One admission for several namespaces

Every namespace has its own admission, unless one admission decides for it too, as NineLives has
its `system` namespace decide for the whole cluster (its decision 0036). That admission's module
lists the namespaces in its policy (`Policy::namespaces`, and `Policy::unnamed` for a request that
names none); felixd's own lists none. Then:

- `felixd run --admission-namespace system` in `default` sends its request to `system`'s
  `sys.intake`, naming `default`, and waits for the decision there and for the spec record in
  `default`.
- The node that holds admission in `system` runs with `--admission-for default` and an admission
  credential that writes `default`'s `sys.specs` and `workloads` and makes its streams. It records
  each accepted spec in its namespace, the record naming `admitted_in`.
- Every node of `default` runs with `--admission-namespace system`, and a token that reads
  `system`'s `wl.admission.out`. It runs a spec only if that decision accepted exactly it for
  `default`; a spec written straight into `default` needs an operator, as where admission runs.
- `default` has no admission of its own: don't run `felixd init` with a module there. Run
  `felixd init --admission-for default` on `system` instead, which makes `default`'s caches,
  `sys.specs` and `sys.facts`, its chunk secret, and the drivers' caches and streams that its
  `--grant-driver`s name. It writes `default`'s roles' rules as `default`'s own init would, with
  the same `--grant-driver`s, and two more: `system`'s admission role gets in `default` what an
  admission role has in its own namespace, and `default`'s node role may read `system`'s
  `wl.admission.out`. Admission's projector reads every listed namespace's `sys.specs` before it
  records anything, so until they exist nothing is admitted in `system` either, and the node says
  which namespace lacks them. Running it again makes only what is missing; running it on `system`
  without `--admission-for default` refuses, since admission's role then holds rules it wouldn't
  write.
- Every request names the namespace it is for, `felixd run` in `system` too, so a policy that
  runs unnamed requests in `default` never takes one of `system`'s. Admission knows its own
  namespace from its `namespace` setting, which `felixd init` gives it, or from its copy of the
  tenant's rules; with neither it refuses a request that names a namespace it doesn't list, and
  says why.
- In `default` a stream that is no workload's is read by whoever holds `stream.subscribe` on it
  there, by admission's copy of the tenant's rules, also where the policy reads listed streams
  only in its own namespace (`listed_inputs_only`).

Owners, inputs, calls and `workload_grant` go by the workload's namespace: a workload in
`default` and one of the same id in `system` are two, and the grant's key is `<namespace>_<id>`:
`default_web-.*` is every one in `default` whose id begins with `web-`. A dot in a grant's pattern
is any character, and no id holds a `_`.
Decisions that name a namespace need record level 20 on every node.

## Who may do what

Felix decides, with RBAC policies on each token. felixd needs a different set for each job, so use
a different principal for each. Each command uses the token file you give it, so point
`FELIX_AUTH_TOKEN_FILE` (and `FELIX_CONTROLPLANE_TOKEN_FILE`) at the right principal's token for
that command: the operator's for `init`, the node's for `agent`, the submitter's for `run`. The node, admission and submitter roles are broker tokens
(`--token-file`). The operator rights are the control plane token (`--controlplane-token-file`).

| Principal | Used by | May |
|---|---|---|
| Node | `felixd agent` | Read every stream and cache of the namespace and its system namespace; publish to `sys.facts`, and to a workload's streams with the lease token of a workload it holds ([Lease tokens](#lease-tokens)); write `leases`, `epochs`, `nodes`, `views`, the outputs of a held workload whose spec has a view, and `chunks`, the chunks of its archived snapshots |
| Admission | the one node that runs admission, with `--admission-token-file` and a control plane token | The only role that writes `sys.specs`; creates the streams of accepted workloads; copies the tenant's revocations from Felix to `sys.revocations`, and the tenant's rules to `sys.grants` when they change, for which it reads the whole tenant's policies (`rbac.view` on `tenant:<tenant>`). On a namespace set up before this, run `felixd init` again, and mint the control plane token with `rbac.view` if the token names its actions |
| Submitter | `felixd run` through admission | Put and read modules, everybody's in the namespace, and put a large module's chunks in `chunks` under addresses keyed with the namespace's secret, which it reads in `secrets`; publish requests on `sys.intake`, read decisions and specs |
| Driver of a plugin | a driver process, such as a VM driver ([driver workloads](driver-workloads.md)) | With `felixd init --grant-driver <plugin>` only: claim the plugin's resources, and its own host's key, which whoever makes the principal grants it; through a claim's lease token, write that host's action log, or that resource's entry in `observed`; publish the plugin's events on `obs.<plugin>`. With `--grant-driver <plugin>=<controller>[/<view>]`, read its desired entries from that workload's view (`desired` unless named) and the workload's output stream, which it checks each entry against. Don't trim a controller's output stream past what its view names: a driver waits on an entry whose record is gone. One principal per host and plugin, holding no other felixd role |
| Viewer | `felixd ps`, `check`, `replay`, `at`, and tools that only look | Read every stream and every cache but `secrets`, and nothing else: `check` and `replay` append no records, and ask a stream's tail with a read. `init` writes the role. It reads every workload's inputs, outputs and snapshots, so give it only to someone who may see all of them, never as a status-only role |
| Operator | `felixd init`, `drain`, `gc`, `run` without admission | Create namespaces, streams and caches. `init` also needs `rbac.view` over the whole tenant and `rbac.policy.manage`. `run` without admission also writes `workloads`, `sys.specs` and `modules`. `drain` and `undrain` write the `drains` cache. `gc --modules` reads `workloads`, `sys.specs`, `sys.intake`, `wl.admission.out` and every workload's archive, and reads, writes and deletes in `modules` and `chunks` |

[design.md](design.md#grants) has the exact rules. To set them up:

Admission is itself a felixd workload that decides which submissions run. Set it up before you
submit anything:

1. Get `admission.wasm`. The container image has it at `/usr/local/share/felixd/admission.wasm`
   (`docker create` the image and `docker cp` it out); a release binary does not include it, so
   build it from `workloads/admission` as the Dockerfile does.
2. Run `felixd init admission.wasm` once per namespace, as an operator. It creates the namespace
   and its system namespace (`<namespace>.sys`, where `sys.specs`, `sys.intake` and `sys.facts`
   live, out of reach of a node's grant on the workload streams), writes the policies of four
   roles, `role:felixd.<namespace>.node`, `.admission`, `.submitter` and `.viewer`, makes the
   namespace's chunk secret, and writes admission's spec. Running it again adds what an earlier
   `init` did not write, and changes nothing else. Name admission's principal with
   `--copier p:admission`: admission takes the tenant's rules and revocations on `sys.intake`
   only from it, and without them refuses every typed request and stops nothing when a grant is
   revoked. Without `--copier`, `init` names the principals already assigned to admission's role,
   and says when there are none.
3. Assign each principal to its role with `felixctl`, using a control plane token with
   `rbac.policy.manage`. Every principal gets one role; the admission principal must not also be a
   node. `felixctl` is Felix's command line and takes its connection settings the same way.
   A principal gets the role with the next token Felix issues it, so mint new tokens for the
   principals afterwards:

   ```
   felixctl rbac grouping add p:node-1 role:felixd.default.node
   felixctl rbac grouping add p:admission role:felixd.default.admission
   felixctl rbac grouping add p:ci role:felixd.default.submitter
   felixctl rbac grouping add p:oncall role:felixd.default.viewer
   ```

4. Start one agent with admission's credential, so a node runs the admission workload:

   ```
   felixd agent --node-id node-1 --admission-token-file /etc/felixd/admission.jwt \
     --controlplane-token-file /etc/felixd/controlplane.jwt
   ```

From then on `felixd run` goes through admission, and nodes run only what it accepted. A workload
submitted directly before `init` stops running after it, because nodes now want an accepting
decision, so run `init` first or submit it again. Without admission, an operator submits
directly with a control plane token and `felixd run`.

Submit a workload with the submitter's token (the input stream must already exist, unless it is
the workload's own, below; `counter.wasm` is an example workload at
`/usr/local/share/felixd/counter.wasm` in the container image, and the README's
[Try it](../README.md#try-it) builds it):

```
felixd run --id counter --input in --replication-factor 3 counter.wasm
```

A workload that reads `wl.<id>.in`, its own input stream, gets it made with its other streams, by
`felixd run` or, with admission, by the node that runs admission. Whoever feeds it needs publish on
that stream, which the submitter role does not give: grant it to the producer's principal. Only the
workload's owner may have another workload read it.

```
felixd run --id boiler --input wl.boiler.in --set value=/temp --set above=80 --set for=3m threshold.wasm
```

`--set` gives the module its settings, for a module on workload contract 0.5
([contract.md](contract.md#settings)). They are on `sys.specs` for every reader of it, so they are no
place for a secret. To change one later, name the input it changes at; the others stay:

```
felixd replay --id boiler --what-if --set above=85
felixd run --id boiler --input wl.boiler.in --upgrade-at next --set above=85
```

`next` is the next input the workload steps. The node that runs it stops there, tries the settings on
the state it has, and `felixd run` prints the input the change starts at, or why the module refused it
and that nothing changed. A number in its place, such as `--upgrade-at 150000`, names the input
yourself; it has to be one the workload has not reached yet.

This writes the spec directly, as every `--upgrade-at` does. Where admission runs, nodes run a
workload only under a spec it accepted and a request cannot name an upgrade, so there the settings
of a workload that has run are changed by submitting it under a new id. Its owner can still stop
it: a stop carries the spec as it is, with its upgrades, its skipped inputs, the state it started
from and a change it waits on, and the projector records it only if they are the workload's own (#483).

### Names

A module on workload contract 0.6 reads and asks by names of its own, and the spec says what each is
([contract.md](contract.md#names)). They come from a JSON file, in place of `--input`, `--effect` and
`--credential`:

```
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

`felixd ps` lists them. A target that ends in `/` covers what lies below it, so bind the narrowest one
that will do. To bind a name to something else, look at what it would have changed, then name the
input it starts at:

```
felixd replay --id relay --what-if --names new.json
felixd run --id relay --upgrade-at 150000 --names new.json
```

For a workload that asks for effects, that input is an offset on its merge log. Where admission runs,
its policy has to list what a name asks for: the kind, the target and the credential together
(`Policy::asks`). It refuses a kind it does not have as `effect_not_allowed` and any other pairing as
`name_not_allowed`.

### Lease tokens

When the brokers mint lease tokens, a node that claims a workload writes that workload's streams
(`wl.<id>.out`, `.merge`, `.placed`, `.snap` and `.resp`) with a token minted for its lease, which names only
those streams and ends when the lease does ([#74](https://github.com/GetFelix/felixd/issues/74)).
`felixd init` writes the lease templates the brokers mint from into the node role. To turn it on:

1. Give every broker `FELIX_LEASE_TOKEN_KEY_FILE`: a file with one base64 32-byte Ed25519 seed per
   line, the same on every broker. See Felix's `docs/auth.md`, "Lease tokens".
2. Run `felixd init` again, and mint new node tokens so they carry the templates.
3. Run nodes with `--lease-ttl-ms` of 3000 or more (the default is 10000). A token expires with
   the lease, rounded down to the second, so below 3 s a holder could still be running after its
   token expired; with such short leases it writes with the node token, which the node role may
   do only with `--grant-wide-publish` (below). An agent with a shorter TTL logs a warning.

A node asks for a token only on the write that makes it the holder, and gets a fresh one with each
renewal. Before a write to its workload's streams, a holder whose streams were opened with a token
that has 6 s or less left opens them again with the newest one. If the brokers mint none, or refuse (the node token lacks the templates), the node logs it
once, writes with its own token and asks again after 10 minutes. `felixd_holds_total{token}` counts
holds by which token they write with.

The node role has no publish on the namespace's streams: only a lease token writes a workload's
streams, so a compromised node can write those of the workloads it holds and no others, and only
the scheduler's holder writes `wl.scheduler.out` ([#229](https://github.com/GetFelix/felixd/issues/229)).
That needs every step above. Until brokers mint tokens, or for leases under 3 s, run
`felixd init --grant-wide-publish`, which grants the node role publish on every stream of the
namespace, as before. A namespace an earlier `init` set up still holds that rule: `init` keeps it
and warns. Once the brokers mint tokens and every node runs with a TTL of 3000 or more, remove the
rule through the control plane's RBAC API (the warning names it).

## Sizing

**Lease TTL.** A node renews every TTL/3 and pauses its workloads two thirds of a TTL after its
last successful renewal, before anyone else can claim. A late renewal that is still applied
resumes them (logged as "a late renewal landed, resuming"; frequent lines mean the TTL is too
short for this cluster); a refused one stops them. When a node dies, its workloads resume
elsewhere in about one TTL, plus up to `--claim-delay-ms` and the replay since the last snapshot. So:

- A shorter TTL means faster failover and more renewal traffic. A renewal is a write to Felix
  per workload, three times per TTL.
- A TTL that is too short for your broker's worst pause makes healthy nodes lose leases. Watch
  `felixd_lease_handoffs_total{reason="lost"}`; it should stay at 0. When leases do lapse, nodes
  back off before claiming them again and slow their claims while renewals are slow, so a
  cluster that is briefly overloaded recovers instead of re-claiming everything at once. A drain shows as
  `reason="drained"`.
- Set the same value on every node. The compose files use 4000 for quick demonstrations. The
  default of 10000 is a safer start.

**Workloads per node.** `--max-workloads` caps one node. Fewer, larger nodes give less spare
capacity when one fails: the survivors must have room for its workloads, or they stay
`waiting`. Keep the sum of the survivors' caps above the total.

**Cluster size.** On Felix 0.7.2 and 0.8.0-preview.4 a three-broker cluster carries about a
thousand workloads, but a broker failure at that size leaves some without output until the
broker is back. On 0.8.0-preview.4 the broker a node first connected to matters most: if it
dies, the node's reads wait for it. The numbers differ by Felix version, so read
[Scale](design.md#scale) for yours before you go past a few hundred.

To see how a cluster with elections on behaves when a broker dies while the control plane is down, run the
scale test with `cp_down` (`gh workflow run scale.yml -R GetFelix/felixd -f counts=200 -f election=on -f cp_down=true`).
CONTRIBUTING.md's "Running the scale test" lists the figures.

**Capacity planning with the scheduler simulator (#103).** `felixd replay --id scheduler --placements`
replays the scheduler's recorded `sys.facts` and `sys.specs` purely in memory (zero writes to Felix)
and supports synthetic what-if perturbations to test headroom before changing the fleet:

- `--drop-node <NODE>` (repeatable) simulates losing a machine by rewriting its facts to draining and
  verifying whether every workload still places on the survivors.
- `--add-node <ID[:max_workloads=N,cpu=N,mem=MiB|GiB,labels=k=v;k2=v2,abi=...]>` (repeatable)
  injects synthetic capacity to see how many unplaceable workloads a new machine relieves.
- `--extra-workloads <N>` (optionally with `--extra-memory-mib <MIB>`) appends synthetic running
  workloads at the end of the replay to measure headroom and saturation.
- `--json` prints the full placement, moved-workload, unplaceable, and per-node headroom report as
  one JSON object for automation.

**Tracked CI capacity envelope (#103).** `.github/workflows/scale.yml` runs a weekly broker-free
`envelope` job (`FELIXD_ENVELOPE_OUT=envelope cargo test --release -p felixd --test scale capacity_envelope --locked -- --nocapture`)
that measures placement and evacuation across workloads (100–1,000), nodes (3–128), multi-input
merge streams (2–64 inputs), spec sizes (minimal/typical/large vs `MAX_WRITE_BYTES`), and the
compiled `scheduler` Wasm component's step fuel and snapshot footprint. It writes the summary tables
to `$GITHUB_STEP_SUMMARY` and uploads `envelope.json` and `envelope.md` as the `scale-envelope`
artifact without blocking pull requests.

**Replication.** Use `--replication-factor 3` on `run` and `init` against three brokers. The
default is 3; 1 is for a single broker.

**Snapshots.** `run --snapshot-every` (1000 inputs by default) and `--snapshot-every-ms` bound
how much a new owner replays after a failover. For a workload whose steps vary widely in cost,
such as one that runs a model on some inputs and only counts others, `--snapshot-every-fuel F`
also takes a snapshot once its steps have spent `F` fuel since the last one, which bounds the
computation a resume replays rather than the number of inputs. `--fuel` is one step's allowance
in the same units, and `felixd_step_duration_seconds` shows what a step costs in time. `--keep-snapshots K` lets the history before the
oldest of K snapshots be deleted. Deleting needs a Felix fleet that has finalized `head_trim`
and node tokens with `stream.trim`, which is off by default because it lets any node erase any
stream in the namespace: run `felixd init --grant-trim` to turn it on, then mint the nodes new
tokens ([design.md](design.md#retention)). Finalizing `head_trim` is a one-way step. Without it the workload runs on and keeps its history. A workload that binds effects keeps its output from
the first request its executor has not answered, so a stuck effect holds that history until it is
answered. Its holder then deletes the head of `wl.<id>.resp` below the answers to the requests
deleted from its output. An executor from before this reads `.resp` from offset 0 and stops on that
head, retrying every second, so upgrade every node before such a workload keeps a limited number of
snapshots.

`--archive-every N` copies every Nth snapshot the holder writes, whole, to `wl.<id>.arch`, where it
outlives `--keep-snapshots` for reading past states (#76). A holder's first snapshot after a claim
is archived when the archive is empty or its newest snapshot is N snapshot intervals behind. Each
archived snapshot holds every chunk, so it costs a full snapshot's size in Felix, and the holder
holds the whole state in memory while it copies, as for `--render`. A copy that fails, as one does
in a namespace whose lease tokens do not cover `.arch` yet, is left out with a warning: run
`felixd init` again to add it. In a namespace with a chunk secret, once every node that is up reads
record level 15, the copy's chunks go to the `chunks` cache instead, where a chunk that two archived
snapshots share is stored once (#77). Trimming the archive doesn't delete them: run
`felixd gc --modules` from time to time (below). A node whose role does not write `chunks` yet, in a
namespace set up before this, says so in a warning and copies the chunks onto the archive: run
`felixd init` again. `--keep-archive K` keeps the newest K archived snapshots and deletes
the archive before them, with the same `--grant-trim` and `head_trim` needs as `--keep-snapshots`.
Both need record level 11 on every node that is up.

**Lowering limits.** A `felixd run` whose `--fuel` or `--max-memory` is lower than the
workload's spec first replays its last 500 inputs under the new limits, from the snapshot before
them restored under them, and is refused if one fails, naming the input and why; `--dry-run` makes
the same check. A plain run that leaves out `--fuel` or `--max-memory` lowers a raised limit back
to the default, so it is checked too. `--lower-limits` runs it anyway (#101).

**Modules.** A module can be up to 64 MiB; one over 8 MiB is stored in chunks
([design.md](design.md#modules)). Nothing deletes a module on its own: the chunks of a put that
failed part way, a module admission refused and the module of a deleted workload stay in the
`modules` cache. `felixd gc --modules` deletes what no workload's spec in `workloads` names, its
own module or an upgrade's, nor any request that may still become a workload: where admission
runs, every request in `sys.intake` from the one whose spec admission's projector recorded last.
A key is deleted only once it has been found unnamed and unchanged for
`--grace-secs` (an hour by default), so the first run records what it found, under `gc.modules`
in the cache, and a run after the grace period deletes it. A module put again meanwhile, as every
`felixd run` does, is written again and kept. `--dry-run` prints what would be deleted and writes
nothing. In `chunks` it keeps what the manifest of a live module names, or one on the archive of a
workload in `workloads`, and collects the rest the same way. Run it as an operator who reads
`workloads`, `sys.specs`, `sys.intake`, `wl.admission.out` and every `wl.<id>.arch`, and writes
`modules` and `chunks`. It reads every module and every archived chunk
whole, so run it when the caches are quiet. A replay or `check` of a deleted workload needs its
module put again.

A module over 8 MiB is cut into chunks. Once `felixd init` has made the namespace's chunk
secret (run it again on a namespace from before), the chunks go to the `chunks` cache under
HMAC-SHA256 addresses keyed with that secret (#77), so two namespaces storing the same module get
different addresses, and someone who can read the cache but not the secret cannot find whether it
holds a known file. A spec whose module is stored so needs record level 13, and keeps it for its
later changes, so a node of an older build leaves it. An admission module of an older build cannot
read such a module, so upgrade admission before you run one. Without the secret, chunks go to
`modules` as before. So do those of a module that a spec below level 13 names already, since a module
has one manifest for all who run it, and a node of an older build could not read the new kind. Deleting a namespace's data means deleting `secrets` and `chunks` with it:
with the secret gone, nothing can compute an address to ask for what is left.

**Request size.** Felix refuses a frame over 16 MiB by default. A cache value is sent as base64, so
one over about 12 MiB does not fit, and neither does a conditional publish that big. felixd checks
the size before it sends and fails with a message such as this one (the limit depends on the
length of the tenant, namespace, cache and key):

```
the value for key `k` in cache `c` is 20971520 bytes, over the 12582132 bytes Felix takes in one
request (its 16777216-byte frame limit, less encoding)
```

Without the check, Felix drops the connection and the failure looks like a broker going away.
felixd's own writes are capped at 8 MiB, so you meet this error only with a smaller frame limit or
from another caller. A workload output append that gets it marks the workload failed with this
message. felixd takes the limit from its Felix client, which defaults to Felix's own; a broker
started with a smaller `FELIX_MAX_FRAME_BYTES` still refuses requests the client thinks fit.

## What failover and replay guarantee

When a node dies or is drained, another claims its workloads and carries on:

```mermaid
sequenceDiagram
    participant A as Node A (holds W)
    participant F as Felix
    participant B as Node B
    A->>F: renew lease (every TTL/3)
    Note over A: A freezes or dies
    F-->>B: lease for W expired
    B->>F: claim lease, new epoch
    B->>F: write claim record on W's output
    B->>F: restore latest snapshot, resume at its input offset
    Note over A: A wakes up
    A->>F: write output at the old tail
    F-->>A: refused, the claim record moved the tail
```

What you can rely on:

- **Each workload runs on one node at a time, as far as output goes.** Two nodes may briefly both
  believe they hold a workload, for example after a long pause. Only the one at the output's
  current tail can write; the other's write is refused and it stops. The lease decides who
  should run, and the fence decides what is written.
- **Each input produces its outputs once.** Not lost and not repeated, through lost answers,
  partial batches, crashes and takeovers. `felixd check` verifies it from the log.
- **Takeover resumes from a snapshot**, not from the start, and costs the inputs since the last
  snapshot.
- **Replay is exact.** A workload is deterministic, so `felixd replay` rebuilds its state at any
  input offset or time, and `felixd replay --diff` compares a replay, or a new module, with what
  was recorded.

What it does not promise:

- **No guarantee about timing.** Failover takes about one TTL. Input published meanwhile waits in
  the log and is processed afterwards.
- **A live subscriber can miss records.** Felix may drop records for a slow live subscriber. Read a
  workload's output by offset from its stream, or run `felixd check`, instead of trusting a live
  subscription.
- **Lease exclusivity rests on the broker's clock.** A broker whose clock jumps forward can
  expire leases early. That costs duplicate work and refused writes, never wrong output.
- **A hostile node can write only what it holds**, and only once the node role has no publish on
  the namespace (see [Lease tokens](#lease-tokens)). With `--grant-wide-publish`, or the rule an
  earlier `init` wrote, it can write any workload's streams, and the fence keeps the output correct.

## Try a failover on three nodes

The [README](../README.md#try-it-on-three-nodes) walks through `deploy/compose.yaml`, which starts
three Felix brokers, a control plane and three felixd nodes with development credentials, under
Docker or Podman. Run it once before you build a real cluster. It does these things, in order,
and each is something you will do in production too. It submits with `felixd run` under
development operator credentials and does not run `init`, admission or roles, so for the setup
see [Who may do what](#who-may-do-what), not this run:

1. Starts three nodes with a 4 s lease TTL, so a failover shows within seconds.
2. Submits the `counter` workload and a producer that feeds it ten records a second.
3. Reads `felixd ps` to find the node that holds `counter`, then kills that node's container
   (`docker kill` or `podman kill felixd-<node id>`). `ps` then shows another holder with a higher
   epoch.
4. Drains a node (`felixd drain node-2 --wait`) to move its workloads without a failure, then
   undrains it.
5. Stops the producer and runs `felixd check --complete`. It appends no records, and `--complete` also
   reports outputs missing from the end of the stream, which is what you want once the workload has
   caught up.

`scripts/compose-failover.sh` runs the kill and the check, and CI runs it on every pull request
under Docker and under rootless Podman.

## Watching a cluster

- **`felixd ps`** is the view from the log, and the same from any machine. It shows each
  workload's state (`running`, `claiming`, `waiting` for a holder, `needs-operator`, `degraded`,
  `failed`, `stopped`), its holder and epoch, how far behind each input it is, and each node's state.
- **Metrics.** Start agents with `--metrics-bind` and scrape each one. [metrics.md](metrics.md)
  lists every metric and the questions they answer. The endpoint is plain HTTP without
  authentication and names workloads and streams, so keep it on an internal network. `/live`
  answers `ok` for a probe. `felixd_node_degraded` is 1 on a node that can't reach Felix:
  it marks nothing failed and claims again once Felix answers, and its log says
  `degraded: this node can't reach Felix` when it starts and `Felix answers this node again`
  when it ends.
- **`felixd check`** replays every workload over its input and compares the result with its
  output stream. Run it on a schedule. It exits 1 on anything it finds. It runs each module in
  its own process unless you pass `--workers on` (or `required`, or set `FELIXD_WORKERS`), which
  runs it in a sandboxed worker as an agent does; `felixd replay` takes the same flag. Use it
  where the machine running the check holds an operator token, so a module replayed there cannot
  reach the token.

## When a workload needs you

| `ps` shows | Meaning | What to do |
|---|---|---|
| `waiting` | No node holds it | If no agent is up, start one. If every node is draining or full, undrain a node or raise `--max-workloads`. Otherwise give it a few seconds |
| `needs-operator` with a reason | Something no node can get past: a missing module, a module built for contract 0.1, a restore out of fuel, more takeovers in a row than the spec's `--max-takeovers` (`restart intensity exceeded`), a pin moved to another determinism ABI while outputs follow the latest snapshot (`snapshot of another determinism ABI`), or, with workers on, a worker whose answer to one of the workload's calls broke the protocol (`a worker broke the protocol`, naming the input) | Fix the cause. For a limit, such as a restore out of fuel, raise it and run `felixd run` again for the same id; for restart intensity, find why each holder lost the workload (`felixd ps`, the nodes' logs), fix that, and run `felixd run` again; for another ABI, run `felixd run --abi` with the ABI the message names, which pins the workload back; for a broken protocol, treat the module as hostile until you know why: the worker it ran in was killed, but read the node's log and the module before you run it again; a new spec record clears it. A new module or input is refused once the workload has written anything, so a module built for contract 0.1 needs a new id |
| `degraded` | A node kept failing on a transient error, such as an unreachable Felix or memory the host could not give, or, with workers on, its calls missed their deadline three times in a row, and released the workload so another node can try | Check the node's log and Felix. Nothing else to do if another node has taken it. If it keeps coming back on every node, the cause is the workload's streams or module, not a node: look with `felixd check --id`. Draining only moves the problem |
| `failed` with a reason | A trap, out of fuel, `poison`, or a contract break. No node runs it until its spec changes. The failure is the last record on its output stream; its spec still says `running` | Read the reason. Submit a fixed module under a new id |
| `failed` with a divergence line under the table | A node replayed the inputs and got an output other than the one on the stream | The line names the input, the node, the build and both digests. Find out whether the module, the inputs or the build changed; `felixd replay --diff` reproduces it |

Stop a workload by deleting its entry in the `workloads` cache:

```
felixctl cache del workloads counter
```

This needs a broker token with write on the `workloads` cache, such as an operator's. Its streams
stay. felixd has no stop command yet ([#101](https://github.com/GetFelix/felixd/issues/101)).

Once a workload is stopped, remove it from the `workloads` cache with:

```
felixd rm counter
```

`felixd rm` (alias `felixd remove`) refuses to remove a running, missing or system workload. It
records a `removed` tombstone on `sys.specs` (through admission when admission runs, or directly
otherwise) and deletes the workload's entry from the `workloads` cache so it no longer appears in
`felixd ps`. Its streams stay and admission keeps its owner so another user cannot take over its
id.

## Upgrade or retire a node

Drain first. `felixd drain node-1 --wait` makes the node release each workload so others carry
on at once, and returns when it holds nothing. It exits 1 after `--timeout-secs` (300), which is
also what happens for a node of an older build, since it never acknowledges the mark. Then stop it,
replace the binary, start it and `felixd undrain node-1`. Do the nodes one at a time, and let
`ps` show every workload running before you move to the next.

`felixd drain node-1 node-2 node-3` does the draining part of that in stages (#101): the nodes
of one machine together, one machine at a time in the order named, each stage waited for as
`--wait` does and then `--settle-secs` (10) more. If a workload that was not `failed`,
`needs-operator` or `degraded` before the drain is one after a stage, it halts with exit code 1,
names the workloads and the nodes it left alone, and drains nothing more. A node that is down,
or of a build before #82, has no known machine and is a stage of its own. Undrain what it
drained once the nodes are back.

To have the node take back what it held, drain it with `felixd drain node-1 --return --wait`
(#82). When it is undrained and the scheduler answers one of its facts, each workload it held that
still runs moves back to it, once, and `felixd_lease_handoffs_total{reason="returned"}` counts the
releases on the nodes that held them meanwhile. Group members and the scheduler stay where they
are. This needs the scheduler, and every node on this build: `drain --return` warns when no
scheduler runs, and an older node neither marks its facts nor lets a workload go back. A plain
`felixd drain` of the node cancels the return.

Without `--return`, the scheduler still evens out load at its ticks, every ten minutes of fact
time (#100): it moves up to four running workloads a tick from the nodes fullest for their room
to the emptiest, by the same release, so a node that comes back empty fills up over a few ticks.
Each move restarts the workload from its snapshot on the new node and counts as a takeover for its
restart intensity. Group members, the scheduler and workloads the scheduler did not assign stay
where they are. An agent from before #82 never lets a workload go this way. Upgrade the scheduler
with `felixd run --id scheduler --upgrade-at <offset> scheduler.wasm` to have it.

An undrained or restarted node claims a group member placed on it only once the scheduler has
answered a fact of it that does not say draining. A scheduler module older than the agents never
answers, so those members wait for `--group-bound-ms`. Upgrade the scheduler with
`felixd run --id scheduler --upgrade-at <offset> scheduler.wasm` along with the agents.

A node that cannot append to `sys.facts` for ten `--facts-every-ms` releases its group members and logs `no fact of this node has landed`. It takes them back once a
fact lands and the scheduler answers it. Look at the node's connection to the broker that leads
`sys.facts`.
A node with a group member to hold or claim keeps appending facts while the scheduler is
stopped, so a stop by itself releases nothing; a node with no group member sends no facts
then. A member the record places on a node that fenced is claimed there again only once the
scheduler is back and has answered one of its facts.
With no scheduler ever submitted, nodes that append facts delete those older than two days
(with `felixd init --grant-trim`), and a scheduler submitted later reads the last day of facts.
A stopped scheduler keeps every fact since its last snapshot, so `sys.facts` grows while it is
stopped; run it again, with `--keep-snapshots`, to trim it.

Builds after 0.1.0-preview.1 leave a workload alone when they meet a record from a newer build,
instead of failing it. Upgrade every node before you rely on a feature of the new build.

From record level 1 (#65), `felixd run` checks this for the features below: it refuses a spec
with node labels, a group, an ABI pin, effect bindings or skipped inputs while a node that is up
reads a lower record level than the spec needs, and names those nodes. A node from before levels reads level 0.
`felixd ps` names each such node under the nodes table. A node that is down is not counted, so
upgrade it before it comes back. Admission's module is a workload, not a node: it says its level in
each decision, and `felixd run` refuses a spec that needs more than admission's latest decision
says, before it asks. Upgrade admission's module with `felixd run --id admission --upgrade-at`; the
check counts it once it has decided a request, so the first one after the upgrade is checked only
against the spec admission accepts ([records.md](records.md#record-levels)). A module from before
levels said none and is taken to read level 1.

A step that overflows the stack is tried once more on another node only while every node that is up
reads level 1. During an upgrade from a build before levels, such a step fails the workload as
poison at once, and the failure names the old node; submit the workload again once it is upgraded.

Upgrade every node before you skip an input with `felixd run --skip` (#98). An older node reads
the spec without its `skips`, steps the poison input again and fails the workload again under the
new spec.

Upgrade every node, and admission's module, before you run a workload with `--set` or a module on
contract 0.5. Both need record level 12, so an older node leaves the workload and `felixd run`
refuses it while such a node is up or admission's module reads below that. `--names` and a module on
contract 0.6 need level 14, the same way.

Upgrade every node, and admission's module, before you run a workload with `--effect` or
`--credential` (#97). An older node reads the spec without its binding, so the workload's first
effect request fails it there. An older admission accepts the spec without the binding and
records that, so the workload runs unbound; `felixd run` sees the accepted spec differ from the
one it asked for and exits with an error saying so. Upgrade admission and submit again. Admission's default policy allows no effects: list the kinds and credentials
a deployment allows in its `Policy` ([workloads/admission](../workloads/admission/README.md)).

The holder of a workload that binds effects runs its executor (#71), which answers each request on
`wl.<id>.resp`. This build performs `felixd:time/now@0.1.0` and the workload's alarm,
`felixd:time/alarm@0.1.0`, and answers any other kind with `error` 1. A spec that binds the alarm
needs record level 16. An alarm is due by the holder's clock or by the newest append time it has
read on the workload's streams, so a node whose clock runs ahead fires alarms early by as much: keep
the clocks of nodes that hold workloads with alarms right, as you would for Felix. A holder looks at
the clock again at least once a minute while it waits, so a clock step or a suspended machine makes
an alarm late by a minute at most. A spec, or an upgrade's names, that no longer binds the alarm's
kind ends the alarm in force, on the holder and in `check`, `replay` and `at` alike. Skipping a
firing (`--skip`) does not end the alarm: the workload never reads that firing, the alarm stays in
force, and once the firing has been trimmed from `.resp` a later holder fires it again. To end it
for good, have the workload clear it, or drop the alarm's kind from the spec. With lease tokens,
run `felixd init` again so the node role carries the template for
`.resp`; until then a holder writes the response stream with its node token. An older node that
holds such a workload runs no executor, so its requests wait until a newer node holds it; upgrade
every node first.

`felixd run --max-outstanding <n>` bounds the effect requests a workload has outstanding (#71).
A request asked for at the bound is held: recorded, never performed, and answered `backpressure`.
A build from before the bound drops it from the spec, and refuses held requests, their `held`
answers and a snapshot taken with requests outstanding, so upgrade every node and admission before
you set one. `felixd_effects_total{outcome="held"}` counts the requests held.

`felixd run --abi "$(felixd abi)"` pins a workload to the determinism ABI of the build that
prints it (#62): its determinism revision, wasmtime version and instruction set, which together
decide every output a module gives for its inputs. Only a node whose build implements that ABI
claims the workload, and the scheduler assigns it only to such a node, so a cluster that mixes
x86_64 and aarch64 machines, or two builds of felixd, never moves it to one that would run it to
other outputs. `felixd ps` says when no node that is up implements a workload's ABI; it waits
until one does. A release that raises the determinism revision or the wasmtime version is a new
ABI: before you retire the last node of the old one, check each pinned workload under the new build
(`felixd replay --diff` there) and run it again with `--abi` of the new build, which moves it
like any spec change. Upgrade every node and admission before you pin: an older node ignores the
pin and claims the workload anyway, and an older admission drops it. Unpinned workloads run on
any node, as before.

`felixd agent --label zone=b` labels a node (#100); repeat it for more, up to 15. The node adds its
instruction set as `arch` and refuses to start with `arch` given or a label it cannot take.
`felixd run --on zone=b` runs a workload only on nodes with that label; repeat it to need more,
such as `--on arch=aarch64`. Only such a node claims it and the scheduler assigns it only to one.
`felixd ps` says when no node that is up has a workload's labels; it waits until one does. To
change a node's labels, restart it with the new ones: the scheduler moves off it what no longer
fits. An upgrade keeps a workload's labels unless it names `--on` again, which replaces them all.
Labels need record level 2, so `felixd run` refuses `--on` until every node that is up runs this
build; upgrade admission too, or it drops the labels and `felixd run` exits with an error saying
the accepted spec differs.

`felixd agent --claims system` keeps a node for the control plane (#395): it claims only
the system workloads, admission, the scheduler and a NineLives name service (`names`, #465), whatever an assignment says and with or without a scheduler, and the
scheduler gives it no other workload and does not count its room for them. `felixd ps` shows
`(system)` after its id, and says so of a user workload when every node that is up claims system
workloads only; such a workload waits until a node that claims all comes up. The default is
`--claims all` (or `FELIXD_CLAIMS`). Upgrade the scheduler module along with the agents: an older
one still assigns user workloads to such a node, and other nodes claim them once
`--assignment-bound-ms` has passed.

`felixd agent --claims labelled` keeps a node for one tenant (ninelives#348): it claims only a workload whose
spec lists every `--label` the node has, each with the node's value. With `--label
trust=tenant-a`, place the tenant's workloads with `felixd run --on trust=tenant-a`; the node runs
those and nothing else, no workload that lists no labels and no system workload, and the scheduler
gives it no other. Moving the label moves the tenant: restart the node with another value, and its
workloads go to a node that has their label. `felixd ps` shows `(labelled)` after its id. The node
refuses to start with `--claims labelled` and no `--label`. Which tenant gets its own nodes, and
refusing a tenant's spec that is not placed on them, is the operator's and admission's to decide.

`felixd run --label team=payments` puts the operator's own labels on a workload's spec (#101), for
`felixd ps --label team=payments` to show only the workloads that have them; repeat either for
more. These place nothing and the workload never sees them, so they need no record level and a node
of any build runs the workload as before. An upgrade or rollback keeps them unless it names
`--label` again, which replaces them all. Changing them is a new spec record like any other, so the
holder restarts the workload from its last snapshot. They take the same keys and values as node
labels, up to 16. An older admission drops them, and `felixd run` then exits with the same error
as for `--on`.

A workload that binds effect kinds with `--effect` runs only on a node whose executor performs
every one (#71). Each node says what its executor performs in its facts and `nodes` entry, and the
scheduler assigns such a workload only to a node that performs them; this build performs
`felixd:time/now@0.1.0`. A node that lacks a kind never claims the workload, since a request of
that kind would be answered that no executor performs it and the workload's history would keep
that answer. `felixd ps` names a bound kind that no node that is up performs; the workload waits
until one does. A node from before this build says nothing of what it performs: the scheduler
gives it no workload that binds a kind, but it still claims one by first claim, as before, so
upgrade every node before you rely on this. The scheduler's choice is in its module, so upgrade
it with `felixd run --id scheduler --upgrade-at <offset> scheduler.wasm` along with the agents.

Nodes no longer write `failed` into a workload's spec (#238): the failure stays on its output
stream, where every build finds it. An older node still writes `failed` there, and every build reads
it, so a cluster mid-upgrade agrees on what failed. That write needs the node role's old grant on
`workloads`, which `felixd init` no longer gives and does not take back, printing a note while it
is held. Once every node is new, remove it with `felixctl`, using a control plane token with
`rbac.policy.manage`. Without it an older node that finds a failure keeps retrying the write while
it holds the lease, so never run an older node against a namespace a newer `init` set up.

A node on 0.1.0-preview.1 cannot read the degraded record and fails the workload as poison, so
while any such node is left, start the new agents with `--stuck-after-ms 0`. The new nodes then
retry a stuck workload for ever and write no record. Restart them without it once every node is
new.
