# Proposal: requests with answers (#457)

Status: accepted; steps 1 and 2 built (see "As built" at the end). It needs names in a spec
([#454](454-names-in-a-spec.md)). It is step 3 of
[the path](../design.md#the-path).

## The problem

A client can publish to a workload's input and can't find the answer that
belongs to its record. A workload can't ask another workload anything at all:
the only way between two of them is to read the other's whole output stream,
which has to be in the spec from the start and has no way back.

So there are two callers, and they need different things. A person, a program
outside or a gateway holds a Felix token and publishes. A workload holds
nothing, and what it does has to be on its own streams, written by its own
holder.

## Proposal

### 1. The words

A **call** is a record that asks a workload for something. An **answer** is
the output that belongs to it. The **caller** is who the platform says sent
it, never a field the sender filled in.

A call is a head and a body, in the form the web calls use: a 4-byte length,
that many bytes of JSON, and the bytes of the body.

```json
{"call": 1, "id": "01JG…", "what": "receipts:desk/file@1", "key": "ana",
 "by": 1798190400000000}
```

- `id`: 1 to 64 printable characters the caller picks, new for each thing it
  wants done and the same when it asks again.
- `what`: the interface and the function, for the workload to read.
- `key`: optional, which of the workload's things the call is about.
- `by`: the latest time the call may still be taken up, in microseconds since
  the Unix epoch.

### 2. From outside: `wl.<id>.in`

A caller with a grant publishes a call to the workload's own input stream (or
any stream a `read` name is bound to). The caller is `publisher`, which the
broker recorded. A call with no publisher is refused, so a cluster that takes
calls has to record publishers, as admission already asks.

A gateway publishes with its own token for people who have none. It puts who
it checked in the head's `as`. A workload believes `as` only from a publisher
its settings name as a gateway. The same holds for `web`, where a gateway for
the web puts what the browser sent: the method, the path, the query and some
headers.

### 3. From another workload: `wl.<id>.calls`

The asking side is an effect. A spec binds a name to a workload, and the guest
asks that name:

```json
"desk": {"ask": {"kind": "felixd:workload/call@0.1.0", "target": "receipts-desk"}}
```

1. The request is a record on the asker's `.out`, as every request is.
2. The holder of `receipts-desk` finds the workloads whose specs bind it, and
   follows their `.out` for requests to it. It copies each to a new stream of
   its own, `wl.receipts-desk.calls`, with the asker's id and the request's
   effect id. That copy is the callee's input.
3. The callee answers as in 4.
4. The asker's executor follows the callee's `.out` for the answer and writes
   it on the asker's `.resp`. The step reads it as it reads every answer.

Every stream is still written by its own workload's holder, and nobody gets a
right they don't have today, but for one more stream in the lease template.
The callee knows who asked because only that workload's holder can have
written the request. A replay of either side needs its own streams only.

The copies carry the asker's offset, and a claim on `.calls` carries the
offset reached for each asker, so a new holder copies each call once.

A type of workload that is spread over several, `orders-0` to `orders-15`, is
bound as `"target": "orders/"`, and the request's path is the number.

### 4. The answer

An output under the reserved name `answer`, with the key `<caller>/<id>`. The
caller is `p/` and the publisher or `w/` and the workload's id, with `/` and
`%` in it percent-encoded. Its payload has the same form as a call:

| `outcome` | Meaning |
|---|---|
| `answered` | The body is the result |
| `refused` | Nothing was done. `code` and `detail` say why |
| `expired` | It arrived after `by`, and nothing was done |
| `unknown` | It was taken up, and it may or may not have happened. `detail` says what was lost |

`unknown` is for a workload that asked something else on the way: a web server,
a program in a VM, a machine's power. Its own request came back `unknown`, since
the executor was lost after it may have acted, and it has nobody left to ask.
Without this outcome it would have to say `refused`, which claims that nothing
was done, or say nothing until the caller gives up.

- It is an answer like the others: written once, kept, and given again to the
  same call sent again. Sending it again doesn't find out more.
- A caller that wants the thing done after all sends a call with a new `id`. Only
  the caller knows whether doing it twice does harm.
- A workload may ask its own question again before it answers, when that is
  safe, as long as `by` allows.
- It never stands for a mistake in the workload. A step that fails is not an
  answer.

A workload that takes calls has `answers` in its spec, with how long an answer
is kept (`"answers": {"keep_s": 600}`, at most a day). The holder folds
`answer` into cache `views` as it folds a view, beside the one the spec may
name, and writes each entry with that time to live. So:

- a caller outside reads one key, `<id>/answer/<caller>/<id of the call>`, or
  watches it;
- a grant on the prefix `<id>/answer/<caller>/` lets a principal read its own
  answers and nobody else's;
- answers leave the cache by themselves. An old one folded again by a new
  holder leaves again.

### 5. Asking twice

A caller that heard nothing sends the same call again, with the same `id` and
the same `by`.

- The workload keeps the ids it has taken up, with a hash of the call, until
  the call has ended and its `by` is a minute past. The id is looked at
  first: the same call again starts nothing and says nothing, late or not,
  since its answer is, or will be, under its key. A copy sent just before
  `by` can be appended just after it, and is the same call, not a late one.
- The same id with other contents is refused as `id_reused`.
- A call whose id isn't kept and that is appended after its `by` is answered
  `expired`. So once an id is forgotten, no copy of it can be taken up.
- Times are the latest append time the workload has read, not each record's
  own. A workload with more than one input reads them merged, and each
  record's time is its own stream's, so the times can go back; an id is
  forgotten only once every later copy of the call is late. The append times
  are the broker's, and the same in every replay.
- `by` may be at most `keep_s` after the append time, or the call is refused
  as `by_too_far`. That bounds what a workload remembers.

This is kept in the guest's state, by the SDK (#458). The rules are here
because a workload without the SDK has to follow them too.

### 6. When an answer doesn't come

For a workload that asked, the outcomes mean what they mean for every effect.

- `ok`: the answer, whatever its `outcome` says. An answer `unknown` is the
  callee saying that it can't tell. The effect's own `unknown`, below, is the
  platform saying that it can't tell what the callee did. A program does the same
  about both, and the SDK gives them as one error.
- `timeout`: nothing happened, and nothing will. The executor says so only
  when it can show it: the call is not on `.calls`, a later record there has
  an append time past `by`, and `.calls` is held from its start or from a
  record appended before the request, since a copy trimmed away looks like
  one that never came. A copy made after that is expired.
- `error` 35 (`unreadable_answer`): the callee answered and the answer can't
  be read, as when it was too large for the cache and its record is gone, or
  the asker can't read the callee's output.
- `unknown`: `by` passed a few seconds ago, there is no answer, and neither of
  the above can be shown. The callee may be down, or at work.

Waiting is safe to do again, so the request gets no start record and a new
holder's executor goes on waiting. What goes wrong in one wait is that
call's alone: the executor tries again until `by` and a few seconds have
passed and then answers that call, so one callee can't hold up the asker's
other requests. On the callee's side, the holder follows each asker's
output on its own, and one it can't read is tried again alone, waiting
longer each time. An unanswered request keeps the asker's
`.out` from being trimmed, which `by` bounds. Something that takes days, such
as a person's approval, is two calls: one that starts it, and one that comes
back.

### 7. Who may ask

Admission treats a bound workload as it treats an input: it has to belong to
the same owner, or be on the policy's list of shared ones. Publishing to
`wl.<id>.in` is a Felix grant, as for any stream.

## What it costs

- **Six writes for a workload to ask another**: the request, the copy, the
  callee's merge entry, the answer, the response, the asker's merge entry.
  They follow each other, so the time is about six quorum writes and the
  hops between them. From outside it is the call, a merge entry if the
  workload has several inputs, the answer and the cache entry. Both are to be
  measured before anything promises a number.
- One more stream per workload that takes calls, and a reader on the `.out` of
  each that may ask it. A node opens one reader per stream, whatever is on it.
- Two workloads that ask each other don't block, since nothing waits inside a
  step. Handlers that wait for each other time out at `by`.
- A record level for `answers`, `.calls` and entries with a time to live.

## Alternatives

- **The asker's node publishes to the callee.** One write less, and every node
  needs the right to publish to every workload's input, which #74 has just
  taken away. The callee would have to believe a node about who asks.
- **The callee merges the askers' streams directly**, without the copy. It
  saves a write. The merge log would need sources that come and go, and the
  callee's replay would need every asker's history. If measuring says the copy
  is too slow, this is the next thing to try.
- **Core Felix request and reply, with the log written after.** Fast, and a
  crash between the two loses a call that was answered or answers one that was
  never recorded.
- **An answer stream per caller.** Streams are for workloads, and a cluster is
  planned for thousands of them, not for one per client.
- **The host remembers ids.** It would need a store in the manifest that grows
  with the call rate. The guest's state is one already, and snapshots of it
  are written in pieces.

## Not in this proposal

- The gateway for the web, and programs in VMs, which NineLives builds on
  this.
- Answers in parts. An answer is one record, up to 4 MiB.
- Finding a workload by a name that moves. A name is bound when the spec is
  written.

## Order of work

1. felixd-core: the head, the outcomes and the keys; `answers` and its view
   with a time to live.
2. A client: `felixd call <workload> <what> --key … --body …`, which publishes,
   waits and asks again. This serves people and gateways, and needs nothing
   from the rest.
3. `.calls`: finding askers, copying, the lease template's stream.
4. The executor's side: the kind, waiting, `timeout` and `unknown`.
5. The measurement, on three machines.

Tests that say it is done: the holder is killed before it answers and the
client gets one answer; the same call sent twice acts once; a callee whose own
request came back `unknown` answers `unknown`, twice if it is asked twice; one principal
can't read another's answers; one workload asks another, and the first one's
replay runs with the second one's streams deleted; the callee's holder is
killed between the copy and the merge, and the call is taken up once.

## As built

Steps 1 and 2. `felixd_core::calls` has the head (`Call`, with `as` read as
`on_behalf`, and a gateway's `as_groups` and `web`), the outcomes (`Answer`,
`unknown` among them), the shared refusal codes (`id_reused`
1, `by_too_far` 2, `malformed` 3), the caller and key forms, and
`Call::take_up`, which says whether a call appended at a time may be taken up
under `keep_s`. A spec's `answers` (`--answers-keep-s`) is record level 17.
Its holder folds `answer` outputs into `views` with a time to live, and keeps
`.out` until they are folded, as for a view.

`felixd call <workload> <what>` publishes to the workload's first input (or
`--input`), reads the answer under the token's own principal (its `sub`), and
sends the same call again every `--again-secs` until `by`. It exits 0, 2, 3 or
4 for answered, refused, expired and unknown, and 1 when nothing came back.
With `--id` it reads the answer before sending anything, and `--by` sends a
call again byte for byte.

Steps 3 and 4. A spec that takes calls merges `wl.<id>.calls` into its
input, after its response stream, at the same record level 17. The callee's
holder finds its askers in cache `workloads` and copies each call to it from
their outputs (`felixd_core::calls::copies`: a claim with each asker's
reached offset, then copies, each fenced as the response stream is). Contract
0.7 gives a copy as `input-body::call` with the asker's id; an older module
passes it over, and the worker frame protocol is 5. The asker's executor
serves `felixd:workload/call@0.1.0` as safe to do again: it waits beside the
other requests, reads the answer from cache `views`, and once `by` and 5 s
have passed settles `timeout` or `unknown` from the callee's calls stream as
6 says. A call whose `by` has passed is not copied. Admission checks a callee
as a read of its calls stream (7), and allows a non-operator to bind a prefix
target when the owner already owns a workload under that prefix or the policy
lists `wl.<prefix>-*.calls` as shared; the callee's holder enforces owner
matching on prefix bindings so another principal's workload added under the
same prefix later never copies calls from it. `felixd_core::calls::TrustedGateways`
(parsed from the `gateways` setting) and `Call::verify_gateway` enforce that
`as`, `as_groups`, and `web` are accepted only from configured gateway
publishers (refusing untrusted callers with `refused::UNTRUSTED_GATEWAY`),
wired into `felixd-sdk` (exposing verified `CallerInfo` on `Ctx`) and
`echo-calls`. The SDK keeps ids (#458) and takes `Input::Call`.

Tests: client-to-workload call with holder killed before answering and
retried copies deduplicated; trusted vs untrusted gateway settings; one
workload calls another and is answered; a new holder of the callee copies on
without copying a call again; callee holder killed between `.calls` copy and
merge takes the call up once; a late call is settled `timeout` once a later
record is on the calls stream, and a call to a workload that takes none is
`unknown`; the asker's replay checks against its own streams even with the
callee's streams and cache entries deleted.

Not yet: the grant on a caller's own cache prefix (tracked on Felix upstream,
since Felix grants cache keys one by one); and the measurement (step 5).
