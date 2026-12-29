# Record formats

The formats live in `felixd-core`, which does no I/O. Binary records start with a version byte. A
reader refuses a version it does not know, so an older felixd fails a workload whose stream holds a
newer record instead of misreading it. Integers are big endian.

The `sys.*` streams (`sys.specs`, `sys.intake`, `sys.facts`, `sys.revocations`, `sys.grants`) live in the namespace
`<namespace>.sys`; every other stream and every cache in the workload namespace.

## Output stream records

On `wl.<id>.out`. The version is 4, followed by a kind byte.

| Bytes | Field |
|---|---|
| 1 | version, 4 |
| 1 | kind: 0 for an output, 1 for a claim, 2 for an unclassed failure, 3 for a rejection, 4 for a claim under a spec, 5 for a failure, 6 for needs operator, 7 for a trim, 8 for degraded, 9 for a divergence, 10 for an effect request, 11 for a host trap, 12 for a held effect request |
| 8 | the writer's lease epoch |

An output continues with:

| Bytes | Field |
|---|---|
| 8 | input offset of the step that produced the output |
| 4 | index among that step's outputs, from 0, whatever their names |
| 1 | name length |
| name length | the output's name: 1 to 64 bytes of `a-z`, `0-9` and `-` |
| 1 | key flag, 0 or 1 |
| 4 | key length, if the flag is 1 |
| key length | the key, if the flag is 1 |
| rest | the payload the workload returned |

The name and key are the ones the workload's `step` returned ([contract.md](contract.md)). An
output whose name is not valid fails the workload instead of being written.

A claim continues with the new owner's node id, in UTF-8, to the end of the record, so a reader can
tell which node wrote each epoch. Claims written before that end after the epoch, and a reader takes
their node as unknown. A new owner appends one before it resumes, so a stale owner's next
`publish_if` is refused. A claim under a spec, which this build writes, continues with the
`sys.specs` offset (8) of the spec record the owner runs, the floor (8), then the node id as above.
The floor is the highest spec record claimed on the stream so far, this claim's own included. An
owner takes it from the last claim before its own, and from any claim it finds past the tail when
its claim is refused, so the last claim alone says whether an older spec is being run, even when
that claim's owner refused its spec. A needs-operator record after the last claim, whatever its reason, raises the floor
to its spec record too, since it can be written with no claim. No degraded, divergence or host trap record does. Kind 1 claims
still read, with no spec. `felixd check` and `felixd replay --diff` use the spec each claim names to
judge the inputs after it, passing over claims whose owner refused the spec. An agent refuses to
run a spec whose module or input differ from the one the stream's first claim names (a trim
record carries it once that claim is gone), or whose
record is below the floor. Needs-operator records before the first claim, whatever their reason, ran nothing and are passed
over when finding it. A failure, kind 5, continues with:

| Bytes | Field |
|---|---|
| 8 | the `workloads` cache version of the spec the workload failed under |
| 1 | the error class: 0 transient, 1 needs operator, 2 poison |
| rest | the reason, UTF-8, for people |

A holder appends it when the workload fails, before it writes `failed` into the spec. It is the
last record of that run: an owner of the same spec version that finds it writes `failed` into the
spec and stops. A kind 2 failure, from an older build, has no class byte and reads as poison. An
unknown class is refused.

A needs-operator record, kind 6, says that no node can run a spec record until an operator acts. It
continues with:

| Bytes | Field |
|---|---|
| 8 | the `sys.specs` offset of the spec record |
| 2 | the reason: 1 module refused, 2 module missing, 3 spec not recorded, 4 spec conflicts with the output, 5 spec stale, 6 restore out of fuel, 7 input record unreadable by this build, 8 input stream behind the workload, 9 a record the workload needs was trimmed, 10 spec not admitted, 11 restart intensity exceeded, 12 snapshot of another determinism ABI |
| rest | detail for people, UTF-8 |

A holder appends it the way it appends a failure, behind everything of earlier epochs, and then
releases the lease. A node that finds the problem before it claims claims only to write the record,
with no claim record before it. A reason this build does not know is refused when reading the
record in full, but a node checking whether to run still reads the spec record from the header and
leaves the workload alone, so an older build never runs what a newer one parked.
`felixd run` from an older build passes over such a record when it looks for what the stream
was written under, so it can still submit the spec that clears it. A node of that build does not
claim the workload while that record is last on the stream: its claim would read the record as
poison and fail the new spec, which never ran. A node that can read the record and holds the
newer spec claims as usual. Any node whose spec
names that record and that finds it last on the stream, before it claims or while claiming, leaves
the workload alone, so it is written once per workload, spec record and reason. The exception
is reason 7, which is passed over once, since a newer build may read the input: a node claims and
runs past it. One written again with only a claim between it and an earlier one of the same reason
and spec record, and no output, rejection or effect request, stays, so reason 7 is written at most
twice in a row. It is not a failure
and the spec stays `running`. A new spec record, which `felixd run` writes for any change, or
removing the workload clears it. A stale spec is never recorded, since only the node holding it
sees the problem, and a node checks for one before it records anything else. A spec record that a
node still reads as past the tail of `sys.specs` after 30 seconds is recorded as spec not recorded,
so a spec-history read lagging that long stops the workload on every node until the spec is
submitted again.

Restart intensity exceeded, reason 11, is written by a holder whose claim is the takeover past the
spec's `restart_intensity`: more than `max_takeovers` takeovers of the same spec record in a row,
that is more than `max_takeovers` + 1 claims of it with no output, rejection or trim between them, within `window_ms` of the newest one by the records'
append times ([design.md](design.md#system-records-and-errors) has the rules). Every node reads
the same records and append times, so every node reaches the same verdict for a claim. A build
that does not know reason 11 still leaves the workload alone, as for any unknown reason.

A degraded record, kind 8, says that the holder of a spec record gave up on a workload that stayed
stuck on an error, and let go of its lease. It continues with:

| Bytes | Field |
|---|---|
| 8 | the `sys.specs` offset of the spec record the holder ran |
| 1 | the error class, as in a failure: 0 transient, 1 needs operator, 2 poison |
| 1 | the length of the node id |
| node id length | the node that held the workload, UTF-8; an id past 255 bytes is cut there |
| rest | the error, UTF-8, for people |

It is an observation, not a stop. The spec stays `running` and no node leaves the workload alone
because of it. `felixd ps` shows `degraded` while it is the last record, so it lasts until the next
holder's claim record is written. It does not raise the spec floor, and kind 8 never blocks claims
whatever its class; a record that did would need a kind of its own. Another node claims after its
claim delay. While a scheduler runs and the workload is assigned to the node that gave up, the others
wait for that node for up to `--assignment-bound-ms` first, since its `nodes` entry still says it
takes work.

When it is written:

- This build writes it only with class 0. The run failed on transient errors for `--stuck-after-ms`
  with no progress in between: no new input stepped and no record appended, and no attempt that ran
  for the whole bound ([design.md](design.md#leases-and-failure-detection)). `--stuck-after-ms 0` turns it off.
- The holder appends it with `publish_if` at the tail, behind everything of earlier epochs, and then
  deletes its lease.
- It is not written over a failure record under the same spec version or later, or a needs-operator
  record for the same spec record, which it would hide from the nodes that read the last record.
- A degraded record already last for the same spec record is not written again.

How readers treat it:

- A holder whose claim never landed can write it with no claim before it, so the search for the first
  claim passes over it, as it does over needs-operator records.
- A build from before kind 8 refuses it. A node of that build that claims a workload whose last
  record is a degraded one fails the workload as poison. One that finds it as the stream's first
  record never claims and retries. A workload reading the stream needs an operator. During a rolling
  upgrade run the new build with `--stuck-after-ms 0` until no old node is left.
- A reader that reads the record in full accepts any known class and refuses an unknown one. A node
  that finds one it cannot read last on the stream does not claim the workload, as with an unreadable
  needs-operator record, and leaves it to a node of the build that wrote it. A node
  that only needs to pass over it, or to show the spec record it names, reads its version, kind and
  spec record alone.

A divergence record, kind 9, says that a holder replayed inputs the stream already had outputs
for and got a different output, so it is failing the workload as poison. It is the record to read
when a workload fails with `replayed output differs`: it names the output, the node and the build,
and the digests of both sides. It continues with:

| Bytes | Field |
|---|---|
| 8 | the `sys.specs` offset of the spec record the holder ran |
| 8 | the input offset of the output that differs, or of the last output the replay produced when the stream holds an unreadable record after it |
| 4 | the index of that output among the input's outputs |
| 1 | 1 if the replay started from a snapshot, 0 if from the initial state |
| 8 | the input offset the snapshot covers through, 0 if none |
| 1 + 0 or 32 | the sha256 of what the stream holds there, as a length byte (0 or 32) and the digest |
| 1 + 0 or 32 | the sha256 of what the holder's replay produced there, the same way |
| 1 + n | the node that found it, UTF-8; an id past 255 bytes is cut there |
| 1 + n | the contract version the workload's module implements, `0.2.0` or `0.3.0` |
| 1 + n | the wasmtime version of the build, such as `50.0.0` |
| 1 + n | the felixd version of the build |
| rest | what was found, UTF-8, for people |

The three versions are the determinism ABI: what a replay depends on besides the module and its
inputs. A replay that differs on a build whose versions differ from the ones that wrote the stream
is a different finding from one that differs on the same build. The record keeps the three strings;
the single identifier a spec pins, which `felixd abi` prints, is not in it yet
([#62](https://github.com/GetFelix/felixd/issues/62)).

Both digests are of the bytes the comparison looks at: the record's header and content, with the
writer's epoch set to 0, so the same output written by two owners has one digest. That is the
same comparison `output::same_output` makes. A digest is absent when the stream holds nothing that
compares at that place: it ended, or holds a record that does not decode. The expected
side is what the stream holds, because the stream is what other nodes and downstream workloads have
read. The actual side is what this node produced.

When it is written:

- It is written where a holder finds the difference and is about to fail the workload as poison:
  an output it replays and skips (the skipped-output check), or the records it finds where it
  appends (reconcile). The failure record that follows keeps its class, poison.
- The holder renews its lease, then appends it with `publish_if` at the tail, behind everything of
  earlier epochs, like a failure record. A node that has been deposed finds a later claim at the
  tail and writes neither it nor the failure.
- It is best effort. If it cannot be written after three tries the workload fails without it.
- It is not written over a failure record under the same spec version or later, or a needs-operator
  record for the same spec record. The same finding already last is not written again.
- A merge log that holds records its holder did not write is not recorded this way. That error is
  retried until the workload is stuck, and then recorded as degraded.

How readers treat it:

- It is an observation like a degraded record: no step produced it, so the resume fold, the
  skipped-output checks, reconcile, `felixd check`, `felixd replay` and a downstream workload pass
  over it as they pass over a claim. It does not raise the spec floor, and the search for the first
  claim passes over it.
- `felixd ps` shows it on the line after the failure while the stream still ends on it, behind the
  failure record and any other note after it, within the stream's last 8 records. `felixd replay --diff` names it when its own diff
  finds the same output differing.
- A reader that reads the record in full refuses a snapshot flag other than 0 or 1 and a digest
  length other than 0 or 32. A node that finds one it cannot read last on the stream does not
  claim the workload, as with an unreadable degraded record. A node that only needs to pass over
  it, or to show the spec record it names, reads its version, kind and spec record alone.
- A build from before kind 9 refuses it. That matters only for a workload that has already failed,
  since the failure record follows it: an old node that claims the workload after its spec is
  submitted again reads back past the failure, meets the divergence record and fails the new spec
  as poison. Old `felixd ps`, `check` and `replay` report the stream unreadable. A workload reading
  the stream needs an operator. There is no switch to stop the record being written. Finish the
  rolling upgrade before submitting a failed workload again.

A host trap record, kind 11, says that the holder of a spec record trapped at a step in a way
that can depend on the host, and let go of its lease so the step is tried once more, by another
node if one takes it first (#98). It continues with:

| Bytes | Field |
|---|---|
| 8 | the `sys.specs` offset of the spec record the holder ran |
| 8 | the step that trapped: the input offset for a workload with one input, the merge entry's for one with several |
| 1 | the length of the node id |
| node id length | the node that trapped, UTF-8; an id past 255 bytes is cut there |
| rest | the trap, UTF-8, for people |

Only a stack overflow counts as such a trap: how deep a stack goes depends on the build and the
instruction set, so another node may get past it. A guest panic or running out of fuel depends only
on the inputs, and is poison at once ([design.md](design.md#determinism)).

When it is written:

- The holder traps at a step and finds no host trap record for that step and spec record after the
  last record a step produced. It appends one with `publish_if` at the tail, behind everything of
  earlier epochs, deletes its lease and waits `--degraded-backoff-ms` before it claims the workload
  again, so another node's claim usually comes first. On a cluster of one node, the same node tries
  again after the wait.
- A holder that traps at the same step and finds such a record fails the workload as poison, naming
  the node that trapped first. The record it found stays.
- A step's records come before any trap at a later step, since outputs are appended as each step
  ends, so the search back stops at the first output, rejection or effect request it meets.
- It is not written over a failure record under the same spec version or later, or a needs-operator
  record for the same spec record. The same trap already last is not written again. A degraded
  record last does not stand in for it.
- A spec with no recorded spec record has nowhere to count the trap, so it fails as poison as before.

How readers treat it:

- It is an observation like a degraded record: no step produced it, so the resume fold, the
  skipped-output checks, reconcile, `felixd check`, `felixd replay` and a downstream workload pass
  over it as they pass over a claim. It does not raise the spec floor, and the search for the first
  claim passes over it.
- `felixd ps` shows it as `degraded (host trap at step N, retried once)` while it is the last
  record, until the next holder's claim. `felixd_degraded_total{class="poison"}` counts the release.
- A build from before kind 11 refuses it. A node of that build that claims the workload while the
  record is last fails it as poison, which is what that build does with the trap anyway. A workload
  reading the stream needs an operator. So a holder writes it only while every node that is up reads
  record level 1 or more (#65). While one reads below, as a build from before levels does, the
  holder fails the workload as poison at the first trap and names that node.

A rejection says the workload's `step` returned `reject` for an input and carried on. It continues with:

| Bytes | Field |
|---|---|
| 8 | input offset of the rejected input |
| 4 | index, always 0 |
| 4 | the error code |
| rest | detail for people |

An effect request, kind 10, is one of a step's outputs that asks for an effect (#71). It continues
with:

| Bytes | Field |
|---|---|
| 8 | input offset of the step that produced it |
| 4 | index among that step's outputs, from 0, counted with its other outputs |
| 1 | kind length |
| kind length | the effect kind: a versioned interface, `namespace:package/interface@version`, such as `felixd:http/fetch@0.1.0` |
| 1 | credential length, 0 for none |
| credential length | the name of the credential the executor resolves: 1 to 64 bytes of `a-z`, `0-9` and `-`. Never a secret |
| rest | the body the workload returned |

Its input offset, index and epoch are the effect's id, which an executor passes on as the
idempotency key. A step may ask only for kinds and credentials its spec binds; any other request
fails the workload as a contract failure. No spec binds any yet, and no executor answers, so this
build writes none ([design.md](design.md#effects)). A build from before kind 10 refuses it, as it
does any kind it does not know.

An addressed request, kind 13, is a request that names what it acts on, its key, or both (workload
contract 0.4). After the credential it has:

| Bytes | Field |
|---|---|
| 1 | target length, 0 for none |
| target length | what the call acts on, such as `vm/7f3c`: 1 to 255 bytes of printable ASCII, no spaces |
| 1 | key length, 0 for none |
| key length | what the target deduplicates on in place of the effect id: 1 to 255 bytes of printable ASCII, no spaces |
| rest | the body the workload returned |

At least one of the two is set; a request with neither is kind 10. The call to an executor service
carries the target, and the key as `namespace/workload/key:<key>` in place of the effect id, so a
request the workload asks for again after `unknown` names the same key. Kind 14 is an addressed
request that is held, as kind 12 is a held request. A build below record level 10 refuses both, so a
spec whose module is on contract 0.4 and binds effects needs level 10: `felixd run` refuses it while
a node that is up reads below, and a node below leaves the workload.

A held request, kind 12, is a request asked for at the spec's bound on outstanding requests
(`effects.max_outstanding`, #71). Its body is a request's, byte for byte. It is matched and compared
like a request, and a step that asks for it again must hold it again. The executor never performs it:
it answers it `held` with no start. A build from before kind 12 refuses it, so upgrade every node
before you set a bound.

A rejection is that input's only output. The resume fold, the skipped-output checks, reconcile and
`felixd check` match it by `(input offset, index)` and compare it exactly like an output, so a
stream with a rejection where a replay produces an output, or the other way round, diverges. Effect requests are matched and compared the same way. They
pass over claims, failures, needs-operator, trim, degraded, divergence and host trap records. A workload whose input is another workload's output stream reads only
the outputs addressed to one name, `out`, and passes over these, rejections, effect requests and outputs of
other names (`output::addressed_to`). Its step gets the output's key and payload, not the record. It
decides by the version and kind bytes and reads the body of outputs only, so a failure, needs-operator,
degraded, divergence or host trap record with a class, reason or field this build does not know is still passed over. A
version or kind it does not know is refused, never skipped: the reader cannot tell whether it holds
an input, so the workload is recorded as needing an operator (reason 7), and upgrading the node
fixes it. That includes kinds 5 and 6 read by a build from before them, kind 8 read by a build from
before it, and kind 9 read by a build from before that, so upgrade every node before a workload can
write them. `--stuck-after-ms 0` stops the new build writing kind 8; nothing stops kind 9, which is
written only for a workload that is failing. An output that does not decode is poison.

A trim, kind 7, names the floors below which this workload's resume reads nothing
([design.md](design.md#retention)). `felixd check --from-snapshot` starts after the snapshot the last one names (by default only once the `.out` head is deleted), and
`felixd replay` reads from the start while the records are there. Its holder appends it after a snapshot of its own
when the spec sets `keep_snapshots`, with `publish_if` at the tail like an output, and only once it has landed
deletes `.snap` and the merge log below the snapshot and merge log floors. The scheduler's holder also
deletes `sys.facts` below the floor for that input. The holder then deletes its `.out` and its inputs
too, but each only below the lowest floor of every workload that reads it, found from those workloads'
own trim records. It continues with:

| Bytes | Field |
|---|---|
| 8 | the `.snap` offset of the oldest kept snapshot |
| 8 | that snapshot's step: its input offset, or merge log offset with several inputs |
| 8 | the `.snap` floor: the lowest offset a kept snapshot's manifest or chunks sit at |
| 8 | the merge log floor, the step's own entry, kept for its `next`; 0 with one input |
| 2 | input count |
| 8 each | per input, in the spec's order, this workload's floor: the record the step read with one input; the entry's `next`, lowered to the entry's own record, with several |

The body may end there, or continue with what a deleted head of `.out` would take with it:

| Bytes | Field |
|---|---|
| 1 | flags: 1 if a first spec follows, 2 if a claimed spec follows, 3 for both; no other value |
| 8 | the first spec: the `sys.specs` offset the stream's first claim names, copied unchanged from the trim before it. Present only with flag 1 |
| 8 | the claimed spec: the highest spec record claimed on the stream up to this record, the floor a claim written here would carry. Present only with flag 2 |

A body that ends at the floors carries neither. The first trim writes the first spec, read from the
first claim, and every later trim copies it; the claimed spec is read from the stream at each trim.
A flags byte of 0 or above 3, and bytes past the fields the flags name, are refused, so a later layout is not misread as this one. Readers pass over a trim like a claim, and only its epoch is checked, apart from the two
uses of these fields:

- The first spec says what module and input the stream was written under once the first claim is
  gone: the oldest record Felix keeps may then be a trim, or an output with a trim after it, and the
  reader takes the first claim or trim it finds there (see "Spec lineage" in
  [design.md](design.md#retention)). Every claim's spec has the first claim's module and input,
  because an owner refuses one that differs.
- The claimed spec stands in for the last claim when a reader walks back from the tail for the highest
  spec claimed, so a stale node is still refused when the claims are gone.

A holder that finds a trim whose floors are not yet deleted, as after a crash, deletes then. An input
floor is one reader's: a stream shared with other readers is deleted only below the lowest of their
floors, and a reader with no trim record counts as 0 ([design.md](design.md#streams-other-workloads-read)).
A trim record only says what to keep; it has no field for what was deleted, so deleting changes no
format. Felix's own trim of `.out` lands as a record at its tail that readers are not given.

A version 3 record has the same layout without a name or key in an output, and no rejections. Its
outputs read as name `out` with no key. A version 2 record is an output with no kind byte: version,
input offset (8), index (4), epoch (8), payload. Both still read.

## Snapshot records

On `wl.<id>.snap`, and on `wl.<id>.arch`, the archive (#76), which holds the same records: each
archived snapshot is version 3, with a chunk record for every chunk its manifest names, then the
manifest and, for a spec with `render`, its rendering, then a stamp. It never names a chunk an earlier archived
snapshot holds, so the archive is trimmed at its head with nothing else to check. A version 3 snapshot is chunk records followed by one manifest record, each
`version (1) | kind (1) | epoch (8) | body`.

| Kind | Body |
|---|---|
| 0, chunk | sha256 of the bytes (32), the bytes |
| 1, manifest | input offset (8), output tail (8), chunk count (4), then per chunk its sha256 (32) and the offset (8) on `.snap` of a chunk record holding it, then the effect requests outstanding (8) when there are any or an ABI follows, then for a pinned workload the determinism ABI's length (1) and bytes |
| 3, rendering | input offset (8), then what the workload's `inspect` returned for that state, as UTF-8 |
| 4, stamp | input offset (8), then when that input was appended (8), in microseconds since the Unix epoch |
| 5, keyed manifest | as a manifest, but per chunk its sha256 (32) and its keyed address (32) in the `chunks` cache instead of an offset. Only on the archive |

The input offset is the last input the state includes, and the output tail is the output stream's
next offset when the snapshot was taken. The count of effect requests outstanding (#71), asked for,
not held and not yet answered by a response the workload has stepped, is written only when it is
not 0, so a manifest without it reads the same in a build from before it. A restore carries it on,
so the bound on outstanding requests holds the same requests on every replay. A build from before it
refuses a manifest that ends with it as trailing bytes. A pinned workload's manifest also names
the determinism ABI it ran under (#62), 1 to 64 printable ASCII bytes after the count, which is then
written even when it is 0. An unpinned workload's manifest has none and reads the same in a build
from before it; a build from before it refuses a pinned workload's manifest, which only a node of
the pinned ABI, and so of a build with the pin, writes or restores. A node does not restore a
manifest of another ABI with outputs past it, see [design](design.md#determinism). Only a manifest is a snapshot: chunks without one are
ignored, and `felixd check` checks only manifests. A manifest may name chunk records written for an
earlier snapshot. `snapshot::plan` takes the previous manifest and the new chunks and says which
chunks to write; a chunk the previous manifest holds, or one already in this snapshot, is referenced
instead. Reading a chunk back checks its bytes against the hash the manifest names
(`snapshot::read_chunk`). A snapshot has at most 65,536 chunks of at most 4 MiB.

A rendering (#76) is written only for a spec with `render`, right after the manifest of the state
it renders, in the same write, with the same epoch and input offset: `felixd at` reads the record
after a manifest as its rendering only when all three match. A snapshot that could not be rendered,
or whose rendering was longer than 4 MiB, has none. A rendering is not a snapshot and is passed over
like a chunk. It needs record level 3: a build below it refuses the kind.

A stamp (#76) is written only on the archive, after the manifest of an archived snapshot and its
rendering, in the same write, with the same epoch and input offset. It records when the last input
the state includes was appended, so `felixd at --to` a time can be answered from the archive after
Felix has deleted the inputs that showed it. A snapshot whose holder had no time for its last input
has none. A stamp is not a snapshot and is passed over like a chunk. It needs record level 11, as
the archive does.

A keyed manifest (#77) is a snapshot like a manifest, written only on the archive. Its chunks are
not on the stream but in the namespace's `chunks` cache, each under its HMAC-SHA256 address keyed
with the namespace's chunk secret, so the archive holds only manifests, renderings and stamps, and a
chunk two archived snapshots share is stored once. A reader fetches each chunk by its address and
checks it against the sha256 the manifest names. The holder writes one only when the namespace has
a chunk secret and every node that is up reads record level 15; otherwise it copies the chunks onto
the archive as before. `felixd gc --modules` keeps a chunk while a manifest on a workload's archive
names it.

A version 2 record is a whole snapshot and reads as one chunk:

| Bytes | Field |
|---|---|
| 1 | version, 2 |
| 8 | offset of the last input the state includes |
| 8 | the output stream's next offset when the snapshot was taken |
| 8 | the writer's lease epoch |
| rest | what the workload's `snapshot` returned |

A version 1 record has no epoch field and reads as epoch 0. This build writes version 3 snapshots
and restores and replays all three.

An owner writes a snapshot's new chunks with `publish_if` at the snapshot stream's tail, as many to a
write as fit in 8 MiB, and the manifest last, in the same write as the last chunks when it fits.
Each write checks the records it finds past the tail as before, so the fence and the superseded check
are unchanged. Chunks that land without their manifest, after a crash or a partial batch, are never
read. A new owner reads back from the tail for the last manifest or version 2 record, passing over
chunks, reads the chunks it names and checks each hash; a mismatch fails the workload.

## Merge log records

On `wl.<id>.merge`, for a workload with several inputs or one that binds effects, whose response
stream is merged in as its last input ([Response records](#response-records)). It records the order the lease holder chose
to step their records in. Each record is `version (1) | kind (1) | epoch (8) | body`, version 1.

| Kind | Body |
|---|---|
| 0, entry | input (2), offset (8), timestamp (8), next |
| 1, claim | next, then the holder's node id in UTF-8 to the end of the record |

An entry names one record: the input's position in the spec's `inputs`, the record's offset on that
input and its append time in microseconds. `next` is a count (2) followed by that many offsets (8),
one per input: the offset after the last record of that input merged so far. The last record alone
says where each input carries on, however long one has been idle. A reader refuses another version
or kind; an agent that finds one records the workload as needing an operator (reason 7).

The entry's offset on the merge log is the step's offset. Outputs, rejections and snapshots name
it where a one-input workload's name the input offset, so the resume fold, reconcile, `felixd
check` and `felixd replay` work on merge log offsets unchanged. The step is given the record's own
input stream, offset and append time, read from the entry, so a replay passes exactly what the live
step got.

The log is fenced like the output stream. A holder appends a claim after its claim on `.out` has
landed and before it merges anything, at the tail it reads, once it has checked that the last record
there is from an epoch no later than its own. A later epoch means it stops. Its claim carries `next`
from the record before it. Every append after that is a `publish_if` at the tail it expects, of at most as many entries
as fit in 8 MiB (`merge::entries_per_write`), so a long gap read back after a dropped delivery goes
out in several writes rather than one Felix would refuse on every retry. A stale holder's append
is refused once the claim is on. A refused append reads the records past the
tail: its own, whose answer was lost, are taken as written, and one from a later epoch ends the run.

Entries an earlier holder appended before the claim stay. Every record of every input appears once,
in its input's order, and `felixd check` reports one merged twice, out of order, missing from its
input or passed over, an entry whose append time is not its record's, an entry of an epoch whose
claim is not the last claim before it, a `next` that does not follow from the entries before it,
and an epoch that goes backwards. With `--complete` it also reports records no entry names yet.

## Response records

On `wl.<id>.resp`, for a workload whose spec binds effects (#71). Each answers one of the workload's
effect requests. Each record is `version (1) | kind (1) | epoch (8) | body`, version 1, where
`epoch` is the lease epoch of the holder whose executor wrote it.

| Kind | Body |
|---|---|
| 0, response | request input offset (8), request index (4), request epoch (8), outcome (1), outcome body |
| 1, claim | node id, UTF-8, to the end of the record |
| 2, start | request input offset (8), request index (4), request epoch (8) |
| 3, start at a service | request input offset (8), request index (4), request epoch (8), deadline (8), kind length (1), kind, the key the request names, UTF-8, to the end of the record (empty when it names none) |

The first three fields are the request's id: the header and epoch of the request record (kind 10 on
`.out`). The outcomes are `ok` (0) with the result's bytes to the end of the record, `error` (1)
with a code (4) and UTF-8 detail to the end, `timeout` (2), `unknown` (3), `backpressure` (4) and
`held` (5), the last four with nothing after them, and `fired` (6) with a time (8). `held` answers a
held request (kind 12 on `.out`) and is given to the workload as `backpressure`. Unlike the other
outcomes it answers no outstanding request, so it frees no place under the bound. `fired` answers the
request that set the workload's alarm (#456) once it came due, with the time it fired in microseconds
since the Unix epoch, and is given to the workload as `ok` with that time as 8 bytes big endian. An
alarm is never outstanding, so `fired` frees no place either. A step at a firing whose request is not
the one that set the alarm in force is no step: the firing crossed a step that replaced or cleared
the alarm. A build below level 16 does not read `fired`. A reader refuses another version or kind, and an agent that
finds one records the workload as needing an operator (reason 7); an unknown outcome or detail that
is not UTF-8 is poison.

The response stream is the last of the workload's sources: a spec that binds effects merges it in
after its inputs, through the merge log, even with one input. A step at a response is given the
response and no record. Binding the first effect, or dropping the last, changes how steps are
numbered, so it is refused once the workload has written anything, as a change of inputs is.

The holder's executor writes the stream, fenced as the merge log is. Before it answers anything it
appends a claim at the tail it read, once the last record there is from no later epoch, unless its
own claim is already last; every response after that is a `publish_if` at the tail it expects, so
a stale holder's executor is refused once a later claim is on, and stops when it reads a later
epoch. A step at a claim or a start is no step. The executor appends a start for a request before
it performs it, and the response after. On a claim it reads the stream for the requests already
answered and those started and not answered, and answers each of the second `unknown`: its executor
was lost and may have acted. Then it reads the output stream from the oldest record Felix holds and
performs every request with no start, in the order they were written, so a request is performed at
most once. A kind safe to perform again, `felixd:time/now@0.1.0`, gets no start: one whose executor
was lost before its response has neither, and the next executor performs it again and answers it as
usual. A start an older build wrote for one is still answered `unknown`.
A start for a call to an executor service (#382) is kind 3, which also names the kind and the
latest time the service may start it, in microseconds since the Unix epoch, and the key the
request names (kind 13 on `.out`), if any; the holder writes it only while every node that is up
reads level 9, and kind 2 otherwise. A claim that answers lost requests fences the services their
kind 3 starts name, and every service when one is kind 2. It then settles each such lost call with
its service once the deadline has passed, sending the call's key: `timeout` when the service never
started it, what came of it when it did, `unknown` when it cannot tell or cannot be reached.

## Dead letters

On `wl.<id>.dead`, the inputs `felixd run --skip` passed over (#98), each copied there before the
spec that skips it is written. Each record is `version (1) | step (8) | source offset (8) | source
length (2) | source | payload`, version 1, integers big endian: the skipped step (the input's offset,
or the merge log's for a workload with several inputs), the stream and offset the input was read
from, and its payload as Felix holds it. Running the same skip again writes no second record for a
step already there. No node reads the stream.

## Spec records

On `sys.specs`, one shard. Each record is JSON: `format` (1), `id`, the workload id, and `spec`, a
workload spec as below with `state` `running` or `stopped`. A reader refuses another format. The
record's offset is the spec's version, so a later record for an id supersedes an earlier one and
the stream is the spec history. Records are never rewritten; `failed` stays in the cache.

A record that admission's projector wrote also has `admitted`, the `wl.admission.out` offset of
the decision that accepted it. Once a record for `admission` is on the stream, `felixd init`'s
marker, a node runs a record of any other workload, earlier or later, only if `admitted` names a decision accepting that workload and
exactly that spec; otherwise the spec needs an operator with reason `spec_unadmitted` (code 10),
which is logged and counted but not written to the output stream. So is a record whose decision is
older than one an earlier record of the same workload names, and one whose decision Felix no
longer holds. A record older than one a later record of the workload names is not run either, and
is retried, since `workloads` may lag a record just appended. Records of the system workloads,
`admission`, `scheduler` and `names` (#465), need no decision. Only records whose own decision verifies count. A
record naming a decision past the tail is read again on the next check, since the decision may yet
be written.

A record with `skipped` set to `true` (absent otherwise) is a skip record: the projector passed
over the accepted decision it names for good, because its module did not match. It is not a
version of the spec: nodes refuse to run it, the scheduler and the spec history pass over it, and
it counts only toward the projector's progress, which is the newest decision any verified record
names. Nodes read `sys.specs` from offset 0, so it must
never be trimmed. A record that does not decode
counts as admission's, so a node fails closed on one from a newer build.

## Requests and decisions

Requests are on `sys.intake`, one shard. Each is JSON: `format` (1), `id`, the workload id, `spec`,
a workload spec as below with no `record` or `failure`, `module_bytes`, the module's length, and
`replication_factor`. Who asked is not in the payload, which a publisher can fill with anything:
admission reads it from the record's publisher, the principal the broker authenticated the write
from, which a broker stores only when it is set to (`FELIX_RECORD_PUBLISHERS=true`, or the
`publisher_principal` fleet feature in a cluster).

A typed request is JSON too: `format` (2), `type`, `publisher:resource/action@major` such as
`ninelives:vm/create@1`, `key`, the resource it is about, and `body`, which the type's rule in the
admission module reads ([typed requests](proposals/typed-requests.md)). `if` is left out, or holds
the `request` of the latest decision about the key that the person asking had seen: the request is
then refused as `changed_since` when a later one about the key was accepted. A copy of the tenant's
rules ([The tenant's rules](#the-tenants-rules)) or a revocation ([Revocations](#revocations))
may be on `sys.intake` too; admission takes them only from a copier it is told to trust.

Admission's outputs on `wl.admission.out` are ordinary output records under the name `out`, keyed
by the workload id (no key for a request that did not decode). Each payload is JSON: `format` (1),
`request`, the `sys.intake` offset it answers, `id`, `requester`, the request's publisher, `reads`,
the record level the deciding module's build reads (#65), and `outcome`. `requester` is left out
when the broker recorded none, and in decisions written before requesters were recorded, which read
the same way. `reads` is left out by a module from before it, which reads level 1 at most.
`owned_inputs` lists the inputs of an accepted spec it may read only because their workload has
the spec's owner, which the node checks against the recorded owners before recording the spec; it
is left out when there are none, and by a module from before it. `namespace` names the namespace
the workload of an `accepted` or `stopped` decision runs in, where it isn't admission's own: an
admission whose policy decides for other namespaces too (NineLives' decision 0036). Its spec is
recorded there, and only that namespace's nodes run it. It is left out for admission's own, and
needs level 20:

- `accepted`, with `spec`, `module_bytes` and `replication_factor` as asked.
- `granted`, a typed request accepted, with its `type`, `key` and `body`. Its `id` is
  `<resource>/<key>`, and the output is keyed by it. A type's rule may accept a request with
  items, such as the workloads of an app: after the request's own decision comes one for each, in
  order, `accepted` or `granted` as if it had been asked for alone, with the same `request`. A
  reader of such a decision needs to know nothing of the request it came with.
- `stopped`, a running workload stopped because a revocation took away a grant its owner needs
  to read an input (#394), with `principal`, the principal revoked or `*`, `seq`, the
  revocation's position in Felix's feed, and `detail`, for people. `request` is the `sys.intake`
  offset of the revocation's last record, and `requester` the copier that put it there. One
  revocation can stop several workloads, one decision each. The projector records the
  workload's spec in force with state `stopped`, naming the decision, which admits only a
  stopped spec of that workload.
- `rejected`, with `reason`, `detail`, for people, and, where the reason is `refused`, `word`: what
  the type's rule calls it, such as `exists`, for programs. A request is refused if one of its
  items would be, with the item's reason and word and its name in `detail`, and then none of the
  items is decided. A request has at most 64 items, whose workloads read at most 256 streams
  together. Reasons and their codes: `unreadable` (1),
  `invalid_id` (2), `reserved` (3), `invalid_inputs` (4), `invalid_spec` (5), `over_limit` (6),
  `module_too_large` (7), `no_requester` (8, the broker recorded no publisher for the request),
  `not_permitted` (9, the policy lists who may ask and the requester is not on it) and
  `effect_not_allowed` (10, the spec binds an effect kind or credential the policy does not list),
  `not_owner` (11, the workload is owned by another principal and the requester is not an
  operator the policy lists), `not_reader` (12, the spec reads a stream its owner may not have
  it read: another principal's workload stream, or one the policy does not list as shared),
  `name_not_allowed` (13, a name of the spec is bound to a target or a credential the policy does not
  list with that kind), `unknown_type` (14, a typed request of a type the module has no rule for),
  `no_grant` (15, the requester does not hold the type's grant on the request's object in
  admission's copy of the tenant's rules, or admission has no copy) and `refused` (16, the type's
  rule refused it).
  A reader of an older build reads a reason it does not know as a rejection with code 0.

Every request gets a decision, the first one with its offset, and only an accepted request with
items gets more. A copy of the rules or a revocation from a copier gets
none, or a `stopped` decision for each workload it stops. A reader refuses another format. A
felixd before typed requests cannot read a `granted` or `stopped` decision, and its projector stops
at one, so nodes are upgraded before admission's module.

## Revocations

Felix's revocations of the tenant's principals are on `sys.revocations`, one shard, copied there by
the node holding admission's lease (#394). Each is JSON: `format` (1), `seq`, its position in
Felix's feed, `principal`, as a token's `sub` names it, or `*` for every principal, `revoked_at`,
the cutoff in seconds since the epoch, `grants`, the rules that reached the principal when it was
copied, each with `subject`, `object` and `action`, and `assignments`, the role assignments they
reached it by, each with `user` and `role`. When these do not fit 4 MiB they are split over several
records that repeat the rest, `part` 1 to `parts`; one that fits is `part` 1 of 1. After a set cut
short, the next holder writes the whole set again from `part` 1, and the part it had counts for
nothing.

## The tenant's rules

Copies of the tenant's Felix rules are on `sys.grants`, one shard, written by the node holding
admission's lease whenever they differ from the last whole copy there. Each record is JSON:
`format` (1), `tenant` and `namespace`, which a rule's object names, `hash`, the sha256 of the
whole copy in hex, the same in each of its records, `grants`, each with `subject`, `object` and
`action`, and `assignments`, each with `user` and `role`, both sorted and without repeats. A copy
that does not fit 64 KiB is split, `part` 1 to `parts`; one cut short is written again whole.

The copier hands each copy to admission on `sys.intake` after it is on `sys.grants`, with `at`,
the offset its last part landed at there (left out on `sys.grants` itself, and not part of
`hash`). Admission puts together the parts of each copy, named by `hash` and `at`, though records
of up to four copies interleave, and keeps a whole copy only if its `at` is later than the one it
has. Revocations it is handed are split at 64 KiB too, so admission reads any record within a
step.

## Node facts and assignments

Node facts are on `sys.facts`, one shard, and are the scheduler's second input. Each is
`{"format": 1, "value": ...}` with `node`, the node's id, `every_ms`, how often it appends one when
nothing changes, `max_workloads`, `held`, how many workloads it holds, `holding`, their ids (at most
`max_workloads`, left out when empty), and the booleans `draining`, `blocked` (it cannot read
its drain mark) and `returning` (it drains with `--return`, left out when false), `drained`, while
`returning`, the ids of the workloads it let go since the mark was set and no longer holds (at
most `max_workloads` with `holding`, left out when empty), `leaves`, the ids of workloads it met
a record on whose version or kind its build does not know while a node whose build reads more was
up, or whose next input runs under a determinism ABI its build does not implement, which the
scheduler gives to other nodes (at most `max_workloads` with `holding` and
`drained`, left out when empty), and `relist`, a nonce the node sends after it starts and after each lift of its
drain, while not draining, until it has read the scheduler's answer (left out when 0),
`assignments`, the next `wl.scheduler.out` offset the node has not read (left out until it has
read the scheduler's output once; it never goes down within one agent process), and `held_at`, an
object from each held workload whose claim is on its output stream to `{"spec", "epoch"}`, the
`sys.specs` offset of the spec record and the epoch that claim names (left out when empty),
`abi`, the determinism ABI its build implements (#62), and `serves`, a sorted list of the effect
kinds its executor performs (#71, left out when empty), and `labels`, an object from each of the
node's labels to its value, `arch` among them (#100, left out when empty), and `resources`,
`{"cores", "memory_bytes"}`, the threads the agent may run at once and the bytes of memory it may
use, read when it starts and limited by its cgroup (each left out when not known, and the object
when both are), and `machine`, as in its `nodes` entry (#82, left out when not known), and `reads`, the record
level its build reads (#65, left out by a build before it). Those after `max_workloads` default to 0,
empty, false and not known. A fact without `abi` is given no workload pinned to an ABI, and one
without `serves` no workload that binds an effect kind, and one without `labels` no workload
placed on labels. A fact with `reads` is given no workload whose spec's `reads` is higher; one
without is held back from none, since it is from a build before facts said a level, and
`felixd run` checks the levels of the nodes that are up before it writes a spec. A fact with `memory_bytes` is given work only while the memory caps of what the
node holds and is assigned fit in it; one without is limited by `max_workloads` alone, so
`resources` needs no record level: a scheduler that does not read it only places more freely.
The scheduler places a group's members on machines no other member of it uses while one with room
does; a fact without `machine` shares a machine with none, so it needs no record level either. A
spec's group may name a node label key in `spread`, and the scheduler then places members first on
nodes whose value for that label no other member's node has, then off the machines the others use;
a node without the label shares no value. `spread` is left out when the group has none, and needs
no record level: a scheduler that does not read it spreads over machines alone. A fact with
`claims` `"system"` is given only the system workloads, and its room is not counted for any
other workload (#395), and one with `"labelled"` only a workload whose spec lists every label of
the node's, `arch` aside (ninelives#348); `claims` is left out when it is `"all"`. It needs no record level: the node
claims nothing else whatever it is assigned, and a scheduler that does not read it only assigns
user workloads there that other nodes claim once `--assignment-bound-ms` has passed. The
scheduler reads neither `assignments`, `held_at` nor `cores`. Reading further into `wl.scheduler.out` alone does not make a node
append a fact.
A record on `sys.facts` with `format` 2 is a change fact: what the holder of a workload says about the
`change` its spec asks for. Its `value` has `workload`, `record`, the `sys.specs` offset of the spec
record with the change, `epoch`, the holder's, and either `ready`, the input the change can start at,
which nothing steps before a later spec settles it, or `refused`, why it cannot, in at most 4 KiB. The
holder appends it again every 10 s while it waits. The scheduler passes over it.

An agent appends a node fact every `--facts-every-ms` while the `scheduler` workload runs (or while it has a group member to hold or claim), and within half
a second of a change. The scheduler counts a node as gone once the latest `sys.facts` append time
is more than three of the node's `every_ms` past its last fact, and forgets it after thirty. A gap
in which no node's fact lands for longer than three intervals counts as silence, not toward
forgetting. An agent none of whose facts has landed for ten intervals releases its group members
(see [design](design.md#placement)).

The scheduler's outputs on `wl.scheduler.out` are ordinary output records under the name `out`.
Each payload is `{"format": 1, "value": ...}` with `specs`, the next `sys.specs` offset it has not
stepped, and `kind`:

- `assign`, keyed by the workload id, with `workload` and `node`, the node it should run on.
  `node` is left out once the workload no longer runs.
- `table`, with no key, with `assignments`, an object from workload id to node. It replaces every
  assignment before it. One is written at each tick: the first `sys.facts` record, and then the
  first one whose append time crosses a multiple of ten minutes past the largest fact time seen.
  Spec records never tick.
- `group`, with no key, with `group`, a group's name, and `members`, an object from member id to
  node. It places every member in one record; an empty `members` withdraws the group's placement.
  A group's members are never in `assign` records or in `table`'s `assignments`. An older agent
  cannot decode it and passes over it.
- `return`, keyed by the workload id, with `workload` and `node`: the workload goes back to a
  node drained with `--return` (#82), or moves there at a tick to even out load (#100). It assigns
  like `assign`, and the node holding the workload releases it once `node` is ready to claim. An
  older agent cannot decode it and passes over it.
- `progress`, with no key: a spec record that changed no assignment.
- `relisted`, with no key, with `node` and `relist`: the scheduler stepped that node's fact
  carrying that nonce, which did not say draining. It is the last output of that step, so a reader
  that has it has every output of every step up to that fact. An older agent cannot decode it and
  passes over it.

`table` also carries `returning`, the ids of the workloads whose return or move is under way, left out
when empty, and `groups`, an object from group name to its `members` object, left out when
empty; like `assignments` it replaces every group record before it.

A reader starts at the latest table and folds what follows; the last word on a workload is in
force, and its offset is what `felixd ps` shows after the node. A running workload with no
assignment whose spec record is below `specs` was left unassigned on purpose, for want of room.

## Placement records

`wl.<id>.placed`, one shard, holds at least one record per claim, appended by the holder right after its
claim lands on `wl.<id>.out`. Each is `{"format": 1, "value": ...}` with `epoch`, the claim's
epoch, and `placed`:

- `assigned`, with `assignment`, the `wl.scheduler.out` offset of the latest record in the
  claimer's view that put the workload on this node (an `assign`, a `group` record placing its
  group, or the `table` it started from), and `scheduler_epoch`, the epoch of the scheduler holder that wrote it.
- `first-claim`, with `reason`: `scheduler`, `group-bound`, `no-scheduler`, `unreadable`, `unassigned`,
  `assignee-unavailable`, `grace` or `bound` ([Placement rules](design.md#one-placement-authority-per-workload)).

```json
{"format": 1, "value": {"epoch": 7, "placed": "assigned", "assignment": 912, "scheduler_epoch": 3}}
{"format": 1, "value": {"epoch": 8, "placed": "first-claim", "reason": "assignee-unavailable"}}
```

The record is the holder's view when it decided to claim. A claim taken only to record that the
workload needs an operator gets none. The append is a plain publish, retried until it lands or the
lease is lost, so a lost acknowledgement followed by a retry leaves two records for one epoch;
`felixd check` and `felixd ps` accept that. A claim with no record
is `unknown` in `ps`; a record whose epoch names no claim on `.out` is a `felixd check` finding.
With `keep_snapshots`, the holder trims the stream's head after each trim of `.out`, below the first
record from the epoch of the first record `.out` keeps.
A reader refuses another format, but ignores a reason or a kind of `placed` it does not know, so a
newer build can add them under format 1: `ps` shows such a record plainly and `check` does not
report it.

## Caches

Values in `workloads`, `leases`, `epochs`, `nodes` and `drains` are JSON of the form
`{"format": 1, "value": ...}`, each with its own format number. A reader refuses a format it does
not know. The value sits under its own key so that a build from before formats, which reads the
fields at the top, refuses it instead of reading what it can. A value with no `format` is from such
a build and still reads.

- A workload spec has `module` (hex sha256), `input` or `inputs`, `output`, `snapshot_every` (default 1000),
  `snapshot_every_ms` (absent unless set), `snapshot_every_fuel` (absent unless set), `keep_snapshots` (absent unless set: keep every snapshot), `state` (`running`, `stopped` or `failed`) and `limits`, with `fuel_per_call` (default 50,000,000),
  `max_memory_bytes` (default 64 MiB) and `snapshot_fuel` (default 500,000,000, for a whole
  snapshot or restore; a snapshot that runs out is skipped, a restore that runs out
needs an operator). A spec without `limits` gets the defaults. A spec that binds effects has
  `effects`, with `kinds`, a sorted list of versioned interfaces such as `felixd:http/fetch@0.1.0`,
  and `credentials`, a sorted list of names, each left out when empty; a spec that binds none
  has no `effects` and reads and compares as it did before (#97). A spec that skips steps has
  `skips`, a sorted list of step offsets every node, `check` and `replay` pass over unread (#98);
  absent when it skips none. A spec placed on node labels has `on`, an object from each label's
  key to its value, every one of which a node must have to run it (#100); absent when it lists
  none. A spec that renders its snapshots has `render`, `true`, and each snapshot then has a
  rendering beside it (#76); absent when it renders none. An upgrade in `upgrades` has
  `provisional`, `true`, while no node may step its input under either module (#102); only the
  last upgrade may have it, and a later spec may confirm that one (drop the field) or drop the
  upgrade, which no other recorded upgrade allows. Absent once settled. An upgrade in `upgrades` has
  `from_start`, `true`, when its module builds its state by running every step before `at` from
  the initial state, its outputs dropped, instead of restoring the state of the module before it
  (#380); absent otherwise. A spec that gives its module settings has `settings`, an object from
  each one's name to its value, both text, in force from the first input on ([contract.md](contract.md#settings));
  absent when it gives none. An upgrade in `upgrades` that changes them has `settings`, all of the
  ones in force from `at` on, and may name the module already running; absent, the ones before stay.
  A spec whose module goes by names has `names`, an object from each name to what it is bound to:
  `{"read": stream}`, or `{"ask": {"kind", "target", "credential"}}`, the last two left out when there
  is none, and either with a `from`, a path for people that nothing reads (#454,
  [contract.md](contract.md#names)). Each input then has exactly one `read` name and `effects` lists no kind
  and no credential. An upgrade that changes them has `names`, all of the ones in force from `at` on.
  A spec that should change at the next input has `change`, with `module`, and `settings` and `names`
  where it changes them, until a later spec settles it (see [Node facts and assignments](#node-facts-and-assignments)).
  A spec admission created has `owner`, the principal whose request for
  it admission first accepted, which admission sets and a request may not (#380); absent for a
  workload admission did not create or created before it recorded owners. A spec with a view has
  `view`, the name of the outputs its holder folds into cache `views` (see below); absent when it
  keeps none. A spec whose workload takes calls has `answers`, `{"keep_s": n}`, how long its holder
  keeps each answer there, 1 to 86400 seconds (#457); absent when it takes none. Its `view`, if any,
  can't be `answer`. A spec that needs a record level has
  `reads`, the level, which `felixd run` writes as the highest that any of its fields needs (see
  [Record levels](#record-levels)); absent when it needs none. A spec that drops a skip its predecessor had conflicts with the
  workload's history, and admission rejects a request that names any. A failed spec
  also has `failure`: `class` (`transient`, `needs-operator` or `poison`) and `detail`. A
  `failure` that is a string is from an older build and reads as poison. The cache value also has `record`, the `sys.specs` offset of the spec record
  it comes from. An agent runs a spec only when that record says the same, state aside, and leaves
  one without `record` to an operator. A workload with one input has `input`, the stream's name.
  One with several has `inputs`, a list of 2 to 64 distinct names and no `input`, so a build that
  reads only `input` refuses it. A spec that reads another workload's output for a name other than
  `out` has `reads_output`, an object from that input's stream to the name, fixed like the inputs;
  absent when every such input is read for `out`.
- A lease has `owner` and `epoch`. Each claim takes an epoch above every earlier claim's and every epoch on the output stream; it is 0 until the claim has taken it. The last epoch handed out is kept in the `epochs` cache, as a number.
- A node has `version`, `max_workloads` and `held`, and `draining`, the nonce of the drain mark
  it has read, once it also has no claim under way. `draining` is left out when there is none.
  `assignments` is as in the node's facts, left out until it has read the scheduler's output.
  `abi`, `serves`, `labels` and `resources` are as in its facts; a node waits on no assignee whose entry lacks
  the ABI a workload is pinned to, a kind it binds or a label it is placed on. `reads` is the record level its build reads (see
  [Record levels](#record-levels)), left out when 0. `machine` names the machine the node runs on
  (#82): 32 hex digits of a SHA-256 of the running kernel's boot id, the same for every agent on one
  machine, containers on it included, and new after a reboot. It is left out by a build before it
  and where the kernel says none, and needs no record level: only `felixd ps` and the agent's
  warning read it.
  `claims` is as in its facts (#395), left out when `"all"`; a node waits on no assignee whose
  entry says `"system"` for a workload other than a system one, nor on one that
  says `"labelled"` for a workload not placed on all its labels.
- A drain mark is `nonce`, a number other than 0 that `felixd drain` picks anew each time, and
  `returning`, true for `felixd drain --return` and left out otherwise, under a node's id, with no TTL. A mark without `nonce` reads as 0, which no node acknowledges. `felixd drain` writes it and
  `felixd undrain` deletes it. While it is there the node gives up its leases and claims nothing.
  A mark in a format this build does not know still counts as a drain.

The `modules` cache holds the module bytes themselves, not this JSON. The key is the module's hex
sha256. A module of at most 8 MiB, the most a build before chunking stored, is stored whole under it, raw WebAssembly, which starts with
`\0asm`. A larger one is cut into chunks of 4 MiB (the last may be shorter) under `<sha256>/<n>`
from `n` = 0, and the key holds a manifest, JSON that starts with `{`:
`{"format": 1, "bytes": <module length>, "chunks": [<sha256 of each chunk>, ...]}`. A reader
refuses a manifest of another format, of more than 64 MiB, or whose chunk count does not fit its
length, then checks each chunk's length and hash, and the joined bytes against the key. A writer
stores the chunks first and the manifest last. A manifest for a module of 8 MiB or less is refused, so each module has one representation.

The `views` cache holds each view's entries and cursor in binary, version byte first
(`felixd_core::views`). A workload whose spec has `view` gets, for each key of its outputs under
that name, an entry under `<id>/<name>/<key>`: the version (1), the offset of the output record on the
workload's output stream (8), then a flag (1): 1 followed by the payload to the end, 0 for an
output with an empty payload, which deleted the key, or 2 for a payload too large for a cache
value, which is read from the output record. A key that is not UTF-8, or is longer than 4 KiB, gets no entry. The cursor,
under `<id>/<name>`, is the version (1) and the offset of the first output not yet folded (8). The
holder folds outputs in order after they land, writes an entry only over one from an earlier
offset, and moves the cursor only forward, each conditional on the version it read, so folding
again, or two holders folding at once, leaves the same entries. Entries outlive the workload; an
operator removes them.

A workload whose spec has `answers` has its outputs named `answer` folded the same way, under
`<id>/answer/<caller>/<call id>`, each entry written with a time to live of `keep_s` (the cursor
has none), so answers leave the cache by themselves and a new holder that folds one again keeps it
that long again (#457). A call is a record on the workload's input: a 4-byte big-endian length,
that many bytes of JSON, `{"call": 1, "id", "what", "key"?, "by", "as"?, "as_groups"?, "web"?}`
(`by` in microseconds since the Unix epoch; `web` is `{"method", "path", "query"?, "headers"?}`,
from a gateway), then the body. An answer's payload has the same form, with
`{"outcome": "answered"}`, `{"outcome": "refused", "code", "detail"}`, `{"outcome": "expired"}`
or `{"outcome": "unknown", "detail"}`. The caller is `p/` and the publisher the broker recorded, or `w/` and a workload's id,
with `/` and `%` percent-encoded (`felixd_core::calls`).

## Record levels

A build reads records up to a level, a number in the core crate raised by hand whenever a build
writes something an earlier one would misread, refuse or ignore (#65). A build reads everything a
build at its level or below writes. Each node says its level in its `nodes` entry; an entry
without one is level 0.

| Level | Adds |
|---|---|
| 0 | Every build from before levels |
| 1 | Host trap records (kind 11) and held requests (kind 12) on output streams, a spec's `group`, `abi`, `effects` and `skips`, the head trim of `wl.<id>.resp`, and `serves` in facts and `nodes` |
| 2 | A spec's `on`, and `labels` in facts and `nodes` |
| 3 | A spec's `render`, and rendering records (kind 3) on snapshot streams |
| 4 | An upgrade's `abi` in a spec, an ABI switch |
| 5 | An upgrade's `provisional` in a spec |
| 6 | An upgrade's `from_start` in a spec |
| 7 | A spec's `owner` |
| 8 | A spec's `view` |
| 9 | Starts at a service (kind 3) on `wl.<id>.resp` |
| 10 | Addressed requests (kinds 13 and 14) on output streams, from a module on workload contract 0.4 |
| 11 | A spec's `archive_every` and `keep_archive`, and the archive stream `wl.<id>.arch` with its stamp records (kind 4) |
| 12 | A spec's `settings` and an upgrade's, and modules on workload contract 0.5, which take them |
| 13 | Module manifests of format 2, whose chunks are in the `chunks` cache under keyed addresses (#77). A spec whose module was stored so needs it, and keeps it for its later changes |
| 14 | A spec's `names` and an upgrade's, and modules on workload contract 0.6, which go by them |
| 15 | Manifests whose chunks are in the `chunks` cache (kind 5) on the archive `wl.<id>.arch` (#77). A holder writes one only while every node that is up reads this level |
| 16 | A workload's alarm (#456): its firing on `.resp` (outcome 6) and manifests that name it (kinds 6 and 7). A spec that binds `felixd:time/alarm@0.1.0` needs it |
| 17 | A spec's `answers`, whose answers are kept in cache `views` with a time to live, the calls stream `wl.<id>.calls` merged into its input, with its claim and copy records, and modules on workload contract 0.7, which take calls |
| 18 | A spec's `start_from`, the seed of another workload's state it starts from, whose chunks are in the `chunks` cache (#480) |
| 19 | A spec's `change`, change facts (format 2) on `sys.facts`, and an upgrade at input 0 or at an input another upgrade has |
| 20 | An admission decision's `namespace`, for a workload of another namespace than admission's own (NineLives' decision 0036) |
| 21 | A spec's `reads_output`, the named output of another workload it reads |
| 22 | A spec's `state` of `removed`, which removes a stopped workload from the `workloads` cache while keeping its history on `sys.specs` and its owner in admission |
| 23 | Modules on workload contract 0.8, which take each step's output offset (`step-offset`) in `input` (#458) |

`felixd run` refuses a spec that needs a level some node that is up reads below, naming those
nodes, so a node never meets such a spec until it is upgraded. A spec needs level 23 when its module is on contract 0.8, level 22 when its state is `removed`, level 21 when it reads another output than `out`, level 20 when admission decided it for another namespace, level 19 while it has a `change`, or when an upgrade is at input 0 or at another's input, level 18 when it starts from another workload's state, level 17 when it takes calls, level 16 when it binds the alarm's kind, level 14 when it or an upgrade has names, level 12 when it or an
upgrade has settings, or its module is on contract 0.5, level 11 when it archives snapshots, level 8 when it has a
view, level 7 when it has an owner, level 6 when an upgrade is from the start, level 5 when its last upgrade is provisional, level 4 when an upgrade
switches its ABI, level 3 when it renders its
snapshots, level 2 when it lists node labels, and otherwise level 1 when it has a group, an ABI pin, effect bindings or skipped
inputs. A node that is down is not counted, so
upgrade it before it comes back. `felixd ps` names every node up below this build's level.

The spec says the level it needs in `reads`, so a node that missed that check still never runs it
as less than it says. A node whose build reads below a spec's `reads` leaves the workload to nodes
that read it, and the scheduler assigns it only to them; `felixd ps` says when no node that is up
reads it. That covers a node that was down when the spec was written, and a spec written by a
build newer than every node: a node never ignores a field it does not know because its spec
needs a level it reads. `reads` needs no level of its own: a build before it ignores it, as it
ignores the fields the level is for.

A record of a version or kind a build does not know may be from a newer one. A holder that meets
one on any stream its workload reads releases the lease and leaves the workload while some node
that is up reads above its level, or has a `nodes` entry of a format it does not know, and names
the workload in `leaves` in its facts. With no such node up, the record ends the workload as it
would on a build alone: on an input, a response stream or the merge log it needs an operator, and
on its own output or snapshot stream it fails as poison.

Admission's module is a workload, not a node, so it says its level in each decision instead. Before
it publishes a request, `felixd run` reads admission's latest decision and refuses a spec that needs
a level above the decision's `reads`, since that module would accept the spec without what it does
not know. A decision on a request below the input of admission's latest upgrade was made by a module
that may no longer decide, so it is not counted; nor is anything while admission has decided nothing
since that upgrade. Then only the spec admission accepts tells, and `felixd run` exits with an error
when it differs from the one asked for.

## The resume fold

`resume::fold` takes the latest snapshot header, the header of the last output or rejection record on the output
stream and that stream's next offset, which is past the new owner's claim. It returns whether to restore the snapshot, the input offset to
subscribe from, and which outputs the stream already holds: those at or before the last record's
`(input offset, index)`, starting at the snapshot's output tail. For a workload with several inputs the
offsets are merge log offsets ([Merge log records](#merge-log-records)): it steps the entries from
there, including any an earlier holder merged and never stepped, before it merges more. The owner runs `step` for those
inputs and drops the outputs, after `resume::check_skipped` has compared each with the record in its
place. `Resume::replaying` says when the owner is still before the last written input, which is when
it must not snapshot.

It takes the last output record's offset as well as the stream's next offset,
because claims and Felix's generation-start records take offsets that hold no output.
Whether outputs exist past the snapshot is decided by that offset.

It refuses a stream that is shorter than the snapshot expects, or whose newest output belongs to an
input the snapshot already covers, because a correct owner never produces either. Any of these
errors fails the workload.
