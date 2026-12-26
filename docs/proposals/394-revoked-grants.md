# Proposal: stop the workloads a revoked principal relies on (#394)

Status: accepted (chosen Dec 23: poll Felix for revocations). Slices 1 and 2 are built. Slice 3 is built in
[typed requests](typed-requests.md), which brings revocations to admission on `sys.intake`, since
admission's inputs cannot change once it has output.

## The problem

As #394 says, a grant revoked in Felix with no spec change keeps flowing to a
running workload: the node reads its inputs with its own token, not the
requester's, and running workloads are not decided again. Upgrades are; a
running workload should be too when a grant it relies on is revoked.

## What Felix already gives

Felix records a revocation, a cutoff time for one principal or for `*`, every
principal of the tenant, whenever rights shrink: an explicit revoke, a removed
policy or role assignment (for everyone who reached it), and a narrowed or
deleted IdP issuer. Brokers poll the feed
`GET /v1/principal-revocations/changes?since=<n>` every
`FELIX_CONTROLPLANE_SYNC_INTERVAL_MS` (2 s by default). That feed needs
`node.view:cluster:*`, which a tenant's felixd should not hold; a Felix change
adds the same feed for one tenant under `rbac.view` on `tenant:{t}`
(`GET /v1/tenants/{t}/principal-revocations/changes`). A narrower `rbac.view`
is refused, since a revocation names no namespace to filter by. The tenant's policies
and role assignments are readable with the same right.

## Proposal

Revocations reach admission as an input, so the decisions they cause are
written once, fail over and replay like every other decision.

1. **The feed, copied to a log.** The node holding admission's lease polls the
   tenant's feed every 2 s with admission's credential, and for each row it
   reads the tenant's policies and role assignments and appends one record to
   a new system stream, `sys.revocations`: the feed position, the principal
   (or `*`), the cutoff, and the policies and assignments that reach that
   principal (all of them for `*`). It appends with `publish_if` at the tail
   it read, and starts from the position in the last record, so a new holder
   neither skips nor repeats a row. Feed positions count every tenant's
   rows, so a page can hold none of this tenant's and come back empty while
   `next_seq` moves on: the copier reads on until `next_seq` stops moving. Against a Felix without the tenant feed,
   it reads the cluster feed and keeps the tenant's rows, when the credential
   has `node.view:cluster:*`, and otherwise logs once that revocations are
   not followed, naming the `rbac.view` on `tenant:{t}` the tenant's feed
   needs when that is what refused it. `felixd init` gives admission's role
   that tenant-wide `rbac.view`; the credential the projector uses needs it.
2. **Admission re-decides.** Admission reads `sys.intake` and
   `sys.revocations`. For a revocation of `P`, each workload `P` owns that
   reads a stream other than a workload's own (`wl.*`) is checked against
   the policies in the record: `P`, or a role `P`
   reaches through assignments, must hold `stream.subscribe` on the input.
   A workload that fails gets a stop decision; one that passes gets nothing.
   For `*`, every owner is checked. The check needs only the record, so a
   replay decides the same.

   The two streams are merged in no fixed order, so a request `P` published
   before the revocation can be decided after it. Admission therefore keeps
   the last revocation of each principal, and of `*`, and gives a request
   whose record is stamped before that cutoff the same check, refusing it if
   it fails. A later request needs none of this: its token was issued after
   the cutoff, with the grants `P` had by then.
3. **A stop decision.** A new outcome, `stopped`, names the workload and the
   revocation. The projector writes the workload's current spec with state
   `Stopped`, naming the decision, and the gate admits a stop record only
   against such a decision. The holder lets go as for any stop. The owner can
   submit again; admission decides that request as any other.

A record holds what one stream record may (`MAX_WRITE_BYTES`). When the
policies of a large tenant do not fit, which a `*` row can bring about, the
poller splits them over several records with the same feed position, numbered
and counted, and admission decides once it has the last. A new holder that
finds the set incomplete at the tail writes it again whole, under the same
position, and admission drops the part it had.

While the feed cannot be read, revocations reach nothing, and that must show:
the node says so in its log, once per spell, and
`felixd_revocations_followed` is 0.

From the revocation to the holder letting go: one poll (2 s), admission's
step, the projection, and the holder seeing the stop, about 15 s in all with
the default lease TTL.

## What this does not cover

- **IdP groups.** A grant held through `group:...` names no principal, and
  Felix cannot tell who is in the group. Felix revokes `*` when such a grant
  is removed; admission then re-checks every owner, but counts a grant held
  through any group as still held, since it cannot show otherwise. Removing
  a group's grant stops nothing.
- **A revocation that takes no grant away.** An explicit revoke of a
  principal ends the tokens it holds and leaves its policies. The next token
  has the same grants, so the check passes and nothing stops. To stop the
  principal's workloads, remove its policies or role assignments, or stop
  the workloads with `felixd stop`.
- **Effect kinds and credentials.** These are not Felix grants. They become
  checkable with #97 and #382.

## Slices

1. Felix: the tenant-scoped feed (one route and its test).
2. felixd: `sys.revocations`, its grants in `felixd init`, and the poller,
   with the cluster-feed fallback; a broker test that a revocation lands on
   the stream once, across a change of holder and through a set split over
   records.
3. felixd: the `stopped` outcome, the re-check in core, admission reading
   both streams, the projector and gate; unit tests for the check and for a
   request stamped before the cutoff and read after it, and a
   broker test that removing a reader's grant stops its workload and leaves
   another owner's running.
