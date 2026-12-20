- A proposal for workload owners in admission (#380): the requester of a workload's first
  accepted request owns it, and only the owner or a listed operator may change or stop it.
  It needs admission to keep state and `felixd run --upgrade-at --from-start` to move to it
  ([docs/proposals/380-workload-owners.md](docs/proposals/380-workload-owners.md)).
