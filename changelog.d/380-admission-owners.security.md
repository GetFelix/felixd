- Admission records who owns each workload, the requester of its first accepted request, and
  rejects a change or stop from anyone else as `not_owner` (code 11) unless the policy lists them
  in `operators` (#380). Before this any principal allowed to ask could replace or stop any
  workload. The accepted spec names the owner, and a projector skips, for good, a spec that would
  give an owner to a workload an operator wrote directly. Admission now keeps state and declares
  the snapshot layout `felixd.admission.owners/1`; move from the admission of 0.2 with
  `felixd run --id admission --upgrade-at N --from-start` (workloads/admission/README.md).
