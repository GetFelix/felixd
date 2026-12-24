- Admission checks what a workload may read. A spec that reads another principal's workload
  stream (`wl.<id>.*`) is rejected as `not_reader` (code 12) unless the policy lists the stream in
  `Policy::shared_inputs`, and with `Policy::listed_inputs_only` every other input must be listed
  too. The agent reads inputs with the node's grant on the whole namespace, so before this any
  requester could have a workload read any stream in it. Specs accepted before the upgrade keep
  running; workloads/admission/README.md says how to find and stop them.
- A node records an accepted spec that reads another workload's streams as its owner's only if
  that workload is recorded as the same owner's, so claiming the id of a workload an operator
  wrote directly does not open its streams. Decisions list those inputs as `owned_inputs`;
  upgrade every node before admission's module.
