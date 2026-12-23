- Admission checks what a workload may read. A spec that reads another workload's stream
  (`wl.<id>.*`) is rejected as `not_reader` (code 12) unless the policy lists the stream in
  `Policy::shared_inputs`, and with `Policy::listed_inputs_only` every other input must be listed
  too. The agent reads inputs with the node's grant on the whole namespace, so before this any
  requester could have a workload read any stream in it. This line records no owners, so a
  pipeline's streams must be listed as well. Specs accepted before the upgrade keep running;
  workloads/admission/README.md says how to find and stop them.
- A module that declares the snapshot layout `felixd.stateless` takes over from any module in an
  upgrade. Admission declares it, so `felixd run --id admission --upgrade-at` can move a cluster
  from 0.1.1's admission, which declared no layout, to this one.
