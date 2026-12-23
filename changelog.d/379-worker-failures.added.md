- With `--workers on`, a worker that crashes, stops answering or breaks the protocol is
  killed and replaced, after a wait that doubles from 100 ms to 10 s while workers keep
  failing. A call past its deadline (4 × its fuel × `--worker-ns-per-fuel`, 25 ns by
  default, and at least 5 s; 120 s for a compile) counts as a hang. The holder resumes
  the workload in place after a crash or a hang. A step that takes its worker down twice
  in a row is handled as a host trap, three hangs in a row without progress release the
  workload as degraded, and an answer that breaks the protocol stops the workload for an
  operator with the new reason `worker_protocol` (#379).
