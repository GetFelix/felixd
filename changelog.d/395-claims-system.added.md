- `felixd agent --claims system` keeps a node for the control plane: it claims only admission and
  the scheduler, whatever an assignment says, and says so in its `nodes` entry and its facts. The
  scheduler gives it no other workload, and `felixd ps` shows `(system)` after its id and says when
  a user workload has no node that would claim it. The default, `--claims all`, is as before (#395).
