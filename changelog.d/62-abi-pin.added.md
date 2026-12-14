- `felixd abi` prints the determinism ABI of the build, and `felixd run --abi` pins a workload to
  one: only nodes whose build implements it claim the workload, the scheduler assigns it only to
  them, and `felixd ps` says when no node that is up does (#62). Upgrade every node and admission
  before pinning.
