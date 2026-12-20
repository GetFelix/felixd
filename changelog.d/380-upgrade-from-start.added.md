- `felixd run --upgrade-at N --from-start` upgrades to a module that cannot restore the old one's
  state (#380). Each holder that reaches N runs the new module from the initial state over every
  step before N, dropping its outputs, and replays and checks do the same. It is refused when a
  step before N is no longer on Felix, for a workload that binds effects or keeps a bounded number
  of snapshots, and with the shadow flags. The spec needs record level 6, which this build reads.
