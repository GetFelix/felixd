- `felixd run --upgrade-at N --provisional` writes an upgrade that holds input N: no node runs
  it, under either module, until `felixd run --confirm-upgrade` confirms the upgrade or
  `--withdraw-upgrade` drops it, and inputs before N run as usual (#102). Only the last upgrade
  can be provisional, and no other upgrade can be written until it is settled. A spec with a
  provisional upgrade needs record level 5, which this build reads.
