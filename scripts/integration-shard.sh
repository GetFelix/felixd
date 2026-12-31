#!/usr/bin/env bash
# Runs one share of the integration tests: `integration-shard.sh 1/3` runs the
# first of three. Every tests/*.rs of the workspace is in exactly one share, so
# a new file needs nothing here. Each file, the slowest first, goes to the share
# with the least to do so far, which keeps the shares within a few minutes of
# each other.
# LIST=1 prints the share's test names and runs nothing.
# LOCKED=0 omits --locked (for felix-nightly.sh, which rewrites Cargo.toml).
# EXCLUDE="name ..." omits named tests before balancing the shares.
set -euo pipefail
cd "$(dirname "$0")/.."

[[ ${1:-} =~ ^([1-9])/([1-9])$ ]] && share=${BASH_REMATCH[1]} of=${BASH_REMATCH[2]} && ((share <= of)) ||
  { echo "usage: $0 SHARE/OF, such as 1/3" >&2; exit 2; }

# Seconds with worker processes, of a run on main on 2026-12-27; a file not here
# counts as 30. Only the balance depends on this list.
slow="scheduler:1317 admission:1184 contract:623 change:404 grants:270 gc:254 merge:241 replay:201
  module_upgrade:194 settings:182 seeds:180 drain:152 module_size:147 names:145 operator:136 takeover:129
  leases:127 upgrade:125 workers:123 failures:123 abi:121 retention:113 secrets:107 specs:105 fence:104
  one_admission:87 restart:97 trim:84 pipeline:80 answers:74 labels:74"

meta_args=(--no-deps --format-version 1)
cargo_args=(--workspace)
if [ "${LOCKED:-1}" != "0" ]; then
  meta_args+=(--locked)
  cargo_args+=(--locked)
fi

all=$(cargo metadata "${meta_args[@]}" |
  jq -r '.packages[].targets[] | select(.kind == ["test"]) | .name' | sort -u)
if [ -n "${EXCLUDE:-}" ]; then
  all=$(awk -v ex="$EXCLUDE" '
    BEGIN { k = split(ex, list); for (i = 1; i <= k; i++) skip[list[i]] = 1 }
    !($0 in skip)' <<<"$all")
fi
[ -n "$all" ] || { echo "no integration tests found" >&2; exit 1; }

mine=$(awk -v slow="$slow" '
  BEGIN { k = split(slow, pairs); for (i = 1; i <= k; i++) { split(pairs[i], p, ":"); takes[p[1]] = p[2] } }
  { print ($0 in takes ? takes[$0] : 30), $0 }' <<<"$all" | LC_ALL=C sort -k1,1nr -k2 |
  awk -v share="$share" -v of="$of" '{
    least = 1
    for (i = 2; i <= of; i++) if (sum[i] < sum[least]) least = i
    sum[least] += $1
    if (least == share) print $2
  }')
if [ -n "${LIST:-}" ]; then echo "$mine"; exit; fi

args=()
while read -r name; do [ -n "$name" ] && args+=(--test "$name"); done <<<"$mine"
cargo test "${cargo_args[@]}" "${args[@]}" -- --test-threads=1
