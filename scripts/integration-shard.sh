#!/usr/bin/env bash
# Runs one share of the integration tests: `integration-shard.sh 1/3` runs the
# first of three. Every tests/*.rs of the workspace is in exactly one share, so
# a new file needs nothing here. The slowest are dealt out first, in turns
# (1 2 3 3 2 1 ...), which keeps the shares within a few minutes of each other.
# LIST=1 prints the share's test names and runs nothing.
set -euo pipefail
cd "$(dirname "$0")/.."

[[ ${1:-} =~ ^([1-9])/([1-9])$ ]] && share=${BASH_REMATCH[1]} of=${BASH_REMATCH[2]} && ((share <= of)) ||
  { echo "usage: $0 SHARE/OF, such as 1/3" >&2; exit 2; }

# Minutes of their own, longest first. Only the balance depends on this list.
slow="scheduler contract admission merge replay module_upgrade"

all=$(cargo metadata --no-deps --format-version 1 --locked |
  jq -r '.packages[].targets[] | select(.kind == ["test"]) | .name' | sort -u)
[ -n "$all" ] || { echo "no integration tests found" >&2; exit 1; }

mine=$(awk -v share="$share" -v of="$of" -v slow="$slow" '
  function deal(name,  turn, place) {
    turn = int(n / of); place = n % of; n++
    if (turn % 2) place = of - 1 - place
    if (place + 1 == share) print name
  }
  { have[$0] = 1; order[NR] = $0 }
  END {
    k = split(slow, first, " ")
    for (i = 1; i <= k; i++) if (have[first[i]]) { deal(first[i]); delete have[first[i]] }
    for (i = 1; i <= NR; i++) if (have[order[i]]) deal(order[i])
  }' <<<"$all")
if [ -n "${LIST:-}" ]; then echo "$mine"; exit; fi

args=()
while read -r name; do args+=(--test "$name"); done <<<"$mine"
cargo test --workspace --locked "${args[@]}" -- --test-threads=1
