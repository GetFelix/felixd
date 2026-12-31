#!/usr/bin/env bash
# The nightly run against Felix main: starts each test stack from the Felix
# images tagged $FELIX_IMAGE_TAG (default: nightly) and runs the integration
# tests that CI runs against it. The felix-nightly workflow calls this after
# pointing Cargo.toml at the same Felix commit.
set -euo pipefail
cd "$(dirname "$0")/.."

export FELIX_VERSION=${FELIX_IMAGE_TAG:-nightly}
single=tests/felix/compose.yaml
cluster=tests/felix/cluster.yaml
deploy=deploy/compose.yaml

# Every Felix image in the stacks takes its tag from FELIX_VERSION. A hardcoded
# tag would run the pinned release and pass.
for f in "$single" "$cluster" "$deploy"; do
  if docker compose --profile '*' -f "$f" config --images | grep 'ghcr\.io/getfelix/felix-' | grep -qv ":${FELIX_VERSION}\$"; then
    echo "$f has a Felix image that is not on the $FELIX_VERSION tag" >&2
    exit 1
  fi
done

logdir=$(mktemp -d)
cleanup() {
  local status=$?
  # Kill any still-running background shard jobs on early exit.
  jobs -p | xargs -r kill 2>/dev/null || true
  rm -rf "$logdir"
  if [ "$status" -ne 0 ]; then
    for f in "$single" "$cluster" "$deploy"; do
      docker compose --profile '*' -f "$f" logs --no-color || true
    done
  fi
}
trap cleanup EXIT

# Pre-compile all integration test binaries once before launching parallel
# shards so concurrent cargo invocations do not contend on compilation.
echo "::group::Build integration tests"
cargo test --workspace --no-run --tests
echo "::endgroup::"

export FELIXD_REQUIRE_FELIX=1 FELIX_AUTH_TENANT=dev
export FELIX_CA_FILE=/tmp/felix/broker-cert.pem FELIX_CONTROLPLANE_URL=http://127.0.0.1:8443
export FELIX_AUTH_TOKEN_FILE=/tmp/felix/client.jwt FELIX_CONTROLPLANE_TOKEN_FILE=/tmp/felix/controlplane.jwt

# Runs commands in parallel (each registered via start_shard), collects each
# log, prints them in order, and fails if any exited non-zero.
pids=()
labels=()
logs_files=()
log_seq=0

start_shard() {
  local label=$1
  shift
  local logfile="$logdir/${log_seq}.log"
  log_seq=$((log_seq + 1))
  labels+=("$label")
  logs_files+=("$logfile")
  echo "Starting $label"
  "$@" >"$logfile" 2>&1 &
  pids+=($!)
}

wait_shards() {
  local failed=0 i rc
  for i in "${!pids[@]}"; do
    if wait "${pids[$i]}"; then
      rc=0
    else
      rc=$?
      failed=1
    fi
    echo "=== ${labels[$i]} (exit $rc) ==="
    cat "${logs_files[$i]}"
  done
  pids=()
  labels=()
  logs_files=()
  return "$failed"
}

echo "::group::One broker"
docker compose -f "$single" up -d --wait
tests/felix/credentials.sh /tmp/felix

single_env=(
  FELIX_BROKERS=127.0.0.1:5000
  FELIXD_RESTRICTED_TOKEN_FILE=/tmp/felix/restricted-node.jwt
  FELIXD_GRANTS_DIR=/tmp/felix
  FELIXD_SECRETS_ADMISSION_TOKEN_FILE=/tmp/felix/admission-client.jwt
  FELIXD_TEST_REFRESH_TOKEN_FILE=/tmp/felix/felixd-refresher-refresh.jwt
)

# `grants` checks the tenant-wide RBAC policy count across `felixd init`, so run
# it alone before the parallel shards whose tests also call `felixd init`.
env "${single_env[@]}" \
  cargo test -p felixd --no-fail-fast --test grants -- --test-threads=1

# Every other integration test uses its own isolated namespace and ephemeral
# ports, so 3 balanced shards can share the single broker safely.
shards=${FELIX_NIGHTLY_SHARDS:-3}
for i in $(seq 1 "$shards"); do
  tests=$(LIST=1 LOCKED=0 EXCLUDE=grants scripts/integration-shard.sh "$i/$shards")
  args=()
  while read -r name; do [ -n "$name" ] && args+=(--test "$name"); done <<<"$tests"
  [ "${#args[@]}" -gt 0 ] || continue
  start_shard "One broker shard $i/$shards" \
    env "${single_env[@]}" cargo test --workspace --no-fail-fast "${args[@]}" -- --test-threads=1
done
wait_shards
docker compose -f "$single" down -v
echo "::endgroup::"

echo "::group::Three brokers"
docker compose -f "$cluster" up -d --wait broker-1 broker-2 broker-3
docker compose -f "$cluster" run --rm felix-fleet
tests/felix/credentials.sh /tmp/felix cluster

cluster_env=(
  FELIX_BROKERS=127.0.0.1:5100,127.0.0.1:5200,127.0.0.1:5300
  FELIX_OPERATOR_TOKEN_FILE=/tmp/felix/operator.jwt
  FELIXD_CLUSTER="$PWD/$cluster"
)

# `cluster` kills and restarts broker containers, so run it alone first.
env "${cluster_env[@]}" \
  cargo test -p felixd --no-fail-fast --test cluster -- --test-threads=1

# `admission` takes roughly as long as the rest of the three-broker suite
# combined, and each test uses its own namespace, so run the two halves together.
start_shard "Three brokers: admission" \
  env "${cluster_env[@]}" cargo test -p felixd --no-fail-fast --test admission -- --test-threads=1
start_shard "Three brokers: fence/batches/answers/pipeline/merge/drain" \
  env "${cluster_env[@]}" cargo test -p felixd --no-fail-fast \
    --test fence --test batches --test answers --test pipeline --test merge --test drain -- --test-threads=1
wait_shards
docker compose -f "$cluster" down -v
echo "::endgroup::"

echo "::group::Failover in the deploy stack"
scripts/compose-failover.sh
docker compose -f "$deploy" down -v
echo "::endgroup::"
