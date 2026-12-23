#!/usr/bin/env bash
# Runs a pull command, and again after a wait that doubles each time if it
# fails. Registries refuse anonymous pulls for a while once a shared runner's
# address has pulled a lot (Amazon's public mirror answers "Data limit
# exceeded", GitHub's and Docker Hub's "toomanyrequests"), and a refusal
# early in a job costs the whole run.
#   scripts/retry-pull.sh docker pull public.ecr.aws/docker/library/debian:bookworm-slim
#   scripts/retry-pull.sh docker compose -f tests/felix/compose.yaml pull
# PULL_ATTEMPTS (5) tries in all; PULL_FIRST_WAIT (15) seconds before the
# second, so the last waits 120 s and all of them about 4 minutes.
set -euo pipefail

attempts=${PULL_ATTEMPTS:-5}
wait=${PULL_FIRST_WAIT:-15}
for ((try = 1; ; try++)); do
  if "$@"; then
    exit 0
  fi
  if [ "$try" -ge "$attempts" ]; then
    echo "retry-pull: $* failed $attempts times; giving up" >&2
    exit 1
  fi
  echo "retry-pull: $* failed (try $try of $attempts); trying again in ${wait}s" >&2
  sleep "$wait"
  wait=$((wait * 2))
done
