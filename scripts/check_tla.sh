#!/usr/bin/env bash
# Model-check a module in specs/ under each configuration registered for it
# below, and hold each to its outcome. `TLA_MODULE` picks the module:
# Felixd (the default), FelixdTrimming, FelixdIntensity, FelixdSpecs, FelixdMerge, FelixdAdmission,
# FelixdPlacement, FelixdAssignments, FelixdActuation or FelixdAlarm.
#
# A configuration expected to pass must pass. One expected to find a
# violation must find exactly that invariant violated ("loses" names a
# temporal property, which TLC does not name, so such a configuration checks
# only that one): it turns one mechanism off to show the invariant depends on
# it, or pins a known gap. A violation
# that quietly became a pass would be a model that stopped saying anything.
#
# `scripts/check_tla.sh Felixd FelixdNoMarker` checks only those; a name not
# registered below must pass. `TLA_MODULE=FelixdTrimming` checks the trimming
# configurations of Felixd. `TLA_MODULE=FelixdSpecs scripts/check_tla.sh`
# checks the spec history model, `TLA_MODULE=FelixdMerge` the merge log
# model, `TLA_MODULE=FelixdAdmission` the admission model,
# `TLA_MODULE=FelixdPlacement` the placement groups model and
# `TLA_MODULE=FelixdAssignments` the placement rules for ungrouped
# workloads, `TLA_MODULE=FelixdActuation` the fencing of an effect's
# target and `TLA_MODULE=FelixdAlarm` a workload's alarm. `TLC_WORKERS=4` caps TLC's worker threads.
#
# `TLC_SIMULATE=N` walks N random behaviours of up to `TLC_DEPTH` (default
# 100) steps instead of checking every state. The nightly job runs
# FelixdFull, FelixdSpecsFull, FelixdMergeFull and FelixdPlacementFull this way, as they are too
# large to check exhaustively.
#
# Needs Java 11+ on PATH. The TLA+ tools are fetched once, pinned by release
# and checksum, into target/tla/.
set -euo pipefail

cd "$(dirname "$0")/.."

TLA_VERSION="v1.7.4"
TLA_SHA256="936a262061c914694dfd669a543be24573c45d5aa0ff20a8b96b23d01e050e88"
TLA_URL="https://github.com/tlaplus/tlaplus/releases/download/${TLA_VERSION}/tla2tools.jar"
JAR="target/tla/tla2tools-${TLA_VERSION}.jar"
SPEC_DIR="specs"

felixd_expectations=(
  "Felixd pass"
  "FelixdGen pass"
  "FelixdThree pass"
  "FelixdIdle pass"
  "FelixdRecreate pass"
  "FelixdLive pass"
  "FelixdNoMarker violates NoInterleave"
  "FelixdNoFloor violates EpochMonotone"
  "FelixdNoConfirm violates NoStaleFailure"
  "FelixdFailWindow pass"
  "FelixdNoFailRecord violates NoStaleFailure"
  "FelixdNoReplayGuard violates OutputsExact"
  "FelixdNoReplayGuardSplit violates SnapshotsSplit"
  "FelixdRecreateAnytime violates UniqueEpoch"
  "FelixdTailFold violates NoPoison"
  "FelixdNoLaterEpochWins violates EpochMonotone"
  "FelixdPartial pass"
  "FelixdPartialNoIndex violates NoPoison"
)

# Felixd.tla with trimming on (docs/formal.md, Trimming). Its own job: the
# configurations above already take up to 30 of their job's 45 minutes.
felixd_trim_expectations=(
  "FelixdTrim pass"
  "FelixdTrimKeepTwo pass"
  "FelixdTrimTwice pass"
  "FelixdTrimNoOwn pass"
  "FelixdTrimOldest violates RestoreIntact"
  "FelixdTrimAnyTime violates RestoreIntact"
)

# Felixd.tla with the restart intensity counter on (docs/formal.md, Restart
# intensity). Its own job for the same reason as trimming.
felixd_intensity_expectations=(
  "FelixdIntensity pass"
  "FelixdIntensityZero pass"
  "FelixdIntensityNoFence violates NoStaleFailure"
  "FelixdIntensityBeforeClaim violates NoRunPastLimit"
  "FelixdIntensityDegradedProgress violates NoRunPastLimit"
)

felixd_specs_expectations=(
  "FelixdSpecs pass"
  "FelixdSpecsStale pass"
  "FelixdSpecsNoFloorCarry violates RanMonotone"
  "FelixdSpecsNoRetryFloor violates FloorMonotone"
  "FelixdSpecsNoNopFloor violates NoRunBelowFloor"
  "FelixdSpecsNopFirst violates OutputLineage"
  "FelixdSpecsNoHistory violates OutputLineage"
  "FelixdSpecsNoPostCheck violates RanMonotone"
  "FelixdSpecsCheckNopFirst violates CheckMatchesRun"
  "FelixdSpecsCheckNoNopFloor violates CheckMatchesRun"
  "FelixdSpecsCheckNoRefusal violates CheckMatchesRun"
  "FelixdSpecsCheckNoLineage violates CheckMatchesRun"
)

felixd_merge_expectations=(
  "FelixdMergeNoClaim violates EntriesClaimed"
  "FelixdMergeNoClaimFence violates MergeEpochMonotone"
  "FelixdMergeNoClaimCheck violates MergeEpochMonotone"
  "FelixdMergeNoCatchUp violates OutputsFollowMerge"
  "FelixdMergeBeforeOut violates OneWriter"
  "FelixdMergeNoSameBytes violates StepsFollowMerge"
  "FelixdMergeNoClaimExact pass"
  "FelixdMergeNoSkip pass"
  "FelixdMergeRecreate pass"
  "FelixdMergeLost pass"
  "FelixdMerge pass"
  "FelixdMergeTrim pass"
  "FelixdMergeTrimKeepTwo pass"
  "FelixdMergeTrimOldest violates RestoreIntact"
)

felixd_admission_expectations=(
  "FelixdAdmission pass"
  "FelixdAdmissionSkip pass"
  "FelixdAdmissionForge pass"
  "FelixdAdmissionLive pass"
  "FelixdAdmissionBeforeAt violates OnlyAdmittedRuns"
  "FelixdAdmissionForgedCount violates OnlyAdmittedRuns"
  "FelixdAdmissionOldRecord violates NoRollback"
  "FelixdAdmissionRetrySkipped violates SkippedStaysSkipped"
  "FelixdAdmissionReservedIntake violates ReservedNeverViaIntake"
  "FelixdAdmissionNoCondWrite violates ProjectedAtMostOnce"
  "FelixdAdmissionFoldMemo violates NoRollback"
)

felixd_placement_expectations=(
  # FelixdPlacement split by where its node crash falls; it is checked only when named.
  "FelixdPlacementCrashN1E1Unplaced pass"
  "FelixdPlacementCrashN1E1Placed pass"
  "FelixdPlacementCrashN1E2Unplaced pass"
  "FelixdPlacementCrashN1E2Placed pass"
  "FelixdPlacementCrashN2E1Unplaced pass"
  "FelixdPlacementCrashN2E1Placed pass"
  "FelixdPlacementCrashN2E2Unplaced pass"
  "FelixdPlacementCrashN2E2Placed pass"
  "FelixdPlacementLease pass"
  "FelixdPlacementCrashLease pass"
  "FelixdPlacementSilentHolder pass"
  "FelixdPlacementRestartLag pass"
  "FelixdPlacementUndrainN1Unplaced pass"
  "FelixdPlacementUndrainN1Placed pass"
  "FelixdPlacementUndrainN2Unplaced pass"
  "FelixdPlacementUndrainN2Placed pass"
  "FelixdPlacementStampsN1Unplaced pass"
  "FelixdPlacementStampsN1Placed pass"
  "FelixdPlacementStampsN2Unplaced pass"
  "FelixdPlacementStampsN2Placed pass"
  "FelixdPlacementForgetRestartRelist pass"
  "FelixdPlacementForgetLive pass"
  "FelixdPlacementNoBarrier violates GroupTogether"
  "FelixdPlacementNoSplitGuard violates SplitNeverKept"
  "FelixdPlacementPerMember violates GroupWhole"
  "FelixdPlacementNoFence violates StaleNeverApplied"
  "FelixdPlacementLiveTakers violates ReplaySame"
  # Without the record hold (felixd #247) or the reader's tail gate (#248).
  "FelixdPlacementNoRecordHold violates GroupTogether"
  "FelixdPlacementNoTailGate violates GroupTogether"
  # Without the relist nonce at start (felixd #251): a forgotten node
  # restarts and claims on a record that still names it while the scheduler
  # moves the group.
  "FelixdPlacementForgetRestart violates GroupTogether"
  # Without the self-fence (felixd #251): a live node is forgotten while it
  # runs a member and the scheduler moves the group.
  "FelixdPlacementForgetLiveNoFence violates GroupTogether"
  # With the fence clock and facts held over a scheduler stop (felixd #271):
  # a stale node's facts forget a holder that went quiet.
  "FelixdPlacementForgetStopPause violates GroupTogether"
  # A known gap, felixd #256: an undrained node claims on its view from
  # before the drain while the group moved.
  "FelixdPlacementUndrainStale violates GroupTogether"
  # A known gap, felixd #257: an undrained node claims before the scheduler
  # folds its lift, and the scheduler moves the group on its draining fact.
  "FelixdPlacementUndrainRelist violates GroupTogether"
  # Drain with return intent (#82): returning workloads move back cleanly on
  # rejoin without violating placement, replay, or target-readiness invariants.
  "FelixdPlacementDrainReturn pass"
  "FelixdPlacementDrainReturnNoCheck violates ReturnReleaseToReady"
)
# Checked only when named: FelixdPlacementFull is too large for every state
# and the nightly walks it; FelixdPlacement is the union of the splits above.
felixd_placement_named=(
  "FelixdPlacement pass"
  "FelixdPlacementFull pass"
)

felixd_assignments_expectations=(
  "FelixdAssignments pass"
  "FelixdAssignmentsLive pass"
  "FelixdAssignmentsFirstInView violates OneAuthority"
  "FelixdAssignmentsKeepUnassigned violates OneAuthority"
  "FelixdAssignmentsWrongReason violates FirstClaimTrue"
  "FelixdAssignmentsResetRead violates StatusMonotone"
  "FelixdAssignmentsSkipLease violates OneOwner"
  # A temporal property: TLC does not name it, so each such config checks
  # only the one property.
  "FelixdAssignmentsNoBound loses FreeIsClaimed"
)

felixd_actuation_expectations=(
  "FelixdActuation pass"
  "FelixdActuationNoFence violates NoActAfterAnswer"
  "FelixdActuationNoToken violates NoActAfterAnswer"
)

felixd_alarm_expectations=(
  "FelixdAlarm pass"
  "FelixdAlarmCleared pass"
  "FelixdAlarmNoPassOver violates ReadsOnlyInForce"
  "FelixdAlarmNoCheck violates FiresOnce"
)

MODULE="${TLA_MODULE:-Felixd}"
named=()
case "$MODULE" in
  Felixd) expectations=("${felixd_expectations[@]}") ;;
  FelixdTrimming) MODULE=Felixd; expectations=("${felixd_trim_expectations[@]}") ;;
  FelixdIntensity) MODULE=Felixd; expectations=("${felixd_intensity_expectations[@]}") ;;
  FelixdSpecs) expectations=("${felixd_specs_expectations[@]}") ;;
  FelixdMerge) expectations=("${felixd_merge_expectations[@]}") ;;
  FelixdAdmission) expectations=("${felixd_admission_expectations[@]}") ;;
  FelixdAssignments) expectations=("${felixd_assignments_expectations[@]}") ;;
  FelixdActuation) expectations=("${felixd_actuation_expectations[@]}") ;;
  FelixdAlarm) expectations=("${felixd_alarm_expectations[@]}") ;;
  FelixdPlacement) expectations=("${felixd_placement_expectations[@]}"); named=("${felixd_placement_named[@]}") ;;
  *) echo "unknown TLA_MODULE: $MODULE" >&2; exit 1 ;;
esac

if [ ! -f "$JAR" ]; then
  mkdir -p "$(dirname "$JAR")"
  echo "fetching TLA+ tools ${TLA_VERSION}"
  curl --proto '=https' --tlsv1.2 --retry 5 --retry-delay 2 --retry-all-errors -fsSL -o "$JAR.tmp" "$TLA_URL"
  actual="$(shasum -a 256 "$JAR.tmp" | awk '{print $1}')"
  if [ "$actual" != "$TLA_SHA256" ]; then
    echo "tla2tools.jar checksum mismatch: $actual" >&2
    rm -f "$JAR.tmp"
    exit 1
  fi
  mv "$JAR.tmp" "$JAR"
fi

selected=("${expectations[@]}")
if [ "$#" -gt 0 ]; then
  selected=()
  for name in "$@"; do
    entry="$name pass"
    for known in "${expectations[@]}" ${named[@]+"${named[@]}"}; do
      if [ "${known%% *}" = "$name" ]; then entry="$known"; fi
    done
    selected+=("$entry")
  done
fi

failed=0
for entry in "${selected[@]}"; do
  cfg="${entry%% *}"
  expect="${entry#* }"
  echo "== $cfg (expected: $expect)"
  # TLC's state files go outside the tree, and are removed after each run.
  scratch="$(mktemp -d "${TMPDIR:-/tmp}/tlc.XXXXXX")"
  mode=()
  if [ -n "${TLC_SIMULATE:-}" ]; then
    mode=(-simulate "num=$TLC_SIMULATE" -depth "${TLC_DEPTH:-100}")
  fi
  # TLC's per-minute progress lines go to the log as it runs, so a run the
  # job times out still shows how far it got.
  (cd "$SPEC_DIR" && { java -XX:+UseParallelGC -jar "../$JAR" -metadir "$scratch" \
    ${mode[@]+"${mode[@]}"} -deadlock -workers "${TLC_WORKERS:-auto}" -checkpoint 0 \
    -config "$cfg.cfg" "$MODULE.tla" 2>&1; echo $? >"$scratch/status"; }) \
    | tee "$scratch/tlc.log" | grep --line-buffered -E "^Progress\(" || true
  status="$(cat "$scratch/status")"
  output="$(cat "$scratch/tlc.log")"
  # CI uploads this directory, so a failing pass config keeps its whole trace.
  if [ -n "${TLA_TRACE_DIR:-}" ]; then
    mkdir -p "$TLA_TRACE_DIR"
    cp "$scratch/tlc.log" "$TLA_TRACE_DIR/$cfg.log"
  fi
  rm -rf "$scratch"
  echo "$output" | grep -E "states generated|distinct states|depth of the complete|^Error:|is violated|Finished in" | tail -5 || true
  case "$expect" in
    pass)
      if [ "$status" -ne 0 ] || grep -qE "is violated" <<<"$output"; then
        echo "   FAIL: expected no violation"
        if grep -qE "is violated" <<<"$output"; then
          echo "$output" | sed -n '/is violated/,/^[0-9]* states generated/p'
        else
          echo "$output" | tail -120
        fi
        failed=1
      fi
      ;;
    "violates "*)
      invariant="${expect#violates }"
      # The exact name: GroupTogether must not match GroupTogetherFresh.
      if ! grep -qE "Invariant ${invariant} is violated\." <<<"$output"; then
        echo "   FAIL: expected TLC to violate $invariant"
        echo "$output" | tail -60
        failed=1
      else
        # The trace, for the log.
        echo "$output" | sed -n '/is violated/,/^[0-9]* states generated/p' | head -150 || true
      fi
      ;;
    "loses "*)
      if ! grep -qE "Temporal properties were violated\." <<<"$output"; then
        echo "   FAIL: expected TLC to violate ${expect#loses }"
        echo "$output" | tail -60
        failed=1
      else
        echo "$output" | sed -n '/Temporal properties were violated/,/^[0-9]* states generated/p' | head -150 || true
      fi
      ;;
  esac
done

if [ "$failed" -ne 0 ]; then
  echo "TLA+ checks failed"
  exit 1
fi
echo "TLA+ checks passed"
