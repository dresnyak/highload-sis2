#!/usr/bin/env bash
source "$(dirname "${BASH_SOURCE[0]}")/../lib.sh"

begin() {
  NAME=$1
  OUT="$ROOT/results/sis4/$NAME"
  mkdir -p "$OUT"
  : > "$OUT/cluster-state.txt"
  flush_redis
  START=$(now)
  echo "$START" > "$OUT/start.txt"
  snapshot "$OUT" before
  echo "== $NAME started at $START"
}

after() {
  local delay=$1; shift
  ( sleep "$delay"; echo "== [$(now)] $*" | tee -a "$OUT/events.txt"; "$@" >> "$OUT/events.txt" 2>&1 ) &
}

finish() {
  wait || true
  END=$(now)
  echo "$END" > "$OUT/end.txt"
  snapshot "$OUT" after
  drain_outbox || echo "outbox not empty after waiting" | tee -a "$OUT/events.txt"
  wait_consumer_caught_up || echo "consumer lag not zero after waiting" | tee -a "$OUT/events.txt"
  verify_events "$START" "$OUT" || true
  "$ROOT/scripts/collect-metrics.sh" "$START" "$(now)" "$OUT" || true
  echo "== $NAME finished, results in $OUT"
}

helm_app() {
  helm upgrade task-tracker "$ROOT/deploy/helm/task-tracker" -n "$NS" --reuse-values "$@" --wait --timeout 10m
}
