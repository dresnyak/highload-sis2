#!/usr/bin/env bash
source "$(dirname "$0")/common.sh"
kubectl -n "$NS" scale deploy/task-service --replicas="$(kubectl -n "$NS" get hpa task-service -o jsonpath='{.spec.minReplicas}')"
sleep 30
begin e2-autoscale
( while true; do echo "$(now) $(kubectl -n "$NS" get hpa task-service --no-headers 2>/dev/null)"; sleep 10; done ) > "$OUT/hpa-watch.txt" &
WATCH=$!
"$ROOT/scripts/k6-run.sh" autoscale.js "$OUT/k6"
kill $WATCH
finish
