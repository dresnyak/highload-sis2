#!/usr/bin/env bash
# usage: scripts/collect-metrics.sh <start RFC3339> <end RFC3339> <dir>
source "$(dirname "$0")/lib.sh"
START=$1; END=$2; DIR=$3
mkdir -p "$DIR/metrics"
kubectl -n monitoring port-forward svc/kps-kube-prometheus-stack-prometheus 19090:9090 >/dev/null 2>&1 &
PF=$!
trap 'kill $PF 2>/dev/null' EXIT
for _ in $(seq 1 30); do
  curl -sf http://localhost:19090/-/ready >/dev/null && break
  sleep 1
done
python3 "$ROOT/scripts/prom2csv.py" --url http://localhost:19090 --start "$START" --end "$END" --out "$DIR/metrics"
python3 "$ROOT/scripts/plot.py" "$DIR/metrics" "$DIR"
