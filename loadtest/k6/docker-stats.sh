#!/usr/bin/env bash
# Samples docker stats every 5 s into a CSV until killed: CPU and memory of task-service,
# PostgreSQL and Redis during a stress run, to explain what saturated first.
set -euo pipefail
OUT=${1:-loadtest/k6/results/docker-stats.csv}
echo "time,container,cpu_percent,mem_usage" > "$OUT"
while true; do
  ts=$(date -u +%Y-%m-%dT%H:%M:%SZ)
  docker stats --no-stream --format '{{.Name}},{{.CPUPerc}},{{.MemUsage}}' | sed "s/^/$ts,/" >> "$OUT"
  sleep 5
done
