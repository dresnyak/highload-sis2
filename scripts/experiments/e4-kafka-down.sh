#!/usr/bin/env bash
source "$(dirname "$0")/common.sh"
begin e4-kafka-down
after 120 kubectl -n "$NS" scale statefulset/kafka --replicas=0
after 300 kubectl -n "$NS" scale statefulset/kafka --replicas=1
"$ROOT/scripts/k6-run.sh" constant.js "$OUT/k6" TARGET_RPS=1000 DURATION=10m NAME=e4
finish
