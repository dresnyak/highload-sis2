#!/usr/bin/env bash
source "$(dirname "$0")/common.sh"
helm_app --set taskService.hpa.enabled=false --set taskService.replicas=1
kubectl -n "$NS" rollout status deploy/task-service
begin e0-capacity
"$ROOT/scripts/k6-run.sh" stress.js "$OUT/k6" STEPS=100,200,300,400,500,600,800,1000,1200 HOLD=1m PROTOCOL=rest
finish
helm_app --set taskService.hpa.enabled=true
