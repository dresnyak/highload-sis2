#!/usr/bin/env bash
source "$(dirname "$0")/common.sh"
begin e9-relay-failover
kill_leader() {
  local ip pod
  ip=$(kubectl -n "$NS" exec postgres-primary-0 -- psql -U tasks -d tasks -tAc \
    "select a.client_addr from pg_locks l join pg_stat_activity a using (pid) where l.locktype='advisory' and l.granted limit 1")
  pod=$(kubectl -n "$NS" get pods -l app=outbox-relay -o jsonpath="{.items[?(@.status.podIP=='$ip')].metadata.name}")
  echo "leader ip=$ip pod=$pod"
  kubectl -n "$NS" delete pod "$pod" --wait=false
}
after 120 kill_leader
"$ROOT/scripts/k6-run.sh" constant.js "$OUT/k6" TARGET_RPS=1000 DURATION=6m NAME=e9
finish
