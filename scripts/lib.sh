#!/usr/bin/env bash
set -euo pipefail
export MSYS_NO_PATHCONV=1
NS=${NS:-task-tracker}
ROOT=$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd -W 2>/dev/null || pwd)
MACHINE=${MACHINE:-"AMD Ryzen 5 4600H 6C/12T, 19.4 GB RAM, Docker Desktop WSL2 (12 CPU / 9.4 GB), kind 3 nodes, Docker disk on NVMe SSD"}

now() { date -u +%Y-%m-%dT%H:%M:%SZ; }

snapshot() {
  local out=$1 label=$2
  {
    echo "# $label $(now)"
    kubectl -n "$NS" get hpa,deploy,pods -o wide
    echo
    kubectl top nodes 2>/dev/null || true
    echo
    kubectl -n "$NS" get pods -o jsonpath='{range .items[*]}{.metadata.name}{"\t"}{.spec.containers[0].image}{"\n"}{end}'
  } >> "$out/cluster-state.txt"
}

flush_redis() {
  kubectl -n "$NS" exec redis-0 -- redis-cli FLUSHALL >/dev/null
}

verify_events() {
  local since=$1 out=$2
  kubectl -n "$NS" delete job verify-events --ignore-not-found >/dev/null
  cat <<YAML | kubectl apply -f - >/dev/null
apiVersion: batch/v1
kind: Job
metadata: {name: verify-events, namespace: $NS}
spec:
  backoffLimit: 0
  template:
    spec:
      restartPolicy: Never
      containers:
        - name: verify
          image: task-tracker:dev
          imagePullPolicy: Never
          command: ["/usr/local/bin/verify-events", "-since", "$since"]
          env:
            - name: PRIMARY_DSN
              valueFrom: {secretKeyRef: {name: task-tracker, key: PRIMARY_DSN}}
YAML
  wait_job verify-events 1800
  kubectl -n "$NS" logs job/verify-events | tee "$out/verify-events.txt"
}

wait_job() {
  local job=$1 timeout=${2:-7200} waited=0
  while true; do
    local s
    s=$(kubectl -n "$NS" get job "$job" -o jsonpath='{.status.succeeded}{"/"}{.status.failed}' 2>/dev/null || echo "/")
    [[ $s == 1/* ]] && return 0
    [[ $s == */1 || $s == */2 || $s == */3 ]] && return 1
    sleep 10; waited=$((waited + 10))
    (( waited >= timeout )) && return 1
  done
}

drain_outbox() {
  for _ in $(seq 1 60); do
    local n
    n=$(kubectl -n "$NS" exec postgres-primary-0 -- psql -U tasks -d tasks -tAc "select count(*) from outbox")
    [[ $n == 0 ]] && return 0
    sleep 5
  done
}

wait_consumer_caught_up() {
  for _ in $(seq 1 60); do
    local lag
    lag=$(kubectl -n "$NS" exec kafka-0 -- /opt/kafka/bin/kafka-consumer-groups.sh --bootstrap-server localhost:9092 \
      --describe --group task-history 2>/dev/null | awk 'NR>1 && $6 ~ /^[0-9]+$/ {s+=$6} END {print s+0}')
    [[ $lag == 0 ]] && return 0
    sleep 5
  done
}
