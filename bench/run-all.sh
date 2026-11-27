#!/usr/bin/env bash
# Runs the gRPC vs REST matrix of SPEC §12 and writes bench/results/results.{csv,md}.
#   protocol {grpc, rest} x op {get, list, create} x concurrency {1, 16, 64}
#   1) CACHE_ENABLED=true   2) CACHE_ENABLED=false   3) FAULT_UNAVAILABLE_RATE=0.1 (retry cost)
# Prerequisite: the stack is up and seeded (docker compose up -d; go run ./cmd/seed).
set -euo pipefail
cd "$(dirname "$0")/.."

REQUESTS=${REQUESTS:-20000}
# create needs a fresh disk write per call; CREATE_REQUESTS lets a slow disk finish in time.
CREATE_REQUESTS=${CREATE_REQUESTS:-$REQUESTS}
n_for() { if [ "$1" = create ]; then echo "$CREATE_REQUESTS"; else echo "$REQUESTS"; fi; }
WARMUP=${WARMUP:-2000}
export JWT_SECRET=${JWT_SECRET:-change-me-dev-secret}
OUT=bench/results/results.csv
rm -f "$OUT"

wait_ready() {
  for _ in $(seq 1 60); do
    # 401 = nginx and a task-service replica answer (no token sent).
    if [ "$(curl -s -o /dev/null -w '%{http_code}' http://localhost:8080/v1/tasks)" = "401" ]; then
      return 0
    fi
    sleep 1
  done
  echo "task-service did not start" >&2
  exit 1
}

# restart_service KEY=VALUE...: recreate the task-service replicas with the given env.
restart_service() {
  env "$@" docker compose up -d --build --force-recreate task-service nginx >/dev/null 2>&1
  docker compose exec -T redis redis-cli FLUSHALL >/dev/null
  wait_ready
}

go build -o bin/bench ./cmd/bench

matrix() {
  local label=$1; shift
  for op in get list create; do
    for c in 1 16 64; do
      for p in grpc rest; do
        ./bin/bench -protocol "$p" -op "$op" -concurrency "$c" \
          -requests "$(n_for "$op")" -warmup "$WARMUP" -label "$label" -csv "$OUT"
      done
    done
  done
}

echo "=== cache=on ==="
restart_service CACHE_ENABLED=true
matrix "cache=on"

echo "=== cache=off ==="
restart_service CACHE_ENABLED=false
matrix "cache=off"

echo "=== fault: 10% UNAVAILABLE ==="
restart_service CACHE_ENABLED=true FAULT_UNAVAILABLE_RATE=0.1
for op in get create; do
  for p in grpc rest; do
    ./bin/bench -protocol "$p" -op "$op" -concurrency 16 \
      -requests "$(n_for "$op")" -warmup "$WARMUP" -label "fault=unavailable 10%" -csv "$OUT"
  done
done

# Back to the working configuration.
restart_service CACHE_ENABLED=true

go run ./cmd/benchreport -in "$OUT" -out bench/results/results.md
echo "done: bench/results/results.md"
