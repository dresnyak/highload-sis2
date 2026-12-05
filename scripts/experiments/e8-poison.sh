#!/usr/bin/env bash
source "$(dirname "$0")/common.sh"
begin e8-poison
poison() {
  kubectl -n "$NS" delete pod kafka-poison --ignore-not-found
  kubectl -n "$NS" run kafka-poison --restart=Never --image=task-tracker:dev --image-pull-policy=Never \
    --env=KAFKA_BROKERS=kafka:9092 --command -- /usr/local/bin/kafka-poison -n 3
  sleep 20
  kubectl -n "$NS" logs kafka-poison
}
dlq() {
  kubectl -n "$NS" exec kafka-0 -- /opt/kafka/bin/kafka-console-consumer.sh --bootstrap-server localhost:9092 \
    --topic task-events.dlq --from-beginning --timeout-ms 10000 --property print.headers=true 2>/dev/null
}
after 60 poison
"$ROOT/scripts/k6-run.sh" constant.js "$OUT/k6" TARGET_RPS=500 DURATION=4m NAME=e8
dlq > "$OUT/dlq.txt" || true
finish
