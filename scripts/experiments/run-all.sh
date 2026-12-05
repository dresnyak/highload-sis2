#!/usr/bin/env bash
cd "$(dirname "$0")"
for e in "${@:-e1-load e2-autoscale e4-kafka-down e8-poison e9-relay-failover}"; do
  for name in $e; do
    echo "######## $name $(date -u +%H:%M:%S)"
    ./"$name".sh || echo "######## $name exited with $?"
  done
done
echo "######## ALL DONE $(date -u +%H:%M:%S)"
