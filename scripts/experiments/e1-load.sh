#!/usr/bin/env bash
source "$(dirname "$0")/common.sh"
begin e1-load
"$ROOT/scripts/k6-run.sh" load.js "$OUT/rest"
"$ROOT/scripts/k6-run.sh" grpc-load.js "$OUT/grpc"
finish
