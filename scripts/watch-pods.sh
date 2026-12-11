#!/usr/bin/env bash
# Prints the Spark lifecycle every 3 seconds: the SparkApplication state and
# the driver and executor pods. Run it in a second terminal during `make trigger`.
source "$(dirname "$0")/lib.sh"
while true; do
  echo "---- $(date +%H:%M:%S) ----"
  kubectl -n "$JOBS_NS" get sparkapplications --no-headers 2>/dev/null \
    -o custom-columns='APP:.metadata.name,STATE:.status.applicationState.state,ATTEMPTS:.status.executionAttempts' || true
  kubectl -n "$JOBS_NS" get pods -l spark-role --no-headers 2>/dev/null \
    -o custom-columns='POD:.metadata.name,ROLE:.metadata.labels.spark-role,PHASE:.status.phase,NODE:.spec.nodeName' || true
  sleep 3
done
