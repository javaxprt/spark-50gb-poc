#!/usr/bin/env bash
# Triggers a DAG for one run date, follows it to the end and prints the result.
# Exits 0 when the run succeeds, 1 when it fails.
# Usage: trigger.sh [dag_id] [run_date]
source "$(dirname "$0")/lib.sh"
dag="${1:-nightly_transactions}"
run_date="${2:-$(yesterday)}"
echo ">> Triggering $dag for $run_date (the Airflow command takes about 30 seconds)"
run_id="$(trigger_dag "$dag" "$run_date")"
echo ">> Run $run_id; watch the pods in another terminal with: make watch-pods"
result=0
wait_for_run "$dag" "$run_id" "${TRIGGER_TIMEOUT:-14400}" || result=$?
app="$(app_of_run "$dag" "$run_id" || true)"
echo "RESULT: $dag $run_id -> $(run_state "$dag" "$run_id") (SparkApplication: ${app:-none}, state: $(app_state "$app" || true))"
exit $result
