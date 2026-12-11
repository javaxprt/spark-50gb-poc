#!/usr/bin/env bash
# Drill: delete the driver pod in the middle of the job.
#
# Expected outcome: the job cannot continue without its driver, so the Spark
# operator's retry policy (restartPolicy OnFailure) submits the application
# again after the retry interval. The Airflow sensor keeps waiting through the
# retry, because it follows the SparkApplication and not one pod. The second
# attempt overwrites the same date folder, so the output is correct and not doubled.
source "$(dirname "$0")/lib.sh"
dag=nightly_transactions
run_date="${RUN_DATE:-$(yesterday)}"

run_id="$(trigger_dag "$dag" "$run_date")"
echo ">> Run $run_id started for $run_date"
app="$(wait_for_app_of_run "$dag" "$run_id")"
wait_for_executors "$app" 2
sleep "${DRILL_DELAY:-20}"
echo ">> Deleting driver pod $app-driver while $app is $(app_state "$app")"
kubectl -n "$JOBS_NS" delete pod "$app-driver" --grace-period=0 --force 2>&1 | grep -v Warning || true

echo ">> Application states seen while the operator recovers:"
last=""
for i in $(seq 1 60); do
  state="$(app_state "$app" || true)"
  [ "$state" != "$last" ] && { echo "  [$(date +%H:%M:%S)] $state"; last="$state"; }
  [ "$state" = "RUNNING" ] && [ "$i" -gt 5 ] && break
  sleep 3
done

wait_for_run "$dag" "$run_id" 3600 || fail "the DAG run did not succeed after the driver was deleted"
attempts="$(kubectl -n "$JOBS_NS" get sparkapplication "$app" -o jsonpath='{.status.executionAttempts}')"
echo ">> $app ended $(app_state "$app") after ${attempts:-?} attempts"
[ "$(app_state "$app")" = "COMPLETED" ] || fail "application state is $(app_state "$app")"
[ "${attempts:-1}" -ge 2 ] || fail "expected the operator to have retried the application"
"$ROOT/scripts/verify.sh" "$run_date"
pass "operator reran the job after the driver was deleted; output is correct with no duplicates"
