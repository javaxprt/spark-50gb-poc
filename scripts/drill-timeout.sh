#!/usr/bin/env bash
# Drill: a very small timeout. Runs nightly_transactions_timeout_drill, the same
# pipeline with a 30 second limit on the wait for Spark.
#
# Expected outcome: wait_for_spark_application fails about 30 to 60 seconds
# after it starts (the sensor checks every 30 seconds) instead of hanging,
# stop_spark_application then deletes the still-running application so it does
# not keep using the cluster, the run is marked failed and the alert is sent.
source "$(dirname "$0")/lib.sh"
dag=nightly_transactions_timeout_drill
run_date="${RUN_DATE:-$(yesterday)}"
before="$(alert_count "$dag")"

run_id="$(trigger_dag "$dag" "$run_date")"
echo ">> Run $run_id started for $run_date"
result=0; wait_for_run "$dag" "$run_id" 900 || result=$?
[ "$result" = "1" ] || fail "the run should have failed on the timeout (result $result)"

app="$(app_of_run "$dag" "$run_id" || true)"
seconds="$(airflow_db "select round(extract(epoch from (end_date - start_date))) from task_instance where dag_id='$dag' and run_id='$run_id' and task_id='wait_for_spark_application'")"
state="$(airflow_db "select state from task_instance where dag_id='$dag' and run_id='$run_id' and task_id='wait_for_spark_application'")"
echo ">> wait_for_spark_application: $state after ${seconds}s (limit 30s, checked every 30s)"
[ "$state" = "failed" ] || fail "the wait task is $state, expected failed"
[ "${seconds:-999}" -le 90 ] || fail "the wait task took ${seconds}s; it should stop within about a minute"
sleep 10
if kubectl -n "$JOBS_NS" get sparkapplication "$app" >/dev/null 2>&1; then
  fail "application $app is still there; stop_spark_application should have deleted it"
fi
pass "task failed on time and the running application $app was removed"
after="$(alert_count "$dag")"
echo ">> Alerts in Mailpit for $dag: before $before, after $after"
[ "$after" -gt "$before" ] || fail "no new alert arrived in Mailpit"
pass "alert fired"
