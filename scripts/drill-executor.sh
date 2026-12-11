#!/usr/bin/env bash
# Drill: delete an executor pod in the middle of the job.
#
# Expected outcome: the SparkApplication stays RUNNING (it never restarts), the
# driver asks Kubernetes for a replacement executor and reruns only the tasks
# that were on the lost one, the DAG run ends green and `verify` passes.
source "$(dirname "$0")/lib.sh"
dag=nightly_transactions
run_date="${RUN_DATE:-$(yesterday)}"

run_id="$(trigger_dag "$dag" "$run_date")"
echo ">> Run $run_id started for $run_date"
app="$(wait_for_app_of_run "$dag" "$run_id")"
wait_for_executors "$app" 2
sleep "${DRILL_DELAY:-20}"   # let the executors get into the read stage
victim="$(kubectl -n "$JOBS_NS" get pods -l "spark-role=executor,sparkoperator.k8s.io/app-name=$app" --field-selector=status.phase=Running -o name | head -1)"
echo ">> Deleting $victim while $app is $(app_state "$app")"
kubectl -n "$JOBS_NS" delete "$victim" --grace-period=0 --force 2>&1 | grep -v Warning || true

wait_for_run "$dag" "$run_id" 3600 || fail "the DAG run did not succeed after losing an executor"
attempts="$(kubectl -n "$JOBS_NS" get sparkapplication "$app" -o jsonpath='{.status.executionAttempts}')"
echo ">> Driver log lines about the lost executor and the rerun tasks:"
kubectl -n "$JOBS_NS" logs "$app-driver" | grep -E "Lost executor|Executor lost|Resubmitt|was lost|Lost task|ExecutorLostFailure" | head -8 || true
[ "$(app_state "$app")" = "COMPLETED" ] || fail "application state is $(app_state "$app")"
[ "${attempts:-1}" = "1" ] || fail "the application was restarted ($attempts attempts); only tasks should have been rerun"
"$ROOT/scripts/verify.sh" "$run_date"
pass "job survived the loss of an executor in a single attempt and the output is correct"
