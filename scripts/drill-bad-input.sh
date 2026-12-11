#!/usr/bin/env bash
# Drill: bad input. Uses two dates of its own so the good data is not touched.
#
#   1. Empty file   -> expected: check_input fails at once (an empty file is not
#                      retried; only a missing file is), Spark is never started,
#                      alert sent.
#   2. Corrupt file -> expected: the file exists, so Spark starts, finds no valid
#                      rows and exits with an error without writing output. The
#                      operator retries, the application ends FAILED, the sensor
#                      turns red and the alert is sent.
source "$(dirname "$0")/lib.sh"
dag=nightly_transactions
empty_date=1999-01-01
corrupt_date=1999-01-02

echo ">> Uploading an empty file for $empty_date and a corrupt one for $corrupt_date"
airflow_exec python -c "
import os, sys
sys.path.insert(0, '/opt/airflow/dags')
import pipeline_common as c
cfg = c.load_config(); s3 = c._s3().get_conn(); bucket = cfg['s3']['landingBucket']
s3.put_object(Bucket=bucket, Key=c.input_key(cfg, '$empty_date'), Body=b'')
s3.put_object(Bucket=bucket, Key=c.input_key(cfg, '$corrupt_date'), Body=os.urandom(2 * 1024 * 1024))
print('uploaded')" 2>/dev/null | grep uploaded

before="$(alert_count FAILED)"

echo ">> 1. Empty input"
run_id="$(trigger_dag "$dag" "$empty_date")"
result=0; wait_for_run "$dag" "$run_id" 900 || result=$?
[ "$result" = "1" ] || fail "the run with empty input should have failed (result $result)"
[ -z "$(app_of_run "$dag" "$run_id" || true)" ] || fail "Spark should not have been started for an empty file"
pass "empty input: check_input failed and no SparkApplication was created"

echo ">> 2. Corrupt input"
run_id="$(trigger_dag "$dag" "$corrupt_date")"
result=0; wait_for_run "$dag" "$run_id" 1800 || result=$?
app="$(app_of_run "$dag" "$run_id" || true)"
[ "$result" = "1" ] || fail "the run with corrupt input should have failed (result $result)"
echo ">> $app ended $(app_state "$app") after $(kubectl -n "$JOBS_NS" get sparkapplication "$app" -o jsonpath='{.status.executionAttempts}') attempts"
kubectl -n "$JOBS_NS" logs "$app-driver" 2>/dev/null | grep -E "^ERROR no valid rows" || true
[ "$(app_state "$app")" = "FAILED" ] || fail "application state is $(app_state "$app"), expected FAILED"
pass "corrupt input: SparkApplication FAILED and the sensor turned the task red"

sleep 5
after="$(alert_count FAILED)"
echo ">> Alerts in Mailpit with FAILED in the subject: before $before, after $after"
[ "$after" -gt "$before" ] || fail "no new alert arrived in Mailpit"
pass "alerts fired (open them with: make ui-alerts)"
