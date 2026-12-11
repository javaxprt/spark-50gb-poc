#!/usr/bin/env bash
# Shared settings and helpers for the scripts in this folder.
# Each script works on its own (./scripts/verify.sh 2026-12-09) or through make.
set -euo pipefail

ROOT="${ROOT:-$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)}"
export KUBECONFIG="${KUBECONFIG:-$ROOT/.kube/config}"
export PATH="$ROOT/bin:$PATH"
JOBS_NS=spark-jobs
AIRFLOW_NS=airflow
mkdir -p "$ROOT/.generated"

yesterday() { python3 -c "import datetime; print(datetime.date.today() - datetime.timedelta(days=1))"; }

# Runs a command inside the Airflow scheduler container.
airflow_exec() {
  kubectl -n "$AIRFLOW_NS" exec airflow-scheduler-0 -c scheduler -- "$@"
}

# Runs one SQL statement against the Airflow metadata database. Much faster
# than the `airflow` command line (about 30 seconds per call), so it is used for polling.
airflow_db() {
  kubectl -n "$AIRFLOW_NS" exec airflow-postgresql-0 -- sh -c \
    "PGPASSWORD=\"\$POSTGRES_PASSWORD\" psql -U postgres -d postgres -tA -F' ' -c \"$1\"" 2>/dev/null
}

# trigger_dag <dag_id> <run_date> -> prints the new run id.
trigger_dag() {
  local dag="$1" run_date="$2" run_id
  run_id="manual__${run_date}__$(date -u +%Y%m%dT%H%M%S)"
  airflow_exec airflow dags trigger "$dag" --run-id "$run_id" --conf "{\"run_date\": \"$run_date\"}" >/dev/null 2>&1
  echo "$run_id" | tee "$ROOT/.generated/last-run-$dag"
}

run_state() { airflow_db "select state from dag_run where dag_id='$1' and run_id='$2'"; }

# wait_for_run <dag_id> <run_id> [timeout_seconds] -> returns 0 on success, 1 on failed, 2 on timeout.
wait_for_run() {
  local dag="$1" run_id="$2" timeout="${3:-3600}" start last="" state tasks
  start=$(date +%s)
  while true; do
    state="$(run_state "$dag" "$run_id" || true)"; state="${state:-pending}"
    tasks="$(airflow_db "select string_agg(task_id || '=' || coalesce(state,'none'), ' ' order by start_date nulls last) from task_instance where dag_id='$dag' and run_id='$run_id'" || true)"
    if [ "$state $tasks" != "$last" ]; then
      echo "  [$(date +%H:%M:%S)] run=$state  $tasks"
      last="$state $tasks"
    fi
    case "$state" in success) return 0 ;; failed) return 1 ;; esac
    if [ $(( $(date +%s) - start )) -ge "$timeout" ]; then echo "  timed out after ${timeout}s" >&2; return 2; fi
    sleep 5
  done
}

# Name of the SparkApplication created by a run (read from XCom in the database).
app_of_run() {
  airflow_db "select trim(both '\\\"' from value::text) from xcom where dag_id='$1' and run_id='$2' and task_id='submit_spark_application' and key='return_value'"
}

# wait_for_app_of_run <dag_id> <run_id> -> prints the application name once it exists.
wait_for_app_of_run() {
  local app="" i
  for i in $(seq 1 120); do
    app="$(app_of_run "$1" "$2" || true)"
    [ -n "$app" ] && { echo "$app"; return 0; }
    sleep 3
  done
  echo "no SparkApplication was submitted by $1 $2" >&2; return 1
}

app_state() { kubectl -n "$JOBS_NS" get sparkapplication "$1" -o jsonpath='{.status.applicationState.state}' 2>/dev/null; }

# wait_for_executors <app> <count>: waits until that many executors of the application are Running.
wait_for_executors() {
  local app="$1" want="$2" have i
  for i in $(seq 1 120); do
    have=$(kubectl -n "$JOBS_NS" get pods -l "spark-role=executor,sparkoperator.k8s.io/app-name=$app" --field-selector=status.phase=Running -o name 2>/dev/null | wc -l | tr -d ' ')
    [ "$have" -ge "$want" ] && return 0
    sleep 3
  done
  echo "executors of $app did not reach $want Running" >&2; return 1
}

# Number of alert mails in Mailpit whose subject contains the given text.
alert_count() {
  airflow_exec python -c "
import json, sys, urllib.request, urllib.parse
q = urllib.parse.quote('subject:\"' + sys.argv[1] + '\"')
print(json.load(urllib.request.urlopen('http://mailpit-http.airflow.svc.cluster.local/api/v1/search?query=' + q))['messages_count'])" "$1" 2>/dev/null
}

# Content fingerprint and counts of the output for a date (JSON on one line).
output_summary() { airflow_exec python /opt/airflow/dags/pipeline_common.py summary --run-date "$1" 2>/dev/null | tail -1; }

pass() { echo "PASS: $*"; }
fail() { echo "FAIL: $*" >&2; exit 1; }
