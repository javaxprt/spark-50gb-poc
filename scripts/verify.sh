#!/usr/bin/env bash
# Checks the Parquet output for one run date against the numbers the data
# generator wrote down (_expected.json): the output exists, there is one row
# per customer, and the customer count, transaction count and total match.
# Usage: verify.sh [run_date]
source "$(dirname "$0")/lib.sh"
run_date="${1:-$(yesterday)}"
echo ">> Verifying output for $run_date"
# Keep the result lines; drop Airflow's own log lines. pipefail keeps the exit code of the check.
airflow_exec python /opt/airflow/dags/pipeline_common.py verify --run-date "$run_date" 2>&1 \
  | grep -E "^(PASS|FAIL|VERIFY|      output)"
