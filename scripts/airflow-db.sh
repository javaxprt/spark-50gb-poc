#!/usr/bin/env bash
# Runs one SQL statement against the Airflow metadata database and prints the rows.
# Usage: airflow-db.sh "select dag_id, state from dag_run"
source "$(dirname "$0")/lib.sh"
airflow_db "$1"
