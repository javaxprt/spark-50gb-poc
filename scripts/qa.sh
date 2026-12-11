#!/usr/bin/env bash
# Runs the QA record checks: random CSV records compared with the Parquet output.
#   scripts/qa.sh [RUN_DATE]        optional env: QA_SEED, QA_SAMPLE_SIZE, QA_PORT
# Needs the cluster up and a finished run for RUN_DATE. Reads MinIO through a
# temporary port-forward and takes the keys from the Kubernetes Secret.
set -euo pipefail
ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
export KUBECONFIG="${KUBECONFIG:-$ROOT/.kube/config}"
RUN_DATE="${1:-${RUN_DATE:?usage: scripts/qa.sh YYYY-MM-DD}}"
PORT="${QA_PORT:-19000}"
VENV="$ROOT/.venv"

if [ ! -x "$VENV/bin/pytest" ] || ! "$VENV/bin/pip" freeze 2>/dev/null | grep -qx "$(grep '^duckdb' "$ROOT/qa/requirements.txt")"; then
  echo ">> Installing test tools into .venv"
  python3 -m venv "$VENV"
  "$VENV/bin/pip" install -q --disable-pip-version-check -r "$ROOT/qa/requirements.txt"
fi

secret() { kubectl -n storage get secret minio-credentials -o "jsonpath={.data.$1}" | base64 -d; }
export AWS_ACCESS_KEY_ID="$(secret rootUser)"
export AWS_SECRET_ACCESS_KEY="$(secret rootPassword)"
export QA_S3_ENDPOINT="localhost:$PORT"
export QA_RUN_DATE="$RUN_DATE"

kubectl -n storage port-forward svc/minio "$PORT:9000" >/dev/null 2>&1 &
FORWARD=$!
trap 'kill $FORWARD 2>/dev/null || true' EXIT
for _ in $(seq 1 30); do
  curl -s -o /dev/null "http://localhost:$PORT/minio/health/live" && break
  sleep 1
done

mkdir -p "$ROOT/.generated"
echo ">> QA record checks for $RUN_DATE"
cd "$ROOT/qa"
"$VENV/bin/pytest" -s --junitxml="$ROOT/.generated/qa-report.xml" "${@:2}"
