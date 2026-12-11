#!/usr/bin/env bash
# Drill: leave finished applications alone and watch the time to live remove them.
#
# Expected outcome: a finished SparkApplication keeps its driver pod in
# Completed (logs still readable) until timeToLiveSeconds after it ended
# (spark.timeToLiveSeconds in the pipeline chart, 300 locally). Then the
# operator deletes the SparkApplication, and Kubernetes garbage collection
# removes the driver pod it owned.
source "$(dirname "$0")/lib.sh"

apps="$(kubectl -n "$JOBS_NS" get sparkapplications -o json | jq -r '.items[] | select(.status.applicationState.state=="COMPLETED" or .status.applicationState.state=="FAILED") | .metadata.name')"
[ -n "$apps" ] || fail "no finished SparkApplication to watch; run 'make trigger' first"
app="$(echo "$apps" | tail -1)"
ttl="$(kubectl -n "$JOBS_NS" get sparkapplication "$app" -o jsonpath='{.spec.timeToLiveSeconds}')"
ended="$(kubectl -n "$JOBS_NS" get sparkapplication "$app" -o jsonpath='{.status.terminationTime}')"
echo ">> Watching $app: state $(app_state "$app"), ended $ended, time to live ${ttl}s"
kubectl -n "$JOBS_NS" get pod "$app-driver" --no-headers 2>/dev/null || true

for i in $(seq 1 $(( (ttl + 180) / 10 ))); do
  if ! kubectl -n "$JOBS_NS" get sparkapplication "$app" >/dev/null 2>&1; then
    echo "  [$(date -u +%H:%M:%S) UTC] SparkApplication $app is gone"
    sleep 10
    if kubectl -n "$JOBS_NS" get pod "$app-driver" >/dev/null 2>&1; then
      fail "driver pod $app-driver is still there"
    fi
    pass "time to live removed $app and its driver pod (ended $ended, ttl ${ttl}s)"
    exit 0
  fi
  [ $(( i % 6 )) -eq 0 ] && echo "  [$(date -u +%H:%M:%S) UTC] still present"
  sleep 10
done
fail "$app was not removed within $((ttl + 180))s"
