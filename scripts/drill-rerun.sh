#!/usr/bin/env bash
# Drill: run the DAG twice for the same date.
#
# Expected outcome: both runs succeed and the output after the second run is
# identical to the output after the first: same number of rows, same total,
# same content fingerprint. The second run replaced the date folder; it did
# not add to it.
source "$(dirname "$0")/lib.sh"
dag=nightly_transactions
run_date="${RUN_DATE:-$(yesterday)}"

for n in 1 2; do
  echo ">> Run $n of 2 for $run_date"
  run_id="$(trigger_dag "$dag" "$run_date")"
  wait_for_run "$dag" "$run_id" 3600 || fail "run $n failed"
  summary="$(output_summary "$run_date")"
  echo "   $summary"
  eval "summary_$n='$summary'"
done

a="$(echo "$summary_1" | jq -c '{rows, sum_amount, transactions, content_sha256}')"
b="$(echo "$summary_2" | jq -c '{rows, sum_amount, transactions, content_sha256}')"
[ "$a" = "$b" ] || fail "output changed between the two runs: $a vs $b"
"$ROOT/scripts/verify.sh" "$run_date"
pass "two runs for $run_date produced identical output: $a"
