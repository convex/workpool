#!/bin/bash
# Usage: [SIZES="…"] [KINDS="…"] ./sweep.sh <label>
# Runs each size one job at a time against the deployed bench app, capturing
# per-function usage from the logs into results/<label>/logs.jsonl.
set -u
cd "$(dirname "$0")"
out=results/$1
mkdir -p "$out"
npx convex logs --jsonl --success > "$out/logs.jsonl" 2> "$out/logs.err" &
logs=$!
sleep 5
run() { # name kind size returnSize iterations
  echo "$1" >&2
  npx convex run bench:run \
    "{\"run\":\"$1\",\"kind\":\"$2\",\"size\":$3,\"returnSize\":$4,\"iterations\":$5}" \
    > "$out/$1.json" 2> "$out/$1.err" || echo "FAILED $1" >&2
  sleep 2
}
SIZES=${SIZES:-"102400 1000000 1048576 2097152 8388608 15728640"}
for kind in ${KINDS:-action mutation}; do
  for size in $SIZES; do
    iters=10; [ "$size" -gt 3000000 ] && iters=6
    run "args-$kind-$size" "$kind" "$size" 0 "$iters"
  done
  for size in $SIZES; do
    iters=10; [ "$size" -gt 3000000 ] && iters=6
    run "ret-$kind-$size" "$kind" 1000 "$size" "$iters"
  done
done
sleep 10
kill "$logs"
