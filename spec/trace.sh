#!/bin/sh
# Usage: spec/trace.sh <config>.cfg
# Runs TLC and prints only the verdict and the steps of any counterexample.
"$(dirname "$0")/run.sh" "$@" 2>&1 | grep -E "^(Error|State [0-9]+:|Invariant|Temporal|Model checking completed|[0-9]+ states generated|Back to state|Finished)" | sed -E 's/ line [0-9]+, col.*//'
