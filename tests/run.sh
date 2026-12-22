#!/bin/sh
# run.sh <name> <command...>: runs one test and prints one line for it, and the
# test's own output only when it fails.
name=$1
shift
log=$(mktemp)
trap 'rm -f "$log"' EXIT
"$@" >"$log" 2>&1
status=$?
if [ "$status" = 0 ]; then
    echo "PASS $name"
else
    cat "$log"
    echo "FAIL $name (exit $status)"
    exit 1
fi
