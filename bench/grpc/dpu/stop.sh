#!/bin/bash
# stop.sh <name...>: stops what start.sh started (proxy, mock-identity, ...) with
# SIGTERM, with SIGKILL after 10 s, and says how each one ended.
run=$(cd "$(dirname "$0")" && pwd)/run
for name in "$@"; do
    pid=$(cat "$run/$name.pid" 2>/dev/null) || continue
    kill -TERM "$pid" 2>/dev/null || { echo "$name: not running"; continue; }
    for _ in $(seq 1 20); do
        kill -0 "$pid" 2>/dev/null || break
        sleep 0.5
    done
    if kill -0 "$pid" 2>/dev/null; then
        echo "$name: still alive after 10s, KILL"
        kill -KILL "$pid"
    else
        echo "$name: exited"
    fi
done
