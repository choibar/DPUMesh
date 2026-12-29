#!/bin/bash
# And a single-threaded runtime per worker.
source "$(dirname "$0")/case.sh"
start_proxy CPUS=0-15 DMESH_NUM_WORKERS=16 $QUEUES $UNMERGED
measure_pairs
