#!/bin/bash
# And the requests of a connection processed in its own task.
source "$(dirname "$0")/case.sh"
start_proxy CPUS=0-15 DMESH_NUM_WORKERS=16 $QUEUES
measure_pairs
