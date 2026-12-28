#!/bin/bash
# DMA instead of TCP; the rest as in the strawman: one work-stealing runtime, a task per request.
source "$(dirname "$0")/case.sh"
start_proxy CPUS=0-15 DMESH_NUM_WORKERS=16 $QUEUES PLAIN=1 $UNMERGED
measure_pairs
