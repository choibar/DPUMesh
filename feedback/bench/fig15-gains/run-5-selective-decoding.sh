#!/bin/bash
# And selective HPACK decoding: all of DPUMesh.
source "$(dirname "$0")/case.sh"
start_proxy CPUS=0-15 DMESH_NUM_WORKERS=16 $QUEUES DMESH_SELECTIVE_H2=1
measure_pairs
