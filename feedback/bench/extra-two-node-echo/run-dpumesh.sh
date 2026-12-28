#!/bin/bash
# DPUMesh: DPA threads issue the DMA and the RDMA.
source "$(dirname "$0")/case.sh"
measure_rates DMESH_BUSY_POLL=1
