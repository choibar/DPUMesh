#!/bin/bash
# Sender-driven: the host submits the DMA to the DPU, the Arm core the one back.
POD_ENV=DPUMESH_HOST_FWD=1
source "$(dirname "$0")/case.sh"
measure_rates DMESH_HOST_FWD=1 DMESH_ARM_DMA=rev
