#!/bin/bash
# DPUMesh's proxy over DMA; its worker sleeps when idle.
source "$(dirname "$0")/case.sh"
start_proxy DMESH_BUSY_POLL=0
measure_fractions
