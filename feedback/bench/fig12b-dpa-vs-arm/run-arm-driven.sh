#!/bin/bash
# Arm-driven: the proxy's Arm core submits the DMA of both directions.
source "$(dirname "$0")/case.sh"
measure_rates DMESH_ARM_DMA=both
