#!/bin/bash
# Host to DPU only: the most copies per second.
source "$(dirname "$0")/case.sh"
measure_dma sink
