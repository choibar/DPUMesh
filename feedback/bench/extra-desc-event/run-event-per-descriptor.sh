#!/bin/bash
# Every descriptor of the DPU arrives as an event of its own.
POD_ENV=DPUMESH_DESC_EVENT=1
source "$(dirname "$0")/case.sh"
measure_rates DMESH_DESC_EVENT=1
