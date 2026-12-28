#!/bin/bash
# The DPU sends every byte back: both directions.
source "$(dirname "$0")/case.sh"
measure_dma echo
