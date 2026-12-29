#!/bin/bash
# A pass reads the tail of each ring by itself.
source "$(dirname "$0")/case.sh"
measure_connections DMESH_MUX_TAILS=each
