#!/bin/bash
# A connection may move to the less loaded worker. Scale-out is off, to see migration alone.
set -- DMESH_AUTOSCALE=1 DMESH_AUTOSCALE_SCALE=0 DMESH_SATURATION_INSTR_PS=1560000000
source "$(dirname "$0")/case.sh"
