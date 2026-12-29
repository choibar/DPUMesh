#!/bin/bash
# The connection is scaled out over the workers.
set -- DMESH_AUTOSCALE=1 DMESH_FLOW_PLACEMENT=least-instr DMESH_SATURATION_INSTR_PS=800000000
source "$(dirname "$0")/case.sh"
