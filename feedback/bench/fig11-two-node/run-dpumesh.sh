#!/bin/bash
# Before the first run and after a build: common/two-node.sh copy
source "$(dirname "$0")/case.sh"
# As figure 14a's dynamic setting: a new flow goes to the worker with the least instructions; scale-out and migration on.
PROXY_SETTINGS=(DMESH_AUTOSCALE=1 DMESH_FLOW_PLACEMENT=least-instr DMESH_SATURATION_INSTR_PS=800000000)
measure dpumesh
