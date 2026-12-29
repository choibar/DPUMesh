#!/bin/bash
# DPUMesh: a pass reads the session's tail table, one line for 16 rings.
source "$(dirname "$0")/case.sh"
measure_connections
