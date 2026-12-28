#!/bin/bash
# DPUMesh-TCP: the same proxy, reached through the TCP stacks of the host and of the Arm cores.
VIA=tcp
source "$(dirname "$0")/case.sh"
measure_sizes TCP=1
