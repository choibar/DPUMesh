#!/bin/bash
# The memory a DPA thread reads and writes: of the host, of the Arm cores, of the DPU; 1,000 accesses each.
source "$(dirname "$0")/case.sh"
measure_scripts cost1 cost2 cost3 cost4 cost5 cost6 cost7 cost8
