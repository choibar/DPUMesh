#!/bin/bash
# Figure 13: one field of 16 B to 2 KB, not indexed (b); only the pseudo-headers are decoded.
source "$(dirname "$0")/case.sh"
measure_points DMESH_SELECTIVE_H2=1 < <(points_size)
