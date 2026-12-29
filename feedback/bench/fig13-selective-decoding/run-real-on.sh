#!/bin/bash
# Figure 13: the header fields of real deployments, not indexed (c); only the pseudo-headers are decoded.
source "$(dirname "$0")/case.sh"
measure_points DMESH_SELECTIVE_H2=1 < <(points_real)
