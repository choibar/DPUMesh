#!/bin/bash
# Figure 13: 1 to 32 fields of 16 B, with and without HPACK indexing (a); only the pseudo-headers are decoded.
source "$(dirname "$0")/case.sh"
measure_points DMESH_SELECTIVE_H2=1 < <(points_count)
