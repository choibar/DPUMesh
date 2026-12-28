#!/bin/bash
# Figure 13: one field of 16 B to 2 KB, not indexed (b); every header field is decoded.
source "$(dirname "$0")/case.sh"
measure_points < <(points_size)
