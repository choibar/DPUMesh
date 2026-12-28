#!/bin/bash
# Figure 13: the header fields of real deployments, not indexed (c); every header field is decoded.
source "$(dirname "$0")/case.sh"
measure_points < <(points_real)
