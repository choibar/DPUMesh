#!/bin/bash
# Figure 13: 1 to 32 fields of 16 B, with and without HPACK indexing (a); every header field is decoded.
source "$(dirname "$0")/case.sh"
measure_points < <(points_count)
