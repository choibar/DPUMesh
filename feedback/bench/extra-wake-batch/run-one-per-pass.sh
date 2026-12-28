#!/bin/bash
# One completion per pass, the next pass at once.
source "$(dirname "$0")/case.sh"
measure_rates DMESH_WAKE_EACH=pass
