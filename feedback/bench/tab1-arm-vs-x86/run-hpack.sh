#!/bin/bash
# HPACK decoding and encoding of a DeathStarBench request, with the h2 crate.
source "$(dirname "$0")/case.sh"
measure_both hpack
