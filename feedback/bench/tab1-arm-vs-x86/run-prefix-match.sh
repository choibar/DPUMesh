#!/bin/bash
# Longest prefix of a path among 64 routes. Our own program: the paper's is not in the repository.
source "$(dirname "$0")/case.sh"
measure_both prefix-match
