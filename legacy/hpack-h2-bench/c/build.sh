#!/usr/bin/env bash
# ladder benches (C side). Run on the DPU, pin a core: taskset -c 12 ./<bin> ...
cd "$(dirname "$0")"
router=../../../apps/dmesh-router-cpp
gcc -O2 -Wall -I$router/vendor -o nghttp2_bench nghttp2_bench.c /lib/aarch64-linux-gnu/libnghttp2.so.14
gcc -O2 -Wall -I$router/src -o dsb_bench dsb_bench.c
echo "built: nghttp2_bench (h2 termination pair), dsb_bench (walker/lean-C hpack)"
