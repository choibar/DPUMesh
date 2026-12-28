# bench/dma's echo of 64 B with one message in flight on each connection. The DPA thread's own counters
# say how long a pass over the rings takes. Programs of the branch test/arm-dma-pr.
export DPU_DIR=${DPU_DIR:-dpumesh-armdma} TREE=${TREE:-$HOME/DPUMesh-armdma}
source "$(dirname "$0")/../common/lib.sh"
measure_connections() { # [KEY=VALUE...]
    local n
    for n in ${CONNECTIONS:-1 4 16 32}; do
        dpu dma "logs/$bench/$case/dpu-$n.log" BIN=apps/dma_bench/build/dpumesh_dpu DMESH_MODE=echo DMESH_BUSY_POLL=0 \
            DMESH_DPA_MUX=64 DMESH_DPA_MUX_STATS=1 "$@"
        LD_LIBRARY_PATH=$TREE/build/lib DPUMESH_PCI_ADDR=$HOST_PCI DPUMESH_POD_IP=10.0.0.1 BENCH_THREADS=$n BENCH_MODE=echo \
            BENCH_SIZE=64 BENCH_WINDOW=64 BENCH_DURATION=${SECONDS_MEASURED:-8} taskset -c 2-15 \
            "$TREE/apps/dma_bench/build/dpumesh_host" >"$logs/host-$n.log" 2>&1
        dpu stop
        ssh "$DPU" "cat $DPU_DIR/logs/$bench/$case/dpu-$n.log" >"$logs/dpu-$n.log"
        # A line per second; the middle one of those with all rings.
        grep -oE "rings=$n .*" "$logs/dpu-$n.log" | grep -oE 'passes/s=[0-9]+|reads/pass=[0-9.]+' | paste - - | sort -t= -k2 -n | awk -F'[=\t]' -v n="$n" '
            { passes[NR] = $2; reads[NR] = $4 }
            END { m = int((NR + 1) / 2); printf "%d rings: %.1f us per pass, %.1f reads per pass\n", n, 1e6 / passes[m], reads[m] }' | tee -a "$logs/result.txt"
    done
}
