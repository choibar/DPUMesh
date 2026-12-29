# The DMA path alone: bench/dma, host library to DPU worker, no proxy and no gRPC. One worker on one Arm core.
source "$(dirname "$0")/../common/lib.sh"
measure_dma() { # <sink|echo>
    local size
    for size in ${SIZES:-64 1024 8064}; do
        dpu dma "logs/$bench/$case/dpu-$size.log" DMESH_MODE="$1"
        DPUMESH_PCI_ADDR=$HOST_PCI DPUMESH_POD_IP=10.99.2.1 BENCH_MODE=$1 BENCH_SIZE=$size BENCH_THREADS=${THREADS:-4} \
            BENCH_DURATION=${SECONDS_MEASURED:-8} taskset -c 2-15 "$ROOT/bench/dma/build/host/dpumesh_host" >"$logs/host-$size.log" 2>&1
        dpu stop
        echo "$size B: $(grep -h BENCH_DONE "$logs/host-$size.log" | cut -c1-300)" | tee -a "$logs/result.txt"
        ssh "$DPU" "grep -h BENCH_DONE $DPU_DIR/logs/$bench/$case/dpu-$size.log" | cut -c1-300 | tee -a "$logs/result.txt"
    done
}
