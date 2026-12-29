# One echo call at a time over one connection, 64 B to 256 KiB, one Arm core that never sleeps.
# Both cases run the same proxy binary, of the branch test/strawman-rtt, which can also serve TCP.
export DPU_DIR=${DPU_DIR:-dpumesh-tcp} TREE=${TREE:-$HOME/DPUMesh-rtt}
HOST_LIB=$TREE/build/lib BIN_DIR=$TREE/integrations/grpc/go/bin
source "$(dirname "$0")/../common/lib.sh"
measure_sizes() { # [KEY=VALUE...]
    local size
    start_proxy DMESH_DPA_MUX=64 MOCKS=../dpumesh-bench/linkerd2-proxy/target/release "$@"
    start_server 1
    for size in ${SIZES:-64 128 256 512 1024 2048 4096 8192 16384 32768 65536 131072 262144}; do
        client "$size" 1 -phases latency -sizes "$size" -conns 1 -warm 3s -dur "${SECONDS_MEASURED:-8}s"
        report "$logs/$size.json"
    done
}
