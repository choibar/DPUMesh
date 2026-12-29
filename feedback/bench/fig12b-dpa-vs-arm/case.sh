# 64 B echo calls at a fixed rate over one connection (open loop), one Arm core that never sleeps.
# All cases run the same proxy binary and host library, of the branch test/arm-dma-pr.
export DPU_DIR=${DPU_DIR:-dpumesh-armdma} TREE=${TREE:-$HOME/DPUMesh-armdma}
HOST_LIB=$TREE/build/lib BIN_DIR=$TREE/integrations/grpc/go/bin
source "$(dirname "$0")/../common/lib.sh"
measure_rates() { # [KEY=VALUE...]
    local rate
    start_proxy DMESH_DPA_MUX=64 MOCKS=../dpumesh-bench/linkerd2-proxy/target/release "$@"
    start_server 1
    for rate in ${RATES:-500 $(seq 2000 2000 22000)}; do
        client "$rate" 1 -phases rate -rate "$rate" -sizes 64 -conns 1 -warm 5s -dur "${SECONDS_MEASURED:-10}s"
        report "$logs/$rate.json"
    done
}
