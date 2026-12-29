# 64 B echo calls at a fixed rate over one connection (open loop), one Arm core that never sleeps.
# All cases run the same proxy binary and host library, of the branch test/desc-event.
export DPU_DIR=${DPU_DIR:-dpumesh-descev} TREE=${TREE:-$HOME/DPUMesh-descev}
HOST_LIB=$TREE/build/lib BIN_DIR=$TREE/integrations/grpc/go/bin
source "$(dirname "$0")/../common/lib.sh"
measure_rates() { # [KEY=VALUE...]
    local rate
    start_proxy DMESH_DPA_MUX=64 MOCKS=../dpumesh-bench/linkerd2-proxy/target/release "$@"
    start_server 1
    for rate in ${RATES:-1000 4000 8000 12000 16000 20000}; do
        # With descriptor events this branch's library crashes when a client ends, after its result is out.
        (client "$rate" 1 -phases rate -rate "$rate" -sizes 64 -conns 1 -warm 5s -dur "${SECONDS_MEASURED:-10}s") 2>"$logs/$rate.end" ||
            grep -q "errors 0$" "$logs/$rate.log" || { cat "$logs/$rate.end" >&2; exit 1; }
        sed -n 's/^RESULT_JSON //p' "$logs/$rate.out" >"$logs/$rate.json"
        report "$logs/$rate.json"
    done
}
