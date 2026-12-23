# The environment of start.sh. BENCH_L7=1 keeps the proxy's HTTP/2 termination;
# without it the policy is opaque (L4).
dir=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
source "$dir/../../proxy-env.sh"
export LINKERD2_PROXY_LOG=${LINKERD2_PROXY_LOG:-warn}
proxy_env 17000 grpc-bench
[ "${BENCH_L7:-0}" = 1 ] || export MOCK_OUTBOUND_OPAQUE=1
export DMESH_BUSY_POLL=${DMESH_BUSY_POLL:-1}
export LINKERD2_PROXY_DOCA_DEV_PCI_ADDR=${DPU_PCI:-03:00.0}
export LINKERD2_PROXY_DOCA_REP_PCI_ADDR=${REP_PCI:-94:00.0}
export LINKERD2_PROXY_DOCA_SERVER_NAME=${DPUMESH_SERVER:-DPUMeshBench0}
run=$dir/run # logs and process ids
mkdir -p "$run"
