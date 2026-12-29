# The strawman's DPU proxy (DPUMesh measurement/strawman, step 2): DPUMesh's node proxy (bench/all + the TCP entrance,
# DMESH_TCP_LISTEN) on jet2's DPU, reached over the host-DPU network instead of DMA. jet2 routes the boutique pods'
# connections out of its BlueField PF1 netdev (ens4f1np1, 10.201.0.1) to the PF1 SF in this DPU's namespace
# $NETNS (10.201.0.2, net.sh), which redirects them to the TCP entrance. The proxy runs in that namespace and opens
# no DOCA device. Everything else is ../ob-bench-cp/env.sh:
# - CP=l5d (default): the cluster's Linkerd control plane, here straight over the PF1 network (jet2 forwards and
#   masquerades), the same identity (cp-setup.sh writes it to ob-bench-cp/identity), the same proxy settings;
# - CP=mock: the mock control plane on the namespace's loopback (start.sh mocks), every flow to its original
#   destination, as ob-bench-cp's mock mode (run_rpcsize.py's one-call runs).
# Lives in <DPUMesh checkout on the DPU>/ob-bench-strawman, next to ob-bench-cp.
B=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
P=$(cd "$B/../linkerd2-proxy" && pwd)
export LINKERD2_PROXY_ROOT=$P
export LINKERD2_PROXY_LOG=${LINKERD2_PROXY_LOG:-warn}
source "$P/scripts/dev-proxy-env.sh" >/dev/null
NETNS=${NETNS:-strawman}
DPU_IP=${DPU_IP:-10.201.0.2}
ID=$B/../ob-bench-cp/identity
L5D=linkerd.serviceaccount.identity.linkerd.cluster.local
NETS=10.0.0.0/8,100.64.0.0/10,172.16.0.0/12,192.168.0.0/16,fd00::/8
export MOCK_IDENTITY_ADDR=127.0.0.1:27088 MOCK_POLICY_ADDR=127.0.0.1:27087 MOCK_DESTINATION_ADDR=127.0.0.1:27089
if [ "${CP:-l5d}" = mock ]; then
    export MOCK_POLICY_ECHO_TARGET=1
    [ "${OB_L7:-1}" = 1 ] || export MOCK_OUTBOUND_OPAQUE=1
    export LINKERD2_PROXY_IDENTITY_SVC_ADDR=127.0.0.1:27088 LINKERD2_PROXY_DESTINATION_SVC_ADDR=127.0.0.1:27089 LINKERD2_PROXY_POLICY_SVC_ADDR=127.0.0.1:27087
    export LINKERD2_PROXY_POLICY_WORKLOAD=boutique-e2e
else
# the control plane's addresses as jet2 reaches them (the runner reads them from the cluster): linkerd-identity and
# linkerd-dst ClusterIPs, the destination pod (policy, port 8090), the trace collector's ClusterIP (TRACE=1 only)
: "${CP_ID_ADDR:?linkerd-identity <ClusterIP>:8080}" "${CP_DST_ADDR:?linkerd-dst <ClusterIP>:8086}" "${CP_POL_ADDR:?<destination pod IP>:8090}"
unset MOCK_POLICY_ECHO_TARGET MOCK_OUTBOUND_OPAQUE MOCK_DESTINATION_BACKEND MOCK_POLICY_BACKEND
export LINKERD2_PROXY_IDENTITY_DIR=$ID LINKERD2_PROXY_IDENTITY_TOKEN_FILE=$ID/token
export LINKERD2_PROXY_IDENTITY_TRUST_ANCHORS="$(cat "$ID/ca.crt")"
export LINKERD2_PROXY_IDENTITY_LOCAL_NAME="$(cat "$ID/name")"
export LINKERD2_PROXY_IDENTITY_SVC_ADDR=$CP_ID_ADDR LINKERD2_PROXY_IDENTITY_SVC_NAME=linkerd-identity.$L5D
export LINKERD2_PROXY_DESTINATION_SVC_ADDR=$CP_DST_ADDR LINKERD2_PROXY_DESTINATION_SVC_NAME=linkerd-destination.$L5D
export LINKERD2_PROXY_POLICY_SVC_ADDR=$CP_POL_ADDR LINKERD2_PROXY_POLICY_SVC_NAME=linkerd-destination.$L5D
# as ob-bench-cp: outbound policy asked as a boutique pod, each destination's inbound policy as that destination pod
D_POL='{"ns":"boutique","pod":"cartservice"}' D_CTX='{"ns":"boutique","nodeName":"jet2","pod":"frontend-1"}'
# CP_POLICY_WORKLOAD / CP_DESTINATION_CONTEXT: another application's namespace and pod (DSB: hotel)
export LINKERD2_PROXY_POLICY_WORKLOAD=${CP_POLICY_WORKLOAD:-$D_POL}
export LINKERD2_PROXY_DESTINATION_CONTEXT=${CP_DESTINATION_CONTEXT:-$D_CTX}
export DMESH_INBOUND_WORKLOADS=$B/run/inbound-workloads.txt
export LINKERD2_PROXY_POLICY_CLUSTER_NETWORKS=$NETS LINKERD2_PROXY_DESTINATION_PROFILE_SUFFIXES=svc.cluster.local.
export LINKERD2_PROXY_CONTROL_STREAM_INITIAL_TIMEOUT=3s LINKERD2_PROXY_CONTROL_STREAM_IDLE_TIMEOUT=5m
export LINKERD2_PROXY_CONTROL_STREAM_LIFETIME=1h LINKERD2_PROXY_OUTBOUND_CONNECT_TIMEOUT=1000ms
export LINKERD2_PROXY_OUTBOUND_DISCOVERY_IDLE_TIMEOUT=5s LINKERD2_PROXY_INBOUND_DISCOVERY_IDLE_TIMEOUT=90s
export LINKERD2_PROXY_OUTBOUND_METRICS_HOSTNAME_LABELS=false
export LINKERD2_PROXY_OUTBOUND_SERVER_HTTP2_KEEP_ALIVE_INTERVAL=10s LINKERD2_PROXY_OUTBOUND_SERVER_HTTP2_KEEP_ALIVE_TIMEOUT=3s
[ -n "${ACCESS_LOG:-}" ] && export LINKERD2_PROXY_ACCESS_LOG=$ACCESS_LOG
if [ "${TRACE:-0}" = 1 ]; then
    : "${CP_OTEL_ADDR:?otel-collector <ClusterIP>:4317}"
    export LINKERD2_PROXY_TRACE_PROTOCOL=opentelemetry LINKERD2_PROXY_TRACE_SERVICE_NAME=linkerd-proxy
    export LINKERD2_PROXY_TRACE_COLLECTOR_SVC_ADDR=$CP_OTEL_ADDR
    export LINKERD2_PROXY_TRACE_COLLECTOR_SVC_NAME=otel-collector.otel.serviceaccount.identity.linkerd.cluster.local
fi
fi
# the proxy's own listeners stay on the namespace's loopback; the admin port is on the SF so jet2 reads the metrics
export LINKERD2_PROXY_OUTBOUND_LISTEN_ADDR=127.0.0.1:27140 LINKERD2_PROXY_INBOUND_LISTEN_ADDR=127.0.0.1:27143
export LINKERD2_PROXY_ADMIN_LISTEN_ADDR=$DPU_IP:27191 LINKERD2_PROXY_CONTROL_LISTEN_ADDR=127.0.0.1:27190
export LINKERD2_PROXY_INBOUND_DEFAULT_POLICY=all-unauthenticated
export LINKERD2_PROXY_DESTINATION_PROFILE_NETWORKS=$NETS
# The TCP entrance and its W pinned workers (as DMESH_NUM_WORKERS shards of a DMA run); every connection presents
# the identity the boutique pods' DMA flows carry (mk_dpucp.py IDENTITY); the main runtime gets one core.
export DMESH_TCP_LISTEN=0.0.0.0:${TCP_PORT:-4140}
export DMESH_TCP_WORKLOAD=${DMESH_TCP_WORKLOAD:-default.boutique.serviceaccount.identity.linkerd.cluster.local}
export DMESH_NUM_WORKERS=${W:-15} LINKERD2_PROXY_CORES=1
unset DMESH_NO_TEARDOWN
R=$B/run
mkdir -p "$R"
