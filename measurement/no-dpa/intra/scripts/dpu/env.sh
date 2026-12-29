# DPU linkerd2-proxy for Online Boutique over DPUMesh on jet2's DPU (mesh-bench/dpumesh, overhead run).
# ob-bench-cp: ob-bench's env.sh with CP=l5d (the cluster's Linkerd control plane instead of the mocks).
# jet2's DPU is shared: PF0 (03:00.0) carries the k8s rig's dpumesh-runtime pod, so this proxy
# uses PF1 (DPU 03:00.1, host 0b:00.1).
# Lives in <DPUMesh checkout on the DPU>/ob-bench; the proxy is that
# checkout's linkerd2-proxy, already built (bench/grpc/dpu/build.sh).
# ob-bench-cpns (2026-11-23, user: every strawman configuration in the same network namespace and control plane path):
# ob-bench-cp with the proxy built from linkerd2-proxy-ns (= linkerd2-proxy, 2291fa80, + DMESH_NETNS: the proxy enters a
# network namespace once DOCA is open), its identity in ../ob-bench-cp/identity (cp-setup.sh writes it there), and the
# control plane's addresses settable (CP_ID_ADDR, CP_DST_ADDR, CP_POL_ADDR: in the TCP strawman's namespace the proxy
# reaches them as the TCP configurations' proxies do, over PF1's SF). start.sh DPU_NETNS=<name> sets the namespace up.
# nodpa-20261206: the same file in ~/DPUMesh-nodpa/ob-bench-cpns, whose ../linkerd2-proxy is the measured tree
# (test/arm-dma-pr: main + feature/sf-and-policy-order + DMESH_ARM_DMA / DMESH_HOST_FWD + DMESH_NETNS).
# nodpamain-20261207: the same, the tree test/nodpa-main (test/arm-dma-pr + main 069f16b).
B=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
P=$(cd "$B/../linkerd2-proxy" && pwd)
export LINKERD2_PROXY_ROOT=$P
export LINKERD2_PROXY_LOG=${LINKERD2_PROXY_LOG:-warn}
source "$P/scripts/dev-proxy-env.sh" >/dev/null
# Loopback ports 27xxx: the k8s rig's runtime on this DPU now holds the 17xxx ones.
export MOCK_IDENTITY_ADDR=127.0.0.1:27088 MOCK_POLICY_ADDR=127.0.0.1:27087 MOCK_DESTINATION_ADDR=127.0.0.1:27089
# Every flow goes to its original destination. L7 (HTTP/2 terminated, as a
# Linkerd sidecar does) unless OB_L7=0.
export MOCK_POLICY_ECHO_TARGET=1
[ "${OB_L7:-1}" = 1 ] || export MOCK_OUTBOUND_OPAQUE=1
export LINKERD2_PROXY_IDENTITY_SVC_ADDR=127.0.0.1:27088 LINKERD2_PROXY_DESTINATION_SVC_ADDR=127.0.0.1:27089 LINKERD2_PROXY_POLICY_SVC_ADDR=127.0.0.1:27087
export LINKERD2_PROXY_POLICY_WORKLOAD=boutique-e2e
# CP=l5d: the cluster's Linkerd control plane instead of the mocks. The proxy gets its certificate from
# linkerd-identity with a ServiceAccount token (identity/: key.p8, csr.der, token, ca.crt, name; written by jet2's
# cp-setup.sh), and its outbound policy, endpoints and each destination's inbound policy from linkerd-destination /
# linkerd-policy. The three services (and the trace collector) are reached through loopback ports that jet2
# forwards over the tmfifo link (ssh -R): this DPU's own fabric address belongs to the k8s rig.
if [ "${CP:-mock}" = l5d ]; then
    ID=$B/../ob-bench-cp/identity
    L5D=linkerd.serviceaccount.identity.linkerd.cluster.local
    NETS=10.0.0.0/8,100.64.0.0/10,172.16.0.0/12,192.168.0.0/16,fd00::/8
    unset MOCK_POLICY_ECHO_TARGET MOCK_OUTBOUND_OPAQUE MOCK_DESTINATION_BACKEND MOCK_POLICY_BACKEND
    export LINKERD2_PROXY_IDENTITY_DIR=$ID LINKERD2_PROXY_IDENTITY_TOKEN_FILE=$ID/token
    export LINKERD2_PROXY_IDENTITY_TRUST_ANCHORS="$(cat "$ID/ca.crt")"
    export LINKERD2_PROXY_IDENTITY_LOCAL_NAME="$(cat "$ID/name")"
    export LINKERD2_PROXY_IDENTITY_SVC_ADDR=${CP_ID_ADDR:-127.0.0.1:28080} LINKERD2_PROXY_IDENTITY_SVC_NAME=linkerd-identity.$L5D
    export LINKERD2_PROXY_DESTINATION_SVC_ADDR=${CP_DST_ADDR:-127.0.0.1:28086} LINKERD2_PROXY_DESTINATION_SVC_NAME=linkerd-destination.$L5D
    export LINKERD2_PROXY_POLICY_SVC_ADDR=${CP_POL_ADDR:-127.0.0.1:28090} LINKERD2_PROXY_POLICY_SVC_NAME=linkerd-destination.$L5D
    # Outbound policy is asked as a boutique pod (the routes' namespace); each destination's inbound policy is
    # asked as that destination pod (DMESH_INBOUND_WORKLOADS: <ClusterIP> <workload> per line, from the runner).
    # The pod must be one the policy controller indexes (label linkerd.io/control-plane-ns; mk_dpucp.py labels the
    # backends): the proxy also watches the policy of its own inbound ports as this workload.
    D_POL='{"ns":"boutique","pod":"cartservice"}' D_CTX='{"ns":"boutique","nodeName":"jet2","pod":"frontend-1"}'
    # CP_POLICY_WORKLOAD / CP_DESTINATION_CONTEXT: another application's namespace and pod (DSB: hotel)
    export LINKERD2_PROXY_POLICY_WORKLOAD=${CP_POLICY_WORKLOAD:-$D_POL}
    export LINKERD2_PROXY_DESTINATION_CONTEXT=${CP_DESTINATION_CONTEXT:-$D_CTX}
    export DMESH_INBOUND_WORKLOADS=$B/run/inbound-workloads.txt
    # as an injected sidecar (linkerd inject, edge-26.8.4)
    export LINKERD2_PROXY_POLICY_CLUSTER_NETWORKS=$NETS LINKERD2_PROXY_DESTINATION_PROFILE_SUFFIXES=svc.cluster.local.
    export LINKERD2_PROXY_CONTROL_STREAM_INITIAL_TIMEOUT=3s LINKERD2_PROXY_CONTROL_STREAM_IDLE_TIMEOUT=5m
    export LINKERD2_PROXY_CONTROL_STREAM_LIFETIME=1h LINKERD2_PROXY_OUTBOUND_CONNECT_TIMEOUT=1000ms
    export LINKERD2_PROXY_OUTBOUND_DISCOVERY_IDLE_TIMEOUT=5s LINKERD2_PROXY_INBOUND_DISCOVERY_IDLE_TIMEOUT=90s
    export LINKERD2_PROXY_OUTBOUND_METRICS_HOSTNAME_LABELS=false
    export LINKERD2_PROXY_OUTBOUND_SERVER_HTTP2_KEEP_ALIVE_INTERVAL=10s LINKERD2_PROXY_OUTBOUND_SERVER_HTTP2_KEEP_ALIVE_TIMEOUT=3s
    # ACCESS_LOG=json: the per-request access log (what config.linkerd.io/access-log sets on a sidecar);
    # TRACE=1: spans for the requests the application sampled, to the cluster's collector
    [ -n "${ACCESS_LOG:-}" ] && export LINKERD2_PROXY_ACCESS_LOG=$ACCESS_LOG
    if [ "${TRACE:-0}" = 1 ]; then
        export LINKERD2_PROXY_TRACE_PROTOCOL=opentelemetry LINKERD2_PROXY_TRACE_SERVICE_NAME=linkerd-proxy
        export LINKERD2_PROXY_TRACE_COLLECTOR_SVC_ADDR=127.0.0.1:24317
        export LINKERD2_PROXY_TRACE_COLLECTOR_SVC_NAME=otel-collector.otel.serviceaccount.identity.linkerd.cluster.local
    fi
fi
export LINKERD2_PROXY_OUTBOUND_LISTEN_ADDR=127.0.0.1:27140 LINKERD2_PROXY_INBOUND_LISTEN_ADDR=127.0.0.1:27143
export LINKERD2_PROXY_ADMIN_LISTEN_ADDR=127.0.0.1:27191 LINKERD2_PROXY_CONTROL_LISTEN_ADDR=127.0.0.1:27190
export LINKERD2_PROXY_INBOUND_DEFAULT_POLICY=all-unauthenticated
export LINKERD2_PROXY_DOCA_DEV_PCI_ADDR=${DPU_PCI:-03:00.1} LINKERD2_PROXY_DOCA_REP_PCI_ADDR=${REP_PCI:-0b:00.1}
export LINKERD2_PROXY_DOCA_SERVER_NAME=DPUMesh0
# W shared-nothing workers (Comch servers DPUMesh0..DPUMesh<W-1>), each a
# pinned current_thread runtime; the main runtime gets one core.
export DMESH_NUM_WORKERS=${W:-10} DMESH_SHARDED=1 LINKERD2_PROXY_CORES=1 DMESH_BUSY_POLL=${DMESH_BUSY_POLL:-1}
# jet2's DPU: the PF0 runtime has 64 DPA threads, all idle (dpa-statistics:
# 0 executions on 2026-10-15), so the pools may use every EU from 0 as on jet1.
export DPUMESH_DPA_EU_BASE=${DPUMESH_DPA_EU_BASE:-0}
# DPA EUs per worker. Every DPUMesh stream holds a thread of its worker's DPA
# pool and runs on that thread's EU; DPA threads are not preempted, so two busy
# streams on one EU starve each other. The device takes DPA threads only below
# EU 190. Pool k belongs to worker k (Comch server DPUMesh<k>; DPUMesh
# feature/grpc-perf 34749be) and keeps its threads inside its range. With
# W=14 (layout14.txt) the ranges are each worker's peak thread count, measured
# with ../eu_check.py, plus 3 spare; for another W the pools are STRIDE apart.
# k8sob/run.sh checks every DPUMesh run for shared EUs.
export DPUMESH_DPA_EU_END=${DPUMESH_DPA_EU_END:-190}
export DPUMESH_DPA_EU_STRIDE=${DPUMESH_DPA_EU_STRIDE:-$(( (DPUMESH_DPA_EU_END - DPUMESH_DPA_EU_BASE) / DMESH_NUM_WORKERS ))}
[ "$DMESH_NUM_WORKERS" = 14 ] && export DPUMESH_DPA_EU_OFFSETS=${DPUMESH_DPA_EU_OFFSETS:-0,12,25,38,51,66,81,98,115,131,148,159,166,171}
export LINKERD2_PROXY_DESTINATION_PROFILE_NETWORKS=${NETS:-127.0.0.0/8,10.99.0.0/16}
unset DMESH_NO_TEARDOWN
R=$B/run
mkdir -p "$R"
