# The stock-Linkerd strawman's DPU proxy (DPUMesh measurement/strawman, step 1): one unmodified linkerd2-proxy (the
# released edge-26.8.4 arm64 binary, cr.l5d.io/linkerd/proxy:edge-26.8.4, the cluster's control-plane version) on
# jet2's DPU, shared by every pod of the node, reached over the host-DPU network as the strawman (../dpu-jet2-strawman):
# jet2 routes the pods' connections to the backend ClusterIPs out of its BlueField PF1 netdev (ens4f1np1, 10.201.0.1)
# to the PF1 SF in this DPU's namespace $NETNS (10.201.0.2, net.sh), which redirects them to the proxy's outbound
# listener, as proxy-init's iptables do in a pod. The environment is what Linkerd's injector gives a sidecar
# (kubectl get pod -n linkerd -l linkerd.io/control-plane-component=identity -o yaml, same version), changed only where
# one proxy on the DPU differs from one in a pod:
# - the outbound listener on 0.0.0.0:4140 (the redirect arrives on the SF's address, not on a pod's loopback);
# - the control plane straight over the PF1 network (jet2 forwards and masquerades): linkerd-identity and linkerd-dst
#   by ClusterIP, the policy API at the destination pod, as ../dpu-jet2-strawman;
# - the identity: the DPU proxy's (cp-setup.sh writes it to ../ob-bench-cp/identity), the pod fields
#   (POLICY_WORKLOAD, DESTINATION_CONTEXT) as the strawman's;
# - the runtime's workers: LINKERD2_PROXY_CORES (CORES, the DPU's 16 by default) instead of the pod's CPU limit;
# - its listeners other than the outbound one on the namespace's loopback, the admin port on the SF (jet2 reads the
#   metrics), the strawman's ports.
# No inbound traffic reaches it: the pods are not meshed (no sidecar), so discovery returns their endpoints without a
# proxy and the outbound side connects to them in plain TCP, as an unmeshed client's sidecar would.
B=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
NETNS=${NETNS:-strawman}
DPU_IP=${DPU_IP:-10.201.0.2}
ID=$B/../ob-bench-cp/identity
L5D=linkerd.serviceaccount.identity.linkerd.cluster.local
NETS=10.0.0.0/8,100.64.0.0/10,172.16.0.0/12,192.168.0.0/16,fd00::/8
: "${CP_ID_ADDR:?linkerd-identity <ClusterIP>:8080}" "${CP_DST_ADDR:?linkerd-dst <ClusterIP>:8086}" "${CP_POL_ADDR:?<destination pod IP>:8090}"
L5D_LOG='warn,linkerd=info,hickory=error,[{headers}]=off,[{request}]=off'    # the injector's value (quoted: it holds braces)
export LINKERD2_PROXY_LOG=${LINKERD2_PROXY_LOG:-$L5D_LOG}
export LINKERD2_PROXY_LOG_FORMAT=plain
export LINKERD2_PROXY_CORES=${CORES:-16} LINKERD2_PROXY_CORES_MIN=${CORES:-16}
export LINKERD2_PROXY_SHUTDOWN_ENDPOINT_ENABLED=false
export LINKERD2_PROXY_IDENTITY_DIR=$ID LINKERD2_PROXY_IDENTITY_TOKEN_FILE=$ID/token
export LINKERD2_PROXY_IDENTITY_TRUST_ANCHORS="$(cat "$ID/ca.crt")"
export LINKERD2_PROXY_IDENTITY_LOCAL_NAME="$(cat "$ID/name")"
export LINKERD2_PROXY_IDENTITY_SVC_ADDR=$CP_ID_ADDR LINKERD2_PROXY_IDENTITY_SVC_NAME=linkerd-identity.$L5D
export LINKERD2_PROXY_DESTINATION_SVC_ADDR=$CP_DST_ADDR LINKERD2_PROXY_DESTINATION_SVC_NAME=linkerd-destination.$L5D
export LINKERD2_PROXY_POLICY_SVC_ADDR=$CP_POL_ADDR LINKERD2_PROXY_POLICY_SVC_NAME=linkerd-destination.$L5D
D_POL='{"ns":"boutique","pod":"cartservice"}' D_CTX='{"ns":"boutique","nodeName":"jet2","pod":"frontend-1"}'
export LINKERD2_PROXY_POLICY_WORKLOAD=${CP_POLICY_WORKLOAD:-$D_POL}
export LINKERD2_PROXY_DESTINATION_CONTEXT=${CP_DESTINATION_CONTEXT:-$D_CTX}
export LINKERD2_PROXY_DESTINATION_PROFILE_NETWORKS=$NETS LINKERD2_PROXY_POLICY_CLUSTER_NETWORKS=$NETS
export LINKERD2_PROXY_DESTINATION_PROFILE_SUFFIXES=svc.cluster.local.
export LINKERD2_PROXY_INBOUND_DEFAULT_POLICY=all-unauthenticated
export LINKERD2_PROXY_CONTROL_STREAM_INITIAL_TIMEOUT=3s LINKERD2_PROXY_CONTROL_STREAM_IDLE_TIMEOUT=5m
export LINKERD2_PROXY_CONTROL_STREAM_LIFETIME=1h
export LINKERD2_PROXY_INBOUND_CONNECT_TIMEOUT=100ms LINKERD2_PROXY_OUTBOUND_CONNECT_TIMEOUT=1000ms
export LINKERD2_PROXY_OUTBOUND_DISCOVERY_IDLE_TIMEOUT=5s LINKERD2_PROXY_INBOUND_DISCOVERY_IDLE_TIMEOUT=90s
export LINKERD2_PROXY_INBOUND_ACCEPT_KEEPALIVE=10000ms LINKERD2_PROXY_OUTBOUND_CONNECT_KEEPALIVE=10000ms
export LINKERD2_PROXY_INBOUND_ACCEPT_USER_TIMEOUT=30s LINKERD2_PROXY_OUTBOUND_CONNECT_USER_TIMEOUT=30s
export LINKERD2_PROXY_OUTBOUND_METRICS_HOSTNAME_LABELS=false
export LINKERD2_PROXY_INBOUND_SERVER_HTTP2_KEEP_ALIVE_INTERVAL=10s LINKERD2_PROXY_INBOUND_SERVER_HTTP2_KEEP_ALIVE_TIMEOUT=3s
export LINKERD2_PROXY_OUTBOUND_SERVER_HTTP2_KEEP_ALIVE_INTERVAL=10s LINKERD2_PROXY_OUTBOUND_SERVER_HTTP2_KEEP_ALIVE_TIMEOUT=3s
export LINKERD2_PROXY_INBOUND_PORTS_DISABLE_PROTOCOL_DETECTION=25,587,3306,4444,5432,6379,9300,11211
export LINKERD2_PROXY_OUTBOUND_LISTEN_ADDR=0.0.0.0:${TCP_PORT:-4140} LINKERD2_PROXY_OUTBOUND_LISTEN_ADDRS=0.0.0.0:${TCP_PORT:-4140}
export LINKERD2_PROXY_INBOUND_LISTEN_ADDR=127.0.0.1:27143 LINKERD2_PROXY_INBOUND_IPS=$DPU_IP
export LINKERD2_PROXY_ADMIN_LISTEN_ADDR=$DPU_IP:27191 LINKERD2_PROXY_CONTROL_LISTEN_ADDR=127.0.0.1:27190
[ -n "${ACCESS_LOG:-}" ] && export LINKERD2_PROXY_ACCESS_LOG=$ACCESS_LOG
R=$B/run
mkdir -p "$R"
