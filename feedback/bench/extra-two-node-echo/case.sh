# 64 B echo calls at a fixed rate over one connection (open loop), from a Pod on the peer to a Pod here. One Arm core
# on each DPU. From host to DPU it is DMA, between the DPUs RDMA. Before the first run: common/two-node.sh copy
TWO_NODES=1
source "$(dirname "$0")/../common/cluster.sh"

pod() { # <name> <node> <directory of the build there> <command>
    cat <<YAML
---
apiVersion: v1
kind: Service
metadata: {name: $1, namespace: $NS}
spec: {selector: {app: $1}, ports: [{name: grpc, port: 9000, targetPort: 9000}]}
---
apiVersion: v1
kind: Pod
metadata: {name: $1, namespace: $NS, labels: {app: $1, linkerd.io/control-plane-ns: linkerd}, annotations: {config.linkerd.io/skip-inbound-ports: "9000"}}
spec:
  nodeSelector: {kubernetes.io/hostname: $2}
  terminationGracePeriodSeconds: 3
  automountServiceAccountToken: false
  volumes: [{name: host, hostPath: {path: /}}]
  containers:
  - name: main
    image: docker.io/library/redis:alpine
    securityContext: {privileged: true}
    volumeMounts: [{name: host, mountPath: /host}]
    resources: {limits: {dpumesh.io/channel: "1"}}
    env:
    - {name: LD_LIBRARY_PATH, value: $3/build/lib}
    - {name: DPUMESH_ENABLE, value: "1"}
    - {name: DPUMESH_PCI_ADDR, value: "$HOST_PCI"}
    - {name: DPUMESH_WORKLOAD, value: default.$NS.serviceaccount.identity.linkerd.cluster.local}
    - {name: DPUMESH_PORT, value: "9000"}
    - {name: DPUMESH_SERVICE_NAME, value: $1}
    command: [sh, -c, "exec $4"]
YAML
}
in_pod() { # <name> <directory of the build there> <arguments of rpc-size>
    echo "sh /host$2/feedback/bench/common/in-pod.sh /run/dpumesh-bench-$NS-pods/$1.sock $(id -u):$(id -g) $2/build/bin/rpc-size $3"
}

measure_rates() { # [KEY=VALUE...]: settings of both proxies
    local rate address peer_directory
    peer_directory=$(ssh "$PEER" pwd)/$PEER_DIR
    open_namespace
    on_dpu=1
    NS=$NS LINKERD_POD=server "$BENCH/common/two-node.sh" up 1 "$@"
    {
        pod server "$NODE" "$ROOT" "$(in_pod server "$ROOT" "-role server -port 9000")"
        pod client "$PEER_NODE" "$peer_directory" "sleep infinity"
    } >"$logs/pods.yaml"
    kubectl apply -f "$logs/pods.yaml" >/dev/null
    kubectl wait -n "$NS" --for=condition=Ready pod --all --timeout=120s >/dev/null
    sleep 5 # the signed topology with these Pods reaches both DPUs
    address=$(kubectl get pod -n "$NS" server -o jsonpath='{.status.podIP}')
    for rate in ${RATES:-500 4000 8000 12000 16000 20000}; do
        # shellcheck disable=SC2046
        kubectl exec -n "$NS" client -- $(in_pod client "$peer_directory" "-role client -target $address:9000 -phases rate -rate $rate \
            -sizes 64 -conns 1 -warm 5s -dur ${SECONDS_MEASURED:-10}s") >"$logs/$rate.out" 2>"$logs/$rate.log" ||
            { echo "$rate/s failed: $(tail -3 "$logs/$rate.log")" >&2; exit 1; }
        sed -n 's/^RESULT_JSON //p' "$logs/$rate.out" >"$logs/$rate.json"
        python3 "$BENCH/common/report.py" "$logs/$rate.json" | tee -a "$logs/result.txt"
    done
}
