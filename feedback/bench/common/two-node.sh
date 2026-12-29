#!/bin/bash
# DPUMesh on this host and on PEER (rig.sh), their DPUs joined by RDMA with IPsec. On this host.
#
#   two-node.sh copy                      once after a build: to the peer and its DPU what runs there, and for the
#                                         daemon a Python environment on both hosts
#   two-node.sh up <workers> [KEY=VALUE...]   keys, the controller (here), a proxy on each DPU and a daemon on each host,
#                                         for Pods in the namespace NS, which has to exist. KEY=VALUE as for dpu.sh.
#                                         CALL_GRAPH names the file with who calls whom; more than one worker needs it
#   two-node.sh down
#
# It is deploy/scripts/README.md's "More than one node" and "Without SFs": the Pods share PF1, and get their channel as the
# resource dpumesh.io/channel from the daemon.
set -euo pipefail
source "$(dirname "$0")/rig.sh"
kit=$HOME/.config/dpumesh-bench/two-node run=/run/dpumesh-bench-$NS log=logs/two-node/proxy.log
controller_pid=$kit/controller.pid
node_of() { [ "${1#peer}" = "$1" ] && echo "$NODE" || echo "$PEER_NODE"; }
address_of() { kubectl get node "$1" -o jsonpath='{.status.addresses[?(@.type=="InternalIP")].address}'; }
dpu() { # <dpu|peer-dpu> <arguments of dpu.sh>
    as_root "$1" "cd $(on "$1" pwd </dev/null)/$DPU_DIR && env DPU_DEV=$DPU_DEV DPU_REP=$DPU_REP DPU_SF=$DPU_SF RDMA_PCI=$RDMA_PCI RDMA_SF=$RDMA_SF \
        RDMA_SF_REP=$RDMA_SF_REP bash dpu.sh ${*:2}" </dev/null
}
both() { # <function> <machine> <machine>: at the same time
    "$1" "$2" &
    "$1" "$3"
    wait $!
}

copy() {
    # The binaries of DPU_DIR, without their symbols: the peer's DPU may have little room.
    on dpu "cd $DPU_DIR && mkdir -p two-node && strip -o two-node/linkerd2-proxy linkerd2-proxy/target/release/linkerd2-proxy &&
        tar -cf - --transform 's,^two-node/linkerd2-proxy,linkerd2-proxy/target/release/linkerd2-proxy,' two-node/linkerd2-proxy build-info \
            src/transport/build/peer/dpumesh_crypto_owner; rm -r two-node" </dev/null | on peer-dpu "mkdir -p $DPU_DIR && tar -C $DPU_DIR -xf - && du -sh $DPU_DIR"
    on peer "mkdir -p $PEER_DIR/build" </dev/null
    rsync -aR "$ROOT/./"{build/lib,build/apps/ob,build/bin/rpc-size,control,feedback/bench/common} "$ROOT"/./build/grpc/*.so "$PEER:$PEER_DIR/"
    for machine in host peer; do
        on "$machine" "cd $([ "$machine" = host ] && echo "$ROOT" || echo "$PEER_DIR") && { [ -x build/venv/bin/python ] ||
            { python3 -m venv build/venv && build/venv/bin/pip install -q grpcio protobuf; }; }" </dev/null
    done
}

keys() {
    local node name
    rm -rf "$kit"
    KIT=$kit NODE=$NODE CONTROLLER_IP=$(address_of "$NODE") "$ROOT/deploy/scripts/create-keys.sh" >/dev/null
    cd "$kit"
    mkdir "$PEER_NODE" "$NODE"
    mv pki/{node,dpu-server}.{crt,key} "$NODE/"
    for name in node dpu-server; do # the peer's, of the same authority
        openssl req -newkey ec -pkeyopt ec_paramgen_curve:P-256 -nodes -subj "/CN=$name" -keyout "$PEER_NODE/$name.key" 2>/dev/null |
            openssl x509 -req -CA pki/ca.crt -CAkey pki/ca.key -CAcreateserial -days 30 -out "$PEER_NODE/$name.crt" -extfile <(
                [ $name = node ] && echo "subjectAltName=URI:spiffe://dpumesh.io/node/$PEER_NODE" || echo "subjectAltName=DNS:dpu.$PEER_NODE.dpumesh"
                echo extendedKeyUsage=serverAuth,clientAuth) 2>/dev/null
    done
    : >nodes
    for node in "$NODE" "$PEER_NODE"; do
        python3 - "$node" <<'PY'
import os, sys
from cryptography.hazmat.primitives.asymmetric.ed25519 import Ed25519PrivateKey
key = Ed25519PrivateKey.generate()
os.umask(0o077)
open(f"{sys.argv[1]}/node-static.key", "wb").write(key.private_bytes_raw())
open(f"{sys.argv[1]}/node-static.pub", "w").write(key.public_key().public_bytes_raw().hex() + "\n")
PY
        kubeconfig "$node"
    done
}
kubeconfig() { # <node>: a client certificate for its daemon, which reads Pods and Services
    local name=$NS-dpumeshd-$1
    openssl ecparam -name prime256v1 -genkey -noout -out "$1/kube.key"
    kubectl delete csr "$name" --ignore-not-found >/dev/null
    kubectl create -f - >/dev/null <<CSR
apiVersion: certificates.k8s.io/v1
kind: CertificateSigningRequest
metadata: {name: $name}
spec: {request: $(openssl req -new -key "$1/kube.key" -subj "/CN=$name" | base64 -w0), signerName: kubernetes.io/kube-apiserver-client, expirationSeconds: 14400, usages: [client auth]}
CSR
    kubectl certificate approve "$name" >/dev/null
    for _ in $(seq 20); do
        kubectl get csr "$name" -o jsonpath='{.status.certificate}' | base64 -d >"$1/kube.crt"
        [ ! -s "$1/kube.crt" ] || return 0
        sleep 0.5
    done
    echo "no certificate for $name" >&2
    exit 1
}
rights() { # of the controller and the daemons
    kubectl -n "$NS" create serviceaccount dpumesh-controller >/dev/null
    kubectl apply -f - >/dev/null <<ROLE
apiVersion: rbac.authorization.k8s.io/v1
kind: ClusterRole
metadata: {name: $NS-dpumesh}
rules:
- {apiGroups: [""], resources: [pods, services], verbs: [get, list, watch]}
- {apiGroups: [discovery.k8s.io], resources: [endpointslices], verbs: [get, list, watch]}
- {apiGroups: [resource.k8s.io], resources: [resourceclaims], verbs: [get, list, watch]}
---
apiVersion: rbac.authorization.k8s.io/v1
kind: ClusterRoleBinding
metadata: {name: $NS-dpumesh}
roleRef: {apiGroup: rbac.authorization.k8s.io, kind: ClusterRole, name: $NS-dpumesh}
subjects:
- {kind: ServiceAccount, name: dpumesh-controller, namespace: $NS}
- {kind: User, name: $NS-dpumeshd-$NODE, apiGroup: rbac.authorization.k8s.io}
- {kind: User, name: $NS-dpumeshd-$PEER_NODE, apiGroup: rbac.authorization.k8s.io}
ROLE
}

start_controller() { # <workers>
    cd "$kit"
    kubectl config view --raw --minify -o jsonpath='{.clusters[0].cluster.certificate-authority-data}' | base64 -d >kube-ca.crt
    (umask 077; kubectl -n "$NS" create token dpumesh-controller --duration=12h >controller.token)
    echo "$PEER_NODE,$NODE,$1,$(date +%s)" >node-pools # the peer's Pods call this node's
    python3 "$ROOT/control/controller/dpumesh_controller.py" --interval 1 --key-dir controller-keys --feed-key-dir feed-keys \
        --nodes-file nodes --node-pools-file node-pools ${CALL_GRAPH:+--call-graph-file "$CALL_GRAPH"} --output topology.v1 \
        --listen "$(address_of "$NODE")" --listen-port 18443 --tls-cert pki/controller.crt --tls-key pki/controller.key --client-ca pki/ca.crt \
        --api-server "$api" --api-token-file controller.token --api-ca-file kube-ca.crt >controller.log 2>&1 </dev/null &
    echo $! >"$controller_pid"
    sleep 2
    kill -0 "$(cat "$controller_pid")" 2>/dev/null || { tail -5 controller.log >&2; exit 1; }
}
start_dpu() { # <dpu|peer-dpu>
    local node
    node=$(node_of "$1")
    tar -C "$kit" -cf - --transform "s,^$node/\(node-static\),\1,;s,^$node/,pki/," "$node/"{node-static.key,node-static.pub,node.crt,node.key,dpu-server.crt,dpu-server.key} \
        pki/ca.crt controller-pub | on "$1" "umask 077; rm -rf $DPU_DIR/two-node; mkdir -p $DPU_DIR/two-node; tar -C $DPU_DIR/two-node -xmf -"
    dpu "$1" node "$log" NODE_NAME="$node" CPUS=1-"$workers" DMESH_NUM_WORKERS="$workers" ${settings[*]}
}
start_daemon() { # <host|peer>
    local node directory
    node=$(node_of "$1")
    directory=$([ "$1" = host ] && echo "$ROOT" || echo "$(on peer pwd </dev/null)/$PEER_DIR")
    tar -C "$kit" -cf - --transform "s,^$node/,," "$node/"{node,kube}.{crt,key} pki/ca.crt kube-ca.crt |
        as_root "$1" "umask 077; rm -rf $run; mkdir -p $run/kit; tar -C $run/kit --no-same-owner -xmf -"
    as_root "$1" "chmod 755 $run; cd $directory; k=$run/kit; PYTHONDONTWRITEBYTECODE=1 setsid nohup build/venv/bin/python -m control.host.dpumeshd --node-name $node \
        --slots 32 --runtime-dir $run --slot-dir $run/slots --pci-addr $HOST_PCI --cluster-id bench --controller-url https://$(address_of "$NODE"):18443 \
        --controller-ca \$k/pki/ca.crt --controller-cert \$k/node.crt --controller-key \$k/node.key --dpu-feed-host $DPU --dpu-feed-port 4798 \
        --node-rdma-addr $(awk -v n="$node" '$1 == n { print $2 }' "$kit/nodes") --scope-listen-port 0 --local-control-port 4796 --local-server-name dpu.$node.dpumesh \
        --local-ca \$k/pki/ca.crt --kube-api $api --kube-ca \$k/kube-ca.crt --kube-cert \$k/kube.crt --kube-key \$k/kube.key \
        >$run/daemon.log 2>&1 </dev/null & echo \$! >$run/pid; sleep 3; kill -0 \$(cat $run/pid) || { tail -5 $run/daemon.log >&2; exit 1; }" </dev/null
}
rdma_address() { # <dpu|peer-dpu>
    on "$1" "ip -br -4 addr show $RDMA_SF" </dev/null | awk '{ sub("/.*", "", $3); print $3 }'
}
wait_channels() { # until both nodes have some to give
    local node count
    for node in "$NODE" "$PEER_NODE"; do
        for _ in $(seq 60); do
            count=$(kubectl get node "$node" -o 'jsonpath={.status.allocatable.dpumesh\.io/channel}')
            [ "${count:-0}" = 0 ] || continue 2
            sleep 1
        done
        echo "$node has no channel to allocate" >&2
        exit 1
    done
}

up() {
    workers=$1 settings=("${@:2}") api=$(kubectl config view --minify -o jsonpath='{.clusters[0].cluster.server}')
    keys
    rights
    for machine in dpu peer-dpu; do
        echo "$(node_of $machine) $(rdma_address $machine):47900 $(cat "$kit/$(node_of $machine)/node-static.pub")"
    done >"$kit/nodes"
    start_controller "$workers"
    for machine in dpu peer-dpu; do "$BENCH/common/linkerd-cp.sh" up "$NS" "${LINKERD_POD:-dpumesh}" "$machine"; done
    rsync -aR "$ROOT/./feedback/bench/common" "$PEER:$PEER_DIR/"
    for machine in dpu peer-dpu; do
        tar -C "$ROOT" -cf - --transform 's,^feedback/bench/common/,,' feedback/bench/common/dpu.sh deploy/scripts/run-proxy.sh control/dpu |
            on $machine "tar -C $DPU_DIR -xmf -"
    done
    both start_dpu dpu peer-dpu
    both start_daemon host peer
    for machine in dpu peer-dpu; do dpu $machine ready; done
    wait_channels
    echo "two nodes: $NODE and $PEER_NODE, $workers workers on each DPU"
}

save() { # <directory>: the logs of the four machines
    mkdir -p "$1"
    cp "$kit/controller.log" "$1/" 2>/dev/null || true
    for machine in dpu peer-dpu; do on $machine "tar -C $DPU_DIR/logs/two-node -cf - ." </dev/null | (mkdir -p "$1/$machine" && tar -C "$1/$machine" -xf -) || true; done
    for machine in host peer; do as_root $machine "cat $run/daemon.log" </dev/null >"$1/daemon-$machine.log" 2>/dev/null || true; done
}
stop_daemon() {
    as_root "$1" "[ ! -s $run/pid ] || { kill \$(cat $run/pid); for _ in \$(seq 40); do kill -0 \$(cat $run/pid) 2>/dev/null || break; sleep 0.25; done; }; rm -rf $run $run-pods" </dev/null || true
}
stop_dpu() {
    dpu "$1" stop || true
    on "$1" "rm -rf $DPU_DIR/two-node" </dev/null
}
down() {
    both stop_dpu dpu peer-dpu
    both stop_daemon host peer
    "$BENCH/common/linkerd-cp.sh" down
    [ ! -s "$controller_pid" ] || kill "$(cat "$controller_pid")" 2>/dev/null || true
    kubectl delete csr "$NS-dpumeshd-$NODE" "$NS-dpumeshd-$PEER_NODE" --ignore-not-found >/dev/null
    kubectl delete clusterrolebinding,clusterrole "$NS-dpumesh" --ignore-not-found >/dev/null
    rm -rf "$kit"
}

case ${1:-} in
copy) copy ;;
up) up "${@:2}" ;;
save) save "$2" ;;
down) down ;;
*) echo "usage: $0 copy | up <workers> [KEY=VALUE...] | save <directory> | down" >&2; exit 2 ;;
esac
