#!/bin/bash
# What the benchmarks need and this rig does not have. Changes nothing. On the host.
# A line per thing that is missing: which benchmarks need it, and how to get it.
source "$(dirname "$0")/rig.sh"
missing=0
need() { # <benchmarks> <what, and how to get it> <command that succeeds if it is there>
    ! eval "$3" >/dev/null 2>&1 || return 0
    missing=$((missing + 1))
    printf '%-26s %s\n' "$1" "$2"
}
at_least() { [ "$(printf '%s\n' "$1" "$2" | sort -V | head -1)" = "$1" ]; } # <wanted> <version>
quiet() { ssh -o BatchMode=yes -o ConnectTimeout=5 "$@" </dev/null; }
apps="fig03 fig04cd fig09-11" tcp="fig04 fig08 fig15 extra-message-size"

need all "Go 1.26 or newer in PATH" 'at_least 1.26 "$(go env GOVERSION | sed s/^go//)"'
need all "meson, ninja, rsync, python3 in PATH" 'command -v meson && command -v ninja && command -v rsync && command -v python3'
need all "DOCA on the host (pkg-config doca-comch)" 'pkg-config --exists doca-comch doca-common'
need all "the password of sudo in $RIG_PW, mode 600" '[ -s "$RIG_PW" ] && [ "$(stat -c %a "$RIG_PW")" = 600 ]'
need all "ssh to the DPU, $DPU, without a password" 'quiet "$DPU" true'
need all "on the DPU: Rust (rustup), meson, ninja" 'quiet "$DPU" "PATH=\$HOME/.cargo/bin:\$PATH; command -v cargo && command -v meson && command -v ninja"'
need all "host library and programs: build/build-host.sh" '[ -e "$ROOT/build/lib/libdpumesh.so.6" ] && [ -x "$ROOT/build/bin/rpc-size" ]'
need all "the proxy on the DPU: build/build-dpu.sh" 'quiet "$DPU" "test -x $DPU_DIR/linkerd2-proxy/target/release/linkerd2-proxy"'
need all "nobody else's proxy on the DPU" '! quiet "$DPU" "pgrep -x linkerd2-proxy"'
need "all, for the numbers" "the host's CPU settings: common/host.sh fix" '[ -z "$("$BENCH/common/host.sh" check)" ]'
need "tab1" "Rust 1.90 or newer in PATH, docker" 'at_least 1.90 "$(rustc --version | cut -d" " -f2)" && docker info'
need "$tcp" "32 SFs on PF1, idle: sudo deploy/scripts/create-sfs.sh -p 1 -s 32 -o 100 -R, on the DPU" '[ "$(ls -d /sys/class/net/enpbs0f1s* | wc -l)" -ge 32 ]'
need "fig04 fig15" "unmodified Linkerd: build/build-dpu.sh linkerd" 'quiet "$DPU" "cd $DPU_DIR && test -x $LINKERD_BIN"'
need fig08 "Envoy: fig08-load-metric/get-envoy.sh" 'quiet "$DPU" "test -x $DPU_DIR/envoy/envoy"'
need tab3 "the probe: tab3-dpa-cost/build.sh" '[ -x "$ROOT/build/tab3/rp_host" ]'
# TREE and DPU_DIR of the benchmarks that measure another branch
for branch in "fig12a DPUMesh-rtt dpumesh-tcp" "fig12b,appa3 DPUMesh-armdma dpumesh-armdma" "extra-wake-batch DPUMesh-wake dpumesh-wake" \
    "extra-desc-event DPUMesh-descev dpumesh-descev"; do
    read -r bench tree directory <<<"$branch"
    need "$bench" "another branch in ~/$tree and on the DPU in $directory: build/README.md" \
        '[ -e "$HOME/$tree/build/lib/libdpumesh.so.6" ] && quiet "$DPU" "test -d $directory/build-info"'
done

need "$apps" "kubectl with the cluster's rights to make namespaces" 'kubectl auth can-i create namespaces'
need "$apps" "this host as the node $NODE of the cluster" 'kubectl get node "$NODE"'
need "$apps" "the namespace $NS has to be free" '! kubectl get namespace "$NS"'
need "$apps two-node" "Linkerd in the cluster (the paper: edge-26.8.4)" 'kubectl get service -n linkerd linkerd-dst'
need "$apps" "Istio with ambient, and the Gateway API, in the cluster (1.31.1)" 'kubectl get crd gateways.gateway.networking.k8s.io && kubectl get -n istio-system deployment/istiod daemonset/ztunnel daemonset/istio-cni-node'
need "$apps" "Cilium with cilium-envoy in the cluster (1.20.4)" 'kubectl get -n kube-system daemonset/cilium-envoy'
need "$apps" "the commands ~/.linkerd2/bin/linkerd and ~/.local/bin/helm" '[ -x ~/.linkerd2/bin/linkerd ] && [ -x ~/.local/bin/helm ]'
need "$apps" "python3-yaml" 'python3 -c "import yaml"'
need "$apps" "Node.js 22 or newer in PATH" 'at_least 22 "$("$OB_NODE/node" --version | tr -d v)"'
need "$apps" "to build Online Boutique: g++, cmake, docker, Python with its headers (python3-dev) in PATH" \
    '[ -d "$OB_ROOT/dpumesh/.build/bin/cartservice" ] || { command -v g++ && command -v cmake && docker info && [ -e "$(python3 -c "import sysconfig; print(sysconfig.get_path(\"include\"))")/Python.h" ]; }'
need "$apps" "Online Boutique in $OB_ROOT, built by its dpumesh/setup.sh" '[ -d "$OB_ROOT/dpumesh/.build/bin/cartservice" ]'
need "$apps" "Hotel Reservation in $HR_ROOT" '[ -d "$HR_ROOT/hotelReservation" ]'
need "$apps" "the services with the adapter: build/build-apps.sh" '[ -x "$ROOT/build/apps/ob/frontend" ] && [ -d "$ROOT/build/apps/hr" ]'
need "$apps" "k6 and wrk2 on $LOAD_HOST: build/build-load.sh" 'quiet "$LOAD_HOST" "test -x $LOAD_DIR/k6/k6 && test -x $LOAD_DIR/wrk2/wrk"'

need two-node "ssh to $PEER, and from there to its DPU, without a password" 'on peer-dpu true </dev/null'
need two-node "$PEER_NODE in the cluster" 'kubectl get node "$PEER_NODE"'
need two-node "an address on $RDMA_SF of both DPUs, in one network" 'quiet "$DPU" "ip -br -4 addr show $RDMA_SF | grep /" && on peer-dpu "ip -br -4 addr show $RDMA_SF | grep /" </dev/null'
need two-node "our files on $PEER: common/two-node.sh copy" 'on peer "test -x $PEER_DIR/build/bin/rpc-size" </dev/null'
need fig11 "Online Boutique in the same place on $PEER, built by its dpumesh/setup.sh" 'on peer "test -d $OB_ROOT/dpumesh/.build/venv" </dev/null'

[ "$missing" = 0 ] && echo "nothing is missing"
