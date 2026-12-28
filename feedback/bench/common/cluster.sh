# The two applications as Pods of the shared cluster, in a namespace of our own, and their load
# from another node. To be sourced, by Bash. The namespace goes with the script.
#
# apps.py renders the manifests and mesh policies of the paper's runs. The meshes must be installed
# already: nothing here installs or configures one.
#
#   TWO_NODES=1    Online Boutique split over this node and PEER_NODE (rig.sh)
source "$(dirname "${BASH_SOURCE[0]}")/rig.sh"
set -euo pipefail
two_nodes=${TWO_NODES:-}
PROXY_SETTINGS=() # more KEY=VALUE for DPUMesh's proxy
bench=$(basename "$(cd "$(dirname "$0")" && pwd)")
case=$(basename "$0" .sh) case=${case#run-}
logs=$OUT/$bench/$case
require_free dpu ${two_nodes:+peer-dpu}
rm -rf "$logs"
mkdir -p "$logs"

dpu() { # dpu.sh as root on the DPU
    ssh -o BatchMode=yes "$DPU" "cd $DPU_DIR && sudo -S -p '' env DPU_DEV=$DPU_DEV DPU_REP=$DPU_REP DPU_SF=$DPU_SF bash dpu.sh $*" <"$RIG_PW"
}

on_dpu= on_tcp_path=
cleanup() {
    mkdir -p "$logs/pods"
    kubectl get pods -n "$NS" -o wide >"$logs/pods.txt" 2>/dev/null || true
    for pod in $(kubectl get pods -n "$NS" -o name 2>/dev/null); do
        kubectl logs -n "$NS" "$pod" --all-containers --tail=300 >"$logs/pods/${pod#pod/}.log" 2>&1 || true
        kubectl logs -n "$NS" "$pod" --previous --tail=300 >"$logs/pods/${pod#pod/}.died.log" 2>/dev/null || rm -f "$logs/pods/${pod#pod/}.died.log"
    done
    [ -z "$on_tcp_path" ] || "$BENCH/common/tcp-path.sh" down # the SFs leave the Pods first
    kubectl delete namespace "$NS" --ignore-not-found --wait=true --timeout=300s >/dev/null
    [ ! -d "/tmp/dpumesh-bench-$NS" ] || as_root host "rm -r /tmp/dpumesh-bench-$NS" </dev/null # configurations of the Pods (apps.py)
    if [ -n "$on_dpu" ] && [ -n "$two_nodes" ]; then
        "$BENCH/common/two-node.sh" save "$logs/nodes"
        "$BENCH/common/two-node.sh" down
        return
    fi
    [ -n "$on_dpu" ] || return 0
    dpu stop || true
    "$BENCH/common/linkerd-cp.sh" down
    scp -qr "$DPU:$DPU_DIR/logs/$bench/$case" "$logs/dpu" 2>/dev/null || true
}

open_namespace() { # [label=value]; it goes with the script
    ! kubectl get namespace "$NS" >/dev/null 2>&1 || { echo "namespace $NS exists already" >&2; exit 1; }
    trap cleanup EXIT
    trap 'exit 130' INT TERM
    kubectl create namespace "$NS" >/dev/null
    kubectl label namespace "$NS" pod-security.kubernetes.io/enforce=privileged "$@" >/dev/null
}

generate() { # <hr|ob> <mesh> [policy steps...]
    env ROOT="$ROOT" NS="$NS" NODE="$NODE" HOST_PCI="$HOST_PCI" OB_ROOT="$OB_ROOT" OB_NODE="$OB_NODE" HR_ROOT="$HR_ROOT" PEER_DIR="$PEER_DIR" \
        WAYPOINTS="${WAYPOINTS:-1}" PEER_NODE="${two_nodes:+$PEER_NODE}" CHANNEL="${two_nodes:+1}" python3 "$BENCH/common/apps.py" "$@"
}

# deploy <hr|ob> <mesh>: each mesh's L7 path, without further policies, as the paper's figures have it.
# POLICIES adds steps of the generators: istio-authz, l5d-authz, amb-authz or cil-authz for authorization.
deploy() {
    local app=$1 mesh=$2 label= steps=
    case $mesh in
    istio) label=istio-injection=enabled ;;
    ambient) label=istio.io/dataplane-mode=ambient steps=amb-waypoint ;;
    cilium) steps=cil-l7 ;;
    esac
    steps="$steps ${POLICIES:-}"
    open_namespace $label
    [ "$mesh" != dpumesh ] || { deploy_on_dpumesh "$app"; return; }
    if [ -n "${steps// /}" ]; then # before the application, whose connections would otherwise pass them by
        generate "$app" "$mesh" $steps >"$logs/policies.yaml"
        kubectl apply -n "$NS" -f "$logs/policies.yaml" >/dev/null
        [ "$mesh" != ambient ] || await_waypoint
    fi
    generate "$app" "$mesh" >"$logs/app.yaml"
    kubectl apply -n "$NS" -f "$logs/app.yaml" >/dev/null
    await_pods
    sleep "${SETTLE:-20}" # the services find each other and fill their databases
}

await_pods() { # all ready within five minutes; gives up at once when one has died
    local dead
    for _ in $(seq 15); do # asking takes 0.1 s a Pod
        kubectl wait -n "$NS" --for=condition=Ready pod --all --timeout=20s >/dev/null 2>&1 && return
        dead=$(kubectl get pods -n "$NS" --field-selector=status.phase=Failed -o jsonpath='{.items[*].metadata.name}')
        [ -z "$dead" ] || { echo "died: $dead (their output is in $logs/pods)" >&2; exit 1; }
    done
    kubectl get pods -n "$NS" >&2
    exit 1
}

await_waypoint() {
    kubectl wait -n "$NS" --for=condition=Programmed gateway/waypoint --timeout=180s >/dev/null
    kubectl rollout status -n "$NS" deployment/waypoint --timeout=180s >/dev/null
    kubectl label namespace "$NS" istio.io/use-waypoint=waypoint >/dev/null
}

# DPUMesh: the databases first, then the proxy, which asks Linkerd as one of their Pods, then the services.
deploy_on_dpumesh() { # <hr|ob>
    local pod=cartservice
    if [ "$1" = hr ]; then
        TIER=infra generate hr dpumesh >"$logs/infra.yaml"
        kubectl apply -n "$NS" -f "$logs/infra.yaml" >/dev/null
        await_pods
        pod=$(kubectl get pod -n "$NS" -l app=consul-hotelres -o jsonpath='{.items[0].metadata.name}')
    fi
    on_dpu=1
    if [ -n "$two_nodes" ]; then
        generate ob call-graph >"$logs/call-graph"
        NS=$NS CALL_GRAPH=$logs/call-graph LINKERD_POD=$pod "$BENCH/common/two-node.sh" up "${WORKERS:-15}" "${PROXY_SETTINGS[@]}"
    else
        "$BENCH/common/linkerd-cp.sh" up "$NS" "$pod"
        rsync -a "$BENCH/common/dpu.sh" "$DPU:$DPU_DIR/"
        dpu proxy "logs/$bench/$case/proxy.log" ENV=linkerd-cp/env CPUS="${PROXY_CPUS:-1-15}" DMESH_NUM_WORKERS="${WORKERS:-15}" DMESH_BUSY_POLL=0 \
            "${PROXY_SETTINGS[@]}"
    fi
    TIER=app generate "$1" dpumesh >"$logs/app.yaml"
    kubectl apply -n "$NS" -f "$logs/app.yaml" >/dev/null
    await_pods
    sleep "${SETTLE:-20}"
}

# deploy_hr_on_strawman <PROXIES> [KEY=VALUE...]: unmodified Linkerd on the DPU, for the node. Every Pod of a service
# reaches it through an SF of its own (tcp-path.sh pods).
deploy_hr_on_strawman() {
    local proxies=$1 services
    shift
    open_namespace
    TIER=infra generate hr strawman >"$logs/infra.yaml"
    kubectl apply -n "$NS" -f "$logs/infra.yaml" >/dev/null
    await_pods
    TIER=app generate hr strawman >"$logs/app.yaml"
    kubectl apply -n "$NS" -f "$logs/app.yaml" >/dev/null
    services=$(for s in geo profile rate recommendation reservation search user; do
        kubectl get service -n "$NS" "$s-hotelres" -o jsonpath='{.spec.clusterIP}{" "}'; done)
    on_dpu=1 on_tcp_path=1
    "$BENCH/common/linkerd-cp.sh" up "$NS" "$(kubectl get pod -n "$NS" -l app=consul-hotelres -o jsonpath='{.items[0].metadata.name}')"
    rsync -a "$BENCH/common/"{dpu.sh,relay.py} "$DPU:$DPU_DIR/"
    PROXIES=$proxies "$BENCH/common/tcp-path.sh" pods "$NS" hrtier=app $services
    dpu proxy "logs/$bench/$case/proxy.log" ENV=linkerd-cp/env BIN="$LINKERD_BIN" "$@"
    await_pods
    sleep "${SETTLE:-20}"
}

# load <hr|ob> <requests per second>: 15 s to warm up, 30 s measured
load() {
    local app=$1 rate=$2 out=$logs/$2
    host_cores 30 20 >"$out.cores" &
    [ -z "$two_nodes" ] || ssh "$PEER" "$(declare -f host_cores); host_cores 30 20" >"$out.peer-cores" &
    if [ "$app" = hr ]; then
        local front
        front=$(kubectl get service -n "$NS" frontend-hotelres -o jsonpath='{.spec.clusterIP}')
        ssh "$LOAD_HOST" "ulimit -n \$(ulimit -Hn); cd $LOAD_DIR/wrk2 && LUA_PATH='/usr/share/lua/5.1/?.lua;;' LUA_CPATH='/usr/lib/x86_64-linux-gnu/lua/5.1/?.so;;' \
            taskset -c 4-15 ./wrk -D exp -t 12 -c $((rate / 2 > 64 ? rate / 2 : 64)) -d 50s -L -R $rate -s mixed-workload_type_1.lua http://$front:5000" >"$out.txt"
        awk -v offered="$rate" '$1 == "50.000%" { p50 = $2 } $1 == "99.000%" { p99 = $2 } /Requests\/sec/ { rps = $2 } /Non-2xx/ { bad = $NF } /Socket errors/ { print }
            END { printf "offered %d/s: %.0f RPS, p50 %s, p99 %s, %d failed", offered, rps, p50, p99, bad }' "$out.txt"
    else
        ssh "$LOAD_HOST" "ulimit -n \$(ulimit -Hn); cd $LOAD_DIR/k6 && taskset -c 4-15 ./k6 run -q --no-color -e TARGET=$(seq -s, -f 'http://10.99.0.%g' 101 $([ -n "$two_nodes" ] && echo 104 || echo 106)) \
            -e RATE=$rate -e WARM_S=15 -e MEASURE_S=30 -e OUT=- boutique.js" >"$out.txt" 2>&1
        python3 - "$out.txt" "$rate" <<'PY'
import json, sys
text = open(sys.argv[1]).read()
r = json.loads(text[text.index("\n{\n" if not text.startswith("{") else "{"):])
print(f"offered {sys.argv[2]}/s: {r['reqs']['count'] / r['measure_s']:.0f} RPS, p50 {r['dur']['p(50)']:.2f}ms, p99 {r['dur']['p(99)']:.2f}ms, "
      f"{r['failed']['passes']} failed, {(r['dropped'] or {}).get('count', 0)} not sent", end="")
PY
    fi
    wait
    [ -z "$two_nodes" ] || { echo ", host $(cat "$out.peer-cores") ($PEER_NODE) + $(cat "$out.cores") ($NODE) cores"; return; }
    echo ", host $(cat "$out.cores") cores"
}

# host_cores <seconds> <after>: busy cores of this node, without the login sessions
host_cores() {
    python3 - "$@" <<'PY'
import sys, time
def busy():
    f = [int(x) for x in open("/proc/stat").readline().split()[1:9]]
    session = dict(l.split() for l in open("/sys/fs/cgroup/user.slice/cpu.stat"))
    return (sum(f) - f[3] - f[4]) / 100 - int(session["usage_usec"]) / 1e6
time.sleep(float(sys.argv[2]))
before, start = busy(), time.time()
time.sleep(float(sys.argv[1]))
print(f"{(busy() - before) / (time.time() - start):.2f}")
PY
}
