# What the run scripts share: the DPU side, echo servers and clients on the host, results.
# To be sourced, by Bash. Everything a script started ends with the script.
#
#   HOST_LIB, BIN_DIR   another build of the host library and of the Go programs
#   PROXY_BIN           another proxy binary on the DPU, relative to $DPU_DIR/
#   VIA                 dma, or tcp: the strawmen's path (tcp-path.sh), for PAIRS pairs of Pods
source "$(dirname "${BASH_SOURCE[0]}")/rig.sh"
set -euo pipefail

HOST_LIB=${HOST_LIB:-$ROOT/build/lib}
BIN_DIR=${BIN_DIR:-$ROOT/build/bin}
VIA=${VIA:-dma} PAIRS=${PAIRS:-1}
bench=$(basename "$(cd "$(dirname "$0")" && pwd)")
case=$(basename "$0" .sh) case=${case#run-}
logs=$OUT/$bench/$case
require_free dpu
rm -rf "$logs"
mkdir -p "$logs"
pids=()

dpu() { # dpu.sh as root on the DPU
    ssh -o BatchMode=yes "$DPU" "cd $DPU_DIR && sudo -S -p '' env DPU_DEV=$DPU_DEV DPU_REP=$DPU_REP DPU_SF=$DPU_SF bash dpu.sh $*" <"$RIG_PW"
}

cleanup() {
    local pid
    for pid in "${pids[@]}"; do kill -TERM "$pid" 2>/dev/null || true; done
    for pid in "${pids[@]}"; do while kill -0 "$pid" 2>/dev/null; do sleep 0.1; done; done
    pids=()
    dpu stop || true
    [ "$VIA" = dma ] || "$BENCH/common/tcp-path.sh" down || true
    scp -qr "$DPU:$DPU_DIR/logs/$bench/$case" "$logs/dpu" 2>/dev/null || true
}
trap cleanup EXIT
trap 'exit 130' INT TERM

[ -s "$RIG_PW" ] || { echo "put the sudo password into $RIG_PW (mode 600)" >&2; exit 1; }
"$BENCH/common/host.sh" check
rsync -a "$BENCH/common/dpu.sh" "$DPU:$DPU_DIR/"
echo "== $bench/$case"

[ "$VIA" = dma ] || "$BENCH/common/tcp-path.sh" up "$PAIRS"

# start_proxy [KEY=VALUE...]: settings of the proxy (dpu.sh lists its own)
start_proxy() {
    local setting bin=linkerd2-proxy/target/release/linkerd2-proxy
    set -- "$@" ${PROXY_BIN:+BIN=$PROXY_BIN}
    for setting in "$@"; do case $setting in BIN=*) bin=${setting#BIN=} ;; esac; done
    ssh "$DPU" "cd $DPU_DIR && grep -hE '^(source|proxy flags)' \$(dirname $bin)/../../../build-info/BUILD 2>/dev/null || echo 'no record of how $bin was built'"
    dpu proxy "logs/$bench/$case/proxy.log" "$@"
}

port_of() { [ "$VIA" = dma ] && echo 9000 || echo $((9000 + ($1 - 1) / 16)); } # servers that share a namespace differ in it

# in_pod <s|c> <n> <cpus> <pid file> <program> [arguments]: the program as server or client Pod n
in_pod() {
    local kind=$1 n=$2 cpus=$3 pid_file=$4
    shift 4
    if [ "$VIA" = dma ]; then
        local ip=10.99.${CLIENT_NET:-2}.$n name=client-$n service=
        [ "$kind" = c ] || ip=10.99.0.$n name=server-$n service="DPUMESH_SERVICE=10.99.1.$n:9000"
        echo $BASHPID >"$pid_file"
        exec env LD_LIBRARY_PATH="$HOST_LIB" DPUMESH_ENABLE=1 DPUMESH_PCI_ADDR="$HOST_PCI" DPUMESH_SERVER=DPUMesh0 \
            DPUMESH_POD_IP="$ip" DPUMESH_WORKLOAD="$name" $service ${POD_ENV:-} taskset -c "$cpus" "$@"
    fi
    sudo -k -S -p '' ip netns exec "bench-$kind$(((n - 1) % 16))" setpriv --reuid "$(id -u)" --regid "$(id -g)" --init-groups \
        env LD_LIBRARY_PATH="$HOST_LIB" bash -c 'echo $$ >"$0"; exec taskset -c "$@"' "$pid_file" "$cpus" "$@" <"$RIG_PW"
}

# start_server <n> [cpus]: echo server n, that is Pod 10.99.0.<n> behind the service 10.99.1.<n>
start_server() {
    local n=$1 cpus=${2:-0-7} log=$logs/server-$1.log
    (in_pod s "$n" "$cpus" "$logs/server-$n.pid" "$BIN_DIR/rpc-size" -role server -port "$(port_of "$n")") >"$log" 2>&1 &
    for _ in $(seq 1 100); do
        ! grep -q serving "$log" 2>/dev/null || { pids+=("$(cat "$logs/server-$n.pid")"); return 0; }
        sleep 0.1
    done
    echo "server $n did not start: $(tail -3 "$log")" >&2
    exit 1
}

# client <name> <n> <arguments of rpc-size>: calls server n; the results go to <name>.json
client() {
    local name=$1 n=$2
    shift 2
    (in_pod c "$n" "${CLIENT_CPUS:-8-15}" "$logs/$name.pid" "$BIN_DIR/${CLIENT:-rpc-size}" -role client \
        -target "10.99.1.$n:$(port_of "$n")" "$@") >"$logs/$name.out" 2>"$logs/$name.log" ||
        { echo "$name failed: $(tail -3 "$logs/$name.log")" >&2; exit 1; }
    sed -n 's/^RESULT_JSON //p' "$logs/$name.out" >"$logs/$name.json"
}

# report <file.json>...: one line per result, all of them also in <logs>/result.txt
report() {
    python3 "$BENCH/common/report.py" "$@" | tee -a "$logs/result.txt"
}
