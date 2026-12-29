#!/bin/bash
# On the DPU, as root, in the directory of the checkout. lib.sh copies it there and calls it.
#
#   dpu.sh proxy <log> [KEY=VALUE...]   the mock control plane and the proxy; returns once it is ready
#   dpu.sh dma <log> [KEY=VALUE...]     the DPU side of bench/dma
#   dpu.sh node <log> [KEY=VALUE...]    the proxy as one of two nodes, by deploy/scripts/run-proxy.sh, with the owner of its
#                                       IPsec keys. Of two-node.sh
#   dpu.sh ready                        waits until the proxy serves; between nodes, until it has reached the other
#   dpu.sh counters <seconds>           what the proxy uses: Arm cores, instructions, cycles
#   dpu.sh balance <seconds>            the Arm cores of each proxy process and its requests per second
#   dpu.sh profile <seconds> <file>     perf's samples of the proxy, as text
#   dpu.sh stop                         ends what it started, by process id, and puts the interrupts back
#
# KEY=VALUE   what the program reads from its environment, and
#   CPUS      Arm cores of the program and of its device's interrupts (1)
#   BIN       another proxy binary than linkerd2-proxy/target/release/linkerd2-proxy
#   MOCKS     another directory with the mock servers
#   ENV       a file with more settings, of linkerd-cp.sh: the real control plane, no mock servers
#   PLAIN     1: one multi-threaded runtime on all of CPUS, not one runtime per worker
# and behind the TCP path (tcp-path.sh), in its namespace:
#   LINKERD   unmodified Linkerd. node: one proxy. pod: one for the client, one for the server.
#             l4: a proxy of one worker on each of CPUS, on ports 4140, 4141, ...
#   ENVOY     a configuration for Envoy, which BIN names
#   TCP       1: DPUMesh's own proxy, of a branch that can serve TCP (DMESH_TCP_LISTEN)
set -euo pipefail
state=/run/dpumesh-bench
mkdir -p "$state"
root=$PWD

expand_cpus() { # 1-3,5 -> 1,2,3,5
    local part
    for part in ${CPUS//,/ }; do seq "${part%-*}" "${part#*-}"; done | paste -sd,
}
spare_cpu() { # for the mocks: a core the proxy does not use, if there is one
    local cpu
    for cpu in $(seq 0 $(($(nproc --all) - 1))); do
        [[ ",$(expand_cpus)," == *",$cpu,"* ]] || { echo "$cpu"; return; }
    done
    echo "$CPUS"
}

pin_interrupts() { # the device's interrupts on the proxy's cores, in turn
    local irqs irq cpus i=0
    IFS=, read -ra cpus <<<"$(expand_cpus)"
    if [ -n "$in_ns" ]; then irqs=$($in_ns ls "/sys/class/net/$DPU_SF/device/irqs")
    else irqs=$(grep "$DPU_DEV" /proc/interrupts | cut -d: -f1); fi
    systemctl is-active --quiet irqbalance && { systemctl stop irqbalance; touch "$state/irqbalance"; }
    for irq in $irqs; do
        echo "$irq $(cat "/proc/irq/$irq/smp_affinity_list")" >>"$state/irqs"
        echo "${cpus[i++ % ${#cpus[@]}]}" >"/proc/irq/$irq/smp_affinity_list"
    done
}
restore_interrupts() {
    local irq cpus
    [ ! -f "$state/irqs" ] || while read -r irq cpus; do
        echo "$cpus" >"/proc/irq/$irq/smp_affinity_list" 2>/dev/null || true
    done <"$state/irqs"
    rm -f "$state/irqs"
    [ ! -e "$state/irqbalance" ] || { rm "$state/irqbalance"; systemctl start irqbalance; }
}

run() { # <name> <cpus> <log> <program...>: in the background, outliving this shell
    setsid nohup $in_ns taskset -c "$2" "${@:4}" >"$3" 2>&1 </dev/null &
    echo $! >"$state/$1.pid"
}
proxy_pids() { # the one proxy or, with LINKERD=pod or l4, several
    cat "$state"/{main,server-side,l4-*}.pid 2>/dev/null | paste -sd, || true
}
is_running() { kill -0 "$(cat "$state/$1.pid" 2>/dev/null)" 2>/dev/null; }
wait_ready() { # <name>
    for _ in $(seq 1 300); do
        is_running "$1" || return 0
        ! $in_ns curl -sf --max-time 1 "http://$LINKERD2_PROXY_ADMIN_LISTEN_ADDR/ready" >/dev/null || return 0
        sleep 0.2
    done
}

proxy_environment() {
    local workers=${DMESH_NUM_WORKERS:-1}
    source bench/proxy-env.sh
    LINKERD2_PROXY_LOG=${LINKERD2_PROXY_LOG:-warn} DMESH_NUM_WORKERS=$workers proxy_env 27000 bench
    [ "$PLAIN" = 0 ] || { unset DMESH_SHARDED; export LINKERD2_PROXY_CORES=$(taskset -c "$CPUS" nproc); }
    export LINKERD2_PROXY_DOCA_DEV_PCI_ADDR=$DPU_DEV LINKERD2_PROXY_DOCA_REP_PCI_ADDR=$DPU_REP
    export LINKERD2_PROXY_DOCA_SERVER_NAME=DPUMesh0
    # Clients that cancel many calls at once must not end their connection.
    export LINKERD2_PROXY_OUTBOUND_SERVER_HTTP2_MAX_PENDING_ACCEPT_RESET_STREAMS=100000
    [ -z "$ENV" ] || source "$ENV"
    if [ "$TCP" = 1 ]; then
        export DMESH_TCP_LISTEN=0.0.0.0:4140 DMESH_TCP_WORKLOAD=$LINKERD2_PROXY_IDENTITY_LOCAL_NAME
    elif [ -n "$LINKERD" ]; then
        export LINKERD2_PROXY_OUTBOUND_LISTEN_ADDR=0.0.0.0:4140 # where the redirect arrives
        export LINKERD2_PROXY_CORES=$(taskset -c "$CPUS" nproc)
        # The endpoint is meshed: the client's proxy opens mTLS to the server's.
        if [ "$LINKERD" = l4 ]; then LINKERD2_PROXY_CORES=1; fi
        [ "$LINKERD" != pod ] || export MOCK_POLICY_TAGGED_ID=$LINKERD2_PROXY_IDENTITY_LOCAL_NAME MOCK_POLICY_TAGGED_PORT=4143
    fi
}

start_server_side() { # the server Pod's own proxy, which the client's reaches at the Pod's port 4143
    local rule="OUTPUT -d 10.99.1.1 -p tcp --dport 4143 -j REDIRECT --to-ports 4143"
    $in_ns iptables -t nat -C $rule 2>/dev/null || $in_ns iptables -t nat -A $rule
    export LINKERD2_PROXY_INBOUND_LISTEN_ADDR=0.0.0.0:4143 LINKERD2_PROXY_INBOUND_IPS=10.99.1.1
    export LINKERD2_PROXY_OUTBOUND_LISTEN_ADDR=127.0.0.1:28140
    export LINKERD2_PROXY_CONTROL_LISTEN_ADDR=127.0.0.1:28190 LINKERD2_PROXY_ADMIN_LISTEN_ADDR=127.0.0.1:28191
    run server-side "$CPUS" "$log.server-side" "$BIN"
    wait_ready server-side
}

roce_index() { # of the RoCE v2 address that RDMA_SF has
    local ports=/sys/class/net/$RDMA_SF/device/infiniband/*/ports/1 address gid
    address=$(ip -j -4 addr show dev "$RDMA_SF" | python3 -c 'import ipaddress, json, sys
print(ipaddress.ip_address("::ffff:" + json.load(sys.stdin)[0]["addr_info"][0]["local"]).exploded)')
    for gid in $ports/gids/*; do
        [ "$(cat "$gid")" = "$address" ] && [ "$(cat $ports/gid_attrs/types/"${gid##*/}" 2>/dev/null)" = "RoCE v2" ] || continue
        echo "${gid##*/}"
        return
    done
    echo "$RDMA_SF has no RoCE v2 address" >&2
    exit 1
}
start_node() {
    local ports=(/sys/class/net/"$RDMA_SF"/device/infiniband/*)
    # Keys that belong to root, as their readers demand. Ports next to those of a DPUMesh that is deployed here.
    export ETC=$state/etc RUN=$state FEEDS=none DMESH_FUNCTIONS= PROXY_CPUS=$CPUS
    export DPUMESH_LOCAL_PORT=4796 DPUMESH_NODE_NAME=$NODE_NAME DPUMESH_CLUSTER_ID=bench
    KIT=$root/two-node
    install -d -m 700 "$ETC"
    install -m 400 "$KIT/node-static.key" "$ETC/"
    export KIT
    export DPUMESH_PEER_RDMA_DEVICE=${ports##*/} DPUMESH_PEER_GID_INDEX=$(roce_index) DPUMESH_PEER_POOL=node-h2
    export DPUMESH_PEER_CRYPTO=unix:$state/crypto.sock
    export LINKERD2_PROXY_LOG=${LINKERD2_PROXY_LOG:-warn} LINKERD2_PROXY_INBOUND_DEFAULT_POLICY=all-unauthenticated
    export LINKERD2_PROXY_DOCA_DEV_PCI_ADDR=$DPU_DEV LINKERD2_PROXY_DOCA_REP_PCI_ADDR=$DPU_REP
    export LINKERD2_PROXY_OUTBOUND_LISTEN_ADDR=127.0.0.1:27140 LINKERD2_PROXY_INBOUND_LISTEN_ADDR=127.0.0.1:27143
    export LINKERD2_PROXY_CONTROL_LISTEN_ADDR=127.0.0.1:27190 LINKERD2_PROXY_ADMIN_LISTEN_ADDR=127.0.0.1:27191
    export LINKERD2_PROXY_OUTBOUND_SERVER_HTTP2_MAX_PENDING_ACCEPT_RESET_STREAMS=100000
    source "$ENV"
    rm -f "$state/crypto.sock"
    run crypto "$(spare_cpu)" "$log.crypto" src/transport/build/peer/dpumesh_crypto_owner --socket "$state/crypto.sock" \
        --pci "$RDMA_PCI" --sf-iface "$RDMA_SF_REP" --sa-limit 256
    run feeds "$(spare_cpu)" "$log.feeds" python3 control/dpu/feed_receiver.py --bind 192.168.100.2 --port 4798 \
        --root "$ETC/feeds" --node-public-key "$KIT/node-static.pub"
    for _ in $(seq 100); do [ ! -S "$state/crypto.sock" ] || break; sleep 0.2; done
    [ -S "$state/crypto.sock" ] || { tail -5 "$log.crypto" >&2; exit 1; }
    run main 0-$(($(nproc --all) - 1)) "$log" bash deploy/scripts/run-proxy.sh
}

start_l4() { # the other proxies; the balancer (tcp-path.sh) gives each connection to one of the ports
    local i cpus base
    IFS=, read -ra cpus <<<"$(expand_cpus)"
    for i in $(seq 1 $((${#cpus[@]} - 1))); do
        base=$((28200 + 10 * i)) # past the ports of linkerd-cp.sh
        export LINKERD2_PROXY_OUTBOUND_LISTEN_ADDR=0.0.0.0:$((4140 + i)) LINKERD2_PROXY_INBOUND_LISTEN_ADDR=127.0.0.1:$base
        export LINKERD2_PROXY_CONTROL_LISTEN_ADDR=127.0.0.1:$((base + 1)) LINKERD2_PROXY_ADMIN_LISTEN_ADDR=127.0.0.1:$((base + 2))
        run "l4-$i" "${cpus[i]}" "$log.$i" "$BIN"
        wait_ready "l4-$i"
        is_running "l4-$i" || { echo "l4-$i ended at start: $(tail -5 "$log.$i")" >&2; "$BASH" "$root/dpu.sh" stop; exit 1; }
    done
}
requests() { # <pid>: the requests its clients have sent, from its metrics
    local address
    address=$(tr '\0' '\n' <"/proc/$1/environ" | sed -n 's/^LINKERD2_PROXY_ADMIN_LISTEN_ADDR=//p')
    nsenter -t "$1" -n curl -s "http://$address/metrics" | awk '/^request_total\{direction="outbound"/ { sum += $NF } END { print sum + 0 }'
}

case $1 in
proxy | dma)
    kind=$1 log=$2
    shift 2
    ! is_running main || { echo "one is running already: pid $(cat "$state/main.pid")" >&2; exit 1; }
    CPUS=1 BIN= MOCKS=linkerd2-proxy/target/release PLAIN=0 LINKERD= TCP=0 ENV= ENVOY=
    export DMESH_BUSY_POLL=1 "$@"
    [ -n "$BIN" ] || case $kind in proxy) BIN=linkerd2-proxy/target/release/linkerd2-proxy ;; dma) BIN=bench/dma/build/dpu/dpumesh_dpu ;; esac
    BIN=$(realpath "$BIN") MOCKS=$(realpath -m "$MOCKS")
    in_ns=
    [ -z "$LINKERD$ENVOY" ] && [ "$TCP" = 0 ] || in_ns="ip netns exec strawman"
    mkdir -p "$(dirname "$log")"
    log=$(realpath -m "$log")
    ulimit -l unlimited
    ulimit -n 524288
    pin_interrupts
    if [ "$kind" = dma ]; then
        export DMESH_DEV_PCI=$DPU_DEV DMESH_REP_PCI=$DPU_REP
        run main "$CPUS" "$log" "$BIN"
        sleep 3
    elif [ -n "$ENVOY" ]; then
        # Envoy ends with its parent, so it gets one that stays.
        run parent "$CPUS" "$log" sh -c '"$@" & echo $! >"$0"; wait' "$state/main.pid" \
            "$BIN" -c "$ENVOY" --concurrency "$(taskset -c "$CPUS" nproc)" --base-id 7
        rm "$state/parent.pid" # it ends with Envoy
        sleep 2
    else
        proxy_environment
        cd linkerd2-proxy # where the mock servers find their certificates
        [ -z "$ENV" ] || [ -z "$in_ns" ] || run relay "$(spare_cpu)" "$log.relay" python3 "$root/relay.py" 28080 28086 28090
        [ -n "$ENV" ] || for name in mock-identity mock-policy mock-destination; do
            run $name "$(spare_cpu)" "$log.$name" "$MOCKS/$name"
        done
        sleep 1
        main_cpus=$CPUS
        [ "$LINKERD" != l4 ] || { main_cpus=$(expand_cpus) main_cpus=${main_cpus%%,*}; }
        run main "$main_cpus" "$log" "$BIN"
        wait_ready main
        case $LINKERD in pod) start_server_side ;; l4) start_l4 ;; esac
        sleep 1
    fi
    is_running main || { echo "ended at start: $(tail -5 "$log")" >&2; "$BASH" "$root/dpu.sh" stop; exit 1; } ;;
node)
    log=$(realpath -m "$2")
    shift 2
    ! is_running main || { echo "one is running already: pid $(cat "$state/main.pid")" >&2; exit 1; }
    CPUS=1 ENV=linkerd-cp/env in_ns=
    export DMESH_BUSY_POLL=0 "$@"
    mkdir -p "$(dirname "$log")"
    ulimit -l unlimited
    ulimit -n 524288
    pin_interrupts
    start_node ;;
ready)
    LINKERD2_PROXY_ADMIN_LISTEN_ADDR=127.0.0.1:27191 in_ns=
    wait_ready main
    is_running main && curl -sf "http://$LINKERD2_PROXY_ADMIN_LISTEN_ADDR/ready" >/dev/null || { echo "$(hostname): the proxy is not ready" >&2; exit 1; } ;;
counters)
    pid=$(proxy_pids) seconds=$2
    ticks() { for p in ${pid//,/ }; do sed 's/.*) //' "/proc/$p/stat"; done | awk '{ sum += $12 + $13 } END { print sum }'; }
    before=$(ticks)
    perf stat -x, -e instructions,cycles -p "$pid" -- sleep "$seconds" 2>"$state/perf"
    awk -v ticks=$(($(ticks) - before)) -v s="$seconds" -F, '
        /instructions/ { instructions = $1 } /cycles/ { cycles = $1 }
        END { printf "arm_cores=%.3f instructions_per_s=%.0f cycles_per_s=%.0f\n", ticks / 100 / s, instructions / s, cycles / s }' "$state/perf" ;;
balance)
    IFS=, read -ra pids <<<"$(proxy_pids)"
    sample() { for p in "${pids[@]}"; do echo "$(sed 's/.*) //' "/proc/$p/stat" | awk '{ print $12 + $13 }') $(requests "$p")"; done; }
    sample >"$state/before"
    sleep "$2"
    sample | paste "$state/before" - | awk -v s="$2" '
        { cores = ($3 - $1) / 100 / s; rate = ($4 - $2) / s; printf "proxy %d: %.2f cores, %.0f requests/s\n", NR, cores, rate
          total += cores; all += rate; if (cores > c) c = cores; if (rate > r) r = rate }
        END { printf "in all %.2f Arm cores, %.0f requests/s; the busiest has %.1f times the mean rate and %.1f times the mean CPU\n",
            total, all, all ? r * NR / all : 0, c * NR / total }'
    rm "$state/before" ;;
profile)
    perf record -q -F 999 -g -p "$(proxy_pids)" -o "$state/perf.data" -- sleep "$2"
    perf script --no-inline -i "$state/perf.data" >"$3" 2>/dev/null
    rm "$state/perf.data" ;;
stop)
    for file in "$state"/{main,server-side,l4-*,relay,mock-*,feeds,crypto}.pid; do
        [ -f "$file" ] || continue
        name=$(basename "$file" .pid)
        pid=$(cat "$state/$name.pid")
        rm "$state/$name.pid"
        kill -TERM "$pid" 2>/dev/null || { echo "$name had ended by itself"; continue; }
        for _ in $(seq 1 60); do kill -0 "$pid" 2>/dev/null || continue 2; sleep 0.25; done
        echo "$name did not end in 15 s, killed"
        kill -KILL "$pid"
    done
    rm -rf "$state/etc"
    restore_interrupts ;;
esac
