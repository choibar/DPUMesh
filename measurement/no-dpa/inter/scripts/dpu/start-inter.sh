#!/bin/bash
# start-inter.sh (nodpainter-20261208, both DPUs, ~/nodpainter), NODE=jet1|jet2:
#   feeds up|down        the feed receiver (dpu/feed_receiver.py of the tree, as jukebox) on 192.168.100.2:4798: the host's
#                        dpumeshd puts the controller's signed feeds through it into feeds/
#   crypto up|down       the inline-IPsec owner (as root, CPU 0, PF0 03:00.0, the peer SF's representor en3f0pf0sf0;
#                        event-driven: poll every 500 ms), socket /run/nodpainter/crypto.sock
#   irq pin|restore      the DOCA device's (03:00.1) and the peer SF's (mlx5_2) interrupts on IRQ_CPUS (irqbalance stopped)
#   proxy <tag>          the DPU proxy (as root, as intra's start.sh): the namespace DPU_NETNS made by NET_SH (PF1's SF,
#                        routes through the host), worker shard on CPU 1, main runtime + dispatcher + peer control on CPU 0;
#                        returns once its DPA pool, its forward path and the node-H2 lane are up
#   stop                 the proxy, the admin relay, the namespace
set -u
source "$(dirname "$0")/env-inter.sh"
S() { echo "${SUDO_PW:-}" | sudo -S -p '' "$@"; }
NET_SH=${NET_SH:-$B/net.sh} SF=${SF:-enp3s0f1s0} IRQ_CPUS=${IRQ_CPUS:-1}
SHARD_BASE=${SHARD_BASE:-1} SHARD_CPUS=${SHARD_CPUS:-$DMESH_NUM_WORKERS} MAIN_CPUS=${MAIN_CPUS:-0}
gid() {   # the active RoCEv2 GID of mlx5_2 with its IPv4 address (as the PR #20 harness's current_gid)
    python3 - <<'PY'
import ipaddress, pathlib, subprocess, json
ip = json.loads(subprocess.check_output(['ip', '-j', '-4', 'addr', 'show', 'dev', 'enp3s0f0s0']))[0]['addr_info'][0]['local']
p = pathlib.Path('/sys/class/infiniband/mlx5_2/ports/1')
m = []
for f in (p / 'gids').iterdir():
    try:
        kind = (p / 'gid_attrs/types' / f.name).read_text().strip()
        a = ipaddress.IPv6Address(f.read_text().strip()).ipv4_mapped
    except OSError:
        continue
    if kind == 'RoCE v2' and str(a) == ip:
        m.append(int(f.name))
assert len(m) == 1, m
print(m[0])
PY
}
case "$1" in
mocks)      # mocks up|down: the mock control plane on this DPU (CP_MODE=mock), CPU 0, binaries and fixtures in proxy-root
    case "$2" in
    up)  for m in mock-identity mock-policy mock-destination; do
             [ -s "$R/$m.pid" ] && kill "$(cat "$R/$m.pid")" 2>/dev/null
             setsid nohup taskset -c 0 env MOCK_IDENTITY_ADDR=127.0.0.1:27088 MOCK_POLICY_ADDR=127.0.0.1:27087 \
                 MOCK_DESTINATION_ADDR=127.0.0.1:27089 MOCK_POLICY_ECHO_TARGET=1 \
                 MOCK_IDENTITY_DATA_DIR="$B/proxy-root/linkerd/app/integration/src/data" \
                 "$B/proxy-root/target/release/$m" > "$R/$m.log" 2>&1 < /dev/null &
             echo $! > "$R/$m.pid"
         done
         sleep 1; for m in mock-identity mock-policy mock-destination; do kill -0 "$(cat "$R/$m.pid")" || { echo "$m died: $(tail -2 "$R/$m.log")"; exit 1; }; done
         echo "mocks $(cat "$R"/mock-*.pid | paste -sd' ')" ;;
    down) for m in mock-identity mock-policy mock-destination; do [ -s "$R/$m.pid" ] && kill "$(cat "$R/$m.pid")" 2>/dev/null; rm -f "$R/$m.pid"; done
          echo "mocks stopped" ;;
    esac ;;
feeds)
    case "$2" in
    up)  mkdir -p "$B/feeds"; [ -s "$R/feeds.pid" ] && kill "$(cat "$R/feeds.pid")" 2>/dev/null
         setsid nohup taskset -c 0 python3 "$B/feed_receiver.py" --bind 192.168.100.2 --port 4798 --root "$B/feeds" \
             --node-public-key "$B/node-static.pub" > "$R/feeds.log" 2>&1 < /dev/null &
         echo $! > "$R/feeds.pid"; sleep 1; kill -0 "$(cat "$R/feeds.pid")" && echo "feed receiver $(cat "$R/feeds.pid")" ;;
    down) [ -s "$R/feeds.pid" ] && kill "$(cat "$R/feeds.pid")" 2>/dev/null; rm -f "$R/feeds.pid"; echo "feed receiver stopped" ;;
    esac ;;
crypto)
    case "$2" in
    up)  S mkdir -p /run/nodpainter
         S sh -c "ulimit -l unlimited; setsid nohup taskset -c 0 $B/dpumesh_crypto_owner --socket /run/nodpainter/crypto.sock \
             --pci 0000:03:00.0 --sf-iface en3f0pf0sf0 --sa-limit 256 > $R/crypto.log 2>&1 < /dev/null & echo \$! > $R/crypto.pid"
         for _ in $(seq 1 50); do S test -S /run/nodpainter/crypto.sock && break; sleep 0.2; done
         echo "crypto owner $(cat "$R/crypto.pid"): $(S test -S /run/nodpainter/crypto.sock && echo socket up || echo NO SOCKET; tail -2 "$R/crypto.log")" ;;
    down) p=$(cat "$R/crypto.pid" 2>/dev/null); [ -n "$p" ] && S kill -TERM "$p"
          for _ in $(seq 1 20); do S kill -0 "$p" 2>/dev/null || break; sleep 0.5; done; rm -f "$R/crypto.pid"; echo "crypto owner stopped" ;;
    esac ;;
irq)
    SAVE=/tmp/nodpainter-irq-affinity.txt
    sfirqs=$(ls "$(readlink -f /sys/class/infiniband/mlx5_2/device)/irqs" 2>/dev/null)
    irqs="$(grep 03:00.1 /proc/interrupts | cut -d: -f1 | tr -d ' ') $sfirqs"
    case "$2" in
    pin)  [ -f "$SAVE" ] || for i in $irqs; do echo "$i $(cat /proc/irq/$i/smp_affinity_list)"; done > "$SAVE"
          S systemctl stop irqbalance
          for i in $irqs; do echo "$IRQ_CPUS" | S tee /proc/irq/$i/smp_affinity_list > /dev/null; done
          echo "$(echo $irqs | wc -w) interrupts on CPU $IRQ_CPUS (03:00.1 and mlx5_2)" ;;
    restore) while read -r i a; do echo "$a" | S tee /proc/irq/$i/smp_affinity_list > /dev/null; done < "$SAVE"
             rm -f "$SAVE"; S systemctl start irqbalance; echo "interrupts restored" ;;
    esac ;;
proxy)
    "$0" stop > /dev/null 2>&1
    S install -d -m 700 "$K" "$K/controller-pub"
    S install -m 400 "$B"/kit/controller-pub/*.key "$K/controller-pub/"
    S install -m 400 "$B/node-static.key" "$K/node-static.key"
    S install -m 400 "$B/kit/dpu-server.key" "$K/dpu-server.key"
    export DPUMESH_PEER_GID_INDEX=$(gid)
    # ROOT_NET_SH: the control plane path in the DPU's root namespace (the peer runtime's RDMA QPs need mlx5_2's netdev there)
    if [ -n "${ROOT_NET_SH:-}" ]; then
        S bash "$ROOT_NET_SH" up > "$R/net-$2.log" 2>&1 || { echo "$ROOT_NET_SH up failed: $(tail -3 "$R/net-$2.log")"; exit 1; }
        S bash "$ROOT_NET_SH" irq pin "$IRQ_CPUS" >> "$R/net-$2.log" 2>&1
        echo "$ROOT_NET_SH" > "$R/rootnet"
    fi
    if [ -n "${DPU_NETNS:-}" ]; then
        S env PORT="$SF" NETNS="$DPU_NETNS" bash "$NET_SH" up > "$R/netns-$2.log" 2>&1 ||
            { echo "net.sh up failed: $(tail -3 "$R/netns-$2.log")"; exit 1; }
        # the control plane SF's interrupts on the worker CPU too (intra: SF_IRQ_CPUS=1)
        S env PORT="$SF" NETNS="$DPU_NETNS" bash "$NET_SH" irq pin "$IRQ_CPUS" >> "$R/netns-$2.log" 2>&1
        echo "$DPU_NETNS" > "$R/netns"; echo "$NET_SH" > "$R/netsh"
        export DMESH_NETNS=/run/netns/$DPU_NETNS
    fi
    S -E sh -c "ulimit -l unlimited; exec nohup taskset -c 0-1 $BIN" > "$R/proxy-$2.log" 2>&1 &
    pid=
    for _ in $(seq 1 300); do pid=$(pgrep -nf "^$BIN\$"); [ -n "$pid" ] && break; sleep 0.1; done
    echo $pid > "$R/proxy.pid"
    for _ in $(seq 1 100); do
        [ "$(grep -l '^dmesh-shard' /proc/$pid/task/*/comm 2>/dev/null | wc -l)" -ge "$DMESH_NUM_WORKERS" ] && break; sleep 0.2
    done
    for c in /proc/$pid/task/*/comm; do
        tid=$(basename "$(dirname "$c")") name=$(cat "$c")
        case $name in dmesh-shard-*) cpu=$((SHARD_BASE + ${name#dmesh-shard-} % SHARD_CPUS)) ;; *) cpu=$MAIN_CPUS ;; esac
        S taskset -pc "$cpu" "$tid" > /dev/null
    done
    t0=$(date +%s)
    for _ in $(seq 1 900); do
        pools=$(grep -c 'Created DPA thread pool' "$R/proxy-$2.log")
        muxes=$(grep -c -E 'DPA mux: .* threads on worker|Arm DMA: worker .* host -> DPU|Host copies: worker' "$R/proxy-$2.log")
        lane=$(grep -c 'RDMA_BOOTSTRAP_READY' "$R/proxy-$2.log")
        # with the pod mux the worker has no per-flow DPA pool (main: "skipping per-flow thread pool"): its forward path counts
        { [ "$pools" -ge "$DMESH_NUM_WORKERS" ] || [ "$muxes" -ge "$DMESH_NUM_WORKERS" ]; } &&
            { [ "${DMESH_DPA_MUX:-0}" = 0 ] || [ "$muxes" -ge "$DMESH_NUM_WORKERS" ]; } && [ "$lane" -ge 1 ] && break
        S kill -0 "$pid" 2>/dev/null || break
        sleep 0.2
    done
    sleep 1
    ns=
    if [ -n "${DPU_NETNS:-}" ]; then
        S nohup taskset -c 4-15 python3 "$B/nsrelay.py" "$DPU_NETNS" 27191 > "$R/nsrelay.log" 2>&1 < /dev/null &
        sleep 1
        ns="namespace $(S ip netns identify "$pid"), "
    fi
    [ -n "${ROOT_NET_SH:-}" ] && ns="root namespace, "
    echo "proxy $pid ($NODE, gid $DPUMESH_PEER_GID_INDEX): $ns$(grep -l '^dmesh-shard' /proc/$pid/task/*/comm 2>/dev/null | wc -l) shards," \
         "$pools DPA pools, $muxes forward paths, $lane node-H2 lanes ready after $(( $(date +%s) - t0 )) s" ;;
stop)
    pid=$(cat "$R/proxy.pid" 2>/dev/null)
    if [ -n "$pid" ] && [ "$(S readlink /proc/$pid/exe 2>/dev/null)" = "$(readlink -f "$BIN")" ]; then
        S kill -TERM "$pid"
        for _ in $(seq 1 40); do S kill -0 "$pid" 2>/dev/null || break; sleep 0.5; done
        S kill -0 "$pid" 2>/dev/null && { S kill -KILL "$pid"; sleep 1; }
        S kill -0 "$pid" 2>/dev/null && echo "proxy $pid still running" || echo "proxy $pid stopped"
    fi
    rm -f "$R/proxy.pid"
    if [ -s "$R/rootnet" ]; then
        rn=$(cat "$R/rootnet"); S bash "$rn" irq restore > /dev/null 2>&1
        [ "${KEEP_NETNS:-0}" = 1 ] || echo "root path: $(S bash "$rn" down 2>&1 | tail -1)"
        rm -f "$R/rootnet"
    fi
    for p in $(pgrep -f "^python3 $B/nsrelay.py"); do S kill -TERM "$p"; done
    if [ -s "$R/netns" ]; then
        ns=$(cat "$R/netns"); nsh=$(cat "$R/netsh" 2>/dev/null || echo "$NET_SH")
        S env PORT="$SF" NETNS="$ns" bash "$nsh" irq restore > /dev/null 2>&1
        # KEEP_NETNS=1 (jet1: our own SF, kept for the chain; the chain removes it at its end)
        [ "${KEEP_NETNS:-0}" = 1 ] || echo "namespace $ns: $(S env PORT="$SF" NETNS="$ns" bash "$nsh" down 2>&1 | tail -1)"
        rm -f "$R/netns" "$R/netsh"
    fi ;;
*) echo "usage: $0 feeds up|down | crypto up|down | irq pin|restore | proxy <tag> | stop" >&2; exit 2 ;;
esac
