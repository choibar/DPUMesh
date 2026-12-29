#!/bin/bash
# start.sh mocks | proxy <tag> | stop: the strawman's DPU proxy (env.sh) in the network namespace $NETNS (net.sh up), on
# jet2's shared DPU. As ../ob-bench-cp/start.sh: as root, found and stopped by its own PID only (the DPU runs other
# users' processes of the same name); all 16 DPU cores, then worker i pinned to CPU SHARD_BASE+i and the remaining
# threads to MAIN_CPUS. Returns once every worker runs, the TCP entrance listens and the proxy is ready.
set -u
source "$(dirname "$0")/env.sh"
cd "$P"
BIN=${BIN:-/home/jukebox/tcprtt/linkerd2-proxy.tcprtt-fat}   # tcprtt-20261208: the fat-LTO build of test/strawman-rtt (main + TCP entrance)
# MOCK_BIN_DIR (tcprtt-20261208): the mock control plane binaries (the DMA runs' repro-23k mocks), default the tree's
MB=${MOCK_BIN_DIR:-$P/target/release}
# sudo with the password on stdin every time: on this DPU a validated sudo timestamp does not carry over
S() { echo "${SUDO_PW:-}" | sudo -S -p '' "$@"; }
SHARD_BASE=${SHARD_BASE:-2} SHARD_CPUS=${SHARD_CPUS:-$DMESH_NUM_WORKERS} MAIN_CPUS=${MAIN_CPUS:-0-1}
case "$1" in
    mocks)
        # CP=mock: the mock control plane, in the namespace (the proxy reaches it on the namespace's loopback)
        [ "${CP:-l5d}" = mock ] || exit 0
        for m in mock-identity mock-policy mock-destination; do
            S -E nohup ip netns exec "$NETNS" taskset -c "${MOCK_CPUS:-0}" "$MB/$m" > "$R/$m.log" 2>&1 < /dev/null &
            for _ in $(seq 1 50); do p=$(pgrep -nf "^$MB/$m\$"); [ -n "$p" ] && break; sleep 0.1; done
            echo "$p" > "$R/$m.pid"
        done ;;
    proxy)
        KEEP_MOCKS=1 "$B/start.sh" stop  # a leftover proxy of ours keeps the entrance's port
        S ip netns pids "$NETNS" >/dev/null 2>&1 || { echo "no network namespace $NETNS (net.sh up)"; exit 1; }
        S -E nohup ip netns exec "$NETNS" taskset -c "${PROXY_CPUS:-0-15}" "$BIN" > "$R/proxy-$2.log" 2>&1 &
        pid=
        for _ in $(seq 1 300); do pid=$(pgrep -nf "^$BIN\$"); [ -n "$pid" ] && break; sleep 0.1; done
        [ -n "$pid" ] || { echo "proxy did not start: $(tail -3 "$R/proxy-$2.log")"; exit 1; }
        echo $pid > "$R/proxy.pid"
        [ -e "$R/core.on" ] && S prlimit --pid "$pid" --core=unlimited:unlimited
        for _ in $(seq 1 100); do
            [ "$(grep -l '^dmesh-shard' /proc/$pid/task/*/comm 2>/dev/null | wc -l)" -ge "$DMESH_NUM_WORKERS" ] && break
            sleep 0.2
        done
        for c in /proc/$pid/task/*/comm; do
            tid=$(basename "$(dirname "$c")") name=$(cat "$c")
            case $name in
                dmesh-shard-*) cpu=$((SHARD_BASE + ${name#dmesh-shard-} % SHARD_CPUS)) ;;
                *) cpu=$MAIN_CPUS ;;
            esac
            S taskset -pc "$cpu" "$tid" >/dev/null
        done
        # ready: certified identity (the admin /ready), and the entrance listening
        t0=$(date +%s) ready= listen=
        for _ in $(seq 1 300); do
            ready=$(S ip netns exec "$NETNS" curl -s -m 1 "http://$DPU_IP:27191/ready" 2>/dev/null)
            listen=$(S ip netns exec "$NETNS" ss -Hltn "sport = :${DMESH_TCP_LISTEN##*:}" 2>/dev/null | wc -l)
            [ "$ready" = ready ] && [ "$listen" -ge 1 ] && break
            kill -0 "$pid" 2>/dev/null || break
            sleep 0.2
        done
        echo "proxy $pid: $(grep -l '^dmesh-shard' /proc/$pid/task/*/comm 2>/dev/null | wc -l) shards pinned from CPU" \
             "$SHARD_BASE, TCP entrance ${DMESH_TCP_LISTEN} listening $listen, admin ${ready:-not ready}" \
             "after $(( $(date +%s) - t0 )) s" ;;
    stop)
        pid=$(cat "$R/proxy.pid" 2>/dev/null)
        if [ -n "$pid" ] && [ "$(S readlink /proc/$pid/exe 2>/dev/null)" = "$BIN" ]; then
            S kill -TERM "$pid"
            for _ in $(seq 1 40); do S kill -0 "$pid" 2>/dev/null || break; sleep 0.5; done
            S kill -0 "$pid" 2>/dev/null && { S kill -KILL "$pid"; sleep 1; }
            S kill -0 "$pid" 2>/dev/null && echo "proxy $pid still running" || echo "proxy $pid stopped"
        fi
        rm -f "$R/proxy.pid"
        [ "${KEEP_MOCKS:-0}" = 1 ] && exit 0
        for n in mock-identity mock-policy mock-destination; do
            p=$(cat "$R/$n.pid" 2>/dev/null) || continue
            [ -n "$p" ] && [ "$(S readlink /proc/$p/exe 2>/dev/null)" = "$(readlink -f "$MB/$n")" ] && S kill -TERM "$p"
            rm -f "$R/$n.pid"
        done ;;
    *) echo "usage: $0 mocks | proxy <tag> | stop" >&2; exit 2 ;;
esac
