#!/bin/bash
# start.sh proxy <tag> | stop: the stock-Linkerd strawman's DPU proxy (env.sh) in the network namespace $NETNS
# (net.sh up), on jet2's shared DPU, as ../dpu-jet2-strawman/start.sh does the strawman's: as root, found and stopped
# by its own PID only (the DPU runs other users' processes of the same name). Unlike the strawman nothing is pinned:
# the proxy runs as Linkerd runs it, its runtime's LINKERD2_PROXY_CORES worker threads ("proxy") and its admin thread
# scheduled by the kernel over all 16 DPU CPUs. Returns once the outbound listener listens and the proxy is ready.
set -u
source "$(dirname "$0")/env.sh"
cd "$B"
BIN=${BIN:-$B/linkerd2-proxy.edge-26.8.4}
S() { echo "${SUDO_PW:-}" | sudo -S -p '' "$@"; }
case "$1" in
    proxy)
        "$B/start.sh" stop >/dev/null
        S ip netns pids "$NETNS" >/dev/null 2>&1 || { echo "no network namespace $NETNS (net.sh up)"; exit 1; }
        # PROXY_CPUS (default every CPU, as Linkerd runs it): the CPUs the whole process may use (the 8-core DPU runs, 2026-11-20)
        S -E nohup ip netns exec "$NETNS" taskset -c "${PROXY_CPUS:-0-15}" "$BIN" > "$R/proxy-$2.log" 2>&1 &
        pid=
        for _ in $(seq 1 300); do pid=$(pgrep -nf "^$BIN\$"); [ -n "$pid" ] && break; sleep 0.1; done
        [ -n "$pid" ] || { echo "proxy did not start: $(tail -3 "$R/proxy-$2.log")"; exit 1; }
        echo $pid > "$R/proxy.pid"
        t0=$(date +%s) ready= listen=
        for _ in $(seq 1 300); do
            ready=$(S ip netns exec "$NETNS" curl -s -m 1 "http://$DPU_IP:27191/ready" 2>/dev/null)
            listen=$(S ip netns exec "$NETNS" ss -Hltn "sport = :${TCP_PORT:-4140}" 2>/dev/null | wc -l)
            [ "$ready" = ready ] && [ "$listen" -ge 1 ] && break
            kill -0 "$pid" 2>/dev/null || break
            sleep 0.2
        done
        echo "stock proxy $pid (binary md5 $(md5sum < "$BIN" | cut -c1-12)): $(grep -l '^proxy$' /proc/$pid/task/*/comm 2>/dev/null | wc -l)" \
             "runtime workers (LINKERD2_PROXY_CORES=$LINKERD2_PROXY_CORES), affinity $(taskset -pc "$pid" 2>/dev/null | awk '{print $NF}')," \
             "outbound listener 0.0.0.0:${TCP_PORT:-4140} listening $listen, admin ${ready:-not ready} after $(( $(date +%s) - t0 )) s" ;;
    stop)
        pid=$(cat "$R/proxy.pid" 2>/dev/null)
        if [ -n "$pid" ] && [ "$(S readlink /proc/$pid/exe 2>/dev/null)" = "$BIN" ]; then
            S kill -TERM "$pid"
            for _ in $(seq 1 40); do S kill -0 "$pid" 2>/dev/null || break; sleep 0.5; done
            S kill -0 "$pid" 2>/dev/null && { S kill -KILL "$pid"; sleep 1; }
            S kill -0 "$pid" 2>/dev/null && echo "proxy $pid still running" || echo "proxy $pid stopped"
        fi
        rm -f "$R/proxy.pid" ;;
    *) echo "usage: $0 proxy <tag> | stop" >&2; exit 2 ;;
esac
