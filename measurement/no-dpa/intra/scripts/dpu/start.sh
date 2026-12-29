#!/bin/bash
# start.sh mocks | proxy <tag> | stop: the mock control plane and the proxy, on
# jet2's shared DPU. As ../dpu/start.sh, but the proxy is found and stopped by
# its own PID only (the DPU runs other users' processes of the same name).
# The proxy process gets all 16 DPU cores; once its shards exist, shard i is
# pinned to CPU SHARD_BASE+i (W=14: CPUs 2-15) and the remaining threads to
# MAIN_CPUS (0-1).
set -u
source "$(dirname "$0")/env.sh"
cd "$P"
BIN=/home/jukebox/nodpainter/linkerd2-proxy.nodpainter-fat   # nodpainter-20261208 (user): the fat-LTO build of test/nodpa-inter 25cc03d
L5D_NET=${L5D_NET:-$HOME/DPUMesh-bench/ob-bench-l5dnode/net.sh}   # the TCP Linkerd as is configurations' DPU network
SF=${SF:-enp3s0f1s0}
# sudo with the password on stdin every time: on this DPU a validated sudo
# timestamp does not carry over to the next sudo call
S() { echo "${SUDO_PW:-}" | sudo -S -p '' "$@"; }
SHARD_BASE=${SHARD_BASE:-2} SHARD_CPUS=${SHARD_CPUS:-$DMESH_NUM_WORKERS} MAIN_CPUS=${MAIN_CPUS:-0-1}
case "$1" in
    mocks)
        [ "${CP:-mock}" = l5d ] && exit 0   # the cluster's control plane serves
        for m in mock-identity mock-policy mock-destination; do
            nohup taskset -c "${MOCK_CPUS:-0}" "${MOCK_BIN_DIR:-target/release}/$m" > "$R/$m.log" 2>&1 < /dev/null &   # MOCK_BIN_DIR: other mock binaries (nodpainter-20261208: repro-23k's)
            echo $! > "$R/$m.pid"
        done ;;
    proxy)
        # As root: a non-root process on this DPU may not list representors.
        KEEP_MOCKS=1 "$B/start.sh" stop  # a leftover proxy of ours keeps the Comch names registered
        if [ -n "${DPU_NETNS:-}" ]; then
            # the TCP strawman's namespace, made by its own net.sh up (PF1's SF, routes through jet2), its SF interrupts
            # pinned as the TCP configurations pin them; the proxy enters it once DOCA is open (DMESH_NETNS)
            S env PORT="$SF" NETNS="$DPU_NETNS" ${SVC_NET:+SVC_NET="$SVC_NET"} bash "$L5D_NET" up > "$R/netns-$2.log" 2>&1 ||
                { echo "net.sh up failed: $(tail -3 "$R/netns-$2.log")"; exit 1; }
            [ "${SF_IRQ_CPUS:-each:0,2}" = none ] ||
                S env PORT="$SF" NETNS="$DPU_NETNS" bash "$L5D_NET" irq pin "${SF_IRQ_CPUS:-each:0,2}" >> "$R/netns-$2.log" 2>&1
            echo "$DPU_NETNS" > "$R/netns"
            export DMESH_NETNS=/run/netns/$DPU_NETNS
        fi
        S -E nohup taskset -c "${PROXY_CPUS:-0-15}" "$BIN" > "$R/proxy-$2.log" 2>&1 &
        pid=
        # up to 30 s: sudo and the launch can be slow while the DPU is busy
        for _ in $(seq 1 300); do pid=$(pgrep -nf "^$BIN\$"); [ -n "$pid" ] && break; sleep 0.1; done
        echo $pid > "$R/proxy.pid"
        # run/core.on present: the proxy may dump core when it crashes (where: kernel.core_pattern), for gdb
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
        # Return once every worker serves (pools are created one after another,
        # then the DMESH_DPA_MUX threads; about 30 s for 14 workers).
        t0=$(date +%s)
        for _ in $(seq 1 600); do
            pools=$(grep -c 'Created DPA thread pool' "$R/proxy-$2.log")
            # the forward path of each worker: DPA mux threads, or (nodpa) the Arm core or the host
            muxes=$(grep -c -E 'DPA mux: .* threads on worker|Arm DMA: worker .* host -> DPU|Host copies: worker' "$R/proxy-$2.log")
            # main 08c7061 (nodpainter-20261208): with the pod mux a worker has no per-flow DPA pool ("skipping per-flow
            # thread pool"); its forward path counts instead
            { [ "$pools" -ge "$DMESH_NUM_WORKERS" ] || [ "$muxes" -ge "$DMESH_NUM_WORKERS" ]; } &&
                { [ "${DMESH_DPA_MUX:-0}" = 0 ] || [ "$muxes" -ge "$DMESH_NUM_WORKERS" ]; } && break
            sleep 0.2
        done
        sleep 1
        ns=
        if [ -n "${DPU_NETNS:-}" ]; then      # the admin for the harness's readers in this namespace (nsrelay.py)
            S nohup taskset -c 4-15 python3 "$B/nsrelay.py" "$DPU_NETNS" 27191 > "$R/nsrelay.log" 2>&1 < /dev/null &
            sleep 1
            ns="namespace $(S ip netns identify "$pid"), admin relay $(pgrep -f "^python3 $B/nsrelay.py" | head -1), "
        fi
        echo "proxy $pid: $ns$(grep -l '^dmesh-shard' /proc/$pid/task/*/comm | wc -l) shards pinned from CPU $SHARD_BASE," \
             "$pools DPA pools and $muxes mux workers ready after $(( $(date +%s) - t0 )) s" ;;
    stop)
        pid=$(cat "$R/proxy.pid" 2>/dev/null)
        if [ -n "$pid" ] && [ "$(S readlink /proc/$pid/exe 2>/dev/null)" = "$BIN" ]; then
            S kill -TERM "$pid"
            for _ in $(seq 1 40); do S kill -0 "$pid" 2>/dev/null || break; sleep 0.5; done
            S kill -0 "$pid" 2>/dev/null && { S kill -KILL "$pid"; sleep 1; }
            S kill -0 "$pid" 2>/dev/null && echo "proxy $pid still running" || echo "proxy $pid stopped"
        fi
        rm -f "$R/proxy.pid"
        for p in $(pgrep -f "^python3 $B/nsrelay.py"); do      # its CPU over the deployment (CPUs 4-15), then stopped
            echo "admin relay $p: $(awk '{print $14 + $15}' /proc/$p/stat 2>/dev/null) ticks of CPU on $(taskset -pc "$p" 2>/dev/null | awk '{print $NF}')"
            S kill -TERM "$p"
        done
        for p in $(pgrep -f "python3 $B/nsrelay.py"); do S kill -TERM "$p"; done
        if [ -s "$R/netns" ]; then
            ns=$(cat "$R/netns")
            S env PORT="$SF" NETNS="$ns" bash "$L5D_NET" irq restore > /dev/null 2>&1
            echo "namespace $ns: $(S env PORT="$SF" NETNS="$ns" bash "$L5D_NET" down 2>&1 | tail -1)"
            rm -f "$R/netns"
        fi
        [ "${KEEP_MOCKS:-0}" = 1 ] && exit 0
        for n in mock-identity mock-policy mock-destination; do
            p=$(cat "$R/$n.pid" 2>/dev/null) || continue
            kill -TERM "$p" 2>/dev/null; rm -f "$R/$n.pid"
        done ;;
    *) echo "usage: $0 mocks | proxy <tag> | stop" >&2; exit 2 ;;
esac
