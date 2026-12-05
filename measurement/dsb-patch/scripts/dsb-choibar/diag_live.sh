#!/bin/bash
# diag_live.sh before|after DIR: what Cilium's L7 path waits on while a point runs (run_mi.py MI_POINT_HOOK; the Cilium
# access-log cap, 2026-11-13). 'before' runs just before the load starts: it records diag_hook.sh's state and starts a
# background capture that begins LIVE_AT s later (inside the recorded window: wrk2 calibrates 10 s, records ~13 s) into
# DIR/live/:
#   envoy-switch.data   perf sched:sched_switch with kernel+user stacks of cilium-envoy, LIVE_S s: where its threads leave
#                       the CPU (a worker blocked on the access-log socket vs waiting in epoll for work)
#   agent-cycles.data   perf cycles with stacks of cilium-agent, LIVE_S s: what its CPU does (Go keeps frame pointers)
#   agent-switch.data   perf sched:sched_switch of cilium-agent, LIVE_S s: where its threads wait
#   ss-*.txt            every unix socket of cilium-envoy and cilium-agent with its queues (ss -xp), 5 samples 0.5 s apart
#   thr-states.txt      100 samples 20 ms apart of each cilium-envoy thread's state and wchan
#   agent-goroutines.txt, agent-gops-stats.txt   the agent's goroutine stacks and runtime stats (gops in the agent image)
# 'after' runs diag_hook.sh after and waits for the capture.
set -u
when=$1; d=$2
H=$(cd "$(dirname "$0")" && pwd)
"$H/diag_hook.sh" "$when" "$d"
SUDO=${HELPERS:?}/sudo2
AT=${LIVE_AT:-13}; S=${LIVE_S:-4}
rate=${d##*/r}
case ",${LIVE_RATES:-$rate}," in *",$rate,"*) ;; *) exit 0 ;; esac      # LIVE_RATES: capture at these loads only (a,b,...)
if [ "$when" = before ]; then
    mkdir -p "$d/live"
    (
        sleep "$AT"
        ep=$(pgrep -x cilium-envoy | head -1); ap=$(pgrep -x cilium-agent | head -1)
        echo "envoy $ep agent $ap start $(date +%s.%N)" > "$d/live/pids.txt"
        [ -n "$ep" ] && "$SUDO" perf record -q -e sched:sched_switch -g -p "$ep" -o "$d/live/envoy-switch.data" -- sleep "$S" > /dev/null 2>&1 &
        [ -n "$ap" ] && "$SUDO" perf record -q -F 999 -g -p "$ap" -o "$d/live/agent-cycles.data" -- sleep "$S" > /dev/null 2>&1 &
        [ -n "$ap" ] && "$SUDO" perf record -q -e sched:sched_switch -g -p "$ap" -o "$d/live/agent-switch.data" -- sleep "$S" > /dev/null 2>&1 &
        if [ "${LIVE_PPROF:-0}" = 1 ]; then     # cilium-agent's pprof (pprof.enabled in the Cilium values): CPU, mutex
            # contention and goroutine-blocking deltas over the same S s, and the goroutines grouped by stack
            curl -s --max-time $((S + 10)) "http://127.0.0.1:6060/debug/pprof/profile?seconds=$S" -o "$d/live/agent-cpu.pb.gz" &
            curl -s --max-time $((S + 10)) "http://127.0.0.1:6060/debug/pprof/mutex?seconds=$S" -o "$d/live/agent-mutex.pb.gz" &
            curl -s --max-time $((S + 10)) "http://127.0.0.1:6060/debug/pprof/block?seconds=$S" -o "$d/live/agent-block.pb.gz" &
            curl -s --max-time 10 "http://127.0.0.1:6060/debug/pprof/goroutine?debug=1" -o "$d/live/agent-goroutine1.txt" &
        fi
        for i in 1 2 3 4 5; do
            "$SUDO" ss -xpn 2>/dev/null | grep -E 'cilium-envoy|cilium-agent' > "$d/live/ss-$i.txt"
            sleep 0.5
        done
        [ -n "$ep" ] && "$SUDO" bash -c 'for i in $(seq 100); do
                for t in /proc/'"$ep"'/task/*; do
                    read -r c < "$t/comm"; s=$(cut -d" " -f3 "$t/stat"); read -r w < "$t/wchan"
                    echo "$i ${t##*/} $c $s $w"
                done
                sleep 0.02
            done' > "$d/live/thr-states.txt" 2>/dev/null
        ag=$(kubectl -n kube-system get pods -l k8s-app=cilium --field-selector spec.nodeName=jet2 -o jsonpath='{.items[0].metadata.name}' 2>/dev/null)
        if [ -n "$ag" ]; then
            kubectl -n kube-system exec "$ag" -c cilium-agent -- sh -c 'gops stack 1 2>&1 || gops stack $(pgrep -x cilium-agent) 2>&1' > "$d/live/agent-goroutines.txt" 2>&1
            kubectl -n kube-system exec "$ag" -c cilium-agent -- sh -c 'gops stats 1 2>&1' > "$d/live/agent-gops-stats.txt" 2>&1
        fi
        wait
        "$SUDO" chown "$(id -u):$(id -g)" "$d"/live/*.data 2>/dev/null
        echo "done $(date +%s.%N)" >> "$d/live/pids.txt"
    ) > "$d/live/capture.log" 2>&1 &
    echo $! > "$d/live/capture.pid"
else
    p=$(cat "$d/live/capture.pid" 2>/dev/null)
    [ -n "$p" ] && while kill -0 "$p" 2>/dev/null; do sleep 1; done
fi
exit 0
