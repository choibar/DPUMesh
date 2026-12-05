#!/bin/bash
# diag_hook.sh before|after DIR: the bottleneck check's extra state around one point (run_mi.py MI_POINT_HOOK), written to
# DIR/diag-<when>/ outside the point's CPU window:
#   psi.txt, schedstat.txt   jet2's CPU pressure (/proc/pressure/cpu) and per-CPU run-queue totals (/proc/schedstat)
#   wp-<pod>.txt             each waypoint's Envoy stats (pilot-agent request GET stats; ambient)
#   sc-<pod>.txt             the Envoy stats of one frontend and one search sidecar (Istio sidecar)
#   zt.txt                   ztunnel's Prometheus metrics (ambient)
#   cil-envoy.txt            cilium-envoy's Envoy stats (Cilium)
set -u
when=$1; d=$2/diag-$1
mkdir -p "$d"
cat /proc/pressure/cpu > "$d/psi.txt"
cat /proc/schedstat > "$d/schedstat.txt"
for p in $(kubectl -n hotel get pods -l gateway.networking.k8s.io/gateway-name=waypoint -o name 2>/dev/null); do
    kubectl -n hotel exec "${p#pod/}" -c istio-proxy -- pilot-agent request GET stats > "$d/wp-${p#pod/}.txt" 2>/dev/null
done
for app in frontend-hotelres search-hotelres; do
    p=$(kubectl -n hotel get pods -l app=$app -o jsonpath='{.items[0].metadata.name}' 2>/dev/null)
    [ -n "$p" ] && kubectl -n hotel get pod "$p" -o jsonpath='{.spec.containers[*].name}' | grep -qw istio-proxy &&
        kubectl -n hotel exec "$p" -c istio-proxy -- pilot-agent request GET stats > "$d/sc-$p.txt" 2>/dev/null
done
zt=$(kubectl -n istio-system get pods -l app=ztunnel -o jsonpath='{.items[0].metadata.name}' 2>/dev/null)
[ -n "$zt" ] && kubectl get --raw "/api/v1/namespaces/istio-system/pods/$zt:15020/proxy/metrics" > "$d/zt.txt" 2>/dev/null
ce=$(kubectl -n kube-system get pods -l k8s-app=cilium-envoy -o jsonpath='{.items[0].metadata.name}' 2>/dev/null)
[ -n "$ce" ] && kubectl -n kube-system exec "$ce" -- sh -c 'curl -s --unix-socket /var/run/cilium/envoy/sockets/admin.sock http://localhost/stats 2>/dev/null' > "$d/cil-envoy.txt" 2>/dev/null
# cilium-agent (Cilium): its metrics (proxy, Hubble, access log) and the CPU ticks (utime+stime) of each of its threads
ag=$(kubectl -n kube-system get pods -l k8s-app=cilium --field-selector spec.nodeName=jet2 -o jsonpath='{.items[0].metadata.name}' 2>/dev/null)
if [ -n "$ag" ]; then
    kubectl -n kube-system exec "$ag" -c cilium-agent -- cilium-dbg metrics list > "$d/cil-agent-metrics.txt" 2>/dev/null
    kubectl -n kube-system exec "$ag" -c cilium-agent -- cilium-dbg status --verbose > "$d/cil-agent-status.txt" 2>/dev/null
    for pid in $(pgrep -x cilium-agent); do
        for t in /proc/$pid/task/*; do
            echo "$pid $(basename "$t") $(awk '{print $2, $14 + $15}' "$t/stat" 2>/dev/null)"
        done
    done > "$d/cil-agent-threads.txt"
fi
# memcached's own counters (connections: curr, total, rejected; listen_disabled_num = times it hit -c)
for p in $(kubectl -n hotel get pods -o name 2>/dev/null | grep memcached); do
    c=$(kubectl -n hotel get "$p" -o jsonpath='{.spec.containers[0].name}')
    kubectl -n hotel exec "${p#pod/}" -c "$c" -- bash -c 'exec 3<>/dev/tcp/127.0.0.1/11211; printf "stats\r\nquit\r\n" >&3; cat <&3' \
        > "$d/memc-${p#pod/}.txt" 2>/dev/null
done
# after a point: every container that restarted, with the end of its previous log (why a service exited)
if [ "$when" = after ]; then
    kubectl -n hotel get pods -o json | python3 -c '
import json, sys
for p in json.load(sys.stdin)["items"]:
    for c in p["status"].get("containerStatuses", []):
        if c.get("restartCount"):
            print(p["metadata"]["name"], c["name"], c["restartCount"])' > "$d/restarts.txt" 2>/dev/null
    # the container logs as kubelet keeps them (/var/log/pods/hotel_<pod>_<uid>/<container>/<n>.log): the ended instances
    # of every restarted container, and the Linkerd proxies of the memcached pods (why a connection closed)
    while read -r pod ctr n; do
        for f in $("$HELPERS/sudo2" sh -c "ls /var/log/pods/hotel_${pod}_*/linkerd-proxy/*.log" 2>/dev/null); do
            "$HELPERS/sudo2" tail -n 80 "$f" > "$d/l5dpod-$pod-$(basename "$f")" 2>&1
        done
        for f in $("$HELPERS/sudo2" sh -c "ls /var/log/pods/hotel_${pod}_*/$ctr/*.log" 2>/dev/null); do
            "$HELPERS/sudo2" tail -n 40 "$f" > "$d/log-$pod-$ctr-$(basename "$f")" 2>&1
        done
    done < "$d/restarts.txt"
    for f in $("$HELPERS/sudo2" sh -c 'ls /var/log/pods/hotel_memcached-*/linkerd-proxy/*.log' 2>/dev/null); do
        "$HELPERS/sudo2" tail -n 60 "$f" > "$d/l5d-$(echo "$f" | cut -d/ -f5 | cut -c7-40)-$(basename "$f")" 2>&1
    done
fi
exit 0
