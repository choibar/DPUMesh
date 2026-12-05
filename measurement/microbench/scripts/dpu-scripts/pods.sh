#!/bin/bash
# pods.sh start <pods file> <tag> | stop | status   (on jet2's DPU, sourced env.sh): Linkerd as is, PER POD (user goal
# 2026-11-20 item 3). Each meshed pod gets its own unmodified linkerd2-proxy (the same released edge-26.8.4 binary as the
# per-node proxy) on the DPU, as its sidecar would be, in the strawman's namespace $NETNS (net.sh up), so a call crosses the
# client pod's proxy (outbound), one more TCP hop inside the DPU, and the server pod's proxy (inbound):
#   app (client pod) --VF/TCP--> [DPU] client pod's proxy, outbound --TCP (DPU loopback)--> server pod's proxy, inbound
#                    --VF/TCP--> app (server pod)
# Interception, as Linkerd's proxy-init does in a pod, but per proxy in one namespace:
#   - a client pod's connections arriving on the SF from its address go to ITS proxy's outbound port (nat PREROUTING,
#     source = pod IP, inserted ahead of net.sh's node-wide redirect);
#   - a connection opened on the DPU to a meshed pod's IP goes to THAT pod's proxy's inbound port, unless it is opened by
#     that proxy itself (nat OUTPUT, owner uid: every proxy runs as its own uid, as proxy-init skips the proxy's uid 2102).
# Every proxy has the injector's environment (env.sh) with its own pod's fields: identity <sa>.<ns> (a key, CSR and token
# made on jet2 for the pod's service account, $IDBASE/id/<pod>/, pod-identity.sh), LINKERD2_PROXY_POLICY_WORKLOAD and
# DESTINATION_CONTEXT of that pod, LINKERD2_PROXY_INBOUND_IPS = the pod IP, its own ports, LINKERD2_PROXY_CORES=$CORES
# (1: a sidecar's single worker), and the process pinned to $PROXY_CPUS. mTLS between the proxies is Linkerd's default:
# the destination service gives a meshed endpoint's identity and the outbound side opens TLS to it.
# Pods file: one line per pod "<pod> <pod ip> <ns> <service account> <index>"; ports from the index i:
#   outbound 41000+i, inbound 127.0.0.(10+i):4143, admin (on the SF, read from jet2) 45000+i, control 46000+i; uid 2200+i.
set -u
source "$(dirname "$0")/env.sh"
cd "$B"
SRCBIN=${BIN:-$B/linkerd2-proxy.edge-26.8.4}
# the per-pod uids cannot enter jukebox's home: the binary and the identities live under $IDBASE (identity.sh push)
IDBASE=${IDBASE:-/tmp/l5dpods}
BIN=$IDBASE/linkerd2-proxy
PORT=${PORT:-enp3s0f1s0}
S() { echo "${SUDO_PW:-}" | sudo -S -p '' "$@"; }
NS_() { S ip netns exec "$NETNS" "$@"; }
CORES=${CORES:-1} PROXY_CPUS=${PROXY_CPUS:-0-15}
PIDS=$R/pods.pids RULES=$R/pods.rules
case "${1:-}" in
start)
    pods=${2:?pods file} tag=${3:?tag}
    "$0" stop >/dev/null
    S ip netns pids "$NETNS" >/dev/null 2>&1 || { echo "no network namespace $NETNS (net.sh up)"; exit 1; }
    mkdir -p "$IDBASE"
    if [ -d "$IDBASE/id.new" ]; then S rm -rf "$IDBASE/id"; mv "$IDBASE/id.new" "$IDBASE/id"; fi
    chmod 755 "$IDBASE" "$IDBASE/id" 2>/dev/null
    cmp -s "$SRCBIN" "$BIN" || { cp "$SRCBIN" "$BIN.tmp" && chmod 755 "$BIN.tmp" && mv "$BIN.tmp" "$BIN"; }
    : > "$PIDS"; : > "$RULES"
    svc=${SVC_NET:-10.99.0.0/16}
    while read -r pod pip ns sa i; do
        [ -n "$pod" ] || continue
        # inbound on the pod's own loopback address at Linkerd's inbound port 4143: discovery tells the other proxies the pod's
        # inbound port is 4143 (vfinit.PROXY_STUB), and the proxy takes a connection whose original port is its own listener's
        # port as a direct (meshed) one, as in a pod
        uid=$((2200 + i)) out=$((41000 + i)) inaddr=127.0.0.$((10 + i)) adm=$((45000 + i)) ctl=$((46000 + i))
        in=$inaddr:4143
        id=$IDBASE/id/$pod
        [ -s "$id/token" ] || { echo "no identity for $pod ($id)"; exit 1; }
        idname=$(cat "$id/name")      # read before the directory goes to the proxy's uid (700)
        [ -n "$idname" ] || { echo "empty identity name for $pod"; exit 1; }
        S chown -R "$uid:$uid" "$id"; S chmod 700 "$id"
        # outbound: this pod's connections to the backend Services -> its proxy
        for n in $svc; do
            r="PREROUTING -i $PORT -s $pip -d $n -p tcp -j REDIRECT --to-ports $out"
            NS_ iptables -t nat -I $r && echo "$r" >> "$RULES"
        done
        # inbound: connections to this pod opened on the DPU (by the other pods' proxies) -> its proxy, not its own
        r="OUTPUT -d $pip -p tcp -m owner ! --uid-owner $uid -j DNAT --to-destination $in"
        NS_ iptables -t nat -A $r && echo "$r" >> "$RULES"
        (
            export LINKERD2_PROXY_IDENTITY_DIR=$id LINKERD2_PROXY_IDENTITY_TOKEN_FILE=$id/token
            export LINKERD2_PROXY_IDENTITY_LOCAL_NAME="$idname"
            export LINKERD2_PROXY_POLICY_WORKLOAD="{\"ns\":\"$ns\",\"pod\":\"$pod\"}"
            export LINKERD2_PROXY_DESTINATION_CONTEXT="{\"ns\":\"$ns\",\"nodeName\":\"jet2\",\"pod\":\"$pod\"}"
            export LINKERD2_PROXY_CORES=$CORES LINKERD2_PROXY_CORES_MIN=$CORES
            export LINKERD2_PROXY_OUTBOUND_LISTEN_ADDR=0.0.0.0:$out LINKERD2_PROXY_OUTBOUND_LISTEN_ADDRS=0.0.0.0:$out
            export LINKERD2_PROXY_INBOUND_LISTEN_ADDR=$in LINKERD2_PROXY_INBOUND_IPS=$pip
            export LINKERD2_PROXY_ADMIN_LISTEN_ADDR=$DPU_IP:$adm LINKERD2_PROXY_CONTROL_LISTEN_ADDR=127.0.0.1:$ctl
            S -E nohup ip netns exec "$NETNS" taskset -c "$PROXY_CPUS" setpriv --reuid="$uid" --regid="$uid" --clear-groups \
                "$BIN" > "$R/proxy-$tag-$pod.log" 2>&1 < /dev/null &
        )
        p=
        for _ in $(seq 1 100); do p=$(pgrep -u "$uid" -nf "^$BIN\$"); [ -n "$p" ] && break; sleep 0.1; done
        [ -n "$p" ] || { echo "proxy of $pod did not start: $(tail -3 "$R/proxy-$tag-$pod.log")"; exit 1; }
        echo "$pod $p $uid $adm $out $in $pip" >> "$PIDS"
    done < "$pods"
    # ready: every proxy certified (admin /ready) and listening on both ports
    t0=$(date +%s) n=0 ok=0
    while read -r pod p uid adm out in pip; do
        n=$((n + 1))
        for _ in $(seq 1 300); do
            r=$(NS_ curl -s -m 1 "http://$DPU_IP:$adm/ready" 2>/dev/null)
            l=$(( $(NS_ ss -Hltn "sport = :$out" 2>/dev/null | wc -l) + $(NS_ ss -Hltn "src ${in%:*} and sport = :4143" 2>/dev/null | wc -l) ))
            [ "$r" = ready ] && [ "$l" -ge 2 ] && { ok=$((ok + 1)); break; }
            kill -0 "$p" 2>/dev/null || break
            sleep 0.2
        done
    done < "$PIDS"
    awk '{print $2}' "$PIDS" > "$R/proxy.pid"     # every proxy's pid, for the harness's DPU readings (run_wake.dpu_stat)
    echo "per-pod stock proxies: $ok of $n ready after $(( $(date +%s) - t0 )) s (binary md5 $(md5sum < "$BIN" | cut -c1-12)," \
         "CORES=$CORES, cpus $PROXY_CPUS, $(wc -l < "$RULES") redirect rules)" ;;
stop)
    if [ -s "$PIDS" ]; then
        while read -r pod p uid _; do
            [ "$(S readlink /proc/$p/exe 2>/dev/null)" = "$BIN" ] && S kill -TERM "$p"
        done < "$PIDS"
        for _ in $(seq 1 40); do
            alive=0
            while read -r pod p uid _; do S kill -0 "$p" 2>/dev/null && [ "$(S readlink /proc/$p/exe 2>/dev/null)" = "$BIN" ] && alive=1; done < "$PIDS"
            [ $alive = 0 ] && break; sleep 0.5
        done
        while read -r pod p uid _; do
            [ "$(S readlink /proc/$p/exe 2>/dev/null)" = "$BIN" ] && S kill -KILL "$p"
        done < "$PIDS"
    fi
    if [ -s "$RULES" ] && S ip netns pids "$NETNS" >/dev/null 2>&1; then
        while read -r r; do NS_ iptables -t nat -D $r 2>/dev/null; done < "$RULES"
    fi
    n=$(wc -l < "$PIDS" 2>/dev/null || echo 0)
    rm -f "$PIDS" "$RULES" "$R/proxy.pid"
    echo "per-pod proxies stopped ($n)" ;;
status)
    [ -s "$PIDS" ] || { echo "no per-pod proxies"; exit 0; }
    while read -r pod p uid adm out in pip; do
        echo "$pod pid $p uid $uid $(S kill -0 "$p" 2>/dev/null && echo alive || echo DEAD) admin $adm out $out in $in ip $pip"
    done < "$PIDS"
    NS_ iptables -t nat -L PREROUTING -v -n -x | sed -n '3,$p' | grep -E 'redir ports 41[0-9]{3}' | awk '{s+=$1} END {print "outbound redirects (connections): " s+0}'
    NS_ iptables -t nat -L OUTPUT -v -n -x | sed -n '3,$p' | grep -E 'to:127\.0\.0\.[0-9]+:4143' | awk '{s+=$1} END {print "inbound redirects (connections): " s+0}' ;;
*) echo "usage: $0 start <pods file> <tag> | stop | status" >&2; exit 2 ;;
esac
