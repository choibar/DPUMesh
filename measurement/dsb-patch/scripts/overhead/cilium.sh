#!/bin/bash
# cilium.sh install|install-zt|check|restore: Cilium 1.20.4 chained after flannel on
# jet2 only (cilium-values.yaml, cilium-cni.yaml); install-zt makes Cilium jet2's CNI
# (cilium-primary.yaml) with its ztunnel encryption (C1) and the key and
# certificates its docs generate. check shows where the pods run, the CNI files,
# Cilium's devices and whether anything of Cilium sits on ens4f0np0 (jet2's node
# network, BlueField PF0). restore removes it all and removes what the agent leaves
# on jet2 (links, iptables chains, ip rules and tables, tc filters on $DEV that were
# not there before, pinned maps and programs, its run directory). CHART: the chart
# tgz; HELPERS: dir with sudo2; STATE: dir for jet2's state before the install;
# CILIUM_OVERLAY: optional values file applied last (cilium-nolog.yaml).
set -euo pipefail
OV=$(cd "$(dirname "$0")" && pwd)
CHART=${CHART:?cilium chart tgz}
SUDO=${HELPERS:?}/sudo2
NETD=/etc/cni/net.d
DEV=ens4f0np0
STATE=${STATE:?dir for the pre-install state}

host_state() {  # what Cilium may add on jet2
    echo "== links"; ip -br link | awk '{print $1}' | sort
    echo "== $DEV tc"; "$SUDO" tc filter show dev $DEV ingress; "$SUDO" tc filter show dev $DEV egress
    echo "== $DEV bpf"; "$SUDO" bpftool net show dev $DEV 2>&1
    echo "== iptables"; for t in filter nat mangle raw; do echo "$t $("$SUDO" iptables -t $t -S | wc -l)"; done
    echo "== ip rule"; ip rule
    echo "== routes"; ip route
    echo "== netd"; ls $NETD
}

clean_ipt() {   # drop Cilium's jump rules and CILIUM_* chains (nft and legacy backends)
    local ipt t ch r
    for ipt in iptables iptables-legacy; do
        command -v $ipt >/dev/null || continue
        for t in filter nat mangle raw; do
            { "$SUDO" $ipt -t $t -S 2>/dev/null | grep -- '^-A .*cilium-feeder' || true; } | sed 's/^-A/-D/' | while read -r r; do
                eval "\"\$SUDO\" $ipt -t $t $r"; done
            for ch in $("$SUDO" $ipt -t $t -S 2>/dev/null | awk '/^-N CILIUM/{print $2}'); do "$SUDO" $ipt -t $t -F "$ch"; done
            for ch in $("$SUDO" $ipt -t $t -S 2>/dev/null | awk '/^-N CILIUM/{print $2}'); do "$SUDO" $ipt -t $t -X "$ch"; done
        done
    done
}

zt_secret() {   # the docs' bootstrap and CA keys, as the secret cilium-ztunnel-secrets
    kubectl -n kube-system get secret cilium-ztunnel-secrets >/dev/null 2>&1 && return
    local d; d=$(mktemp -d); (
    cd "$d"
    openssl genrsa -out bootstrap-private.key 2048
    printf '[ req ]\ndistinguished_name = req_distinguished_name\nx509_extensions = v3_ca\nprompt = no\n\n[ req_distinguished_name ]\nO = cluster.local\n\n[ v3_ca ]\nsubjectKeyIdentifier = hash\nauthorityKeyIdentifier = keyid:always,issuer\nbasicConstraints = CA:FALSE\nkeyUsage = digitalSignature, keyEncipherment\nextendedKeyUsage = serverAuth, clientAuth\nsubjectAltName = @alt_names\n\n[alt_names]\nDNS.1 = localhost\n' > openssl.conf
    openssl req -x509 -new -nodes -key bootstrap-private.key -sha256 -days 3650 -out bootstrap-root.crt -config openssl.conf
    openssl genrsa -out ca-private.key 2048
    printf '[ req ]\ndistinguished_name = req_distinguished_name\nx509_extensions = v3_ca\nprompt = no\n\n[ req_distinguished_name ]\nO = cluster.local\n\n[ v3_ca ]\nsubjectKeyIdentifier = hash\nauthorityKeyIdentifier = keyid:always,issuer\nbasicConstraints = critical, CA:true\nkeyUsage = critical, digitalSignature, cRLSign, keyCertSign\n' > openssl.conf
    openssl req -x509 -new -nodes -key ca-private.key -sha256 -days 3650 -out ca-root.crt -config openssl.conf
    kubectl --namespace kube-system create secret generic cilium-ztunnel-secrets \
        --from-file=bootstrap-private.key=bootstrap-private.key --from-file=bootstrap-root.crt=bootstrap-root.crt \
        --from-file=ca-private.key=ca-private.key --from-file=ca-root.crt=ca-root.crt ) >/dev/null 2>&1
    rm -rf "$d"
}

install() {     # install [extra helm args]
    mkdir -p "$STATE"
    [ -e "$STATE/before.txt" ] || host_state > "$STATE/before.txt"
    kubectl apply -f "$OV/cilium-cni.yaml"
    # CILIUM_EXTRA: a values file applied before the overlay (cilium-envoy-default.yaml)
    helm upgrade --install cilium "$CHART" --namespace kube-system -f "$OV/cilium-values.yaml" \
        ${CILIUM_EXTRA:+-f "$CILIUM_EXTRA"} ${CILIUM_OVERLAY:+-f "$CILIUM_OVERLAY"} "$@" --wait --timeout 10m
    kubectl -n kube-system rollout status ds/cilium --timeout=300s
    kubectl -n kube-system rollout status ds/cilium-envoy --timeout=300s
}

case ${1:-check} in
install) install; bash "$0" check ;;
install-zt)     # from no Cilium and no boutique pod: every pod Cilium plumbs is a boutique pod
    ! kubectl get ns boutique >/dev/null 2>&1 || { echo "namespace boutique still there"; exit 1; }
    taken=$(kubectl get pods -A --field-selector spec.nodeName=jet2 -o jsonpath='{range .items[*]}{.metadata.name} {.status.podIP}{"\n"}{end}' \
        | awk '$2 ~ /^10\.244\.0\./ && substr($2, 10) + 0 >= 192 {print}' | tr '\n' ' ')
    [ -z "$taken" ] || { echo "jet2 pods hold addresses of 10.244.0.192/26: $taken"; exit 1; }
    kubectl delete ciliumnode jet2 --ignore-not-found      # the operator allocates jet2 its pool anew
    zt_secret
    install -f "$OV/cilium-primary.yaml"
    kubectl -n kube-system rollout status ds/ztunnel-cilium --timeout=300s
    kubectl -n kube-system get cm cilium-config -o jsonpath='enable-ztunnel={.data.enable-ztunnel} chaining={.data.cni-chaining-mode}{"\n"}'
    echo "jet2 pod CIDR: $(kubectl get ciliumnode jet2 -o jsonpath='{.spec.ipam.podCIDRs}')"
    bash "$0" check ;;
check)
    kubectl -n kube-system get pods -o wide | grep -E 'NAME|cilium|ztunnel'
    kubectl -n kube-system get pods -o json | python3 -c '
import json, sys
bad = [(p["metadata"]["name"], p["spec"].get("nodeName")) for p in json.load(sys.stdin)["items"]
       if p["metadata"]["name"].startswith(("cilium", "ztunnel")) and not p["metadata"]["name"].startswith("cilium-operator")
       and p["spec"].get("nodeName") != "jet2"]
print("placement", "ok" if not bad else bad); sys.exit(1 if bad else 0)'
    echo "jet2 $NETD: $(ls $NETD | tr '\n' ' ')"
    [ -e $NETD/05-cilium.conflist ] && grep -o '"type": *"[a-z-]*"' $NETD/05-cilium.conflist | tr '\n' ' ' && echo
    echo "cilium devices: $(kubectl -n kube-system exec ds/cilium -c cilium-agent -- cilium-dbg status 2>/dev/null | grep -iE 'devices|kubeproxyreplacement|routing|cni chaining|encryption' | tr -s ' ' | tr '\n' ';')"
    echo "$DEV tc ingress: $("$SUDO" tc filter show dev $DEV ingress | tr '\n' ' ')"
    echo "$DEV tc egress: $("$SUDO" tc filter show dev $DEV egress | tr '\n' ' ')"
    echo "$DEV xdp/tcx: $("$SUDO" bpftool net show dev $DEV 2>&1 | tr '\n' ' ')"
    echo "cilium links: $(ip -br link | awk '/cilium/{print $1}' | tr '\n' ' ')"
    echo "envoy: $(ps -o args= -C cilium-envoy | grep -o -- '--concurrency [0-9]*' | head -1)"
    echo "envoy worker threads: $(for p in $(pgrep -x cilium-envoy); do ps -L -p $p -o comm= | grep -c '^wrk:worker'; done | tr '\n' ' ')" ;;
restore)
    helm uninstall cilium --namespace kube-system --wait --timeout 5m || true
    kubectl -n kube-system delete cm cni-configuration --ignore-not-found
    kubectl -n kube-system delete secret cilium-ztunnel-secrets --ignore-not-found
    kubectl -n kube-system wait --for=delete pod -l k8s-app=cilium --timeout=120s 2>/dev/null || true
    kubectl -n kube-system wait --for=delete pod -l k8s-app=cilium-envoy --timeout=120s 2>/dev/null || true
    kubectl delete ciliumnode jet2 --ignore-not-found
    if [ -e $NETD/05-cilium.conflist ]; then echo "left: $NETD/05-cilium.conflist, removing"; "$SUDO" rm -f $NETD/05-cilium.conflist; fi
    for f in $NETD/*.cilium_bak; do
        if [ -e "$f" ]; then echo "renamed: $f, putting back"; "$SUDO" mv "$f" "${f%.cilium_bak}"; fi
    done
    if [ -e /opt/cni/bin/cilium-cni ]; then "$SUDO" rm -f /opt/cni/bin/cilium-cni; fi
    for l in cilium_host lxc_health; do
        if ip link show $l >/dev/null 2>&1; then "$SUDO" ip link del $l; fi
    done
    clean_ipt
    if ! sed -n "/^== $DEV tc/,/^== $DEV bpf/p" "$STATE/before.txt" | grep -q filter; then   # no filter there before: they are Cilium's
        if "$SUDO" tc filter show dev $DEV ingress | grep -q cil; then "$SUDO" tc filter del dev $DEV ingress; fi
        if "$SUDO" tc filter show dev $DEV egress | grep -q cil; then "$SUDO" tc filter del dev $DEV egress; fi
    fi
    # the L7 proxy's rules: fwmark rules to tables 2004/2005, and the local table's
    # rule moved from priority 0 to 100
    for p in $(ip rule | awk -F: '/lookup 200[45]/{print $1}'); do "$SUDO" ip rule del pref "$p"; done
    for t in 2004 2005; do "$SUDO" ip route flush table $t 2>/dev/null || true; done
    if ip rule | grep -q '^100:.*lookup local' && ! ip rule | grep -q '^0:.*lookup local'; then
        "$SUDO" ip rule add pref 0 lookup local && "$SUDO" ip rule del pref 100 lookup local
    fi
    # pinned programs (removing a tcx link's pin detaches it) and maps; the run
    # directory holds a cgroup2 mount of the agent's, unmounted first
    "$SUDO" bash -c 'rm -rf /sys/fs/bpf/cilium /sys/fs/bpf/tc/globals/cilium_*' || true
    if awk '$2 == "/run/cilium/cgroupv2"' /proc/self/mounts | grep -q .; then "$SUDO" umount /run/cilium/cgroupv2; fi
    if ! awk '$2 ~ "^/run/cilium(/|$)"' /proc/self/mounts | grep -q .; then "$SUDO" rm -rf /run/cilium; fi
    echo "jet2 pods with an IP of Cilium's (10.244.0.192/26, 10.251.0.0/16): [$(kubectl get pods -A --field-selector spec.nodeName=jet2 \
        -o jsonpath='{range .items[*]}{.metadata.namespace}/{.metadata.name} {.status.podIP}{"\n"}{end}' \
        | awk '$2 ~ /^10\.251\./ || ($2 ~ /^10\.244\.0\./ && substr($2, 10) + 0 >= 192) {print}' | tr '\n' ' ')]"
    host_state > "$STATE/after.txt"
    echo "jet2 state, before vs after: $(diff "$STATE/before.txt" "$STATE/after.txt" >/dev/null && echo same || diff "$STATE/before.txt" "$STATE/after.txt" | tr '\n' ' ')"
    echo "jet2 $NETD: $(ls $NETD | tr '\n' ' ')"
    echo "left on jet2: links [$(ip -br link | awk '/cilium/{print $1}' | tr '\n' ' ')]" \
         "iptables CILIUM [$("$SUDO" iptables-save | grep -c CILIUM || true)]" \
         "$DEV tc [$("$SUDO" tc filter show dev $DEV ingress; "$SUDO" tc filter show dev $DEV egress)]" \
         "bpffs [$("$SUDO" ls /sys/fs/bpf/tc/globals 2>/dev/null | grep -c cilium || true)]" ;;
esac
