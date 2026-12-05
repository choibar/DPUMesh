#!/bin/bash
# ambient.sh install|check|restore: Istio ambient (istio-ambient.yaml: istio-cni and
# ztunnel on jet2 only) on top of the sidecar install (istio.yaml), and back to it.
# restore also removes what istio-cni left on jet2 (its plugin in the flannel
# conflist, its binary, its iptables chains). HELPERS: dir with sudo2.
set -euo pipefail
OV=$(cd "$(dirname "$0")" && pwd)
ISTIOCTL=${ISTIOCTL:-$HOME/istio/istioctl}
SUDO=${HELPERS:?}/sudo2
NETD=/etc/cni/net.d

placement() {   # every ztunnel and istio-cni pod is on jet2
    kubectl -n istio-system get pods -o json | python3 -c '
import json, sys
bad = [(p["metadata"]["name"], p["spec"].get("nodeName")) for p in json.load(sys.stdin)["items"]
       if p["metadata"]["name"].startswith(("ztunnel", "istio-cni-node")) and p["spec"].get("nodeName") != "jet2"]
print("placement", "ok" if not bad else bad); sys.exit(1 if bad else 0)'
}

case ${1:-check} in
install)
    "$ISTIOCTL" install -y -f "${AMB_IOP:-$OV/istio-ambient.yaml}"   # AMB_IOP: another install file (istio-ambient-ztdef.yaml)
    kubectl -n istio-system rollout status ds/istio-cni-node --timeout=300s
    kubectl -n istio-system rollout status ds/ztunnel --timeout=300s
    bash "$0" check ;;
check)
    kubectl -n istio-system get pods -o wide
    placement
    zt=$(kubectl -n istio-system get pods -l app=ztunnel -o jsonpath='{.items[0].metadata.name}')
    echo "ztunnel $zt: $(kubectl get --raw "/api/v1/namespaces/istio-system/pods/$zt:15020/proxy/metrics" | grep -E '^tokio_num_workers' || echo 'no tokio_num_workers metric')"
    echo "jet2 $NETD: $(ls $NETD | tr '\n' ' ')"
    grep -o '"type": *"[a-z-]*"' $NETD/10-flannel.conflist | tr '\n' ' '; echo ;;
restore)
    "$ISTIOCTL" install -y -f "$OV/istio.yaml"
    kubectl -n istio-system delete ds ztunnel istio-cni-node --ignore-not-found --wait=true
    kubectl -n istio-system wait --for=delete pod -l app=ztunnel --timeout=120s 2>/dev/null || true
    kubectl -n istio-system wait --for=delete pod -l k8s-app=istio-cni-node --timeout=120s 2>/dev/null || true
    kubectl -n istio-system get pods -o wide
    echo "injector cni: $(kubectl -n istio-system get cm istio-sidecar-injector -o jsonpath='{.data.values}' | python3 -c 'import json,sys; print(json.load(sys.stdin).get("pilot", {}).get("cni"))')"
    if grep -q istio-cni $NETD/10-flannel.conflist; then
        echo "istio-cni still in 10-flannel.conflist: removing it"
        python3 -c '
import json, sys
c = json.load(open(sys.argv[1])); c["plugins"] = [p for p in c["plugins"] if p.get("type") != "istio-cni"]
print(json.dumps(c, indent=2))' $NETD/10-flannel.conflist > /tmp/10-flannel.conflist.$$
        "$SUDO" install -m 644 /tmp/10-flannel.conflist.$$ $NETD/10-flannel.conflist; rm -f /tmp/10-flannel.conflist.$$
    fi
    [ -e /opt/cni/bin/istio-cni ] && "$SUDO" rm -f /opt/cni/bin/istio-cni
    echo "jet2 $NETD: $(ls $NETD | tr '\n' ' ') | plugins: $(grep -o '"type": *"[a-z-]*"' $NETD/10-flannel.conflist | tr '\n' ' ')"
    echo "jet2 iptables ISTIO rules left: $("$SUDO" iptables-save | grep -c ISTIO || true)" ;;
esac
