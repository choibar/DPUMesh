#!/bin/bash
# mesh2n.sh CMD: the sidecar-less meshes on BOTH measured nodes, for the two-node runs (ambient.sh and cilium.sh
# put them on jet2 only). Same versions and values as the one-node runs; only where the node proxies run changes.
#
#   label | unlabel     the node label meshbench=1 on NODE_A and NODE_B: the DaemonSets and the waypoint are
#                       pinned to it (the DPU nodes keep their CNI configuration)
#   ambient-install     istio-ambient-2n.yaml: istio-cni and ztunnel on both nodes (ztunnel 8 workers on each,
#                       jet2's default until now), then ambient-check
#   ambient-check       one ztunnel and one istio-cni pod on each node and nowhere else; ztunnel's workers;
#                       each node's CNI files
#   ambient-restore     back to the sidecar install (istio.yaml); what istio-cni left on each node is removed
#   cilium-install      Cilium 1.20.4 chained after flannel on both nodes: cilium-values.yaml with its jet2
#                       selectors replaced by the node label, then CILIUM_EXTRA and CILIUM_OVERLAY; cilium-check
#   cilium-check        one agent and one cilium-envoy on each node and nowhere else; devices; Envoy's workers
#   cilium-restore      uninstall; what the agent left on each node is removed, and each node's state is
#                       compared with the one saved before the install (STATE/before-<node>.txt)
# Environment: HELPERS (sudo2, j1, .pw: lib2n.sh), CHART (the Cilium chart tgz), STATE (a directory),
# AMB_IOP (another IstioOperator file), CILIUM_EXTRA / CILIUM_OVERLAY (values files, as cilium.sh).
#
# The Cilium datapath is attached to no host device on either node ("devices" matches none, cilium-values.yaml),
# so nothing of Cilium sits on the nodes' network devices (BlueField PF0 on both). That also means no
# transparent encryption between the nodes: WireGuard and IPsec need programs on those devices.
set -euo pipefail
OV=$(cd "$(dirname "$0")" && pwd)
. "$OV/lib2n.sh"
ISTIOCTL=${ISTIOCTL:-$HOME/istio/istioctl}
LABEL=meshbench

one_per_node() {    # one_per_node NAMESPACE SELECTOR: the selected pods run once on each measured node, nowhere else
    kubectl -n "$1" get pods -l "$2" -o json | python3 -c '
import json, sys
a, b, sel = sys.argv[1:4]
on = sorted(p["spec"].get("nodeName") or "?" for p in json.load(sys.stdin)["items"])
ok = on == sorted([a, b])
print(f"placement {sel}: {on}", "ok" if ok else f"WRONG, want one on {a} and one on {b}")
sys.exit(0 if ok else 1)' "$NODE_A" "$NODE_B" "$2"
}

case ${1:-ambient-check} in
label)   kubectl label --overwrite node "$NODE_A" "$NODE_B" $LABEL=1 ;;
unlabel) kubectl label node "$NODE_A" "$NODE_B" $LABEL- ;;
ambient-install)
    "$ISTIOCTL" install -y -f "${AMB_IOP:-$OV/istio-ambient-2n.yaml}"
    kubectl -n istio-system rollout status ds/istio-cni-node --timeout=300s
    kubectl -n istio-system rollout status ds/ztunnel --timeout=300s
    bash "$0" ambient-check ;;
ambient-check)
    kubectl -n istio-system get pods -o wide
    one_per_node istio-system app=ztunnel
    one_per_node istio-system k8s-app=istio-cni-node
    for zt in $(kubectl -n istio-system get pods -l app=ztunnel -o jsonpath='{range .items[*]}{.metadata.name}@{.spec.nodeName}{"\n"}{end}'); do
        echo "ztunnel $zt: $(kubectl get --raw "/api/v1/namespaces/istio-system/pods/${zt%@*}:15020/proxy/metrics" | grep -E '^tokio_num_workers' || echo 'no tokio_num_workers metric')"
    done
    for n in "$NODE_A" "$NODE_B"; do on_node "$n" netd; done ;;
ambient-restore)
    "$ISTIOCTL" install -y -f "$OV/istio.yaml"
    kubectl -n istio-system delete ds ztunnel istio-cni-node --ignore-not-found --wait=true
    kubectl -n istio-system wait --for=delete pod -l app=ztunnel --timeout=120s 2>/dev/null || true
    kubectl -n istio-system wait --for=delete pod -l k8s-app=istio-cni-node --timeout=120s 2>/dev/null || true
    kubectl -n istio-system get pods -o wide
    echo "injector cni: $(kubectl -n istio-system get cm istio-sidecar-injector -o jsonpath='{.data.values}' | python3 -c 'import json,sys; print(json.load(sys.stdin).get("pilot", {}).get("cni"))')"
    for n in "$NODE_A" "$NODE_B"; do on_node "$n" clean-ambient; done ;;
cilium-install)
    CHART=${CHART:?cilium chart tgz}; STATE=${STATE:?dir for the pre-install state}
    mkdir -p "$STATE"
    for n in "$NODE_A" "$NODE_B"; do
        [ -e "$STATE/before-$n.txt" ] || on_node "$n" state "$(dev_of "$n")" > "$STATE/before-$n.txt"
    done
    kubectl apply -f "$OV/cilium-cni.yaml"
    # cilium-values.yaml with the agent and cilium-envoy on the labelled nodes instead of jet2 (a later values
    # file cannot remove the hostname selector, so the file is rewritten; the result is kept in STATE)
    python3 -c '
import sys, yaml
v = yaml.safe_load(open(sys.argv[1]))
v["nodeSelector"] = v["envoy"]["nodeSelector"] = {sys.argv[3]: "1"}
v.get("encryption", {}).get("ztunnel", {}).pop("nodeSelector", None)
yaml.safe_dump(v, open(sys.argv[2], "w"), sort_keys=False)' "$OV/cilium-values.yaml" "$STATE/cilium-values-2n.yaml" $LABEL
    helm upgrade --install cilium "$CHART" --namespace kube-system -f "$STATE/cilium-values-2n.yaml" \
        ${CILIUM_EXTRA:+-f "$CILIUM_EXTRA"} ${CILIUM_OVERLAY:+-f "$CILIUM_OVERLAY"} --wait --timeout 10m
    kubectl -n kube-system rollout status ds/cilium --timeout=300s
    kubectl -n kube-system rollout status ds/cilium-envoy --timeout=300s
    bash "$0" cilium-check ;;
cilium-check)
    kubectl -n kube-system get pods -o wide | grep -E 'NAME|cilium'
    one_per_node kube-system k8s-app=cilium
    one_per_node kube-system k8s-app=cilium-envoy
    for p in $(kubectl -n kube-system get pods -l k8s-app=cilium -o jsonpath='{range .items[*]}{.metadata.name}@{.spec.nodeName}{"\n"}{end}'); do
        echo "cilium $p: $(kubectl -n kube-system exec "${p%@*}" -c cilium-agent -- cilium-dbg status 2>/dev/null | grep -iE 'devices|kubeproxyreplacement|routing|cni chaining|encryption' | tr -s ' ' | tr '\n' ';')"
    done
    for n in "$NODE_A" "$NODE_B"; do
        on_node "$n" netd
        on_node "$n" envoy
        on_node "$n" state "$(dev_of "$n")" | sed -n "/^== $(dev_of "$n") tc/,/^== iptables/p" | grep -v '^== iptables' | tr '\n' ' ' | sed "s/^/$n /"; echo
    done ;;
cilium-restore)
    STATE=${STATE:?dir with the pre-install state}
    helm uninstall cilium --namespace kube-system --wait --timeout 5m || true
    kubectl -n kube-system delete cm cni-configuration --ignore-not-found
    kubectl -n kube-system wait --for=delete pod -l k8s-app=cilium --timeout=120s 2>/dev/null || true
    kubectl -n kube-system wait --for=delete pod -l k8s-app=cilium-envoy --timeout=120s 2>/dev/null || true
    kubectl delete ciliumnode "$NODE_A" "$NODE_B" --ignore-not-found
    for n in "$NODE_A" "$NODE_B"; do
        dev=$(dev_of "$n")
        had=0; sed -n "/^== $dev tc/,/^== $dev bpf/p" "$STATE/before-$n.txt" | grep -q filter && had=1
        on_node "$n" clean-cilium "$dev" "$had"
        on_node "$n" state "$dev" > "$STATE/after-$n.txt"
        echo "$n state, before vs after: $(diff "$STATE/before-$n.txt" "$STATE/after-$n.txt" >/dev/null && echo same || diff "$STATE/before-$n.txt" "$STATE/after-$n.txt" | tr '\n' ' ')"
        echo "$n pods with an IP of Cilium's (10.251.0.0/16): [$(kubectl get pods -A --field-selector spec.nodeName="$n" \
            -o jsonpath='{range .items[*]}{.metadata.namespace}/{.metadata.name} {.status.podIP}{"\n"}{end}' | awk '$2 ~ /^10\.251\./' | tr '\n' ' ')]"
    done ;;
*) echo "mesh2n.sh: unknown command $1" >&2; exit 2 ;;
esac
