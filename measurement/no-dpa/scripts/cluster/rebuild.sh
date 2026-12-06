#!/bin/bash
# rebuild.sh <step> (nodpa-20261206): our jet cluster again, as it was for measurement/ (memory cluster-rebuild-20261206):
# jet2 = control plane and workload node (no taint), jet1 = worker with taint dpumesh.io/bench:NoSchedule, k8s v1.34.11
# (kubeadm, ~/k8s/kubeadm-init.yaml), flannel v0.28.9 host-gw (~/k8s/kube-flannel.yml with the 11-05 --iface args),
# kube-proxy iptables, Linkerd edge-26.8.4 (~/.linkerd2/bin/linkerd) with its control plane on jet1.
# Since 12-03/04 jet1 and jet2 were workers of rapids4's cluster (Cilium vxlan CNI); the user agreed 12-06 to take them out.
#   leave    drain and delete jet1/jet2 in rapids4's cluster (kubectl on rapids4)
#   reset    kubeadm reset on jet2 and jet1, then Cilium's leftovers (cilium.sh restore's host steps)
#   init     kubeadm init on jet2, ~/.kube/config (the old one kept as config.before-rebuild), jet2 untainted
#   flannel  the flannel manifest with the args of 11-05
#   join     jet1 joins (node IP 10.200.0.1), its taint and flannel annotation
#   linkerd  Linkerd edge-26.8.4, control plane pinned to jet1
#   check    nodes, routes, Linkerd
# HELPERS: sudo2 (root on jet2), j1 (a command on jet1), r4 (a command on rapids4), .pw (sudo password; at run time only).
set -u
H=${HELPERS:?}
N=$(cd "$(dirname "$0")/.." && pwd)
log() { echo "[$(date +%H:%M:%S)] $*"; }
sudo2() { "$H/sudo2" "$@"; }
j1() { "$H/j1" "$@"; }
r4() { "$H/r4" "$@"; }
j1sudo() { cat "$H/.pw" | j1 "sudo -S -p '' $*"; }

cilium_clean() {   # run as root on the node: what Cilium leaves after its agent is gone (cilium.sh restore, host part)
cat <<'EOF'
set -u
rm -f /etc/cni/net.d/05-cilium.conflist /opt/cni/bin/cilium-cni
for l in cilium_host cilium_net cilium_vxlan lxc_health; do ip link show $l >/dev/null 2>&1 && ip link del $l; done
for l in $(ip -br link | awk '/^lxc/{print $1}' | cut -d@ -f1); do ip link del "$l" 2>/dev/null; done
for ipt in iptables iptables-legacy; do
  command -v $ipt >/dev/null || continue
  for t in filter nat mangle raw; do
    $ipt -t $t -S 2>/dev/null | grep -- '^-A .*cilium-feeder' | sed 's/^-A/-D/' | while read -r r; do eval "$ipt -t $t $r"; done
    for ch in $($ipt -t $t -S 2>/dev/null | awk '/^-N CILIUM/{print $2}'); do $ipt -t $t -F "$ch"; done
    for ch in $($ipt -t $t -S 2>/dev/null | awk '/^-N CILIUM/{print $2}'); do $ipt -t $t -X "$ch"; done
  done
done
for p in $(ip rule | awk -F: '/lookup 200[45]/{print $1}'); do ip rule del pref "$p"; done
for t in 2004 2005; do ip route flush table $t 2>/dev/null || true; done
if ip rule | grep -q '^100:.*lookup local' && ! ip rule | grep -q '^0:.*lookup local'; then
  ip rule add pref 0 lookup local && ip rule del pref 100 lookup local; fi
for d in $(ip -br link | awk '{print $1}' | cut -d@ -f1); do
  for dir in ingress egress; do tc filter show dev "$d" $dir 2>/dev/null | grep -q cil && tc filter del dev "$d" $dir; done
done
rm -rf /sys/fs/bpf/cilium /sys/fs/bpf/tc/globals/cilium_*
awk '$2 == "/run/cilium/cgroupv2"' /proc/self/mounts | grep -q . && umount /run/cilium/cgroupv2
awk '$2 ~ "^/run/cilium(/|$)"' /proc/self/mounts | grep -q . || rm -rf /run/cilium
echo "left: links [$(ip -br link | awk '/cilium|lxc/{print $1}' | tr '\n' ' ')] iptables CILIUM [$(iptables-save | grep -c CILIUM)] bpffs [$(ls /sys/fs/bpf/tc/globals 2>/dev/null | grep -c cilium)] cni [$(ls /etc/cni/net.d | tr '\n' ' ')]"
EOF
}

case "${1:-}" in
leave)
    for n in jet1 jet2; do
        log "drain $n: $(r4 "kubectl drain $n --ignore-daemonsets --delete-emptydir-data --force --timeout=180s 2>&1 | tail -2")"
        log "delete node $n: $(r4 "kubectl delete node $n 2>&1")"
    done ;;
reset)
    log "jet2 reset: $(sudo2 kubeadm reset -f --cri-socket unix:///run/containerd/containerd.sock 2>&1 | tail -2)"
    log "jet2 cilium: $(cilium_clean | sudo2 bash 2>&1 | tail -1)"
    log "jet1 reset: $(j1sudo kubeadm reset -f --cri-socket unix:///run/containerd/containerd.sock 2>&1 | tail -2)"
    cilium_clean | j1 "cat > /tmp/cc.sh"
    log "jet1 cilium: $(cat "$H/.pw" | j1 "sudo -S -p '' bash /tmp/cc.sh; rm -f /tmp/cc.sh" 2>&1 | tail -1)" ;;
init)
    log "init: $(sudo2 kubeadm init --config "$HOME/k8s/kubeadm-init.yaml" 2>&1 | tail -3 | tr '\n' ' ')"
    [ -e ~/.kube/config.before-rebuild ] || cp ~/.kube/config ~/.kube/config.before-rebuild
    sudo2 cat /etc/kubernetes/admin.conf > ~/.kube/config && chmod 600 ~/.kube/config
    kubectl taint nodes jet2 node-role.kubernetes.io/control-plane:NoSchedule- 2>&1 | tail -1
    log "jet2: $(kubectl get node jet2 --no-headers 2>&1)" ;;
flannel)
    # 11-05: flannel tries 10.200.0.1 (jet1's fabric address) first, then the interface names
    sed 's|        - --iface=ens4f0np0|        - --iface=10.200.0.1\n        - --iface=ens4f0np0\n        - --iface=enp3s0f0s0|' \
        "$HOME/k8s/kube-flannel.yml" > "$N/cluster/kube-flannel.applied.yml"
    kubectl apply -f "$N/cluster/kube-flannel.applied.yml" 2>&1 | tail -2
    kubectl -n kube-flannel patch ds kube-flannel-ds -p '{"spec":{"updateStrategy":{"type":"OnDelete"}}}' 2>&1 | tail -1 ;;
join)
    # node IP on the fabric (as before: kubelet --node-ip=10.200.0.1), before the join registers the node
    j1sudo "sh -c 'echo KUBELET_EXTRA_ARGS=--node-ip=10.200.0.1 > /etc/default/kubelet'" 2>&1 | tail -1
    cmd=$(sudo2 kubeadm token create --print-join-command 2>/dev/null)
    log "jet1 join: $(j1sudo "$cmd --cri-socket unix:///run/containerd/containerd.sock --node-name jet1" 2>&1 | tail -2 | tr '\n' ' ')"
    kubectl annotate node jet1 flannel.alpha.coreos.com/node-public-ip=10.200.0.1 --overwrite 2>&1 | tail -1
    kubectl taint nodes jet1 dpumesh.io/bench=:NoSchedule --overwrite 2>&1 | tail -1
    log "nodes: $(kubectl get nodes -o wide --no-headers | awk '{print $1, $2, $6}' | tr '\n' ';')" ;;
linkerd)
    L=$HOME/.linkerd2/bin/linkerd
    $L install --crds | kubectl apply -f - 2>&1 | tail -1
    $L install | kubectl apply -f - 2>&1 | tail -1
    for d in linkerd-destination linkerd-identity linkerd-proxy-injector; do
        kubectl -n linkerd patch deploy $d --type merge -p '{"spec":{"template":{"spec":{"nodeSelector":{"kubernetes.io/hostname":"jet1"},"tolerations":[{"key":"dpumesh.io/bench","operator":"Exists","effect":"NoSchedule"}]}}}}' 2>&1 | tail -1
    done
    kubectl -n linkerd rollout status deploy --timeout=300s 2>&1 | tail -3 ;;
check)
    kubectl get nodes -o wide
    kubectl -n linkerd get pods -o wide
    kubectl get pods -A -o wide | grep -v -E "Running|Completed" | head
    log "jet2 routes: $(ip route | grep 10.244 | tr '\n' ';')"
    log "jet1 routes: $(j1 "ip route | grep 10.244" | tr '\n' ';')"
    "$HOME/.linkerd2/bin/linkerd" check 2>&1 | tail -5 ;;
*) sed -n 2,16p "$0"; exit 2 ;;
esac
