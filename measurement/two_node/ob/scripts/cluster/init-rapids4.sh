#!/usr/bin/env bash
# Run locally on a prepared rapids4. This initializes a new cluster, not a migration.
set -euo pipefail
config_dir=$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")" && pwd)
if [[ ${1:-} != --init ]]; then
    echo 'Usage: sudo bash init-rapids4.sh --init (on rapids4 with kubeadm/kubelet/containerd installed)' >&2
    exit 2
fi
[[ $(hostname -s) == rapids4 ]] || { echo 'Must run on rapids4' >&2; exit 1; }
[[ $EUID == 0 ]] || { echo 'Must run as root' >&2; exit 1; }
[[ $(kubeadm version -o short) == v1.34.11 ]] || { echo 'Requires kubeadm v1.34.11' >&2; exit 1; }
# Never reset, overwrite, or implicitly reuse an existing cluster or etcd store.
for existing in /etc/kubernetes/admin.conf /etc/kubernetes/kubelet.conf /etc/kubernetes/manifests/kube-apiserver.yaml /var/lib/etcd/member; do
    [[ ! -e $existing ]] || { echo "Existing cluster state: $existing; no changes made" >&2; exit 1; }
done
kubeadm config validate --config "$config_dir/rapids4-kubeadm.yaml"
kubeadm init --config "$config_dir/rapids4-kubeadm.yaml" --skip-token-print
echo 'Control plane initialized on rapids4. Install the matching CNI, then join jet1/jet2 as workers.'
echo 'Generate a short-lived worker join command with: sudo kubeadm token create --ttl 30m --print-join-command'
echo 'Configure the sweep account kubeconfig at <loadgen_home>/.kube/config on rapids4 (see ../dpumesh/accounts.json).'
echo 'For inter-node OB, check PF0 on both workers using cluster/configure-network.py.'
echo 'Worker membership alone does not select the high-speed Cilium underlay.'
