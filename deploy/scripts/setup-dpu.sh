#!/bin/bash
# On a DPU, as root; install.sh runs it. Makes the host's SFs, now and at every start of the
# DPU, and the DPU a node of the cluster, unless it is one.
#
#   setup-dpu.sh sfs <PF index> <count>
#   setup-dpu.sh join <node name> <address> <kubernetes version> <API server> <token> <CA hash>
#   setup-dpu.sh leave    the way back
#
# The kubelet a BlueField comes with runs without a cluster. Its unit stays as it is; a drop-in
# goes before it.
set -euo pipefail
drop_in=/etc/systemd/system/kubelet.service.d/99-dpumesh-cluster.conf
programs=/usr/local/lib/dpumesh
kubelet_config=/var/lib/kubelet/config.yaml

sfs() {
    install -D "$(dirname "$0")/create-sfs.sh" "$programs/create-sfs.sh"
    cat >/etc/systemd/system/dpumesh-sfs.service <<UNIT
[Unit]
Description=The host's SFs of DPUMesh, one for each Pod
# The proxy reads them once, when it starts.
After=openibd.service network-pre.target
Before=kubelet.service

[Service]
Type=oneshot
RemainAfterExit=yes
ExecStart=$programs/create-sfs.sh -p $1 -s $2 -o 100 -R

[Install]
WantedBy=multi-user.target
UNIT
    systemctl daemon-reload
    systemctl enable --quiet dpumesh-sfs.service
    systemctl restart dpumesh-sfs.service
}

installed_version() { # <program>
    case $1 in
    kubelet) kubelet --version 2>/dev/null | cut -d' ' -f2 ;;
    kubeadm) kubeadm version -o short 2>/dev/null ;;
    esac
}
install_kubernetes() { # <version>: kubelet and kubeadm, unless the DPU's are of that minor version
    local program
    mkdir -p "$programs/bin"
    for program in kubelet kubeadm; do
        if [[ $(installed_version "$program") == "${1%.*}".* ]]; then
            ln -sf "$(command -v "$program")" "$programs/bin/$program"
            continue
        fi
        curl -fsSL --retry 3 -o "$programs/bin/$program.new" "https://dl.k8s.io/release/$1/bin/linux/arm64/$program"
        echo "$(curl -fsSL "https://dl.k8s.io/release/$1/bin/linux/arm64/$program.sha256")  $programs/bin/$program.new" | sha256sum -c --quiet
        chmod 755 "$programs/bin/$program.new"
        mv "$programs/bin/$program.new" "$programs/bin/$program"
    done
}

join() {
    # What an attempt that failed left. install.sh has checked that it was for this cluster.
    if grep -qs "$programs" "$drop_in"; then "$programs/bin/kubeadm" reset --force; fi
    install_kubernetes "$3"
    # What Kubernetes asks of any node.
    echo br_netfilter >/etc/modules-load.d/dpumesh.conf
    modprobe br_netfilter
    printf '%s\n' net.ipv4.ip_forward=1 net.bridge.bridge-nf-call-iptables=1 >/etc/sysctl.d/99-dpumesh.conf
    sysctl -q -p /etc/sysctl.d/99-dpumesh.conf

    systemctl stop kubelet
    [ ! -e "$kubelet_config" ] || [ -e "$programs/kubelet-config.yaml" ] || mv "$kubelet_config" "$programs/kubelet-config.yaml"
    install -d "$(dirname "$drop_in")"
    cat >"$drop_in" <<UNIT
[Service]
EnvironmentFile=-/var/lib/kubelet/kubeadm-flags.env
ExecStart=
ExecStart=$programs/bin/kubelet --bootstrap-kubeconfig=/etc/kubernetes/bootstrap-kubelet.conf --kubeconfig=/etc/kubernetes/kubelet.conf --config=$kubelet_config \$KUBELET_KUBEADM_ARGS
UNIT
    systemctl daemon-reload
    systemctl enable --quiet kubelet

    config=$(mktemp)
    trap 'rm -f "$config"' EXIT
    cat >"$config" <<CONFIG
apiVersion: kubeadm.k8s.io/v1beta4
kind: JoinConfiguration
discovery:
  bootstrapToken: {apiServerEndpoint: "$4", token: "$5", caCertHashes: ["$6"]}
nodeRegistration:
  name: "$1"
  taints: [{key: dpumesh.io/dpu, value: "true", effect: NoSchedule}] # no ordinary Pods
  kubeletExtraArgs:
  - {name: node-ip, value: "$2"}
  - {name: pod-manifest-path, value: /etc/kubelet.d} # NVIDIA's own services, which run already
CONFIG
    "$programs/bin/kubeadm" join --config "$config"
}

leave() { # the SFs stay, and until the DPU restarts the iptables rules of kube-proxy and the CNI
    "$programs/bin/kubeadm" reset --force
    systemctl disable --quiet dpumesh-sfs.service
    rm -f "$drop_in" /etc/systemd/system/dpumesh-sfs.service /etc/modules-load.d/dpumesh.conf /etc/sysctl.d/99-dpumesh.conf
    [ ! -e "$programs/kubelet-config.yaml" ] || mv "$programs/kubelet-config.yaml" "$kubelet_config"
    rm -rf "$programs" /var/lib/dpumesh
    systemctl daemon-reload
    systemctl restart kubelet
}

case ${1:-} in
sfs | join | leave) "$@" ;;
*) echo "usage: setup-dpu.sh sfs|join|leave <arguments>" >&2; exit 2 ;;
esac
