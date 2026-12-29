#!/bin/bash
# Installs DPUMesh on a Kubernetes cluster with Linkerd, or updates it. Run on one of the hosts, by
# someone who administers the cluster, with cluster.conf beside it.
#
#   install.sh           prints a checklist and, when nothing is missing, installs
#   install.sh --check   the checklist only
#   install.sh --remove  takes DPUMesh away again, and the DPUs out of the cluster
#
# Run it again after a failure or a change of cluster.conf: what is there already stays.
set -euo pipefail
here=$(cd "$(dirname "$0")" && pwd)
scripts=$here/scripts
cd "$here/.."
[ -f "$here/cluster.conf" ] || { echo "copy deploy/cluster.conf.example to deploy/cluster.conf and fill it in" >&2; exit 2; }
source "$here/cluster.conf"
images=build/images/names.yaml

each_host() { # <function>: calls it with the fields of every line, and the DPU's node name
    local host address pf dpu_address dpu_ip
    while read -r host address pf dpu_address dpu_ip <&3; do
        [[ -z $host || $host == \#* ]] || "$1" "$host" "$address" "$pf" "$dpu_address" "$dpu_ip" "$host-dpu"
    done 3<<<"$HOSTS"
}
run_on() { # <ssh address or local> <command>
    if [ "$1" = local ]; then bash -c "$2"
    else ssh -o BatchMode=yes -o ConnectTimeout=10 "$1" "$2"; fi
}
declare -A passwords=() # what sudo asks for, by address. Only here, and never on a command line
pipe_as_root() { # <ssh address or local> <command>, which reads this function's input
    local command
    command="bash -c $(printf %q "$2")"
    if [ -z "${passwords[$1]:-}" ]; then run_on "$1" "sudo -n $command"
    else { printf '%s\n' "${passwords[$1]}"; cat; } | run_on "$1" "sudo -k -S -p '' $command"; fi
}
as_root() { pipe_as_root "$@" </dev/null; }
last_password=
ask_password() { # <ssh address or local>, if sudo needs one there and the last one given is not it
    as_root "$1" true 2>/dev/null || run_on "$1" true </dev/null 2>/dev/null || return 0 # the checklist tells
    until as_root "$1" true 2>/dev/null; do
        if [ -z "$last_password" ] || [ -n "${passwords[$1]:-}" ]; then
            read -rsp "Password of sudo on $1: " last_password 2>/dev/tty </dev/tty || return 0
            echo
        fi
        passwords[$1]=$last_password
    done
}
ask_passwords() {
    ask_password "$2"
    ask_password "$4"
}
is_node() { kubectl get node "$1" >/dev/null 2>&1; }

# ---- The checklist

missing=0
check() { # <what has to be> <command...>
    if "${@:2}" >/dev/null 2>&1; then echo "  [ok] $1"
    else
        echo "  [  ] $1"
        missing=$((missing + 1))
    fi
}
has_programs() { command -v docker helm kubectl make gcc git ssh && docker info; }
doca_version() { # <ssh address>
    run_on "$1" 'basename "$(readlink -f /opt/mellanox/doca/lib/*/libdoca_common.so.2)"'
}
has_same_doca() { [ "$(doca_version "$1")" = "$(doca_version local)" ]; }
has_dra() { kubectl get --raw /apis/resource.k8s.io/v1; }
owns_device_class() { # nobody else's DPUMesh is in this cluster
    local owner
    owner=$(kubectl get deviceclass sf.dpumesh.io --ignore-not-found \
        -o jsonpath='{.metadata.name}/{.metadata.annotations.meta\.helm\.sh/release-namespace}')
    [ -z "$owner" ] || [ "$owner" = "sf.dpumesh.io/$NAMESPACE" ]
}
firmware_setting() { # <host's address> <PF> <name>: its value since the last boot
    as_root "$1" "mlxconfig -d $2 -e q $3" | awk -v name="$3" '$0 ~ name { print $(NF - 1) }'
}
can_run_kubelet() { # <ssh address>: one of the cluster's minor version, or a way to get it
    as_root "$1" "systemctl is-active containerd && { [[ \$(kubelet --version) == *' ${kubernetes_version%.*}.'* ]] ||
        curl -fsSL --max-time 10 https://dl.k8s.io/release/$kubernetes_version/bin/linux/arm64/kubelet.sha256; }"
}
can_join() { # <ssh address>: it is in no other cluster and reaches this one
    as_root "$1" "{ [ ! -e /etc/kubernetes/kubelet.conf ] || grep -q 'server: https://$api_server\$' /etc/kubernetes/kubelet.conf; } &&
        curl -sk --max-time 10 https://$api_server/healthz"
}
can_build() { ssh -o BatchMode=yes "$1" 'PATH=$HOME/.cargo/bin:$PATH && command -v cargo meson ninja'; }
has_address() { # <ssh address> <address>, with several hosts on an SF, which can do RDMA
    local interface
    interface=$(run_on "$1" "ip -br -4 address" | awk -v address="$2" 'index(" " $0, " " address "/") { print $1 }')
    [ -n "$interface" ] && { [ "$host_count" = 1 ] || run_on "$1" "test -e /sys/class/net/${interface%@*}/device/sfnum"; }
}
card() { # <ssh address or local> <PF>: a number that the host and the DPU read alike
    run_on "$1" "cat /sys/bus/pci/devices/$2/infiniband/*/sys_image_guid"
}
is_dpu_of() { # <ssh address of a DPU> <host's address> <the host's PF>
    [ "$(card "$1" "0000:03:00.${3##*.}")" = "$(card "$2" "$3")" ]
}
has_only_own_sfs() { # <host's address> <PF>: create-sfs.sh numbers them from 100, with these MACs
    run_on "$1" "for sf in /sys/bus/pci/devices/$2/mlx5_core.sf.*; do
        [ -e \$sf ] || continue
        number=\$(cat \$sf/sfnum) mac=\$(cat \$sf/net/*/address 2>/dev/null)
        [ \$number -ge 100 ] && [ \$number -lt 164 ] && [[ \${mac:-02:d0:} == 02:d0:* ]] || exit 1
    done"
}
reaches_dpus() { run_on "$1" "for dpu in $dpu_ips; do ping -c 1 -W 2 \$dpu || exit 1; done"; }
check_host() {
    local host=$1 address=$2 pf=$3 dpu_address=$4 dpu_ip=$5 dpu=$6
    echo "$host"
    check "is a node of the cluster" is_node "$host"
    check "ssh with a key, and sudo" as_root "$address" true
    check "x86-64, with containerd" run_on "$address" '[ "$(uname -m)" = x86_64 ] && systemctl is-active containerd'
    check "DOCA of the same version as here" has_same_doca "$address"
    check "has the PF $pf" card "$address" "$pf"
    check "no SFs of others on that PF: DPUMesh gives all of them to Pods" has_only_own_sfs "$address" "$pf"
    check "reaches its DPU at $local_address, the BlueField's default" run_on "$address" "</dev/tcp/$local_address/22"
    check "BlueField firmware: PF_TOTAL_SF is $SFS or more" test "$(firmware_setting "$address" "$pf" PF_TOTAL_SF 2>/dev/null)" -ge "$SFS"
    check "BlueField firmware: PF_SF_BAR_SIZE is set" test "$(firmware_setting "$address" "$pf" PF_SF_BAR_SIZE 2>/dev/null)" -gt 0
    echo "$dpu"
    check "ssh with a key, and sudo" as_root "$dpu_address" true
    check "DOCA of the same version as here" has_same_doca "$dpu_address"
    check "is the DPU of $pf in $host" is_dpu_of "$dpu_address" "$address" "$pf"
    check "has the address $dpu_ip$on_sf" has_address "$dpu_address" "$dpu_ip"
    [ "$host_count" = 1 ] || check "reaches the DPUs at$dpu_ips" reaches_dpus "$dpu_address"
    if ! is_node "$dpu"; then
        check "containerd, and kubelet ${kubernetes_version%.*} or the internet to get it" can_run_kubelet "$dpu_address"
        check "is in no other cluster, and reaches $api_server" can_join "$dpu_address"
    fi
}
has_valid_hosts() { [ "$host_count" -ge 1 ] && [ "$host_count" -le 4 ] && [ -z "$(tr ' ' '\n' <<<"$host_names" | sort | uniq -d)" ]; }
checklist() {
    echo "This machine"
    check "docker, helm, kubectl, make, gcc, git" has_programs
    check "DOCA" pkg-config --exists doca-comch
    check "kubeadm, to let a DPU join" command -v kubeadm
    echo "Cluster $(kubectl config view --minify -o jsonpath='{.clusters[0].cluster.server}')"
    check "made with kubeadm" test -n "$api_server"
    check "you administer it" kubectl auth can-i '*' '*' --all-namespaces
    check "Kubernetes 1.34 or later, with dynamic resource allocation" has_dra
    check "Linkerd in the namespace $LINKERD_NAMESPACE" kubectl -n "$LINKERD_NAMESPACE" get configmap linkerd-config linkerd-identity-trust-roots
    check "no other DPUMesh" owns_device_class
    echo "cluster.conf"
    check "1 to 4 hosts, as many as a proxy is built for, each on one line" has_valid_hosts
    check "SFS is 1 to 64, as many as a proxy serves" test "$SFS" -ge 1 -a "$SFS" -le 64
    check "WORKERS is 1 to 16" test "$WORKERS" -ge 1 -a "$WORKERS" -le 16
    each_host check_host
    echo "$first_dpu, where the proxy is built"
    check "cargo, meson, ninja" can_build "$first_dpu"
}

# ---- The steps

step() { echo; echo "== $*"; }

create_keys() ( # once. The private ones go into a Secret that only the controller mounts
    kubectl get namespace "$NAMESPACE" >/dev/null 2>&1 || kubectl create namespace "$NAMESPACE"
    ! kubectl -n "$NAMESPACE" get secret dpumesh-keys >/dev/null 2>&1 || { echo "there already"; exit 0; }
    kit=$(mktemp -d)
    trap 'rm -rf "$kit"' EXIT
    KIT=$kit DAYS=3650 "$scripts/create-keys.sh" >/dev/null
    kubectl -n "$NAMESPACE" delete configmap dpumesh-public-keys --ignore-not-found
    kubectl -n "$NAMESPACE" create configmap dpumesh-public-keys \
        --from-file="$kit/pki/ca.crt" --from-file="$kit/controller-pub/sf1.key"
    kubectl -n "$NAMESPACE" create secret generic dpumesh-keys --from-file="$kit/pki/ca.key" \
        --from-file="$kit/controller-keys/sf1.key" --from-file=signing-active="$kit/controller-keys/active" \
        --from-file="$kit/feed-keys/feed1.key" --from-file=feed-active="$kit/feed-keys/active"
)

image_of() { awk -v key="$1:" '$1 == key { print $2 }' "$images"; }
send_image() { # <ssh address> <image>
    ! grep -qx "docker.io/library/$2" <<<"$(as_root "$1" "ctr -n k8s.io images ls -q")" || return 0
    docker save "$2" | pipe_as_root "$1" "ctr -n k8s.io images import -" >/dev/null
    echo "  $2 to $1"
}
send_images() {
    send_image "$2" "$(image_of controller)"
    send_image "$2" "$(image_of host)"
    send_image "$4" "$(image_of dpu)"
}

on_dpu() { # <ssh address> <arguments of setup-dpu.sh>
    tar -C "$scripts" -c setup-dpu.sh create-sfs.sh | pipe_as_root "$1" "mkdir -p /run/dpumesh-setup && tar -xC /run/dpumesh-setup"
    as_root "$1" "bash /run/dpumesh-setup/setup-dpu.sh ${*:2}"
}
setup_dpu() {
    local pf=$3 dpu_address=$4 dpu_ip=$5 dpu=$6 token hash
    on_dpu "$dpu_address" sfs "${pf##*.}" "$SFS"
    is_node "$dpu" || {
        # kubeadm join <address> --token <token> --discovery-token-ca-cert-hash <hash>
        read -r _ _ _ _ token _ hash <<<"$(kubeadm token create --ttl 15m --print-join-command)"
        on_dpu "$dpu_address" join "$dpu" "$dpu_ip" "$kubernetes_version" "$api_server" "$token" "$hash"
    }
    kubectl wait --for=create --timeout=60s "node/$dpu" >/dev/null
    kubectl taint node "$dpu" dpumesh.io/dpu=true:NoSchedule --overwrite
}
label_nodes() { # starts the Pods on them, so it comes after the chart
    kubectl label node "$1" dpumesh.io/host=true --overwrite
    kubectl label node "$6" dpumesh.io/dpu=true --overwrite
}

node_pool_revision() { # one more than the cluster's when the number of workers is another
    local workers revision
    IFS=, read -r _ _ workers revision _ <<<"$(kubectl -n "$NAMESPACE" get configmap dpumesh-nodes --ignore-not-found -o jsonpath='{.data.node-pools}')" || true
    [ "${workers:-$WORKERS}" = "$WORKERS" ] || revision=$((revision + 1))
    echo "${revision:-1}"
}
print_node() { echo "- {host: '$1', hostPF: '$3', dpu: '$6', dpuAddress: $5}"; }
install_chart() {
    helm upgrade --install dpumesh "$scripts/chart" --namespace "$NAMESPACE" --values "$images" --values <(
        echo "nodes:"
        each_host print_node
        echo "sfsPerHost: $SFS"
        echo "workers: $WORKERS"
        echo "cpus: '$CPUS'"
        echo "proxySettings:"
        for setting in ${PROXY_SETTINGS:-}; do echo "  ${setting%%=*}: '${setting#*=}'"; done
        echo "nodePoolRevision: $(node_pool_revision)"
        echo "linkerdNamespace: $LINKERD_NAMESPACE"
    ) >/dev/null
}

wait_dpu() { # until the proxy serves; and whether it is still that of an earlier installation
    local dpu=$6 pod newest
    for _ in $(seq 60); do
        pod=$(kubectl -n "$NAMESPACE" get pod -l app=dpumesh-dpu --field-selector "spec.nodeName=$dpu" -o name)
        [ -z "$pod" ] || break
        sleep 1
    done
    kubectl -n "$NAMESPACE" wait --for=condition=Ready --timeout=300s "$pod"
    newest=$(kubectl -n "$NAMESPACE" get controllerrevisions -l app=dpumesh-dpu --sort-by=.revision \
        -o jsonpath='{.items[-1:].metadata.labels.controller-revision-hash}')
    [ "$(kubectl -n "$NAMESPACE" get "$pod" -o jsonpath='{.metadata.labels.controller-revision-hash}')" = "$newest" ] ||
        echo "  $dpu still runs the previous proxy. To change it, which restarts the applications connected to it:
  kubectl -n $NAMESPACE delete $pod"
}

remove_dpu() {
    kubectl delete node "$6" --ignore-not-found
    on_dpu "$4" leave
    kubectl label node "$1" dpumesh.io/host-
    as_root "$2" "rm -rf /var/lib/dpumesh"
}
remove() {
    helm uninstall dpumesh --namespace "$NAMESPACE" --ignore-not-found --wait
    kubectl -n "$NAMESPACE" delete secret/dpumesh-keys configmap/dpumesh-public-keys --ignore-not-found
    each_host remove_dpu
}

# ----

each_host ask_passwords
[ "${1:-}" != --remove ] || { remove; exit; }

first_dpu='' host_count=0 host_names='' dpu_ips=''
note_host() {
    first_dpu=${first_dpu:-$4}
    host_count=$((host_count + 1))
    host_names+=" $1"
    dpu_ips+=" $5"
}
each_host note_host
[ "$host_count" -le 1 ] && on_sf='' || on_sf=', on an SF'
local_address=$(sed -n 's/^localAddress: \(.*\):.*/\1/p' "$scripts/chart/values.yaml")
kubernetes_version=$(kubectl get --raw /version | sed -n 's/.*"gitVersion": "\([^"]*\)".*/\1/p')
# The address the cluster itself announces; the one in the kubeconfig may be good only here.
api_server=$(kubectl -n kube-public get configmap cluster-info --ignore-not-found -o jsonpath='{.data.kubeconfig}' | sed -n 's,.*server: https://,,p')
checklist
echo
[ "$missing" = 0 ] || { echo "$missing missing. Nothing was changed."; exit 1; }
[ "${1:-}" != --check ] || exit 0

step "Keys"
create_keys
step "Images"
"$scripts/build-images.sh" "$first_dpu"
each_host send_images
step "DPUs: SFs, and nodes of the cluster"
each_host setup_dpu
step "Controller, DRA driver and proxy"
install_chart
each_host label_nodes
kubectl -n "$NAMESPACE" rollout status --timeout=300s deployment/dpumesh-controller
kubectl -n "$NAMESPACE" rollout status --timeout=300s daemonset/dpumesh-driver
each_host wait_dpu
echo
echo "DPUMesh is installed. Pods ask for an SF of the DeviceClass sf.dpumesh.io (deploy/README.md)."
