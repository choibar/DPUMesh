#!/bin/bash
# dpumeshd.sh up|down|status <jet1|jet2> (nodpainter-20261208, from jet2): the node's host agent, node/dpumeshd.py of the
# measured tree, as root on that host: the kubelet device plugin dpumesh.io/channel (one channel per pod; the allocation
# gives the pod the registration socket), the kernel-evidence check that seals each pod's session (a pod is named by the
# kubelet's pod-resources and its cgroup, nothing it sends), the controller client (feeds over mTLS from rapids4) and the
# relay of those feeds to its DPU's feed receiver. Ports and runtime dir of this set (local control 4796, feeds 4798, scope
# 28099, /run/nodpainter): jet2 also runs an older dpumeshd (/opt/dpumesh, defaults 4791/4788 and /run/dpumesh).
set -euo pipefail
N=$(cd "$(dirname "$0")" && pwd)
cmd=${1:?up|down|status} n=${2:?jet1|jet2}
case $n in
jet1) KIT=/home/jukebox/nodpainter/kit TREE=/home/jukebox/nodpainter/tree PY=/home/jukebox/nodpainter/venv/bin/python
      RDMA=10.78.17.2:47900 NK=node-jet1 KK=jet1 ;;
jet2) KIT=$N/kit TREE=/home/jukebox/DPUMesh-nodpainter PY=/home/jukebox/sf-identity-kit/venv/bin/python
      RDMA=10.78.17.1:47900 NK=node-jet2 KK=jet2 ;;
*) echo "node jet1|jet2" >&2; exit 2 ;;
esac
RUN=/run/nodpainter
case $cmd in
up)
    "$N/on" -s $n "mkdir -p $RUN; [ -s $RUN/dpumeshd.pid ] && kill \$(cat $RUN/dpumeshd.pid) 2>/dev/null; sleep 1; cd $TREE;
        setsid nohup $PY -m node.dpumeshd --node-name $n --native-channels --slots 4 --runtime-dir $RUN \
          --controller-url https://10.200.0.4:18443 --controller-ca $KIT/pki/ca.crt \
          --controller-cert $KIT/pki/$NK.crt --controller-key $KIT/pki/$NK.key \
          --dpu-feed-host 192.168.100.2 --dpu-feed-port 4798 --node-rdma-addr $RDMA --scope-listen-port 28099 \
          --pci-addr 0b:00.1 --cluster-id nodpainter --local-control-port 4796 --local-server-name dpu.$n.dpumesh \
          --local-ca $KIT/pki/ca.crt --kube-api https://10.200.0.4:6443 --kube-ca $KIT/kube/k8s-ca.crt \
          --kube-cert $KIT/kube/$KK.crt --kube-key $KIT/kube/$KK.key > $RUN/dpumeshd.log 2>&1 < /dev/null &
        echo \$! > $RUN/dpumeshd.pid; sleep 3; kill -0 \$(cat $RUN/dpumeshd.pid) && echo \"$n dpumeshd pid \$(cat $RUN/dpumeshd.pid)\";
        tail -3 $RUN/dpumeshd.log" < /dev/null ;;
down)
    "$N/on" -s $n "[ -s $RUN/dpumeshd.pid ] && kill \$(cat $RUN/dpumeshd.pid) 2>/dev/null && echo \"$n dpumeshd stopped\"; rm -f $RUN/dpumeshd.pid" < /dev/null || true ;;
status)
    "$N/on" -s $n "kill -0 \$(cat $RUN/dpumeshd.pid 2>/dev/null) 2>/dev/null && echo \"$n dpumeshd up\" || echo \"$n dpumeshd down\"; tail -4 $RUN/dpumeshd.log 2>/dev/null" < /dev/null ;;
esac
