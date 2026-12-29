#!/bin/bash
# controller.sh up | down | status (nodpainter-20261208, run on jet2): the DPUMesh controller on rapids4 (the user: the
# control plane on rapids4), as jukebox, from ~/nodpainter-cp there: controller/dpumesh_controller.py of the measured tree,
# this set's kit (signing key, feed key, controller certificate, CA, nodes, node-pools), a 24 h token of the ServiceAccount
# jukebox-cp/nodpainter-controller (cluster/controller-rbac.yaml: read pods, services, endpointslices). It publishes the
# signed topology every second when the cluster changed and serves the feeds to each node's dpumeshd over mTLS on
# 10.200.0.4:18443.
set -euo pipefail
N=$(cd "$(dirname "$0")" && pwd)
ON=$N/on KIT=$N/kit TREE=${TREE:-/home/jukebox/DPUMesh-nodpainter}
R=nodpainter-cp IP=10.200.0.4 PORT=18443
case "${1:-}" in
up)
    "$ON" rapids4 "mkdir -p $R/kit/pki $R/kit/controller-keys $R/kit/feed-keys $R/run && chmod 700 $R $R/kit" < /dev/null
    tar -C "$KIT" -cf - pki/ca.crt pki/controller.crt pki/controller.key controller-keys feed-keys nodes node-pools |
        "$ON" rapids4 "tar -C $R/kit -xf -"
    "$ON" rapids4 "cat > $R/dpumesh_controller.py" < "$TREE/controller/dpumesh_controller.py"
    kubectl -n jukebox-cp create token nodpainter-controller --duration=24h | "$ON" rapids4 "umask 077; cat > $R/kit/token"
    kubectl config view --raw --minify -o jsonpath='{.clusters[0].cluster.certificate-authority-data}' | base64 -d |
        "$ON" rapids4 "cat > $R/kit/k8s-ca.crt"
    "$ON" rapids4 "cd $R; [ -s run/controller.pid ] && kill \$(cat run/controller.pid) 2>/dev/null;
        setsid nohup python3 dpumesh_controller.py --interval 1 --key-dir kit/controller-keys --feed-key-dir kit/feed-keys \
            --nodes-file kit/nodes --node-pools-file kit/node-pools --output run/topology.v1 \
            --listen $IP --listen-port $PORT --tls-cert kit/pki/controller.crt --tls-key kit/pki/controller.key \
            --client-ca kit/pki/ca.crt --api-server https://$IP:6443 --api-token-file kit/token --api-ca-file kit/k8s-ca.crt \
            > run/controller.log 2>&1 < /dev/null &
        echo \$! > run/controller.pid; sleep 3;
        kill -0 \$(cat run/controller.pid) && echo \"controller pid \$(cat run/controller.pid) on $IP:$PORT\" || tail -5 run/controller.log" < /dev/null ;;
down)
    "$ON" rapids4 "cd $R && [ -s run/controller.pid ] && kill \$(cat run/controller.pid) 2>/dev/null && echo stopped; rm -f run/controller.pid kit/token" < /dev/null || true ;;
status)
    "$ON" rapids4 "cd $R && kill -0 \$(cat run/controller.pid) 2>/dev/null && echo \"controller up (pid \$(cat run/controller.pid))\" || echo down;
        ls -la run/topology.v1 2>/dev/null; tail -3 run/controller.log" < /dev/null ;;
*) echo "usage: $0 up | down | status" >&2; exit 2 ;;
esac
