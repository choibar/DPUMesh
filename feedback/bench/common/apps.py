#!/usr/bin/env python3
"""apps.py <ob|hr> <mesh> [policy step...]: the manifests of an application, one JSON object after another.

ob      Online Boutique       hr   Hotel Reservation
<mesh>  no-mesh, istio, linkerd, ambient, cilium, dpumesh, or strawman (hr only)
steps   only the policy objects of these steps of the generators: amb-waypoint, cil-l7, istio-authz, ...

The generators are those of the paper's runs, in measurement/. They were written for one account and one
node; this names both anew and adds what DPUMesh needs. Pods run the host's files as the user who calls this.

Environment: ROOT, NS, NODE, HOST_PCI, OB_ROOT, HR_ROOT as in rig.sh, and
  TIER=infra|app    hr: only the databases with the Services, or only the services
  PEER_NODE         the services of ON_PEER run on this node, and ob has the two-node layout; PEER_DIR as in rig.sh
  CHANNEL=1         dpumesh: the host's daemon gives every Pod its channel, instead of the shared function
"""
import json, os, re, subprocess, sys, tempfile, types

ROOT, NS, NODE = (os.environ[k] for k in ("ROOT", "NS", "NODE"))
HOME, OB_ROOT, HR_ROOT = os.path.expanduser("~"), os.environ["OB_ROOT"], os.environ["HR_ROOT"]
PCI = os.environ["HOST_PCI"]
PEER = os.environ.get("PEER_NODE", "")
CHANNEL = os.environ.get("CHANNEL") == "1"
IDENTITY = f"default.{NS}.serviceaccount.identity.linkerd.cluster.local"
GROUP = {"no-mesh": "nosidecar", "istio": "istio", "linkerd": "l5d", "ambient": "ambient", "cilium": "cilium",
         "dpumesh": "nosidecar", "strawman": "nosidecar"}
WORKERS = 14  # Comch endpoints of the proxy that the Pods spread over

# frontend, catalog, recommendation, currency; every other service has one replica
OB_REPLICAS = (4, 2, 6, 1) if PEER else (6, 3, 8, 2)
ON_PEER = ("frontend", "checkoutservice", "recommendationservice")
HR_REPLICAS = "frontend=6,search=4,profile=2,reservation=2,rate=2"
# The services' own gRPC libraries, or the adapter's, listen here; over DPUMesh the Service's port is not the process's.
GO_SERVERS = ("checkoutservice", "productcatalogservice", "shippingservice")


def load(path, **constants):
    """A generator as a module, with some of its constants replaced."""
    source = open(path).read()
    for name, value in constants.items():
        source, count = re.subn(rf"(?m)^{name} = .*$", f"{name} = {value!r}", source)
        assert count == 1, (path, name)
    module = types.ModuleType("generator")
    module.__file__ = path
    exec(compile(source, path, "exec"), module.__dict__)
    return module


def service_of(pod):
    return re.sub(r"-\d+$", "", pod)


# Online Boutique


def boutique(mesh, steps):
    frontends, catalogs, recommendations, currencies = OB_REPLICAS
    os.environ.update(OB_N_CAT=str(catalogs), OB_N_REC=str(recommendations), OB_N_CUR=str(currencies))
    scripts = f"{ROOT}/measurement/ob/scripts"
    generator = load(f"{scripts}/overhead/mk.py", NS=NS, N_FE=frontends)
    group = "dpumesh" if mesh == "dpumesh" else GROUP[mesh]
    with tempfile.NamedTemporaryFile("w", suffix=".txt") as layout:
        names = [f"{s}-{i}" for s, n in zip(("frontend", "productcatalogservice", "recommendationservice", "currencyservice"),
                                           OB_REPLICAS) for i in range(1, n + 1)]
        names += ["cartservice", "shippingservice", "adservice", "emailservice", "paymentservice", "checkoutservice"]
        layout.writelines(f"{name} {i % WORKERS}\n" for i, name in enumerate(names))
        layout.flush()
        os.environ.update(LAYOUT=layout.name, OB_LAYOUT=layout.name, OB_DPUMESH_LIB=f"{ROOT}/build/lib")
        docs = generator.manifest(group)
        plain = generator.base("nosidecar") if mesh == "dpumesh" else []
    if steps:
        pods = generator.backend_pods(docs)
        return [o for step in steps for o in generator.step_objects(step, pods)]
    if mesh == "dpumesh":
        docs += boutique_over_dpumesh(docs, plain)
    return docs


def boutique_over_dpumesh(docs, plain):
    """Changes the Pods; returns the Services, which Linkerd's control plane needs to know the application."""
    services = [d for d in plain if d["kind"] == "Service" and not d["metadata"]["name"].startswith(("frontend", "redis"))]
    served = {d["metadata"]["name"]: (d["spec"]["clusterIP"], d["spec"]["ports"][0]["port"]) for d in services}
    for doc in docs:
        name = doc["metadata"]["name"]
        if doc["kind"] != "Pod" or name == "redis-cart":
            continue
        container = doc["spec"]["containers"][0]
        container.setdefault("env", []).append(pod_ip())
        script = container["command"][-1]
        # These four come from build/build-apps.sh.
        script = re.sub(r"\S*/\.build/bin/(frontend|checkoutservice|productcatalogservice|shippingservice)", rf"{ROOT}/build/apps/ob/\1", script)
        script = re.sub(r'DPUMESH_WORKLOAD="[^"]*"', f'DPUMESH_WORKLOAD="{IDENTITY}"', script)
        script = re.sub(r'DPUMESH_POD_IP="[^"]*" ?', "", script)  # the host library finds it
        script = re.sub(r'DPUMESH_PCI_ADDR="[^"]*"', f'DPUMESH_PCI_ADDR="{PCI}"', script)
        if name in served:
            ip, port = served[name]
            listen = f'DPUMESH_PORT="{port}"' if service_of(name) in GO_SERVERS else f'DPUMESH_SERVICE="$POD_IP:{port}"'
            script, count = re.subn(rf'DPUMESH_SERVICE="{re.escape(ip)}:{port}"', listen, script)
            assert count == 1, name
            doc["metadata"]["labels"]["linkerd.io/control-plane-ns"] = "linkerd"  # its policy controller reads only such Pods
            doc["metadata"].setdefault("annotations", {})["config.linkerd.io/skip-inbound-ports"] = str(port)
        if CHANNEL:
            script = f"export DPUMESH_REGISTRATION_SOCKET={channel(doc['spec'], name)} DPUMESH_SERVICE_NAME={name}; {script}"
        container["command"][-1] = script
    return services


# Hotel Reservation


def hotel(mesh, steps):
    os.environ.update(HR_LAYOUT=HR_REPLICAS, HR_CHART=f"{HR_ROOT}/hotelReservation/helm-chart/hotelreservation")
    if os.environ.get("TIER"):
        os.environ["HR_TIER"] = os.environ["TIER"]
    generator = load(f"{ROOT}/measurement/dsb-patch/scripts/dsb-choibar/mk.py", NS=NS, NODE=NODE)
    generator.GROUP = GROUP[mesh]
    if steps:
        return [o for step in steps for o in generator.step_objects(step, generator.backend_pods())]
    docs = generator.manifest(GROUP[mesh])
    if mesh not in ("dpumesh", "strawman"):
        return docs
    for doc in docs:
        name = doc["metadata"]["name"].removesuffix(f"-{generator.FULL}")
        if doc["kind"] == "Service":
            for port in doc["spec"]["ports"]:
                if port.get("appProtocol") == "grpc":
                    port["appProtocol"] = "kubernetes.io/h2c"  # Linkerd detects no protocol, it is told
        if doc["kind"] != "Deployment":
            continue
        template = doc["spec"]["template"]
        if name == "consul":  # the Pod as which the proxy asks for its policy
            template["metadata"]["labels"]["linkerd.io/control-plane-ns"] = "linkerd"
        if name in generator.GO:
            if mesh == "dpumesh":
                hotel_over_dpumesh(template["spec"], name, generator.KINDS.get(name, (None,))[0])
            else:  # the service waits until tcp-path.sh has given its Pod an SF
                template["spec"].setdefault("initContainers", []).insert(0, {
                    "name": "wait-for-sf", "image": "docker.io/library/redis:alpine", "imagePullPolicy": "IfNotPresent",
                    "command": ["sh", "-c", "until grep -qs dmesh-ready /sys/class/net/*/ifalias; do sleep 0.2; done"],
                    "resources": {"requests": {"cpu": "10m", "memory": "16Mi"}}})
    return docs


def hotel_over_dpumesh(spec, name, port):
    """The chart's container starts the service of build/build-apps.sh in the host's file system, with its own
    configuration, and resolves names as the Pod does."""
    container = spec["containers"][0]
    container["securityContext"] = {"privileged": True}
    container["volumeMounts"].append({"name": "host", "mountPath": "/host"})
    spec.setdefault("volumes", []).append({"name": "host", "hostPath": {"path": "/"}})
    env = {"DPUMESH_ENABLE": "1", "DPUMESH_PCI_ADDR": PCI, "DPUMESH_WORKLOAD": IDENTITY, "DPUMESH_BACKEND_MAX": "16"}
    if port:
        env["DPUMESH_PORT"] = str(port)
    container["env"] += [{"name": k, "value": v} for k, v in env.items()]
    container.pop("workingDir", None)
    container["command"] = ["/bin/sh", "-c", (
        f"set -e; h=$(cat /etc/hostname); d=/tmp/dpumesh-bench-{NS}/$h; mkdir -p /host$d; cp /config.json /host$d/; chmod -R a+rX /host$d; "
        'printf "passwd: files\\ngroup: files\\nhosts: files dns\\n" > /tmp/nsswitch.conf; '
        "mount --bind /etc/resolv.conf /host/run/systemd/resolve/stub-resolv.conf; mount --bind /tmp/nsswitch.conf /host/etc/nsswitch.conf; "
        f'export DPUMESH_SERVER=DPUMesh$(( $(printf %s "$h" | cksum | cut -d" " -f1) % {WORKERS} )); '
        f'exec chroot /host /bin/bash -c "ulimit -l unlimited && cd $d && exec /usr/bin/setpriv --reuid={os.getuid()} --regid={os.getgid()} '
        f'--init-groups env LD_LIBRARY_PATH={ROOT}/build/lib {ROOT}/build/apps/hr/{name}"')]


# Both


def pod_ip():
    return {"name": "POD_IP", "valueFrom": {"fieldRef": {"fieldPath": "status.podIP"}}}


def channel(spec, name):
    """The Pod gets a channel from the host's daemon (resource dpumesh.io/channel), at this path of the host."""
    container, path = spec["containers"][0], f"/run/dpumesh-bench-{NS}-pods/{name}.sock"
    assert container["command"][:4] == ["chroot", "/host", "/bin/bash", "-c"]
    inside = " ".join(["exec", "chroot", "/host", "/bin/bash", "-c", '"$1"', '"$2"'])
    container["command"] = ["sh", "-c", f"mkdir -p /host{os.path.dirname(path)} && touch /host{path} && "
                            f"mount --bind /run/dpumesh/channel.sock /host{path} && {inside}", "pod", *container["command"][4:]]
    container.setdefault("resources", {}).setdefault("limits", {})["dpumesh.io/channel"] = "1"
    spec["automountServiceAccountToken"] = False  # the daemon gives no channel to a Pod that holds a token
    return path


def with_waypoint(docs):
    """Ambient's waypoint as in the paper: on NODE, WAYPOINTS replicas, no CPU limit (Istio's own is 2 cores)."""
    for doc in docs:
        if doc["kind"] == "Gateway" and doc["metadata"]["name"] == "waypoint":
            doc["spec"].setdefault("infrastructure", {})["parametersRef"] = {"group": "", "kind": "ConfigMap", "name": "waypoint"}
            pod = {"nodeSelector": {"kubernetes.io/hostname": NODE},
                   "containers": [{"name": "istio-proxy", "resources": {"limits": {"cpu": str(os.cpu_count())}}}]}
            deployment = {"spec": {"replicas": int(os.environ.get("WAYPOINTS") or 1), "template": {"spec": pod}}}
            yield {"apiVersion": "v1", "kind": "ConfigMap", "metadata": {"name": "waypoint"}, "data": {"deployment": json.dumps(deployment)}}
        yield doc


def place(docs):
    """Our namespace, the nodes and the user."""
    for doc in docs:
        doc["metadata"]["namespace"] = NS
        spec = doc["spec"] if doc["kind"] == "Pod" else doc["spec"]["template"]["spec"] if doc["kind"] == "Deployment" else None
        if spec is not None:
            on_peer = PEER and service_of(doc["metadata"]["name"]) in ON_PEER
            spec["nodeSelector"] = {"kubernetes.io/hostname": PEER if on_peer else NODE}
        text = json.dumps(doc)
        text = text.replace("source /home/jukebox/opt/env.sh;", f"export PATH={os.environ['OB_NODE']}:$PATH;")
        text = text.replace("/home/jukebox/microservices-demo", OB_ROOT).replace("/home/jukebox/DPUMesh/", f"{ROOT}/").replace("/home/jukebox", HOME)
        text = text.replace(f"{HOME}/DPUMesh-main/", f"{ROOT}/")
        if spec is not None and on_peer:
            text = text.replace(f"{ROOT}/", f"{HOME}/{os.environ['PEER_DIR']}/")  # what two-node.sh copied there
        text = text.replace("--reuid=1002 --regid=1002", f"--reuid={os.getuid()} --regid={os.getgid()}")
        yield text


def call_graph():
    """Which Service's Pods call which Service, for the controller. Online Boutique, two nodes."""
    frontends, catalogs, recommendations, currencies = OB_REPLICAS
    many = lambda service, n: [f"{service}-{i}" for i in range(1, n + 1)]
    catalog, currency = many("productcatalogservice", catalogs), many("currencyservice", currencies)
    for frontend in many("frontend", frontends):
        for service in (*catalog, *currency, *many("recommendationservice", recommendations), "cartservice", "shippingservice",
                        "checkoutservice", "adservice"):
            yield f"{NS}/{frontend},{NS}/{service}"
    for i, recommendation in enumerate(many("recommendationservice", recommendations)):
        yield f"{NS}/{recommendation},{NS}/{catalog[i % catalogs]}"
    for service in (catalog[0], currency[0], "cartservice", "shippingservice", "emailservice", "paymentservice"):
        yield f"{NS}/checkoutservice,{NS}/{service}"


if __name__ == "__main__":
    app, mesh, *steps = sys.argv[1:]
    if (app, mesh) == ("ob", "call-graph"):
        print("\n".join(call_graph()))
    else:
        print("\n---\n".join(place(with_waypoint({"ob": boutique, "hr": hotel}[app](mesh, steps)))))
