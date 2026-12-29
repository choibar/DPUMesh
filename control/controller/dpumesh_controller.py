#!/usr/bin/env python3
"""DPUmesh cluster controller.

Publishes one signed, versioned topology generation with every cluster-wide
fact a DPU needs, one record per line:

    version=<u64, strictly increasing>
    node=<name>,<rdma-ip>:<port>,<dpu-public-key-hex64>
    pod=<pod-uid>,<node>,<namespace>,<service-account>,<pod-ipv4>[,<pod-name>]
    service=<namespace>/<name>,<cluster-ipv4>:<port>[,<service-uid>]
    endpoint=<namespace>/<name>,<pod-uid>
    protected=<namespace>/<name>
    function=<node>,<vhca>,<pod-uid>,<pod-name>,<service-name|->
    node_pool=<source-node>,<destination-node>,<workers>,<revision>[,bidirectional]
    signature=<key-id>,<ed25519-hex128>

A function= record binds one host SF of a node to the one Pod whose DRA
ResourceClaim the scheduler allocated it to. The node's DRA driver publishes
each SF as device sf-<vhca>; the DPU names the Pod of every session arriving on
that SF's representor from this record.

A record the DPUs would refuse is dropped here with a log line. A generation
over a bound is refused whole, never truncated: the last good generation stays
published. A cluster whose facts have not changed publishes nothing.

Nodes fetch over mTLS, each named by its certificate: the host agent
(control/host/dpumeshd.py) or the DPU itself (control/dpu/feed_fetcher.py).

With --ca-key the controller issues those certificates itself, against
Kubernetes tokens (certificates.py). Only DPUs may then fetch and report.
"""

from __future__ import annotations

import argparse
import hashlib
import hmac
import http.server
import json
import os
import re
import socket
import socketserver
import ssl
import stat
import sys
import tempfile
import threading
import time
import urllib.error
import urllib.parse
import urllib.request
from pathlib import Path
from typing import Any, Iterator, NamedTuple

from cryptography.hazmat.primitives.asymmetric.ed25519 import Ed25519PrivateKey

sys.path.insert(0, str(Path(__file__).resolve().parents[2]))

from control.controller import certificates  # noqa: E402

# The DPU's topology bounds (src/transport/peer/peer_config.h).
MAX_NODES = 1024
MAX_PODS = 65536
MAX_SERVICES = 4096
MAX_ENDPOINTS = 65536
MAX_FUNCTIONS = 65536
MAX_TOPOLOGY_BYTES = 16 * 1024 * 1024

MAX_SERVICE_TARGETS_BYTES = 1024 * 1024
MAX_CALL_GRAPH_BYTES = 1024 * 1024
MAX_REQUEST_BODY_BYTES = 16 * 1024
MAX_CONCURRENT_REQUESTS = 32
REQUEST_TIMEOUT_SECONDS = 10.0

# The DRA driver that hands out host SFs, and the device name it gives one.
FUNCTION_DRIVER = "function.dpumesh.io"
FUNCTION_DEVICE_RE = re.compile(r"sf-(0|[1-9][0-9]{0,4})")
# A Pod naming which of its Services its sessions speak for.
SERVICE_ANNOTATION = "dpumesh.io/service"

POD_UID_RE = re.compile(r"[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}")
KEY_ID_RE = re.compile(r"[A-Za-z0-9][A-Za-z0-9_.:-]{0,30}[A-Za-z0-9]")
SERVICE_NAME_RE = re.compile(r"[a-z0-9](?:[a-z0-9-]{0,61}[a-z0-9])?")
DNS_RE = re.compile(r"[a-z0-9]([a-z0-9-]*[a-z0-9])?(\.[a-z0-9]([a-z0-9-]*[a-z0-9])?)*")
HEX64_RE = re.compile(r"[0-9a-f]{64}")

KubernetesObject = dict[str, Any]


class ControllerError(RuntimeError):
    pass


def log(message: str) -> None:
    print(f"dpumesh-controller: {message}", file=sys.stderr, flush=True)


# Signing keys


def load_key(path: Path) -> bytes:
    """A 32-byte key, raw or hex, from a file only its owner or group can read."""
    try:
        directory = path.parent.resolve(strict=True)
        resolved = path.resolve(strict=True)
        status = resolved.stat()
    except OSError as exc:
        raise ControllerError(f"cannot resolve private key {path}") from exc
    # Kubernetes projected Secrets use an atomic symlink into a timestamped
    # directory below the mount. Follow it, but never out of the key directory.
    if directory not in resolved.parents:
        raise ControllerError(f"private key {path} escaped its key directory")

    mode = stat.S_IMODE(status.st_mode)
    is_owner_readable = status.st_uid == os.geteuid() and bool(mode & stat.S_IRUSR)
    is_group_readable = (
        status.st_uid == 0
        and status.st_gid in {os.getegid(), *os.getgroups()}
        and bool(mode & stat.S_IRGRP)
    )
    if (
        not stat.S_ISREG(status.st_mode)
        or status.st_uid not in (0, os.geteuid())
        or mode & (stat.S_IRWXO | stat.S_IXUSR | stat.S_IWGRP | stat.S_IXGRP)
        or not (is_owner_readable or is_group_readable)
    ):
        raise ControllerError(
            f"{path} must be a private regular file readable by"
            f" uid/gid {os.geteuid()}:{os.getegid()}"
        )

    key = path.read_bytes()
    if len(key) != 32:
        try:
            key = bytes.fromhex(key.decode("ascii").strip())
        except (UnicodeDecodeError, ValueError) as exc:
            raise ControllerError(f"{path} is not a raw/hex key") from exc
    if len(key) != 32 or not any(key):
        raise ControllerError(f"{path} must contain a nonzero 32-byte key")
    return key


def load_active_key(directory: Path) -> tuple[str, bytes]:
    """The key `<directory>/active` names. Read at every use, so a rotation
    needs no restart."""
    active = directory / "active"
    key_id = active.read_text(encoding="ascii").strip()
    if KEY_ID_RE.fullmatch(key_id) is None:
        raise ControllerError(f"invalid active key id in {active}")
    return key_id, load_key(directory / f"{key_id}.key")


def sign_document(body: str, key_id: str, key: bytes) -> str:
    """Topology: Ed25519, so the DPUs hold public keys only."""
    signature = Ed25519PrivateKey.from_private_bytes(key).sign(body.encode("ascii"))
    return f"{body}signature={key_id},{signature.hex()}\n"


def sign_feed(body: str, key_id: str, key: bytes) -> str:
    signature = hmac.new(key, body.encode("ascii"), hashlib.sha256).hexdigest()
    return f"{body}signature={key_id},{signature}\n"


# The Kubernetes API


class KubernetesAPI:
    """Minimal client: cluster-wide lists, and single objects."""

    def __init__(self, server: str, token_file: Path, ca_file: Path) -> None:
        self.server = server.rstrip("/")
        self.token_file = token_file
        self.tls_context = ssl.create_default_context(cafile=str(ca_file))

    def call(
        self,
        path: str,
        method: str = "GET",
        body: KubernetesObject | None = None,
        content_type: str = "application/json",
    ) -> KubernetesObject:
        try:
            token = self.token_file.read_text(encoding="ascii").strip()
            request = urllib.request.Request(
                f"{self.server}{path}",
                method=method,
                data=None if body is None else json.dumps(body).encode("ascii"),
                headers={
                    "Authorization": f"Bearer {token}",
                    "Accept": "application/json",
                    "Content-Type": content_type,
                },
            )
            with urllib.request.urlopen(request, context=self.tls_context, timeout=10) as response:
                return json.load(response)
        except (OSError, UnicodeDecodeError, urllib.error.URLError, json.JSONDecodeError) as exc:
            raise ControllerError(f"Kubernetes {method} {path} failed: {exc}") from exc

    def items(self, path: str) -> list[KubernetesObject]:
        items = self.call(path).get("items")
        if not isinstance(items, list):
            raise ControllerError(f"Kubernetes {path} response has no item list")
        return items

    def review_token(self, token: str, audience: str) -> KubernetesObject:
        """Who `token` belongs to, if it was made for `audience`."""
        return self.call(
            "/apis/authentication.k8s.io/v1/tokenreviews",
            method="POST",
            body={
                "apiVersion": "authentication.k8s.io/v1",
                "kind": "TokenReview",
                "spec": {"token": token, "audiences": [audience]},
            },
        )


class ConfigMapStore:
    """The entries of one existing ConfigMap."""

    def __init__(self, kubernetes: KubernetesAPI, namespace: str, name: str) -> None:
        self.kubernetes = kubernetes
        self.path = f"/api/v1/namespaces/{namespace}/configmaps/{name}"

    def read(self) -> dict[str, str]:
        return dict(self.kubernetes.call(self.path).get("data") or {})

    def write(self, key: str, value: str) -> None:
        self.kubernetes.call(
            self.path,
            method="PATCH",
            body={"data": {key: value}},
            content_type="application/merge-patch+json",
        )


# Nodes


def is_ipv4(address: str) -> bool:
    try:
        packed = socket.inet_pton(socket.AF_INET, address)
    except OSError:
        return False
    return socket.inet_ntop(socket.AF_INET, packed) == address


def is_rdma_address(address: str) -> bool:
    ip, _, port = address.partition(":")
    return is_ipv4(ip) and port.isdigit() and 0 < int(port) < 65536


def is_node_name(name: str) -> bool:
    return (
        DNS_RE.fullmatch(name) is not None
        and len(name) <= 253
        and all(len(label) <= 63 for label in name.split("."))
    )


class ConfiguredNode(NamedTuple):
    rdma_address: str
    dpu_public_key: str
    dpu_node: str  # its DPU as a Kubernetes node; empty when it is none


def read_nodes_file(path: Path) -> dict[str, ConfiguredNode]:
    """The operator's nodes, one per line:
    `<name> <rdma-ip:port> <dpu-public-key-hex64> [<dpu-node-name>]`."""
    nodes: dict[str, ConfiguredNode] = {}
    for line_number, raw in enumerate(path.read_text(encoding="ascii").splitlines(), 1):
        fields = raw.partition("#")[0].split()
        if not fields:
            continue
        if len(fields) not in (3, 4):
            raise ControllerError(f"{path}:{line_number}: expected 3 or 4 fields")
        name, rdma_address, dpu_public_key, dpu_node = (*fields, "")[:4]
        if (
            not is_node_name(name)
            or not is_rdma_address(rdma_address)
            or HEX64_RE.fullmatch(dpu_public_key) is None
            or (dpu_node and not is_node_name(dpu_node))
        ):
            raise ControllerError(f"{path}:{line_number}: malformed node record")
        if name in nodes:
            raise ControllerError(f"{path}:{line_number}: duplicate node {name}")
        if dpu_node and any(node.dpu_node == dpu_node for node in nodes.values()):
            raise ControllerError(f"{path}:{line_number}: {dpu_node} is already another's DPU")
        nodes[name] = ConfiguredNode(rdma_address, dpu_public_key, dpu_node)
    return nodes


class NodeRegistry:
    """The operator's nodes file and the DPU public keys the nodes report.

    The file decides which nodes exist and where they are; a report supplies
    only the static key that node's DPU generated. `store` keeps the reported
    keys for the next controller, so that a restart publishes no placeholder.
    """

    def __init__(self, path: Path, store: ConfigMapStore | None) -> None:
        self.path = path
        self.store = store
        self.reported_keys = store.read() if store else {}
        self.lock = threading.Lock()

    def report(self, name: str, rdma_address: str, dpu_public_key: str) -> bool:
        """Whether the key is news."""
        if not is_rdma_address(rdma_address) or HEX64_RE.fullmatch(dpu_public_key) is None:
            raise ControllerError("malformed node report")
        if int(dpu_public_key, 16) == 0:
            raise ControllerError("a node may not report an all-zero static key")
        configured = read_nodes_file(self.path)
        if name not in configured:
            raise ControllerError("node is not configured")
        if rdma_address != configured[name].rdma_address:
            raise ControllerError("reported RDMA address differs from operator config")
        with self.lock:
            if self.reported_keys.get(name) == dpu_public_key:
                return False
            if self.store:
                self.store.write(name, dpu_public_key)
            self.reported_keys[name] = dpu_public_key
            return True

    def names(self) -> set[str]:
        return set(read_nodes_file(self.path))

    def records(self) -> list[str]:
        """A node whose DPU has not reported yet is published with the file's
        placeholder key: pod= records can name it, and peers refuse it."""
        configured = read_nodes_file(self.path)
        with self.lock:
            return [
                f"node={name},{node.rdma_address},"
                f"{self.reported_keys.get(name, node.dpu_public_key)}"
                for name, node in sorted(configured.items())
            ]


# Kubernetes objects


def namespaced_name(item: KubernetesObject) -> str:
    metadata = item.get("metadata", {})
    return f'{metadata.get("namespace", "")}/{metadata.get("name", "")}'


def selects(service: KubernetesObject, pod: KubernetesObject) -> bool:
    """Whether the Service's selector covers the Pod, ready or not."""
    selector = (service.get("spec") or {}).get("selector") or {}
    pod_metadata = pod.get("metadata", {})
    labels = pod_metadata.get("labels") or {}
    return (
        bool(selector)
        and service.get("metadata", {}).get("namespace") == pod_metadata.get("namespace")
        and all(labels.get(key) == value for key, value in selector.items())
    )


# Topology records


def require_bound(count: int, kind: str, maximum: int) -> None:
    if count > maximum:
        raise ControllerError(f"{count} {kind} exceed the bound {maximum}; refused, not truncated")


class PlacedPod(NamedTuple):
    ip: str
    node: str
    namespace: str


def pod_records(pods: list[KubernetesObject]) -> tuple[list[str], dict[str, PlacedPod]]:
    """pod= records of the Pods that have a node and an address, and those Pods by UID."""
    records: list[str] = []
    placed: dict[str, PlacedPod] = {}
    for pod in pods:
        metadata = pod.get("metadata", {})
        spec = pod.get("spec", {})
        uid = str(metadata.get("uid", ""))
        node = str(spec.get("nodeName") or "")
        ip = str(pod.get("status", {}).get("podIP") or "")
        if POD_UID_RE.fullmatch(uid) is None or not node or not is_ipv4(ip) or uid in placed:
            continue
        namespace = str(metadata.get("namespace", ""))
        placed[uid] = PlacedPod(ip, node, namespace)
        account = str(spec.get("serviceAccountName") or "default")
        name = str(metadata.get("name") or "")
        suffix = f",{name}" if name else ""
        records.append(f"pod={uid},{node},{namespace},{account},{ip}{suffix}")
    require_bound(len(records), "pods", MAX_PODS)
    return records, placed


class PublishedService(NamedTuple):
    uid: str
    # The port replicas listen on, or None when a node pool cannot carry the Service.
    node_pool_port: int | None


def service_records(
    services: list[KubernetesObject], node_pool: bool
) -> tuple[list[str], dict[str, PublishedService]]:
    """service= records of the Services with a dialable address, and those Services by name."""
    records: list[str] = []
    published: dict[str, PublishedService] = {}
    for service in services:
        spec = service.get("spec", {})
        cluster_ip = str(spec.get("clusterIP") or "")
        ports = spec.get("ports") or []
        # Headless and ExternalName Services have no address to dial.
        if not is_ipv4(cluster_ip) or not ports:
            continue
        port = ports[0].get("port")
        if not isinstance(port, int) or not 0 < port < 65536:
            continue
        name = namespaced_name(service)
        fits_node_pool = (
            len(ports) == 1
            and ports[0].get("protocol", "TCP") == "TCP"
            and ports[0].get("targetPort", port) == port
        )
        if node_pool and not fits_node_pool:
            log(f"skipping unsupported node-pool Service ports: {name}")
        uid = str(service.get("metadata", {}).get("uid") or "")
        published[name] = PublishedService(uid, port if fits_node_pool else None)
        suffix = f",{uid}" if POD_UID_RE.fullmatch(uid) else ""
        records.append(f"service={name},{cluster_ip}:{port}{suffix}")
    require_bound(len(published), "services", MAX_SERVICES)
    return records, published


def slice_fits_node_pool(endpoint_slice: KubernetesObject, service: PublishedService) -> bool:
    ports = endpoint_slice.get("ports") or []
    owners = endpoint_slice.get("metadata", {}).get("ownerReferences") or []
    return (
        endpoint_slice.get("addressType") == "IPv4"
        and len(ports) == 1
        and ports[0].get("protocol", "TCP") == "TCP"
        and service.node_pool_port is not None
        and ports[0].get("port") == service.node_pool_port
        and any(o.get("kind") == "Service" and o.get("uid") == service.uid for o in owners)
    )


def endpoint_matches_placement(
    endpoint: KubernetesObject, slice_namespace: str, pod: PlacedPod
) -> bool:
    target = endpoint.get("targetRef") or {}
    return (
        slice_namespace == pod.namespace
        and target.get("namespace", slice_namespace) == pod.namespace
        and endpoint.get("addresses") == [pod.ip]
        and endpoint.get("nodeName", pod.node) == pod.node
    )


def endpoint_records(
    slices: list[KubernetesObject],
    services: dict[str, PublishedService],
    pods: dict[str, PlacedPod],
    node_pool: bool,
) -> list[str]:
    """endpoint= records of every published Service's ready, placed Pods."""
    records: dict[str, None] = {}  # insertion-ordered set
    for endpoint_slice in slices:
        metadata = endpoint_slice.get("metadata", {})
        namespace = metadata.get("namespace", "")
        service_name = (metadata.get("labels") or {}).get("kubernetes.io/service-name")
        name = f"{namespace}/{service_name}"
        if not service_name or name not in services:
            continue
        if node_pool and not slice_fits_node_pool(endpoint_slice, services[name]):
            log(f"skipping unsupported node-pool EndpointSlice ports: {name}")
            continue
        for endpoint in endpoint_slice.get("endpoints") or []:
            if (endpoint.get("conditions") or {}).get("ready") is not True:
                continue
            target = endpoint.get("targetRef") or {}
            uid = str(target.get("uid", ""))
            if target.get("kind") != "Pod" or uid not in pods:
                if uid:
                    log(f"skipping endpoint {name} -> {uid}: pod not placed yet")
                continue
            if node_pool and not endpoint_matches_placement(endpoint, namespace, pods[uid]):
                log(f"skipping mismatched node-pool EndpointSlice placement: {name} -> {uid}")
                continue
            records[f"endpoint={name},{uid}"] = None
    require_bound(len(records), "endpoints", MAX_ENDPOINTS)
    return list(records)


def pod_service(pod: KubernetesObject, services: list[KubernetesObject]) -> str:
    """The Service a Pod's sessions speak for: the one its annotation names, or
    else the only one selecting it; "-" when neither is certain. Selectors
    decide, not endpoints: the name is known before the Pod is ready and does
    not change when it becomes ready."""
    selecting = [
        str(service.get("metadata", {}).get("name", ""))
        for service in services
        if selects(service, pod)
    ]
    wanted = (pod.get("metadata", {}).get("annotations") or {}).get(SERVICE_ANNOTATION)
    if wanted:
        return wanted if wanted in selecting else "-"
    return selecting[0] if len(selecting) == 1 else "-"


def claimed_functions(claim: KubernetesObject) -> list[str]:
    """The names of the host SF devices the scheduler allocated to a ResourceClaim."""
    allocation = (claim.get("status") or {}).get("allocation") or {}
    results = (allocation.get("devices") or {}).get("results") or []
    return [str(r.get("device", "")) for r in results if r.get("driver") == FUNCTION_DRIVER]


def claiming_pod(
    claim: KubernetesObject, pods_by_uid: dict[str, KubernetesObject]
) -> KubernetesObject | None:
    """The one placed, unfinished Pod a claim is reserved for. A function is one
    Pod's identity, so a claim shared by several Pods binds nothing."""
    consumers = [
        consumer
        for consumer in (claim.get("status") or {}).get("reservedFor") or []
        if consumer.get("resource") == "pods" and not consumer.get("apiGroup")
    ]
    if len(consumers) > 1:
        log(
            f"claim {namespaced_name(claim)} is shared by {len(consumers)} Pods;"
            " no function binding"
        )
    if len(consumers) != 1:
        return None
    pod = pods_by_uid.get(str(consumers[0].get("uid", "")))
    if pod is None or (pod.get("status") or {}).get("phase") in ("Succeeded", "Failed"):
        return None
    metadata = pod.get("metadata", {})
    if (
        POD_UID_RE.fullmatch(str(metadata.get("uid", ""))) is None
        or DNS_RE.fullmatch(str(pod.get("spec", {}).get("nodeName") or "")) is None
        or DNS_RE.fullmatch(str(metadata.get("name", ""))) is None
    ):
        return None
    return pod


def function_records(
    pods: list[KubernetesObject],
    services: list[KubernetesObject],
    claims: list[KubernetesObject],
) -> list[str]:
    """function= records from the scheduler's DRA allocations of host SFs."""
    pods_by_uid = {str(pod.get("metadata", {}).get("uid", "")): pod for pod in pods}
    bindings: dict[tuple[str, int], list[str]] = {}
    for claim in claims:
        devices = claimed_functions(claim)
        pod = claiming_pod(claim, pods_by_uid) if devices else None
        if pod is None:
            continue
        node = pod["spec"]["nodeName"]
        metadata = pod["metadata"]
        service = pod_service(pod, services)
        for device in devices:
            match = FUNCTION_DEVICE_RE.fullmatch(device)
            if match is None or int(match.group(1)) > 65535:
                log(f"claim {namespaced_name(claim)} holds unnamed function device {device!r}")
                continue
            vhca = int(match.group(1))
            bindings.setdefault((node, vhca), []).append(
                f"function={node},{vhca},{metadata['uid']},{metadata['name']},{service}"
            )
    records = []
    for (node, vhca), bound in sorted(bindings.items()):
        if len(bound) == 1:
            records.append(bound[0])
        else:
            log(f"function {node}/{vhca} is allocated to {len(bound)} Pods; none bound")
    require_bound(len(records), "functions", MAX_FUNCTIONS)
    return records


def build_body(
    version: int,
    node_records: list[str],
    pods: list[KubernetesObject],
    services: list[KubernetesObject],
    slices: list[KubernetesObject],
    protected: list[str],
    node_pool: bool = False,
    claims: list[KubernetesObject] | None = None,
) -> str:
    """One unsigned generation, without its node_pool= records."""
    require_bound(len(node_records), "nodes", MAX_NODES)
    pod_lines, placed_pods = pod_records(pods)
    service_lines, published_services = service_records(services, node_pool)
    endpoint_lines = endpoint_records(slices, published_services, placed_pods, node_pool)
    protected_lines = []
    for name in protected:
        if name in published_services:
            protected_lines.append(f"protected={name}")
        else:
            log(f"protected Service {name} is not in this generation; dropped")
    lines = [
        f"version={version}",
        *node_records,
        *pod_lines,
        *service_lines,
        *endpoint_lines,
        *protected_lines,
        *function_records(pods, services, claims or []),
    ]
    return "".join(line + "\n" for line in lines)


# Node pools: the operator's file and its check against the declared call graph


def is_canonical_number(text: str, minimum: int, limit: int) -> bool:
    return (
        text.isascii()
        and text.isdecimal()
        and str(int(text)) == text
        and minimum <= int(text) < limit
    )


def node_pool_records(path: Path | None, node_records: list[str]) -> list[str]:
    """node_pool= records from the operator's file, one
    `<source>,<destination>,<workers>,<revision>[,bidirectional]` per line.
    Every pair of configured nodes must occur exactly once, idle ones included."""
    if path is None:
        return []
    names = {record.removeprefix("node=").partition(",")[0] for record in node_records}
    pairs: set[frozenset[str]] = set()
    worker_counts: set[str] = set()
    records: list[str] = []
    for line in path.read_text(encoding="ascii").splitlines():
        if not line or line.startswith("#"):
            continue
        fields = line.split(",")
        if len(fields) != 4 and (len(fields) != 5 or fields[4] != "bidirectional"):
            raise ControllerError(
                "node-pools file requires source,destination,workers,revision[,bidirectional]"
            )
        source, destination, workers, revision = fields[:4]
        pair = frozenset((source, destination))
        if len(pair) != 2 or not pair <= names or pair in pairs:
            raise ControllerError(
                "node-pools file contains unknown, self, duplicate or reverse pair"
            )
        if not is_canonical_number(workers, 1, 17):
            raise ControllerError("invalid node-pool worker count")
        if not is_canonical_number(revision, 1, 2**64):
            raise ControllerError("invalid node-pool revision")
        pairs.add(pair)
        worker_counts.add(workers)
        records.append("node_pool=" + line)
    if len(pairs) != len(names) * (len(names) - 1) // 2:
        raise ControllerError("node-pools file omits a required node pair")
    if len(worker_counts) > 1:
        raise ControllerError("node-pools file has inconsistent worker counts")
    return sorted(records)


def read_call_graph(path: Path) -> set[tuple[str, str]]:
    """The operator's `<source-Service>,<destination-Service>` rows."""
    text = path.read_text(encoding="ascii")
    if len(text) > MAX_CALL_GRAPH_BYTES:
        raise ControllerError("call graph exceeds 1MiB")
    edges: set[tuple[str, str]] = set()
    for row in text.splitlines():
        if not row or row.startswith("#"):
            continue
        source, _, destination = row.partition(",")
        if (
            not is_service_key(source)
            or not is_service_key(destination)
            or (source, destination) in edges
        ):
            raise ControllerError(
                "call graph requires unique source-Service,destination-Service groups"
            )
        edges.add((source, destination))
        if len(edges) > MAX_SERVICES:
            raise ControllerError("call graph exceeds edge cap")
    return edges


def is_service_key(key: str) -> bool:
    """Whether `key` is <namespace>/<name>."""
    parts = key.split("/")
    return len(parts) == 2 and all(SERVICE_NAME_RE.fullmatch(part) for part in parts)


def pool_directions(pool_records: list[str]) -> set[tuple[str, str]]:
    """The (source node, destination node) directions the pools can carry."""
    directions = set()
    for record in pool_records:
        source, destination, _, _, *mode = record.removeprefix("node_pool=").split(",")
        directions.add((source, destination))
        if mode == ["bidirectional"]:
            directions.add((destination, source))
    return directions


def validate_call_graph(
    path: Path | None,
    pool_records: list[str],
    pods: list[KubernetesObject],
    services: list[KubernetesObject],
) -> None:
    """Refuse a placement that needs a node direction no pool carries.

    The operator declares the complete call graph. Each Service stands for the
    Pods its selector covers, unready and rolling ones included. A Service or
    Pod that does not exist yet places nothing; the next generation checks again.
    """
    if not pool_records:
        if path is not None:
            raise ControllerError("call graph requires node-pools file")
        return
    if path is None:
        pools = [record.split(",") for record in pool_records]
        if any(len(pool) == 4 and int(pool[2]) > 1 for pool in pools):  # not bidirectional
            raise ControllerError("one-way multi-worker node pools require --call-graph-file")
        return

    edges = read_call_graph(path)
    directions = pool_directions(pool_records)
    pool_nodes = {node for direction in directions for node in direction}
    placements: dict[str, set[str]] = {key: set() for edge in edges for key in edge}
    for service in services:
        key = namespaced_name(service)
        if key not in placements:
            continue
        selector = service.get("spec", {}).get("selector")
        if not isinstance(selector, dict) or not selector:
            raise ControllerError(f"call graph group {key} requires a Service selector")
        for pod in pods:
            node = pod.get("spec", {}).get("nodeName")
            if not node or not selects(service, pod):
                continue
            if node not in pool_nodes:
                raise ControllerError(f"call graph workload {key} is on unknown node {node}")
            placements[key].add(node)
    for source, destination in edges:
        for source_node in placements[source]:
            for destination_node in placements[destination] - {source_node}:
                if (source_node, destination_node) not in directions:
                    raise ControllerError(
                        f"call graph direction violation: {source}->{destination},"
                        f" {source_node}->{destination_node}"
                    )


# Reading a published document


def record_fields(document: str, kind: str) -> Iterator[list[str]]:
    prefix = f"{kind}="
    for line in document.splitlines():
        if line.startswith(prefix):
            yield line[len(prefix) :].split(",")


def published_version(document: str) -> int:
    for fields in record_fields(document, "version"):
        try:
            return int(fields[0])
        except ValueError:
            break
    return 0


def signature_key_id(document: str) -> str:
    for fields in record_fields(document, "signature"):
        return fields[0]
    return ""


def generation_facts(document: str) -> str:
    """A document without its version and signature: two generations that agree
    here say the same thing."""
    return "\n".join(
        line
        for line in document.splitlines()
        if not line.startswith(("version=", "signature=", "#"))
    )


def pod_placements(document: str) -> dict[str, str]:
    """Pod UID -> node name."""
    return {fields[0]: fields[1] for fields in record_fields(document, "pod")}


def service_targets_body(version: int, topology: str) -> str:
    """The Service map feed: every Service's address and its replicas'
    addresses, taken from one topology document."""
    services = {fields[0]: fields[1] for fields in record_fields(topology, "service")}
    pod_ips = {fields[0]: fields[4] for fields in record_fields(topology, "pod")}
    lines = [f"version={version}"]
    lines += [f"{name}={address}" for name, address in sorted(services.items())]
    seen: set[tuple[str, str]] = set()
    for name, uid in sorted(record_fields(topology, "endpoint")):
        ip = pod_ips.get(uid)
        if name not in services or ip is None or (name, ip) in seen:
            continue
        seen.add((name, ip))
        port = services[name].rpartition(":")[2]
        lines.append(f"endpoint={name},{ip}:{port},{uid}")
    return "".join(line + "\n" for line in lines)


# The controller


class ServiceTargetsFeed(NamedTuple):
    """The last signed Service map, and what it was made from."""

    facts: str = ""
    key_id: str = ""
    version: int = 0
    document: str = ""


class Controller:
    def __init__(self, args: argparse.Namespace) -> None:
        self.args = args
        load_active_key(args.key_dir)  # refuse to start without a signing key
        self.kubernetes = KubernetesAPI(args.api_server, args.api_token_file, args.api_ca_file)
        store = None
        if args.node_keys_config_map:
            store = ConfigMapStore(self.kubernetes, *args.node_keys_config_map.split("/"))
        self.nodes = NodeRegistry(args.nodes_file, store)
        self.authority: certificates.CertificateAuthority | None = None
        # The certificates the node API accepts. An operator gives a host and its
        # DPU one between them; the authority tells the two apart.
        self.node_uri_prefix = certificates.HOST_URI_PREFIX
        if args.ca_key:
            self.authority = certificates.CertificateAuthority(args.client_ca, args.ca_key)
            self.node_uri_prefix = certificates.DPU_URI_PREFIX
        # What the listener serves: a publication that fails leaves the last
        # good generation. A restart takes it from the installed file, since an
        # unchanged cluster publishes nothing, and continues from its version,
        # since a DPU refuses a generation not newer than the one it holds.
        self.document = ""
        try:
            self.document = args.output.read_text(encoding="ascii")
        except (OSError, UnicodeDecodeError):
            pass
        self.placements = pod_placements(self.document)
        self.version = published_version(self.document)
        self.service_targets_lock = threading.Lock()
        self.service_targets_feed = ServiceTargetsFeed()

    def build_generation(self, version: int) -> str:
        """The body of a generation from the cluster's present state."""
        node_records = self.nodes.records()
        pods = self.kubernetes.items("/api/v1/pods")
        services = self.kubernetes.items("/api/v1/services")
        slices = self.kubernetes.items("/apis/discovery.k8s.io/v1/endpointslices")
        claims = []
        if self.args.functions:
            claims = self.kubernetes.items("/apis/resource.k8s.io/v1/resourceclaims")
        body = build_body(
            version,
            node_records,
            pods,
            services,
            slices,
            self.args.protected,
            node_pool=self.args.node_pools_file is not None,
            claims=claims,
        )
        pool_records = node_pool_records(self.args.node_pools_file, node_records)
        validate_call_graph(self.args.call_graph_file, pool_records, pods, services)
        return body + "".join(record + "\n" for record in pool_records)

    def publish(self) -> int | None:
        """Publish a new generation, or return None when facts are unchanged."""
        version = max(time.time_ns(), self.version + 1)
        body = self.build_generation(version)
        key_id, key = load_active_key(self.args.key_dir)
        # A rotated signing key republishes even an unchanged cluster: the
        # published document must never outlive the key that signed it.
        if (
            self.document
            and generation_facts(body) == generation_facts(self.document)
            and signature_key_id(self.document) == key_id
        ):
            return None
        document = sign_document(body, key_id, key)
        require_bound(len(document), "topology bytes", MAX_TOPOLOGY_BYTES)
        path = self.args.output
        path.parent.mkdir(mode=0o755, parents=True, exist_ok=True)
        temporary = path.with_name(f".{path.name}.new")
        temporary.write_text(document, encoding="ascii")
        os.chmod(temporary, 0o644)
        os.replace(temporary, path)
        self.version = version
        self.document = document
        self.placements = pod_placements(document)
        return version

    def service_targets(self) -> str:
        """The signed Service map of the published generation, re-signed under a
        new version only when its facts or the feed key changed."""
        key_id, key = load_active_key(self.args.feed_key_dir)
        with self.service_targets_lock:
            topology, feed = self.document, self.service_targets_feed
            if not topology:
                raise ControllerError("no topology generation is available")
            version = max(time.time_ns(), feed.version + 1)
            body = service_targets_body(version, topology)
            facts = generation_facts(body)
            if feed.document and (feed.facts, feed.key_id) == (facts, key_id):
                return feed.document
            document = sign_feed(body, key_id, key)
            require_bound(len(document), "service-targets bytes", MAX_SERVICE_TARGETS_BYTES)
            self.service_targets_feed = ServiceTargetsFeed(facts, key_id, version, document)
            return document

    def issue_certificate(self, token: str, request_pem: str) -> bytes:
        """The certificate of the host or DPU the token's Pod runs on."""
        review = self.kubernetes.review_token(token, certificates.TOKEN_AUDIENCE)
        owner = certificates.token_owner(review)
        key = certificates.requested_public_key(request_pem)
        for name, node in read_nodes_file(self.args.nodes_file).items():
            if (owner.account, owner.node) == (self.args.host_account, name):
                return self.authority.issue_host(key, name)
            if (owner.account, owner.node) == (self.args.dpu_account, node.dpu_node):
                return self.authority.issue_dpu(key, name)
        raise certificates.CertificateRefused(
            f"{owner.account} on {owner.node} is neither a configured host nor a DPU"
        )

    def run(self) -> None:
        while True:
            try:
                version = self.publish()
                if version is not None:
                    print(f"dpumesh-controller: generation {version}", flush=True)
            except (ControllerError, OSError) as exc:
                log(f"publish failed: {exc}")
            time.sleep(self.args.interval)


# The node mTLS API


class ControllerHandler(http.server.BaseHTTPRequestHandler):
    """The API of the configured nodes, each named by its client certificate.

    `GET /topology.v1` and `GET /service-targets.v1` are the signed feeds.
    `POST /node` reports the public key of the node's DPU.
    `GET /workload-scope?pod_uid=` answers only for Pods the generation places
    on the asking node.
    `POST /certificate` is where a node gets that certificate: a Kubernetes token
    names the caller instead.
    """

    protocol_version = "HTTP/1.1"
    server_version = "dpumesh-controller"

    def setup(self) -> None:
        self.request.settimeout(REQUEST_TIMEOUT_SECONDS)
        super().setup()

    def log_message(self, _format: str, *_args: Any) -> None:
        """Every node polls every second or so; a line per request says nothing."""

    def reply(self, status: int, text: str, content_type: str = "text/plain") -> None:
        body = text.encode("ascii", "replace")
        self.send_response(status)
        self.send_header("Content-Type", content_type)
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def authenticate_node(self) -> str | None:
        """The configured node the caller's certificate names. Without one the
        request is answered 403 here and None returned."""
        controller = self.server.controller
        node = node_from_peer_certificate(self.connection, controller.node_uri_prefix)
        if node in controller.nodes.names():
            return node
        self.reply(403, "the client certificate names no configured node\n")
        return None

    def do_GET(self) -> None:  # noqa: N802 - BaseHTTPRequestHandler
        url = urllib.parse.urlparse(self.path)
        if url.path == "/healthz":
            is_ready = bool(self.server.controller.document)
            self.reply(200 if is_ready else 503, "ok\n" if is_ready else "not ready\n")
        elif url.path == "/topology.v1":
            self.get_topology()
        elif url.path == "/service-targets.v1":
            self.get_service_targets()
        elif url.path == "/workload-scope":
            self.get_workload_scope(urllib.parse.parse_qs(url.query))
        else:
            self.reply(404, "no such route\n")

    def get_topology(self) -> None:
        if self.authenticate_node() is None:
            return
        document = self.server.controller.document
        if document:
            self.reply(200, document)
        else:
            self.reply(503, "no generation published yet\n")

    def get_service_targets(self) -> None:
        if self.authenticate_node() is None:
            return
        try:
            self.reply(200, self.server.controller.service_targets())
        except (ControllerError, OSError) as exc:
            self.reply(503, f"{exc}\n")

    def get_workload_scope(self, query: dict[str, list[str]]) -> None:
        node = self.authenticate_node()
        if node is None:
            return
        uids = query.get("pod_uid") or []
        if len(uids) != 1 or POD_UID_RE.fullmatch(uids[0]) is None:
            self.reply(400, "one well-formed pod_uid is required\n")
            return
        placed_node = self.server.controller.placements.get(uids[0])
        if placed_node is None:
            self.reply(404, "no generation places that Pod\n")
        elif placed_node != node:
            self.reply(403, "the generation places that Pod on another node\n")
        else:
            self.reply(200, json.dumps({"pod_uid": uids[0], "node": node}), "application/json")

    def read_body(self) -> dict[str, Any] | None:
        """The request's JSON object. Without one the request is answered here
        and None returned."""
        try:
            length = int(self.headers.get("Content-Length", "0"))
        except ValueError:
            self.reply(400, "malformed Content-Length\n")
            return None
        if not 0 < length <= MAX_REQUEST_BODY_BYTES:
            self.reply(413, "body over bound\n")
            return None
        try:
            body = json.loads(self.rfile.read(length))
        except (json.JSONDecodeError, UnicodeDecodeError):
            body = None
        if not isinstance(body, dict):
            self.reply(400, "the body is no JSON object\n")
            return None
        return body

    def do_POST(self) -> None:  # noqa: N802 - BaseHTTPRequestHandler
        path = urllib.parse.urlparse(self.path).path
        if path == "/node":
            self.post_node()
        elif path == "/certificate" and self.server.controller.authority:
            self.post_certificate()
        else:
            self.reply(404, "no such route\n")

    def post_node(self) -> None:
        node = self.authenticate_node()
        if node is None:
            return
        report = self.read_body()
        if report is None:
            return
        try:
            name = str(report["name"])
            rdma_address = str(report["rdma"])
            dpu_public_key = str(report["dpu_public_key"])
        except KeyError:
            self.reply(400, "malformed report\n")
            return
        if name != node:
            self.reply(403, "a node may report only for itself\n")
            return
        try:
            is_new = self.server.controller.nodes.report(name, rdma_address, dpu_public_key)
        except ControllerError as exc:
            self.reply(400, f"{exc}\n")
            return
        if is_new:
            print(
                f"dpumesh-controller: node {name} reported {rdma_address}"
                f" {dpu_public_key[:16]}...",
                flush=True,
            )
        self.reply(200, "ok\n")

    def post_certificate(self) -> None:
        body = self.read_body()
        if body is None:
            return
        try:
            certificate = self.server.controller.issue_certificate(
                str(body.get("token", "")), str(body.get("request", ""))
            )
        except certificates.CertificateRefused as exc:
            log(f"no certificate for {self.client_address[0]}: {exc}")
            self.reply(403, f"{exc}\n")
        except (ControllerError, OSError) as exc:
            log(f"no certificate for {self.client_address[0]}: {exc}")
            self.reply(503, "the token could not be checked\n")
        else:
            self.reply(200, certificate.decode("ascii"))


def node_from_peer_certificate(connection: Any, uri_prefix: str) -> str | None:
    """The node named by the certificate's only URI SAN, <uri_prefix><name>."""
    try:
        certificate = connection.getpeercert()
    except (AttributeError, ValueError, ssl.SSLError):
        return None
    if not certificate:  # CERT_OPTIONAL: the caller presented none
        return None
    uris = [value for kind, value in certificate.get("subjectAltName", ()) if kind == "URI"]
    if len(uris) != 1 or not uris[0].startswith(uri_prefix):
        return None
    name = uris[0][len(uri_prefix) :]
    return name if DNS_RE.fullmatch(name) is not None else None


class ControllerServer(socketserver.ThreadingTCPServer):
    """A thread per request, at most MAX_CONCURRENT_REQUESTS of them."""

    allow_reuse_address = True
    daemon_threads = True

    def __init__(self, address: tuple[str, int], controller: Controller) -> None:
        self.controller = controller
        self.request_slots = threading.BoundedSemaphore(MAX_CONCURRENT_REQUESTS)
        super().__init__(address, ControllerHandler)

    def process_request(self, request: socket.socket, client_address: tuple[str, int]) -> None:
        if not self.request_slots.acquire(blocking=False):
            self.shutdown_request(request)
            return
        try:
            super().process_request(request, client_address)
        except BaseException:
            self.request_slots.release()
            raise

    def process_request_thread(
        self, request: socket.socket, client_address: tuple[str, int]
    ) -> None:
        try:
            super().process_request_thread(request, client_address)
        finally:
            self.request_slots.release()


def server_tls_context(client_ca: Path) -> ssl.SSLContext:
    """Without the server's certificate yet. Health probes present none, nor does
    a node that asks for its own, so one is optional here; every other route
    authenticates the caller's."""
    context = ssl.create_default_context(ssl.Purpose.CLIENT_AUTH)
    context.load_verify_locations(cafile=str(client_ca))
    context.verify_mode = ssl.CERT_OPTIONAL
    context.minimum_version = ssl.TLSVersion.TLSv1_3
    return context


def load_own_certificate(
    context: ssl.SSLContext, authority: certificates.CertificateAuthority, server_name: str
) -> None:
    """A new certificate for the connections accepted from now on."""
    with tempfile.NamedTemporaryFile() as file:  # `ssl` takes a certificate from a file only
        file.write(authority.issue_controller(server_name))
        file.flush()
        context.load_cert_chain(file.name)


def renew_own_certificate(
    context: ssl.SSLContext, authority: certificates.CertificateAuthority, server_name: str
) -> None:
    while True:
        time.sleep(certificates.LIFETIME.total_seconds() / 2)
        load_own_certificate(context, authority, server_name)


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--key-dir", type=Path, required=True)
    parser.add_argument(
        "--feed-key-dir",
        type=Path,
        required=True,
        help="controller-only HMAC keys of the Service map feed",
    )
    parser.add_argument("--nodes-file", type=Path, required=True)
    parser.add_argument(
        "--node-pools-file",
        type=Path,
        help="signed node-H2 directions:"
        " source,destination,workers,revision[,bidirectional] per row",
    )
    parser.add_argument(
        "--call-graph-file",
        type=Path,
        help="complete source-Service,destination-Service graph;"
        " required for multi-worker node pools that are not bidirectional",
    )
    parser.add_argument("--output", type=Path, default=Path("/run/dpumesh/topology.v1"))
    parser.add_argument("--interval", type=float, default=5.0)
    parser.add_argument(
        "--protected",
        action="append",
        default=[],
        metavar="NAMESPACE/NAME",
        help="Service carrying the strict interaction rules (repeatable)",
    )
    parser.add_argument(
        "--functions",
        action="store_true",
        help="bind DRA-allocated host SFs to their Pods (function= records)",
    )
    parser.add_argument("--listen", default="0.0.0.0", help="address the nodes reach over mTLS")
    parser.add_argument("--listen-port", type=int, default=8080)
    parser.add_argument("--client-ca", type=Path, required=True)
    parser.add_argument("--tls-cert", type=Path, help="this server's, unless --ca-key is given")
    parser.add_argument("--tls-key", type=Path)
    parser.add_argument(
        "--ca-key",
        type=Path,
        help="key of --client-ca: issue the certificates of this server, the hosts and the DPUs",
    )
    parser.add_argument("--server-name", help="DNS name in the certificate --ca-key issues here")
    parser.add_argument(
        "--host-account", metavar="NAMESPACE/NAME", help="ServiceAccount of the hosts' programs"
    )
    parser.add_argument(
        "--dpu-account", metavar="NAMESPACE/NAME", help="ServiceAccount of the DPUs' programs"
    )
    parser.add_argument(
        "--node-keys-config-map",
        metavar="NAMESPACE/NAME",
        help="existing ConfigMap that keeps the keys the DPUs report",
    )
    service_account = Path("/var/run/secrets/kubernetes.io/serviceaccount")
    parser.add_argument("--api-server", default="https://kubernetes.default.svc")
    parser.add_argument("--api-token-file", type=Path, default=service_account / "token")
    parser.add_argument("--api-ca-file", type=Path, default=service_account / "ca.crt")
    args = parser.parse_args()
    if not 1 <= args.interval <= 300:
        parser.error("--interval must be between 1 and 300 seconds")
    if not 1 <= args.listen_port <= 65535:
        parser.error("--listen-port out of range")
    for key in args.protected:
        if not is_service_key(key):
            parser.error(f"--protected takes namespace/name, got {key!r}")
    if args.ca_key:
        if not (args.server_name and args.host_account and args.dpu_account):
            parser.error("--ca-key needs --server-name, --host-account and --dpu-account")
    elif not (args.tls_cert and args.tls_key):
        parser.error("either --tls-cert and --tls-key, or --ca-key")
    if args.node_keys_config_map and args.node_keys_config_map.count("/") != 1:
        parser.error("--node-keys-config-map takes namespace/name")
    return args


def main() -> int:
    args = parse_args()
    controller = Controller(args)
    # Publish once before the listener opens, so the first fetch is
    # answered with a generation rather than with 503.
    try:
        controller.publish()
    except (ControllerError, OSError) as exc:
        log(f"first publish failed: {exc}")
    context = server_tls_context(args.client_ca)
    if controller.authority:
        own = (context, controller.authority, args.server_name)
        load_own_certificate(*own)
        threading.Thread(target=renew_own_certificate, args=own, daemon=True).start()
    else:
        context.load_cert_chain(str(args.tls_cert), str(args.tls_key))
    server = ControllerServer((args.listen, args.listen_port), controller)
    server.socket = context.wrap_socket(
        server.socket, server_side=True, do_handshake_on_connect=False
    )
    threading.Thread(target=server.serve_forever, name="listener", daemon=True).start()
    print(f"dpumesh-controller: serving node mTLS on {args.listen}:{args.listen_port}", flush=True)
    controller.run()
    return 0


if __name__ == "__main__":
    sys.exit(main())
