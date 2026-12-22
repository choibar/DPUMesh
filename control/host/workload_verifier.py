"""Checks a registering process against Kubernetes: a watched view of this
node's Pods and of the Services, and the kubelet's channel allocations."""

from __future__ import annotations

import json
import ssl
import sys
import threading
import urllib.error
import urllib.parse
import urllib.request
from pathlib import Path
from typing import Any

import grpc

from control.host.podresources import api_pb2, api_pb2_grpc
from control.host.workload_identity import (
    CHANNEL_RESOURCE,
    IdentityError,
    KubernetesObject,
    Workload,
    authorize_workload,
    identity_record,
)

WATCH_SECONDS = 240  # server-side lifetime of one watch stream

# The Pods and the Services of one observation.
Snapshot = tuple[list[KubernetesObject], list[KubernetesObject]]


class HistoryExpired(Exception):
    """The API server no longer holds the history a watch asked for."""


def object_key(item: KubernetesObject) -> Any:
    metadata = item.get("metadata", {}) or {}
    return metadata.get("uid") or (metadata.get("namespace"), metadata.get("name"))


class WorkloadVerifier:
    def __init__(
        self,
        *,
        api_server: str,
        ca: Path,
        certificate: Path,
        key: Path,
        node_name: str,
        cluster_id: str,
        podresources_socket: Path,
        daemon_incarnation: bytes,
        stop: threading.Event,
    ) -> None:
        if not api_server.startswith("https://"):
            raise RuntimeError("Kubernetes API requires HTTPS")
        self.api_server = api_server.rstrip("/")
        self.tls_context = ssl.create_default_context(cafile=str(ca))
        self.tls_context.load_cert_chain(str(certificate), str(key))
        self.node_name = node_name
        self.cluster_id = cluster_id
        self.podresources_socket = podresources_socket
        self.daemon_incarnation = daemon_incarnation
        self.stop = stop
        node_selector = urllib.parse.urlencode({"fieldSelector": f"spec.nodeName={node_name}"})
        self.paths = {"pods": f"/api/v1/pods?{node_selector}", "services": "/api/v1/services"}
        # The watched objects of each kind by key; None until its list is read,
        # and again from an interruption until the next list.
        self.view_lock = threading.Lock()
        self.view: dict[str, dict[Any, KubernetesObject] | None] = dict.fromkeys(self.paths)

    def start(self) -> None:
        for kind in self.paths:
            threading.Thread(target=self._follow, args=(kind,), daemon=True).start()

    def observed(self) -> Snapshot | None:
        """The watched view, or None while either kind is out of sync."""
        with self.view_lock:
            pods, services = self.view["pods"], self.view["services"]
            if pods is None or services is None:
                return None
            return list(pods.values()), list(services.values())

    def fetch(self) -> Snapshot:
        """A fresh answer from the API server, bypassing the watched view."""
        return self._list("pods")[0], self._list("services")[0]

    def authorize(
        self, workload: Workload, snapshot: Snapshot
    ) -> tuple[KubernetesObject, KubernetesObject]:
        """The Pod and container the workload runs in; raises when it may not register."""
        return authorize_workload(workload, self.node_name, *snapshot)

    def identity_record(self, workload: Workload, connection_nonce: bytes) -> bytes:
        """The record of a workload that may register and owns its channel slot."""
        observed = self.observed()
        try:
            if observed is None:
                raise IdentityError("watched view not synced")
            pod, container = self.authorize(workload, observed)
            self._verify_allocation(workload, pod, container)
        except IdentityError:
            # The watch may not yet carry a container that just started; the
            # API server's own answer decides.
            pod, container = self.authorize(workload, self.fetch())
            self._verify_allocation(workload, pod, container)
        return identity_record(
            workload,
            pod,
            container,
            cluster_id=self.cluster_id,
            node_name=self.node_name,
            connection_nonce=connection_nonce,
            daemon_incarnation=self.daemon_incarnation,
        )

    def _verify_allocation(
        self, workload: Workload, pod: KubernetesObject, container: KubernetesObject
    ) -> None:
        with grpc.insecure_channel(f"unix://{self.podresources_socket}") as channel:
            listing = api_pb2_grpc.PodResourcesListerStub(channel).List(
                api_pb2.ListPodResourcesRequest(), timeout=3
            )
        metadata = pod["metadata"]
        allocations = [
            list(devices.device_ids)
            for pod_resources in listing.pod_resources
            if (pod_resources.name, pod_resources.namespace)
            == (metadata["name"], metadata["namespace"])
            for container_resources in pod_resources.containers
            if container_resources.name == container["name"]
            for devices in container_resources.devices
            if devices.resource_name == CHANNEL_RESOURCE
        ]
        if allocations != [[workload.device_id]]:
            raise ValueError("workload does not own this kubelet channel allocation")

    def _open(self, path: str, timeout_seconds: float, **query: str) -> Any:
        separator = "&" if "?" in path else "?"
        url = f"{self.api_server}{path}{separator}{urllib.parse.urlencode(query)}"
        request = urllib.request.Request(url, headers={"Accept": "application/json"})
        return urllib.request.urlopen(request, context=self.tls_context, timeout=timeout_seconds)

    def _list(self, kind: str) -> tuple[list[KubernetesObject], str]:
        """Every object of `kind` and the resourceVersion the list was taken at."""
        items: list[KubernetesObject] = []
        page = {"limit": "500"}
        while True:
            with self._open(self.paths[kind], 5, **page) as response:
                document = json.load(response)
            if not isinstance(document.get("items"), list):
                raise ValueError("Kubernetes response has no item list")
            items += document["items"]
            metadata = document.get("metadata", {}) or {}
            if not metadata.get("continue"):
                return items, str(metadata.get("resourceVersion", ""))
            page["continue"] = metadata["continue"]

    def _set_view(self, kind: str, items: list[KubernetesObject] | None) -> None:
        with self.view_lock:
            self.view[kind] = None if items is None else {object_key(i): i for i in items}

    def _follow(self, kind: str) -> None:
        backoff_seconds = 0.5
        while not self.stop.is_set():
            try:
                items, version = self._list(kind)
                self._set_view(kind, items)
                backoff_seconds = 0.5
                while not self.stop.is_set():
                    version = self._watch(kind, version)
            except HistoryExpired:
                self._set_view(kind, None)
            except Exception as exc:
                # An interrupted view may already be stale by an unknown amount,
                # so it stops answering until a new list replaces it.
                self._set_view(kind, None)
                print(
                    f"dpumeshd: Kubernetes {kind} watch interrupted: {exc}",
                    file=sys.stderr,
                    flush=True,
                )
                self.stop.wait(backoff_seconds)
                backoff_seconds = min(backoff_seconds * 2, 10.0)

    def _watch(self, kind: str, version: str) -> str:
        """Apply one watch stream from `version`; return the version it reached."""
        try:
            stream = self._open(
                self.paths[kind],
                WATCH_SECONDS + 30,
                watch="1",
                resourceVersion=version,
                allowWatchBookmarks="true",
                timeoutSeconds=str(WATCH_SECONDS),
            )
        except urllib.error.HTTPError as exc:
            if exc.code == 410:
                raise HistoryExpired() from exc
            raise
        with stream:
            for line in stream:
                if self.stop.is_set():
                    break
                if line.strip():
                    version = self._apply_event(kind, json.loads(line), version)
        return version

    def _apply_event(self, kind: str, event: dict[str, Any], version: str) -> str:
        change, item = event.get("type"), event.get("object") or {}
        if change == "ERROR":
            if item.get("code") == 410:
                raise HistoryExpired()
            raise ValueError(f"watch error: {item.get('message', item)}")
        with self.view_lock:
            if change == "DELETED":
                self.view[kind].pop(object_key(item), None)
            elif change in ("ADDED", "MODIFIED"):
                self.view[kind][object_key(item)] = item
        return str((item.get("metadata") or {}).get("resourceVersion", version))
