"""A node's client of the cluster controller, used by the host agent
(control/host/dpumeshd.py) and by the DPU's own fetcher (control/dpu/feed_fetcher.py)."""

from __future__ import annotations

import http.client
import json
import ssl
import urllib.request
from pathlib import Path


class ControllerUnavailable(RuntimeError):
    """The controller gave no usable answer."""


def mutual_tls_context(ca: Path, certificate: Path, key: Path) -> ssl.SSLContext:
    context = ssl.create_default_context(cafile=str(ca))
    context.minimum_version = ssl.TLSVersion.TLSv1_3
    context.load_cert_chain(str(certificate), str(key))
    return context


class ControllerClient:
    """The node's certificate (spiffe://dpumesh.io/node/<node>) names the caller."""

    def __init__(
        self, base_url: str, ca: Path, certificate: Path, key: Path, timeout_seconds: float
    ) -> None:
        if not base_url.startswith("https://"):
            raise ControllerUnavailable("controller URL must use https")
        self.base_url = base_url.rstrip("/")
        self.timeout_seconds = timeout_seconds
        self.tls_context = mutual_tls_context(ca, certificate, key)

    def _request(self, request: urllib.request.Request, max_bytes: int) -> bytes:
        try:
            with urllib.request.urlopen(
                request, timeout=self.timeout_seconds, context=self.tls_context
            ) as response:
                answer = response.read(max_bytes + 1)
        except (OSError, http.client.HTTPException) as exc:
            raise ControllerUnavailable(f"{request.full_url} failed: {exc}") from exc
        if not answer or len(answer) > max_bytes:
            raise ControllerUnavailable(f"{request.full_url} answer is empty or over bound")
        return answer

    def get(self, path: str, max_bytes: int) -> bytes:
        headers = {"Accept": "text/plain"}
        return self._request(
            urllib.request.Request(self.base_url + path, headers=headers), max_bytes
        )

    def report_node(self, node_name: str, rdma_address: str, dpu_public_key: str) -> None:
        report = {"name": node_name, "rdma": rdma_address, "dpu_public_key": dpu_public_key}
        body = json.dumps(report, separators=(",", ":")).encode("ascii")
        headers = {"Content-Type": "application/json"}
        self._request(
            urllib.request.Request(self.base_url + "/node", data=body, headers=headers), 128
        )
