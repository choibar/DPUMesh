"""Certificates of hosts and DPUs: the controller issues them against Kubernetes
tokens, the certificate client fetches them, and only a DPU's opens the feeds."""

import argparse
import http.server
import json
import os
import subprocess
import tempfile
import threading
import unittest
from pathlib import Path
from unittest.mock import patch

from cryptography import x509

from control import certificate_client
from control.controller import certificates
from control.controller import dpumesh_controller as c
from control.controller.client import ControllerClient, ControllerUnavailable

NODES = f"host-a 192.0.2.1:4790 {'1' * 64} dpu-a\nhost-b 192.0.2.2:4790 {'2' * 64} dpu-b\n"
KEY = "ab" * 32
# token -> the ServiceAccount and node Kubernetes names for it
TOKENS = {
    "host-a-driver": ("dpumesh:driver", "host-a"),
    "dpu-a-proxy": ("dpumesh:dpu", "dpu-a"),
    "driver-on-the-dpu": ("dpumesh:driver", "dpu-a"),
    "proxy-on-the-host": ("dpumesh:dpu", "host-a"),
    "another-account": ("default:default", "host-a"),
    "unknown-node": ("dpumesh:driver", "host-z"),
}


class FakeKubernetes(http.server.BaseHTTPRequestHandler):
    """Token reviews, one ConfigMap, and an empty cluster."""

    stored_keys: dict = {}

    def log_message(self, *_args):
        pass

    def answer(self, document):
        body = json.dumps(document).encode()
        self.send_response(200)
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def body(self):
        return json.loads(self.rfile.read(int(self.headers["Content-Length"])))

    def do_GET(self):
        if self.path.endswith("/configmaps/node-keys"):
            self.answer({"data": self.stored_keys} if self.stored_keys else {})
        else:
            self.answer({"items": []})

    def do_PATCH(self):
        assert self.path == "/api/v1/namespaces/dpumesh/configmaps/node-keys", self.path
        self.stored_keys.update(self.body()["data"])
        self.answer({})

    def do_POST(self):
        assert self.path == "/apis/authentication.k8s.io/v1/tokenreviews", self.path
        spec = self.body()["spec"]
        if spec["token"] not in TOKENS:
            self.answer({"status": {"error": "invalid bearer token"}})
            return
        account, node = TOKENS[spec["token"]]
        user = {
            "username": f"system:serviceaccount:{account}",
            "extra": {certificates.NODE_CLAIM: [node]},
        }
        status = {"authenticated": True, "audiences": spec["audiences"], "user": user}
        self.answer({"status": status})


class CertificateTest(unittest.TestCase):
    def setUp(self):
        directory = tempfile.TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        self.root = root = Path(directory.name)
        subprocess.run(
            "openssl req -x509 -newkey ec -pkeyopt ec_paramgen_curve:P-256 -nodes -days 1"
            " -subj /CN=ca -keyout ca.key -out ca.crt",
            shell=True,
            cwd=root,
            check=True,
            capture_output=True,
        )
        for name in ("keys", "feed-keys"):
            (root / name).mkdir()
            (root / name / "k1.key").write_bytes(os.urandom(32))
            (root / name / "k1.key").chmod(0o600)
            (root / name / "active").write_text("k1\n")
        (root / "nodes").write_text(NODES)
        (root / "api-token").write_text("controller")

        FakeKubernetes.stored_keys = {}
        kubernetes = http.server.ThreadingHTTPServer(("127.0.0.1", 0), FakeKubernetes)
        self.serve(kubernetes)
        self.args = argparse.Namespace(
            key_dir=root / "keys",
            feed_key_dir=root / "feed-keys",
            nodes_file=root / "nodes",
            node_pools_file=None,
            call_graph_file=None,
            output=root / "topology.v1",
            protected=[],
            functions=True,
            client_ca=root / "ca.crt",
            ca_key=root / "ca.key",
            host_account="dpumesh/driver",
            dpu_account="dpumesh/dpu",
            node_keys_config_map="dpumesh/node-keys",
            api_server=f"http://127.0.0.1:{kubernetes.server_port}",
            api_token_file=root / "api-token",
            api_ca_file=root / "ca.crt",
        )
        self.controller = c.Controller(self.args)
        self.controller.publish()
        server = c.ControllerServer(("127.0.0.1", 0), self.controller)
        context = c.server_tls_context(self.args.client_ca)
        c.load_own_certificate(context, self.controller.authority, "localhost")
        server.socket = context.wrap_socket(
            server.socket, server_side=True, do_handshake_on_connect=False
        )
        self.serve(server)
        self.url = f"https://localhost:{server.server_address[1]}"

    def serve(self, server):
        threading.Thread(target=server.serve_forever, daemon=True).start()
        self.addCleanup(server.server_close)
        self.addCleanup(server.shutdown)

    def fetch(self, token, output="certificate.pem"):
        (self.root / "token").write_text(token)
        certificate_client.request_certificate(
            argparse.Namespace(
                controller=self.url,
                ca=self.args.client_ca,
                token_file=self.root / "token",
                output=self.root / output,
                timeout=5.0,
            )
        )
        return x509.load_pem_x509_certificate((self.root / output).read_bytes())

    def client(self, output="certificate.pem"):
        path = self.root / output
        return ControllerClient(self.url, self.args.client_ca, path, path, 5.0)

    def names(self, certificate):
        names = certificate.extensions.get_extension_for_class(x509.SubjectAlternativeName).value
        return [name.value for name in names]

    def test_account_and_node_decide_the_name(self):
        host, dpu = self.fetch("host-a-driver"), self.fetch("dpu-a-proxy")
        self.assertEqual(self.names(host), ["spiffe://dpumesh.io/node/host-a"])
        self.assertEqual(self.names(dpu), ["spiffe://dpumesh.io/dpu/host-a", "dpu.host-a.dpumesh"])
        self.assertEqual((self.root / "certificate.pem").stat().st_mode & 0o777, 0o600)

    def test_others_get_none(self):
        refused = set(TOKENS) - {"host-a-driver", "dpu-a-proxy"} | {"no-such-token"}
        for token in refused:
            with self.subTest(token), self.assertRaisesRegex(OSError, "403"):
                self.fetch(token)
        self.assertFalse((self.root / "certificate.pem").exists())

    def test_the_request_must_be_signed_by_its_key(self):
        with self.assertRaises(certificates.CertificateRefused):
            certificates.requested_public_key("not a request")

    def test_a_token_for_another_audience_is_refused(self):
        review = {"status": {"authenticated": True, "audiences": ["https://kubernetes"]}}
        with self.assertRaises(certificates.CertificateRefused):
            certificates.token_owner(review)

    def test_only_a_dpu_reads_the_feeds(self):
        self.fetch("host-a-driver", "host.pem")
        self.fetch("dpu-a-proxy", "dpu.pem")
        self.assertIn(b"node=host-a,", self.client("dpu.pem").get("/topology.v1", 1 << 20))
        with self.assertRaisesRegex(ControllerUnavailable, "403"):
            self.client("host.pem").get("/topology.v1", 1 << 20)

    def test_a_running_client_takes_the_renewed_certificate(self):
        self.fetch("host-a-driver")
        client = self.client()
        with self.assertRaises(ControllerUnavailable):
            client.get("/topology.v1", 1 << 20)
        self.fetch("dpu-a-proxy")
        self.assertTrue(client.get("/topology.v1", 1 << 20))

    def test_reported_keys_outlive_the_controller(self):
        self.fetch("dpu-a-proxy")
        with patch("builtins.print"):
            self.client().report_node("host-a", "192.0.2.1:4790", KEY)
        self.assertEqual(FakeKubernetes.stored_keys, {"host-a": KEY})
        self.assertIn(f"node=host-a,192.0.2.1:4790,{KEY}", c.Controller(self.args).nodes.records())


if __name__ == "__main__":
    with patch.object(c, "log"):
        unittest.main()
