"""The private keys a DPU makes for itself: which are kept and who can read them."""

import tempfile
import unittest
from pathlib import Path

from cryptography import x509
from cryptography.hazmat.primitives import serialization
from cryptography.hazmat.primitives.asymmetric.ed25519 import Ed25519PrivateKey

from control.dpu import prepare_keys

NAME = "proxy.dpumesh.serviceaccount.identity.linkerd.cluster.local"


class PrepareKeysTest(unittest.TestCase):
    def setUp(self):
        directory = tempfile.TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        self.root = Path(directory.name)

    def test_node_key_is_made_once(self):
        path = self.root / "node-static.key"
        prepare_keys.prepare_node_key(path)
        private_key = path.read_bytes()
        prepare_keys.prepare_node_key(path)
        self.assertEqual(path.read_bytes(), private_key)
        self.assertEqual(path.stat().st_mode & 0o777, 0o400)
        public_key = Ed25519PrivateKey.from_private_bytes(private_key).public_key()
        self.assertEqual(
            bytes.fromhex((self.root / "node-static.pub").read_text()),
            public_key.public_bytes_raw(),
        )

    def test_linkerd_request_is_for_the_key_beside_it(self):
        directory = self.root / "identity"
        prepare_keys.prepare_linkerd_identity(directory, NAME)
        first_key = (directory / "key.p8").read_bytes()
        prepare_keys.prepare_linkerd_identity(directory, NAME)
        self.assertNotEqual((directory / "key.p8").read_bytes(), first_key)
        self.assertEqual((directory / "key.p8").stat().st_mode & 0o777, 0o400)
        key = serialization.load_der_private_key((directory / "key.p8").read_bytes(), None)
        request = x509.load_der_x509_csr((directory / "csr.der").read_bytes())
        self.assertTrue(request.is_signature_valid)
        self.assertEqual(request.public_key(), key.public_key())
        names = request.extensions.get_extension_for_class(x509.SubjectAlternativeName).value
        self.assertEqual(names.get_values_for_type(x509.DNSName), [NAME])


if __name__ == "__main__":
    unittest.main()
