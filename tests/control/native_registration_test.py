"""Container startup must not weaken native registration authorization."""

import threading
import time
import unittest
from unittest.mock import Mock

from control.host.native_registration import wait_identity_record
from control.host.workload_identity import IdentityError, IdentityNotReady


class RegistrationStartup(unittest.TestCase):
    def test_rechecks_after_kubelet_publishes_container(self):
        verifier = Mock()
        verifier.identity_record.side_effect = [IdentityNotReady(), b"verified record"]
        result = wait_identity_record(
            verifier, "workload", b"nonce", threading.Event(), time.monotonic() + 1
        )
        self.assertEqual(result, b"verified record")
        self.assertEqual(verifier.identity_record.call_count, 2)

    def test_wrong_identity_is_not_retried(self):
        verifier = Mock()
        verifier.identity_record.side_effect = IdentityError("wrong container ID")
        with self.assertRaises(IdentityError):
            wait_identity_record(
                verifier, "workload", b"nonce", threading.Event(), time.monotonic() + 1
            )
        self.assertEqual(verifier.identity_record.call_count, 1)

    def test_startup_timeout_never_issues_record(self):
        verifier = Mock()
        verifier.identity_record.side_effect = IdentityNotReady()
        with self.assertRaises(IdentityNotReady):
            wait_identity_record(
                verifier, "workload", b"nonce", threading.Event(), time.monotonic()
            )


if __name__ == "__main__":
    unittest.main()
