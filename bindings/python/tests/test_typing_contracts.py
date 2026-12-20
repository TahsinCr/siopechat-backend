"""Verify public v2 exports and key facade signatures of `siopechat_backend`."""

from __future__ import annotations

import inspect
import unittest

import siopechat_backend


class TypingContractTests(unittest.TestCase):
    def test_all_exports_exist(self) -> None:
        for name in siopechat_backend.__all__:
            self.assertTrue(hasattr(siopechat_backend, name), f"Missing export: {name}")

    def test_key_open_and_wrapper_signatures(self) -> None:
        sig = inspect.signature(siopechat_backend.SiopeBackend.open)
        for param in ("client_name", "client_version", "retry_timeout_seconds", "on_state_change"):
            self.assertIn(param, sig.parameters)
        for attr in (
            "AudioInfo",
            "TranscriptionResult",
            "BrowserAuthReport",
            "VerifyAccountResult",
            "SyncAccountResult",
            "EventSubscription",
            "ManagedAudioSession",
        ):
            self.assertIn(attr, siopechat_backend.__all__)


if __name__ == "__main__":
    unittest.main()
