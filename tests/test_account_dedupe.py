"""Unit tests for multi-account session deduplication and browser profile discovery."""

from __future__ import annotations

import tempfile
import unittest

from siopechat_backend import DuplicateSessionError, SiopeBackend, WebAIProviderType
from tests.fakes import FakeProviderRegistry


class AccountDedupeTests(unittest.IsolatedAsyncioTestCase):
    async def test_duplicate_session_detection_and_update_credentials(self) -> None:
        registry = FakeProviderRegistry()
        with tempfile.TemporaryDirectory() as tmp:
            async with SiopeBackend.open(tmp, provider_factory=registry) as backend:
                profiles = backend.accounts.list_browser_profiles()
                self.assertIsInstance(profiles, tuple)

                first = await backend.accounts.add_from_cookies(
                    WebAIProviderType.CHATGPT,
                    {"session": "same-cookie"},
                    label="personal",
                )
                self.assertEqual(first.key, "chatgpt:personal")

                with self.assertRaises(DuplicateSessionError) as ctx:
                    await backend.accounts.add_from_cookies(
                        WebAIProviderType.CHATGPT,
                        {"session": "same-cookie"},
                        label="work",
                    )
                self.assertEqual(ctx.exception.existing_account_key, "chatgpt:personal")

                # Different session cookie succeeds cleanly
                work = await backend.accounts.add_from_cookies(
                    WebAIProviderType.CHATGPT,
                    {"session": "different-cookie"},
                    label="work",
                )
                self.assertEqual(work.key, "chatgpt:work")

                # Updating credentials to collide is blocked unless allow_duplicate=True
                with self.assertRaises(DuplicateSessionError):
                    await backend.accounts.update_credentials(
                        work.key,
                        cookies={"session": "same-cookie"},
                    )

                updated = await backend.accounts.update_credentials(
                    work.key,
                    cookies={"session": "fresh-work-cookie"},
                )
                self.assertTrue(updated.authenticated)


if __name__ == "__main__":
    unittest.main()
