"""Unit tests for AccountsService and ModelsService."""

from __future__ import annotations

import os
import stat
import tempfile
import unittest

from siopechat_backend import BackendEvent, EventNames, SiopeBackend, WebAIProviderType
from siopechat_backend.types import AccountAuthError
from tests.fakes import FakeProviderRegistry


class AccountsAndModelsTests(unittest.IsolatedAsyncioTestCase):
    async def test_add_account_session_isolation_events_and_models(self) -> None:
        registry = FakeProviderRegistry()
        emitted: list[BackendEvent] = []

        with tempfile.TemporaryDirectory() as tmp:
            async with SiopeBackend.open(tmp, provider_factory=registry) as backend:

                async def _capture(env: object) -> None:
                    emitted.append(getattr(env, "event"))

                sub = await backend.events.subscribe(_capture)
                try:
                    info = await backend.accounts.add_from_cookies(
                        WebAIProviderType.CHATGPT,
                        {"__Secure-next-auth.session-token": "super-secret-cookie"},
                        label="personal",
                        default_model="gpt-5",
                    )
                    self.assertEqual(info.key, "chatgpt:personal")
                    self.assertTrue(info.authenticated)
                    self.assertIn("models", info.capabilities)

                    session_file = backend.paths.sessions_dir / "chatgpt__personal.json"
                    self.assertTrue(session_file.exists())
                    if os.name == "posix":
                        self.assertEqual(stat.S_IMODE(session_file.stat().st_mode), 0o600)

                    models_first = await backend.models.list(info.key)
                    models_second = await backend.models.list(info.key)
                    fake_prov = registry.created[info.key]
                    self.assertEqual(fake_prov.models.list_calls, 1)
                    self.assertEqual(models_first[0].id, "gpt-5")
                    self.assertEqual(models_second[0].efforts[1].id, "high")

                    refreshed = await backend.models.list(info.key, force_refresh=True)
                    self.assertEqual(fake_prov.models.refresh_calls, 1)
                    self.assertEqual(len(refreshed), 2)

                    disabled = await backend.accounts.set_enabled(info.key, False)
                    self.assertFalse(disabled.enabled)
                    with self.assertRaises(AccountAuthError):
                        await backend.accounts.provider_for(info.key)

                    for evt in emitted:
                        serialized = str(evt.data)
                        self.assertNotIn("super-secret-cookie", serialized)
                    self.assertTrue(any(e.event_type == EventNames.ACCOUNT_ADDED for e in emitted))
                    self.assertTrue(
                        any(e.event_type == EventNames.MODELS_REFRESHED for e in emitted)
                    )
                finally:
                    await sub.cancel()

                fake_prov = registry.created["chatgpt:personal"]
                self.assertTrue(fake_prov.opened)


if __name__ == "__main__":
    unittest.main()
