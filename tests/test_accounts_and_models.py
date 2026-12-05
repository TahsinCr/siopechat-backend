"""Unit tests for AccountsService and ModelsService."""

from __future__ import annotations

import os
import stat
import tempfile
import unittest
from dataclasses import replace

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

    async def test_browser_profiles_cache_and_auth_from_browser(self) -> None:
        from unittest.mock import patch

        from siopechat_backend import BrowserProfileInfo, SiopeBackend

        registry = FakeProviderRegistry()
        with tempfile.TemporaryDirectory() as tmp:
            async with SiopeBackend.open(tmp, provider_factory=registry) as backend:
                fake_profiles = (
                    BrowserProfileInfo(
                        family="chromium",
                        cookie_backend="chrome",
                        cookies_path="/tmp/p1/Cookies",
                        browser="chrome",
                        profile_id="Default",
                        profile_name="Personal",
                        is_default=True,
                    ),
                    BrowserProfileInfo(
                        family="firefox",
                        cookie_backend="firefox",
                        cookies_path="/tmp/p2/Cookies",
                        browser="firefox",
                        profile_id="Default",
                        profile_name="Work",
                        is_default=False,
                    ),
                )
                fake_profiles += (replace(fake_profiles[-1], profile_id="Duplicate"),)
                with patch.object(
                    backend.accounts, "list_browser_profiles", return_value=fake_profiles
                ) as scan:
                    first = await backend.accounts.get_cached_browser_profiles()
                    self.assertEqual(len(first), 3)
                    self.assertEqual(scan.call_count, 1)

                    # Second read hits SQLite cache without scanning again
                    second = await backend.accounts.get_cached_browser_profiles("chrome")
                    self.assertEqual(len(second), 1)
                    self.assertEqual(scan.call_count, 1)

                    # Explicit sync refreshes SQLite cache
                    await backend.accounts.sync_browser_profiles()
                    self.assertEqual(scan.call_count, 2)

                    # auth_from_browser scans profiles, adds new accounts, and updates matching sessions
                    from webaiprovider import WebAIAccount

                    def _fake_from_browser(prov: str, **kw: object) -> WebAIAccount:
                        if prov == "chatgpt" and kw.get("browser") == "chrome":
                            return WebAIAccount.from_cookies(
                                "chatgpt", {"__Secure-next-auth.session-token": "tok-1"}
                            )
                        if prov == "chatgpt" and kw.get("browser") == "firefox":
                            return WebAIAccount.from_cookies(
                                "chatgpt", {"__Secure-next-auth.session-token": "tok-2"}
                            )
                        raise RuntimeError("no session")

                    with patch(
                        "siopechat_backend.services.accounts.WebAIAccount.from_browser",
                        side_effect=_fake_from_browser,
                    ):
                        res1 = await backend.accounts.auth_from_browser("all")
                        self.assertEqual(
                            [a.key for a in res1["added"]],
                            ["chatgpt:chatgpt", "chatgpt:chatgpt-Work"],
                        )
                        self.assertEqual(res1["updated"], [])

                        original = {k: registry.created[k] for k in registry.created}
                        res2 = await backend.accounts.auth_from_browser("chatgpt")
                        self.assertEqual(res2["added"], [])
                        self.assertEqual(len(res2["updated"]), 2)
                        for account in res2["updated"]:
                            self.assertTrue(account.authenticated)
                            self.assertTrue(original[account.key].closed)
                            self.assertIs(
                                await backend.accounts.provider_for(account.key),
                                registry.created[account.key],
                            )
                            self.assertIsNot(original[account.key], registry.created[account.key])


if __name__ == "__main__":
    unittest.main()
